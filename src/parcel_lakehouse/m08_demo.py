"""Milestone 8 demo: version-ordered projections in DuckDB, checked against the source of truth.

Run:  .venv/bin/python -m parcel_lakehouse.m08_demo
Stops by itself. Files: data/m08/{op.db, state.db, lake/, projections.duckdb}.
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sqlite3
import statistics
import time
from datetime import datetime
from pathlib import Path

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

RETRY = RetryPolicy(max_attempts=3, base_delay_s=0.01, max_delay_s=0.05)


def hr(t):
    print(f"\n=== {t} ===")


def build_lake(root: Path, ccfg, batch_size=200, crash_at=None):
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    db = root / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(n_packages=400, max_events=2_000))
    c.close()
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    if crash_at:
        try:
            Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
                     PipelineConfig(batch_size=batch_size, crash_after_sink_commit_batch=crash_at),
                     ccfg, retry=RETRY, state=StateStore(root / "state.db")).run()
        except opdb.SimulatedCrash:
            pass
    Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), PipelineConfig(batch_size=batch_size),
             ccfg, retry=RETRY, state=StateStore(root / "state.db")).run()
    return db, table


def truth_metrics(db: Path) -> dict:
    """Delivery KPIs computed straight from the operational DB (the system of record)."""
    c = sqlite3.connect(db)
    final = dict(c.execute("SELECT package_id, status FROM packages"))
    evs: dict[str, list] = {}
    for pkg, v, et, t, p in c.execute("SELECT package_id, entity_version, event_type, event_time,"
                                       " payload FROM outbox"):
        evs.setdefault(pkg, []).append((v, et, datetime.fromisoformat(t), json.loads(p)["status"]))
    hours, first_ok = [], 0
    for pkg, status in final.items():
        if status != "DELIVERED":
            continue
        e = sorted(evs[pkg])
        hours.append((e[-1][2] - e[0][2]).total_seconds() / 3600)
        first_ok += not any(x[3] == "EXCEPTION" and x[1] == "PACKAGE_STATUS_CHANGED" for x in e)
    q = statistics.quantiles(hours, n=10, method="inclusive")
    return {"packages": len(final), "delivered": len(hours),
            "avg_hours": round(statistics.fmean(hours), 2),
            "p50": round(statistics.median(hours), 2), "p90": round(q[8], 2),
            "first_attempt_rate": round(first_ok / len(hours), 4)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m08"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.CRITICAL)

    hr("1) raw lake: 2,000 events, chaos (dups, late, 1% conflicts), crash + recovery at batch 4")
    db, table = build_lake(a.out, chaos.ChaosConfig(), crash_at=4)
    proj = Projector(a.out / "projections.duckdb", table)
    t0 = time.perf_counter()
    stats = proj.apply_incremental()
    print(f"  incremental apply: {stats}  in {time.perf_counter() - t0:.2f}s")

    hr("2) current_status vs the operational database (system of record)")
    print("  ", proj.sql("SELECT status, count(*) FROM current_status GROUP BY 1 ORDER BY 2 DESC"))
    truth = dict(sqlite3.connect(db).execute("SELECT package_id, status FROM packages"))
    rows = proj.sql("SELECT package_id, status, candidate_statuses FROM current_status")
    same = sum(1 for p, s, _ in rows if s != "CONFLICT" and truth[p] == s)
    differ = sum(1 for p, s, _ in rows if s != "CONFLICT" and truth[p] != s)
    conf = [(p, c, truth[p]) for p, s, c in rows if s == "CONFLICT"]
    print(f"  non-conflict packages: {same} match, {differ} differ")
    print(f"  CONFLICT packages: {len(conf)}; true status among candidates: "
          f"{all(t in c for _, c, t in conf)}  e.g. {conf[0] if conf else '-'}")

    hr("3) one package whose versions ARRIVED out of order")
    # Read through the Iceberg snapshot (never by listing the folder: orphan files live there)
    proj.con.register("raw_now", table.refresh().scan().to_arrow())
    inv = proj.sql("""
        SELECT a.package_id FROM raw_now a JOIN raw_now b USING (package_id)
        WHERE a.entity_version < b.entity_version AND a.batch_id > b.batch_id
        GROUP BY 1 ORDER BY 1 LIMIT 1""")
    if inv:
        pkg = inv[0][0]
        arrivals = proj.sql("""SELECT batch_id, entity_version, payload::JSON ->> 'status'
                               FROM raw_now WHERE package_id = ? ORDER BY batch_id, entity_version""",
                            [pkg])
        for b, v, st in arrivals:
            print(f"    arrived in {b:<22} v{v}  {st}")
        print(f"  projected: {proj.sql('SELECT status, entity_version FROM current_status WHERE package_id = ?', [pkg])[0]}"
              f"   source of truth: {truth[pkg]}")
    proj.con.unregister("raw_now")

    hr("4) equal versions with different content (conflicts) and corrections")
    for r in proj.sql("SELECT package_id, entity_version, statuses, len(event_ids) FROM version_conflicts"
                      " ORDER BY package_id LIMIT 3"):
        print(f"    conflict {r[0]} v{r[1]}: candidates {r[2]} ({r[3]} events)")
    print("   ", proj.sql("SELECT count(*) AS conflicting_versions FROM version_conflicts"),
          "versions excluded from delivery facts")
    for r in proj.sql("SELECT package_id, status, corrected FROM delivery_facts WHERE corrected"
                      " ORDER BY package_id LIMIT 2"):
        print(f"    corrected {r[0]} -> now {r[1]} (a DELIVERED was revised; not counted as delivered)")

    hr("5) delivery metrics: lakehouse vs truth computed from op.db")
    cols = [d[0] for d in proj.con.execute("SELECT * FROM delivery_metrics").description]
    lake = dict(zip(cols, proj.sql("SELECT * FROM delivery_metrics")[0]))
    tm = truth_metrics(db)
    for k_lake, k_truth in [("packages", "packages"), ("delivered", "delivered"),
                            ("avg_hours_to_deliver", "avg_hours"), ("p50_hours", "p50"),
                            ("p90_hours", "p90"), ("first_attempt_rate", "first_attempt_rate")]:
        print(f"    {k_lake:<22} lakehouse {lake[k_lake]!s:>8}   truth {tm[k_truth]!s:>8}")
    print(f"    conflicts {lake['conflicts']}, exceptions {lake['exceptions']}, in flight {lake['in_flight']}, "
          f"unclean histories {lake['packages_with_unclean_history']}")

    hr("6) determinism: other arrival order, batching, duplicates; no conflicts in either")
    base = dict(p_conflict=0, p_duplicate=0.1, p_late=0.05)
    _, t1 = build_lake(a.out / "det_a", chaos.ChaosConfig(seed=1, **base), batch_size=50)
    _, t2 = build_lake(a.out / "det_b", chaos.ChaosConfig(seed=77, **base), batch_size=400, crash_at=2)
    p1, p2 = Projector(a.out / "det_a" / "p.duckdb", t1), Projector(a.out / "det_b" / "p.duckdb", t2)
    p1.apply_incremental()
    p2.apply_incremental()
    for v in ("current_status", "delivery_metrics"):
        print(f"    {v:<18} fingerprints equal: {p1.fingerprint(v) == p2.fingerprint(v)}")
    print(f"    raw snapshots: {len(t1.snapshots())} vs {len(t2.snapshots())} "
          f"(different physical history, same answer)")

    hr("7) incremental vs full rebuild after the app writes 100 more events")
    c = opdb.connect(db)
    for i in range(100):
        opdb.record_status_change(c, f"PKG-5{i:05d}", "CREATED")
    c.close()
    Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), PipelineConfig(batch_size=200),
             retry=RETRY, state=StateStore(a.out / "state.db")).run()
    t0 = time.perf_counter()
    s_inc = proj.apply_incremental()
    t_inc = time.perf_counter() - t0
    ref = Projector(a.out / "rebuild.duckdb", table)
    t0 = time.perf_counter()
    s_ref = ref.rebuild()
    t_ref = time.perf_counter() - t0
    print(f"    incremental: read {s_inc['rows_read']} rows from {s_inc['files']} new file(s) in {t_inc:.3f}s")
    print(f"    rebuild    : read {s_ref['rows_read']} rows (whole table) in {t_ref:.3f}s")
    for v in ("proj_versions", "current_status", "delivery_metrics"):
        print(f"    {v:<18} incremental == rebuild: {proj.fingerprint(v) == ref.fingerprint(v)}")
    proj.close()
    ref.close()
    print(f"\n  projections.duckdb: {(a.out / 'projections.duckdb').stat().st_size // 1024} KB")


if __name__ == "__main__":
    main()
