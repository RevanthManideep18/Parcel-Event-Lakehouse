"""The whole system in one run (about 15 seconds). Used by docs/demo-script.md.

    outbox -> unreliable transport -> validate/quarantine -> dedupe -> Iceberg raw table
           -> crash -> recovery from commit evidence -> projections -> daily windows
           -> a human resolves conflicts BY WRITING EVENTS -> health -> maintenance

Run:  .venv/bin/python -m parcel_lakehouse.demo            Stops by itself. Files: data/demo/
      add --pause to wait for Enter between steps (for presenting)
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sqlite3
import time
from collections import Counter
from datetime import timedelta
from pathlib import Path

from parcel_lakehouse import chaos, generator, lakehouse, maintenance as mt, observability as obs, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.quarantine import SqliteQuarantine
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore
from parcel_lakehouse.windows import WindowPublisher

RETRY = RetryPolicy(max_attempts=4, base_delay_s=0.01, max_delay_s=0.05)
PAUSE = False


def step(n, title):
    if PAUSE:
        input("\n[Enter] ")
    print(f"\n=== {n}) {title} ===")


def main() -> None:
    global PAUSE
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, default=Path("data/demo"))
    ap.add_argument("--pause", action="store_true")
    a = ap.parse_args()
    PAUSE = a.pause
    logging.basicConfig(level=logging.CRITICAL)
    shutil.rmtree(a.out, ignore_errors=True)
    a.out.mkdir(parents=True)
    t_all = time.perf_counter()

    step(1, "the operational database writes state + event in ONE transaction (outbox)")
    db = a.out / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(n_packages=800, max_events=4_000,
                                              p_late_delivery_report=0.05))
    print("  ", c.execute("SELECT count(*) AS packages FROM packages").fetchone()[0], "packages,",
          c.execute("SELECT count(*) FROM outbox").fetchone()[0], "outbox events (fictional)")
    pkg = c.execute("SELECT package_id FROM outbox GROUP BY 1 HAVING count(*) >= 5 LIMIT 1").fetchone()[0]
    for r in c.execute("SELECT entity_version, event_type, event_time, json_extract(payload,'$.status')"
                       " FROM outbox WHERE package_id = ? ORDER BY entity_version", (pkg,)):
        print(f"     {pkg} v{r[0]} {r[1]:<25} {r[2]}  {r[3]}")
    c.close()

    step(2, "ingest through an unreliable transport, and crash after an Iceberg commit")
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(a.out / "lake"))
    state, q = StateStore(a.out / "state.db"), SqliteQuarantine(a.out / "state.db")

    def run(**k):
        p = Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), PipelineConfig(batch_size=200, **k),
                     chaos.ChaosConfig(), quarantine=q, retry=RETRY, state=state)
        try:
            p.run()
        except opdb.SimulatedCrash as e:
            print(f"   CRASH: {e}")
        return p.metrics.report()
    r1 = run(crash_after_sink_commit_batch=5)
    print(f"   transport chaos so far: {r1['duplicates_dropped']} duplicates dropped, "
          f"{r1['rejected']} malformed rejected")
    print("   ledger:", [(r["batch_id"], r["status"]) for r in state.ledger("raw_ingest")][-2:])

    step(3, "restart: recovery asks Iceberg for commit evidence before reading anything")
    r2 = run()
    print("   settled:", [(r["batch_id"], r["status"]) for r in state.ledger("raw_ingest")
                         if r["status"] != "COMMITTED"])
    ids = Counter(table.refresh().scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist())
    c = opdb.connect(db)
    outbox = {e["event_id"] for e in opdb.iter_outbox_events(c)}
    c.close()
    print(f"   raw rows {sum(ids.values())}, distinct event_ids {len(ids)}, "
          f"duplicated ids {sum(1 for n in ids.values() if n > 1)}; backlog {r2['backlog_end']}")
    print(f"   = {len(outbox & set(ids))} of {len(outbox)} outbox events + {len(set(ids) - outbox)} "
          f"conflicting copies the chaotic transport invented (new ids, same version: M8 marks them CONFLICT)")
    print("   quarantine:", dict(sqlite3.connect(a.out / "state.db").execute(
        "SELECT reason, count(*) FROM quarantine GROUP BY 1").fetchall()))

    step(4, "projections in DuckDB, ordered by entity_version (not arrival order)")
    proj = Projector(a.out / "projections.duckdb", table)
    proj.apply_incremental()
    print("  ", proj.sql("SELECT status, count(*) FROM current_status GROUP BY 1 ORDER BY 2 DESC"))
    cols = [d[0] for d in proj.con.execute("SELECT * FROM delivery_metrics").description]
    print("  ", dict(zip(cols, proj.sql("SELECT * FROM delivery_metrics")[0])))

    step(5, "event-time daily windows: PROVISIONAL until the watermark passes + lateness")
    pub = WindowPublisher(a.out / "published.duckdb", proj)
    rep = pub.publish()
    print(f"   watermark {rep.watermark}; {len(rep.new)} windows published")
    for r in pub.sql("SELECT window_start, status, delivered, round(avg_hours, 1) FROM latest_windows ORDER BY 1"):
        print("    ", r)

    step(6, "a person resolves the conflicts by writing CONFLICT_RESOLVED events (contract v3)")
    conflicts = proj.sql("SELECT package_id, entity_version, statuses FROM version_conflicts ORDER BY ALL")
    at_current = proj.sql("SELECT count(*) FROM current_status WHERE status = 'CONFLICT'")[0][0]
    print(f"   {len(conflicts)} conflicting versions: {at_current} at a package's current version (shown as"
          f" CONFLICT), {len(conflicts) - at_current} in older history (packages_with_unclean_history)")
    c = opdb.connect(db)
    for i, (pkg, v, statuses) in enumerate(conflicts):   # simulated operator: checks the source, decides
        truth = c.execute("SELECT event_id, json_extract(payload, '$.status') FROM outbox"
                          " WHERE package_id = ? AND entity_version = ?", (pkg, v)).fetchone()
        opdb.record_conflict_resolution(c, pkg, v, truth[0], reason="matches the courier scan log",
                                        decided_by="ops-analyst-07")
        if i < 5:
            print(f"   {pkg} v{v}: candidates {statuses} -> decided {truth[1]}")
    if len(conflicts) > 5:
        print(f"   ... {len(conflicts) - 5} more decisions")
    c.close()
    r3 = run()                               # decisions travel the same path as every other event
    proj.apply_incremental()
    print("  ", proj.sql("SELECT conflicts, conflicts_resolved, delivered FROM delivery_metrics"),
          "(conflicts, resolved, delivered)")
    rep2 = pub.publish()
    for ws, *_ in rep2.restated:
        why = pub.sql("SELECT reason FROM latest_windows WHERE window_start = ?", [ws])[0][0]
        print(f"   RESTATED {ws}: {why}")
    print(f"   provisional days updated quietly: {[str(u) for u in rep2.updated]};"
          f" watermark unchanged: {rep2.watermark == rep.watermark}")

    step(7, "observability: one report per run, health checks")
    obs.record_run(a.out / "state.db", "raw_ingest", r2)
    print("   run 1:", [(n, lvl) for n, lvl, _ in obs.health(r1) if lvl != "OK"] or "all OK")
    print("   run 2:", [(n, lvl) for n, lvl, _ in obs.health(r2) if lvl != "OK"] or "all OK")
    print("   run 3:", [(n, lvl) for n, lvl, _ in obs.health(r3) if lvl != "OK"] or "all OK")

    step(8, "maintenance keeps disk bounded; nothing is lost")
    before = mt.dir_size(a.out / "lake")
    mt.compact(table, min_files=4)
    proj.apply_incremental()
    mt.expire(table, keep_last=2, protect={proj._progress()[0]})
    mt.remove_orphans(table, older_than=timedelta(0))      # demo only: no writer is running
    pruned = mt.prune_seen_events(state, "raw_ingest")
    after = mt.dir_size(a.out / "lake")
    ref = Projector(a.out / "rebuild.duckdb", table.refresh())
    ref.rebuild()
    print(f"   lake {before[0]} files / {before[1] // 1024} KB -> {after[0]} files / {after[1] // 1024} KB;"
          f" dedupe ids forgotten (all <= checkpoint): {pruned}")
    print(f"   incremental projection == full rebuild: "
          f"{proj.fingerprint('current_status') == ref.fingerprint('current_status')}")
    proj.close()
    ref.close()
    print(f"\ndone in {time.perf_counter() - t_all:.1f}s. Inspect: {a.out}/")


if __name__ == "__main__":
    main()
