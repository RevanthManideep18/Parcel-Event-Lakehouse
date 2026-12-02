"""Milestone 9 demo: daily delivery numbers over event time, published while data trickles in.

Run:  caffeinate -i .venv/bin/python -m parcel_lakehouse.m09_demo
The outbox is processed in 7 slices ("time passes"); after each slice the projection is
updated and THREE publishers with different lateness allowances publish side by side.
Stops by itself. Files: data/m09/.
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sqlite3
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.state import StateStore
from parcel_lakehouse.windows import WindowPolicy, WindowPublisher

ALLOWANCES = {"0h": 0, "12h": 12, "48h": 48}
MAIN = "12h"


def hr(t):
    print(f"\n=== {t} ===")


def truth_per_day(db: Path) -> dict:
    """Deliveries per event day straight from the system of record."""
    c = sqlite3.connect(db)
    final = dict(c.execute("SELECT package_id, status FROM packages"))
    last = {}
    for pkg, v, t, p in c.execute("SELECT package_id, entity_version, event_time, payload FROM outbox"):
        if json.loads(p)["status"] == "DELIVERED" and v > last.get(pkg, (0, ""))[0]:
            last[pkg] = (v, t)
    return Counter(datetime.fromisoformat(last[p][1]).date() for p, s in final.items() if s == "DELIVERED")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m09"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    shutil.rmtree(a.out, ignore_errors=True)
    a.out.mkdir(parents=True)
    db = a.out / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(n_packages=400, max_events=2_000,
                                              p_late_delivery_report=0.15, p_correction=0.10))
    top = c.execute("SELECT max(outbox_seq) FROM outbox").fetchone()[0]
    c.close()

    hr("1) the source: some delivery scans were uploaded hours late")
    c = sqlite3.connect(db)
    rows = c.execute("SELECT outbox_seq, event_time, created_at, payload, event_type FROM outbox"
                     " ORDER BY outbox_seq").fetchall()
    running_max, late = "", []
    for seq, et, _, p, etype in rows:
        if et < running_max:
            late.append((json.loads(p)["status"], etype))
        running_max = max(running_max, et)
    print(f"  {top} outbox rows; {len(late)} recorded after a LATER event: {Counter(late)}")

    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(a.out / "lake"))
    proj = Projector(a.out / "projections.duckdb", table)
    pubs = {k: WindowPublisher(a.out / f"published_{k}.duckdb", proj,
                               WindowPolicy(allowed_lateness=timedelta(hours=h)))
            for k, h in ALLOWANCES.items()}

    hr(f"2) 7 publishes while data arrives (allowance {MAIN}); day: version status delivered")
    days_seen: list = []
    for i, cut in enumerate(range(300, top + 300, 300), start=1):
        Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
                 PipelineConfig(batch_size=200, max_outbox_seq=min(cut, top)), chaos.ChaosConfig(),
                 state=StateStore(a.out / "state.db")).run()
        proj.apply_incremental()
        reps = {k: p.publish() for k, p in pubs.items()}
        latest = pubs[MAIN].sql("SELECT window_start, version, status, delivered FROM latest_windows ORDER BY 1")
        days_seen = [r[0] for r in latest]
        cells = "  ".join(f"{d:%m-%d}: v{v} {s[:5]:<5} {n:>3}" for d, v, s, n in latest)
        print(f"  #{i} W={reps[MAIN].watermark:%m-%d %H:%M}  {cells}")

    hr(f"3) the restatement log ({MAIN} allowance): nothing published as FINAL was edited in place")
    for ws, v, status, n, reason in pubs[MAIN].sql(
            "SELECT window_start, version, status, delivered, reason FROM window_versions"
            " WHERE status = 'RESTATED' OR (status = 'FINAL') ORDER BY window_start, version"):
        print(f"  {ws}  v{v} {status:<9} {n:>3}  {reason}")

    hr("4) policy comparison per day: drop-after-close vs restate vs the source of truth")
    truth = truth_per_day(db)
    first_final = dict(pubs[MAIN].sql(
        "SELECT window_start, delivered FROM window_versions WHERE status = 'FINAL'"))
    latest = dict(pubs[MAIN].sql("SELECT window_start, delivered FROM latest_windows"))
    conflicts = proj.sql("SELECT count(*) FROM current_status WHERE status = 'CONFLICT'")[0][0]
    print(f"  {'day':<11}{'dropped late':>13}{'restated':>10}{'truth':>7}")
    for d in sorted(days_seen):
        print(f"  {d!s:<11}{first_final.get(d, '-')!s:>13}{latest.get(d, 0):>10}{truth.get(d, 0):>7}")
    print(f"  (restated < truth only where packages are in CONFLICT: {conflicts} in total, M8 policy)")

    hr("5) the lateness-allowance trade-off, same data, three publishers")
    print(f"  {'allowance':<10}{'restatements':>13}{'days final':>11}{'publishes until a day is final (avg)':>39}")
    for k, p in pubs.items():
        n_rest = p.sql("SELECT count(*) FROM window_versions WHERE status = 'RESTATED'")[0][0]
        fin = p.sql("""SELECT window_start, min(publish_no) FROM window_versions
                       WHERE status IN ('FINAL') GROUP BY 1""")
        first = dict(p.sql("SELECT window_start, min(publish_no) FROM window_versions GROUP BY 1"))
        waits = [pn - first[d] for d, pn in fin]
        avg = f"{sum(waits) / len(waits):.1f}" if waits else "-"
        print(f"  {k:<10}{n_rest:>13}{len(fin):>11}{avg:>39}")

    hr("6) convergence: latest published numbers == one computation over all data")
    ref_proj = Projector(a.out / "ref.duckdb", table)
    ref_proj.rebuild()
    ref = WindowPublisher(a.out / "ref_published.duckdb", ref_proj)
    ref.publish()
    q = "SELECT window_start, delivered, avg_hours, revoked, packages FROM latest_windows ORDER BY 1"
    for k, p in pubs.items():
        print(f"  allowance {k:<4} converged: {p.sql(q) == ref.sql(q)}")
    print(f"  and publishing again changes nothing: {not pubs[MAIN].publish().changed}")


if __name__ == "__main__":
    main()
