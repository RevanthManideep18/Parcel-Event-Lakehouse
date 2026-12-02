"""Milestone 5 demo: quarantine, retries, poison isolation, fail-closed stops.

Run:  .venv/bin/python -m parcel_lakehouse.m05_demo
Every scenario stops by itself. State is in data/m05/ (op.db, state.db, lake/).
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
from pathlib import Path

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.quarantine import CONTRACT, SINK_REJECTED, SqliteQuarantine
from parcel_lakehouse.resilience import CircuitOpen, FaultInjectingSink, RetriesExhausted, RetryPolicy

POISON_PKG = "PKG-000123"   # pretend the sink can't store this package's rows


def hr(t):
    print(f"\n=== {t} ===")


def line(m):
    print(f"  deliveries {m.deliveries_consumed}  written {m.valid}  "
          f"quarantined: contract={m.quarantined_contract} sink={m.quarantined_sink}  "
          f"retries={m.sink_retries}  splits={m.sink_splits}  commits={m.sink_commits_ok}")
    print(f"  stop reason: {m.stop_reason}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m05"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.ERROR, format="  [log] %(levelname)s %(message)s")
    shutil.rmtree(a.out, ignore_errors=True)
    a.out.mkdir(parents=True)
    db = a.out / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(n_packages=400, max_events=2_000))
    c.close()
    retry = RetryPolicy(max_attempts=4, base_delay_s=0.02, max_delay_s=0.2)
    q = SqliteQuarantine(a.out / "state.db")
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(a.out / "lake"))

    # 1) flaky sink + poison rows + the usual chaos, into real Iceberg
    hr("1) chaos + flaky sink (every 3rd write fails twice) + poison package, into Iceberg")
    sink = FaultInjectingSink(lakehouse.IcebergSink(table, run_id="m5run01"),
                              transient_every=3, transient_times=2,
                              poison=lambda r: r["package_id"] == POISON_PKG)
    m = Pipeline(db, sink, PipelineConfig(batch_size=200), quarantine=q, retry=retry).run()
    line(m)
    print(f"  injected: transient={sink.injected_transient} permanent={sink.injected_permanent}")
    poison_in_table = table.scan(row_filter=f"package_id == '{POISON_PKG}'").to_arrow().num_rows
    print(f"  Iceberg rows {table.scan().to_arrow().num_rows} == written {m.valid}; "
          f"{POISON_PKG} rows in table: {poison_in_table}")
    parts = [s["batch_id"] for s in lakehouse.snapshot_rows(table) if "." in s["batch_id"]]
    print(f"  sub-batch commits made while isolating poison: {parts}")

    hr("2) what is in the quarantine (state.db)")
    for r in q.summary():
        print(f"  {r['reason']:<13} {r['rows']:>3} rows  seen {r['seen']:>3}x  {r['error_codes'][:70]}")
    sample = q.rows(SINK_REJECTED)[0]
    print(f"  sample SINK_REJECTED: package={sample['package_id']} event={sample['event_id'][:8]}… "
          f"error={json.loads(sample['error_codes'])[0][:60]}")
    sample = next(r for r in q.rows(CONTRACT) if json.loads(r["error_codes"]) == ["NOT_JSON"])
    print(f"  sample CONTRACT NOT_JSON: event_id recovered from broken text = "
          f"{sample['event_id']}, package_id = {sample['package_id']} (cut off)\n"
          f"    raw={sample['raw'][:70]!r}…")

    hr("3) same input again: quarantine is idempotent")
    before = q.count()
    Pipeline(db, lakehouse.IcebergSink(table, run_id="m5run02"),
             PipelineConfig(batch_size=200), quarantine=q, retry=retry).run()
    print(f"  quarantine rows {before} -> {q.count()} (seen_count went up instead)")
    print("  (Iceberg got every valid row AGAIN: that's the M6 problem — dedupe + checkpoints)")

    hr("4) sink down for good: retries run out -> pipeline STOPS (fail closed)")
    p = Pipeline(db, FaultInjectingSink(lakehouse.IcebergSink(table), always_transient=True),
                 PipelineConfig(batch_size=200), quarantine=q, retry=retry)
    try:
        p.run()
    except RetriesExhausted as e:
        print(f"  RetriesExhausted: {e}")
    line(p.metrics)
    print("  nothing skipped: every row is still in the outbox for the next run")

    hr("5) every row 'poison' (a systemic fault): the circuit breaker stops it")
    q2 = SqliteQuarantine(a.out / "state_breaker.db")
    p = Pipeline(db, FaultInjectingSink(lakehouse.IcebergSink(table), poison=lambda r: True),
                 PipelineConfig(batch_size=200), quarantine=q2, retry=retry)
    try:
        p.run()
    except CircuitOpen as e:
        print(f"  CircuitOpen: {e}")
    print(f"  quarantined before stopping: {q2.count()} (not 2,000)")
    q.close()
    q2.close()


if __name__ == "__main__":
    main()
