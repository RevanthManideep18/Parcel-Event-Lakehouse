"""Milestone 6 demo: crash, restart from a checkpoint, no duplicates; then the M7 gap.

Run:  .venv/bin/python -m parcel_lakehouse.m06_demo
Everything stops by itself. State: data/m06/{op.db, state.db, lake/} and data/m06/gap/.
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sqlite3
from collections import Counter
from pathlib import Path

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.quarantine import SqliteQuarantine
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

CONSUMER = "raw_ingest"
RETRY = RetryPolicy(max_attempts=3, base_delay_s=0.01, max_delay_s=0.05)
CHAOS = chaos.ChaosConfig(p_duplicate=0.08)


class PowerCutSink(lakehouse.IcebergSink):
    """Real Iceberg sink that 'loses power' while writing one batch (before its commit)."""

    def __init__(self, table, at: int):
        super().__init__(table, run_id=CONSUMER)
        self.at = at

    def write_batch(self, n, events, part=""):
        if n == self.at:
            raise RuntimeError(f"power cut while writing batch {n}")
        super().write_batch(n, events, part)


def hr(t):
    print(f"\n=== {t} ===")


def iceberg_ids(table) -> list[str]:
    table = table.refresh()
    if table.current_snapshot() is None:
        return []
    return table.scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist()


def report(m, st, table, outbox_max):
    ids = iceberg_ids(table)
    cp = st.load_checkpoint(CONSUMER)
    print(f"  resumed from seq {m.resumed_from_seq}; read {m.outbox_rows_read} outbox rows; "
          f"batches {m.first_batch_no}..{m.first_batch_no + m.batches - 1 if m.batches else '-'}")
    print(f"  written {m.valid}  duplicates dropped {m.duplicates_dropped}  "
          f"contract-quarantined {m.quarantined_contract}")
    print(f"  checkpoint now: seq {cp.last_outbox_seq} of {outbox_max}, last batch {cp.last_batch_no}")
    print(f"  Iceberg: {len(ids)} rows, {len(set(ids))} distinct event_ids "
          f"-> {'NO duplicates' if len(ids) == len(set(ids)) else 'DUPLICATES!'}")


def setup(root: Path, max_events=2_000):
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    c = opdb.connect(root / "op.db")
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(n_packages=400, max_events=max_events))
    top = c.execute("SELECT max(outbox_seq) FROM outbox").fetchone()[0]
    c.close()
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    return root / "op.db", table, top


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m06"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    db, table, top = setup(a.out)
    cfg = PipelineConfig(batch_size=200)

    hr("1) first run: power cut while writing batch 6")
    st, q = StateStore(a.out / "state.db"), SqliteQuarantine(a.out / "state.db")
    p = Pipeline(db, PowerCutSink(table, at=6), cfg, CHAOS, quarantine=q, retry=RETRY,
                 state=st, consumer=CONSUMER)
    try:
        p.run()
    except RuntimeError as e:
        print(f"  CRASH: {e}")
    report(p.metrics, st, table, top)
    print(f"  (reader got to seq {p.metrics.last_outbox_seq}, but the checkpoint stays behind:"
          f" in-flight and late events are not safe yet)")

    hr("2) restart with a healthy sink (a new process, in effect)")
    st, q = StateStore(a.out / "state.db"), SqliteQuarantine(a.out / "state.db")
    m = Pipeline(db, lakehouse.IcebergSink(table, run_id=CONSUMER), cfg, CHAOS, quarantine=q,
                 retry=RETRY, state=st, consumer=CONSUMER).run()
    report(m, st, table, top)
    c = opdb.connect(db)
    source = {e["event_id"] for e in opdb.iter_outbox_events(c)}
    c.close()
    print(f"  every outbox event in Iceberg: {source <= set(iceberg_ids(table))}")

    hr("3) run again with nothing new")
    m = Pipeline(db, lakehouse.IcebergSink(table, run_id=CONSUMER), cfg, CHAOS, quarantine=q,
                 retry=RETRY, state=st, consumer=CONSUMER).run()
    print(f"  read {m.outbox_rows_read} rows, wrote {m.valid}, stop: {m.stop_reason}")

    hr("4) the app writes 50 more events; the next run picks up only those")
    c = opdb.connect(db)
    for i in range(50):
        opdb.record_status_change(c, f"PKG-7{i:05d}", "CREATED")
    top = c.execute("SELECT max(outbox_seq) FROM outbox").fetchone()[0]
    c.close()
    m = Pipeline(db, lakehouse.IcebergSink(table, run_id=CONSUMER), cfg, CHAOS, quarantine=q,
                 retry=RETRY, state=st, consumer=CONSUMER).run()
    report(m, st, table, top)

    hr("5) inside state.db")
    s = sqlite3.connect(a.out / "state.db")
    print("  checkpoints:", s.execute("SELECT consumer, last_outbox_seq, last_batch_no FROM checkpoints").fetchall())
    print("  seen_events:", s.execute("SELECT count(*) FROM seen_events").fetchone()[0],
          "| quarantine:", s.execute("SELECT reason, count(*) FROM quarantine GROUP BY 1").fetchall())
    print("  integrity:", s.execute("PRAGMA integrity_check").fetchone()[0])
    s.close()

    hr("6) the gap M6 does NOT close: crash AFTER the Iceberg commit, BEFORE the state commit")
    gdb, gtable, _ = setup(a.out / "gap")
    gst = StateStore(a.out / "gap" / "state.db")
    clean = chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0)
    try:
        Pipeline(gdb, lakehouse.IcebergSink(gtable, run_id=CONSUMER),
                 PipelineConfig(batch_size=200, crash_after_sink_commit_batch=4), clean,
                 retry=RETRY, state=gst, consumer=CONSUMER).run()
    except opdb.SimulatedCrash as e:
        print(f"  CRASH: {e}")
    print(f"  Iceberg has batch 4 ({len(iceberg_ids(gtable))} rows), "
          f"but state.db's checkpoint says last batch {gst.load_checkpoint(CONSUMER).last_batch_no}")
    Pipeline(gdb, lakehouse.IcebergSink(gtable, run_id=CONSUMER), PipelineConfig(batch_size=200),
             clean, retry=RETRY, state=StateStore(a.out / "gap" / "state.db"), consumer=CONSUMER).run()
    counts = Counter(iceberg_ids(gtable))
    twice = sum(1 for n in counts.values() if n > 1)
    print(f"  after restart: {sum(counts.values())} rows, {twice} event_ids stored TWICE "
          f"-> the M7 problem (two systems, no shared transaction)")
    snaps = [s_["batch_id"] for s_ in lakehouse.snapshot_rows(gtable)]
    print(f"  snapshot batch_ids: {snaps}")


if __name__ == "__main__":
    main()
