"""Milestone 7 demo: crashes between Iceberg and SQLite, settled by ledger + commit evidence.

Run:  .venv/bin/python -m parcel_lakehouse.m07_demo
Each scenario uses its own folder under data/m07/ and stops by itself.
"""

from __future__ import annotations

import argparse
import collections
import logging
import shutil
import sqlite3
import time
from pathlib import Path

from pyiceberg.exceptions import CommitStateUnknownException

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

CONSUMER = "raw_ingest"
RETRY = RetryPolicy(max_attempts=3, base_delay_s=0.01, max_delay_s=0.05)
CHAOS = chaos.ChaosConfig(p_duplicate=0.05)
CFG = PipelineConfig(batch_size=200)


def hr(t):
    print(f"\n=== {t} ===")


def setup(root: Path):
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    c = opdb.connect(root / "op.db")
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(n_packages=400, max_events=2_000))
    ids = {e["event_id"] for e in opdb.iter_outbox_events(c)}
    c.close()
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    return root / "op.db", table, ids


def pipe(root, db, sink, cfg=CFG):
    return Pipeline(db, sink, cfg, CHAOS, retry=RETRY, state=StateStore(root / "state.db"),
                    consumer=CONSUMER)


def verdict(table, source_ids):
    t = table.refresh()
    ids = t.scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist()
    dup = sum(1 for n in collections.Counter(ids).values() if n > 1)
    return (f"Iceberg {len(ids)} rows, {dup} event_ids twice, "
            f"all outbox events present: {source_ids <= set(ids)}")


def ledger_rows(root, last=3):
    s = sqlite3.connect(root / "state.db")
    rows = s.execute("SELECT batch_id, status, planned_rows, watermark_after, note FROM batch_ledger"
                     " ORDER BY batch_no").fetchall()
    s.close()
    return rows[-last:]


class DieBeforeCommit(lakehouse.IcebergSink):
    def __init__(self, table, at):
        super().__init__(table, run_id=CONSUMER)
        self.at = at

    def write_batch(self, n, events, part=""):
        if n == self.at:
            raise RuntimeError(f"power cut before committing batch {n}")
        super().write_batch(n, events, part)


def patch_commit(table, exc, land):
    real = table.catalog.commit_table
    left = [1]

    def patched(*a, **k):
        if left[0]:
            left[0] -= 1
            if land:
                real(*a, **k)
            raise exc
        return real(*a, **k)
    table.catalog.commit_table = patched


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m07"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.CRITICAL)

    # 1 -----------------------------------------------------------------------------
    hr("1) crash AFTER the Iceberg commit of batch 4, BEFORE the SQLite state commit")
    root = a.out / "after_commit"
    db, table, src = setup(root)
    try:
        pipe(root, db, lakehouse.IcebergSink(table, run_id=CONSUMER),
             PipelineConfig(batch_size=200, crash_after_sink_commit_batch=4)).run()
    except opdb.SimulatedCrash as e:
        print(f"  CRASH: {e}")
    st = StateStore(root / "state.db")
    print(f"  ledger (tail): {ledger_rows(root)}")
    print(f"  checkpoint: {st.load_checkpoint(CONSUMER).last_outbox_seq}  "
          f"| evidence in Iceberg snapshots for {CONSUMER}-b000004: "
          f"{lakehouse.IcebergSink(table, run_id=CONSUMER).evidence_snapshots(f'{CONSUMER}-b000004')}")
    m = pipe(root, db, lakehouse.IcebergSink(table, run_id=CONSUMER)).run()
    print(f"  restart -> recovery: {[(r.batch_id, r.status, f'{r.found}/{r.planned}') for r in m.recovered]}")
    print(f"  resumed from seq {m.resumed_from_seq}, first new batch {m.first_batch_no}")
    print(f"  {verdict(table, src)}")

    # 2 -----------------------------------------------------------------------------
    hr("2) crash AFTER the intent was written, BEFORE the Iceberg commit of batch 3")
    root = a.out / "before_commit"
    db, table, src = setup(root)
    try:
        pipe(root, db, DieBeforeCommit(table, at=3)).run()
    except RuntimeError as e:
        print(f"  CRASH: {e}")
    m = pipe(root, db, lakehouse.IcebergSink(table, run_id=CONSUMER)).run()
    print(f"  restart -> recovery: {[(r.batch_id, r.status, f'{r.found}/{r.planned}') for r in m.recovered]}")
    snaps = [s["batch_id"] for s in lakehouse.snapshot_rows(table)]
    print(f"  snapshot batch_ids: {snaps[:2]} ... {snaps[2:4]} ...  (b000003 never reused)")
    print(f"  {verdict(table, src)}")

    # 3 -----------------------------------------------------------------------------
    for land in (True, False):
        hr(f"3{'a' if land else 'b'}) CommitStateUnknown on batch 1; the commit "
           f"{'DID' if land else 'did NOT'} land")
        root = a.out / f"unknown_{'landed' if land else 'lost'}"
        db, table, src = setup(root)
        patch_commit(table, CommitStateUnknownException("connection lost mid-commit"), land)
        m = pipe(root, db, lakehouse.IcebergSink(table, run_id=CONSUMER)).run()
        print(f"  retries {m.sink_retries}, stop: {m.stop_reason}")
        print(f"  {verdict(table, src)}")

    # 4 -----------------------------------------------------------------------------
    hr("4) an error raised AFTER a successful commit: with vs without the evidence check")
    root = a.out / "error_after_commit"
    db, table, src = setup(root)
    patch_commit(table, OSError("socket closed after commit"), land=True)
    pipe(root, db, lakehouse.IcebergSink(table, run_id=CONSUMER)).run()
    print(f"  with evidence check   : {verdict(table, src)}")

    class Blind(lakehouse.IcebergSink):          # same sink, but cannot answer "did it land?"
        committed_event_ids = property(lambda self: (_ for _ in ()).throw(AttributeError()))
    root = a.out / "error_after_commit_blind"
    db, table, src = setup(root)
    patch_commit(table, OSError("socket closed after commit"), land=True)
    pipe(root, db, Blind(table, run_id=CONSUMER)).run()     # same state + dedupe as above
    print(f"  without evidence check: {verdict(table, src)}")
    print("  (dedupe runs BEFORE the write, so it cannot stop a retry from re-committing)")

    # 5 -----------------------------------------------------------------------------
    hr("5) cost of the protocol (2,000 events, real Iceberg; 3 runs each, best time)")
    for label, with_state in (("no state (M5 style)", False), ("ledger + evidence (M7)", True)):
        best = 1e9
        for i in range(3):
            root = a.out / f"bench_{with_state}_{i}"
            db, table, _ = setup(root)
            sink = lakehouse.IcebergSink(table, run_id=CONSUMER)
            t0 = time.perf_counter()
            if with_state:
                pipe(root, db, sink).run()
            else:
                Pipeline(db, sink, CFG, CHAOS, retry=RETRY).run()
            best = min(best, time.perf_counter() - t0)
        print(f"  {label:<24} {best:.2f} s")
    for i in range(3):
        for flag in (False, True):
            shutil.rmtree(a.out / f"bench_{flag}_{i}", ignore_errors=True)


if __name__ == "__main__":
    main()
