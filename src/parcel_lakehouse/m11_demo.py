"""Milestone 11 demo: observe a 10,000-event run (crash + recovery), then keep disk bounded.

Run:  caffeinate -i .venv/bin/python -m parcel_lakehouse.m11_demo
Stops by itself. Files: data/m11/ (logs/, state.db, metrics.prom, lake/, projections.duckdb).
"""

from __future__ import annotations

import argparse
import json
import logging
import resource
import shutil
import sqlite3
import time
from datetime import timedelta
from pathlib import Path

from parcel_lakehouse import chaos, generator, lakehouse, maintenance as mt, observability as obs, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.quarantine import SqliteQuarantine
from parcel_lakehouse.resilience import FaultInjectingSink, RetryPolicy
from parcel_lakehouse.state import StateStore

RETRY = RetryPolicy(max_attempts=4, base_delay_s=0.01, max_delay_s=0.05)
KEYS = ["stop_reason", "seconds", "backlog_start", "backlog_end", "throughput_per_s", "rows_written",
        "duplicates_dropped", "rejected", "sink_retries", "recovered_batches", "max_checkpoint_lag",
        "e2e_latency_p50_s", "e2e_latency_p95_s", "event_lateness_p95_h", "event_lateness_max_h",
        "sink_commit_p95_s", "max_queue_depth"]


def hr(t):
    print(f"\n=== {t} ===")


def kb(n):
    return f"{n / 1024:,.0f} KB"


def lake_disk(root: Path):
    n, b = mt.dir_size(root / "lake")
    return f"{n} files, {kb(b)}"


def run(db, table, root, cfg, sink=None):
    st = StateStore(root / "state.db")
    q = SqliteQuarantine(root / "state.db")
    p = Pipeline(db, sink or lakehouse.IcebergSink(table, run_id="raw_ingest"), cfg, chaos.ChaosConfig(),
                 quarantine=q, retry=RETRY, state=st)
    try:
        p.run()
    except Exception as e:  # noqa: BLE001 — the demo shows what the metrics say about failures
        print(f"  run ended with {type(e).__name__}: {e}")
    rep = p.metrics.report()
    rep["quarantine_rows"] = q.count()
    obs.record_run(root / "state.db", "raw_ingest", rep)
    obs.write_prometheus(root / "metrics.prom", rep, [p.metrics.e2e_latency, p.metrics.event_lateness,
                                                     p.metrics.sink_commit])
    return rep


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m11"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    shutil.rmtree(a.out, ignore_errors=True)
    a.out.mkdir(parents=True)
    obs.configure_event_log(a.out / "logs" / "events.jsonl", max_bytes=200_000, backups=3)
    db = a.out / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    t0 = time.perf_counter()
    generator.generate(c, generator.GenConfig(n_packages=2_000, max_events=10_000,
                                              p_late_delivery_report=0.05))
    print(f"generated 10,000 events in {time.perf_counter() - t0:.2f}s")
    c.close()
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(a.out / "lake"))

    hr("1) two runs at the 10,000-event cap: crash after a commit in batch 12, then a restart")
    flaky = FaultInjectingSink(lakehouse.IcebergSink(table, run_id="raw_ingest"),
                               transient_every=7, transient_times=1)
    r1 = run(db, table, a.out, PipelineConfig(batch_size=100, crash_after_sink_commit_batch=12), flaky)
    r2 = run(db, table, a.out, PipelineConfig(batch_size=100))
    print(f"  {'metric':<22}{'run 1 (crash)':>28}{'run 2 (restart)':>28}")
    for k in KEYS:
        print(f"  {k:<22}{str(r1[k])[:27]:>28}{str(r2[k])[:27]:>28}")
    print(f"  peak RSS of this whole process so far: {resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**20:.0f} MB")

    hr("2) health checks")
    for label, rep in (("run 1", r1), ("run 2", r2)):
        print(f"  {label}: " + "  ".join(f"{n}={lvl}" for n, lvl, _ in obs.health(rep)))
    print("  run 2 details:", [d for n, lvl, d in obs.health(r2) if lvl != "OK"])

    hr("3) the JSON event log (one example per kind) and its bounded files")
    files = sorted((a.out / "logs").glob("events.jsonl*"))
    seen = {}
    for f in files:
        for line in f.read_text().splitlines():
            doc = json.loads(line)
            seen.setdefault(doc["event"], line)
    for ev in ("run_started", "sink_retry", "batch_committed", "consumer_failed", "run_finished"):
        if ev in seen:
            print(f"  {seen[ev][:150]}{'…' if len(seen[ev]) > 150 else ''}")
    print(f"  log files: {[(f.name, kb(f.stat().st_size)) for f in files]}  (cap: 4 x 200 KB)")
    prom = (a.out / "metrics.prom").read_text().splitlines()
    print(f"  metrics.prom: {len(prom)} lines, e.g. "
          f"{[l for l in prom if l.startswith(('pel_rows_written', 'pel_e2e_latency_seconds_count', 'pel_backlog_end'))]}")

    hr("4) disk before maintenance (100-event batches => many small files)")
    proj = Projector(a.out / "projections.duckdb", table)
    proj.apply_incremental()
    rows_before = table.refresh().scan().to_arrow().num_rows
    print(f"  lake: {lake_disk(a.out)}; snapshots {len(table.snapshots())}; data files/day "
          f"{ {str(d): n for d, (n, _) in mt.files_per_day(table).items()} }")

    hr("5) maintenance: compact -> expire (protect the projector) -> remove orphans -> prune dedupe")
    t0 = time.perf_counter()
    comp = mt.compact(table, min_files=4)
    print(f"  compact: {comp.files_before} -> {comp.files_after} data files")
    applied = proj.apply_incremental()
    print(f"  projector after compaction: {applied} (compaction pairs skipped, nothing re-read)")
    exp = mt.expire(table, keep_last=5, protect={proj._progress()[0]})
    print(f"  expire: {len(exp)} snapshots removed, {len(table.refresh().snapshots())} kept")
    orph = mt.remove_orphans(table, older_than=timedelta(0))      # demo: no writer is running
    print(f"  orphans: {orph.deleted} files deleted, {kb(orph.bytes_freed)} freed")
    pruned = mt.prune_seen_events(StateStore(a.out / "state.db"), "raw_ingest", keep_batches=50)
    print(f"  dedupe index: {pruned} ids at or below the checkpoint forgotten (newest 50 batches kept as margin)")
    print(f"  maintenance took {time.perf_counter() - t0:.2f}s; lake now: {lake_disk(a.out)}")

    hr("5b) retention decides what can be reclaimed: every kept snapshot pins its files")
    def pinned():
        t_ = table.refresh()
        return (len(t_.snapshots()), t_.inspect.all_files().num_rows, t_.inspect.files().num_rows)
    print(f"  keep_last=5: snapshots {pinned()[0]}, data files referenced by ANY snapshot {pinned()[1]}, "
          f"by the current one {pinned()[2]}")
    mt.expire(table, keep_last=1, protect={proj._progress()[0]})
    orph2 = mt.remove_orphans(table, older_than=timedelta(0))
    print(f"  keep_last=1: snapshots {pinned()[0]}, data files referenced by ANY snapshot {pinned()[1]}; "
          f"{orph2.deleted} more files deleted ({kb(orph2.bytes_freed)}); lake now: {lake_disk(a.out)}")
    print("  (the price: no time travel or recovery evidence from snapshots before this point;"
          " the batch_id column keeps commit evidence working)")

    hr("6) nothing was lost")
    t = table.refresh()
    ref = Projector(a.out / "rebuild.duckdb", t)
    ref.rebuild()
    print(f"  rows {rows_before} -> {t.scan().to_arrow().num_rows}; projector == rebuild: "
          f"{all(proj.fingerprint(v) == ref.fingerprint(v) for v in ('proj_versions', 'current_status', 'delivery_metrics'))}")
    ev = lakehouse.IcebergSink(t, run_id="raw_ingest").committed_event_ids("raw_ingest-b000003")
    print(f"  commit evidence for an old batch (raw_ingest-b000003) still found: {len(ev)} rows")
    proj.close()
    ref.close()

    hr("7) bounded growth: 6 cycles of +800 events, with vs without maintenance")
    for label, maintain in (("without", False), ("with", True)):
        root = a.out / f"growth_{label}"
        root.mkdir()
        gdb = root / "op.db"
        c = opdb.connect(gdb)
        opdb.init_schema(c)
        c.close()
        tbl = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
        sizes = []
        for cycle in range(6):
            c = opdb.connect(gdb)
            for i in range(800):
                opdb.record_status_change(c, f"PKG-{cycle:01d}{i:05d}", "CREATED",
                                          event_time=f"2026-11-0{2 + cycle % 4}T{i % 24:02d}:00:00.000+00:00")
            c.close()
            Pipeline(gdb, lakehouse.IcebergSink(tbl, run_id="raw_ingest"), PipelineConfig(batch_size=50),
                     retry=RETRY, state=StateStore(root / "state.db")).run()
            if maintain:
                mt.compact(tbl, min_files=4)
                mt.expire(tbl, keep_last=3)
                mt.remove_orphans(tbl, older_than=timedelta(0))
            n, b = mt.dir_size(root / "lake")
            sizes.append(f"{n}f/{b // 1024}KB")
        print(f"  {label:<8} maintenance: {' -> '.join(sizes)}")


if __name__ == "__main__":
    main()
