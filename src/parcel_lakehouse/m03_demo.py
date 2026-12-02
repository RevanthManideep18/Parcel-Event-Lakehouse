"""Milestone 3 demo: bounded run, backpressure run, explicit watch run.

Run:  .venv/bin/python -m parcel_lakehouse.m03_demo
      .venv/bin/python -m parcel_lakehouse.m03_demo --watch-seconds 5   # longer watch
All three scenarios stop by themselves.
"""

from __future__ import annotations

import argparse
import logging
import resource
import shutil
import threading
import time
from pathlib import Path

from parcel_lakehouse import generator, opdb
from parcel_lakehouse.pipeline import JsonlBatchSink, ListSink, Pipeline, PipelineConfig


def _fresh_db(path: Path, max_events: int):
    path.parent.mkdir(parents=True, exist_ok=True)
    for s in ("", "-wal", "-shm"):
        Path(f"{path}{s}").unlink(missing_ok=True)
    conn = opdb.connect(path)
    opdb.init_schema(conn)
    generator.generate(conn, generator.GenConfig(n_packages=400, max_events=max_events))
    return conn


def _report(title: str, m, extra: str = "") -> None:
    print(f"\n=== {title} ===")
    print(f"  stop reason          {m.stop_reason}")
    print(f"  outbox rows read     {m.outbox_rows_read}  (last seq {m.last_outbox_seq})")
    print(f"  deliveries consumed  {m.deliveries_consumed}  valid={m.valid} rejected={m.rejected}")
    print(f"  batches              {m.batches}  (largest {m.max_batch_len})")
    print(f"  max queue depth      {m.max_queue_depth}")
    print(f"  producer blocked     {m.producer_blocked_s:.2f} s   <- backpressure")
    print(f"  wall time            {m.seconds:.2f} s   throughput {m.deliveries_per_s:,.0f} deliveries/s")
    if extra:
        print(extra)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m03"))
    ap.add_argument("--max-events", type=int, default=2_000)
    ap.add_argument("--watch-seconds", type=float, default=3.0)
    ap.add_argument("-v", action="store_true", help="debug logging")
    a = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if a.v else logging.INFO,
                        format="%(asctime)s %(threadName)-9s %(message)s")
    shutil.rmtree(a.out / "batches", ignore_errors=True)
    db = a.out / "op.db"

    # 1) bounded, fast consumer -> stops when the outbox is drained
    _fresh_db(db, a.max_events).close()
    m1 = Pipeline(db, JsonlBatchSink(a.out / "batches"),
                  PipelineConfig(queue_maxsize=256, batch_size=200)).run()
    files = sorted((a.out / "batches").glob("batch-*.jsonl"))
    _report("1) bounded run, fast consumer", m1,
            f"  files written        {len(files)} in {a.out / 'batches'}")

    # 2) bounded, SLOW consumer + small queue -> producer must wait
    m2 = Pipeline(db, ListSink(), PipelineConfig(queue_maxsize=64, batch_size=50,
                                                 consumer_delay_s=0.03)).run()
    _report("2) bounded run, slow consumer (30 ms per batch), queue_maxsize=64", m2)

    # 3) explicit watch mode while the "app" keeps writing new events
    def app_writes_more(stop: threading.Event, written: list[int]):
        c = opdb.connect(db)
        for i in range(1, 101):
            if stop.is_set():
                break
            opdb.record_status_change(c, f"PKG-9{i:05d}", "CREATED",
                                      event_time=f"2026-11-06T10:{i % 60:02d}:00.000+00:00")
            written[0] += 1
            time.sleep(0.01)
        c.close()

    sink3, written, stop_app = ListSink(), [0], threading.Event()
    app = threading.Thread(target=app_writes_more, args=(stop_app, written), name="app")
    p3 = Pipeline(db, sink3, PipelineConfig(watch=True, watch_seconds=a.watch_seconds,
                                            batch_size=200, batch_max_wait_s=0.3))
    app.start()
    m3 = p3.run()
    stop_app.set()
    app.join()
    new_seen = len({r["package_id"] for r in sink3.rows if r["package_id"].startswith("PKG-9")})
    _report(f"3) WATCH mode for {a.watch_seconds}s while the app writes 100 new events", m3,
            f"  new events written during watch {written[0]}, seen by consumer {new_seen}")

    peak_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024 / 1024  # bytes on macOS
    print(f"\npeak memory (whole demo): {peak_mb:.0f} MB")


if __name__ == "__main__":
    main()
