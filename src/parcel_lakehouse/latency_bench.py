"""Steady-state end-to-end latency in WATCH mode (after M12).

The M12 benchmark pre-filled the outbox, so its "latency" was mostly backlog age. Here a
producer thread writes at a fixed rate WHILE the pipeline runs in watch mode, the way a live
system would, and latency is measured from outside the pipeline, exactly:

    end-to-end     = Iceberg snapshot commit time (found via the row's batch_id)
                     - outbox created_at (when the source committed the event)
    = wait         = ingestion_time - created_at  (poll interval + waiting for the batch to fill/time out)
    + commit       = snapshot time - ingestion_time  (validate, dedupe, state, Iceberg write)

The first `warmup_s` seconds are dropped (startup: catalog, recovery, imports).

Transport chaos is OFF by default: its reorder buffer holds each delivery until up to
`reorder_window` LATER positions have been read -- a delay counted in events, not seconds,
so at 2.8 events/s it adds up to 7 s that is the simulation, not the pipeline. One case keeps
it on to show exactly that.

Run:  caffeinate -i -s .venv/bin/python -m parcel_lakehouse.latency_bench    (~3 min, stops itself)
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sqlite3
import statistics
import threading
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

from parcel_lakehouse import chaos, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

CHAOS_OFF = chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0, reorder_window=0)
MAX_EVENTS = 10_000


@dataclass(frozen=True)
class Case:
    name: str
    rate: float              # events per second written by the producer
    seconds: float           # how long the producer writes
    batch_size: int
    max_wait_s: float
    poll_s: float
    chaos_on: bool = False


CASES = [
    Case("M12 Q2: 10k/hour, wait 4 s", 2.8, 40, 1000, 4.0, 0.2),
    Case("same, transport chaos ON", 2.8, 40, 1000, 4.0, 0.2, chaos_on=True),
    Case("50/s, defaults", 50, 20, 200, 0.5, 0.2),
    Case("50/s, low latency", 50, 20, 200, 0.1, 0.05),
    Case("400/s, size-triggered", 400, 20, 200, 0.5, 0.2),
]


def pct(xs: list[float], q: float) -> float:
    s = sorted(xs)
    return s[min(len(s) - 1, max(0, round(q * (len(s) - 1))))]


def run_case(root: Path, case: Case, warmup_s: float = 3.0) -> dict:
    n_events = int(case.rate * case.seconds)
    if n_events > MAX_EVENTS:
        raise ValueError(f"{case.name}: {n_events} events > cap {MAX_EVENTS}")
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    db = root / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    c.close()
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    drain = case.max_wait_s + case.poll_s + 2.0
    p = Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
                 PipelineConfig(batch_size=case.batch_size, batch_max_wait_s=case.max_wait_s,
                                poll_interval_s=case.poll_s, watch=True,
                                watch_seconds=case.seconds + drain),
                 chaos.ChaosConfig() if case.chaos_on else CHAOS_OFF,
                 retry=RetryPolicy(max_attempts=4, base_delay_s=0.01, max_delay_s=0.05),
                 state=StateStore(root / "state.db"))
    errors: list[BaseException] = []

    def consume():
        try:
            p.run()
        except BaseException as e:  # noqa: BLE001 — reported below
            errors.append(e)

    t = threading.Thread(target=consume)
    t.start()
    time.sleep(1.0)                       # let the pipeline open the catalog before we start the clock
    w = opdb.connect(db)
    started = datetime.now(timezone.utc)
    t0 = time.monotonic()
    for i in range(n_events):             # a paced producer: event i is due at t0 + i/rate
        delay = t0 + i / case.rate - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        opdb.record_status_change(w, f"PKG-{i:06d}", "CREATED", event_time=opdb.utc_now_iso())
    produced_s = time.monotonic() - t0
    w.close()
    t.join()
    if errors:
        raise errors[0]

    created = dict(sqlite3.connect(db).execute("SELECT event_id, created_at FROM outbox"))
    t_ = table.refresh()
    commit_ms = {s.summary.additional_properties.get("pel.batch_id"): s.timestamp_ms for s in t_.snapshots()}
    rows = t_.scan(selected_fields=("event_id", "batch_id", "ingestion_time")).to_arrow().to_pylist()
    cutoff = started + timedelta(seconds=warmup_s)
    e2e, wait, commit = [], [], []
    for r in rows:
        made = datetime.fromisoformat(created[r["event_id"]])
        if made < cutoff:
            continue
        done = datetime.fromtimestamp(commit_ms[r["batch_id"]] / 1000, timezone.utc)
        ing = r["ingestion_time"] if isinstance(r["ingestion_time"], datetime) \
            else datetime.fromisoformat(r["ingestion_time"])
        e2e.append((done - made).total_seconds())
        wait.append((ing - made).total_seconds())
        commit.append((done - ing).total_seconds())
    m = p.metrics
    snaps = len(t_.snapshots())
    return {
        **asdict(case), "events": n_events, "landed": len(rows),
        "landed_distinct": len({r["event_id"] for r in rows}), "measured": len(e2e),
        "producer_rate_actual": round(n_events / produced_s, 1), "commits": snaps,
        "snapshots_per_hour": round(snaps / produced_s * 3600),     # while producing (drain excluded)
        "e2e_p50_s": round(pct(e2e, 0.50), 3), "e2e_p95_s": round(pct(e2e, 0.95), 3),
        "e2e_p99_s": round(pct(e2e, 0.99), 3), "e2e_max_s": round(max(e2e), 3),
        "wait_mean_s": round(statistics.fmean(wait), 3), "commit_p95_s": round(pct(commit, 0.95), 3),
        # designed worst case: poll interval + whichever flush trigger fires first + the commit
        "bound_s": round(case.poll_s + min(case.max_wait_s, case.batch_size / case.rate)
                         + pct(commit, 0.95), 3),
        "histogram_p95_bucket_s": m.e2e_latency.quantile(0.95),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, default=Path("data/latency"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    results = []
    print(f"{'case':<30}{'rate':>6}{'meas':>6}{'p50 s':>8}{'p95 s':>8}{'p99 s':>8}{'max s':>8}"
          f"{'wait s':>8}{'commit95':>9}{'bound s':>8}{'snap/h':>8}")
    for i, case in enumerate(CASES):
        r = run_case(a.out / f"case{i}", case)
        results.append(r)
        print(f"{case.name:<30}{case.rate:>6}{r['measured']:>6}{r['e2e_p50_s']:>8}{r['e2e_p95_s']:>8}"
              f"{r['e2e_p99_s']:>8}{r['e2e_max_s']:>8}{r['wait_mean_s']:>8}{r['commit_p95_s']:>9}"
              f"{r['bound_s']:>8}{r['snapshots_per_hour']:>8}")
    (a.out / "results.json").write_text(json.dumps(results, indent=1, default=str))
    print(f"wrote {a.out / 'results.json'}")


if __name__ == "__main__":
    main()
