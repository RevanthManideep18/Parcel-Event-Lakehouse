"""Milestone 11: logs, metrics and health checks. All of it bounded in memory and on disk.

  * Histogram       fixed buckets (like Prometheus): memory does not grow with event count
  * JSON event log  one JSON object per line, rotated at max_bytes x backups (bounded disk)
  * run_metrics     one row per run in state.db, oldest pruned beyond KEEP_RUNS
  * metrics.prom    Prometheus text format, rewritten atomically after each run
  * health()        thresholds -> OK / WARN / CRIT per check

Definitions used everywhere (so dashboards and docs agree):
  backlog              outbox rows after the checkpoint (= not yet durably handled)
  backlog_age_s        wall-clock age of the oldest of those rows (from outbox.created_at)
  e2e_latency_s        sink commit time - outbox.created_at, per written row ("source to lake")
  event_lateness_h     how far behind the newest event_time seen so far an event arrived
                       (the out-of-orderness that M9's watermark must absorb)
  throughput           deliveries consumed per second of run wall time
"""

from __future__ import annotations

import bisect
import json
import logging
import logging.handlers
import math
import os
import sqlite3
from dataclasses import dataclass
from pathlib import Path

KEEP_RUNS = 500


class Histogram:
    def __init__(self, name: str, buckets: tuple[float, ...], help_: str = ""):
        self.name, self.help = name, help_
        self.buckets = tuple(sorted(buckets))
        self.counts = [0] * (len(self.buckets) + 1)        # last = +Inf
        self.count = 0
        self.sum = 0.0
        self.max = -math.inf

    def observe(self, v: float) -> None:
        self.counts[bisect.bisect_left(self.buckets, v)] += 1
        self.count += 1
        self.sum += v
        self.max = max(self.max, v)

    def quantile(self, q: float) -> float | None:
        """Upper bound of the bucket holding the q-quantile (what Prometheus can tell you)."""
        if not self.count:
            return None
        rank, seen = q * self.count, 0
        for i, c in enumerate(self.counts):
            seen += c
            if seen >= rank:
                return self.buckets[i] if i < len(self.buckets) else self.max
        return self.max

    def summary(self) -> dict:
        return {"count": self.count, "p50": self.quantile(0.5), "p95": self.quantile(0.95),
                "max": None if self.count == 0 else round(self.max, 4)}

    def prom_lines(self) -> list[str]:
        out = [f"# HELP {self.name} {self.help}", f"# TYPE {self.name} histogram"]
        cum = 0
        for b, c in zip(self.buckets, self.counts):
            cum += c
            out.append(f'{self.name}_bucket{{le="{b}"}} {cum}')
        out.append(f'{self.name}_bucket{{le="+Inf"}} {self.count}')
        out += [f"{self.name}_sum {self.sum:.6f}", f"{self.name}_count {self.count}"]
        return out


def latency_histogram() -> Histogram:
    return Histogram("pel_e2e_latency_seconds", (0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300),
                     "outbox commit -> lake commit, per written row")


def lateness_histogram() -> Histogram:
    return Histogram("pel_event_lateness_hours", (0, 0.5, 1, 2, 6, 12, 24, 48, 96),
                     "newest event_time seen minus this event's event_time, at arrival")


def batch_histogram() -> Histogram:
    return Histogram("pel_sink_commit_seconds", (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 5),
                     "duration of one sink write (incl. retries)")


# ---------------------------------------------------------------- JSON event log
class _JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        doc = {"ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S") + f".{int(record.msecs):03d}",
               "level": record.levelname, "event": record.getMessage()}
        doc.update(getattr(record, "fields", {}))
        return json.dumps(doc, default=str, separators=(",", ":"))


EVENT_LOG = logging.getLogger("parcel.events")
EVENT_LOG.addHandler(logging.NullHandler())   # silent unless configured
EVENT_LOG.propagate = False


def configure_event_log(path: str | Path, max_bytes: int = 1_000_000, backups: int = 3) -> None:
    """Rotate at max_bytes, keep `backups` old files: at most (backups+1) x max_bytes on disk."""
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    for h in list(EVENT_LOG.handlers):
        if isinstance(h, logging.handlers.RotatingFileHandler):
            EVENT_LOG.removeHandler(h)
            h.close()
    h = logging.handlers.RotatingFileHandler(path, maxBytes=max_bytes, backupCount=backups)
    h.setFormatter(_JsonFormatter())
    EVENT_LOG.addHandler(h)
    EVENT_LOG.setLevel(logging.INFO)


def emit(event: str, level: int = logging.INFO, **fields) -> None:
    EVENT_LOG.log(level, event, extra={"fields": fields})


# ---------------------------------------------------------------- run metrics in state.db
RUN_SCHEMA = """
CREATE TABLE IF NOT EXISTS run_metrics (
    run_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    consumer     TEXT NOT NULL,
    finished_at  TEXT NOT NULL,
    report       TEXT NOT NULL CHECK (json_valid(report))
) STRICT;
"""


def record_run(state_db: str | Path, consumer: str, report: dict) -> None:
    from parcel_lakehouse.opdb import utc_now_iso
    c = sqlite3.connect(state_db, autocommit=True)
    try:
        c.executescript(RUN_SCHEMA)
        c.execute("BEGIN IMMEDIATE")
        c.execute("INSERT INTO run_metrics (consumer, finished_at, report) VALUES (?, ?, ?)",
                  (consumer, utc_now_iso(), json.dumps(report, default=str)))
        c.execute("DELETE FROM run_metrics WHERE run_id <= (SELECT max(run_id) FROM run_metrics) - ?",
                  (KEEP_RUNS,))
        c.execute("COMMIT")
    finally:
        c.close()


def write_prometheus(path: str | Path, report: dict, histograms: list[Histogram]) -> None:
    """Prometheus text exposition, written to a temp file then renamed (never half-written)."""
    lines = []
    for k, v in report.items():
        if isinstance(v, bool) or not isinstance(v, (int, float)):
            continue
        name = f"pel_{k}"
        lines += [f"# TYPE {name} gauge", f"{name} {v}"]
    for h in histograms:
        lines += h.prom_lines()
    tmp = Path(f"{path}.tmp")
    tmp.write_text("\n".join(lines) + "\n")
    os.replace(tmp, path)


# ---------------------------------------------------------------- health
@dataclass(frozen=True)
class Thresholds:
    backlog_warn: int = 1_000
    backlog_crit: int = 5_000
    reject_rate_warn: float = 0.05
    duplicate_rate_warn: float = 0.20
    e2e_p95_warn_s: float = 30.0
    quarantine_warn: int = 1_000


def health(report: dict, t: Thresholds = Thresholds()) -> list[tuple[str, str, str]]:
    checks = []

    def add(name, level, detail):
        checks.append((name, level, detail))

    b = report.get("backlog_end", 0)
    add("backlog", "CRIT" if b >= t.backlog_crit else "WARN" if b >= t.backlog_warn else "OK",
        f"{b} outbox rows not yet handled")
    consumed = max(1, report.get("deliveries_consumed", 0))
    rr = report.get("rejected", 0) / consumed
    add("reject_rate", "WARN" if rr > t.reject_rate_warn else "OK", f"{rr:.1%} of deliveries")
    dr = report.get("duplicates_dropped", 0) / consumed
    add("duplicate_rate", "WARN" if dr > t.duplicate_rate_warn else "OK", f"{dr:.1%} of deliveries")
    p95 = report.get("e2e_latency_p95_s")
    add("e2e_latency", "WARN" if p95 is not None and p95 > t.e2e_p95_warn_s else "OK",
        f"p95 <= {p95}s" if p95 is not None else "no rows written")
    stop = report.get("stop_reason", "")
    add("run", "CRIT" if stop.startswith(("failed", "circuit")) else "OK", stop or "running")
    rec = report.get("recovered_batches", 0)
    add("recovery", "WARN" if rec else "OK", f"{rec} batch(es) settled from commit evidence at start")
    q = report.get("quarantine_rows", 0)
    add("quarantine", "WARN" if q > t.quarantine_warn else "OK", f"{q} rows held")
    return checks
