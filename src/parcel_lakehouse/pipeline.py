"""Milestone 3: bounded producer -> bounded queue -> micro-batch consumer.

    ┌──────────── producer thread ─────────────┐        ┌──── consumer thread ────┐
    outbox (paged) ──> chaos.deliver ──> put() ──[ queue(maxsize) ]──> get() ──> micro-batch
                                          ▲  blocks when full                     │ size OR time
                                          └── this blocking IS backpressure       ▼
                                                                         validate, stamp ingestion_time
                                                                                  ▼
                                                                           sink.write_batch()

Stopping rules:
  * bounded mode (default): the producer reads until the outbox has nothing new,
    sends an END marker, and the consumer flushes and exits.  The run always ends.
  * watch mode (watch=True, explicit opt-in): the producer keeps polling for new
    outbox rows until watch_seconds passes or stop() is called (e.g. Ctrl-C).
    Both stop paths are GRACEFUL: already-read events are still delivered.
  * error: any exception in either thread sets `abort`; the other thread
    notices within put_timeout_s / get timeout and exits; run() re-raises.

Failure handling (M5), inside each flush:
  1. contract rejects        -> quarantine (reason CONTRACT), never dropped
  2. circuit breaker         -> if too large a share of the batch is bad, STOP (systemic problem)
  3. sink write, transient   -> retry with capped backoff; after max_attempts STOP (fail closed)
  4. sink write, permanent   -> split the batch in halves until the poison rows are isolated;
                                commit the good parts, quarantine the poison (SINK_REJECTED)
  5. sink write, unknown     -> STOP immediately (the commit may or may not have happened; M7)

Known gaps, on purpose (later milestones):
  M6 dedupe + persisted progress (duplicates reach the sink; progress is in memory only)
"""

from __future__ import annotations

import json
import logging
import queue
import random
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from parcel_lakehouse import chaos, contract, opdb
from parcel_lakehouse.quarantine import CONTRACT, SINK_REJECTED, MemoryQuarantine, QuarantineItem
from parcel_lakehouse.resilience import (CircuitOpen, PermanentSinkError, RetryPolicy,
                                         call_with_retry)

log = logging.getLogger("pipeline")
_END = object()   # "no more data" marker; a unique object can't be confused with real data


class Sink(Protocol):
    def write_batch(self, batch_no: int, events: list[dict], part: str = "") -> None: ...


@dataclass(frozen=True)
class PipelineConfig:
    queue_maxsize: int = 256          # max deliveries waiting between threads
    batch_size: int = 200             # flush when the batch has this many ...
    batch_max_wait_s: float = 0.5     # ... or when the oldest item has waited this long
    page_size: int = 500              # outbox rows read per query
    watch: bool = False
    watch_seconds: float | None = None
    poll_interval_s: float = 0.2
    put_timeout_s: float = 0.1
    consumer_delay_s: float = 0.0     # simulate a slow sink (backpressure demos)
    max_reject_fraction: float = 0.5  # circuit breaker: stop if more of one batch is bad ...
    breaker_min_batch: int = 20       # ... but only judge batches at least this big
    max_sink_rejects_per_run: int = 20  # poison should be rare; more means a systemic fault

    def __post_init__(self):
        if self.queue_maxsize < 1 or self.batch_size < 1 or self.page_size < 1:
            raise ValueError("queue_maxsize, batch_size, page_size must be >= 1 (bounded!)")


@dataclass
class Metrics:
    outbox_rows_read: int = 0
    last_outbox_seq: int = 0
    deliveries_enqueued: int = 0
    deliveries_consumed: int = 0
    valid: int = 0
    rejected: int = 0
    rejected_by_code: dict = field(default_factory=dict)
    quarantined_contract: int = 0
    quarantined_sink: int = 0
    sink_retries: int = 0
    sink_splits: int = 0
    sink_commits_ok: int = 0
    batches: int = 0
    max_batch_len: int = 0
    max_queue_depth: int = 0
    producer_blocked_s: float = 0.0
    started_at: float = 0.0
    finished_at: float = 0.0
    stop_reason: str = ""

    @property
    def seconds(self) -> float:
        return self.finished_at - self.started_at

    @property
    def deliveries_per_s(self) -> float:
        return self.deliveries_consumed / self.seconds if self.seconds else 0.0


class Pipeline:
    def __init__(self, db_path: str | Path, sink: Sink,
                 cfg: PipelineConfig = PipelineConfig(),
                 chaos_cfg: chaos.ChaosConfig = chaos.ChaosConfig(),
                 quarantine=None, retry: RetryPolicy = RetryPolicy()):
        self.db_path, self.sink, self.cfg, self.chaos_cfg = Path(db_path), sink, cfg, chaos_cfg
        self.quarantine = quarantine if quarantine is not None else MemoryQuarantine()
        self.retry = retry
        self._retry_rng = random.Random(retry.seed)
        self.metrics = Metrics()
        self._q: queue.Queue = queue.Queue(maxsize=cfg.queue_maxsize)
        self._stop = threading.Event()    # graceful: stop reading new rows, finish in-flight
        self._abort = threading.Event()   # error: everybody exit now
        self._errors: list[BaseException] = []

    # ------------------------------------------------------------ public
    def run(self) -> Metrics:
        m = self.metrics
        m.started_at = time.monotonic()
        threads = [threading.Thread(target=self._produce, name="producer"),
                   threading.Thread(target=self._consume, name="consumer")]
        for t in threads:
            t.start()
        try:
            for t in threads:
                while t.is_alive():
                    t.join(timeout=0.2)    # short joins keep Ctrl-C responsive
        except KeyboardInterrupt:
            log.info("Ctrl-C: graceful stop requested")
            m.stop_reason = m.stop_reason or "interrupted"
            self.stop()
            for t in threads:
                t.join()
        m.finished_at = time.monotonic()
        if self._errors:
            raise self._errors[0]
        return m

    def stop(self) -> None:
        if not self.metrics.stop_reason:
            self.metrics.stop_reason = "stop() called"
        self._stop.set()

    # ------------------------------------------------------------ producer side
    def _outbox_stream(self):
        """Lazily page through the outbox.  Runs inside the producer thread, so the
        SQLite connection is created and used by one thread only."""
        cfg, m = self.cfg, self.metrics
        conn = opdb.connect(self.db_path)
        deadline = (time.monotonic() + cfg.watch_seconds) if cfg.watch_seconds else None
        try:
            while not (self._stop.is_set() or self._abort.is_set()):
                page = opdb.read_outbox_page(conn, m.last_outbox_seq, cfg.page_size)
                for seq, ev in page:
                    m.last_outbox_seq = seq
                    m.outbox_rows_read += 1
                    yield ev
                if page:
                    continue
                if not cfg.watch:
                    m.stop_reason = m.stop_reason or "outbox drained (bounded mode)"
                    return
                if deadline and time.monotonic() >= deadline:
                    m.stop_reason = m.stop_reason or f"watch_seconds={cfg.watch_seconds} elapsed"
                    return
                self._stop.wait(cfg.poll_interval_s)     # idle: sleep, but wake on stop()
        finally:
            conn.close()

    def _put(self, item) -> bool:
        """Blocking put that gives up only on abort.  Time spent blocked = backpressure."""
        m = self.metrics
        try:
            self._q.put_nowait(item)                      # fast path: room available
            m.max_queue_depth = max(m.max_queue_depth, self._q.qsize())
            return True
        except queue.Full:
            pass
        t0 = time.monotonic()                             # slow path: queue is full, wait
        try:
            while not self._abort.is_set():
                try:
                    self._q.put(item, timeout=self.cfg.put_timeout_s)
                    m.max_queue_depth = max(m.max_queue_depth, self._q.qsize())
                    return True
                except queue.Full:
                    continue
            return False
        finally:
            m.producer_blocked_s += time.monotonic() - t0

    def _produce(self) -> None:
        try:
            for d in chaos.deliver(self._outbox_stream(), self.chaos_cfg):
                if not self._put(d.raw):        # the consumer only ever sees raw text
                    return
                self.metrics.deliveries_enqueued += 1
            self._put(_END)
        except BaseException as e:   # noqa: BLE001 — must never die silently
            log.exception("producer failed")
            self._errors.append(e)
            self._abort.set()

    # ------------------------------------------------------------ consumer side
    def _consume(self) -> None:
        cfg = self.cfg
        batch: list[str] = []
        batch_started = 0.0
        try:
            while not self._abort.is_set():
                if batch:
                    wait = max(0.0, cfg.batch_max_wait_s - (time.monotonic() - batch_started))
                else:
                    wait = 0.1
                try:
                    item = self._q.get(timeout=wait)
                except queue.Empty:
                    item = None
                done = item is _END
                if item is not None and not done:
                    if not batch:
                        batch_started = time.monotonic()
                    batch.append(item)
                    self.metrics.deliveries_consumed += 1
                full = len(batch) >= cfg.batch_size
                timed_out = batch and time.monotonic() - batch_started >= cfg.batch_max_wait_s
                if batch and (full or timed_out or done):
                    self._flush(batch)
                    batch = []
                if done:
                    return
        except BaseException as e:   # noqa: BLE001
            if isinstance(e, CircuitOpen):
                self.metrics.stop_reason = f"circuit breaker: {e}"
                log.error("circuit breaker opened: %s", e)
            else:
                self.metrics.stop_reason = self.metrics.stop_reason or f"failed: {type(e).__name__}"
                log.exception("consumer failed")
            self._errors.append(e)
            self._abort.set()

    def _flush(self, raws: list[str]) -> None:
        m, cfg = self.metrics, self.cfg
        batch_no = m.batches + 1
        ingestion_time = opdb.utc_now_iso()   # one stamp per micro-batch
        valid: list[dict] = []
        valid_raw: dict[str, str] = {}        # event_id -> raw, to quarantine sink rejects verbatim
        rejects: list[QuarantineItem] = []
        for raw in raws:
            ev, errs = contract.validate(raw)
            if ev is None:
                m.rejected += 1
                for code in errs:
                    m.rejected_by_code[code] = m.rejected_by_code.get(code, 0) + 1
                rejects.append(QuarantineItem(CONTRACT, errs, raw))
                continue
            row = dict(ev.__dict__)
            row["ingestion_time"] = ingestion_time
            valid.append(row)
            valid_raw.setdefault(ev.event_id, raw)

        # 1) keep the evidence first; 2) then judge whether something systemic is wrong
        total_q = self.quarantine.add(rejects, batch_no)
        m.quarantined_contract += len(rejects)
        if len(raws) >= cfg.breaker_min_batch and len(rejects) / len(raws) > cfg.max_reject_fraction:
            raise CircuitOpen(f"batch {batch_no}: {len(rejects)}/{len(raws)} deliveries rejected")
        if total_q > self.quarantine.max_rows:
            raise CircuitOpen(f"quarantine holds {total_q} rows > max_rows={self.quarantine.max_rows}")

        if cfg_delay := cfg.consumer_delay_s:
            time.sleep(cfg_delay)
        m.batches = batch_no
        m.max_batch_len = max(m.max_batch_len, len(raws))
        budget = [max(1, int(len(valid) * cfg.max_reject_fraction))]  # poison rows allowed
        written = self._write_isolating_poison(batch_no, valid, "", valid_raw, budget)
        m.valid += written
        log.debug("batch %d: %d raw, %d written", batch_no, len(raws), written)

    def _write_isolating_poison(self, batch_no: int, rows: list[dict], part: str,
                                raw_by_id: dict[str, str], budget: list[int]) -> int:
        """Write rows; on a PERMANENT failure split in halves until the poison is isolated.
        Returns how many rows were committed. Transient retries happen inside each attempt."""
        if not rows:
            self.sink.write_batch(batch_no, rows, part=part)   # lets sinks count empty batches
            return 0

        def on_retry(attempt, exc, delay):
            self.metrics.sink_retries += 1
            log.warning("batch %d%s attempt %d failed (%s); retrying in %.3fs",
                        batch_no, part, attempt, exc, delay)

        try:
            call_with_retry(lambda: self.sink.write_batch(batch_no, rows, part=part), self.retry,
                            rng=self._retry_rng, abort=self._abort, on_retry=on_retry)
            self.metrics.sink_commits_ok += 1
            return len(rows)
        except PermanentSinkError as e:
            if len(rows) == 1:
                budget[0] -= 1
                if budget[0] < 0:
                    raise CircuitOpen(f"batch {batch_no}: sink rejected more than "
                                      f"{self.cfg.max_reject_fraction:.0%} of its rows") from e
                if self.metrics.quarantined_sink >= self.cfg.max_sink_rejects_per_run:
                    raise CircuitOpen(f"more than {self.cfg.max_sink_rejects_per_run} "
                                      f"sink rejections in this run") from e
                r = rows[0]
                raw = raw_by_id.get(r["event_id"]) or json.dumps(r, sort_keys=True, default=str)
                self.quarantine.add([QuarantineItem(SINK_REJECTED, [str(e)], raw)], batch_no)
                self.metrics.quarantined_sink += 1
                log.warning("batch %d%s: quarantined poison row %s (%s)",
                            batch_no, part, r["event_id"], e)
                return 0
            self.metrics.sink_splits += 1
            mid = len(rows) // 2
            return (self._write_isolating_poison(batch_no, rows[:mid], f"{part}.0", raw_by_id, budget)
                    + self._write_isolating_poison(batch_no, rows[mid:], f"{part}.1", raw_by_id, budget))


# ---------------------------------------------------------------- sinks
class ListSink:
    """In-memory sink for tests."""

    def __init__(self):
        self.batches: list[tuple[int, list[dict]]] = []
        self.lock = threading.Lock()

    def write_batch(self, batch_no: int, events: list[dict], part: str = "") -> None:
        if not events:
            return
        with self.lock:
            self.batches.append((batch_no, list(events)))

    @property
    def rows(self) -> list[dict]:
        with self.lock:
            return [r for _, b in self.batches for r in b]


class JsonlBatchSink:
    """One JSONL file per micro-batch.  A stand-in until the Iceberg sink in M4."""

    def __init__(self, directory: str | Path):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)

    def write_batch(self, batch_no: int, events: list[dict], part: str = "") -> None:
        if not events:
            return
        path = self.dir / f"batch-{batch_no:06d}{part}.jsonl"
        tmp = path.with_suffix(".tmp")
        with tmp.open("w") as f:
            for e in events:
                f.write(json.dumps(e, sort_keys=True, separators=(",", ":")) + "\n")
        tmp.replace(path)   # atomic rename: readers never see a half-written file
