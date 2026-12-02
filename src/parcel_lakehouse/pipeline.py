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

Known gaps, on purpose (later milestones):
  M4 a real Iceberg sink    M5 quarantine + retries (rejected events are only counted here)
  M6 dedupe + persisted progress (duplicates reach the sink; progress is in memory only)
"""

from __future__ import annotations

import logging
import queue
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from parcel_lakehouse import chaos, contract, opdb

log = logging.getLogger("pipeline")
_END = object()   # "no more data" marker; a unique object can't be confused with real data


class Sink(Protocol):
    def write_batch(self, batch_no: int, events: list[dict]) -> None: ...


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
                 chaos_cfg: chaos.ChaosConfig = chaos.ChaosConfig()):
        self.db_path, self.sink, self.cfg, self.chaos_cfg = Path(db_path), sink, cfg, chaos_cfg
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
            log.exception("consumer failed")
            self._errors.append(e)
            self._abort.set()

    def _flush(self, raws: list[str]) -> None:
        m = self.metrics
        ingestion_time = opdb.utc_now_iso()   # one stamp per micro-batch
        valid: list[dict] = []
        for raw in raws:
            ev, errs = contract.validate(raw)
            if ev is None:
                m.rejected += 1
                for code in errs:
                    m.rejected_by_code[code] = m.rejected_by_code.get(code, 0) + 1
                continue        # M3 gap: dropped after counting. M5 adds quarantine.
            row = dict(ev.__dict__)
            row["ingestion_time"] = ingestion_time
            valid.append(row)
        if cfg_delay := self.cfg.consumer_delay_s:
            time.sleep(cfg_delay)
        m.batches += 1
        m.max_batch_len = max(m.max_batch_len, len(raws))
        self.sink.write_batch(m.batches, valid)
        m.valid += len(valid)
        log.debug("batch %d: %d raw, %d valid", m.batches, len(raws), len(valid))


# ---------------------------------------------------------------- sinks
class ListSink:
    """In-memory sink for tests."""

    def __init__(self):
        self.batches: list[tuple[int, list[dict]]] = []
        self.lock = threading.Lock()

    def write_batch(self, batch_no: int, events: list[dict]) -> None:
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

    def write_batch(self, batch_no: int, events: list[dict]) -> None:
        import json
        path = self.dir / f"batch-{batch_no:06d}.jsonl"
        tmp = path.with_suffix(".tmp")
        with tmp.open("w") as f:
            for e in events:
                f.write(json.dumps(e, sort_keys=True, separators=(",", ":")) + "\n")
        tmp.replace(path)   # atomic rename: readers never see a half-written file
