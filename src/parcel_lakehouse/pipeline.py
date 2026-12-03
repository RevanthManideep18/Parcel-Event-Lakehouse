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

Progress + idempotency (M6, only when a StateStore is given):
  * every queue item is an Envelope(raw, outbox_seq); a ProgressTracker turns finished
    deliveries into a safe checkpoint (the contiguous low watermark of outbox seqs)
  * before writing, event_ids already in state.seen_events are dropped (same content)
    or quarantined (same id, DIFFERENT content: DUPLICATE_CONFLICT)
  * after the sink write: ONE SQLite transaction records the new event_ids + checkpoint
  * a restart resumes after the checkpoint and continues the batch numbering

Crash between the sink commit and the state transaction (M7):
  * before writing a non-empty batch: state.begin_batch() records a PENDING intent
    (never-reused batch_id, planned rows, checkpoint-after) -- write-ahead
  * sink commit stamps batch_id on every row (commit evidence)
  * state.finish_batch(): seen_events + checkpoint + ledger COMMITTED, one SQLite txn
  * on startup recovery.recover() settles any PENDING batch from the evidence
  * retries ask the sink for evidence before re-attempting (no double commit), which
    also makes CommitStateUnknownException decidable
"""

from __future__ import annotations

import dataclasses
import json
from datetime import datetime, timezone
import logging
import queue
import random
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol

from parcel_lakehouse import chaos, contract, lease as lease_mod, opdb
from parcel_lakehouse import observability as obs
from parcel_lakehouse.quarantine import (CONTRACT, DUPLICATE_CONFLICT, SINK_REJECTED,
                                         MemoryQuarantine, QuarantineItem)
from parcel_lakehouse.recovery import recover
from parcel_lakehouse.state import ProgressTracker, StateStore, content_sha
from parcel_lakehouse.resilience import (CircuitOpen, PermanentSinkError, RetryPolicy,
                                         call_with_retry)

log = logging.getLogger("pipeline")
_END = object()   # "no more data" marker; a unique object can't be confused with real data


@dataclass(frozen=True)
class Envelope:
    """What travels through the queue: the raw text plus TRANSPORT metadata (like a Kafka
    offset). The consumer may use outbox_seq for progress, never to judge content."""
    raw: str
    outbox_seq: int
    created_at: str | None = None      # when the source committed it (latency, M11)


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
    crash_after_sink_commit_batch: int | None = None   # test hook: die between the 2 commits
    max_outbox_seq: int | None = None   # bounded mode: treat rows after this seq as "not yet written"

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
    duplicates_dropped: int = 0
    duplicate_conflicts: int = 0
    resumed_from_seq: int = 0
    checkpoint_seq: int = 0
    checkpoints_saved: int = 0
    first_batch_no: int = 0
    recovered: list = field(default_factory=list)
    lease_epoch: int | None = None              # fencing token of this run (lease.py)
    backlog_start: int = 0
    backlog_end: int = 0
    backlog_age_end_s: float | None = None
    max_checkpoint_lag: int = 0                 # rows read but not yet safe to checkpoint
    retries_exhausted: int = 0
    e2e_latency: obs.Histogram = field(default_factory=obs.latency_histogram)
    event_lateness: obs.Histogram = field(default_factory=obs.lateness_histogram)
    sink_commit: obs.Histogram = field(default_factory=obs.batch_histogram)
    _max_event_time: str = ""

    def report(self) -> dict:
        """Flat, JSON-friendly summary of one run (what goes to run_metrics and metrics.prom)."""
        lat, late = self.e2e_latency.summary(), self.event_lateness.summary()
        return {
            "stop_reason": self.stop_reason, "seconds": round(self.seconds, 3),
            "outbox_rows_read": self.outbox_rows_read, "deliveries_consumed": self.deliveries_consumed,
            "throughput_per_s": round(self.deliveries_per_s, 1), "rows_written": self.valid,
            "duplicates_dropped": self.duplicates_dropped, "rejected": self.rejected,
            "rejected_by_code": dict(self.rejected_by_code),
            "quarantined_contract": self.quarantined_contract, "quarantined_sink": self.quarantined_sink,
            "duplicate_conflicts": self.duplicate_conflicts, "sink_retries": self.sink_retries,
            "sink_splits": self.sink_splits, "batches": self.batches,
            "recovered_batches": len(self.recovered), "lease_epoch": self.lease_epoch,
            "recoveries": [(r.batch_id, r.status) for r in self.recovered],
            "backlog_start": self.backlog_start, "backlog_end": self.backlog_end,
            "backlog_age_end_s": self.backlog_age_end_s, "checkpoint_seq": self.checkpoint_seq,
            "max_checkpoint_lag": self.max_checkpoint_lag, "max_queue_depth": self.max_queue_depth,
            "producer_blocked_s": round(self.producer_blocked_s, 3),
            "e2e_latency_p50_s": lat["p50"], "e2e_latency_p95_s": lat["p95"],
            "event_lateness_p95_h": late["p95"], "event_lateness_max_h": late["max"],
            "sink_commit_p95_s": self.sink_commit.summary()["p95"],
        }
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
                 quarantine=None, retry: RetryPolicy = RetryPolicy(),
                 state: StateStore | None = None, consumer: str = "raw_ingest"):
        self.db_path, self.sink, self.cfg, self.chaos_cfg = Path(db_path), sink, cfg, chaos_cfg
        self.quarantine = quarantine if quarantine is not None else MemoryQuarantine()
        self.retry = retry
        self._retry_rng = random.Random(retry.seed)
        self.metrics = Metrics()
        self.state, self.consumer = state, consumer
        cp = state.load_checkpoint(consumer) if state else None
        start_seq = cp.last_outbox_seq if cp else 0
        self._next_batch_no = state.next_batch_no(consumer) if state else 1
        self.metrics.last_outbox_seq = self.metrics.resumed_from_seq = start_seq
        self.metrics.checkpoint_seq = start_seq
        self.metrics.first_batch_no = self._next_batch_no
        self._tracker = ProgressTracker(start_seq)
        self._base_chaos_seed = chaos_cfg.seed
        if start_seq:
            # The simulated transport draws "random" ids from a seeded RNG. Restarting it with
            # the SAME seed would hand out the same ids again for different events (id reuse,
            # caught as DUPLICATE_CONFLICT in the first M6 demo). A real producer must never
            # reseed its id generator on restart; our simulation derives a new seed instead.
            self.chaos_cfg = dataclasses.replace(chaos_cfg, seed=chaos_cfg.seed + 7919 * start_seq)
        self._q: queue.Queue = queue.Queue(maxsize=cfg.queue_maxsize)
        self._stop = threading.Event()    # graceful: stop reading new rows, finish in-flight
        self._abort = threading.Event()   # error: everybody exit now
        self._errors: list[BaseException] = []

    # ------------------------------------------------------------ public
    def run(self) -> Metrics:
        """With a StateStore, the whole run holds the consumer's lease (lease.py): a second
        live process with the same consumer name gets ConsumerBusy before touching anything."""
        if not self.state:
            return self._run()
        lease = lease_mod.acquire(self.state, self.consumer)
        self.metrics.lease_epoch = lease.epoch
        try:
            return self._run()
        finally:
            lease_mod.release(self.state, lease)

    def _run(self) -> Metrics:
        m = self.metrics
        m.started_at = time.monotonic()
        if self.state:
            self._recover_before_start()
        self._check_checkpoint_vs_source()
        m.backlog_start = self._backlog()[0]
        obs.emit("run_started", consumer=self.consumer, lease_epoch=m.lease_epoch,
                 resumed_from_seq=m.resumed_from_seq,
                 backlog=m.backlog_start, recovered=[(r.batch_id, r.status) for r in m.recovered])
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
        try:
            m.backlog_end, oldest = self._backlog(after=m.checkpoint_seq)
            if oldest:
                m.backlog_age_end_s = round(
                    (datetime.now(timezone.utc) - datetime.fromisoformat(oldest)).total_seconds(), 3)
        except Exception:  # noqa: BLE001 — metrics must never hide the real outcome
            pass
        obs.emit("run_finished", logging.ERROR if self._errors else logging.INFO,
                 consumer=self.consumer, **{k: v for k, v in m.report().items()
                                             if k not in ("rejected_by_code",)})
        if self._errors:
            raise self._errors[0]
        return m

    def _backlog(self, after: int | None = None) -> tuple[int, str | None]:
        c = opdb.connect(self.db_path)
        try:
            return opdb.backlog(c, self.metrics.resumed_from_seq if after is None else after)
        finally:
            c.close()

    def _recover_before_start(self) -> None:
        """Settle PENDING batches from commit evidence, THEN load the checkpoint. Always
        reloaded: __init__ read it before the lease was held, so it may be stale (another
        process may have run in between)."""
        self.metrics.recovered = recover(self.state, self.sink, self.consumer)
        cp = self.state.load_checkpoint(self.consumer)
        m = self.metrics
        m.last_outbox_seq = m.resumed_from_seq = m.checkpoint_seq = cp.last_outbox_seq
        self._tracker = ProgressTracker(cp.last_outbox_seq)
        self._next_batch_no = self.state.next_batch_no(self.consumer)
        m.first_batch_no = self._next_batch_no
        if cp.last_outbox_seq:
            self.chaos_cfg = dataclasses.replace(
                self.chaos_cfg, seed=self._base_chaos_seed + 7919 * cp.last_outbox_seq)

    def _check_checkpoint_vs_source(self) -> None:
        """A checkpoint beyond the newest outbox row means op.db was replaced or reset.
        Resuming would silently skip new rows that reuse those seq numbers."""
        if not self.metrics.resumed_from_seq:
            return
        c = opdb.connect(self.db_path)
        try:
            top = c.execute("SELECT coalesce(max(outbox_seq), 0) FROM outbox").fetchone()[0]
        finally:
            c.close()
        if self.metrics.resumed_from_seq > top:
            raise ValueError(f"checkpoint {self.metrics.resumed_from_seq} is ahead of the outbox "
                             f"(max seq {top}): the source was reset; refusing to resume")

    def stop(self) -> None:
        if not self.metrics.stop_reason:
            self.metrics.stop_reason = "stop() called"
        self._stop.set()

    # ------------------------------------------------------------ producer side
    def _outbox_stream(self, seq_by_pos: dict[int, tuple[int, str]]):
        """Lazily page through the outbox.  Runs inside the producer thread, so the
        SQLite connection is created and used by one thread only.  Records which outbox
        seq each stream position came from (the transport only knows positions)."""
        pos = 0
        cfg, m = self.cfg, self.metrics
        conn = opdb.connect(self.db_path)
        deadline = (time.monotonic() + cfg.watch_seconds) if cfg.watch_seconds else None
        try:
            while not (self._stop.is_set() or self._abort.is_set()):
                page = opdb.read_outbox_page(conn, m.last_outbox_seq, cfg.page_size)
                if cfg.max_outbox_seq is not None:
                    cut = [row for row in page if row[0] <= cfg.max_outbox_seq]
                    if len(cut) < len(page) or not cut:
                        page, beyond = cut, True
                    else:
                        beyond = False
                else:
                    beyond = False
                for seq, ev, created in page:
                    m.last_outbox_seq = seq
                    m.outbox_rows_read += 1
                    seq_by_pos[pos] = (seq, created)
                    pos += 1
                    yield ev
                if beyond:
                    m.stop_reason = m.stop_reason or f"reached max_outbox_seq={cfg.max_outbox_seq}"
                    return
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
        seq_by_pos: dict[int, tuple[int, str]] = {}  # stream position -> (outbox seq, created_at)
        left_by_pos: dict[int, int] = {}    # deliveries still to emit per position

        def on_schedule(pos: int, copies: int) -> None:
            left_by_pos[pos] = copies
            self._tracker.register(seq_by_pos[pos][0], copies)

        try:
            for d in chaos.deliver(self._outbox_stream(seq_by_pos), self.chaos_cfg,
                                   on_schedule=on_schedule):
                seq, created = seq_by_pos[d.source_seq]
                if not self._put(Envelope(d.raw, seq, created)):
                    return
                self.metrics.deliveries_enqueued += 1
                left_by_pos[d.source_seq] -= 1
                if not left_by_pos[d.source_seq]:          # keep the maps bounded
                    del left_by_pos[d.source_seq], seq_by_pos[d.source_seq]
            self._put(_END)
        except BaseException as e:   # noqa: BLE001 — must never die silently
            log.exception("producer failed")
            self._errors.append(e)
            self._abort.set()

    # ------------------------------------------------------------ consumer side
    def _consume(self) -> None:
        cfg = self.cfg
        batch: list[Envelope] = []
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
            obs.emit("consumer_failed", logging.ERROR, error=f"{type(e).__name__}: {e}")
            if isinstance(e, CircuitOpen):
                self.metrics.stop_reason = f"circuit breaker: {e}"
                log.error("circuit breaker opened: %s", e)
            else:
                self.metrics.stop_reason = self.metrics.stop_reason or f"failed: {type(e).__name__}"
                log.exception("consumer failed")
            self._errors.append(e)
            self._abort.set()

    def _flush(self, envs: list[Envelope]) -> None:
        m, cfg = self.metrics, self.cfg
        batch_no = self._next_batch_no
        ingestion_time = opdb.utc_now_iso()   # one stamp per micro-batch
        valid: list[tuple[dict, str]] = []    # (row, content_sha)
        valid_raw: dict[str, str] = {}        # event_id -> raw, to quarantine sink rejects verbatim
        created_by_id: dict[str, str] = {}    # event_id -> outbox created_at (latency)
        seq_by_id: dict[str, int] = {}        # event_id -> outbox seq (M12: safe dedupe pruning)
        rejects: list[QuarantineItem] = []
        for env in envs:
            ev, errs = contract.validate(env.raw)
            if ev is None:
                m.rejected += 1
                for code in errs:
                    m.rejected_by_code[code] = m.rejected_by_code.get(code, 0) + 1
                rejects.append(QuarantineItem(CONTRACT, errs, env.raw))
                continue
            row = dict(ev.__dict__)
            row["ingestion_time"] = ingestion_time
            valid.append((row, content_sha(ev.to_json())))
            if m._max_event_time and ev.event_time < m._max_event_time:     # arrived behind the frontier
                behind = (datetime.fromisoformat(m._max_event_time)
                          - datetime.fromisoformat(ev.event_time)).total_seconds() / 3600
                m.event_lateness.observe(behind)
            else:
                m._max_event_time = ev.event_time
                m.event_lateness.observe(0.0)
            valid_raw.setdefault(ev.event_id, env.raw)
            if env.outbox_seq is not None:
                seq_by_id.setdefault(ev.event_id, env.outbox_seq)
            if env.created_at:
                created_by_id.setdefault(ev.event_id, env.created_at)

        # 1) keep the evidence first; 2) then judge whether something systemic is wrong
        total_q = self.quarantine.add(rejects, batch_no)
        m.quarantined_contract += len(rejects)
        if len(envs) >= cfg.breaker_min_batch and len(rejects) / len(envs) > cfg.max_reject_fraction:
            raise CircuitOpen(f"batch {batch_no}: {len(rejects)}/{len(envs)} deliveries rejected")
        if total_q > self.quarantine.max_rows:
            raise CircuitOpen(f"quarantine holds {total_q} rows > max_rows={self.quarantine.max_rows}")

        # 3) idempotency: drop what was already written (only with persisted state)
        to_write = self._dedupe(valid, batch_no) if self.state else valid
        sha_by_id = {row["event_id"]: sha for row, sha in to_write}

        if cfg_delay := cfg.consumer_delay_s:
            time.sleep(cfg_delay)
        m.batches += 1
        m.max_batch_len = max(m.max_batch_len, len(envs))
        rows = [row for row, _ in to_write]

        # 4) where the checkpoint may go once this batch is durably handled. If anything
        #    below fails, the run aborts and this in-memory tracker is thrown away.
        for env in envs:
            self._tracker.done(env.outbox_seq)
        watermark_after = self._tracker.watermark

        # 5) write-ahead intent (M7): durable BEFORE the sink commit
        intent = bool(self.state and rows)
        if intent:
            self.state.begin_batch(self.consumer, batch_no, self.sink.batch_id_for(batch_no),
                                   watermark_after,
                                   [(r["event_id"], sha_by_id[r["event_id"]], seq_by_id.get(r["event_id"]))
                                    for r in rows])
        budget = [max(1, int(len(rows) * cfg.max_reject_fraction))]  # poison rows allowed
        t_write = time.monotonic()
        written = self._write_isolating_poison(batch_no, rows, "", valid_raw, budget)
        write_s = time.monotonic() - t_write
        if rows:
            m.sink_commit.observe(write_s)
        m.valid += len(written)
        committed_at = datetime.now(timezone.utc)
        for row in written:
            created = created_by_id.get(row["event_id"])
            if created:
                m.e2e_latency.observe((committed_at - datetime.fromisoformat(created)).total_seconds())

        if cfg.crash_after_sink_commit_batch == batch_no:
            raise opdb.SimulatedCrash(f"crash after sink commit of batch {batch_no}, "
                                      f"before the state transaction")

        # 6) seen_events + checkpoint (+ ledger COMMITTED): one SQLite transaction
        m.checkpoint_seq = watermark_after
        m.max_checkpoint_lag = max(m.max_checkpoint_lag, m.last_outbox_seq - watermark_after)
        done_rows = [(r["event_id"], sha_by_id[r["event_id"]], seq_by_id.get(r["event_id"]))
                     for r in written]
        if intent:
            self.state.finish_batch(self.consumer, batch_no, watermark_after, done_rows,
                                    note=f"{len(written)}/{len(rows)} written")
        elif self.state:
            self.state.record_batch(self.consumer, batch_no, watermark_after, done_rows)
        if self.state:
            m.checkpoints_saved += 1
        self._next_batch_no += 1
        obs.emit("batch_committed", batch_no=batch_no, deliveries=len(envs), written=len(written),
                 rejected=len(rejects), checkpoint=watermark_after,
                 sink_write_ms=round(write_s * 1000, 1))
        log.debug("batch %d: %d deliveries, %d written, checkpoint %d",
                  batch_no, len(envs), len(written), m.checkpoint_seq)

    def _dedupe(self, valid: list[tuple[dict, str]], batch_no: int) -> list[tuple[dict, str]]:
        """Keep the first copy of each event_id that state.db has never seen.
        Same id + same content  -> a harmless duplicate: drop and count it.
        Same id + other content -> not a duplicate but a contradiction: quarantine it."""
        m = self.metrics
        known = self.state.lookup([row["event_id"] for row, _ in valid], self.consumer)
        keep, conflicts = [], []
        for row, sha in valid:
            eid = row["event_id"]
            prev = known.get(eid)
            if prev is None:
                known[eid] = sha               # first copy in this batch wins
                keep.append((row, sha))
            elif prev == sha:
                m.duplicates_dropped += 1
            else:
                m.duplicate_conflicts += 1
                conflicts.append(QuarantineItem(
                    DUPLICATE_CONFLICT, [f"event_id reused with different content (seen sha {prev[:12]})"],
                    json.dumps({k: v for k, v in row.items() if k != "ingestion_time"},
                               sort_keys=True, separators=(",", ":"))))
        self.quarantine.add(conflicts, batch_no)
        return keep

    def _write_isolating_poison(self, batch_no: int, rows: list[dict], part: str,
                                raw_by_id: dict[str, str], budget: list[int]) -> list[dict]:
        """Write rows; on a PERMANENT failure split in halves until the poison is isolated.
        Returns the rows that were committed. Transient retries happen inside each attempt."""
        if not rows:
            self.sink.write_batch(batch_no, rows, part=part)   # lets sinks count empty batches
            return []

        def on_retry(attempt, exc, delay):
            self.metrics.sink_retries += 1
            obs.emit("sink_retry", logging.WARNING, batch_no=batch_no, part=part, attempt=attempt,
                     error=f"{type(exc).__name__}: {exc}", backoff_s=round(delay, 4))
            log.warning("batch %d%s attempt %d failed (%s); retrying in %.3fs",
                        batch_no, part, attempt, exc, delay)

        try:
            evidence = None
            if hasattr(self.sink, "committed_event_ids"):
                bid = self.sink.batch_id_for(batch_no, part)
                evidence = lambda: bool(self.sink.committed_event_ids(bid, include_parts=False))  # noqa: E731
            call_with_retry(lambda: self.sink.write_batch(batch_no, rows, part=part), self.retry,
                            rng=self._retry_rng, abort=self._abort, on_retry=on_retry,
                            already_committed=evidence)
            self.metrics.sink_commits_ok += 1
            return rows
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
                obs.emit("poison_quarantined", logging.WARNING, batch_no=batch_no, part=part,
                         event_id=r["event_id"], error=str(e))
                log.warning("batch %d%s: quarantined poison row %s (%s)",
                            batch_no, part, r["event_id"], e)
                return []
            self.metrics.sink_splits += 1
            mid = len(rows) // 2
            return (self._write_isolating_poison(batch_no, rows[:mid], f"{part}.0", raw_by_id, budget)
                    + self._write_isolating_poison(batch_no, rows[mid:], f"{part}.1", raw_by_id, budget))


# ---------------------------------------------------------------- sinks
class ListSink:
    """In-memory sink for tests."""

    def __init__(self, run_id: str = "list"):
        self.run_id = run_id
        self.batches: list[tuple[int, list[dict]]] = []
        self.by_batch_id: dict[str, list[str]] = {}
        self.lock = threading.Lock()

    def batch_id_for(self, batch_no: int, part: str = "") -> str:
        return f"{self.run_id}-b{batch_no:06d}{part}"

    def committed_event_ids(self, batch_id: str, include_parts: bool = True) -> set[str]:
        with self.lock:
            return {eid for bid, ids in self.by_batch_id.items()
                    if bid == batch_id or (include_parts and bid.startswith(batch_id + "."))
                    for eid in ids}

    def write_batch(self, batch_no: int, events: list[dict], part: str = "") -> None:
        if not events:
            return
        with self.lock:
            self.batches.append((batch_no, list(events)))
            self.by_batch_id.setdefault(self.batch_id_for(batch_no, part), []).extend(
                e["event_id"] for e in events)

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
