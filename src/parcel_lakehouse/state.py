"""Milestone 6: persisted progress + idempotent ingestion, in the pipeline STATE database.

Two tables in state.db (next to the M5 quarantine):

  checkpoints   consumer -> last_outbox_seq, last_batch_no
                "every outbox row <= last_outbox_seq is fully handled": each delivery derived
                from it was written to the sink, quarantined, or dropped as a duplicate.
  seen_events   event_id -> content_sha, batch_no
                the dedupe index: an event_id already here is not written again.

After each micro-batch the consumer records the new event_ids AND moves the checkpoint
in ONE SQLite transaction (record_batch).  So inside state.db, "seen" and "progress"
always agree.

M7 adds a batch LEDGER (write-ahead intent + commit evidence):

    1. begin_batch()   SQLite txn: ledger row PENDING with a never-reused batch_id,
                       the planned (event_id, sha) rows, and the checkpoint to use after.
    2. sink commit     Iceberg append; every row carries batch_id (= commit evidence).
    3. finish_batch()  SQLite txn: seen_events + checkpoint + ledger COMMITTED.

    Crash between 1 and 3?  On restart the PENDING row says exactly which batch to look
    for, and the sink answers "which of these rows did you commit?":
        all     -> RECOVERED_COMMITTED: finish step 3 now (no rewrite, no duplicate)
        none    -> ABORTED: nothing landed; rows are re-delivered and written normally
        some    -> PARTIAL (a crash mid-bisection): remember those as seen; the rest
                   are re-delivered; the checkpoint does not move
SQLite and Iceberg never share a transaction; the ledger + evidence make the outcome
decidable after the fact instead.

M12 stores each seen event's OUTBOX SEQ.  A restart re-delivers only seqs above the
checkpoint, so a dedupe entry with outbox_seq <= checkpoint can never be needed again:
that, not a batch count, is the safe pruning rule (maintenance.prune_seen_events).
"""

from __future__ import annotations

import hashlib
import sqlite3
import threading
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path

from parcel_lakehouse.opdb import utc_now_iso

SEEN_EVENTS_DDL = """
CREATE TABLE IF NOT EXISTS seen_events (
    event_id     TEXT NOT NULL,
    content_sha  TEXT NOT NULL,      -- detects "same id, different content"
    consumer     TEXT NOT NULL,
    batch_no     INTEGER NOT NULL,
    first_seen_at TEXT NOT NULL,
    outbox_seq   INTEGER,            -- M12: where it came from; NULL = unknown (pre-M12)
    PRIMARY KEY (consumer, event_id) -- each consumer has its OWN index (fixed after M12)
) STRICT;
"""

SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoints (
    consumer        TEXT PRIMARY KEY,
    last_outbox_seq INTEGER NOT NULL CHECK (last_outbox_seq >= 0),
    last_batch_no   INTEGER NOT NULL CHECK (last_batch_no >= 0),
    updated_at      TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS batch_ledger (
    consumer        TEXT NOT NULL,
    batch_no        INTEGER NOT NULL,
    batch_id        TEXT NOT NULL UNIQUE,     -- what the sink stamps on rows + snapshots
    status          TEXT NOT NULL CHECK (status IN
                        ('PENDING', 'COMMITTED', 'RECOVERED_COMMITTED', 'ABORTED', 'PARTIAL')),
    planned_rows    INTEGER NOT NULL,
    watermark_after INTEGER NOT NULL,
    created_at      TEXT NOT NULL,
    resolved_at     TEXT,
    note            TEXT,
    PRIMARY KEY (consumer, batch_no)
) STRICT;

CREATE TABLE IF NOT EXISTS consumer_leases (   -- fencing (lease.py): who holds which epoch
    consumer     TEXT PRIMARY KEY,
    epoch        INTEGER NOT NULL CHECK (epoch >= 1),
    owner_pid    INTEGER NOT NULL,
    owner_host   TEXT NOT NULL,
    acquired_at  TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS batch_planned_rows (   -- only while a batch is PENDING
    consumer    TEXT NOT NULL,
    batch_no    INTEGER NOT NULL,
    event_id    TEXT NOT NULL,
    content_sha TEXT NOT NULL,
    outbox_seq  INTEGER,            -- M12; NULL only for rows written before M12
    PRIMARY KEY (consumer, batch_no, event_id)
) STRICT;

""" + SEEN_EVENTS_DDL + """
CREATE INDEX IF NOT EXISTS seen_by_seq ON seen_events (consumer, outbox_seq);
"""


MIGRATIONS = [("seen_events", "outbox_seq", "INTEGER"),
              ("batch_planned_rows", "outbox_seq", "INTEGER")]


def _rows(written) -> list[tuple[str, str, int | None]]:
    """Accept (event_id, sha) or (event_id, sha, outbox_seq) tuples."""
    return [(w[0], w[1], w[2] if len(w) > 2 else None) for w in written]


def content_sha(canonical_json: str) -> str:
    return hashlib.sha256(canonical_json.encode()).hexdigest()


LEDGER_KEEP = 1_000   # resolved ledger rows kept per consumer (bounded disk)


@dataclass(frozen=True)
class PendingBatch:
    batch_no: int
    batch_id: str
    watermark_after: int
    planned: dict[str, str]          # event_id -> content_sha
    seqs: dict[str, int | None] = None   # event_id -> outbox_seq (M12)


@dataclass(frozen=True)
class Checkpoint:
    last_outbox_seq: int = 0
    last_batch_no: int = 0


class StateStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._fence: dict[str, int] = {}   # consumer -> epoch this process holds (lease.py)
        # check_same_thread=False is safe only because every use holds self._lock.
        self._conn = sqlite3.connect(self.path, autocommit=True, timeout=5.0,
                                     check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA synchronous = FULL")
        for table, col, typ in MIGRATIONS:          # add-only, idempotent (pre-M12 files)
            cols = {r[1] for r in self._conn.execute(f"PRAGMA table_info({table})")}
            if cols and col not in cols:
                self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {typ}")
        self._rekey_seen_events()
        self._conn.executescript(SCHEMA)

    def load_checkpoint(self, consumer: str) -> Checkpoint:
        with self._lock:
            r = self._conn.execute("SELECT last_outbox_seq, last_batch_no FROM checkpoints"
                                   " WHERE consumer = ?", (consumer,)).fetchone()
        return Checkpoint(r[0], r[1]) if r else Checkpoint()

    # ------------------------------------------------------------ fencing (lease.py)
    def take_lease(self, consumer: str, pid: int, host: str) -> int:
        """Bump the epoch and record the new holder. Call ONLY while holding the OS lock."""
        with self._lock:
            c = self._conn
            c.execute("BEGIN IMMEDIATE")
            try:
                r = c.execute("SELECT epoch FROM consumer_leases WHERE consumer = ?", (consumer,)).fetchone()
                epoch = (r[0] if r else 0) + 1
                c.execute("INSERT INTO consumer_leases VALUES (?, ?, ?, ?, ?) ON CONFLICT (consumer)"
                          " DO UPDATE SET epoch = excluded.epoch, owner_pid = excluded.owner_pid,"
                          " owner_host = excluded.owner_host, acquired_at = excluded.acquired_at",
                          (consumer, epoch, pid, host, utc_now_iso()))
                c.execute("COMMIT")
            except BaseException:
                c.execute("ROLLBACK")
                raise
        return epoch

    def set_fence(self, consumer: str, epoch: int | None) -> None:
        with self._lock:
            if epoch is None:
                self._fence.pop(consumer, None)
            else:
                self._fence[consumer] = epoch

    def lease_holder(self, consumer: str) -> dict | None:
        with self._lock:
            r = self._conn.execute("SELECT * FROM consumer_leases WHERE consumer = ?", (consumer,)).fetchone()
        return dict(r) if r else None

    def _check_fence(self, c, consumer: str) -> None:
        """Inside a write transaction: refuse if another process took this consumer over.
        Without a registered epoch (tests, tools that hold no lease) there is nothing to check."""
        mine = self._fence.get(consumer)
        if mine is None:
            return
        r = c.execute("SELECT epoch FROM consumer_leases WHERE consumer = ?", (consumer,)).fetchone()
        if not r or r[0] != mine:
            from parcel_lakehouse.lease import Fenced
            raise Fenced(f"consumer {consumer!r}: this process holds epoch {mine}, "
                         f"but the current epoch is {r[0] if r else None}")

    @staticmethod
    def _set_checkpoint(c, consumer: str, watermark: int, batch_no: int, now: str) -> None:
        prev = c.execute("SELECT last_outbox_seq, last_batch_no FROM checkpoints WHERE consumer = ?",
                         (consumer,)).fetchone()
        if prev and watermark < prev[0]:
            raise ValueError(f"checkpoint would move backwards: {prev[0]} -> {watermark}")
        c.execute(
            "INSERT INTO checkpoints (consumer, last_outbox_seq, last_batch_no, updated_at)"
            " VALUES (?, ?, ?, ?) ON CONFLICT (consumer) DO UPDATE SET"
            " last_outbox_seq = excluded.last_outbox_seq,"
            " last_batch_no = max(last_batch_no, excluded.last_batch_no),"
            " updated_at = excluded.updated_at",
            (consumer, watermark, batch_no, now))

    def _rekey_seen_events(self) -> None:
        """Until this fix seen_events was keyed by event_id ALONE and lookup() ignored the
        consumer: a second consumer on the same state.db saw the first one's ids as
        "already written" and silently wrote nothing.  SQLite can't ALTER a primary key, so
        an old table is rebuilt once, in one transaction."""
        pk = [r[1] for r in sorted(self._conn.execute("PRAGMA table_info(seen_events)"),
                                   key=lambda r: r[5]) if r[5]]
        if pk != ["event_id"]:
            return                                   # new table, or already rekeyed
        c = self._conn
        c.execute("BEGIN IMMEDIATE")
        try:
            c.execute("ALTER TABLE seen_events RENAME TO seen_events_old")
            c.execute("DROP INDEX IF EXISTS seen_by_seq")
            c.execute(SEEN_EVENTS_DDL)
            c.execute("INSERT INTO seen_events (event_id, content_sha, consumer, batch_no, first_seen_at,"
                      " outbox_seq) SELECT event_id, content_sha, consumer, batch_no, first_seen_at,"
                      " outbox_seq FROM seen_events_old")
            c.execute("DROP TABLE seen_events_old")
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise

    def lookup(self, event_ids: list[str], consumer: str | None = None) -> dict[str, str]:
        """event_id -> content_sha for the ids THIS consumer already handled (all consumers
        if None: inspection only). Chunked to respect SQLite limits."""
        out: dict[str, str] = {}
        with self._lock:
            for i in range(0, len(event_ids), 500):
                chunk = event_ids[i:i + 500]
                q = (f"SELECT event_id, content_sha FROM seen_events"
                     f" WHERE event_id IN ({','.join('?' * len(chunk))})")
                args = list(chunk)
                if consumer is not None:
                    q += " AND consumer = ?"
                    args.append(consumer)
                out.update({r[0]: r[1] for r in self._conn.execute(q, args)})
        return out

    def record_batch(self, consumer: str, batch_no: int, watermark: int,
                     written: list[tuple[str, str]]) -> None:
        """ONE transaction: remember the written (event_id, content_sha) pairs and move
        the checkpoint.  Either both happen or neither does."""
        now = utc_now_iso()
        with self._lock:
            c = self._conn
            c.execute("BEGIN IMMEDIATE")
            try:
                self._check_fence(c, consumer)
                c.executemany(
                    "INSERT OR IGNORE INTO seen_events (event_id, content_sha, consumer, batch_no,"
                    " first_seen_at, outbox_seq) VALUES (?, ?, ?, ?, ?, ?)",
                    [(eid, sha, consumer, batch_no, now, seq) for eid, sha, seq in _rows(written)])
                self._set_checkpoint(c, consumer, watermark, batch_no, now)
                c.execute("COMMIT")
            except BaseException:
                c.execute("ROLLBACK")
                raise

    # ------------------------------------------------------------ M7: batch ledger
    def next_batch_no(self, consumer: str) -> int:
        """Batch numbers are NEVER reused, even for aborted batches: a reused batch_id
        would make commit evidence ambiguous."""
        with self._lock:
            r = self._conn.execute(
                "SELECT max(n) FROM (SELECT last_batch_no AS n FROM checkpoints WHERE consumer = ?"
                " UNION ALL SELECT max(batch_no) FROM batch_ledger WHERE consumer = ?)",
                (consumer, consumer)).fetchone()
        return (r[0] or 0) + 1

    def begin_batch(self, consumer: str, batch_no: int, batch_id: str, watermark_after: int,
                    planned: list[tuple[str, str]]) -> None:
        """Write-ahead INTENT, durably, BEFORE the sink commit."""
        now = utc_now_iso()
        with self._lock:
            c = self._conn
            c.execute("BEGIN IMMEDIATE")
            try:
                self._check_fence(c, consumer)
                open_ = c.execute("SELECT batch_id FROM batch_ledger WHERE consumer = ? AND"
                                  " status = 'PENDING'", (consumer,)).fetchone()
                if open_:
                    raise RuntimeError(f"batch {open_[0]} is still PENDING; run recovery first")
                c.execute("INSERT INTO batch_ledger (consumer, batch_no, batch_id, status,"
                          " planned_rows, watermark_after, created_at)"
                          " VALUES (?, ?, ?, 'PENDING', ?, ?, ?)",
                          (consumer, batch_no, batch_id, len(planned), watermark_after, now))
                c.executemany("INSERT INTO batch_planned_rows (consumer, batch_no, event_id,"
                              " content_sha, outbox_seq) VALUES (?, ?, ?, ?, ?)",
                              [(consumer, batch_no, eid, sha, seq) for eid, sha, seq in _rows(planned)])
                c.execute("COMMIT")
            except BaseException:
                c.execute("ROLLBACK")
                raise

    def finish_batch(self, consumer: str, batch_no: int, watermark: int,
                     written: list[tuple[str, str]], status: str = "COMMITTED",
                     note: str | None = None) -> None:
        """ONE txn: seen_events + checkpoint + ledger status. Used by the normal path AND
        by recovery when the evidence shows the whole batch landed."""
        self._resolve(consumer, batch_no, status, note, written, move_checkpoint_to=watermark)

    def resolve_without_checkpoint(self, consumer: str, batch_no: int, status: str,
                                   written: list[tuple[str, str]], note: str) -> None:
        """ABORTED or PARTIAL: remember whatever did land, but do not move the checkpoint;
        the rest of the batch will be re-delivered."""
        self._resolve(consumer, batch_no, status, note, written, move_checkpoint_to=None)

    def _resolve(self, consumer, batch_no, status, note, written, move_checkpoint_to):
        now = utc_now_iso()
        with self._lock:
            c = self._conn
            c.execute("BEGIN IMMEDIATE")
            try:
                self._check_fence(c, consumer)
                c.executemany(
                    "INSERT OR IGNORE INTO seen_events (event_id, content_sha, consumer, batch_no,"
                    " first_seen_at, outbox_seq) VALUES (?, ?, ?, ?, ?, ?)",
                    [(eid, sha, consumer, batch_no, now, seq) for eid, sha, seq in _rows(written)])
                if move_checkpoint_to is not None:
                    self._set_checkpoint(c, consumer, move_checkpoint_to, batch_no, now)
                upd = c.execute("UPDATE batch_ledger SET status = ?, resolved_at = ?, note = ?"
                                " WHERE consumer = ? AND batch_no = ? AND status = 'PENDING'",
                                (status, now, note, consumer, batch_no))
                if upd.rowcount != 1:
                    raise RuntimeError(f"batch {batch_no} of {consumer} is not PENDING")
                c.execute("DELETE FROM batch_planned_rows WHERE consumer = ? AND batch_no = ?",
                          (consumer, batch_no))
                c.execute("DELETE FROM batch_ledger WHERE consumer = ? AND status != 'PENDING'"
                          " AND batch_no <= ?", (consumer, batch_no - LEDGER_KEEP))
                c.execute("COMMIT")
            except BaseException:
                c.execute("ROLLBACK")
                raise

    def pending_batches(self, consumer: str) -> list[PendingBatch]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_no, batch_id, watermark_after FROM batch_ledger"
                " WHERE consumer = ? AND status = 'PENDING' ORDER BY batch_no", (consumer,)).fetchall()
            out = []
            for r in rows:
                prow = self._conn.execute(
                    "SELECT event_id, content_sha, outbox_seq FROM batch_planned_rows"
                    " WHERE consumer = ? AND batch_no = ?", (consumer, r[0])).fetchall()
                out.append(PendingBatch(r[0], r[1], r[2], {x[0]: x[1] for x in prow},
                                        {x[0]: x[2] for x in prow}))
        return out

    def ledger(self, consumer: str) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(
                "SELECT batch_no, batch_id, status, planned_rows, watermark_after, note"
                " FROM batch_ledger WHERE consumer = ? ORDER BY batch_no", (consumer,)).fetchall()

    def seen_count(self) -> int:
        with self._lock:
            return self._conn.execute("SELECT count(*) FROM seen_events").fetchone()[0]

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class ProgressTracker:
    """Computes the safe checkpoint (the 'low watermark') while deliveries are out of order.

    The producer registers each outbox seq with how many deliveries the transport made
    from it (1 normally; more with duplicates, corrupt twins, conflicts).  The consumer
    marks each delivery done after its batch is durably handled.  The watermark only
    advances over a CONTIGUOUS run of fully finished seqs, so a late event held back by
    the transport keeps the checkpoint behind it, and a restart re-reads it.

        seqs:      101  102  103  104  105
        remaining:  0    0    1    0    0      -> watermark = 102 (103 still in flight)

    Memory is bounded by what is in flight (transport buffer + queue + batch).
    """

    def __init__(self, start: int = 0):
        self._lock = threading.Lock()
        self._pending: OrderedDict[int, int] = OrderedDict()
        self.watermark = start

    def register(self, seq: int, copies: int) -> None:
        if copies < 1:
            raise ValueError("every outbox row yields at least one delivery")
        with self._lock:
            if self._pending and seq <= next(reversed(self._pending)):
                raise ValueError(f"seq {seq} registered out of order")
            self._pending[seq] = copies

    def done(self, seq: int) -> None:
        with self._lock:
            self._pending[seq] -= 1
            while self._pending:
                first, remaining = next(iter(self._pending.items()))
                if remaining:
                    break
                self._pending.popitem(last=False)
                self.watermark = first

    def in_flight(self) -> int:
        with self._lock:
            return len(self._pending)
