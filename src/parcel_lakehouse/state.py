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

What M6 does NOT solve (on purpose, see M7): the sink commit (Iceberg) and this SQLite
transaction are two different systems.  A crash after the Iceberg commit but before
record_batch() leaves rows in Iceberg that state.db has never heard of.  On restart they
are re-delivered, not recognised as seen, and written again.
"""

from __future__ import annotations

import hashlib
import sqlite3
import threading
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path

from parcel_lakehouse.opdb import utc_now_iso

SCHEMA = """
CREATE TABLE IF NOT EXISTS checkpoints (
    consumer        TEXT PRIMARY KEY,
    last_outbox_seq INTEGER NOT NULL CHECK (last_outbox_seq >= 0),
    last_batch_no   INTEGER NOT NULL CHECK (last_batch_no >= 0),
    updated_at      TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS seen_events (
    event_id     TEXT PRIMARY KEY,
    content_sha  TEXT NOT NULL,      -- detects "same id, different content"
    consumer     TEXT NOT NULL,
    batch_no     INTEGER NOT NULL,
    first_seen_at TEXT NOT NULL
) STRICT;
"""


def content_sha(canonical_json: str) -> str:
    return hashlib.sha256(canonical_json.encode()).hexdigest()


@dataclass(frozen=True)
class Checkpoint:
    last_outbox_seq: int = 0
    last_batch_no: int = 0


class StateStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        # check_same_thread=False is safe only because every use holds self._lock.
        self._conn = sqlite3.connect(self.path, autocommit=True, timeout=5.0,
                                     check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA synchronous = FULL")
        self._conn.executescript(SCHEMA)

    def load_checkpoint(self, consumer: str) -> Checkpoint:
        with self._lock:
            r = self._conn.execute("SELECT last_outbox_seq, last_batch_no FROM checkpoints"
                                   " WHERE consumer = ?", (consumer,)).fetchone()
        return Checkpoint(r[0], r[1]) if r else Checkpoint()

    def lookup(self, event_ids: list[str]) -> dict[str, str]:
        """event_id -> content_sha for the ids already seen. Chunked to respect SQLite limits."""
        out: dict[str, str] = {}
        with self._lock:
            for i in range(0, len(event_ids), 500):
                chunk = event_ids[i:i + 500]
                q = f"SELECT event_id, content_sha FROM seen_events WHERE event_id IN ({','.join('?' * len(chunk))})"
                out.update({r[0]: r[1] for r in self._conn.execute(q, chunk)})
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
                c.executemany(
                    "INSERT OR IGNORE INTO seen_events (event_id, content_sha, consumer, batch_no,"
                    " first_seen_at) VALUES (?, ?, ?, ?, ?)",
                    [(eid, sha, consumer, batch_no, now) for eid, sha in written])
                prev = c.execute("SELECT last_outbox_seq FROM checkpoints WHERE consumer = ?",
                                 (consumer,)).fetchone()
                if prev and watermark < prev[0]:
                    raise ValueError(f"checkpoint would move backwards: {prev[0]} -> {watermark}")
                c.execute(
                    "INSERT INTO checkpoints (consumer, last_outbox_seq, last_batch_no, updated_at)"
                    " VALUES (?, ?, ?, ?) ON CONFLICT (consumer) DO UPDATE SET"
                    " last_outbox_seq = excluded.last_outbox_seq,"
                    " last_batch_no = excluded.last_batch_no, updated_at = excluded.updated_at",
                    (consumer, watermark, batch_no, now))
                c.execute("COMMIT")
            except BaseException:
                c.execute("ROLLBACK")
                raise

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
