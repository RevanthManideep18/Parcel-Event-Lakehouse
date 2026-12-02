"""Milestone 5: the quarantine. Rejected input is KEPT as evidence, not dropped.

It lives in the pipeline STATE database (SQLite, data/.../state.db), not in Iceberg.
That's deliberate: M6 puts checkpoints in the same file, so "quarantine these rows"
and "advance the checkpoint" can later be one SQLite transaction.

Idempotent: quarantine_id = sha256(reason + raw text). Seeing the same bad input
again (a duplicate delivery, or a re-run after a crash) bumps seen_count instead of
adding a row.  Bounded: raw text is cut to MAX_RAW_CHARS (full length and hash are
kept), and the pipeline stops if the quarantine grows past max_rows.
"""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import threading
from dataclasses import dataclass
from pathlib import Path

from parcel_lakehouse.opdb import utc_now_iso

MAX_RAW_CHARS = 4_096
CONTRACT, SINK_REJECTED, DUPLICATE_CONFLICT = "CONTRACT", "SINK_REJECTED", "DUPLICATE_CONFLICT"

SCHEMA = """
CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_id  TEXT PRIMARY KEY,
    reason         TEXT NOT NULL CHECK (reason IN ('CONTRACT', 'SINK_REJECTED', 'DUPLICATE_CONFLICT')),
    error_codes    TEXT NOT NULL CHECK (json_valid(error_codes)),
    raw            TEXT NOT NULL,           -- possibly truncated
    raw_chars      INTEGER NOT NULL,        -- original length
    event_id       TEXT,                    -- best effort, for triage; may be NULL
    package_id     TEXT,
    first_batch_no INTEGER NOT NULL,
    first_seen_at  TEXT NOT NULL,
    last_seen_at   TEXT NOT NULL,
    seen_count     INTEGER NOT NULL DEFAULT 1
) STRICT;
CREATE INDEX IF NOT EXISTS quarantine_reason ON quarantine (reason);
"""

_ID_RE = re.compile(r'"(event_id|package_id)"\s*:\s*"([^"]{1,64})"')


def _best_effort_ids(raw: str) -> tuple[str | None, str | None]:
    """Pull event_id/package_id out of text that may not even be valid JSON."""
    found = dict(_ID_RE.findall(raw))
    return found.get("event_id"), found.get("package_id")


@dataclass(frozen=True)
class QuarantineItem:
    reason: str
    error_codes: list[str]
    raw: str


class SqliteQuarantine:
    def __init__(self, path: str | Path, max_rows: int = 5_000):
        self.path, self.max_rows = Path(path), max_rows
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()   # one connection, shared by consumer + main thread
        self._conn = self._connect()
        self._conn.executescript(SCHEMA)

    def _connect(self) -> sqlite3.Connection:
        # check_same_thread=False is safe here ONLY because every use holds self._lock.
        c = sqlite3.connect(self.path, autocommit=True, timeout=5.0, check_same_thread=False)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode = WAL")
        c.execute("PRAGMA synchronous = FULL")
        return c

    def add(self, items: list[QuarantineItem], batch_no: int) -> int:
        """Insert or bump, all in ONE transaction. Returns rows now in quarantine."""
        if not items:
            return self.count()
        with self._lock:
            return self._add_locked(items, batch_no)

    def _add_locked(self, items: list[QuarantineItem], batch_no: int) -> int:
        c, now = self._conn, utc_now_iso()
        c.execute("BEGIN IMMEDIATE")
        try:
            for it in items:
                qid = hashlib.sha256(f"{it.reason}\n{it.raw}".encode()).hexdigest()
                eid, pid = _best_effort_ids(it.raw)
                c.execute(
                    """INSERT INTO quarantine (quarantine_id, reason, error_codes, raw, raw_chars,
                           event_id, package_id, first_batch_no, first_seen_at, last_seen_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                       ON CONFLICT (quarantine_id) DO UPDATE SET
                           seen_count = seen_count + 1, last_seen_at = excluded.last_seen_at""",
                    (qid, it.reason, json.dumps(it.error_codes), it.raw[:MAX_RAW_CHARS],
                     len(it.raw), eid, pid, batch_no, now, now))
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise
        return c.execute("SELECT count(*) FROM quarantine").fetchone()[0]

    def count(self) -> int:
        with self._lock:
            return self._conn.execute("SELECT count(*) FROM quarantine").fetchone()[0]

    def summary(self) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(
            "SELECT reason, error_codes, count(*) AS rows, sum(seen_count) AS seen"
            " FROM quarantine GROUP BY reason, error_codes ORDER BY rows DESC").fetchall()

    def rows(self, reason: str | None = None) -> list[sqlite3.Row]:
        sql, args = "SELECT * FROM quarantine", ()
        if reason:
            sql, args = sql + " WHERE reason = ?", (reason,)
        with self._lock:
            return self._conn.execute(sql + " ORDER BY first_seen_at, quarantine_id", args).fetchall()

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None


class MemoryQuarantine:
    """Default for tests and quick runs: same interface, kept in a list."""

    def __init__(self, max_rows: int = 5_000):
        self.max_rows = max_rows
        self.items: dict[str, tuple[QuarantineItem, int]] = {}

    def add(self, items: list[QuarantineItem], batch_no: int) -> int:
        for it in items:
            qid = hashlib.sha256(f"{it.reason}\n{it.raw}".encode()).hexdigest()
            prev = self.items.get(qid)
            self.items[qid] = (it, (prev[1] + 1) if prev else 1)
        return len(self.items)

    def count(self) -> int:
        return len(self.items)

    def close(self) -> None:
        pass
