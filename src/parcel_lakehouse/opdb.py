"""Operational database (SQLite) with a transactional outbox.

Milestone 1 — the core idea:

    When a package's state changes, we must ALSO record an event describing
    that change, so downstream systems (our lakehouse) can learn about it.

    If those are two separate writes, a crash between them loses or invents
    events.  The fix: write BOTH rows inside ONE database transaction.
    SQLite guarantees a transaction is atomic — all of it lands, or none of it.

This module contains:
    * connect()                — open SQLite with explicit, durable settings
    * init_schema()            — create `packages` and `outbox` tables
    * record_status_change()   — the CORRECT way: state + outbox in one transaction
    * naive_record_status_change() — the BROKEN way, kept only to demonstrate the bug
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

SCHEMA_VERSION = 1

# The statuses a package can be in.  Later milestones add transition rules.
VALID_STATUSES = frozenset(
    {"CREATED", "PICKED_UP", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "EXCEPTION"}
)


class SimulatedCrash(RuntimeError):
    """Raised on purpose to imitate the process dying at a precise point."""


@dataclass(frozen=True)
class OutboxEvent:
    """One row of the outbox, i.e. one event in our event contract (v1).

    ingestion_time is NOT here: it is stamped by the consumer when the event
    reaches the lakehouse (Milestone 3+).  The producer cannot know it.
    """

    event_id: str
    package_id: str
    entity_version: int
    event_time: str  # when it happened in the real world (ISO-8601 UTC)
    event_type: str
    schema_version: int
    payload: dict


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def connect(db_path: str | Path) -> sqlite3.Connection:
    """Open SQLite with settings chosen deliberately (see docs/decisions.md ADR-003).

    autocommit=True means Python's sqlite3 module will NOT silently open
    transactions for us.  We write BEGIN / COMMIT / ROLLBACK ourselves, so
    every transaction boundary is visible in the code.
    """
    conn = sqlite3.connect(db_path, autocommit=True, timeout=5.0)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")     # readers don't block the writer
    conn.execute("PRAGMA synchronous = FULL")     # fsync on commit: survive power loss
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS packages (
    package_id      TEXT PRIMARY KEY,
    status          TEXT NOT NULL,
    entity_version  INTEGER NOT NULL CHECK (entity_version >= 1),
    last_event_time TEXT NOT NULL,
    updated_at      TEXT NOT NULL
) STRICT;

CREATE TABLE IF NOT EXISTS outbox (
    outbox_seq      INTEGER PRIMARY KEY AUTOINCREMENT,  -- relay reads in this order
    event_id        TEXT NOT NULL UNIQUE,
    package_id      TEXT NOT NULL REFERENCES packages(package_id),
    entity_version  INTEGER NOT NULL,
    event_time      TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    schema_version  INTEGER NOT NULL,
    payload         TEXT NOT NULL CHECK (json_valid(payload)),
    created_at      TEXT NOT NULL,
    UNIQUE (package_id, entity_version)   -- one event per state version
) STRICT;
"""


def init_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA_SQL)


def _next_version(conn: sqlite3.Connection, package_id: str) -> int:
    row = conn.execute(
        "SELECT entity_version FROM packages WHERE package_id = ?", (package_id,)
    ).fetchone()
    return 1 if row is None else row["entity_version"] + 1


def _build_event(package_id: str, version: int, new_status: str,
                 event_time: str, location: str | None,
                 event_id: str | None = None,
                 event_type: str = "PACKAGE_STATUS_CHANGED",
                 extra_payload: dict | None = None,
                 schema_version: int = SCHEMA_VERSION) -> OutboxEvent:
    return OutboxEvent(
        event_id=event_id or str(uuid.uuid4()),
        package_id=package_id,
        entity_version=version,
        event_time=event_time,
        event_type=event_type,
        schema_version=schema_version,
        payload={"status": new_status, "location": location, **(extra_payload or {})},
    )


def _upsert_package(conn, ev: OutboxEvent, status: str) -> None:
    conn.execute(
        """
        INSERT INTO packages (package_id, status, entity_version, last_event_time, updated_at)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (package_id) DO UPDATE SET
            status = excluded.status,
            entity_version = excluded.entity_version,
            last_event_time = excluded.last_event_time,
            updated_at = excluded.updated_at
        """,
        (ev.package_id, status, ev.entity_version, ev.event_time, utc_now_iso()),
    )


def _insert_outbox(conn, ev: OutboxEvent) -> None:
    conn.execute(
        """
        INSERT INTO outbox (event_id, package_id, entity_version, event_time,
                            event_type, schema_version, payload, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (ev.event_id, ev.package_id, ev.entity_version, ev.event_time,
         ev.event_type, ev.schema_version,
         json.dumps(ev.payload, sort_keys=True), utc_now_iso()),
    )


def record_status_change(
    conn: sqlite3.Connection,
    package_id: str,
    new_status: str,
    *,
    event_time: str | None = None,
    location: str | None = None,
    event_id: str | None = None,
    crash_before_commit: bool = False,
    _event_type: str = "PACKAGE_STATUS_CHANGED",
    _extra_payload: dict | None = None,
    _expect_version: int | None = None,
    schema_version: int = SCHEMA_VERSION,
    weight_grams: int | None = None,
) -> OutboxEvent:
    """CORRECT: update state AND append the outbox event in ONE transaction.

    BEGIN IMMEDIATE takes SQLite's write lock up front, so no other writer
    can sneak in between our "read current version" and "write version+1".
    """
    if new_status not in VALID_STATUSES:
        raise ValueError(f"unknown status {new_status!r}")

    conn.execute("BEGIN IMMEDIATE")
    try:
        version = _next_version(conn, package_id)
        if _expect_version is not None and version - 1 < _expect_version:
            raise ValueError(f"{package_id} has no version {_expect_version} to correct")
        ev = _build_event(package_id, version, new_status,
                          event_time or utc_now_iso(), location,
                          event_id, _event_type,
                          {**(_extra_payload or {}),
                           **({"weight_grams": weight_grams} if weight_grams is not None else {})},
                          schema_version)
        _upsert_package(conn, ev, new_status)
        _insert_outbox(conn, ev)
        if crash_before_commit:
            raise SimulatedCrash("process died after both writes, before COMMIT")
        conn.execute("COMMIT")
        return ev
    except BaseException:
        conn.execute("ROLLBACK")   # undo BOTH writes
        raise


def record_correction(
    conn: sqlite3.Connection,
    package_id: str,
    corrects_version: int,
    corrected_status: str,
    *,
    effective_time: str,
    event_time: str | None = None,
    location: str | None = None,
    reason: str = "MIS_SCAN",
    event_id: str | None = None,
    schema_version: int = SCHEMA_VERSION,
) -> OutboxEvent:
    """A REVISION: "the fact recorded at version N was wrong; it was really X".

    It does NOT rewrite history.  It appends a NEW version (N+k) whose payload
    points back at the version it corrects.  event_time = when the correction
    was made (late!); effective_time = when the corrected fact applied in the
    real world.  Metrics for the window containing effective_time must change
    (Milestone 9: late corrections).
    """
    return record_status_change(
        conn, package_id, corrected_status,
        event_time=event_time, location=location, event_id=event_id,
        _event_type="PACKAGE_STATUS_CORRECTED",
        _extra_payload={"corrects_version": corrects_version,
                        "effective_time": effective_time, "reason": reason},
        _expect_version=corrects_version, schema_version=schema_version,
    )


RESOLUTION_SCHEMA_VERSION = 3     # CONFLICT_RESOLVED exists from contract v3 (contract.py)


def record_conflict_resolution(
    conn: sqlite3.Connection,
    package_id: str,
    resolves_version: int,
    chosen_event_id: str,
    *,
    reason: str,
    decided_by: str,
    event_time: str | None = None,
    event_id: str | None = None,
) -> OutboxEvent:
    """A HUMAN DECISION, recorded as an event: "at version N of this package, the true event
    is chosen_event_id".  Same transaction rules as every other change: the package's version
    goes up by one (its status does not change) and the outbox row is written atomically.

    Why an event and not a manual fix downstream: a fix applied only in the lakehouse is lost
    on the next replay (M10 Q2).  An event in the log is applied by every replay, the same way.
    The decision is about downstream data, so the source can't check that chosen_event_id was
    ever delivered; the projection applies it only if that event exists at version N.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute("SELECT status, entity_version FROM packages WHERE package_id = ?",
                           (package_id,)).fetchone()
        if row is None:
            raise ValueError(f"unknown package {package_id}")
        if not 1 <= resolves_version <= row["entity_version"]:
            raise ValueError(f"{package_id} has no version {resolves_version} to resolve")
        ev = OutboxEvent(
            event_id=event_id or str(uuid.uuid4()), package_id=package_id,
            entity_version=row["entity_version"] + 1, event_time=event_time or utc_now_iso(),
            event_type="CONFLICT_RESOLVED", schema_version=RESOLUTION_SCHEMA_VERSION,
            payload={"resolves_version": resolves_version, "chosen_event_id": chosen_event_id,
                     "reason": reason, "decided_by": decided_by})
        _upsert_package(conn, ev, row["status"])      # version + 1, status unchanged
        _insert_outbox(conn, ev)
        conn.execute("COMMIT")
        return ev
    except BaseException:
        conn.execute("ROLLBACK")
        raise


def naive_record_status_change(
    conn: sqlite3.Connection,
    package_id: str,
    new_status: str,
    *,
    event_time: str | None = None,
    crash_between_writes: bool = False,
) -> OutboxEvent:
    """BROKEN ON PURPOSE: two separate transactions ("dual write").

    Do not use.  Exists so tests and the demo can show the lost-event bug.
    """
    conn.execute("BEGIN IMMEDIATE")
    version = _next_version(conn, package_id)
    ev = _build_event(package_id, version, new_status,
                      event_time or utc_now_iso(), None)
    _upsert_package(conn, ev, new_status)
    conn.execute("COMMIT")                  # write #1 is now permanent

    if crash_between_writes:
        raise SimulatedCrash("process died between state write and outbox write")

    conn.execute("BEGIN IMMEDIATE")
    _insert_outbox(conn, ev)
    conn.execute("COMMIT")                  # write #2
    return ev


def fetch_outbox(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM outbox ORDER BY outbox_seq").fetchall()


def fetch_packages(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    return conn.execute("SELECT * FROM packages ORDER BY package_id").fetchall()


def iter_outbox_events(conn: sqlite3.Connection, after_seq: int = 0, limit: int | None = None):
    """Yield outbox rows as event-contract dicts, in outbox order (what the relay reads)."""
    sql = ("SELECT event_id, package_id, entity_version, event_time, event_type,"
           " schema_version, payload FROM outbox WHERE outbox_seq > ? ORDER BY outbox_seq")
    args: tuple = (after_seq,)
    if limit is not None:
        sql += " LIMIT ?"
        args += (limit,)
    for r in conn.execute(sql, args):
        d = dict(r)
        d["payload"] = json.loads(d["payload"])
        yield d


def read_outbox_page(conn: sqlite3.Connection, after_seq: int, limit: int) -> list[tuple[int, dict, str]]:
    """One page of (outbox_seq, event, created_at) after `after_seq`. Paged: bounded memory.
    created_at is TRANSPORT metadata (when the source committed it), used for latency."""
    rows = conn.execute(
        "SELECT outbox_seq, event_id, package_id, entity_version, event_time, event_type,"
        " schema_version, payload, created_at FROM outbox WHERE outbox_seq > ?"
        " ORDER BY outbox_seq LIMIT ?",
        (after_seq, limit),
    ).fetchall()
    out = []
    for r in rows:
        d = dict(r)
        seq, created = d.pop("outbox_seq"), d.pop("created_at")
        d["payload"] = json.loads(d["payload"])
        out.append((seq, d, created))
    return out


def backlog(conn: sqlite3.Connection, after_seq: int) -> tuple[int, str | None]:
    """(rows after the checkpoint, created_at of the oldest of them)."""
    r = conn.execute("SELECT count(*), min(created_at) FROM outbox WHERE outbox_seq > ?",
                     (after_seq,)).fetchone()
    return r[0], r[1]
