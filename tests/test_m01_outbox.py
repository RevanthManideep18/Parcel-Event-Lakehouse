"""Milestone 1 tests: the transactional outbox and the dual-write bug it fixes."""

import json
import sqlite3

import pytest

from parcel_lakehouse import opdb

PKG = "PKG-000042"


@pytest.fixture
def conn(tmp_path):
    c = opdb.connect(tmp_path / "op.db")
    opdb.init_schema(c)
    yield c
    c.close()


def test_state_and_event_are_written_together(conn):
    ev = opdb.record_status_change(conn, PKG, "CREATED")
    [pkg] = opdb.fetch_packages(conn)
    [row] = opdb.fetch_outbox(conn)
    assert pkg["status"] == "CREATED" and pkg["entity_version"] == 1
    assert row["event_id"] == ev.event_id and row["entity_version"] == 1


def test_crash_before_commit_leaves_no_trace(conn):
    opdb.record_status_change(conn, PKG, "CREATED")
    with pytest.raises(opdb.SimulatedCrash):
        opdb.record_status_change(conn, PKG, "PICKED_UP", crash_before_commit=True)
    [pkg] = opdb.fetch_packages(conn)
    assert pkg["status"] == "CREATED" and pkg["entity_version"] == 1
    assert len(opdb.fetch_outbox(conn)) == 1  # neither write survived


def test_naive_dual_write_loses_an_event(conn):
    """Documents the bug: state moved to v2, but no v2 event exists."""
    opdb.naive_record_status_change(conn, PKG, "CREATED")
    with pytest.raises(opdb.SimulatedCrash):
        opdb.naive_record_status_change(conn, PKG, "PICKED_UP", crash_between_writes=True)
    [pkg] = opdb.fetch_packages(conn)
    versions = [r["entity_version"] for r in opdb.fetch_outbox(conn)]
    assert pkg["entity_version"] == 2
    assert versions == [1]


def test_every_state_version_has_exactly_one_event(conn):
    for s in ["CREATED", "PICKED_UP", "IN_TRANSIT", "DELIVERED"]:
        opdb.record_status_change(conn, PKG, s)
    [pkg] = opdb.fetch_packages(conn)
    versions = [r["entity_version"] for r in opdb.fetch_outbox(conn)]
    assert versions == list(range(1, pkg["entity_version"] + 1))


def test_event_contract_fields(conn):
    opdb.record_status_change(conn, PKG, "IN_TRANSIT",
                              event_time="2026-12-01T10:00:00.000+00:00", location="HUB-EAST")
    [row] = opdb.fetch_outbox(conn)
    assert row["schema_version"] == 1
    assert row["event_type"] == "PACKAGE_STATUS_CHANGED"
    assert row["event_time"] == "2026-12-01T10:00:00.000+00:00"
    assert json.loads(row["payload"]) == {"status": "IN_TRANSIT", "location": "HUB-EAST"}


def test_invalid_status_writes_nothing(conn):
    with pytest.raises(ValueError):
        opdb.record_status_change(conn, PKG, "TELEPORTED")
    assert opdb.fetch_packages(conn) == [] and opdb.fetch_outbox(conn) == []


def test_database_rejects_duplicate_version_event(conn):
    """Second line of defence: the schema itself forbids two events for one version."""
    opdb.record_status_change(conn, PKG, "CREATED")
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO outbox (event_id, package_id, entity_version, event_time, event_type,"
            " schema_version, payload, created_at) VALUES ('x', ?, 1, 't', 'e', 1, '{}', 't')",
            (PKG,),
        )


def test_second_writer_waits_for_write_lock(tmp_path):
    """BEGIN IMMEDIATE: only one writer at a time, so versions can't be skipped or reused."""
    path = tmp_path / "op.db"
    a = opdb.connect(path)
    opdb.init_schema(a)
    b = sqlite3.connect(path, autocommit=True, timeout=0)  # don't wait at all
    a.execute("BEGIN IMMEDIATE")
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        b.execute("BEGIN IMMEDIATE")
    a.execute("ROLLBACK")
    a.close()
    b.close()
