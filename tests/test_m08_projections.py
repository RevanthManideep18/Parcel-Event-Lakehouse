"""Milestone 8 tests: version-ordered, deterministic DuckDB projections."""

import json
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import LineageBroken, NeedsRebuild, Projector
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

FAST = RetryPolicy(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002)
T0 = datetime(2026, 11, 3, 8, 0, tzinfo=timezone.utc)


def _event(pkg, version, status, minutes, *, event_id=None, event_type="PACKAGE_STATUS_CHANGED",
           location=None, **extra):
    return {"event_id": event_id or str(uuid.uuid4()), "package_id": pkg, "entity_version": version,
            "event_time": (T0 + timedelta(minutes=minutes)).isoformat(timespec="milliseconds"),
            "ingestion_time": opdb.utc_now_iso(), "event_type": event_type, "schema_version": 1,
            "payload": {"status": status, "location": location, **extra}}


@pytest.fixture
def table(tmp_path):
    return lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))


@pytest.fixture
def proj(tmp_path, table):
    p = Projector(tmp_path / "proj.duckdb", table)
    yield p
    p.close()


def _status(proj, pkg):
    return proj.sql("SELECT status FROM current_status WHERE package_id = ?", [pkg])[0][0]


# ---------------------------------------------------------------- ordering by version
def test_out_of_order_arrival_still_gives_highest_version(table, proj):
    sink = lakehouse.IcebergSink(table, run_id="t")
    sink.write_batch(1, [_event("PKG-000001", 3, "IN_TRANSIT", 120)])          # newest first
    sink.write_batch(2, [_event("PKG-000001", 1, "CREATED", 0),
                         _event("PKG-000001", 2, "PICKED_UP", 60)])           # older ones later
    proj.apply_incremental()
    assert _status(proj, "PKG-000001") == "IN_TRANSIT"


def test_version_beats_event_time(table, proj):
    """A skewed scanner clock: v2 claims an EARLIER time than v1. Version still decides."""
    sink = lakehouse.IcebergSink(table, run_id="t")
    sink.write_batch(1, [_event("PKG-000002", 1, "CREATED", 500),
                         _event("PKG-000002", 2, "PICKED_UP", 10)])
    proj.apply_incremental()
    assert _status(proj, "PKG-000002") == "PICKED_UP"


def test_gap_in_versions_is_flagged_not_hidden(table, proj):
    sink = lakehouse.IcebergSink(table, run_id="t")
    sink.write_batch(1, [_event("PKG-000003", 1, "CREATED", 0), _event("PKG-000003", 3, "IN_TRANSIT", 90)])
    proj.apply_incremental()
    [(status, complete)] = proj.sql("SELECT status, history_complete FROM current_status")
    assert status == "IN_TRANSIT" and complete is False


# ---------------------------------------------------------------- equal versions
def test_equal_version_same_content_is_one_fact(table, proj):
    sink = lakehouse.IcebergSink(table, run_id="t")
    a = _event("PKG-000004", 1, "CREATED", 0)
    b = dict(a, event_id=str(uuid.uuid4()))            # same fact, re-emitted under a new id
    sink.write_batch(1, [a, b])
    proj.apply_incremental()
    assert _status(proj, "PKG-000004") == "CREATED"
    assert proj.sql("SELECT count(*) FROM version_conflicts") == [(0,)]


def test_equal_version_different_content_is_a_conflict(table, proj):
    sink = lakehouse.IcebergSink(table, run_id="t")
    sink.write_batch(1, [_event("PKG-000005", 1, "CREATED", 0),
                         _event("PKG-000005", 2, "IN_TRANSIT", 60),
                         _event("PKG-000005", 2, "DELIVERED", 60)])
    proj.apply_incremental()
    [(status, cands, conflict)] = proj.sql(
        "SELECT status, candidate_statuses, has_conflict FROM current_status")
    assert (status, cands, conflict) == ("CONFLICT", ["DELIVERED", "IN_TRANSIT"], True)
    [(delivered, clean)] = proj.sql("SELECT delivered_at, history_clean FROM delivery_facts")
    assert delivered is None and clean is False        # not counted as a delivery


def test_conflict_at_an_older_version_keeps_current_status_but_flags_history(table, proj):
    sink = lakehouse.IcebergSink(table, run_id="t")
    sink.write_batch(1, [_event("PKG-000006", 1, "CREATED", 0),
                         _event("PKG-000006", 2, "EXCEPTION", 30),
                         _event("PKG-000006", 2, "PICKED_UP", 30),       # contradicts v2
                         _event("PKG-000006", 3, "DELIVERED", 90)])
    proj.apply_incremental()
    [(status, failed, clean)] = proj.sql(
        "SELECT status, failed_attempts, history_clean FROM delivery_facts")
    assert status == "DELIVERED" and failed == 0 and clean is False   # the doubtful v2 not counted


# ---------------------------------------------------------------- corrections
def test_correction_turns_a_delivery_into_an_exception(table, proj):
    sink = lakehouse.IcebergSink(table, run_id="t")
    sink.write_batch(1, [_event("PKG-000007", 1, "CREATED", 0), _event("PKG-000007", 2, "DELIVERED", 300)])
    proj.apply_incremental()
    assert proj.sql("SELECT delivered FROM delivery_metrics") == [(1,)]
    sink.write_batch(2, [_event("PKG-000007", 3, "EXCEPTION", 2000, event_type="PACKAGE_STATUS_CORRECTED",
                                corrects_version=2, effective_time=(T0 + timedelta(minutes=300)).isoformat(),
                                reason="MIS_SCAN")])
    proj.apply_incremental()
    [(status, delivered_at, corrected)] = proj.sql(
        "SELECT status, delivered_at, corrected FROM delivery_facts")
    assert (status, delivered_at, corrected) == ("EXCEPTION", None, True)
    assert proj.sql("SELECT delivered, corrected FROM delivery_metrics") == [(0, 1)]


# ---------------------------------------------------------------- against the system of record
@pytest.fixture
def pipeline_lake(tmp_path):
    def build(name, ccfg, batch_size=150, crash_at=None):
        root = tmp_path / name
        db = root / "op.db"
        root.mkdir()
        c = opdb.connect(db)
        opdb.init_schema(c)
        generator.generate(c, generator.GenConfig(seed=8, n_packages=150, max_events=900,
                                                  p_correction=0.2))
        c.close()
        table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
        state = root / "state.db"
        if crash_at:
            with pytest.raises(opdb.SimulatedCrash):
                Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
                         PipelineConfig(batch_size=batch_size, crash_after_sink_commit_batch=crash_at),
                         ccfg, retry=FAST, state=StateStore(state)).run()
        Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
                 PipelineConfig(batch_size=batch_size), ccfg, retry=FAST, state=StateStore(state)).run()
        return db, table, root
    return build


def test_current_status_matches_the_operational_database(pipeline_lake):
    db, table, root = pipeline_lake("a", chaos.ChaosConfig(p_conflict=0.03))
    p = Projector(root / "proj.duckdb", table)
    p.apply_incremental()
    truth = dict(sqlite3.connect(db).execute("SELECT package_id, status FROM packages"))
    rows = p.sql("SELECT package_id, status, candidate_statuses FROM current_status")
    assert {r[0] for r in rows} == set(truth)
    for pkg, status, cands in rows:
        if status == "CONFLICT":
            assert truth[pkg] in cands
        else:
            assert status == truth[pkg], pkg
    assert any(r[1] == "CONFLICT" for r in rows)        # the test really exercised conflicts


def test_delivery_facts_match_truth_from_the_outbox(pipeline_lake):
    db, table, root = pipeline_lake("b", chaos.ChaosConfig(p_conflict=0.02))
    p = Projector(root / "proj.duckdb", table)
    p.apply_incremental()
    c = sqlite3.connect(db)
    events = {}
    for pkg, v, et, t, payload in c.execute("SELECT package_id, entity_version, event_type,"
                                             " event_time, payload FROM outbox"):
        events.setdefault(pkg, []).append((v, et, t, json.loads(payload)["status"]))
    facts = p.sql("SELECT package_id, created_at, delivered_at, failed_attempts, corrected"
                  " FROM delivery_facts WHERE history_clean")
    assert len(facts) > 100
    for pkg, created, delivered, failed, corrected in facts:
        evs = sorted(events[pkg])
        assert created.isoformat(timespec="milliseconds") == evs[0][2]
        last = evs[-1]
        assert (delivered is not None) == (last[3] == "DELIVERED")
        if delivered:
            assert delivered.isoformat(timespec="milliseconds") == last[2]
        assert failed == sum(1 for e in evs if e[3] == "EXCEPTION" and e[1] == "PACKAGE_STATUS_CHANGED")
        assert corrected == any(e[1] == "PACKAGE_STATUS_CORRECTED" for e in evs)


def test_same_events_any_arrival_order_any_batching_same_projection(pipeline_lake):
    """Determinism: different chaos seeds (order, duplicates, lateness), batch sizes and a
    crash/recovery in one of them. No conflicts here: those are arrival noise by design."""
    base = dict(p_conflict=0, p_duplicate=0.15, p_late=0.05)
    _, t1, r1 = pipeline_lake("x", chaos.ChaosConfig(seed=1, **base), batch_size=50)
    _, t2, r2 = pipeline_lake("y", chaos.ChaosConfig(seed=99, **base), batch_size=333, crash_at=2)
    p1, p2 = Projector(r1 / "p.duckdb", t1), Projector(r2 / "p.duckdb", t2)
    p1.apply_incremental()
    p2.apply_incremental()
    for view in ("current_status", "delivery_facts", "delivery_metrics"):
        assert p1.fingerprint(view) == p2.fingerprint(view), view


def test_incremental_equals_rebuild_after_many_runs(tmp_path, pipeline_lake):
    db, table, root = pipeline_lake("c", chaos.ChaosConfig(p_conflict=0.02), crash_at=3)
    inc = Projector(root / "inc.duckdb", table)
    inc.apply_incremental()
    c = opdb.connect(db)
    for i in range(40):
        opdb.record_status_change(c, f"PKG-6{i:05d}", "CREATED")
    c.close()
    Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), PipelineConfig(batch_size=150),
             retry=FAST, state=StateStore(root / "state.db")).run()
    stats = inc.apply_incremental()
    assert stats["rows_read"] >= 40 and stats["snapshots"] >= 1          # only the new data
    ref = Projector(root / "ref.duckdb", table)
    ref.rebuild()
    for view in ("proj_versions", "current_status", "version_conflicts", "delivery_metrics"):
        assert inc.fingerprint(view) == ref.fingerprint(view), view


def test_incremental_is_idempotent_and_progress_survives_reopen(tmp_path, table):
    sink = lakehouse.IcebergSink(table, run_id="t")
    sink.write_batch(1, [_event("PKG-000008", 1, "CREATED", 0)])
    p = Projector(tmp_path / "p.duckdb", table)
    assert p.apply_incremental()["snapshots"] == 1
    p.close()
    p = Projector(tmp_path / "p.duckdb", table)          # a new process
    assert p.apply_incremental() == {"snapshots": 0, "files": 0, "rows_read": 0}
    sink.write_batch(2, [_event("PKG-000008", 2, "PICKED_UP", 5)])
    assert p.apply_incremental()["snapshots"] == 1 and _status(p, "PKG-000008") == "PICKED_UP"


def test_broken_lineage_requires_rebuild(tmp_path, table, proj):
    lakehouse.IcebergSink(table, run_id="t").write_batch(1, [_event("PKG-000009", 1, "CREATED", 0)])
    proj.apply_incremental()
    proj.con.execute("UPDATE proj_progress SET last_snapshot_id = 12345")   # e.g. expired/rolled back
    with pytest.raises(LineageBroken):
        proj.apply_incremental()
    proj.rebuild()
    assert _status(proj, "PKG-000009") == "CREATED"


def test_a_delete_snapshot_requires_rebuild(table, proj):
    sink = lakehouse.IcebergSink(table, run_id="t")
    sink.write_batch(1, [_event("PKG-000010", 1, "CREATED", 0), _event("PKG-000011", 1, "CREATED", 0)])
    proj.apply_incremental()
    table.delete("package_id == 'PKG-000011'")          # not an append: rows disappeared
    with pytest.raises(NeedsRebuild):
        proj.apply_incremental()
    proj.rebuild()
    assert [r[0] for r in proj.sql("SELECT package_id FROM current_status")] == ["PKG-000010"]
