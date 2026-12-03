"""CONFLICT_RESOLVED (contract v3): human decisions recorded as events, so replays keep them."""

import json
import sqlite3
import uuid

import pytest

from parcel_lakehouse import chaos, contract, generator, lakehouse, opdb
from parcel_lakehouse.compatibility import check_contract_change
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.replay import compare_projections, replay_into
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore
from parcel_lakehouse.windows import WindowPublisher

FAST = RetryPolicy(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002)
E = {k: str(uuid.UUID(int=i, version=4)) for i, k in enumerate(["e1", "e2a", "e2b", "r3", "r4", "rx", "e5"], 1)}


def _ev(eid, version, etype="PACKAGE_STATUS_CHANGED", sv=2, t="2026-11-03T10:00:00.000+00:00", **payload):
    return {"event_id": E.get(eid, eid), "package_id": "PKG-000001", "entity_version": version,
            "event_time": t, "event_type": etype, "schema_version": sv, "payload": payload,
            "ingestion_time": "2026-11-03T12:00:00.000+00:00"}


def _resolution(eid, version, resolves, chosen, t="2026-12-01T09:00:00.000+00:00"):
    return _ev(eid, version, "CONFLICT_RESOLVED", 3, t, resolves_version=resolves,
               chosen_event_id=E.get(chosen, chosen), reason="checked courier scan log",
               decided_by="ops-analyst-07")


CREATED = _ev("e1", 1, status="CREATED", location="HUB-A", t="2026-11-02T08:00:00.000+00:00")
IN_TRANSIT = _ev("e2a", 2, status="IN_TRANSIT", location="HUB-B")
DELIVERED = _ev("e2b", 2, status="DELIVERED", location="DOOR")       # same version: a conflict


def _project(tmp_path, *batches, name="p"):
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / f"lake_{name}"))
    sink = lakehouse.IcebergSink(table, run_id="t")
    for i, b in enumerate(batches, 1):
        sink.write_batch(i, b)
    p = Projector(tmp_path / f"{name}.duckdb", table)
    p.apply_incremental()
    return p


def _status(p):
    return p.sql("SELECT status, entity_version, has_conflict FROM current_status")[0]


# ---------------------------------------------------------------- contract
def test_v3_adds_only_a_new_event_type_so_it_is_compatible():
    assert check_contract_change(contract.PAYLOAD_SPECS[2], contract.PAYLOAD_SPECS[3]) == []


@pytest.mark.parametrize("change, code", [
    ({}, None),
    ({"schema_version": 2}, "BAD:event_type"),                        # the type doesn't exist in v2
    ({"p_resolves_version": 5}, "BAD:payload.resolves_version"),      # must point backwards
    ({"p_chosen_event_id": "e2b"}, "BAD:payload.chosen_event_id"),    # not a uuid
    ({"p_decided_by": None}, "BAD:payload.decided_by"),
    ({"p_status": "DELIVERED"}, "UNKNOWN_FIELD:payload.status"),      # a decision carries no status
])
def test_conflict_resolved_contract(change, code):
    ev = _resolution("r3", 3, 2, "e2b")
    ev.pop("ingestion_time")
    for k, v in change.items():
        if k.startswith("p_"):
            ev["payload"][k[2:]] = v
        else:
            ev[k] = v
    _, errs = contract.validate(json.dumps(ev))
    assert (errs == []) if code is None else (code in errs), errs


def test_recording_a_resolution_bumps_the_version_but_not_the_status(tmp_path):
    c = opdb.connect(tmp_path / "op.db")
    opdb.init_schema(c)
    opdb.record_status_change(c, "PKG-000001", "CREATED")
    opdb.record_status_change(c, "PKG-000001", "IN_TRANSIT")
    ev = opdb.record_conflict_resolution(c, "PKG-000001", 2, E["e2a"], reason="r", decided_by="ops-1")
    assert (ev.entity_version, ev.event_type, ev.schema_version) == (3, "CONFLICT_RESOLVED", 3)
    assert tuple(c.execute("SELECT status, entity_version FROM packages").fetchone()) == ("IN_TRANSIT", 3)
    assert contract.validate(json.dumps(ev.__dict__))[1] == []
    with pytest.raises(ValueError, match="no version 9"):
        opdb.record_conflict_resolution(c, "PKG-000001", 9, E["e2a"], reason="r", decided_by="ops-1")
    with pytest.raises(ValueError, match="unknown package"):
        opdb.record_conflict_resolution(c, "PKG-999999", 1, E["e2a"], reason="r", decided_by="ops-1")


# ---------------------------------------------------------------- projections
def test_without_a_decision_it_stays_a_conflict(tmp_path):
    assert _status(_project(tmp_path, [CREATED, IN_TRANSIT, DELIVERED])) == ("CONFLICT", 2, True)


def test_a_decision_settles_the_conflict_and_never_becomes_a_status_itself(tmp_path):
    p = _project(tmp_path, [CREATED, IN_TRANSIT, DELIVERED], [_resolution("r3", 3, 2, "e2b")])
    assert _status(p) == ("DELIVERED", 2, False)                        # status from the FACT at v2
    assert p.sql("SELECT history_complete FROM current_status")[0][0]   # v3 (the decision) counts
    [(n, statuses)] = p.sql("SELECT count(*), any_value(statuses_before) FROM resolved_conflicts")
    assert (n, statuses) == (1, ["DELIVERED", "IN_TRANSIT"])
    assert p.sql("SELECT delivered, conflicts, conflicts_resolved FROM delivery_metrics")[0] == (1, 0, 1)


def test_the_latest_decision_wins_and_the_earlier_one_stays_as_history(tmp_path):
    p = _project(tmp_path, [CREATED, IN_TRANSIT, DELIVERED],
                 [_resolution("r3", 3, 2, "e2b"), _resolution("r4", 4, 2, "e2a")])
    assert _status(p) == ("IN_TRANSIT", 2, False)
    assert p.sql("SELECT decided_at_version FROM resolutions")[0][0] == 4
    assert p.sql("SELECT count(*) FROM proj_versions WHERE event_type = 'CONFLICT_RESOLVED'")[0][0] == 2


def test_a_decision_naming_a_missing_event_changes_nothing_and_is_reported(tmp_path):
    p = _project(tmp_path, [CREATED, IN_TRANSIT, DELIVERED], [_resolution("rx", 3, 2, str(uuid.uuid4()))])
    assert _status(p) == ("CONFLICT", 2, True)                          # never drops every candidate
    assert p.sql("SELECT resolutions_unmatched FROM delivery_metrics")[0][0] == 1


def test_a_decision_about_an_old_version_does_not_roll_status_back(tmp_path):
    later = _ev("e5", 4, status="EXCEPTION", location="HUB-C", t="2026-11-04T10:00:00.000+00:00")
    # the decision is made after v4, so through the outbox it gets the NEXT version: 5
    p = _project(tmp_path, [CREATED, IN_TRANSIT, DELIVERED, later], [_resolution("r3", 5, 2, "e2b")])
    assert _status(p) == ("EXCEPTION", 4, False)


def test_arrival_order_does_not_matter(tmp_path):
    a = _project(tmp_path, [CREATED, IN_TRANSIT, DELIVERED], [_resolution("r3", 3, 2, "e2b")], name="a")
    b = _project(tmp_path, [_resolution("r3", 3, 2, "e2b")], [DELIVERED], [CREATED, IN_TRANSIT], name="b")
    for v in ("current_status", "delivery_facts", "delivery_metrics"):
        assert a.fingerprint(v) == b.fingerprint(v), v


def test_a_late_decision_does_not_move_the_event_time_watermark(tmp_path):
    p = _project(tmp_path, [CREATED, IN_TRANSIT, DELIVERED])
    before = WindowPublisher(tmp_path / "w1.duckdb", p).watermark()
    lakehouse.IcebergSink(p.table, run_id="t").write_batch(9, [_resolution("r3", 3, 2, "e2b")])
    p.apply_incremental()
    assert WindowPublisher(tmp_path / "w2.duckdb", p).watermark() == before


# ---------------------------------------------------------------- end to end, and replay
def test_decisions_flow_through_the_pipeline_and_survive_a_replay(tmp_path):
    """Main line: chaos invents conflicting copies -> CONFLICT. An operator checks the source
    and records a decision per conflict (CONFLICT_RESOLVED, through the outbox). The next run
    settles them. A replay into a separate table then agrees with the main line: before
    this event existed, a manual fix would have been lost there (M10 Q2)."""
    db = tmp_path / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=8, n_packages=200, max_events=900))
    c.close()
    cat = lakehouse.open_catalog(tmp_path / "lake")
    table = lakehouse.get_or_create_raw_table(cat)
    st = StateStore(tmp_path / "state.db")
    run = lambda: Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),  # noqa: E731
                           PipelineConfig(batch_size=100), chaos.ChaosConfig(p_conflict=0.04),
                           retry=FAST, state=st).run()
    run()
    proj = Projector(tmp_path / "proj.duckdb", table)
    proj.apply_incremental()
    open_ = proj.sql("SELECT package_id, entity_version FROM version_conflicts ORDER BY ALL")
    assert open_, "precondition: chaos produced conflicts"
    delivered_before = proj.sql("SELECT delivered FROM delivery_metrics")[0][0]

    c = opdb.connect(db)
    for pkg, v in open_:                    # the simulated operator: "what does the source say?"
        truth = c.execute("SELECT event_id FROM outbox WHERE package_id = ? AND entity_version = ?",
                          (pkg, v)).fetchone()[0]
        opdb.record_conflict_resolution(c, pkg, v, truth, reason="matches source system",
                                        decided_by="ops-analyst-07")
    truth_status = dict(c.execute("SELECT package_id, status FROM packages"))
    c.close()
    run()
    proj.apply_incremental()

    assert proj.sql("SELECT count(*) FROM version_conflicts")[0][0] == 0
    assert proj.sql("SELECT conflicts_resolved, resolutions_unmatched FROM delivery_metrics")[0] == (len(open_), 0)
    assert dict(proj.sql("SELECT package_id, status FROM current_status")) == truth_status
    assert proj.sql("SELECT delivered FROM delivery_metrics")[0][0] >= delivered_before
    ref = Projector(tmp_path / "ref.duckdb", table.refresh())
    ref.rebuild()
    assert proj.fingerprint("current_status") == ref.fingerprint("current_status")

    rtable, _ = replay_into(db, cat, "replay.raw_events", tmp_path / "replay_state.db")
    rp = Projector(tmp_path / "replay.duckdb", rtable)
    rp.rebuild()
    cmp = compare_projections(proj, rp)
    assert cmp["current_status"] and cmp["delivery_facts"] and cmp["status_differs"] == []
    assert not cmp["delivery_metrics"]      # only conflicts_resolved differs: the replay never had any
    assert rp.sql("SELECT conflicts_resolved FROM delivery_metrics")[0][0] == 0


# ---------------------------------------------------------------- per-consumer dedupe (found here)
def test_each_consumer_has_its_own_dedupe_index(tmp_path):
    db = tmp_path / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=5, n_packages=50, max_events=200))
    c.close()
    st = StateStore(tmp_path / "state.db")
    clean = chaos.ChaosConfig(p_duplicate=0, p_malformed=0, p_conflict=0)
    first = Pipeline(db, ListSink(run_id="raw_ingest"), PipelineConfig(), clean, retry=FAST, state=st).run()
    second_sink = ListSink(run_id="audit_copy")
    Pipeline(db, second_sink, PipelineConfig(), clean, retry=FAST, state=st, consumer="audit_copy").run()
    assert first.valid == len(second_sink.rows) == 200      # before the fix: 0 for the second


def test_old_dedupe_table_keyed_by_event_id_alone_is_rekeyed(tmp_path):
    p = tmp_path / "state.db"
    c = sqlite3.connect(p)
    c.executescript("""
        CREATE TABLE seen_events (event_id TEXT PRIMARY KEY, content_sha TEXT NOT NULL,
            consumer TEXT NOT NULL, batch_no INTEGER NOT NULL, first_seen_at TEXT NOT NULL,
            outbox_seq INTEGER) STRICT;
        INSERT INTO seen_events VALUES ('a', 'sha', 'raw_ingest', 1, '2026-11-01', 7);""")
    c.close()
    st = StateStore(p)
    pk = [r[1] for r in sorted(sqlite3.connect(p).execute("PRAGMA table_info(seen_events)"),
                               key=lambda r: r[5]) if r[5]]
    assert pk == ["consumer", "event_id"]
    assert st.lookup(["a"], "raw_ingest") == {"a": "sha"} and st.lookup(["a"], "other") == {}
