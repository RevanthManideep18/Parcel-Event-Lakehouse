"""Milestone 10 tests: schema evolution, incompatible changes, time travel, replay."""

import dataclasses
import json
import sqlite3
from datetime import datetime, timezone

import pytest
from pyiceberg.exceptions import ValidationError
from pyiceberg.types import LongType, StringType

from parcel_lakehouse import chaos, contract, generator, lakehouse, opdb
from parcel_lakehouse.compatibility import (ContractRegistry, IncompatibleSchemaChange,
                                            add_optional_column, check_table_change)
from parcel_lakehouse.contract import FieldSpec
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.quarantine import SqliteQuarantine
from parcel_lakehouse.replay import compare_projections, compare_raw, replay_into
from parcel_lakehouse.state import StateStore

CUTOVER = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)
V2 = {"event_id": "8f14e45f-ceea-467f-a0c6-5b1e6c9e2a10", "package_id": "PKG-000001",
      "entity_version": 1, "event_time": "2026-11-03T09:00:00.000+00:00",
      "event_type": "PACKAGE_STATUS_CHANGED", "schema_version": 2,
      "payload": {"status": "CREATED", "location": None, "weight_grams": 1200}}


def _with(**kw):
    d = json.loads(json.dumps(V2))
    for k, v in kw.items():
        if k.startswith("p_"):
            d["payload"][k[2:]] = v
        else:
            d[k] = v
    return d


# ---------------------------------------------------------------- contract v2
def test_v2_with_and_without_the_optional_field_is_valid():
    assert contract.validate(V2)[1] == []
    no_weight = _with()
    del no_weight["payload"]["weight_grams"]
    assert contract.validate(no_weight)[1] == []


@pytest.mark.parametrize("event, code", [
    (_with(schema_version=1), "UNKNOWN_FIELD:payload.weight_grams"),   # v1 never had it
    (_with(p_weight_grams="heavy"), "BAD:payload.weight_grams"),
    (_with(p_weight_grams=0), "BAD:payload.weight_grams"),
    (_with(p_weight_grams=200_000), "BAD:payload.weight_grams"),
    (_with(schema_version=4), "UNSUPPORTED_SCHEMA_VERSION"),   # v3 exists since CONFLICT_RESOLVED
])
def test_contract_rejects(event, code):
    assert code in contract.validate(event)[1]


# ---------------------------------------------------------------- compatibility registry
LATEST = max(contract.PAYLOAD_SPECS)          # 3 since CONFLICT_RESOLVED; proposals build on it


def _next(**changes):
    spec = {et: dict(fields) for et, fields in contract.PAYLOAD_SPECS[LATEST].items()}
    for et in spec:
        for name, fs in changes.items():
            if fs is None:
                spec[et].pop(name, None)
            else:
                spec[et][name] = fs
    return spec


def test_adding_an_optional_field_is_accepted():
    reg = ContractRegistry.current()
    reg.register(LATEST + 1, _next(signature_required=FieldSpec(("str", "null"), required=False)))
    assert reg.latest == LATEST + 1


@pytest.mark.parametrize("change, expect", [
    ({"weight_grams": None}, "field removed"),
    ({"weight_grams": FieldSpec(("str",), required=False)}, "type changed"),
    ({"courier_id": FieldSpec(("str",))}, "new field is REQUIRED"),
    ({"weight_grams": FieldSpec(("int",), required=True, min=1, max=100_000)}, "optional -> required"),
    ({"location": FieldSpec(("str", "null"), required=False)}, "required -> optional"),
    ({"weight_grams": FieldSpec(("int",), required=False, min=1, max=50_000)}, "maximum narrowed"),
])
def test_incompatible_changes_are_rejected_with_reasons(change, expect):
    reg = ContractRegistry.current()
    with pytest.raises(IncompatibleSchemaChange) as e:
        reg.register(LATEST + 1, _next(**change))
    assert any(expect in v for v in e.value.violations)
    assert reg.latest == LATEST                          # nothing registered


# ---------------------------------------------------------------- data: v1 -> v2 rolling upgrade
@pytest.fixture
def mixed_db(tmp_path):
    db = tmp_path / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    stats = generator.generate(c, generator.GenConfig(seed=10, n_packages=160, max_events=900,
                                                      v2_cutover=CUTOVER))
    c.close()
    assert 0 < stats["v2_events"] < 900
    return db


def test_generator_v2_cutover_changes_nothing_before_it(tmp_path):
    def dump(name, cfg):
        c = opdb.connect(tmp_path / f"{name}.db")
        opdb.init_schema(c)
        generator.generate(c, cfg)
        return [e for e in opdb.iter_outbox_events(c)]
    base = dump("base", generator.GenConfig(seed=10, n_packages=80, max_events=400))
    v2 = dump("v2", generator.GenConfig(seed=10, n_packages=80, max_events=400, v2_cutover=CUTOVER))
    early = [i for i, e in enumerate(v2) if e["event_time"] < CUTOVER.isoformat()]
    assert all(base[i] == v2[i] for i in early)          # same events up to the cutover
    assert any(e["schema_version"] == 2 for e in v2)


@pytest.fixture
def lake(tmp_path, mixed_db):
    """Main line: v1 data first, column added mid-stream, v2 data after (like production)."""
    catalog = lakehouse.open_catalog(tmp_path / "lake")
    table = lakehouse.get_or_create_raw_table(catalog)
    proj = Projector(tmp_path / "proj.duckdb", table)
    c = sqlite3.connect(mixed_db)
    cut_seq = c.execute("SELECT min(outbox_seq) FROM outbox WHERE schema_version = 2").fetchone()[0]
    st = tmp_path / "state.db"
    Pipeline(mixed_db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
             PipelineConfig(batch_size=120, max_outbox_seq=cut_seq - 1), state=StateStore(st)).run()
    proj.apply_incremental()
    before = {"snapshot": table.current_snapshot().snapshot_id, "fp": proj.fingerprint("current_status")}
    assert add_optional_column(table, "weight_grams", LongType(), "contract v2") is True
    Pipeline(mixed_db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
             PipelineConfig(batch_size=120), state=StateStore(st)).run()
    proj.apply_incremental()
    return {"db": mixed_db, "catalog": catalog, "table": table, "proj": proj, "before": before,
            "root": tmp_path}


def test_mixed_v1_v2_stream_needs_no_quarantine(tmp_path, mixed_db):
    q = SqliteQuarantine(tmp_path / "q.db")
    m = Pipeline(mixed_db, lakehouse.IcebergSink(
        lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "l")), run_id="x"),
        PipelineConfig(), chaos.ChaosConfig(p_malformed=0, p_conflict=0, p_duplicate=0),
        quarantine=q).run()
    assert m.quarantined_contract == 0 and m.valid == 900


def test_a_v4_event_from_a_too_new_producer_is_quarantined(tmp_path, mixed_db):
    c = opdb.connect(mixed_db)
    opdb.record_status_change(c, "PKG-777777", "CREATED", schema_version=4)
    c.close()
    q = SqliteQuarantine(tmp_path / "q.db")
    Pipeline(mixed_db, lakehouse.IcebergSink(
        lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "l")), run_id="x"),
        PipelineConfig(), chaos.ChaosConfig(p_malformed=0, p_conflict=0), quarantine=q).run()
    [row] = q.rows("CONTRACT")
    assert row["package_id"] == "PKG-777777" and "UNSUPPORTED_SCHEMA_VERSION" in row["error_codes"]


# ---------------------------------------------------------------- iceberg evolution
def test_new_column_filled_for_v2_rows_null_for_older(lake):
    rows = lake["table"].scan(selected_fields=("schema_version", "payload", "weight_grams")).to_arrow().to_pylist()
    for r in rows:
        assert r["weight_grams"] == json.loads(r["payload"]).get("weight_grams")
    assert any(r["weight_grams"] for r in rows) and any(r["weight_grams"] is None for r in rows)


def test_add_optional_column_is_idempotent_and_refuses_a_clash(lake):
    assert add_optional_column(lake["table"], "weight_grams", LongType(), "x") is False
    with pytest.raises(IncompatibleSchemaChange):
        add_optional_column(lake["table"], "weight_grams", StringType(), "x")


def test_iceberg_itself_rejects_a_type_change_and_our_policy_rejects_a_drop(lake):
    with pytest.raises(ValidationError):
        with lake["table"].update_schema() as u:
            u.update_column("package_id", LongType())
    with pytest.raises(IncompatibleSchemaChange, match="payload"):
        check_table_change("drop", "payload")             # Iceberg would allow this one


def test_time_travel_reads_the_old_schema_and_old_answers(lake):
    t, b = lake["table"], lake["before"]
    old = t.scan(snapshot_id=b["snapshot"]).to_arrow()
    assert "weight_grams" not in old.column_names
    p = Projector(lake["root"] / "asof.duckdb", t)
    p.rebuild(snapshot_id=b["snapshot"])
    assert p.fingerprint("current_status") == b["fp"]     # "what we knew then", reproduced


def test_incremental_across_the_schema_change_equals_rebuild(lake):
    ref = Projector(lake["root"] / "ref.duckdb", lake["table"])
    ref.rebuild()
    for v in ("proj_versions", "current_status", "delivery_metrics"):
        assert lake["proj"].fingerprint(v) == ref.fingerprint(v), v
    assert lake["proj"].sql("SELECT packages_with_weight FROM delivery_metrics")[0][0] > 0


# ---------------------------------------------------------------- replay
def test_replay_into_a_separate_target_matches_and_leaves_main_untouched(lake):
    main = lake["table"]
    main_snap = main.current_snapshot().snapshot_id
    rt, m = replay_into(lake["db"], lake["catalog"], "parcel_replay.raw_events",
                        lake["root"] / "replay_state.db")
    assert main.refresh().current_snapshot().snapshot_id == main_snap
    d = compare_raw(main, rt, lake["db"])
    assert d.identical_for_source, d
    assert d.not_in_source["replay"] == 0                 # a clean replay invents nothing
    rp = Projector(lake["root"] / "replay.duckdb", rt)
    rp.apply_incremental()
    cmp = compare_projections(lake["proj"], rp)
    truth = dict(sqlite3.connect(lake["db"]).execute("SELECT package_id, status FROM packages"))
    for pkg, main_status, replay_status in cmp["status_differs"]:
        assert main_status == "CONFLICT" and replay_status == truth[pkg]   # replay resolves them
    assert all(s == truth[p] for p, s in rp.sql("SELECT package_id, status FROM current_status"))


def test_replay_again_is_a_no_op(lake):
    args = (lake["db"], lake["catalog"], "parcel_replay.raw_events", lake["root"] / "rs.db")
    _, m1 = replay_into(*args)
    _, m2 = replay_into(*args)
    assert m1.valid == 900 and m2.outbox_rows_read == 0 and m2.valid == 0
