"""Milestone 4 tests: raw events in a real Iceberg table with a persistent SQLite catalog."""

import itertools
from datetime import timezone

import pyarrow.dataset as ds
import pytest

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig

NO_CHAOS = chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0, reorder_window=0)


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "op.db"
    c = opdb.connect(path)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=4, n_packages=80, max_events=400))
    c.close()
    return path


@pytest.fixture
def table(tmp_path):
    return lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))


def _events(db, n=50):
    c = opdb.connect(db)
    out = [dict(e, ingestion_time=opdb.utc_now_iso())
           for e in itertools.islice(opdb.iter_outbox_events(c), n)]
    c.close()
    return out


def test_table_has_contract_schema_and_day_partitioning(table):
    names = [f.name for f in table.schema().fields]
    assert names[:8] == ["event_id", "package_id", "entity_version", "event_time",
                         "ingestion_time", "event_type", "schema_version", "payload"]
    assert all(f.required for f in table.schema().fields)
    [pf] = table.spec().fields
    assert pf.name == "event_day" and str(pf.transform) == "day"


def test_catalog_persists_across_reopen(tmp_path, db):
    t1 = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))
    lakehouse.IcebergSink(t1).write_batch(1, _events(db))
    t2 = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))  # new process, in effect
    assert t2.current_snapshot().snapshot_id == t1.current_snapshot().snapshot_id
    assert t2.scan().to_arrow().num_rows == 50


def test_pipeline_one_snapshot_per_nonempty_batch(db, table):
    sink = lakehouse.IcebergSink(table, run_id="t")
    m = Pipeline(db, sink, PipelineConfig(batch_size=64)).run()
    snaps = lakehouse.snapshot_rows(table)
    assert len(snaps) == sink.commits == m.batches - sink.skipped_empty
    assert sum(s["added"] for s in snaps) == m.valid == table.scan().to_arrow().num_rows
    assert [s["batch_id"] for s in snaps] == sorted(s["batch_id"] for s in snaps)
    for s, parent in zip(snaps[1:], snaps):
        assert s["parent_id"] == parent["snapshot_id"]          # a linear history


def test_batch_id_in_rows_matches_snapshot_property(db, table):
    lakehouse.IcebergSink(table, run_id="r1").write_batch(7, _events(db))
    assert lakehouse.snapshot_rows(table)[-1]["batch_id"] == "r1-b000007"
    assert set(table.scan().to_arrow()["batch_id"].to_pylist()) == {"r1-b000007"}


def test_time_travel_reads_earlier_snapshot(db, table):
    sink = lakehouse.IcebergSink(table)
    ev = _events(db, 90)
    sink.write_batch(1, ev[:30])
    first = table.current_snapshot().snapshot_id
    sink.write_batch(2, ev[30:])
    assert table.scan(snapshot_id=first).to_arrow().num_rows == 30
    assert table.scan().to_arrow().num_rows == 90


def test_timestamps_round_trip_as_utc(db, table):
    ev = _events(db, 5)
    lakehouse.IcebergSink(table).write_batch(1, ev)
    got = {r["event_id"]: r for r in table.scan().to_arrow().to_pylist()}
    for e in ev:
        t = got[e["event_id"]]["event_time"]
        assert t.tzinfo is not None and t.utcoffset() == timezone.utc.utcoffset(None)
        assert t.isoformat(timespec="milliseconds") == e["event_time"]


def test_crash_before_catalog_commit_leaves_table_unchanged(db, table, monkeypatch):
    sink = lakehouse.IcebergSink(table)
    sink.write_batch(1, _events(db, 20))
    snap_before = table.current_snapshot().snapshot_id
    files_before = lakehouse.files_on_disk(table)["data_parquet"]

    def die(*a, **k):
        raise RuntimeError("crash")
    monkeypatch.setattr(table.catalog, "commit_table", die)
    with pytest.raises(RuntimeError):
        sink.write_batch(2, _events(db, 60)[20:])
    monkeypatch.undo()

    reloaded = lakehouse.get_or_create_raw_table(table.catalog)
    assert reloaded.current_snapshot().snapshot_id == snap_before
    assert reloaded.scan().to_arrow().num_rows == 20
    assert lakehouse.files_on_disk(reloaded)["data_parquet"] > files_before   # orphan files
    assert reloaded.inspect.files().num_rows == files_before                  # not referenced


def test_plain_parquet_folder_exposes_partial_batch(tmp_path, db, table):
    """The problem Iceberg solves: no atomic multi-file commit in a bare folder."""
    ev = _events(db, 200)
    days = {e["event_time"][:10] for e in ev}
    assert len(days) >= 2
    with pytest.raises(RuntimeError):
        lakehouse.write_parquet_dir_batch(tmp_path / "pq", ev, "b1", table, crash_after_files=1)
    seen = ds.dataset(tmp_path / "pq", format="parquet", partitioning="hive").count_rows()
    assert 0 < seen < len(ev)


def test_empty_batch_makes_no_commit(table):
    sink = lakehouse.IcebergSink(table)
    sink.write_batch(1, [])
    assert table.current_snapshot() is None and sink.skipped_empty == 1


def test_metadata_files_are_bounded(db, table):
    sink = lakehouse.IcebergSink(table)
    ev = _events(db, 15)
    for i in range(15):
        sink.write_batch(i + 1, ev[i:i + 1])
    assert lakehouse.files_on_disk(table)["metadata_json"] <= 11    # current + 10 previous
