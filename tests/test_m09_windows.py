"""Milestone 9 tests: event-time windows, watermark, lateness allowance, restatements."""

import json
import sqlite3
import uuid
from datetime import date, datetime, timedelta, timezone

import pytest

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.state import StateStore
from parcel_lakehouse.windows import WindowPolicy, WindowPublisher

D = datetime(2026, 11, 3, tzinfo=timezone.utc)           # window 2026-11-03
CLEAN = chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0)


def ev(pkg, version, status, at: datetime, *, event_type="PACKAGE_STATUS_CHANGED", **extra):
    return {"event_id": str(uuid.uuid4()), "package_id": pkg, "entity_version": version,
            "event_time": at.isoformat(timespec="milliseconds"), "ingestion_time": opdb.utc_now_iso(),
            "event_type": event_type, "schema_version": 1,
            "payload": {"status": status, "location": None, **extra}}


def delivered(pkg, created: datetime, done: datetime):
    return [ev(pkg, 1, "CREATED", created), ev(pkg, 2, "DELIVERED", done)]


def clock(at: datetime):
    """An unrelated package whose event moves the watermark forward to `at` - 1h."""
    return [ev(f"PKG-9{uuid.uuid4().int % 10**5:05d}", 1, "CREATED", at)]


@pytest.fixture
def env(tmp_path):
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))
    sink = lakehouse.IcebergSink(table, run_id="t")
    proj = Projector(tmp_path / "p.duckdb", table)
    pub = WindowPublisher(tmp_path / "pub.duckdb", proj, WindowPolicy())
    n = [0]

    def write_and_publish(events):
        n[0] += 1
        sink.write_batch(n[0], events)
        proj.apply_incremental()
        return pub.publish()
    yield write_and_publish, pub, tmp_path
    proj.close()
    pub.close()


def versions(pub, day):
    return pub.sql("SELECT version, status, delivered, revoked FROM window_versions"
                   " WHERE window_start = ? ORDER BY version", [day])


# ---------------------------------------------------------------- assignment + watermark
def test_window_is_the_event_day_not_the_arrival_day(env):
    write, pub, _ = env
    write(clock(D + timedelta(days=3)))                                # the world is at Nov 6
    write(delivered("PKG-000001", D + timedelta(hours=2), D + timedelta(hours=20)))   # arrives late
    assert pub.sql("SELECT delivered FROM latest_windows WHERE window_start = ?", [date(2026, 11, 3)]) == [(1,)]


def test_provisional_until_watermark_passes_end_plus_allowance():
    p = WindowPolicy(bounded_delay=timedelta(hours=1), allowed_lateness=timedelta(hours=12))
    assert not p.is_final(date(2026, 11, 3), D + timedelta(hours=35, minutes=59))
    assert p.is_final(date(2026, 11, 3), D + timedelta(hours=36))


def test_watermark_never_moves_backwards(env, tmp_path):
    write, pub, _ = env
    write(clock(D + timedelta(days=2)))
    high = pub.watermark()
    empty = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "other"))
    pub.proj = Projector(tmp_path / "other.duckdb", empty)          # e.g. a rebuild with less data
    assert pub.watermark() == high


# ---------------------------------------------------------------- the three cases of "late"
def test_late_within_allowance_updates_the_provisional_number_quietly(env):
    write, pub, _ = env
    write(delivered("PKG-000001", D, D + timedelta(hours=10)) + clock(D + timedelta(hours=25)))
    write(delivered("PKG-000002", D, D + timedelta(hours=11)))        # late, but window still open
    assert [v[1:3] for v in versions(pub, date(2026, 11, 3))] == [("PROVISIONAL", 1), ("PROVISIONAL", 2)]


def test_late_after_close_is_a_restatement_and_history_is_kept(env):
    write, pub, _ = env
    write(delivered("PKG-000001", D, D + timedelta(hours=10)) + clock(D + timedelta(hours=40)))
    assert versions(pub, date(2026, 11, 3)) == [(1, "FINAL", 1, 0)]
    rep = write(delivered("PKG-000002", D, D + timedelta(hours=11)))  # after day + 12h allowance
    assert versions(pub, date(2026, 11, 3)) == [(1, "FINAL", 1, 0), (2, "RESTATED", 2, 0)]
    [(day, before, after, added, removed)] = rep.restated
    assert (day, before, after, added, removed) == (date(2026, 11, 3), 1, 2, ["PKG-000002"], [])


def test_correction_after_close_restates_and_removes_the_delivery(env):
    write, pub, _ = env
    write(delivered("PKG-000003", D, D + timedelta(hours=9)) + clock(D + timedelta(hours=40)))
    rep = write([ev("PKG-000003", 3, "EXCEPTION", D + timedelta(hours=41),
                    event_type="PACKAGE_STATUS_CORRECTED", corrects_version=2,
                    effective_time=(D + timedelta(hours=9)).isoformat(), reason="MIS_SCAN")])
    assert versions(pub, date(2026, 11, 3))[-1] == (2, "RESTATED", 0, 1)
    assert rep.restated[0][4] == ["PKG-000003"]                        # removed
    assert pub.sql("SELECT delivered FROM latest_windows WHERE window_start = ?",
                   [date(2026, 11, 5)]) in ([], [(0,)])               # NOT booked on the correction day


def test_a_published_day_that_loses_all_facts_is_restated_to_zero(env):
    write, pub, _ = env
    write(delivered("PKG-000004", D, D + timedelta(hours=8)) + clock(D + timedelta(hours=40)))
    conflict = ev("PKG-000004", 2, "IN_TRANSIT", D + timedelta(hours=8))       # contradicts v2
    write([conflict])
    assert versions(pub, date(2026, 11, 3))[-1] == (2, "RESTATED", 0, 0)


def test_publish_with_no_new_data_appends_nothing(env):
    write, pub, _ = env
    write(delivered("PKG-000005", D, D + timedelta(hours=5)))
    before = pub.sql("SELECT count(*) FROM window_versions")
    assert not pub.publish().changed
    assert pub.sql("SELECT count(*) FROM window_versions") == before


# ---------------------------------------------------------------- whole system
@pytest.fixture
def late_db(tmp_path):
    db = tmp_path / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=9, n_packages=250, max_events=1400,
                                              p_late_delivery_report=0.2, p_correction=0.15))
    c.close()
    return db


def test_late_reports_only_move_delivered_scans_and_keep_versions_contiguous(late_db):
    c = sqlite3.connect(late_db)
    rows = c.execute("SELECT outbox_seq, package_id, entity_version, event_time, event_type,"
                     " payload FROM outbox ORDER BY outbox_seq").fetchall()
    late = [r for i, r in enumerate(rows) if any(r[3] < q[3] for q in rows[max(0, i - 400):i])]
    assert late
    assert all(json.loads(r[5])["status"] in ("DELIVERED", "EXCEPTION") for r in late)
    per_pkg = {}
    for _, pkg, v, *_ in rows:
        per_pkg.setdefault(pkg, []).append(v)
    assert all(v == list(range(1, len(v) + 1)) for v in per_pkg.values())


def test_max_outbox_seq_slices_runs_and_the_checkpoint_continues(late_db, tmp_path):
    st, sink = tmp_path / "state.db", ListSink()
    m1 = Pipeline(late_db, sink, PipelineConfig(max_outbox_seq=500), CLEAN, state=StateStore(st)).run()
    assert m1.last_outbox_seq == 500 and "max_outbox_seq" in m1.stop_reason
    m2 = Pipeline(late_db, sink, PipelineConfig(), CLEAN, state=StateStore(st)).run()
    assert m2.resumed_from_seq == 500 and len(sink.rows) == 1400


def test_sliced_publishing_converges_to_the_full_recompute(late_db, tmp_path):
    """However the data trickled in, the LATEST published numbers equal what a single
    computation over all the data gives. Restatements are how they get there."""
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))
    proj = Projector(tmp_path / "p.duckdb", table)
    pub = WindowPublisher(tmp_path / "pub.duckdb", proj)
    restated = 0
    for cut in range(200, 1600, 200):
        Pipeline(late_db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
                 PipelineConfig(batch_size=100, max_outbox_seq=cut), chaos.ChaosConfig(p_conflict=0),
                 state=StateStore(tmp_path / "state.db")).run()
        proj.apply_incremental()
        restated += len(pub.publish().restated)
    assert restated > 0                                         # the late data really mattered
    ref_proj = Projector(tmp_path / "ref.duckdb", table)
    ref_proj.rebuild()
    ref = WindowPublisher(tmp_path / "ref_pub.duckdb", ref_proj)
    ref.publish()
    q = "SELECT window_start, delivered, avg_hours, revoked, packages FROM latest_windows ORDER BY 1"
    assert pub.sql(q) == ref.sql(q)
    # and every RESTATED version follows a FINAL or RESTATED one: history is append-only
    bad = pub.sql("""SELECT count(*) FROM window_versions v JOIN window_versions p
                     ON p.window_start = v.window_start AND p.version = v.version - 1
                     WHERE v.status = 'RESTATED' AND p.status = 'PROVISIONAL'""")
    assert bad == [(0,)]
