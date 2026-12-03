"""Milestone 11 tests: logs, metrics, health; compaction, expiry, orphan cleanup; bounds."""

import json
import logging
import sqlite3
from datetime import timedelta

import pytest

from parcel_lakehouse import chaos, generator, lakehouse, maintenance as mt, observability as obs, opdb
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.projections import LineageBroken, NeedsRebuild, Projector
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

FAST = RetryPolicy(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002)


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "op.db"
    c = opdb.connect(path)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=11, n_packages=200, max_events=1000))
    c.close()
    return path


@pytest.fixture
def event_log(tmp_path):
    path = tmp_path / "logs" / "events.jsonl"
    obs.configure_event_log(path, max_bytes=50_000, backups=2)
    yield path
    for h in list(obs.EVENT_LOG.handlers):
        if not isinstance(h, logging.NullHandler):
            obs.EVENT_LOG.removeHandler(h)
            h.close()


# ---------------------------------------------------------------- metrics primitives
def test_histogram_is_fixed_size_and_quantiles_are_bucket_bounds():
    h = obs.Histogram("x", (1, 2, 5))
    for v in [0.5] * 50 + [1.5] * 40 + [4] * 9 + [100]:
        h.observe(v)
    assert len(h.counts) == 4 and h.count == 100            # 10k observations wouldn't grow it
    assert (h.quantile(0.5), h.quantile(0.9), h.quantile(1.0)) == (1, 2, 100)
    lines = h.prom_lines()
    assert 'x_bucket{le="2"} 90' in lines and 'x_bucket{le="+Inf"} 100' in lines


def test_health_levels():
    ok = {"backlog_end": 0, "deliveries_consumed": 100, "rejected": 1, "duplicates_dropped": 2,
          "e2e_latency_p95_s": 1, "stop_reason": "outbox drained (bounded mode)"}
    assert all(level == "OK" for _, level, _ in obs.health(ok))
    bad = dict(ok, backlog_end=6000, rejected=20, stop_reason="circuit breaker: x", recovered_batches=1)
    levels = {name: level for name, level, _ in obs.health(bad)}
    assert levels["backlog"] == "CRIT" and levels["run"] == "CRIT"
    assert levels["reject_rate"] == "WARN" and levels["recovery"] == "WARN"


# ---------------------------------------------------------------- what a run reports
def test_run_report_backlog_latency_lateness_and_counts(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    m = Pipeline(db, ListSink(), PipelineConfig(max_outbox_seq=600), chaos.ChaosConfig(p_late=0.05),
                 retry=FAST, state=st).run()
    r = m.report()
    assert r["backlog_start"] == 1000
    assert r["backlog_end"] == 1000 - r["checkpoint_seq"] > 0         # sliced run: work left
    assert r["backlog_age_end_s"] is not None and r["backlog_age_end_s"] >= 0
    assert m.e2e_latency.count == r["rows_written"]
    assert m.event_lateness.count == r["deliveries_consumed"] - r["rejected"]
    assert r["event_lateness_max_h"] > 0                                # late events were seen
    m2 = Pipeline(db, ListSink(), PipelineConfig(), retry=FAST, state=StateStore(tmp_path / "state.db")).run()
    assert m2.report()["backlog_end"] == 0


def test_json_event_log_lines_and_rotation(tmp_path, db, event_log):
    obs.configure_event_log(event_log, max_bytes=3_000, backups=2)     # small, to force rotation
    Pipeline(db, ListSink(), PipelineConfig(batch_size=20), retry=FAST,
             state=StateStore(tmp_path / "state.db")).run()
    files = sorted(event_log.parent.glob("events.jsonl*"))
    assert 1 <= len(files) <= 3                                       # current + 2 backups, no more
    assert all(f.stat().st_size <= 3_000 + 2_000 for f in files)      # + at most one long record
    oldest_first = sorted(files, key=lambda f: -int(f.suffix[1:]) if f.suffix[1:].isdigit() else 0)
    events = [json.loads(line)["event"] for f in oldest_first for line in f.read_text().splitlines()]
    assert "batch_committed" in events and events[-1] == "run_finished"
    assert len(files) == 3                                            # it really rotated


def test_failures_and_recovery_are_logged(tmp_path, db, event_log):
    with pytest.raises(opdb.SimulatedCrash):
        Pipeline(db, ListSink(run_id="raw_ingest"),
                 PipelineConfig(batch_size=100, crash_after_sink_commit_batch=2),
                 retry=FAST, state=StateStore(tmp_path / "state.db")).run()
    lines = [json.loads(x) for x in event_log.read_text().splitlines()]
    assert any(l["event"] == "consumer_failed" and l["level"] == "ERROR" for l in lines)
    fin = [l for l in lines if l["event"] == "run_finished"][-1]
    assert fin["level"] == "ERROR"


def test_run_metrics_table_is_pruned(tmp_path, monkeypatch):
    monkeypatch.setattr(obs, "KEEP_RUNS", 3)
    for i in range(6):
        obs.record_run(tmp_path / "state.db", "c", {"i": i})
    rows = sqlite3.connect(tmp_path / "state.db").execute("SELECT report FROM run_metrics ORDER BY run_id").fetchall()
    assert [json.loads(r[0])["i"] for r in rows] == [3, 4, 5]


def test_prometheus_file_is_valid_text_format(tmp_path, db):
    m = Pipeline(db, ListSink(), PipelineConfig(), retry=FAST).run()
    path = tmp_path / "metrics.prom"
    obs.write_prometheus(path, m.report(), [m.e2e_latency, m.event_lateness])
    lines = path.read_text().splitlines()
    assert "pel_rows_written " + str(m.valid) in lines
    for line in lines:
        assert line.startswith("#") or len(line.rsplit(" ", 1)) == 2
    assert not (tmp_path / "metrics.prom.tmp").exists()


# ---------------------------------------------------------------- disk: maintenance
@pytest.fixture
def small_files_lake(tmp_path, db):
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))
    Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), PipelineConfig(batch_size=40),
             retry=FAST, state=StateStore(tmp_path / "state.db")).run()
    return table


def test_compaction_keeps_every_row_and_reduces_files(small_files_lake):
    t = small_files_lake
    before = sorted(t.scan().to_arrow()["event_id"].to_pylist())
    rep = mt.compact(t, min_files=4)
    assert rep.files_after < rep.files_before and rep.days
    assert sorted(t.refresh().scan().to_arrow()["event_id"].to_pylist()) == before
    assert all(n == 1 for d, (n, _) in mt.files_per_day(t).items() if d in {x[0] for x in rep.days})


def test_projector_skips_compaction_pairs_and_stays_correct(tmp_path, small_files_lake):
    t = small_files_lake
    p = Projector(tmp_path / "p.duckdb", t)
    p.apply_incremental()
    mt.compact(t, min_files=4)
    stats = p.apply_incremental()
    assert stats["files"] == 0 and stats["snapshots"] > 0             # nothing re-read
    ref = Projector(tmp_path / "ref.duckdb", t)
    ref.rebuild()
    assert all(p.fingerprint(v) == ref.fingerprint(v) for v in ("proj_versions", "current_status"))


def test_an_unbalanced_tagged_overwrite_still_forces_a_rebuild(tmp_path, small_files_lake):
    t = small_files_lake
    p = Projector(tmp_path / "p.duckdb", t)
    p.apply_incremental()
    day = next(iter(mt.files_per_day(t)))
    f = mt._day_filter(day)
    rows = t.scan(row_filter=f).to_arrow()
    t.overwrite(rows.slice(0, rows.num_rows - 1), overwrite_filter=f,       # one row "lost"
                snapshot_properties={mt.TAG: "compaction"})
    with pytest.raises(NeedsRebuild):
        p.apply_incremental()


def test_expiry_protects_the_consumer_position(tmp_path, small_files_lake, db):
    t = small_files_lake
    p = Projector(tmp_path / "p.duckdb", t)
    p.apply_incremental()
    pos = p._progress()[0]
    c = opdb.connect(db)
    for i in range(30):
        opdb.record_status_change(c, f"PKG-4{i:05d}", "CREATED")
    c.close()
    Pipeline(db, lakehouse.IcebergSink(t, run_id="raw_ingest"), PipelineConfig(batch_size=10),
             chaos.ChaosConfig(p_conflict=0), retry=FAST, state=StateStore(tmp_path / "state.db")).run()
    expired = mt.expire(t, keep_last=2, protect={pos})
    assert expired and pos not in expired
    assert p.apply_incremental()["rows_read"] == 30                    # still incremental
    # without protection the projector loses its place and must rebuild
    p2 = Projector(tmp_path / "p2.duckdb", t)
    p2.apply_incremental()
    pos2 = p2._progress()[0]
    c = opdb.connect(db)
    opdb.record_status_change(c, "PKG-499999", "CREATED")
    c.close()
    Pipeline(db, lakehouse.IcebergSink(t, run_id="raw_ingest"), PipelineConfig(), retry=FAST,
             state=StateStore(tmp_path / "state.db")).run()
    Pipeline(db, lakehouse.IcebergSink(t, run_id="raw_ingest"), PipelineConfig(), retry=FAST,
             state=StateStore(tmp_path / "state.db")).run()
    mt.expire(t, keep_last=1, protect=set())
    assert pos2 not in {s.snapshot_id for s in t.refresh().snapshots()}
    with pytest.raises(LineageBroken):
        p2.apply_incremental()


def test_orphan_cleanup_frees_disk_but_keeps_the_table_whole(tmp_path, small_files_lake):
    t = small_files_lake
    mt.compact(t, min_files=4)
    mt.expire(t, keep_last=2)
    root = tmp_path / "lake"
    dry = mt.remove_orphans(t, older_than=timedelta(0), dry_run=True)
    assert dry.candidates > 0 and dry.deleted == dry.candidates
    files_before = mt.dir_size(root)[0]
    young = mt.remove_orphans(t, older_than=timedelta(hours=1))
    assert young.deleted == 0 and young.kept_too_young == dry.candidates   # safety margin
    rep = mt.remove_orphans(t, older_than=timedelta(0))
    assert rep.deleted == dry.candidates and mt.dir_size(root)[0] == files_before - rep.deleted
    t = t.refresh()
    for s in t.snapshots():                                             # every snapshot still readable
        t.scan(snapshot_id=s.snapshot_id).to_arrow()
    assert lakehouse.IcebergSink(t, run_id="raw_ingest").committed_event_ids("raw_ingest-b000002")


def test_prune_seen_events_keeps_a_window(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    Pipeline(db, ListSink(), PipelineConfig(batch_size=50), chaos.ChaosConfig(p_duplicate=0),
             retry=FAST, state=st).run()
    last = st.load_checkpoint("raw_ingest").last_batch_no
    removed = mt.prune_seen_events(st, "raw_ingest", keep_batches=5)
    left = sqlite3.connect(tmp_path / "state.db").execute("SELECT min(batch_no) FROM seen_events").fetchone()[0]
    assert removed > 0 and left > last - 5


# ---------------------------------------------------------------- memory: bounded at the cap
def test_ten_thousand_events_leave_no_in_flight_state(tmp_path):
    db = tmp_path / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=12, n_packages=2_000, max_events=10_000))
    c.close()
    p = Pipeline(db, ListSink(), PipelineConfig(), chaos.ChaosConfig(), retry=FAST,
                 state=StateStore(tmp_path / "state.db"))
    m = p.run()
    assert m.outbox_rows_read == 10_000
    assert p._tracker.in_flight() == 0 and p._q.qsize() == 0
    assert len(m.e2e_latency.counts) == len(obs.latency_histogram().counts)   # fixed size
    assert m.max_queue_depth <= p.cfg.queue_maxsize
