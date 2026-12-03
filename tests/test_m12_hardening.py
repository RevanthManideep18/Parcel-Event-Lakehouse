"""Milestone 12: hardening. Dedupe pruning that follows the checkpoint, and the crash matrix."""

import sqlite3
from collections import Counter

import pytest

from parcel_lakehouse import chaos, crashtest, generator, lakehouse, maintenance as mt, opdb
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

FAST = RetryPolicy(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002)
LATE = chaos.ChaosConfig(seed=3, p_late=0.08, late_min=150, late_max=400, p_conflict=0.0)


@pytest.fixture
def db(tmp_path):
    p = tmp_path / "op.db"
    c = opdb.connect(p)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=5, n_packages=150, max_events=600))
    c.close()
    return p


def _raw_dupes(table) -> int:
    ids = Counter(table.refresh().scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist())
    return sum(n - 1 for n in ids.values() if n > 1)


def test_seen_events_remember_their_outbox_seq(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    Pipeline(db, ListSink(), PipelineConfig(batch_size=50), LATE, retry=FAST, state=st).run()
    c = sqlite3.connect(tmp_path / "state.db")
    n, missing = c.execute("SELECT count(*), count(*) - count(outbox_seq) FROM seen_events").fetchone()
    assert n > 0 and missing == 0


@pytest.mark.parametrize("rule", ["by_count_UNSAFE", "by_checkpoint"])
def test_count_based_pruning_would_duplicate(tmp_path, db, rule):
    """Late events hold the checkpoint back while batches keep being written above it.
    Forget those ids (M11's 'keep the last N batches') and a restart writes them again."""
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))
    st = StateStore(tmp_path / "state.db")
    run = lambda **k: Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),  # noqa: E731
                               PipelineConfig(batch_size=40, **k), LATE, retry=FAST, state=st).run()
    with pytest.raises(opdb.SimulatedCrash):
        run(crash_after_sink_commit_batch=8)
    from parcel_lakehouse.recovery import recover
    recover(st, lakehouse.IcebergSink(table, run_id="raw_ingest"), "raw_ingest")
    cp = st.load_checkpoint("raw_ingest")
    above = sqlite3.connect(tmp_path / "state.db").execute(
        "SELECT count(*) FROM seen_events WHERE outbox_seq > ?", (cp.last_outbox_seq,)).fetchone()[0]
    assert above > 0, "precondition: the checkpoint must lag behind what was written"

    if rule == "by_count_UNSAFE":
        mt.prune_seen_events_by_count_UNSAFE(st, "raw_ingest", keep_batches=2)
    else:
        mt.prune_seen_events(st, "raw_ingest")
    run()
    assert (_raw_dupes(table) > 0) == (rule == "by_count_UNSAFE")


def test_checkpoint_pruning_bounds_the_index_and_keeps_a_margin(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    Pipeline(db, ListSink(), PipelineConfig(batch_size=50), LATE, retry=FAST, state=st).run()
    last = st.load_checkpoint("raw_ingest").last_batch_no
    mt.prune_seen_events(st, "raw_ingest", keep_batches=3)
    left = sqlite3.connect(tmp_path / "state.db").execute(
        "SELECT min(batch_no) FROM seen_events").fetchone()[0]
    assert left > last - 3                       # the margin is kept
    mt.prune_seen_events(st, "raw_ingest")
    assert st.seen_count() == 0                  # caught up: nothing can be re-delivered


def test_pre_m12_state_db_is_migrated_and_unknown_seqs_are_never_pruned(tmp_path):
    p = tmp_path / "state.db"
    c = sqlite3.connect(p)
    c.executescript("""
        CREATE TABLE seen_events (event_id TEXT PRIMARY KEY, content_sha TEXT NOT NULL,
            consumer TEXT NOT NULL, batch_no INTEGER NOT NULL, first_seen_at TEXT NOT NULL) STRICT;
        INSERT INTO seen_events VALUES ('old-1', 'sha', 'raw_ingest', 1, '2026-11-01');
        CREATE TABLE checkpoints (consumer TEXT PRIMARY KEY, last_outbox_seq INTEGER NOT NULL,
            last_batch_no INTEGER NOT NULL, updated_at TEXT NOT NULL) STRICT;
        INSERT INTO checkpoints VALUES ('raw_ingest', 999, 50, '2026-11-01');""")
    c.close()
    st = StateStore(p)
    assert st.lookup(["old-1"]) == {"old-1": "sha"}
    assert mt.prune_seen_events(st, "raw_ingest") == 0      # seq unknown: keep it


def test_crash_matrix(tmp_path):
    """Real child processes, killed with os._exit / SIGKILL at every step boundary."""
    res = {r.name: r for r in crashtest.run_matrix(tmp_path, parallel=4)}
    failed = {n: r for n, r in res.items() if not r.ok}
    assert not failed, failed
    assert all(r.exits[-1] == 0 and r.exits[0] in (crashtest.CRASH_EXIT, -9) for r in res.values())
    assert res["after_intent"].recovered == ["ABORTED:1"]
    assert res["inside_iceberg_commit"].recovered == ["ABORTED:1"]
    assert res["inside_iceberg_commit"].orphans > 0           # files written, never committed
    assert res["after_iceberg_commit"].recovered == ["RECOVERED_COMMITTED:1"]
    assert res["mid_state_txn"].recovered == ["RECOVERED_COMMITTED:1"]   # SQLite rolled back
    assert res["after_state_commit"].recovered == []
    assert res["mid_bisection"].recovered == ["PARTIAL:1"]
    assert res["crash_during_recovery"].exits == [137, 137, 0]
