"""Milestone 7 tests: batch ledger + commit evidence settle crashes between two systems."""

import collections

import pytest
from pyiceberg.exceptions import CommitStateUnknownException

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.recovery import RecoveryError, recover
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

FAST = RetryPolicy(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002)
CLEAN = chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0)
CONSUMER = "raw_ingest"


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "op.db"
    c = opdb.connect(path)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=7, n_packages=100, max_events=500))
    c.close()
    return path


@pytest.fixture
def table(tmp_path):
    return lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))


def _source_ids(db):
    c = opdb.connect(db)
    ids = {e["event_id"] for e in opdb.iter_outbox_events(c)}
    c.close()
    return ids


def _ids(table):
    t = table.refresh()
    if t.current_snapshot() is None:
        return []
    return t.scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist()


def _pipe(db, sink, state_path, ccfg=CLEAN, **cfg):
    cfg.setdefault("batch_size", 60)
    return Pipeline(db, sink, PipelineConfig(**cfg), ccfg, retry=FAST,
                    state=StateStore(state_path), consumer=CONSUMER)


class DieBeforeCommit(lakehouse.IcebergSink):
    def __init__(self, table, at):
        super().__init__(table, run_id=CONSUMER)
        self.at = at

    def write_batch(self, n, events, part=""):
        if n == self.at:
            raise RuntimeError(f"power cut before committing batch {n}")
        super().write_batch(n, events, part)


# ---------------------------------------------------------------- the crash matrix
@pytest.mark.parametrize("crash", ["after_intent_before_commit", "after_commit_before_state"])
@pytest.mark.parametrize("at", [1, 3, 5])
def test_crash_matrix_exactly_one_copy_and_nothing_lost(tmp_path, db, table, crash, at):
    state = tmp_path / "state.db"
    ccfg = chaos.ChaosConfig(p_duplicate=0.1, p_late=0.05, late_min=20, late_max=120)
    if crash == "after_intent_before_commit":
        p = _pipe(db, DieBeforeCommit(table, at), state, ccfg)
        expected = "ABORTED"
    else:
        p = _pipe(db, lakehouse.IcebergSink(table, run_id=CONSUMER), state, ccfg,
                  crash_after_sink_commit_batch=at)
        expected = "RECOVERED_COMMITTED"
    with pytest.raises((RuntimeError, opdb.SimulatedCrash)):
        p.run()
    m = _pipe(db, lakehouse.IcebergSink(table, run_id=CONSUMER), state, ccfg).run()
    assert [r.status for r in m.recovered] == [expected]
    ids = _ids(table)
    assert len(ids) == len(set(ids))                       # no event twice
    assert _source_ids(db) <= set(ids)                     # nothing lost
    st = StateStore(state)
    assert st.pending_batches(CONSUMER) == []
    c = opdb.connect(db)
    top = c.execute("SELECT max(outbox_seq) FROM outbox").fetchone()[0]
    c.close()
    assert st.load_checkpoint(CONSUMER).last_outbox_seq == top


def test_recovered_commit_moves_checkpoint_to_the_intent_watermark(tmp_path, db, table):
    state = tmp_path / "state.db"
    with pytest.raises(opdb.SimulatedCrash):
        _pipe(db, lakehouse.IcebergSink(table, run_id=CONSUMER), state,
              crash_after_sink_commit_batch=2).run()
    st = StateStore(state)
    [pending] = st.pending_batches(CONSUMER)
    assert st.load_checkpoint(CONSUMER).last_outbox_seq < pending.watermark_after
    [res] = recover(st, lakehouse.IcebergSink(table, run_id=CONSUMER), CONSUMER)
    assert res.status == "RECOVERED_COMMITTED" and res.found == res.planned == 60
    assert st.load_checkpoint(CONSUMER).last_outbox_seq == pending.watermark_after
    assert set(st.lookup(list(pending.planned))) == set(pending.planned)


def test_batch_numbers_are_never_reused_after_abort(tmp_path, db, table):
    state = tmp_path / "state.db"
    with pytest.raises(RuntimeError):
        _pipe(db, DieBeforeCommit(table, at=3), state).run()
    _pipe(db, lakehouse.IcebergSink(table, run_id=CONSUMER), state).run()
    ledger = {r["batch_id"]: r["status"] for r in StateStore(state).ledger(CONSUMER)}
    assert ledger[f"{CONSUMER}-b000003"] == "ABORTED"
    snap_ids = [s["batch_id"] for s in lakehouse.snapshot_rows(table)]
    assert f"{CONSUMER}-b000003" not in snap_ids and f"{CONSUMER}-b000004" in snap_ids


# ---------------------------------------------------------------- "did it land?" during a run
def _commit_then(table, exc, *, land: bool, times: int = 1):
    """Patch the catalog: the next `times` commits raise `exc`, after (land=True) or
    instead of (land=False) actually committing."""
    real = table.catalog.commit_table
    left = [times]

    def patched(*a, **k):
        if left[0] > 0:
            left[0] -= 1
            if land:
                real(*a, **k)
            raise exc
        return real(*a, **k)
    table.catalog.commit_table = patched
    return real


@pytest.mark.parametrize("land", [True, False])
def test_commit_state_unknown_is_resolved_by_evidence(tmp_path, db, table, land):
    _commit_then(table, CommitStateUnknownException("connection lost during commit"), land=land)
    m = _pipe(db, lakehouse.IcebergSink(table, run_id=CONSUMER), tmp_path / "state.db").run()
    ids = _ids(table)
    assert len(ids) == len(set(ids)) and set(ids) == _source_ids(db)
    assert m.stop_reason == "outbox drained (bounded mode)"   # no stop needed any more


def test_error_after_a_successful_commit_is_not_retried_into_a_duplicate(tmp_path, db, table):
    _commit_then(table, OSError("socket closed after commit"), land=True)
    m = _pipe(db, lakehouse.IcebergSink(table, run_id=CONSUMER), tmp_path / "state.db").run()
    ids = _ids(table)
    assert len(ids) == len(set(ids)) == len(_source_ids(db))
    assert m.sink_retries == 1                     # it did try to retry ... then saw the evidence


def test_without_evidence_the_same_error_would_duplicate(tmp_path, db, table):
    """Why the evidence check matters: an evidence-blind sink re-commits the batch."""
    class Blind(lakehouse.IcebergSink):
        committed_event_ids = property(lambda self: (_ for _ in ()).throw(AttributeError()))

    _commit_then(table, OSError("socket closed after commit"), land=True)
    Pipeline(db, Blind(table, run_id=CONSUMER), PipelineConfig(batch_size=60), CLEAN,
             retry=FAST).run()
    ids = _ids(table)
    dup = [e for e, n in collections.Counter(ids).items() if n > 1]
    assert len(dup) == 60                          # the first batch was committed twice


# ---------------------------------------------------------------- partial + contradictions
def test_partial_batch_is_remembered_and_the_rest_redelivered(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    sink = ListSink(run_id=CONSUMER)
    c = opdb.connect(db)
    first = [dict(e, ingestion_time=opdb.utc_now_iso()) for e in opdb.iter_outbox_events(c)][:10]
    c.close()
    from parcel_lakehouse.state import content_sha
    from parcel_lakehouse.contract import validate
    planned = [(e["event_id"], content_sha(validate({k: v for k, v in e.items()
                                                      if k != "ingestion_time"})[0].to_json()))
               for e in first]
    st.begin_batch(CONSUMER, 1, sink.batch_id_for(1), watermark_after=10, planned=planned)
    sink.write_batch(1, first[:4], part=".0")            # crash mid-bisection: one part landed
    [res] = recover(st, sink, CONSUMER)
    assert (res.status, res.found, res.planned) == ("PARTIAL", 4, 10)
    assert st.load_checkpoint(CONSUMER).last_outbox_seq == 0      # did not move
    Pipeline(db, sink, PipelineConfig(batch_size=60), CLEAN, retry=FAST, state=st,
             consumer=CONSUMER).run()
    counts = collections.Counter(r["event_id"] for r in sink.rows)
    assert max(counts.values()) == 1 and set(counts) == _source_ids(db)


def test_stray_rows_under_a_batch_id_stop_recovery(tmp_path):
    st = StateStore(tmp_path / "state.db")
    sink = ListSink(run_id=CONSUMER)
    st.begin_batch(CONSUMER, 1, sink.batch_id_for(1), 5, [("a", "x")])
    sink.write_batch(1, [{"event_id": "a"}, {"event_id": "zzz"}])   # someone else wrote here
    with pytest.raises(RecoveryError, match="never planned"):
        recover(st, sink, CONSUMER)
    assert st.pending_batches(CONSUMER)                  # left for a human, not guessed


def test_pending_batch_with_an_evidence_blind_sink_is_refused(tmp_path):
    st = StateStore(tmp_path / "state.db")
    st.begin_batch(CONSUMER, 1, "x-b000001", 5, [("a", "x")])

    class NoEvidence:
        def write_batch(self, *a, **k): ...
    with pytest.raises(RecoveryError, match="cannot provide commit evidence"):
        recover(st, NoEvidence(), CONSUMER)


def test_a_second_intent_while_one_is_pending_is_refused(tmp_path):
    st = StateStore(tmp_path / "state.db")
    st.begin_batch(CONSUMER, 1, "x-b000001", 5, [("a", "x")])
    with pytest.raises(RuntimeError, match="still PENDING"):
        st.begin_batch(CONSUMER, 2, "x-b000002", 9, [("b", "y")])
