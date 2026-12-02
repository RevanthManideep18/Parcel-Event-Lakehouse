"""Milestone 6 tests: persisted checkpoints, safe watermark, idempotent ingestion."""

import collections

import pytest

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.quarantine import DUPLICATE_CONFLICT, SqliteQuarantine
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import ProgressTracker, StateStore

FAST = RetryPolicy(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002)


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "op.db"
    c = opdb.connect(path)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=6, n_packages=120, max_events=700))
    c.close()
    return path


def _outbox(db):
    c = opdb.connect(db)
    rows = c.execute("SELECT outbox_seq, event_id FROM outbox ORDER BY outbox_seq").fetchall()
    c.close()
    return [(r[0], r[1]) for r in rows]


def _run(db, sink, state, ccfg=chaos.ChaosConfig(), quarantine=None, **cfg):
    cfg.setdefault("batch_size", 50)
    return Pipeline(db, sink, PipelineConfig(**cfg), ccfg,
                    quarantine=quarantine, retry=FAST, state=state).run()


class CrashingSink(ListSink):
    """Dies (an UNKNOWN error -> pipeline stops) when asked to write batch `at`."""

    def __init__(self, at):
        super().__init__()
        self.at = at

    def write_batch(self, n, events, part=""):
        if n == self.at:
            raise RuntimeError(f"simulated crash during batch {n}")
        super().write_batch(n, events, part)


# ---------------------------------------------------------------- the watermark
def test_watermark_only_advances_over_contiguous_finished_seqs():
    t = ProgressTracker(start=100)
    for seq, copies in [(101, 1), (102, 2), (103, 1), (105, 1)]:     # 104 is a gap: fine
        t.register(seq, copies)
    t.done(101)
    t.done(103)                     # 103 finished, but 102 still has 2 copies in flight
    assert t.watermark == 101
    t.done(102)
    assert t.watermark == 101       # one copy of 102 left
    t.done(102)
    assert t.watermark == 103
    t.done(105)
    assert t.watermark == 105 and t.in_flight() == 0


def test_tracker_rejects_out_of_order_registration():
    t = ProgressTracker()
    t.register(5, 1)
    with pytest.raises(ValueError):
        t.register(4, 1)


# ---------------------------------------------------------------- persisted progress
def test_bounded_run_saves_checkpoint_at_end_of_outbox(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    m = _run(db, ListSink(), st)
    assert st.load_checkpoint("raw_ingest").last_outbox_seq == _outbox(db)[-1][0] == m.checkpoint_seq
    assert st.load_checkpoint("raw_ingest").last_batch_no == m.batches


def test_second_run_reads_nothing_new(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    _run(db, ListSink(), st)
    sink = ListSink()
    m = _run(db, sink, st)
    assert m.outbox_rows_read == 0 and sink.rows == [] and m.batches == 0


def test_resume_reads_only_new_rows_and_continues_batch_numbers(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    m1 = _run(db, ListSink(), st)
    c = opdb.connect(db)
    new = [opdb.record_status_change(c, f"PKG-8{i:05d}", "CREATED") for i in range(30)]
    c.close()
    sink = ListSink()
    m2 = _run(db, sink, st, chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0))
    assert m2.outbox_rows_read == 30
    assert {r["event_id"] for r in sink.rows} == {e.event_id for e in new}
    assert m2.first_batch_no == m1.batches + 1


def test_checkpoint_ahead_of_source_is_refused(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    _run(db, ListSink(), st)
    fresh = tmp_path / "reset.db"                   # op.db "recreated" with fewer rows
    c = opdb.connect(fresh)
    opdb.init_schema(c)
    opdb.record_status_change(c, "PKG-000001", "CREATED")
    c.close()
    with pytest.raises(ValueError, match="ahead of the outbox"):
        Pipeline(fresh, ListSink(), state=st).run()


def test_checkpoint_never_passes_an_unwritten_event(tmp_path, db):
    """The core safety property, under heavy reordering and lateness."""
    st = StateStore(tmp_path / "state.db")
    sink = CrashingSink(at=9)
    ccfg = chaos.ChaosConfig(p_late=0.15, late_min=50, late_max=400, p_duplicate=0.1)
    with pytest.raises(RuntimeError):
        _run(db, sink, st, ccfg)
    cp = st.load_checkpoint("raw_ingest").last_outbox_seq
    written = {r["event_id"] for r in sink.rows}
    assert cp > 0
    missing = [seq for seq, eid in _outbox(db) if seq <= cp and eid not in written]
    assert missing == []
    late_unwritten = [seq for seq, eid in _outbox(db) if seq > cp and eid not in written]
    assert late_unwritten                     # there was in-flight work beyond the checkpoint


# ---------------------------------------------------------------- idempotency
def test_duplicates_are_dropped_within_a_run(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    sink = ListSink()
    ccfg = chaos.ChaosConfig(p_duplicate=0.3)
    m = _run(db, sink, st, ccfg)
    ids = [r["event_id"] for r in sink.rows]
    assert len(ids) == len(set(ids))
    c = opdb.connect(db)
    dups = sum(d.chaos == "duplicate" for d in chaos.deliver(opdb.iter_outbox_events(c), ccfg))
    c.close()
    assert m.duplicates_dropped == dups > 0


def test_crash_before_sink_commit_then_restart_gives_exactly_one_copy(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    first = CrashingSink(at=5)
    with pytest.raises(RuntimeError):
        _run(db, first, st, chaos.ChaosConfig(p_duplicate=0.2, p_late=0.05))
    second = ListSink()
    _run(db, second, StateStore(tmp_path / "state.db"), chaos.ChaosConfig(p_duplicate=0.2, p_late=0.05))
    all_ids = [r["event_id"] for r in first.rows + second.rows]
    counts = collections.Counter(all_ids)
    assert max(counts.values()) == 1                         # no event_id written twice
    assert {eid for _, eid in _outbox(db)} <= set(all_ids)   # and nothing lost


def test_crash_between_sink_commit_and_state_commit_is_recovered_since_m7(tmp_path, db):
    """Was the M6 gap (50 duplicates). Since M7 the PENDING ledger entry + commit evidence
    settle batch 4 on restart. The SAME sink object plays the durable table here."""
    st = StateStore(tmp_path / "state.db")
    sink = ListSink()
    with pytest.raises(opdb.SimulatedCrash):
        _run(db, sink, st, chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0),
             crash_after_sink_commit_batch=4)
    m = _run(db, sink, StateStore(tmp_path / "state.db"))
    counts = collections.Counter(r["event_id"] for r in sink.rows)
    assert max(counts.values()) == 1
    assert [(r.batch_id, r.status) for r in m.recovered] == [("list-b000004", "RECOVERED_COMMITTED")]


def test_same_event_id_with_different_content_is_quarantined(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    seq, eid = _outbox(db)[0]
    st.record_batch("raw_ingest", 0, 0, [(eid, "0" * 64)])     # pretend we saw other content
    q = SqliteQuarantine(tmp_path / "state.db")
    sink = ListSink()
    m = _run(db, sink, st, chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0),
             quarantine=q)
    assert eid not in {r["event_id"] for r in sink.rows}
    assert m.duplicate_conflicts == 1
    [row] = q.rows(DUPLICATE_CONFLICT)
    assert row["event_id"] == eid


def test_record_batch_is_all_or_nothing(tmp_path):
    st = StateStore(tmp_path / "state.db")
    st.record_batch("c", 1, 10, [("a", "x")])
    with pytest.raises(ValueError, match="backwards"):
        st.record_batch("c", 2, 5, [("b", "y")])
    assert st.lookup(["a", "b"]) == {"a": "x"}                # 'b' rolled back with it
    assert st.load_checkpoint("c").last_outbox_seq == 10


def test_iceberg_crash_and_resume_has_no_duplicate_event_ids(tmp_path, db):
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))
    st = StateStore(tmp_path / "state.db")
    ccfg = chaos.ChaosConfig(p_duplicate=0.2)

    class DieAt6(lakehouse.IcebergSink):
        def write_batch(self, n, events, part=""):
            if n == 6:
                raise RuntimeError("power cut")
            super().write_batch(n, events, part)
    with pytest.raises(RuntimeError):
        _run(db, DieAt6(table, run_id="raw_ingest"), st, ccfg)
    _run(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), StateStore(tmp_path / "state.db"), ccfg)
    ids = table.scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist()
    assert len(ids) == len(set(ids))
    assert {eid for _, eid in _outbox(db)} <= set(ids)
    batch_ids = [s["batch_id"] for s in lakehouse.snapshot_rows(table)]
    assert len(batch_ids) == len(set(batch_ids))          # numbering continued after restart
    assert not any(b.endswith("b000006") for b in batch_ids)  # aborted number never reused (M7)


def test_restart_does_not_reuse_transport_ids(tmp_path, db):
    """Regression: a restarted transport with the same seed re-issued 'random' event_ids."""
    st = StateStore(tmp_path / "state.db")
    q = SqliteQuarantine(tmp_path / "state.db")
    ccfg = chaos.ChaosConfig(p_conflict=0.1)
    with pytest.raises(RuntimeError):
        _run(db, CrashingSink(at=6), st, ccfg, quarantine=q)
    m = _run(db, ListSink(), StateStore(tmp_path / "state.db"), ccfg, quarantine=q)
    assert m.resumed_from_seq > 0
    assert m.duplicate_conflicts == 0 and q.rows(DUPLICATE_CONFLICT) == []

