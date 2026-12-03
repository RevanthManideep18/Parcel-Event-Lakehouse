"""Fencing (after M12): at most one live process per consumer name (lease.py)."""

import signal
import sqlite3
import threading
import time
from collections import Counter

import pytest

from parcel_lakehouse import chaos, crashtest, generator, lakehouse, opdb
from parcel_lakehouse.lease import ConsumerBusy, Fenced
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

FAST = RetryPolicy(max_attempts=3, base_delay_s=0.001, max_delay_s=0.002)
CLEAN = chaos.ChaosConfig(p_conflict=0.0)


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    p = tmp_path_factory.mktemp("src") / "source.db"
    crashtest.make_source(p)
    return p


@pytest.fixture
def db(tmp_path):
    p = tmp_path / "op.db"
    c = opdb.connect(p)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=5, n_packages=150, max_events=600))
    c.close()
    return p


def _epoch(root):
    return sqlite3.connect(root / "state.db").execute(
        "SELECT epoch FROM consumer_leases WHERE consumer = 'raw_ingest'").fetchone()[0]


# ---------------------------------------------------------------- real processes
def test_second_process_is_refused_while_the_first_runs(tmp_path, source):
    root = crashtest.new_case(tmp_path, source, "two")
    a = crashtest.spawn(root, delay=0.05)                 # slow: ~0.05 s per batch
    crashtest.wait_for_lease(root, epoch=1, batches=2)
    b = crashtest.spawn(root)
    assert b.wait(timeout=60) == crashtest.BUSY_EXIT      # refused before touching anything
    assert a.wait(timeout=120) == 0
    assert "is running elsewhere" in (root / "child.err").read_text()
    res = crashtest.verify(root, crashtest.CaseResult("two"), None)
    assert res.ok, res
    assert _epoch(root) == 1                              # the refused process never took a lease


def test_kill_releases_the_lease_at_once_and_the_successor_finishes(tmp_path, source):
    root = crashtest.new_case(tmp_path, source, "kill")
    a = crashtest.spawn(root, delay=0.05)
    crashtest.wait_for_lease(root, epoch=1, batches=3)
    a.send_signal(signal.SIGKILL)
    assert a.wait(timeout=30) == -9
    t0 = time.monotonic()
    assert crashtest.spawn(root).wait(timeout=120) == 0   # no lease timeout to wait out
    assert time.monotonic() - t0 < 30
    assert _epoch(root) == 2
    res = crashtest.verify(root, crashtest.CaseResult("kill"), None)
    assert res.ok, res


# ---------------------------------------------------------------- in one process
def _run_in_thread(p):
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("m", p.run()))
    t.start()
    return t, out


def _wait_until(cond, timeout=30):
    deadline = time.monotonic() + timeout
    while not cond():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.005)


def test_same_name_in_the_same_process_is_refused_too(tmp_path, db):
    st = tmp_path / "state.db"
    a = Pipeline(db, ListSink(), PipelineConfig(batch_size=40, consumer_delay_s=0.02), CLEAN,
                 retry=FAST, state=StateStore(st))
    t, _ = _run_in_thread(a)
    _wait_until(lambda: StateStore(st).lease_holder("raw_ingest") is not None)
    with pytest.raises(ConsumerBusy, match="is running elsewhere"):
        Pipeline(db, ListSink(), PipelineConfig(), CLEAN, retry=FAST, state=StateStore(st)).run()
    t.join()


def test_a_pipeline_built_while_another_ran_reloads_its_position(tmp_path, db):
    """__init__ reads the checkpoint before the lease is held. If it kept that stale value,
    it would re-read everything the other run already handled."""
    st = tmp_path / "state.db"
    a = Pipeline(db, ListSink(), PipelineConfig(batch_size=40, consumer_delay_s=0.01), CLEAN,
                 retry=FAST, state=StateStore(st))
    t, _ = _run_in_thread(a)
    _wait_until(lambda: StateStore(st).lease_holder("raw_ingest") is not None)
    b_sink = ListSink()
    b = Pipeline(db, b_sink, PipelineConfig(), CLEAN, retry=FAST, state=StateStore(st))  # stale here
    t.join()
    m = b.run()
    assert m.outbox_rows_read == 0 and b_sink.rows == [] and m.lease_epoch == 2


def test_different_consumer_names_run_side_by_side(tmp_path, db):
    st = tmp_path / "state.db"
    a = Pipeline(db, ListSink(), PipelineConfig(batch_size=40, consumer_delay_s=0.01), CLEAN,
                 retry=FAST, state=StateStore(st), consumer="raw_ingest")
    t, out = _run_in_thread(a)
    _wait_until(lambda: StateStore(st).lease_holder("raw_ingest") is not None)
    other = ListSink(run_id="audit_copy")   # batch ids must differ per consumer: UNIQUE(batch_id)
    Pipeline(db, other, PipelineConfig(), CLEAN, retry=FAST, state=StateStore(st),
             consumer="audit_copy").run()
    t.join()
    assert out["m"].valid > 0 and len(other.rows) > 0


def test_superseded_holder_is_fenced_and_its_successor_recovers(tmp_path, db):
    """Simulate a takeover that bypassed the OS lock (e.g. the .lock file was deleted and
    recreated): the epoch moves on in the middle of batch 3. The old holder's Iceberg
    commit of that batch still lands, but its state write is refused; the successor
    settles the batch from evidence and nothing is duplicated."""
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))
    st_path = tmp_path / "state.db"

    class TakeoverDuringBatch3(lakehouse.IcebergSink):
        def write_batch(self, batch_no, events, part=""):
            if batch_no == 3 and not part:
                with sqlite3.connect(st_path) as c:
                    c.execute("UPDATE consumer_leases SET epoch = epoch + 1")
            super().write_batch(batch_no, events, part)

    old = Pipeline(db, TakeoverDuringBatch3(table, run_id="raw_ingest"), PipelineConfig(batch_size=40),
                   CLEAN, retry=FAST, state=StateStore(st_path))
    with pytest.raises(Fenced, match="holds epoch 1, but the current epoch is 2"):
        old.run()
    st = StateStore(st_path)
    assert [r["status"] for r in st.ledger("raw_ingest")] == ["COMMITTED", "COMMITTED", "PENDING"]

    new = Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), PipelineConfig(batch_size=40),
                   CLEAN, retry=FAST, state=st)
    m = new.run()
    assert m.lease_epoch == 3
    assert [(r.batch_id, r.status) for r in m.recovered] == [("raw_ingest-b000003", "RECOVERED_COMMITTED")]
    ids = Counter(table.refresh().scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist())
    assert max(ids.values()) == 1


def test_a_fenced_holder_cannot_start_a_new_batch(tmp_path, db):
    st = StateStore(tmp_path / "state.db")
    st.take_lease("raw_ingest", 1, "h")
    st.set_fence("raw_ingest", 1)
    st.take_lease("raw_ingest", 2, "h")                    # someone else, epoch 2
    with pytest.raises(Fenced):
        st.begin_batch("raw_ingest", 1, "raw_ingest-b000001", 10, [("e1", "sha", 1)])
    assert st.ledger("raw_ingest") == []                   # nothing was written
