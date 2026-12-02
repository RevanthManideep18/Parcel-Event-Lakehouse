"""Milestone 3 tests: bounded producer, bounded queue, micro-batch consumer."""

import threading
import time

import pytest

from parcel_lakehouse import chaos, contract, generator, opdb
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.resilience import RetriesExhausted, RetryPolicy

NO_CHAOS = chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0, reorder_window=0)


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "op.db"
    conn = opdb.connect(path)
    opdb.init_schema(conn)
    generator.generate(conn, generator.GenConfig(seed=2, n_packages=150, max_events=900))
    conn.close()
    return path


def _source_ids(db):
    c = opdb.connect(db)
    ids = {e["event_id"] for e in opdb.iter_outbox_events(c)}
    c.close()
    return ids


def _run_with_deadline(pipeline, seconds=20):
    """Run in a thread so a hang fails the test instead of freezing pytest."""
    box = {}
    t = threading.Thread(target=lambda: box.update(m=pipeline.run()), daemon=True)
    t.start()
    t.join(seconds)
    assert not t.is_alive(), "pipeline did not stop on its own"
    return box["m"]


def test_bounded_run_stops_and_delivers_everything(db):
    sink = ListSink()
    m = _run_with_deadline(Pipeline(db, sink, PipelineConfig(batch_size=64)))
    assert m.stop_reason == "outbox drained (bounded mode)"
    source = _source_ids(db)
    got = {r["event_id"] for r in sink.rows}
    assert source <= got                       # nothing lost
    # Extras are conflicts: NEW event_id, but an existing (package, version). They pass
    # validation, so event_id dedupe alone can never catch them (M8 must).
    c = opdb.connect(db)
    real = {(e["package_id"], e["entity_version"]) for e in opdb.iter_outbox_events(c)}
    c.close()
    extras = [r for r in sink.rows if r["event_id"] in got - source]
    assert extras and all((r["package_id"], r["entity_version"]) in real for r in extras)
    assert m.outbox_rows_read == len(source)


def test_batches_never_exceed_batch_size(db):
    sink = ListSink()
    m = _run_with_deadline(Pipeline(db, sink, PipelineConfig(batch_size=37), NO_CHAOS))
    assert m.max_batch_len <= 37
    assert all(len(b) <= 37 for _, b in sink.batches)
    assert [n for n, _ in sink.batches] == list(range(1, m.batches + 1))


def test_ingestion_time_is_stamped_by_consumer(db):
    sink = ListSink()
    _run_with_deadline(Pipeline(db, sink, PipelineConfig(), NO_CHAOS))
    for r in sink.rows:
        assert contract._is_utc_iso(r["ingestion_time"])
        assert r["ingestion_time"] >= r["event_time"]   # fictional past times
    one_batch = sink.batches[0][1]
    assert len({r["ingestion_time"] for r in one_batch}) == 1   # one stamp per batch


def test_backpressure_bounds_the_queue(db):
    cfg = PipelineConfig(queue_maxsize=16, batch_size=20, consumer_delay_s=0.01)
    m = _run_with_deadline(Pipeline(db, ListSink(), cfg))
    assert m.max_queue_depth <= 16
    assert m.producer_blocked_s > 0          # the producer really had to wait


def test_malformed_are_counted_not_crashing(db):
    ccfg = chaos.ChaosConfig(p_malformed=0.2)
    m = _run_with_deadline(Pipeline(db, ListSink(), PipelineConfig(), ccfg))
    c = opdb.connect(db)
    expected = sum(d.chaos == "malformed" for d in chaos.deliver(opdb.iter_outbox_events(c), ccfg))
    c.close()
    assert m.rejected == expected > 0
    assert m.valid + m.rejected == m.deliveries_consumed


def test_duplicates_still_reach_the_sink_until_m6(db):
    """Documents a known gap: at-least-once delivery, no dedupe yet."""
    sink = ListSink()
    _run_with_deadline(Pipeline(db, sink, PipelineConfig(), chaos.ChaosConfig(p_duplicate=0.2)))
    ids = [r["event_id"] for r in sink.rows]
    assert len(ids) > len(set(ids))


def test_watch_mode_sees_new_rows_and_stops_on_request(db):
    sink = ListSink()
    p = Pipeline(db, sink, PipelineConfig(watch=True, batch_max_wait_s=0.1, poll_interval_s=0.05),
                 NO_CHAOS)
    box = {}
    t = threading.Thread(target=lambda: box.update(m=p.run()), daemon=True)
    t.start()
    c = opdb.connect(db)
    opdb.record_status_change(c, "PKG-999999", "CREATED")    # written AFTER the pipeline started
    c.close()
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline and not any(r["package_id"] == "PKG-999999" for r in sink.rows):
        time.sleep(0.05)
    assert any(r["package_id"] == "PKG-999999" for r in sink.rows), "time-based flush never happened"
    assert t.is_alive()                       # watch mode keeps running ...
    p.stop()
    t.join(5)
    assert not t.is_alive()                   # ... until asked to stop
    assert box["m"].stop_reason == "stop() called"


def test_watch_seconds_ends_watch_mode(db):
    m = _run_with_deadline(Pipeline(db, ListSink(), PipelineConfig(watch=True, watch_seconds=0.5)))
    assert "watch_seconds" in m.stop_reason


def test_sink_failure_stops_both_threads_and_raises(db):
    class Exploding(ListSink):
        def write_batch(self, n, events, part=""):
            if n == 3:
                raise OSError("disk full (simulated)")
            super().write_batch(n, events, part)

    # Since M5, OSError is TRANSIENT: retried max_attempts times, then the pipeline stops.
    p = Pipeline(db, Exploding(), PipelineConfig(batch_size=20, queue_maxsize=8),
                 retry=RetryPolicy(max_attempts=3, base_delay_s=0.001))
    box = {}

    def go():
        try:
            p.run()
        except RetriesExhausted as e:
            box["err"] = e

    t = threading.Thread(target=go, daemon=True)
    t.start()
    t.join(10)
    assert not t.is_alive(), "producer stayed blocked on a full queue after the consumer died"
    assert "disk full" in str(box["err"])


def test_unbounded_config_is_rejected():
    with pytest.raises(ValueError):
        PipelineConfig(queue_maxsize=0)   # queue.Queue(0) would mean INFINITE
