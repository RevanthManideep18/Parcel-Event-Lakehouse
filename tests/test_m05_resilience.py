"""Milestone 5 tests: quarantine, retry limits, poison isolation, circuit breaker."""

import json
import random
import sqlite3
import threading

import pytest
from pyiceberg.exceptions import CommitFailedException, CommitStateUnknownException

from parcel_lakehouse import chaos, contract, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import ListSink, Pipeline, PipelineConfig
from parcel_lakehouse.quarantine import CONTRACT, SINK_REJECTED, SqliteQuarantine
from parcel_lakehouse.resilience import (PERMANENT, TRANSIENT, UNKNOWN, CircuitOpen,
                                         FaultInjectingSink, PermanentSinkError,
                                         RetriesExhausted, RetryPolicy, call_with_retry, classify)

FAST = RetryPolicy(max_attempts=4, base_delay_s=0.001, max_delay_s=0.005)
NO_CHAOS = chaos.ChaosConfig(p_duplicate=0, p_late=0, p_malformed=0, p_conflict=0, reorder_window=0)


@pytest.fixture
def db(tmp_path):
    path = tmp_path / "op.db"
    c = opdb.connect(path)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=5, n_packages=100, max_events=600))
    c.close()
    return path


def _source_ids(db):
    c = opdb.connect(db)
    ids = {e["event_id"] for e in opdb.iter_outbox_events(c)}
    c.close()
    return ids


# ---------------------------------------------------------------- classification + retry
@pytest.mark.parametrize("exc, kind", [
    (OSError("io"), TRANSIENT),
    (sqlite3.OperationalError("database is locked"), TRANSIENT),
    (CommitFailedException("lost the race"), TRANSIENT),
    (ValueError("bad value"), PERMANENT),
    (OverflowError("too big"), PERMANENT),
    (CommitStateUnknownException("maybe committed"), UNKNOWN),
    (TypeError("code bug"), UNKNOWN),
    (KeyError("code bug"), UNKNOWN),
])
def test_classify(exc, kind):
    assert classify(exc) == kind


def test_transient_failure_retried_then_succeeds():
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise OSError("blip")
    call_with_retry(flaky, FAST, rng=random.Random(0))
    assert len(calls) == 3


def test_retries_are_limited():
    calls = []

    def always():
        calls.append(1)
        raise OSError("still down")
    with pytest.raises(RetriesExhausted):
        call_with_retry(always, FAST, rng=random.Random(0))
    assert len(calls) == FAST.max_attempts


def test_permanent_and_unknown_are_never_retried():
    for exc, expected in [(ValueError("x"), PermanentSinkError),
                          (CommitStateUnknownException("?"), CommitStateUnknownException)]:
        calls = []

        def fail():
            calls.append(1)
            raise exc
        with pytest.raises(expected):
            call_with_retry(fail, FAST, rng=random.Random(0))
        assert len(calls) == 1


def test_backoff_is_capped_and_jittered():
    delays = []
    policy = RetryPolicy(max_attempts=8, base_delay_s=0.0001, max_delay_s=0.002)
    with pytest.raises(RetriesExhausted):
        call_with_retry(lambda: (_ for _ in ()).throw(OSError()), policy, rng=random.Random(1),
                        on_retry=lambda a, e, d: delays.append(d))
    assert len(delays) == 7 and max(delays) <= 0.002 and len(set(delays)) > 1


def test_abort_interrupts_backoff():
    abort = threading.Event()
    abort.set()
    with pytest.raises(OSError):
        call_with_retry(lambda: (_ for _ in ()).throw(OSError("down")),
                        RetryPolicy(max_attempts=5, base_delay_s=5, max_delay_s=5),
                        rng=random.Random(0), abort=abort)


# ---------------------------------------------------------------- quarantine
def test_contract_rejects_are_quarantined_not_dropped(tmp_path, db):
    q = SqliteQuarantine(tmp_path / "state.db")
    ccfg = chaos.ChaosConfig(p_malformed=0.1)
    m = Pipeline(db, ListSink(), PipelineConfig(), ccfg, quarantine=q, retry=FAST).run()
    c = opdb.connect(db)
    malformed = [d.raw for d in chaos.deliver(opdb.iter_outbox_events(c), ccfg) if d.chaos == "malformed"]
    c.close()
    rows = q.rows(CONTRACT)
    assert m.quarantined_contract == len(malformed) == sum(r["seen_count"] for r in rows)
    assert {r["raw"] for r in rows} == set(malformed)          # kept verbatim
    for r in rows:
        assert json.loads(r["error_codes"])                     # with a reason


def test_quarantine_is_idempotent_across_reruns(tmp_path, db):
    path = tmp_path / "state.db"
    ccfg = chaos.ChaosConfig(p_malformed=0.1)
    Pipeline(db, ListSink(), PipelineConfig(), ccfg, quarantine=SqliteQuarantine(path)).run()
    q = SqliteQuarantine(path)
    first = q.count()
    Pipeline(db, ListSink(), PipelineConfig(), ccfg, quarantine=q).run()   # same input again
    assert q.count() == first
    assert all(r["seen_count"] >= 2 for r in q.rows())


def test_quarantine_truncates_huge_input(tmp_path):
    from parcel_lakehouse.quarantine import MAX_RAW_CHARS, QuarantineItem
    q = SqliteQuarantine(tmp_path / "state.db")
    q.add([QuarantineItem(CONTRACT, ["NOT_JSON"], "x" * 1_000_000)], batch_no=1)
    [r] = q.rows()
    assert len(r["raw"]) == MAX_RAW_CHARS and r["raw_chars"] == 1_000_000


def test_quarantine_extracts_ids_from_broken_json(tmp_path):
    from parcel_lakehouse.quarantine import QuarantineItem
    q = SqliteQuarantine(tmp_path / "state.db")
    q.add([QuarantineItem(CONTRACT, ["NOT_JSON"],
                          '{"event_id":"abc-123","package_id":"PKG-000007","entity_ver')], 1)
    [r] = q.rows()
    assert (r["event_id"], r["package_id"]) == ("abc-123", "PKG-000007")


# ---------------------------------------------------------------- sink failures in the pipeline
def test_transient_sink_failures_are_retried_and_nothing_is_lost(db):
    inner = ListSink()
    sink = FaultInjectingSink(inner, transient_every=2, transient_times=2)
    m = Pipeline(db, sink, PipelineConfig(batch_size=50), NO_CHAOS, retry=FAST).run()
    assert sink.injected_transient > 0 and m.sink_retries == sink.injected_transient
    assert {r["event_id"] for r in inner.rows} == _source_ids(db)


def test_retry_exhaustion_stops_the_pipeline(db):
    sink = FaultInjectingSink(ListSink(), always_transient=True)
    with pytest.raises(RetriesExhausted):
        Pipeline(db, sink, PipelineConfig(batch_size=50), NO_CHAOS, retry=FAST).run()
    assert sink.injected_transient == FAST.max_attempts   # gave up on batch 1, wrote nothing


def test_poison_rows_are_isolated_and_the_rest_committed(tmp_path, db):
    poison_pkg = "PKG-000042"
    inner = ListSink()
    sink = FaultInjectingSink(inner, poison=lambda r: r["package_id"] == poison_pkg)
    q = SqliteQuarantine(tmp_path / "state.db")
    m = Pipeline(db, sink, PipelineConfig(batch_size=64), NO_CHAOS, quarantine=q, retry=FAST).run()
    source = _source_ids(db)
    c = opdb.connect(db)
    poison_ids = {e["event_id"] for e in opdb.iter_outbox_events(c) if e["package_id"] == poison_pkg}
    c.close()
    assert poison_ids
    assert {r["event_id"] for r in inner.rows} == source - poison_ids
    assert {r["event_id"] for r in q.rows(SINK_REJECTED)} == poison_ids
    assert m.quarantined_sink == len(poison_ids) and m.sink_splits > 0


def test_poison_isolation_with_real_iceberg(tmp_path, db):
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(tmp_path / "lake"))
    sink = FaultInjectingSink(lakehouse.IcebergSink(table, run_id="p"),
                              poison=lambda r: r["package_id"] == "PKG-000042")
    m = Pipeline(db, sink, PipelineConfig(batch_size=64), NO_CHAOS, retry=FAST).run()
    rows = table.scan().to_arrow()
    assert "PKG-000042" not in set(rows["package_id"].to_pylist())
    assert rows.num_rows == m.valid
    parts = [s["batch_id"] for s in lakehouse.snapshot_rows(table) if "." in s["batch_id"]]
    assert parts                                    # sub-batch commits are labelled b000003.1.0 etc.


def test_code_bug_in_sink_stops_instead_of_quarantining_everything(tmp_path, db):
    class Buggy(ListSink):
        def write_batch(self, n, events, part=""):
            raise TypeError("unexpected keyword argument")   # a programming error
    q = SqliteQuarantine(tmp_path / "state.db")
    with pytest.raises(TypeError):
        Pipeline(db, Buggy(), PipelineConfig(), NO_CHAOS, quarantine=q, retry=FAST).run()
    assert q.count() == 0


def test_systemic_permanent_failure_opens_the_circuit(tmp_path, db):
    sink = FaultInjectingSink(ListSink(), poison=lambda r: True)   # every row "poison"
    q = SqliteQuarantine(tmp_path / "state.db")
    p = Pipeline(db, sink, PipelineConfig(batch_size=64), NO_CHAOS, quarantine=q, retry=FAST)
    with pytest.raises(CircuitOpen):
        p.run()
    assert q.count() <= 33                     # stopped at the budget, didn't quarantine 600
    assert p.metrics.stop_reason.startswith("circuit breaker")


def test_flood_of_malformed_input_opens_the_circuit(db):
    # p_malformed >= 1 => every event also gets a corrupt twin, so ~50% of each batch is junk.
    p = Pipeline(db, ListSink(), PipelineConfig(batch_size=100, max_reject_fraction=0.3),
                 chaos.ChaosConfig(p_malformed=1.0), retry=FAST)
    with pytest.raises(CircuitOpen):
        p.run()
    assert "rejected" in p.metrics.stop_reason


def test_contract_now_bounds_entity_version_to_int64():
    ev = {"event_id": "8f14e45f-ceea-467f-a0c6-5b1e6c9e2a10", "package_id": "PKG-000001",
          "entity_version": 2**63, "event_time": "2026-11-02T09:00:00.000+00:00",
          "event_type": "PACKAGE_STATUS_CHANGED", "schema_version": 1,
          "payload": {"status": "CREATED", "location": None}}
    assert "BAD:entity_version" in contract.validate(ev)[1]
    ev["entity_version"] = 2**63 - 1
    assert contract.validate(ev)[1] == []
