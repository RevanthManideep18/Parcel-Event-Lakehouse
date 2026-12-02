"""Milestone 2 tests: event contract, seeded generator, delivery chaos."""

import json
import re
from collections import Counter, defaultdict

import pytest

from parcel_lakehouse import chaos, contract, generator, opdb

GOOD = {
    "event_id": "8f14e45f-ceea-467f-a0c6-5b1e6c9e2a10",
    "package_id": "PKG-000001",
    "entity_version": 2,
    "event_time": "2026-11-02T09:00:00.000+00:00",
    "event_type": "PACKAGE_STATUS_CHANGED",
    "schema_version": 1,
    "payload": {"status": "PICKED_UP", "location": None},
}


def _with(**changes):
    d = json.loads(json.dumps(GOOD))
    for k, v in changes.items():
        if v is ...:
            d.pop(k)
        else:
            d[k] = v
    return d


# ---------------------------------------------------------------- contract
def test_valid_event_passes():
    ev, errs = contract.validate(json.dumps(GOOD))
    assert errs == [] and ev.package_id == "PKG-000001"


@pytest.mark.parametrize("raw, code", [
    ('{"event_id": "abc', "NOT_JSON"),
    ("[1, 2]", "NOT_OBJECT"),
    (_with(package_id=...), "MISSING:package_id"),
    (_with(entity_version="2"), "BAD:entity_version"),
    (_with(entity_version=True), "BAD:entity_version"),     # bool sneaks in as int
    (_with(entity_version=0), "BAD:entity_version"),
    (_with(event_time="2026-11-02T09:00:00"), "BAD:event_time"),        # no timezone
    (_with(event_time="2026-11-02T09:00:00+05:30"), "BAD:event_time"),  # not UTC
    (_with(package_id="Jane Doe"), "BAD:package_id"),        # no personal info allowed
    (_with(event_type="PACKAGE_EXPLODED"), "BAD:event_type"),
    (_with(schema_version=99), "UNSUPPORTED_SCHEMA_VERSION"),
    (_with(ingestion_time="2026-11-02T09:00:00+00:00"), "UNKNOWN_FIELD:ingestion_time"),
    (_with(payload={"status": "TELEPORTED", "location": None}), "BAD:payload.status"),
])
def test_invalid_events_are_rejected_with_a_code(raw, code):
    ev, errs = contract.validate(raw if isinstance(raw, str) else json.dumps(raw))
    assert ev is None and code in errs


def test_correction_must_point_backwards():
    bad = _with(event_type="PACKAGE_STATUS_CORRECTED",
                payload={"status": "EXCEPTION", "location": None, "corrects_version": 2,
                         "effective_time": "2026-11-02T09:00:00.000+00:00", "reason": "MIS_SCAN"})
    assert "BAD:payload.corrects_version" in contract.validate(bad)[1]  # 2 is not < 2


# ---------------------------------------------------------------- generator
@pytest.fixture
def generated(tmp_path):
    conn = opdb.connect(tmp_path / "op.db")
    opdb.init_schema(conn)
    generator.generate(conn, generator.GenConfig(seed=1, n_packages=120, max_events=800))
    yield conn
    conn.close()


def test_every_outbox_event_satisfies_the_contract(generated):
    for ev in opdb.iter_outbox_events(generated):
        assert contract.validate(ev)[1] == []


def test_generator_respects_bounds(tmp_path):
    conn = opdb.connect(tmp_path / "op.db")
    opdb.init_schema(conn)
    with pytest.raises(ValueError):
        generator.generate(conn, generator.GenConfig(max_events=10_001))
    stats = generator.generate(conn, generator.GenConfig(n_packages=500, max_events=150))
    assert stats["events"] == 150 == len(opdb.fetch_outbox(conn))


def test_generator_is_deterministic(tmp_path):
    def dump(name, seed):
        c = opdb.connect(tmp_path / f"{name}.db")
        opdb.init_schema(c)
        generator.generate(c, generator.GenConfig(seed=seed, n_packages=50, max_events=300))
        return [json.dumps(e, sort_keys=True) for e in opdb.iter_outbox_events(c)]
    assert dump("a", 5) == dump("b", 5)
    assert dump("a2", 5) != dump("c", 6)


def test_outbox_order_follows_event_time_and_versions_are_contiguous(generated):
    events = list(opdb.iter_outbox_events(generated))
    times = [e["event_time"] for e in events]
    assert times == sorted(times)
    per_pkg = defaultdict(list)
    for e in events:
        per_pkg[e["package_id"]].append(e["entity_version"])
    assert all(v == list(range(1, len(v) + 1)) for v in per_pkg.values())


def test_only_fictional_identifiers(generated):
    for e in opdb.iter_outbox_events(generated):
        assert re.fullmatch(r"PKG-\d{6}", e["package_id"])
        assert e["payload"]["location"] in (None, *generator.HUBS)


def test_corrections_are_new_versions_pointing_back(tmp_path):
    conn = opdb.connect(tmp_path / "op.db")
    opdb.init_schema(conn)
    generator.generate(conn, generator.GenConfig(seed=3, n_packages=300, max_events=3000,
                                                 p_correction=0.5))
    corrections = [e for e in opdb.iter_outbox_events(conn)
                   if e["event_type"] == "PACKAGE_STATUS_CORRECTED"]
    assert corrections
    for c in corrections:
        original = conn.execute(
            "SELECT payload, event_time FROM outbox WHERE package_id=? AND entity_version=?",
            (c["package_id"], c["payload"]["corrects_version"])).fetchone()
        assert json.loads(original["payload"])["status"] == "DELIVERED"
        assert c["payload"]["effective_time"] == original["event_time"]
        assert c["event_time"] > original["event_time"]          # it arrives late


# ---------------------------------------------------------------- chaos
def _deliveries(generated, **cfg):
    return list(chaos.deliver(opdb.iter_outbox_events(generated), chaos.ChaosConfig(**cfg)))


def test_chaos_is_deterministic(generated):
    a = [d.raw for d in _deliveries(generated, seed=9)]
    b = [d.raw for d in _deliveries(generated, seed=9)]
    c = [d.raw for d in _deliveries(generated, seed=10)]
    assert a == b and a != c


def test_every_clean_event_is_delivered_at_least_once(generated):
    source = {e["event_id"] for e in opdb.iter_outbox_events(generated)}
    delivered = {contract.validate(d.raw)[0].event_id
                 for d in _deliveries(generated) if d.chaos in ("clean", "late", "duplicate")}
    assert delivered == source


def test_each_chaos_kind_behaves_as_labelled(generated):
    ds = _deliveries(generated, p_duplicate=0.1, p_malformed=0.1, p_conflict=0.1, p_late=0.05)
    kinds = Counter(d.chaos for d in ds)
    assert all(kinds[k] > 0 for k in ("clean", "duplicate", "late", "malformed", "conflict"))
    for d in ds:
        ev, errs = contract.validate(d.raw)
        if d.chaos == "malformed":
            assert ev is None and errs
        else:
            assert ev is not None, (d.chaos, errs)
    source = {(e["package_id"], e["entity_version"]): e for e in opdb.iter_outbox_events(generated)}
    for d in ds:
        if d.chaos == "conflict":
            ev = contract.validate(d.raw)[0]
            orig = source[(ev.package_id, ev.entity_version)]
            assert ev.event_id != orig["event_id"] and ev.payload != orig["payload"]


def test_deliveries_arrive_out_of_order(generated):
    seen, reordered = {}, 0
    for d in _deliveries(generated):
        ev = contract.validate(d.raw)[0]
        if ev:
            reordered += ev.entity_version < seen.get(ev.package_id, 0)
            seen[ev.package_id] = max(seen.get(ev.package_id, 0), ev.entity_version)
    assert reordered > 0


def test_chaos_memory_is_bounded():
    """Every event is held back 4000 positions; only the in-flight cap keeps memory small."""
    consumed = 0

    def source():
        nonlocal consumed
        for i in range(5_000):
            consumed += 1
            yield {**GOOD, "entity_version": i + 1}

    cfg = chaos.ChaosConfig(p_late=1.0, p_duplicate=0, p_malformed=0, p_conflict=0,
                            late_min=4_000, late_max=4_000, max_in_flight=100)
    worst = 0
    for yielded, _ in enumerate(chaos.deliver(source(), cfg), start=1):
        worst = max(worst, consumed - yielded)   # deliveries currently held in memory
    assert yielded == 5_000
    assert worst <= 100
