"""Producer clock skew (after M12): generator, detection, and a watermark a runaway clock can't move."""

from datetime import timedelta

import pytest

from parcel_lakehouse import generator, opdb
from parcel_lakehouse.clock_skew_demo import RUNAWAY, SKEW, build, publication_stats
from parcel_lakehouse.windows import WindowPolicy, WindowPublisher

TRUTH = dict(SKEW)       # HUB-EAST +5 h, HUB-WEST -3 h


@pytest.fixture(scope="module")
def lakes(tmp_path_factory):
    root = tmp_path_factory.mktemp("skew")
    return {name: build(root / name, skew)[0]
            for name, skew in (("honest", ()), ("skewed", SKEW), ("runaway", RUNAWAY))}


def _outbox(path, skew):
    c = opdb.connect(path)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=3, n_packages=80, max_events=500, clock_skew=skew))
    rows = c.execute("SELECT outbox_seq, event_id, package_id, entity_version, event_time,"
                     " json_extract(payload, '$.location') FROM outbox ORDER BY outbox_seq").fetchall()
    c.close()
    return [tuple(r) for r in rows]


def test_skew_only_shifts_the_stamp_of_scans_at_skewed_hubs(tmp_path):
    from datetime import datetime
    honest, skewed = _outbox(tmp_path / "a.db", ()), _outbox(tmp_path / "b.db", SKEW)
    assert [r[:4] for r in honest] == [r[:4] for r in skewed]     # same ids, versions, ORDER
    shifted = 0
    for h, s in zip(honest, skewed):
        delta = datetime.fromisoformat(s[4]) - datetime.fromisoformat(h[4])
        assert delta == timedelta(hours=TRUTH.get(h[5], 0.0)), h
        shifted += delta != timedelta(0)
    assert shifted > 0


def test_unknown_hub_and_unknown_watermark_rule_are_refused():
    with pytest.raises(ValueError, match="unknown hubs"):
        generator.GenConfig(clock_skew=(("HUB-MARS", 1.0),))
    with pytest.raises(ValueError, match="watermark_by"):
        WindowPolicy(watermark_by="min")


def test_status_does_not_depend_on_clocks(lakes):
    q = "SELECT package_id, status FROM current_status"
    assert dict(lakes["honest"].sql(q)) == dict(lakes["skewed"].sql(q)) == dict(lakes["runaway"].sql(q))


def test_reversals_appear_only_with_skew(lakes):
    assert lakes["honest"].sql("SELECT count(*) FROM time_reversals")[0][0] == 0
    assert lakes["skewed"].sql("SELECT count(*) FROM time_reversals")[0][0] > 50


def test_offset_estimates_find_exactly_the_skewed_hubs(lakes):
    est = {loc: (e, sus) for loc, e, sus in
           lakes["skewed"].sql("SELECT location, est_offset_h, suspect FROM clock_skew_estimates")}
    assert {loc for loc, (_, sus) in est.items() if sus} == set(TRUTH)
    for hub, (e, _) in est.items():
        assert abs(e - TRUTH.get(hub, 0.0)) < 0.75, (hub, e)
    honest = lakes["honest"].sql("SELECT max(abs(est_offset_h)), bool_or(suspect) FROM clock_skew_estimates")[0]
    assert honest[0] < 0.5 and not honest[1]


def test_a_runaway_clock_moves_max_but_not_the_source_median(lakes, tmp_path):
    def wm(lake, rule):
        return WindowPublisher(tmp_path / f"{lake}_{rule}.duckdb", lakes[lake],
                               WindowPolicy(watermark_by=rule)).watermark()
    assert wm("runaway", "max") - wm("honest", "max") > timedelta(days=25)
    assert wm("runaway", "source_median") == wm("honest", "source_median")
    assert wm("honest", "source_median") <= wm("honest", "max")            # the price: it trails


def test_sliced_publishing_under_a_runaway_clock(tmp_path):
    pols = {k: WindowPolicy(watermark_by=k) for k in ("max", "source_median")}
    stats = {}
    for label, skew in (("honest", ()), ("runaway", RUNAWAY)):
        _, pubs, _ = build(tmp_path / label, skew, n_packages=300, max_events=2_000, slices=6, policies=pols)
        stats.update({(label, k): publication_stats(p) for k, p in pubs.items()})
    assert stats[("runaway", "max")]["restatements"] > stats[("runaway", "source_median")]["restatements"]
    assert stats[("runaway", "source_median")] == stats[("honest", "source_median")]   # skew had no effect
    for label in ("honest", "runaway"):                                     # both still converge (M9)
        assert stats[(label, "max")]["latest"] == stats[(label, "source_median")]["latest"]
