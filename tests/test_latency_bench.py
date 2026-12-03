"""Watch-mode latency harness (after M12): a live producer, exact latency from snapshot times."""

import pytest

from parcel_lakehouse.latency_bench import Case, pct, run_case


def test_live_producer_every_event_lands_once_and_latency_stays_near_the_design(tmp_path):
    case = Case("test", rate=40, seconds=4, batch_size=50, max_wait_s=0.2, poll_s=0.05)
    r = run_case(tmp_path / "c", case, warmup_s=1.0)
    assert r["landed"] == r["landed_distinct"] == r["events"] == 160      # no loss, no duplicate
    assert r["measured"] > 100
    assert r["e2e_p50_s"] <= r["e2e_p95_s"] <= r["e2e_p99_s"] <= r["e2e_max_s"]
    assert r["e2e_p99_s"] <= r["bound_s"] + 0.5        # generous margin: shared CI/laptop timing
    assert r["histogram_p95_bucket_s"] >= r["e2e_p95_s"]   # the pipeline's own histogram agrees


def test_the_event_cap_applies_to_the_live_producer_too(tmp_path):
    with pytest.raises(ValueError, match="cap"):
        run_case(tmp_path / "c", Case("too big", rate=1_000, seconds=20, batch_size=200,
                                      max_wait_s=0.5, poll_s=0.2))


def test_pct_is_an_exact_order_statistic():
    xs = [float(i) for i in range(101)]
    assert (pct(xs, 0.5), pct(xs, 0.95), pct(xs, 0.99), pct(xs, 0.0), pct(xs, 1.0)) == (50, 95, 99, 0, 100)
