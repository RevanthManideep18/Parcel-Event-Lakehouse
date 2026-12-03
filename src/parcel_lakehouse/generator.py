"""Seeded, bounded generator of fictional parcel journeys -> the operational DB.

Same seed  ==> same packages, same event_ids, same times, same outbox contents
(except the wall-clock `created_at`/`updated_at` columns, which are not part of
the event contract).

What it produces at the SOURCE (things the real business does):
  * journeys: CREATED -> PICKED_UP -> IN_TRANSIT (1-3 hubs) -> OUT_FOR_DELIVERY -> DELIVERED
  * failed delivery attempts: OUT_FOR_DELIVERY -> EXCEPTION -> OUT_FOR_DELIVERY -> ...
  * packages still in flight (journey not finished)
  * revisions: a later PACKAGE_STATUS_CORRECTED saying "that DELIVERED was a mis-scan"

Transport problems (duplicates, reordering, lateness, corruption, conflicts)
are NOT made here; see chaos.py.  The outbox stays a clean source of truth.

PRODUCER CLOCK SKEW (after M12, off by default): a hub's scanner clock is wrong by a fixed
offset.  The scan still HAPPENS (and is recorded, and gets its version) at the true time;
only the event_time it stamps is shifted.  So outbox order and entity versions stay right,
while event_time can run backwards within a journey.  Only hub scans carry a location, so
only hub clocks can be modelled here -- and only hub clocks can be detected downstream: a
skewed courier handheld would need a device id in the event (a contract change).
"""

from __future__ import annotations

import random
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from parcel_lakehouse import opdb

MAX_EVENTS_HARD_CAP = 10_000
HUBS = ("HUB-NORTH", "HUB-SOUTH", "HUB-EAST", "HUB-WEST", "HUB-CENTRAL")
BASE_TIME = datetime(2026, 11, 2, 6, 0, tzinfo=timezone.utc)  # fictional start


@dataclass(frozen=True)
class GenConfig:
    seed: int = 42
    n_packages: int = 300
    max_events: int = 2_000
    p_failed_attempt: float = 0.10
    p_in_flight: float = 0.15
    p_correction: float = 0.04       # of delivered packages
    # M9: a courier's scanner was offline; the DELIVERED scan is uploaded hours later.
    # event_time stays the real delivery time; the app records it (and gives it its
    # version) only when it arrives. Off by default so M2-M8 data is unchanged.
    p_late_delivery_report: float = 0.0
    late_report_hours: tuple[int, int] = (2, 30)
    # M10: producers upgraded to contract v2 at this (fictional) time: events RECORDED
    # from then on are schema_version 2, and CREATED events carry the optional weight.
    v2_cutover: datetime | None = None
    # After M12: (hub, hours) pairs, e.g. (("HUB-EAST", 5.0),). Each IN_TRANSIT scan at that
    # hub is stamped true_time + hours. No RNG is used, so other seeds' output is unchanged.
    clock_skew: tuple[tuple[str, float], ...] = ()

    def __post_init__(self):
        unknown = {h for h, _ in self.clock_skew} - set(HUBS)
        if unknown:
            raise ValueError(f"clock_skew names unknown hubs {sorted(unknown)}; known: {HUBS}")


@dataclass(frozen=True)
class _Planned:
    event_time: datetime
    package_id: str
    status: str
    location: str | None
    event_id: str
    correction_of: int | None = None      # version number being corrected
    effective_time: datetime | None = None
    record_time: datetime | None = None   # when the app records it; None = event_time

    @property
    def recorded(self) -> datetime:
        return self.record_time or self.event_time


def _iso(dt: datetime) -> str:
    return dt.isoformat(timespec="milliseconds")


def _uuid(rng: random.Random) -> str:
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def _plan_journey(rng: random.Random, n: int, cfg: GenConfig) -> list[_Planned]:
    pkg = f"PKG-{n:06d}"
    t = BASE_TIME + timedelta(minutes=rng.randint(0, 3 * 24 * 60))  # created within 3 days
    steps: list[tuple[str, str | None]] = [("CREATED", None), ("PICKED_UP", None)]
    steps += [("IN_TRANSIT", h) for h in rng.sample(HUBS, rng.randint(1, 3))]
    steps.append(("OUT_FOR_DELIVERY", None))
    if rng.random() < cfg.p_failed_attempt:
        steps += [("EXCEPTION", None), ("OUT_FOR_DELIVERY", None)]
    steps.append(("DELIVERED", None))
    if rng.random() < cfg.p_in_flight:
        steps = steps[: rng.randint(1, len(steps) - 1)]   # not delivered yet

    out = []
    for status, loc in steps:
        t += timedelta(minutes=rng.randint(20, 8 * 60))
        out.append(_Planned(t, pkg, status, loc, _uuid(rng)))

    # Only draw from the RNG when the feature is on: keeps old seeds' output identical.
    if (steps[-1][0] == "DELIVERED" and cfg.p_late_delivery_report
            and rng.random() < cfg.p_late_delivery_report):
        delay = timedelta(hours=rng.randint(*cfg.late_report_hours), minutes=rng.randint(0, 59))
        last = out[-1]
        out[-1] = _Planned(last.event_time, pkg, last.status, last.location, last.event_id,
                           record_time=last.event_time + delay)

    if steps[-1][0] == "DELIVERED" and rng.random() < cfg.p_correction:
        delivered_version = len(steps)
        when = t + timedelta(hours=rng.randint(6, 48))            # correction arrives late
        when = max(when, out[-1].recorded + timedelta(hours=1))   # ... after the delivery record
        out.append(_Planned(
            event_time=when, package_id=pkg, status="EXCEPTION", location=None,
            event_id=_uuid(rng), correction_of=delivered_version, effective_time=t,
        ))
    return out


def generate(conn, cfg: GenConfig = GenConfig()) -> dict:
    """Write journeys into the op DB in global event-time order. Returns stats."""
    if not 1 <= cfg.max_events <= MAX_EVENTS_HARD_CAP:
        raise ValueError(f"max_events must be in 1..{MAX_EVENTS_HARD_CAP}")
    rng = random.Random(cfg.seed)

    planned: list[_Planned] = []
    for n in range(1, cfg.n_packages + 1):
        planned += _plan_journey(rng, n, cfg)
    # The app records events when it HEARS about them: outbox order = recording order,
    # which equals event_time order except for late-reported scans (M9).
    planned.sort(key=lambda p: (p.recorded, p.package_id))
    planned = planned[: cfg.max_events]  # bounded; cut journeys become "in flight"

    stats = {"events": 0, "corrections": 0, "skipped_corrections": 0, "v2_events": 0,
             "skewed_events": 0}
    skew = {h: timedelta(hours=x) for h, x in cfg.clock_skew}
    wrng = random.Random(cfg.seed + 1)   # separate RNG: v2 fields never disturb the main stream
    for p in planned:
        v2 = cfg.v2_cutover is not None and p.recorded >= cfg.v2_cutover
        sv = 2 if v2 else 1
        stats["v2_events"] += v2
        if p.correction_of is not None:
            opdb.record_correction(conn, p.package_id, p.correction_of, p.status,
                                   effective_time=_iso(p.effective_time),
                                   event_time=_iso(p.event_time), event_id=p.event_id,
                                   schema_version=sv)
            stats["corrections"] += 1
        else:
            weight = wrng.randint(50, 30_000) if v2 and p.status == "CREATED" else None
            offset = skew.get(p.location)                 # the scanner's clock, not the truth
            stats["skewed_events"] += offset is not None
            opdb.record_status_change(conn, p.package_id, p.status,
                                      event_time=_iso(p.event_time + (offset or timedelta())),
                                      location=p.location, event_id=p.event_id,
                                      schema_version=sv, weight_grams=weight)
        stats["events"] += 1
    return stats
