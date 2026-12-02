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


@dataclass(frozen=True)
class _Planned:
    event_time: datetime
    package_id: str
    status: str
    location: str | None
    event_id: str
    correction_of: int | None = None      # version number being corrected
    effective_time: datetime | None = None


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

    if steps[-1][0] == "DELIVERED" and rng.random() < cfg.p_correction:
        delivered_version = len(steps)
        out.append(_Planned(
            event_time=t + timedelta(hours=rng.randint(6, 48)),   # correction arrives late
            package_id=pkg, status="EXCEPTION", location=None, event_id=_uuid(rng),
            correction_of=delivered_version, effective_time=t,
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
    # The app records events as they happen, so the outbox order follows event_time.
    planned.sort(key=lambda p: (p.event_time, p.package_id))
    planned = planned[: cfg.max_events]  # bounded; cut journeys become "in flight"

    stats = {"events": 0, "corrections": 0, "skipped_corrections": 0}
    for p in planned:
        if p.correction_of is not None:
            opdb.record_correction(conn, p.package_id, p.correction_of, p.status,
                                   effective_time=_iso(p.effective_time),
                                   event_time=_iso(p.event_time), event_id=p.event_id)
            stats["corrections"] += 1
        else:
            opdb.record_status_change(conn, p.package_id, p.status,
                                      event_time=_iso(p.event_time),
                                      location=p.location, event_id=p.event_id)
        stats["events"] += 1
    return stats
