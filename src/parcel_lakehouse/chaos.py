"""Seeded delivery-chaos layer: what an unreliable transport does to clean events.

Input : clean events in outbox order (an iterable of dicts).
Output: Delivery objects in the order a consumer would RECEIVE them.

Problems injected (each is labelled in Delivery.chaos for tests and metrics only.
The consumer must never read that label; it only sees `raw`):
  duplicate  - the same event (same event_id) delivered again a bit later
  late       - held back for hundreds of positions (far behind the others)
  malformed  - an extra corrupted copy: bad JSON, missing field, wrong type ...
  conflict   - same package_id + entity_version, NEW event_id, different payload
               (a buggy producer).  Not to be confused with a correction, which
               gets a NEW version.
  reordering - every event gets a small random delay inside `reorder_window`,
               so neighbours swap places.  Out-of-order delivery is MEASURED, not labelled.

Memory is bounded: at most `max_in_flight` deliveries are held at once.
If the buffer is full, the oldest held delivery is released early.
"""

from __future__ import annotations

import heapq
import json
import random
import uuid
from dataclasses import dataclass
from typing import Callable, Iterable, Iterator

from parcel_lakehouse.opdb import VALID_STATUSES


@dataclass(frozen=True)
class ChaosConfig:
    seed: int = 7
    p_duplicate: float = 0.05
    p_late: float = 0.02
    p_malformed: float = 0.02
    p_conflict: float = 0.01
    reorder_window: int = 20
    late_min: int = 300
    late_max: int = 1_500
    max_in_flight: int = 2_000


@dataclass(frozen=True)
class Delivery:
    raw: str                 # exactly what the consumer receives
    chaos: str               # ground-truth label: clean|duplicate|late|malformed|conflict
    source_seq: int          # position in the clean outbox stream


CORRUPTIONS = ("not_json", "missing_package_id", "version_as_text",
               "unknown_status", "bad_event_time")


def _dumps(ev: dict) -> str:
    return json.dumps(ev, sort_keys=True, separators=(",", ":"))


def _corrupt(ev: dict, rng: random.Random) -> str:
    kind = rng.choice(CORRUPTIONS)
    bad = json.loads(json.dumps(ev))  # deep copy
    if kind == "not_json":
        s = _dumps(bad)
        return s[: rng.randint(5, len(s) - 5)]          # truncated mid-transmission
    if kind == "missing_package_id":
        del bad["package_id"]
    elif kind == "version_as_text":
        bad["entity_version"] = str(bad["entity_version"])
    elif kind == "unknown_status":
        bad["payload"]["status"] = "TELEPORTED"
    elif kind == "bad_event_time":
        bad["event_time"] = "yesterday-ish"
    return _dumps(bad)


def _conflicting(ev: dict, rng: random.Random) -> str:
    bad = json.loads(json.dumps(ev))
    bad["event_id"] = str(uuid.UUID(int=rng.getrandbits(128), version=4))
    others = sorted(VALID_STATUSES - {ev["payload"]["status"]})
    bad["payload"]["status"] = rng.choice(others)
    return _dumps(bad)


def deliver(events: Iterable[dict], cfg: ChaosConfig = ChaosConfig(),
            on_schedule: Callable[[int, int], None] | None = None) -> Iterator[Delivery]:
    """on_schedule(source_seq, copies) is called once per input event, BEFORE any of its
    deliveries are yielded: copies = how many deliveries this event turned into."""
    rng = random.Random(cfg.seed)
    heap: list[tuple[int, int, Delivery]] = []   # (release_position, tiebreak, delivery)
    tiebreak = 0

    def hold(release_at: int, d: Delivery) -> None:
        nonlocal tiebreak
        heapq.heappush(heap, (release_at, tiebreak, d))
        tiebreak += 1

    pos = 0
    scheduled_before = 0
    for pos, ev in enumerate(events):
        clean = _dumps(ev)
        jitter = rng.randint(0, cfg.reorder_window)
        if rng.random() < cfg.p_late:
            hold(pos + rng.randint(cfg.late_min, cfg.late_max), Delivery(clean, "late", pos))
        else:
            hold(pos + jitter, Delivery(clean, "clean", pos))
        if rng.random() < cfg.p_duplicate:
            hold(pos + jitter + rng.randint(1, 50), Delivery(clean, "duplicate", pos))
        if rng.random() < cfg.p_malformed:
            hold(pos + rng.randint(0, cfg.reorder_window), Delivery(_corrupt(ev, rng), "malformed", pos))
        if rng.random() < cfg.p_conflict and "status" in ev["payload"]:   # not for CONFLICT_RESOLVED
            hold(pos + rng.randint(1, cfg.reorder_window), Delivery(_conflicting(ev, rng), "conflict", pos))
        if on_schedule is not None:
            on_schedule(pos, tiebreak - scheduled_before)
        scheduled_before = tiebreak

        while heap and (heap[0][0] <= pos or len(heap) > cfg.max_in_flight):
            yield heapq.heappop(heap)[2]

    while heap:                                   # input finished: drain everything
        yield heapq.heappop(heap)[2]
