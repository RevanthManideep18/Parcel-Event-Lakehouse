"""Milestone 5: classify failures, retry the transient ones with a limit, never retry blindly.

Three kinds of failure, three different reactions:

    TRANSIENT  "try again later might work"   -> retry with backoff, up to max_attempts,
               (disk hiccup, locked catalog,      then STOP the pipeline (fail closed).
                lost optimistic-commit race)       Data is still safe in the outbox.

    PERMANENT  "this exact data will never fit" -> do not retry. Split the batch to find
               (bad value, type mismatch)          the poison rows, quarantine only those.

    UNKNOWN    "the commit MAY have happened"   -> do not retry (could duplicate) and do
               (CommitStateUnknownException)       not skip (could lose). STOP. M7 resolves
                                                    it by looking for commit evidence.
Anything we don't recognise is treated as UNKNOWN: when in doubt, stop.
"""

from __future__ import annotations

import random
import sqlite3
import threading
from dataclasses import dataclass
from typing import Callable

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, CommitStateUnknownException

TRANSIENT, PERMANENT, UNKNOWN = "transient", "permanent", "unknown"


class PermanentSinkError(Exception):
    """The sink will never accept this data. Carries the original exception."""


class RetriesExhausted(Exception):
    """A transient failure kept happening past max_attempts."""


class CircuitOpen(Exception):
    """Too much is going wrong at once. Stop instead of quarantining everything."""


def classify(exc: BaseException) -> str:
    if isinstance(exc, CommitStateUnknownException):
        return UNKNOWN          # check before anything broader
    if isinstance(exc, (CommitFailedException, sqlite3.OperationalError, TimeoutError,
                        ConnectionError)):
        return TRANSIENT
    if isinstance(exc, OSError):
        return TRANSIENT        # disk full / I/O error: maybe an operator frees space
    if isinstance(exc, (ValueError, OverflowError, pa.ArrowInvalid, pa.ArrowTypeError)):
        return PERMANENT
    # TypeError, AttributeError, KeyError ... almost always mean OUR code is wrong, not the
    # data. Treating them as "poison data" would quarantine every row. Stop instead.
    return UNKNOWN


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 5          # total tries, including the first
    base_delay_s: float = 0.05
    max_delay_s: float = 1.0
    seed: int = 11                 # jitter is random but reproducible

    def __post_init__(self):
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")


def call_with_retry(fn: Callable[[], None], policy: RetryPolicy, *,
                    rng: random.Random, abort: threading.Event | None = None,
                    on_retry: Callable[[int, BaseException, float], None] | None = None,
                    already_committed: Callable[[], bool] | None = None) -> None:
    """Run fn(). Retry TRANSIENT failures with capped exponential backoff + full jitter.

    already_committed (M7): asks the sink for COMMIT EVIDENCE. If given:
      * before every RE-try we ask first; if the previous attempt actually landed
        (e.g. an error was raised after the commit), we stop: retrying would duplicate.
      * CommitStateUnknownException becomes decidable: ask; landed -> success,
        not landed -> safe to retry like a transient failure.

    Full jitter = sleep a random time in [0, min(max, base * 2^attempt)]. Without the
    randomness, many clients that failed together would all retry at the same instant.
    """
    attempt = 0
    while True:
        attempt += 1
        if attempt > 1 and already_committed is not None and already_committed():
            return                            # the earlier attempt landed after all
        try:
            fn()
            return
        except Exception as exc:  # noqa: BLE001 — we classify everything
            kind = classify(exc)
            if kind == PERMANENT:
                raise PermanentSinkError(f"{type(exc).__name__}: {exc}") from exc
            if kind == UNKNOWN:
                if not (isinstance(exc, CommitStateUnknownException) and already_committed):
                    raise
                if already_committed():
                    return                    # resolved by evidence: it landed
            if attempt >= policy.max_attempts:
                raise RetriesExhausted(
                    f"gave up after {attempt} attempts: {type(exc).__name__}: {exc}") from exc
            delay = rng.uniform(0, min(policy.max_delay_s, policy.base_delay_s * 2 ** attempt))
            if on_retry:
                on_retry(attempt, exc, delay)
            if abort is not None:
                if abort.wait(delay):      # woken early: someone aborted, stop retrying
                    raise
            else:
                threading.Event().wait(delay)


class FaultInjectingSink:
    """Test/demo wrapper: makes a real sink fail in controlled, deterministic ways.

    transient_every=N, transient_times=k : the first k attempts of every Nth call raise OSError
    always_transient=True                : every attempt fails (to show retry exhaustion)
    poison(row) -> bool                  : any batch containing such a row raises ValueError
    """

    def __init__(self, inner, *, transient_every: int | None = None, transient_times: int = 1,
                 always_transient: bool = False, poison: Callable[[dict], bool] | None = None):
        self.inner, self.every, self.times = inner, transient_every, transient_times
        self.always, self.poison = always_transient, poison
        self.calls = 0                 # distinct batches/parts seen
        self._fails_left: dict[tuple, int] = {}
        self.injected_transient = 0
        self.injected_permanent = 0

    def write_batch(self, batch_no: int, events: list[dict], part: str = "") -> None:
        key = (batch_no, part)
        if key not in self._fails_left:
            self.calls += 1
            due = self.every is not None and self.calls % self.every == 0
            self._fails_left[key] = self.times if due else 0
        if self.always or self._fails_left[key] > 0:
            self._fails_left[key] -= 1
            self.injected_transient += 1
            raise OSError(f"simulated transient I/O error (batch {batch_no}{part})")
        if self.poison and any(self.poison(e) for e in events):
            self.injected_permanent += 1
            raise ValueError(f"simulated permanent rejection (batch {batch_no}{part})")
        self.inner.write_batch(batch_no, events, part=part)

    def __getattr__(self, name):   # expose inner sink attributes (commits, table, ...)
        return getattr(self.inner, name)
