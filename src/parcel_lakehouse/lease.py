"""Fencing: at most one live process per consumer name.

Without this, two processes running consumer "raw_ingest" on the same state.db both resume
from the same checkpoint and race over one ledger.  Measured (3 of 3 runs, lock disabled):
the second one crashes with IntegrityError, because both compute the same next batch number
and batch_ledger.batch_id is UNIQUE (M7), and the data stays correct.  That protection is
ACCIDENTAL: it relies on both deriving identical batch ids (same sink run_id) and says
nothing about a takeover from a paused process.  Fencing makes it deliberate: a clean
refusal at start, and a token that stops a superseded holder.

Two layers:

  1. MUTUAL EXCLUSION - an OS lock (flock) on <state.db>.<consumer>.lock, held for the whole
     run.  The kernel drops it the instant the process dies, even on kill -9, so a crashed
     consumer never blocks its successor and no lease timeout is needed.  A paused process
     (SIGSTOP, a laptop lid) KEEPS it -- nobody takes over from something that may wake up.
     That is why a lock beats a heartbeat lease on one machine: liveness is known exactly.

  2. FENCING TOKEN - every acquire bumps consumer_leases.epoch.  The holder registers its
     epoch with the StateStore, and every state write transaction (begin_batch,
     finish_batch, record_batch, recovery) first checks that the stored epoch is still its
     own.  A holder whose epoch was superseded is refused (Fenced) before it can start a
     batch or move the checkpoint.  This guards what the lock cannot: the lock file deleted
     or recreated while held (two inodes, two "holders"), or a lock that a network file
     system doesn't honour.

What the token does NOT cover: the Iceberg commit itself.  A superseded holder that already
passed begin_batch can still commit that one batch to Iceberg.  Its state write is then
refused, the batch stays PENDING, and the new holder's recovery settles it from evidence.
That is safe only because layer 1 keeps the new holder from starting while the old one is
alive.  Closing it fully needs the SINK to check the token atomically with its commit (as
Kafka brokers do with transactional producer epochs).

Never delete a .lock file while a pipeline may be running.  Deleting it is harmless when
nothing is running.
"""

from __future__ import annotations

import fcntl
import os
import socket
from dataclasses import dataclass
from pathlib import Path


class ConsumerBusy(RuntimeError):
    """Another live process holds this consumer name."""


class Fenced(RuntimeError):
    """This process's lease was superseded; it must stop writing."""


@dataclass
class Lease:
    consumer: str
    epoch: int
    lock_path: Path
    _fd: int | None = None

    @property
    def held(self) -> bool:
        return self._fd is not None


def lock_path(state, consumer: str) -> Path:
    return state.path.with_name(f"{state.path.name}.{consumer}.lock")


def acquire(state, consumer: str) -> Lease:
    path = lock_path(state, consumer)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        h = state.lease_holder(consumer)
        who = f"pid {h['owner_pid']} on {h['owner_host']}, epoch {h['epoch']}, since {h['acquired_at']}" if h else "?"
        raise ConsumerBusy(f"consumer {consumer!r} is running elsewhere ({who})") from None
    try:
        epoch = state.take_lease(consumer, os.getpid(), socket.gethostname())
    except BaseException:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)
        raise
    state.set_fence(consumer, epoch)
    return Lease(consumer, epoch, path, fd)


def release(state, lease: Lease) -> None:
    """Drop the lock. The lease row stays (it is history: who held which epoch)."""
    if lease._fd is None:
        return
    state.set_fence(lease.consumer, None)
    fcntl.flock(lease._fd, fcntl.LOCK_UN)
    os.close(lease._fd)
    lease._fd = None
