"""Milestone 7: startup recovery for batches left PENDING by a crash.

Runs before the pipeline reads anything.  For each PENDING ledger entry (normally at
most one, because batches are written one at a time) it asks the sink for COMMIT
EVIDENCE and settles the batch.  The decision table:

    rows of the batch found in the sink   decision              checkpoint
    ------------------------------------  --------------------  ----------------------
    all planned rows                      RECOVERED_COMMITTED   -> watermark_after
    none                                  ABORTED               unchanged (re-deliver)
    some (crash in the middle of poison   PARTIAL               unchanged (re-deliver;
          bisection: several commits)                           found rows are deduped)

Rows found that were NOT planned would mean two writers or a reused batch_id: that is
not something to guess about, so recovery refuses to continue.

Assumptions (documented in ADR-012): one consumer process per consumer name at a time;
the sink's evidence query reads its latest committed state; batch ids are never reused.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from parcel_lakehouse.state import StateStore

log = logging.getLogger("recovery")


class RecoveryError(RuntimeError):
    """The evidence is contradictory. A human must look; the pipeline will not guess."""


@dataclass(frozen=True)
class Resolution:
    batch_id: str
    status: str
    planned: int
    found: int


def recover(state: StateStore, sink, consumer: str) -> list[Resolution]:
    pending = state.pending_batches(consumer)
    if not pending:
        return []
    if not hasattr(sink, "committed_event_ids"):
        raise RecoveryError(f"{len(pending)} PENDING batch(es) but the sink {type(sink).__name__}"
                            " cannot provide commit evidence")
    out = []
    for b in pending:
        found = sink.committed_event_ids(b.batch_id, include_parts=True)
        stray = found - set(b.planned)
        if stray:
            raise RecoveryError(f"{b.batch_id}: sink holds {len(stray)} rows that were never "
                                "planned for this batch (two writers? reused batch id?)")
        landed = [(eid, b.planned[eid], (b.seqs or {}).get(eid)) for eid in sorted(found)]
        if found and len(found) == len(b.planned):
            state.finish_batch(consumer, b.batch_no, b.watermark_after, landed,
                               status="RECOVERED_COMMITTED",
                               note=f"evidence: all {len(found)} rows found in sink")
            status = "RECOVERED_COMMITTED"
        elif not found:
            state.resolve_without_checkpoint(consumer, b.batch_no, "ABORTED", [],
                                             note="evidence: no rows found; will be re-delivered")
            status = "ABORTED"
        else:
            state.resolve_without_checkpoint(
                consumer, b.batch_no, "PARTIAL", landed,
                note=f"evidence: {len(found)}/{len(b.planned)} rows found; rest re-delivered")
            status = "PARTIAL"
        log.warning("recovered %s -> %s (%d/%d rows found)", b.batch_id, status,
                    len(found), len(b.planned))
        out.append(Resolution(b.batch_id, status, len(b.planned), len(found)))
    return out
