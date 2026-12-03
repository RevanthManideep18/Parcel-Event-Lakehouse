"""Milestone 11: keep the lake's disk bounded. Three jobs that only work TOGETHER:

    compact()          many small files per day -> one file per day (fewer files to open).
                       PyIceberg 0.12 has no rewrite action, so this is overwrite():
                       a DELETE snapshot + an APPEND snapshot in ONE commit, both tagged
                       pel.maintenance=compaction. Verified: same event_ids before/after.
    expire()           drop OLD snapshots from metadata -- but never one a consumer still
                       needs (the projector's last applied snapshot and everything after it).
                       PyIceberg expiry deletes NO files; it only stops referencing them.
    remove_orphans()   delete files under the table that no remaining snapshot references
                       and that are older than a safety margin (a file younger than that may
                       belong to a commit that is still in progress).

Plus prune_seen_events(): the dedupe index needs a retention window too.

Assumption (documented in ADR-016): maintenance runs when no writer is running.
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyiceberg.expressions import And, GreaterThanOrEqual, LessThan
from pyiceberg.table import Table

TAG = "pel.maintenance"


def _local(p: str) -> str:
    return p.removeprefix("file://")


def dir_size(path: str | Path) -> tuple[int, int]:
    files = [f for f in Path(path).rglob("*") if f.is_file()]
    return len(files), sum(f.stat().st_size for f in files)


def _day_filter(day: date):
    start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    return And(GreaterThanOrEqual("event_time", start.isoformat()),
               LessThan("event_time", (start + timedelta(days=1)).isoformat()))


def files_per_day(table: Table) -> dict[date, tuple[int, int]]:
    """event_day -> (data files, rows) in the CURRENT snapshot."""
    t = table.refresh()
    if t.current_snapshot() is None:
        return {}
    out: dict[date, list[int]] = {}
    for part, rows in zip(t.inspect.files()["partition"].to_pylist(),
                          t.inspect.files()["record_count"].to_pylist()):
        v = part["event_day"]                     # PyIceberg returns a date for day()
        d = v if isinstance(v, date) else date(1970, 1, 1) + timedelta(days=v)
        cur = out.setdefault(d, [0, 0])
        cur[0] += 1
        cur[1] += rows
    return {d: (f, r) for d, (f, r) in sorted(out.items())}


@dataclass
class CompactionReport:
    days: list = field(default_factory=list)        # (day, files_before, rows)
    files_before: int = 0
    files_after: int = 0


def compact(table: Table, min_files: int = 4) -> CompactionReport:
    rep = CompactionReport()
    for day, (n_files, n_rows) in files_per_day(table).items():
        rep.files_before += n_files
        if n_files < min_files:
            rep.files_after += n_files
            continue
        f = _day_filter(day)
        rows = table.scan(row_filter=f).to_arrow()
        before = sorted(rows["event_id"].to_pylist())
        rows = rows.sort_by([("package_id", "ascending"), ("entity_version", "ascending")])
        table.overwrite(rows, overwrite_filter=f,
                        snapshot_properties={TAG: "compaction", "pel.day": day.isoformat()})
        after = sorted(table.refresh().scan(row_filter=f).to_arrow()["event_id"].to_pylist())
        if after != before:            # never expected; would be a library or filter bug
            raise RuntimeError(f"compaction changed the rows of {day}: {len(before)} -> {len(after)}")
        rep.days.append((day, n_files, n_rows))
        rep.files_after += 1
    return rep


def expire(table: Table, keep_last: int, protect: set[int] | None = None) -> list[int]:
    """Expire snapshots older than BOTH the last `keep_last` and the oldest protected one.
    `protect` = snapshot ids consumers have applied (incremental readers need that snapshot
    and every later one to walk the lineage)."""
    t = table.refresh()
    snaps = sorted(t.snapshots(), key=lambda s: (s.timestamp_ms, s.sequence_number or 0))
    if len(snaps) <= keep_last:
        return []
    cutoff_idx = len(snaps) - keep_last
    ids = [s.snapshot_id for s in snaps]
    for pid in protect or ():
        if pid in ids:
            cutoff_idx = min(cutoff_idx, ids.index(pid))
    victims = [sid for sid in ids[:cutoff_idx] if sid != t.current_snapshot().snapshot_id]
    if victims:
        t.maintenance.expire_snapshots().by_ids(victims).commit()
    return victims


def referenced_files(table: Table) -> set[str]:
    t = table.refresh()
    refs = {_local(t.metadata_location)}
    refs |= {_local(e.metadata_file) for e in t.metadata.metadata_log}
    if t.current_snapshot() is not None:
        refs |= {_local(p) for p in t.inspect.all_files()["file_path"].to_pylist()}
    for s in t.snapshots():
        refs.add(_local(s.manifest_list))
        refs |= {_local(m.manifest_path) for m in s.manifests(t.io)}
    return refs


@dataclass
class OrphanReport:
    candidates: int = 0
    deleted: int = 0
    bytes_freed: int = 0
    kept_too_young: int = 0


def remove_orphans(table: Table, older_than: timedelta = timedelta(hours=1),
                   dry_run: bool = False) -> OrphanReport:
    refs = referenced_files(table)
    root = Path(_local(table.location()))
    cutoff = time.time() - older_than.total_seconds()
    rep = OrphanReport()
    for f in root.rglob("*"):
        if not f.is_file() or str(f) in refs:
            continue
        rep.candidates += 1
        if f.stat().st_mtime > cutoff:
            rep.kept_too_young += 1
            continue
        size = f.stat().st_size
        if not dry_run:
            os.remove(f)
        rep.deleted += 1
        rep.bytes_freed += size
    return rep


def prune_seen_events(state, consumer: str, keep_batches: int) -> int:
    """Forget dedupe ids from batches older than the last `keep_batches`. A duplicate that
    arrives later than that would be written again: the window must exceed the longest
    replay overlap (checkpoint lag, M6)."""
    last = state.load_checkpoint(consumer).last_batch_no
    with state._lock:
        cur = state._conn.execute("DELETE FROM seen_events WHERE consumer = ? AND batch_no <= ?",
                                  (consumer, last - keep_batches))
        return cur.rowcount
