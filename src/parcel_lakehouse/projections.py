"""Milestone 8: DuckDB projections over the raw Iceberg table.

    raw_events (Iceberg, append-only)
        │  incremental: read only the data files ADDED by snapshots we haven't applied
        ▼
    proj_versions   one row per event_id: (package, version, status, ...) + content_sha
        │  views (recomputed on read, cheap at this size)
        ├── version_conflicts   same (package, version) with DIFFERENT content
        ├── current_status      the highest version per package (or CONFLICT)
        ├── delivery_facts      per package: created, delivered, attempts, corrected ...
        └── delivery_metrics    one row of KPIs

ORDERING RULE: state is decided by entity_version only, never by arrival order,
ingestion_time or batch. So the result is the same whatever order events arrived in,
however they were batched, and however often they were redelivered.

EQUAL VERSIONS:
  * same content (a duplicate, or the same fact under another event_id) -> one fact
  * different content -> a CONFLICT. We do not pick a winner by a made-up rule; the
    package's status becomes 'CONFLICT' (with the candidate statuses) and conflicting
    versions are left out of delivery facts until someone resolves them.

RESOLVING (contract v3): a person decides by writing a CONFLICT_RESOLVED event through the
outbox ("at version N the true event is E").  It is a CONTROL event, not a fact:
  * it never becomes a package status (status IS NULL in proj_versions);
  * the latest resolution per (package, N) wins; older ones stay as the audit trail;
  * it applies only if E really is one of version N's events -- otherwise it is reported
    in unmatched_resolutions and changes nothing (never drops every candidate);
  * because it lives in the log, a replay applies it again: decisions survive rebuilds.

The projection file is DERIVED data: deleting it and calling rebuild() reproduces it.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
from pyiceberg.table import Table
from pyiceberg.table.snapshots import Operation

SCHEMA = """
CREATE TABLE IF NOT EXISTS proj_versions (
    event_id           VARCHAR PRIMARY KEY,
    package_id         VARCHAR NOT NULL,
    entity_version     BIGINT  NOT NULL,
    event_type         VARCHAR NOT NULL,
    event_time         TIMESTAMPTZ NOT NULL,
    status             VARCHAR,              -- NULL for CONFLICT_RESOLVED (a decision, not a fact)
    location           VARCHAR,
    corrects_version   BIGINT,
    effective_time     TIMESTAMPTZ,
    content_sha        VARCHAR NOT NULL,     -- what "same fact" means: type + time + payload
    source_snapshot_id BIGINT  NOT NULL      -- lineage: which Iceberg snapshot brought it
);
-- M10: additive migration for projection files created before v2 existed
ALTER TABLE proj_versions ADD COLUMN IF NOT EXISTS schema_version INTEGER;
ALTER TABLE proj_versions ADD COLUMN IF NOT EXISTS weight_grams BIGINT;
-- contract v3: CONFLICT_RESOLVED (additive again; older files had status NOT NULL)
ALTER TABLE proj_versions ALTER COLUMN status DROP NOT NULL;
ALTER TABLE proj_versions ADD COLUMN IF NOT EXISTS resolves_version BIGINT;
ALTER TABLE proj_versions ADD COLUMN IF NOT EXISTS chosen_event_id VARCHAR;
ALTER TABLE proj_versions ADD COLUMN IF NOT EXISTS decided_by VARCHAR;
ALTER TABLE proj_versions ADD COLUMN IF NOT EXISTS reason VARCHAR;
CREATE TABLE IF NOT EXISTS proj_progress (
    name               VARCHAR PRIMARY KEY,
    last_snapshot_id   BIGINT,
    snapshots_applied  BIGINT NOT NULL,
    files_read         BIGINT NOT NULL,
    rows_read          BIGINT NOT NULL
);
"""

VIEWS = """
-- facts only: every event that says what state a package was in
CREATE OR REPLACE VIEW status_versions AS
SELECT * FROM proj_versions WHERE event_type <> 'CONFLICT_RESOLVED';

-- the latest decision per (package, version); earlier decisions remain in proj_versions
CREATE OR REPLACE VIEW resolutions AS
SELECT package_id, resolves_version AS entity_version, chosen_event_id, reason, decided_by,
       entity_version AS decided_at_version, event_time AS decided_at
FROM proj_versions WHERE event_type = 'CONFLICT_RESOLVED'
QUALIFY row_number() OVER (PARTITION BY package_id, resolves_version
                           ORDER BY entity_version DESC) = 1;

-- a decision that names an event which is not (yet) one of that version's events
CREATE OR REPLACE VIEW unmatched_resolutions AS
SELECT r.* FROM resolutions r
LEFT JOIN status_versions s ON s.event_id = r.chosen_event_id
                           AND s.package_id = r.package_id AND s.entity_version = r.entity_version
WHERE s.event_id IS NULL;

-- facts after decisions: at a resolved version keep only the chosen content
CREATE OR REPLACE VIEW effective_versions AS
SELECT s.* FROM status_versions s
LEFT JOIN resolutions r ON r.package_id = s.package_id AND r.entity_version = s.entity_version
LEFT JOIN status_versions chosen ON chosen.event_id = r.chosen_event_id
                                AND chosen.package_id = s.package_id
                                AND chosen.entity_version = s.entity_version
WHERE chosen.event_id IS NULL OR s.content_sha = chosen.content_sha;

CREATE OR REPLACE VIEW version_candidates AS
SELECT package_id, entity_version,
       count(*)                                  AS n_events,
       count(DISTINCT content_sha)               AS n_contents,
       list(DISTINCT status ORDER BY status)     AS statuses,
       list(event_id ORDER BY event_id)          AS event_ids
FROM effective_versions GROUP BY ALL;

-- conflicts that a decision settled (they would be CONFLICT without it)
CREATE OR REPLACE VIEW resolved_conflicts AS
SELECT r.*, list(DISTINCT s.status ORDER BY s.status) AS statuses_before
FROM resolutions r
JOIN status_versions s USING (package_id, entity_version)
WHERE r.chosen_event_id IN (SELECT event_id FROM status_versions)
GROUP BY ALL HAVING count(DISTINCT s.content_sha) > 1;

CREATE OR REPLACE VIEW version_conflicts AS
SELECT * FROM version_candidates WHERE n_contents > 1;

-- one row per (package, version) whose content is unambiguous
CREATE OR REPLACE VIEW clean_versions AS
SELECT v.* EXCLUDE (rn) FROM (
    SELECT p.*, row_number() OVER (PARTITION BY p.package_id, p.entity_version
                                   ORDER BY p.event_id) AS rn
    FROM effective_versions p
    JOIN version_candidates c USING (package_id, entity_version)
    WHERE c.n_contents = 1
) v WHERE rn = 1;

CREATE OR REPLACE VIEW current_status AS
WITH latest AS (       -- status comes from the highest FACT; decisions take versions too
    SELECT package_id,
           max(entity_version) FILTER (WHERE event_type <> 'CONFLICT_RESOLVED') AS entity_version,
           count(DISTINCT entity_version)  AS versions_seen,
           max(entity_version)             AS max_version
    FROM proj_versions GROUP BY ALL
), top AS (
    SELECT c.* FROM version_candidates c JOIN latest l USING (package_id, entity_version)
)
SELECT t.package_id,
       t.entity_version,
       CASE WHEN t.n_contents > 1 THEN 'CONFLICT' ELSE cv.status END   AS status,
       cv.location,
       cv.event_time                                                     AS status_since,
       t.n_contents > 1                                                  AS has_conflict,
       t.statuses                                                        AS candidate_statuses,
       l.versions_seen,
       l.versions_seen = l.max_version                                   AS history_complete
FROM top t
JOIN latest l ON l.package_id = t.package_id
LEFT JOIN clean_versions cv ON cv.package_id = t.package_id
                           AND cv.entity_version = t.entity_version;

-- After M12: event_time along each journey, in VERSION order (facts the source stated, not
-- corrections, whose event_time is when the correction was made). NOT load-bearing for this
-- generator -- a correction is always stamped later and has no hub -- so removing the filter
-- fails no test (mutation-checked); it is kept because it is the right definition.
CREATE OR REPLACE VIEW fact_sequence AS
SELECT package_id, entity_version, status, location, event_time,
       lag(event_time)  OVER w AS prev_time,
       lead(event_time) OVER w AS next_time
FROM clean_versions WHERE event_type = 'PACKAGE_STATUS_CHANGED'
WINDOW w AS (PARTITION BY package_id ORDER BY entity_version);

-- the clock went backwards between two consecutive facts of one package
CREATE OR REPLACE VIEW time_reversals AS
SELECT package_id, entity_version, status, location,
       round((epoch(prev_time) - epoch(event_time)) / 3600.0, 2) AS backwards_h
FROM fact_sequence WHERE event_time < prev_time;

-- Per hub: a clock +s ahead makes gaps INTO its scans s longer and gaps OUT of them s
-- shorter, so (median in - median out) / 2 estimates s. Assumes in/out gaps are alike
-- for an honest clock (true for this generator; real data would need per-step baselines).
CREATE OR REPLACE VIEW clock_skew_estimates AS
SELECT location,
       count(*)                                                              AS scans,
       round(median(epoch(event_time) - epoch(prev_time)) / 3600.0, 2)       AS median_gap_in_h,
       round(median(epoch(next_time) - epoch(event_time)) / 3600.0, 2)       AS median_gap_out_h,
       round((median(epoch(event_time) - epoch(prev_time))
              - median(epoch(next_time) - epoch(event_time))) / 7200.0, 2)   AS est_offset_h,
       count(*) FILTER (WHERE event_time < prev_time OR next_time < event_time) AS reversals,
       abs(est_offset_h) >= 1.0                                              AS suspect
FROM fact_sequence
WHERE location IS NOT NULL AND prev_time IS NOT NULL AND next_time IS NOT NULL
GROUP BY location;

CREATE OR REPLACE VIEW delivery_facts AS
WITH per_pkg AS (
    SELECT package_id,
           min(event_time) FILTER (WHERE status = 'CREATED' AND entity_version = 1) AS created_at,
           count(*) FILTER (WHERE status = 'EXCEPTION'
                            AND event_type = 'PACKAGE_STATUS_CHANGED')             AS failed_attempts,
           bool_or(event_type = 'PACKAGE_STATUS_CORRECTED')                         AS corrected,
           max(weight_grams)                                                        AS weight_grams,
           count(*)                                                                 AS clean_versions
    FROM clean_versions GROUP BY ALL
), conflicted AS (
    SELECT DISTINCT package_id FROM version_conflicts
)
SELECT s.package_id,
       s.status,
       p.created_at,
       CASE WHEN s.status = 'DELIVERED' THEN s.status_since END                   AS delivered_at,
       CASE WHEN s.status = 'DELIVERED'
            THEN (epoch(s.status_since) - epoch(p.created_at)) / 3600.0 END       AS hours_to_deliver,
       coalesce(p.failed_attempts, 0)                                             AS failed_attempts,
       coalesce(p.corrected, false)                                               AS corrected,
       p.weight_grams,
       s.history_complete AND c.package_id IS NULL                                AS history_clean
FROM current_status s
LEFT JOIN per_pkg p USING (package_id)
LEFT JOIN conflicted c USING (package_id);

CREATE OR REPLACE VIEW delivery_metrics AS
SELECT count(*)                                                              AS packages,
       count(*) FILTER (WHERE status = 'DELIVERED')                          AS delivered,
       count(*) FILTER (WHERE status IN ('CREATED','PICKED_UP','IN_TRANSIT',
                                         'OUT_FOR_DELIVERY'))                AS in_flight,
       count(*) FILTER (WHERE status = 'EXCEPTION')                          AS exceptions,
       count(*) FILTER (WHERE status = 'CONFLICT')                           AS conflicts,
       count(*) FILTER (WHERE corrected)                                     AS corrected,
       round(avg(hours_to_deliver), 2)                                       AS avg_hours_to_deliver,
       round(quantile_cont(hours_to_deliver, 0.5), 2)                        AS p50_hours,
       round(quantile_cont(hours_to_deliver, 0.9), 2)                        AS p90_hours,
       round(count(*) FILTER (WHERE status = 'DELIVERED' AND failed_attempts = 0)
             / nullif(count(*) FILTER (WHERE status = 'DELIVERED'), 0), 4)  AS first_attempt_rate,
       count(*) FILTER (WHERE NOT history_clean)                             AS packages_with_unclean_history,
       count(weight_grams)                                                   AS packages_with_weight,
       round(avg(weight_grams) FILTER (WHERE status = 'DELIVERED'), 1)       AS avg_weight_delivered_g,
       (SELECT count(*) FROM resolved_conflicts)                             AS conflicts_resolved,
       (SELECT count(*) FROM unmatched_resolutions)                          AS resolutions_unmatched
FROM delivery_facts;
"""

# Raw row -> projected row. Used by BOTH the incremental path and rebuild, so they
# cannot drift apart. content_sha: event_time as integer microseconds (timezone-proof).
_INSERT = """
INSERT OR IGNORE INTO proj_versions
SELECT event_id, package_id, entity_version, event_type, event_time,
       payload::JSON ->> 'status',
       payload::JSON ->> 'location',
       TRY_CAST(payload::JSON ->> 'corrects_version' AS BIGINT),
       TRY_CAST(payload::JSON ->> 'effective_time' AS TIMESTAMPTZ),
       md5(concat_ws('|', event_type, CAST(epoch_us(event_time) AS VARCHAR), payload)),
       $snap,
       schema_version,
       TRY_CAST(payload::JSON ->> 'weight_grams' AS BIGINT),  -- from the payload: works for files
       TRY_CAST(payload::JSON ->> 'resolves_version' AS BIGINT),  -- written before AND after
       payload::JSON ->> 'chosen_event_id',                       -- a column existed
       payload::JSON ->> 'decided_by',
       payload::JSON ->> 'reason'
FROM {src}
"""


class LineageBroken(RuntimeError):
    """The last applied snapshot is no longer an ancestor of the current one
    (rolled back or expired). Incremental is unsafe: call rebuild()."""


class NeedsRebuild(RuntimeError):
    """A snapshot that is not a plain append (delete/overwrite) changed existing rows."""


class Projector:
    def __init__(self, path: str | Path, table: Table, name: str = "raw_to_projections"):
        self.path, self.table, self.name = Path(path), table, name
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(self.path))
        self.con.execute("SET TimeZone = 'UTC'")      # deterministic timestamp rendering
        self.con.execute(SCHEMA)
        self.con.execute(VIEWS)

    # ------------------------------------------------------------ progress
    def _progress(self) -> tuple[int | None, int, int, int]:
        r = self.con.execute("SELECT last_snapshot_id, snapshots_applied, files_read, rows_read"
                             " FROM proj_progress WHERE name = ?", [self.name]).fetchall()
        return tuple(r[0]) if r else (None, 0, 0, 0)

    def _save_progress(self, snap_id, snaps, files, rows) -> None:
        self.con.execute("INSERT OR REPLACE INTO proj_progress VALUES (?, ?, ?, ?, ?)",
                         [self.name, snap_id, snaps, files, rows])

    def _snapshots_since(self, last_id: int | None):
        t = self.table.refresh()
        chain, s = [], t.current_snapshot()
        while s is not None and s.snapshot_id != last_id:
            chain.append(s)
            s = t.snapshot_by_id(s.parent_snapshot_id) if s.parent_snapshot_id else None
        if last_id is not None and s is None:
            raise LineageBroken(f"snapshot {last_id} is not an ancestor of the current snapshot")
        return list(reversed(chain))

    def _added_files(self, snap) -> list[str]:
        files = []
        for mf in snap.manifests(self.table.io):
            if mf.added_snapshot_id != snap.snapshot_id:
                continue                                # manifest carried over from older snapshots
            for e in mf.fetch_manifest_entry(self.table.io, discard_deleted=True):
                if e.snapshot_id == snap.snapshot_id:
                    files.append(e.data_file.file_path.removeprefix("file://"))
        return files

    # ------------------------------------------------------------ public
    def apply_incremental(self) -> dict:
        """Apply every snapshot after the last applied one, oldest first, reading ONLY the
        data files each snapshot added. One DuckDB transaction: all or nothing. Re-running
        is harmless (INSERT OR IGNORE on event_id)."""
        last, n_snaps, n_files, n_rows = self._progress()
        new = self._snapshots_since(last)
        stats = {"snapshots": 0, "files": 0, "rows_read": 0}
        if not new:
            return stats
        self.con.execute("BEGIN")
        try:
            skip: set[int] = set()
            for i, snap in enumerate(new):
                if snap.snapshot_id in skip:
                    stats["snapshots"] += 1
                    continue
                op = snap.summary.operation
                if op == Operation.REPLACE:
                    continue        # a true rewrite: no new logical rows
                if op == Operation.DELETE and self._is_compaction_pair(snap, new[i + 1:i + 2]):
                    skip.add(new[i + 1].snapshot_id)   # DELETE + APPEND of the same rows (M11)
                    stats["snapshots"] += 1
                    continue
                if op != Operation.APPEND:
                    raise NeedsRebuild(f"snapshot {snap.snapshot_id} is a {op.value}")
                files = self._added_files(snap)
                if files:
                    # union_by_name is a SAFETY NET, not load-bearing today: one snapshot's
                    # files share a schema, and we read promoted values from the payload.
                    # It matters once a projection selects a column that older files lack
                    # (without it DuckDB uses the FIRST file's columns). M10 mutation check.
                    rel = f"read_parquet({files!r}, union_by_name = true)"
                    stats["rows_read"] += self.con.execute(f"SELECT count(*) FROM {rel}").fetchall()[0][0]
                    self.con.execute(_INSERT.format(src=rel), {"snap": snap.snapshot_id})
                stats["snapshots"] += 1
                stats["files"] += len(files)
            self._save_progress(new[-1].snapshot_id, n_snaps + stats["snapshots"],
                                n_files + stats["files"], n_rows + stats["rows_read"])
            self.con.execute("COMMIT")
        except BaseException:
            self.con.execute("ROLLBACK")
            raise
        return stats

    @staticmethod
    def _is_compaction_pair(delete_snap, following) -> bool:
        """M11 compaction = overwrite(): a DELETE then an APPEND in one commit, both tagged.
        Skip them only if the row counts balance; anything else is a real change."""
        if not following:
            return False
        app = following[0]
        dp, ap = delete_snap.summary.additional_properties, app.summary.additional_properties
        return (dp.get("pel.maintenance") == "compaction" == ap.get("pel.maintenance")
                and app.summary.operation == Operation.APPEND
                and app.parent_snapshot_id == delete_snap.snapshot_id
                and dp.get("deleted-records") == ap.get("added-records"))

    def rebuild(self, snapshot_id: int | None = None) -> dict:
        """The reference path: throw everything away and recompute from the CURRENT snapshot,
        or (M10, time travel) from any earlier snapshot: "what did we know back then?"."""
        t = self.table.refresh()
        snap = t.snapshot_by_id(snapshot_id) if snapshot_id else t.current_snapshot()
        self.con.execute("BEGIN")
        try:
            self.con.execute("DELETE FROM proj_versions")
            rows = 0
            if snap is not None:
                arrow = t.scan(snapshot_id=snap.snapshot_id).to_arrow()
                rows = arrow.num_rows
                self.con.register("raw_snapshot", arrow)
                self.con.execute(_INSERT.format(src="raw_snapshot"), {"snap": snap.snapshot_id})
                self.con.unregister("raw_snapshot")
            self._save_progress(snap.snapshot_id if snap else None, len(t.snapshots()), 0, rows)
            self.con.execute("COMMIT")
        except BaseException:
            self.con.execute("ROLLBACK")
            raise
        return {"rows_read": rows, "snapshot_id": snap.snapshot_id if snap else None}

    def fingerprint(self, view: str) -> str:
        """Order-independent hash of a view's contents (lineage columns excluded)."""
        cols = "* EXCLUDE (source_snapshot_id)" if view == "proj_versions" else "*"
        return self.con.execute(
            f"SELECT md5(string_agg(r, '\n' ORDER BY r)) FROM "
            f"(SELECT CAST(t AS VARCHAR) AS r FROM (SELECT {cols} FROM {view}) t)").fetchall()[0][0]

    def sql(self, q: str, params=None):
        return self.con.execute(q, params or []).fetchall()

    def close(self) -> None:
        self.con.close()
