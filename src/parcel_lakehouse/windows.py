"""Milestone 9: event-time windows, a watermark, a lateness allowance, restatements.

    one window = one UTC day of EVENT time (when the delivery happened, not when we
    heard about it). A corrected delivery leaves the window of its effective_time.

    watermark W = (latest event_time seen) - bounded_delay
        "we believe nearly everything up to W has arrived". Never moves backwards.

    window [start, end) is
        PROVISIONAL  while W <  end + allowed_lateness   (numbers may still change quietly)
        FINAL        once  W >= end + allowed_lateness   (published as settled)

    a change AFTER a window is final is never applied silently: a new RESTATED version
    is appended, with the packages that were added/removed. Old versions are kept.

The publication log is NOT derived data. The projections can be rebuilt from the raw
table, but "what did we tell the business, and when" can't. So it lives in its own
file (published.duckdb) and is append-only.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from parcel_lakehouse.projections import Projector

PUB_SCHEMA = """
CREATE TABLE IF NOT EXISTS window_versions (
    window_start   DATE    NOT NULL,
    version        INTEGER NOT NULL,
    status         VARCHAR NOT NULL CHECK (status IN ('PROVISIONAL', 'FINAL', 'RESTATED')),
    delivered      INTEGER NOT NULL,
    avg_hours      DOUBLE,
    revoked        INTEGER NOT NULL,          -- deliveries taken back by corrections
    packages       VARCHAR[] NOT NULL,        -- which deliveries were counted (explains diffs)
    watermark      TIMESTAMPTZ NOT NULL,
    publish_no     INTEGER NOT NULL,
    reason         VARCHAR NOT NULL,
    PRIMARY KEY (window_start, version)
);
CREATE TABLE IF NOT EXISTS publisher_state (
    id INTEGER PRIMARY KEY, watermark TIMESTAMPTZ, publish_no INTEGER NOT NULL
);
CREATE OR REPLACE VIEW latest_windows AS
SELECT * FROM window_versions
QUALIFY row_number() OVER (PARTITION BY window_start ORDER BY version DESC) = 1;
"""

# Pure function of the projection: what each day's numbers are RIGHT NOW.
WINDOW_SQL = """
WITH deliveries AS (
    SELECT CAST(delivered_at AS DATE) AS window_start, package_id, hours_to_deliver
    FROM delivery_facts WHERE delivered_at IS NOT NULL
), revoked AS (
    SELECT CAST(effective_time AS DATE) AS window_start, count(DISTINCT package_id) AS revoked
    FROM clean_versions WHERE event_type = 'PACKAGE_STATUS_CORRECTED' GROUP BY ALL
), d AS (
    SELECT window_start, count(*) AS delivered, round(avg(hours_to_deliver), 4) AS avg_hours,
           list(package_id ORDER BY package_id) AS packages
    FROM deliveries GROUP BY ALL
)
SELECT coalesce(d.window_start, r.window_start) AS window_start,
       coalesce(d.delivered, 0), d.avg_hours, coalesce(r.revoked, 0),
       coalesce(d.packages, []::VARCHAR[])
FROM d FULL JOIN revoked r USING (window_start)
ORDER BY 1
"""


@dataclass(frozen=True)
class WindowPolicy:
    bounded_delay: timedelta = timedelta(hours=1)       # normal out-of-orderness
    allowed_lateness: timedelta = timedelta(hours=12)   # how long a closed day stays open
    window: timedelta = timedelta(days=1)
    # After M12. "max": max(event_time) - delay (M9). "source_median": the MEDIAN over sources
    # (each location, plus one bucket for events without one) of each source's latest
    # event_time, minus delay. One runaway clock can't drag it forward; it takes most
    # sources. Cost: it trails "max", so days finalise later (measured in the skew demo).
    watermark_by: str = "max"

    def __post_init__(self):
        if self.watermark_by not in ("max", "source_median"):
            raise ValueError(f"watermark_by must be 'max' or 'source_median', not {self.watermark_by!r}")

    def is_final(self, window_start, watermark: datetime) -> bool:
        start = datetime(window_start.year, window_start.month, window_start.day, tzinfo=timezone.utc)
        return watermark >= start + self.window + self.allowed_lateness


@dataclass
class PublishReport:
    publish_no: int
    watermark: datetime | None
    new: list = field(default_factory=list)
    updated: list = field(default_factory=list)       # provisional numbers changed
    finalized: list = field(default_factory=list)     # became FINAL (maybe with a last change)
    restated: list = field(default_factory=list)      # (window, before, after, added, removed)

    @property
    def changed(self) -> bool:
        return bool(self.new or self.updated or self.finalized or self.restated)


class WindowPublisher:
    def __init__(self, path: str | Path, projector: Projector, policy: WindowPolicy = WindowPolicy()):
        self.path, self.proj, self.policy = Path(path), projector, policy
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(self.path))
        self.con.execute("SET TimeZone = 'UTC'")
        self.con.execute(PUB_SCHEMA)

    def watermark(self) -> datetime | None:
        """max(event_time) - bounded_delay, but never lower than the last one published.
        Only FACTS count: a CONFLICT_RESOLVED event is stamped when someone decided (maybe
        weeks later) and would otherwise finalise every open window at once."""
        facts = "FROM proj_versions WHERE event_type <> 'CONFLICT_RESOLVED'"
        if self.policy.watermark_by == "source_median":
            [(max_t,)] = self.proj.sql(f"SELECT quantile_disc(m, 0.5) FROM (SELECT max(event_time) AS m"
                                       f" {facts} GROUP BY coalesce(location, '(none)'))")
        else:
            [(max_t,)] = self.proj.sql(f"SELECT max(event_time) {facts}")
        prev = self.con.execute("SELECT watermark FROM publisher_state WHERE id = 1").fetchall()
        candidates = [w for w in ((max_t - self.policy.bounded_delay) if max_t else None,
                                  prev[0][0] if prev else None) if w is not None]
        return max(candidates) if candidates else None

    def compute(self) -> list[tuple]:
        return self.proj.sql(WINDOW_SQL)

    def publish(self) -> PublishReport:
        """Compare current numbers with the latest published version of each window and
        append versions where needed. One DuckDB transaction; re-running with no new data
        appends nothing."""
        wm = self.watermark()
        prev_no = self.con.execute("SELECT coalesce(max(publish_no), 0) FROM publisher_state").fetchall()[0][0]
        rep = PublishReport(prev_no + 1, wm)
        if wm is None:
            return rep
        latest = {r[0]: r for r in self.con.execute(
            "SELECT window_start, version, status, delivered, avg_hours, revoked, packages"
            " FROM latest_windows").fetchall()}
        rows = []
        current = {r[0]: r for r in self.compute()}
        for ws in latest.keys() - current.keys():          # a published day lost all its facts
            current[ws] = (ws, 0, None, 0, [])
        for ws, delivered, avg_h, revoked, pkgs in sorted(current.values()):
            final_now = self.policy.is_final(ws, wm)
            values = (delivered, avg_h, revoked, list(pkgs))
            old = latest.get(ws)
            if old is None:
                status, reason = ("FINAL" if final_now else "PROVISIONAL"), "first publication"
                rep.new.append(ws)
            else:
                _, ver, old_status, *old_vals = old
                changed = tuple(old_vals[:3]) != values[:3] or list(old_vals[3]) != values[3]
                if old_status == "PROVISIONAL":
                    if not changed and not final_now:
                        continue
                    status = "FINAL" if final_now else "PROVISIONAL"
                    reason = ("finalized" if final_now else "provisional update") + \
                             (f": {old_vals[0]} -> {delivered} delivered" if changed else "")
                    (rep.finalized if final_now else rep.updated).append(ws)
                else:                                     # FINAL or RESTATED: published as settled
                    if not changed:
                        continue
                    added = sorted(set(values[3]) - set(old_vals[3]))
                    removed = sorted(set(old_vals[3]) - set(values[3]))
                    status = "RESTATED"
                    reason = (f"late data after close: {old_vals[0]} -> {delivered} delivered"
                              f" (+{len(added)} -{len(removed)})")
                    if old_vals[1] != avg_h:               # same packages can still change the average
                        reason += f"; avg_hours {old_vals[1]} -> {avg_h}"
                    if old_vals[2] != revoked:
                        reason += f"; revoked {old_vals[2]} -> {revoked}"
                    rep.restated.append((ws, old_vals[0], delivered, added, removed))
            version = 1 if old is None else old[1] + 1
            rows.append((ws, version, status, delivered, avg_h, revoked, values[3], wm,
                         rep.publish_no, reason))
        self.con.execute("BEGIN")
        try:
            if rows:
                self.con.executemany("INSERT INTO window_versions VALUES (?,?,?,?,?,?,?,?,?,?)", rows)
            self.con.execute("INSERT OR REPLACE INTO publisher_state VALUES (1, ?, ?)",
                             [wm, rep.publish_no])
            self.con.execute("COMMIT")
        except BaseException:
            self.con.execute("ROLLBACK")
            raise
        return rep

    def sql(self, q: str, params=None):
        return self.con.execute(q, params or []).fetchall()

    def close(self) -> None:
        self.con.close()
