"""Milestone 10: replay the source log into a SEPARATE target and compare.

Why replay: after a bug fix, a schema change, or a doubt about the incremental path,
you rebuild from the durable log (here the outbox) into a NEW table (blue/green), compare
it with what the incremental pipeline produced, and only then switch readers over.
Nothing in the live table is touched while you compare.

Comparison is by meaning, not by bytes:
  * raw: per SOURCE event_id, the contract fields must match (ingestion_time and batch_id
    are allowed to differ: they describe the delivery, not the event). Rows that are not
    in the source at all (transport-invented conflict copies) are reported separately.
  * projections: fingerprints per view; differing packages are listed with both statuses.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path

from pyiceberg.types import LongType

from parcel_lakehouse import chaos, lakehouse
from parcel_lakehouse.compatibility import add_optional_column
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore

FIELDS = ("event_id", "package_id", "entity_version", "event_time", "event_type",
          "schema_version", "payload")


def replay_into(op_db: Path, catalog, target: str, state_path: Path,
                ccfg: chaos.ChaosConfig = chaos.ChaosConfig(p_duplicate=0, p_late=0,
                                                            p_malformed=0, p_conflict=0),
                batch_size: int = 500):
    """Full re-ingestion from outbox seq 0 into `target`, created with the LATEST schema."""
    table = lakehouse.get_or_create_raw_table(catalog, target)
    add_optional_column(table, "weight_grams", LongType(), "promoted from payload (contract v2)")
    m = Pipeline(op_db, lakehouse.IcebergSink(table, run_id="replay"),
                 PipelineConfig(batch_size=batch_size), ccfg,
                 retry=RetryPolicy(max_attempts=3, base_delay_s=0.01), state=StateStore(state_path),
                 consumer=f"replay:{target}").run()
    return table, m


def _rows(table) -> dict[str, list[tuple]]:
    t = table.refresh().scan(selected_fields=FIELDS).to_arrow().to_pylist()
    out: dict[str, list[tuple]] = {}
    for r in t:
        r["event_time"] = r["event_time"].isoformat(timespec="milliseconds")
        r["payload"] = json.dumps(json.loads(r["payload"]), sort_keys=True)
        out.setdefault(r["event_id"], []).append(tuple(r[f] for f in FIELDS))
    return out


@dataclass
class RawDiff:
    source_events: int
    equal: int = 0
    missing_in: dict = field(default_factory=lambda: {"main": 0, "replay": 0})
    content_differs: int = 0
    duplicated_in: dict = field(default_factory=lambda: {"main": 0, "replay": 0})
    not_in_source: dict = field(default_factory=lambda: {"main": 0, "replay": 0})

    @property
    def identical_for_source(self) -> bool:
        return (self.equal == self.source_events and not self.content_differs
                and not any(self.missing_in.values()) and not any(self.duplicated_in.values()))


def compare_raw(main, replay, op_db: Path) -> RawDiff:
    src = {r[0] for r in sqlite3.connect(op_db).execute("SELECT event_id FROM outbox")}
    a, b = _rows(main), _rows(replay)
    d = RawDiff(len(src))
    for eid in src:
        ra, rb = a.get(eid, []), b.get(eid, [])
        d.missing_in["main"] += not ra
        d.missing_in["replay"] += not rb
        d.duplicated_in["main"] += len(ra) > 1
        d.duplicated_in["replay"] += len(rb) > 1
        if ra and rb:
            if ra[0] == rb[0]:
                d.equal += 1
            else:
                d.content_differs += 1
    d.not_in_source["main"] = sum(len(v) for k, v in a.items() if k not in src)
    d.not_in_source["replay"] = sum(len(v) for k, v in b.items() if k not in src)
    return d


def compare_projections(main: Projector, replay: Projector,
                        views=("current_status", "delivery_facts", "delivery_metrics")) -> dict:
    out = {v: main.fingerprint(v) == replay.fingerprint(v) for v in views}
    a = dict(main.sql("SELECT package_id, status FROM current_status"))
    b = dict(replay.sql("SELECT package_id, status FROM current_status"))
    out["status_differs"] = sorted((p, a.get(p), b.get(p)) for p in a.keys() | b.keys()
                                   if a.get(p) != b.get(p))
    return out
