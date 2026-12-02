"""Milestone 4: raw events in a real Apache Iceberg table (PyIceberg + local SQLite catalog).

Layout on disk (everything under one `root` folder):

    root/catalog.db                      <- SQLite catalog: table name -> CURRENT metadata file
    root/warehouse/parcel/raw_events/
        metadata/00007-<uuid>.metadata.json   <- schema, partition spec, list of snapshots
        metadata/snap-<id>-....avro           <- manifest list (one per snapshot)
        metadata/<uuid>-m0.avro               <- manifest: which data files, with column stats
        data/event_day=2026-11-03/*.parquet   <- the actual rows

A COMMIT = write new data + metadata files (invisible), then atomically swap the
catalog's pointer from the old metadata file to the new one.  Readers follow the
pointer, so they see the whole commit or none of it.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import DayTransform
from pyiceberg.types import IntegerType, LongType, NestedField, StringType, TimestamptzType

NAMESPACE = "parcel"
RAW_TABLE = f"{NAMESPACE}.raw_events"

RAW_SCHEMA = Schema(
    NestedField(1, "event_id", StringType(), required=True),
    NestedField(2, "package_id", StringType(), required=True),
    NestedField(3, "entity_version", LongType(), required=True),
    NestedField(4, "event_time", TimestamptzType(), required=True),
    NestedField(5, "ingestion_time", TimestamptzType(), required=True),
    NestedField(6, "event_type", StringType(), required=True),
    NestedField(7, "schema_version", IntegerType(), required=True),
    NestedField(8, "payload", StringType(), required=True),   # canonical JSON text (raw layer)
    NestedField(9, "batch_id", StringType(), required=True),  # lineage: which micro-batch wrote it
)

# Hidden partitioning: Iceberg derives the day from event_time; queries filtering on
# event_time skip whole days without anyone needing to know the folder layout.
RAW_SPEC = PartitionSpec(
    PartitionField(source_id=4, field_id=1000, transform=DayTransform(), name="event_day")
)

TABLE_PROPERTIES = {
    # Keep metadata disk use bounded: every commit writes a new metadata.json that
    # lists ALL snapshots, so old ones would pile up forever otherwise.
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "10",
}


def open_catalog(root: str | Path) -> Catalog:
    root = Path(root).resolve()
    (root / "warehouse").mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "local",
        uri=f"sqlite:///{root / 'catalog.db'}",
        warehouse=f"file://{root / 'warehouse'}",
    )


def get_or_create_raw_table(catalog: Catalog, name: str = RAW_TABLE) -> Table:
    namespace = name.split(".")[0]
    try:
        catalog.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass
    try:
        return catalog.load_table(name)
    except NoSuchTableError:
        return catalog.create_table(name, schema=RAW_SCHEMA, partition_spec=RAW_SPEC,
                                    properties=TABLE_PROPERTIES)


def to_arrow(events: list[dict], batch_id: str, table: Table) -> pa.Table:
    """Contract dicts (+ ingestion_time) -> Arrow table matching the Iceberg schema exactly."""
    ts = lambda s: datetime.fromisoformat(s)  # noqa: E731 — aware UTC datetimes
    cols = {
        "event_id": [e["event_id"] for e in events],
        "package_id": [e["package_id"] for e in events],
        "entity_version": [e["entity_version"] for e in events],
        "event_time": [ts(e["event_time"]) for e in events],
        "ingestion_time": [ts(e["ingestion_time"]) for e in events],
        "event_type": [e["event_type"] for e in events],
        "schema_version": [e["schema_version"] for e in events],
        "payload": [json.dumps(e["payload"], sort_keys=True, separators=(",", ":")) for e in events],
        "batch_id": [batch_id] * len(events),
    }
    # M10: columns added later (schema evolution) are filled from PROMOTED if we know how,
    # else NULL. A REQUIRED column we can't fill is a bug: refuse rather than guess.
    for f in table.schema().fields:
        if f.name in cols:
            continue
        if f.name in PROMOTED:
            cols[f.name] = [PROMOTED[f.name](e) for e in events]
        elif not f.required:
            cols[f.name] = [None] * len(events)
        else:
            raise ValueError(f"table has required column {f.name!r} the sink cannot fill")
    return pa.Table.from_pydict(cols, schema=table.schema().as_arrow())


# Payload attributes "promoted" to real columns (M10): queryable with column statistics
# and file pruning. The payload JSON keeps the value too: projections read the payload,
# so they work the same before and after the column existed.
PROMOTED = {"weight_grams": lambda e: e["payload"].get("weight_grams")}


class IcebergSink:
    """Pipeline sink: ONE Iceberg commit (snapshot) per non-empty micro-batch.

    batch_id is stored twice: in every row, and in the snapshot summary
    (snapshot_properties).  M7 uses the snapshot copy as commit evidence.
    M7: batch_id = f"{run_id}-b{batch_no:06d}{part}". With run_id = the consumer name and
    batch numbers that are never reused (state.next_batch_no), it identifies one batch
    forever, so "did batch X land?" has a definite answer: committed_event_ids().
    """

    def __init__(self, table: Table, run_id: str | None = None):
        self.table = table
        self.run_id = run_id or uuid.uuid4().hex[:8]
        self.commits = 0
        self.skipped_empty = 0

    def batch_id_for(self, batch_no: int, part: str = "") -> str:
        return f"{self.run_id}-b{batch_no:06d}{part}"

    def committed_event_ids(self, batch_id: str, include_parts: bool = True) -> set[str]:
        """COMMIT EVIDENCE: which event_ids are in the table under this batch_id?
        Reads the latest committed table state (refresh), so it also sees commits this
        process doesn't know finished. Uses the batch_id COLUMN, not snapshot summaries,
        so it still works after old snapshots are expired (M11). Manifest min/max stats on
        batch_id let Iceberg skip most files: batch ids increase over time."""
        from pyiceberg.expressions import EqualTo, Or, StartsWith
        t = self.table.refresh()
        if t.current_snapshot() is None:
            return set()
        f = EqualTo("batch_id", batch_id)
        if include_parts:
            f = Or(f, StartsWith("batch_id", batch_id + "."))
        return set(t.scan(row_filter=f, selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist())

    def evidence_snapshots(self, batch_id: str) -> list[int]:
        """Human-readable index for operators: snapshots whose summary names this batch."""
        return [s.snapshot_id for s in self.table.refresh().snapshots()
                if (s.summary.additional_properties.get("pel.batch_id") or "").split(".")[0] == batch_id]

    def write_batch(self, batch_no: int, events: list[dict], part: str = "") -> None:
        if not events:                # all rejected: an empty commit would only add metadata
            self.skipped_empty += 1
            return
        batch_id = self.batch_id_for(batch_no, part)
        self.table.refresh()          # pick up schema changes made by anyone else (M10)
        self.table.append(
            to_arrow(events, batch_id, self.table),
            snapshot_properties={"pel.batch_id": batch_id, "pel.rows": str(len(events))},
        )
        self.commits += 1


# ---------------------------------------------------------------- inspection helpers
def snapshot_rows(table: Table) -> list[dict]:
    out = []
    for s in table.snapshots():
        p = s.summary.additional_properties
        out.append({"snapshot_id": s.snapshot_id, "parent_id": s.parent_snapshot_id,
                    "batch_id": p.get("pel.batch_id"), "added": int(p.get("added-records", 0)),
                    "total": int(p.get("total-records", 0)),
                    "files_added": int(p.get("added-data-files", 0))})
    return out


def files_on_disk(table: Table) -> dict[str, int]:
    base = Path(table.location().removeprefix("file://"))
    return {
        "data_parquet": sum(1 for _ in (base / "data").rglob("*.parquet")),
        "metadata_json": sum(1 for _ in (base / "metadata").glob("*.metadata.json")),
        "manifest_lists": sum(1 for _ in (base / "metadata").glob("snap-*.avro")),
        "manifests": sum(1 for _ in (base / "metadata").glob("*-m*.avro")),
    }


def write_parquet_dir_batch(directory: Path, events: list[dict], batch_id: str,
                            table: Table, crash_after_files: int | None = None) -> None:
    """The NAIVE alternative for comparison: a plain folder of Parquet files.
    One file per event day, written one after another. No commit, no snapshot."""
    import pyarrow.parquet as pq
    arrow = to_arrow(events, batch_id, table)
    days = sorted({e["event_time"][:10] for e in events})
    for i, day in enumerate(days):
        if crash_after_files is not None and i == crash_after_files:
            raise RuntimeError(f"simulated crash after {i} of {len(days)} files")
        mask = pa.array([e["event_time"][:10] == day for e in events])
        out = directory / f"event_day={day}"
        out.mkdir(parents=True, exist_ok=True)
        pq.write_table(arrow.filter(mask), out / f"{batch_id}.parquet")
