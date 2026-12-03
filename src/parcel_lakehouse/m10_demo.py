"""Milestone 10 demo: a v1 -> v2 producer upgrade, a rejected change, time travel, replay.

Run:  caffeinate -i .venv/bin/python -m parcel_lakehouse.m10_demo
Stops by itself. Files: data/m10/.
"""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

from pyiceberg.types import LongType

from parcel_lakehouse import chaos, contract, generator, lakehouse, opdb
from parcel_lakehouse.compatibility import (ContractRegistry, IncompatibleSchemaChange,
                                            add_optional_column, check_table_change)
from parcel_lakehouse.contract import FieldSpec
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.quarantine import SqliteQuarantine
from parcel_lakehouse.replay import compare_projections, compare_raw, replay_into
from parcel_lakehouse.state import StateStore

CUTOVER = datetime(2026, 11, 3, 12, 0, tzinfo=timezone.utc)


def hr(t):
    print(f"\n=== {t} ===")


def spec_with(**changes):
    spec = {et: dict(f) for et, f in contract.PAYLOAD_SPECS[2].items()}
    for et in spec:
        for name, fs in changes.items():
            if fs is None:
                spec[et].pop(name, None)
            else:
                spec[et][name] = fs
    return spec


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m10"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.CRITICAL)
    shutil.rmtree(a.out, ignore_errors=True)
    a.out.mkdir(parents=True)
    db = a.out / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(n_packages=400, max_events=2_000, v2_cutover=CUTOVER))
    c.close()

    hr("1) producers upgrade to contract v2 at 11-03 12:00 (rolling: old events stay v1)")
    s = sqlite3.connect(db)
    print("  ", s.execute("SELECT schema_version, count(*) FROM outbox GROUP BY 1").fetchall())
    eg = s.execute("SELECT payload FROM outbox WHERE payload LIKE '%weight%' LIMIT 1").fetchone()[0]
    print(f"   a v2 CREATED payload: {eg}")
    cut_seq = s.execute("SELECT min(outbox_seq) FROM outbox WHERE schema_version = 2").fetchone()[0]

    hr("2) the contract registry: which next versions would consumers accept?")
    reg = ContractRegistry.current()
    proposals = {
        "add optional 'signature_required'": spec_with(signature_required=FieldSpec(("str", "null"), required=False)),
        "weight_grams int -> string": spec_with(weight_grams=FieldSpec(("str",), required=False)),
        "add REQUIRED 'courier_id'": spec_with(courier_id=FieldSpec(("str",))),
        "drop 'location'": spec_with(location=None),
    }
    for label, spec in proposals.items():
        v = reg.propose(spec)
        print(f"   {label:<36} {'ACCEPT' if not v else 'REJECT: ' + v[0]}")

    hr("3) the raw Iceberg table evolves: v1 data, then add a column, then v2 data")
    catalog = lakehouse.open_catalog(a.out / "lake")
    table = lakehouse.get_or_create_raw_table(catalog)
    proj = Projector(a.out / "projections.duckdb", table)
    st = a.out / "state.db"
    q = SqliteQuarantine(a.out / "state.db")
    Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
             PipelineConfig(batch_size=200, max_outbox_seq=cut_seq - 1), quarantine=q,
             state=StateStore(st)).run()
    proj.apply_incremental()
    snap_before = table.current_snapshot()
    status_before = proj.sql("SELECT status, count(*) FROM current_status GROUP BY 1 ORDER BY 1")
    added = add_optional_column(table, "weight_grams", LongType(), "promoted from payload (contract v2)")
    print(f"   add_optional_column(weight_grams): {added}; schema ids now "
          f"{[sc.schema_id for sc in table.schemas().values()]}, "
          f"field id {table.schema().find_field('weight_grams').field_id}")
    Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), PipelineConfig(batch_size=200),
             quarantine=q, state=StateStore(st)).run()
    proj.apply_incremental()
    rows = table.scan(selected_fields=("schema_version", "weight_grams")).to_arrow().to_pylist()
    for sv in (1, 2):
        part = [r for r in rows if r["schema_version"] == sv]
        print(f"   schema_version {sv}: {len(part):>4} rows, weight filled in "
              f"{sum(r['weight_grams'] is not None for r in part)}")
    print(f"   quarantined by contract: {q.summary() and [(r['error_codes'], r['rows']) for r in q.summary()][:2]}")

    hr("4) incompatible changes are refused (by Iceberg, or by OUR policy where Iceberg allows them)")
    try:
        with table.update_schema() as u:
            u.update_column("package_id", LongType())
    except Exception as e:
        print(f"   Iceberg  : change package_id string -> long  -> {type(e).__name__}: {str(e)[:60]}")
    scratch = lakehouse.get_or_create_raw_table(catalog, "scratch.raw_events")
    with scratch.update_schema() as u:
        u.delete_column("payload")
    print(f"   Iceberg  : drop column 'payload' on a scratch table -> ACCEPTED "
          f"(schema id {scratch.schema().schema_id})")
    catalog.drop_table("scratch.raw_events")
    try:
        check_table_change("drop", "payload")
    except IncompatibleSchemaChange as e:
        print(f"   our policy: drop 'payload' -> REJECTED: {e.violations[0][:80]}")
    c = opdb.connect(db)
    opdb.record_status_change(c, "PKG-999001", "CREATED", schema_version=4)   # v3 exists since CONFLICT_RESOLVED
    c.close()
    m = Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"), PipelineConfig(),
                 quarantine=q, state=StateStore(st)).run()
    print(f"   a v4 event from a too-new producer: written {m.valid}, quarantined {m.quarantined_contract} "
          f"({[r['error_codes'] for r in q.rows('CONTRACT') if r['package_id'] == 'PKG-999001']})")

    hr("5) time travel: the table and the projection as they were before the upgrade")
    old = table.scan(snapshot_id=snap_before.snapshot_id).to_arrow()
    print(f"   snapshot {snap_before.snapshot_id}: {old.num_rows} rows, columns include weight_grams: "
          f"{'weight_grams' in old.column_names}, schema id {snap_before.schema_id}")
    asof = Projector(a.out / "asof.duckdb", table)
    asof.rebuild(snapshot_id=snap_before.snapshot_id)
    print(f"   current_status then (rebuilt now): {asof.sql('SELECT status, count(*) FROM current_status GROUP BY 1 ORDER BY 1') == status_before}"
          f"  <- identical to what the incremental projection said at that time")
    ts = snap_before.timestamp_ms
    print(f"   by time: snapshot_as_of_timestamp({ts}) -> {table.snapshot_as_of_timestamp(ts).snapshot_id}")
    asof.close()

    hr("6) replay the whole outbox into a SEPARATE table and compare with the incremental line")
    main_snap = table.refresh().current_snapshot().snapshot_id
    t0 = time.perf_counter()
    rt, rm = replay_into(db, catalog, "parcel_replay.raw_events", a.out / "replay_state.db")
    rp = Projector(a.out / "replay_projections.duckdb", rt)
    rp.apply_incremental()
    print(f"   replay: {rm.valid} rows in {len(rt.snapshots())} snapshots, {time.perf_counter() - t0:.2f}s"
          f" (main table snapshot unchanged: {table.refresh().current_snapshot().snapshot_id == main_snap})")
    d = compare_raw(table, rt, db)
    print(f"   raw, per source event: equal {d.equal}/{d.source_events}, differs {d.content_differs}, "
          f"missing {d.missing_in}, duplicated {d.duplicated_in}")
    in_lake = {r for t in (table, rt) for r in t.scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist()}
    for eid, pkg, sv in sqlite3.connect(db).execute("SELECT event_id, package_id, schema_version FROM outbox"):
        if eid not in in_lake:
            print(f"     missing from both: {pkg} schema_version {sv} -> quarantined in both lines (expected)")
    print(f"   rows NOT in the source (transport-invented conflicts): {d.not_in_source}")
    cmp = compare_projections(proj, rp)
    truth = dict(sqlite3.connect(db).execute("SELECT package_id, status FROM packages"))
    print(f"   projections equal: { {k: v for k, v in cmp.items() if k != 'status_differs'} }")
    for pkg, ms, rs in cmp["status_differs"]:
        print(f"     {pkg}: main {ms:<9} replay {rs:<10} source of truth {truth.get(pkg)}")
    ok = all(s_ == truth[p] for p, s_ in rp.sql("SELECT package_id, status FROM current_status"))
    print(f"   replay equals the source of truth for every package: {ok}")
    proj.close()
    rp.close()


if __name__ == "__main__":
    main()
