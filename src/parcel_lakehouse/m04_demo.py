"""Milestone 4 demo: pipeline -> real Iceberg table, then look inside it.

Run:  .venv/bin/python -m parcel_lakehouse.m04_demo
Creates data/m04/ from scratch, runs a bounded pipeline into Iceberg, inspects the
catalog / metadata / snapshots, time-travels, simulates a crash mid-commit, and
contrasts with a plain folder of Parquet files.  Stops by itself.
"""

from __future__ import annotations

import argparse
import itertools
import json
import shutil
import sqlite3
from pathlib import Path

import pyarrow.dataset as ds

from parcel_lakehouse import generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig


def hr(t):
    print(f"\n=== {t} ===")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m04"))
    ap.add_argument("--max-events", type=int, default=2_000)
    a = ap.parse_args()
    shutil.rmtree(a.out, ignore_errors=True)
    a.out.mkdir(parents=True)
    db = a.out / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(n_packages=400, max_events=a.max_events))

    # 1) pipeline into Iceberg ---------------------------------------------------
    catalog = lakehouse.open_catalog(a.out / "lake")
    table = lakehouse.get_or_create_raw_table(catalog)
    sink = lakehouse.IcebergSink(table, run_id="demo0001")
    m = Pipeline(db, sink, PipelineConfig(batch_size=200)).run()
    hr("1) bounded pipeline -> Iceberg")
    print(f"  deliveries {m.deliveries_consumed}  valid {m.valid}  rejected {m.rejected}")
    print(f"  micro-batches {m.batches}  Iceberg commits {sink.commits}  wall {m.seconds:.2f}s"
          f"  ({m.valid / m.seconds:,.0f} rows/s incl. commits)")

    # 2) what a commit left behind ----------------------------------------------
    hr("2) the catalog: one row = a pointer to the CURRENT metadata file")
    cat = sqlite3.connect(a.out / "lake" / "catalog.db")
    for row in cat.execute("SELECT table_namespace, table_name, metadata_location,"
                           " previous_metadata_location FROM iceberg_tables"):
        print(f"  {row[0]}.{row[1]}\n    current : ...{row[2][-60:]}\n    previous: ...{row[3][-60:]}")
    print("  files on disk:", lakehouse.files_on_disk(table))
    meta = json.loads(Path(table.metadata_location.removeprefix("file://")).read_text())
    print(f"  metadata.json: format-version={meta['format-version']}  "
          f"snapshots listed={len(meta['snapshots'])}  current-snapshot-id={meta['current-snapshot-id']}")
    print(f"  partition spec: {meta['partition-specs'][0]['fields']}")

    hr("3) snapshot history (one per commit)")
    snaps = lakehouse.snapshot_rows(table)
    for s in itertools.chain(snaps[:3], [None], snaps[-2:]):
        print("  ..." if s is None else
              f"  {s['snapshot_id']:>20}  batch={s['batch_id']}  +{s['added']:>3} rows"
              f"  files+{s['files_added']}  total={s['total']}")

    # 3) query with DuckDB --------------------------------------------------------
    hr("4) DuckDB over the current snapshot")
    con = table.scan().to_duckdb(table_name="raw")
    print("  rows:", con.execute("SELECT count(*) FROM raw").fetchall()[0][0],
          "| distinct event_id:", con.execute("SELECT count(DISTINCT event_id) FROM raw").fetchall()[0][0],
          "| distinct (package,version):",
          con.execute("SELECT count(*) FROM (SELECT DISTINCT package_id, entity_version FROM raw)").fetchall()[0][0])
    print(con.sql("""SELECT strftime(event_time, '%Y-%m-%d') AS event_day, count(*) AS rows,
                            count(*) FILTER (WHERE event_type='PACKAGE_STATUS_CORRECTED') AS corrections
                     FROM raw GROUP BY 1 ORDER BY 1"""))

    # 4) time travel ---------------------------------------------------------------
    hr("5) time travel: same table, older snapshots")
    for s in (snaps[0], snaps[len(snaps) // 2], snaps[-1]):
        n = table.scan(snapshot_id=s["snapshot_id"]).to_arrow().num_rows
        print(f"  snapshot {s['snapshot_id']} ({s['batch_id']}): {n} rows")

    # 5) crash in the middle of a commit -------------------------------------------
    hr("6) crash AFTER data files are written, BEFORE the catalog pointer moves")
    extra = [dict(e, ingestion_time=opdb.utc_now_iso())
             for e in itertools.islice(opdb.iter_outbox_events(c), 300)]
    before_files = lakehouse.files_on_disk(table)["data_parquet"]
    before_snap = table.current_snapshot().snapshot_id
    real_commit = table.catalog.commit_table

    def die(*_a, **_k):
        raise RuntimeError("simulated crash before catalog commit")

    table.catalog.commit_table = die
    try:
        sink.write_batch(999, extra)
    except RuntimeError as e:
        print("  ", e)
    table.catalog.commit_table = real_commit
    fresh = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(a.out / "lake"))
    print(f"  parquet files on disk {before_files} -> {lakehouse.files_on_disk(fresh)['data_parquet']}"
          f"  (orphans: written, never referenced)")
    print(f"  current snapshot unchanged: {fresh.current_snapshot().snapshot_id == before_snap};"
          f" rows still {fresh.scan().to_arrow().num_rows}")

    # 6) the naive alternative -------------------------------------------------------
    hr("7) same crash with a plain folder of Parquet files")
    pdir = a.out / "plain_parquet"
    try:
        lakehouse.write_parquet_dir_batch(pdir, extra, "naive-b1", table, crash_after_files=1)
    except RuntimeError as e:
        print("  ", e)
    seen = ds.dataset(pdir, format="parquet", partitioning="hive").count_rows()
    print(f"  a reader of the folder now sees {seen} of {len(extra)} rows of a batch that 'failed'")
    print("  and there is no history to go back to: no snapshots, no previous version.")
    c.close()


if __name__ == "__main__":
    main()
