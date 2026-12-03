"""Milestone 12: measured benchmarks. Every number in docs/benchmarks.md comes from here.

    1. outbox commits/s under four durability settings (the price of each guarantee)
    2. end-to-end throughput into Iceberg at the 10,000-event cap, by batch size,
       each in its own process so peak RSS belongs to that run alone
    3. projection: incremental apply vs full rebuild; commit-evidence lookup cost

Run:  caffeinate -i -s .venv/bin/python -m parcel_lakehouse.bench      (~2-3 min, stops itself)
Use AC power: on battery, macOS can sleep the process (see failure diary, M11).
"""

from __future__ import annotations

import argparse
import json
import platform
import resource
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

N_OUTBOX = 1_000
REPEATS = 3

DURABILITY = {   # name -> pragmas applied after opdb.connect() (which sets WAL + FULL)
    "synchronous=OFF": ["PRAGMA synchronous = OFF"],
    "synchronous=NORMAL": ["PRAGMA synchronous = NORMAL"],
    "synchronous=FULL (project default)": [],
    "FULL + fullfsync=ON": ["PRAGMA fullfsync = ON", "PRAGMA checkpoint_fullfsync = ON"],
}
GUARANTEE = {
    "synchronous=OFF": "app crash safe; OS crash / power loss can corrupt or lose commits",
    "synchronous=NORMAL": "WAL: no corruption; power loss can lose the last commits",
    "synchronous=FULL (project default)": "fsync per commit; on macOS fsync does not flush the drive cache",
    "FULL + fullfsync=ON": "F_FULLFSYNC: data reaches stable storage (survives power loss)",
}


def machine() -> dict:
    import duckdb
    import pyarrow
    import pyiceberg
    import sqlite3

    def sysctl(k):
        try:
            return subprocess.run(["sysctl", "-n", k], capture_output=True, text=True).stdout.strip()
        except OSError:
            return "?"
    return {"cpu": sysctl("machdep.cpu.brand_string"),
            "ram_gb": round(int(sysctl("hw.memsize") or 0) / 2**30),
            "os": platform.platform(), "python": platform.python_version(),
            "sqlite": sqlite3.sqlite_version, "pyiceberg": pyiceberg.__version__,
            "pyarrow": pyarrow.__version__, "duckdb": duckdb.__version__}


def bench_outbox(work: Path) -> list[dict]:
    from parcel_lakehouse import opdb
    out = []
    for name, pragmas in DURABILITY.items():
        rates = []
        for rep in range(REPEATS):
            p = work / f"outbox_{rep}.db"
            for f in work.glob(f"outbox_{rep}.db*"):
                f.unlink()
            c = opdb.connect(p)
            for s in pragmas:
                c.execute(s)
            opdb.init_schema(c)
            t0 = time.perf_counter()
            for i in range(N_OUTBOX):
                opdb.record_status_change(c, f"PKG-B{i:06d}", "CREATED",
                                          event_time="2026-11-02T10:00:00.000+00:00")
            rates.append(N_OUTBOX / (time.perf_counter() - t0))
            c.close()
        out.append({"setting": name, "commits_per_s_median": round(statistics.median(rates)),
                    "min": round(min(rates)), "max": round(max(rates)),
                    "ms_per_commit": round(1000 / statistics.median(rates), 3),
                    "guarantee": GUARANTEE[name]})
        print(f"  {name:<36}{out[-1]['commits_per_s_median']:>8}/s  ({out[-1]['ms_per_commit']} ms)")
    return out


def pipeline_child(root: Path, batch: int) -> None:
    """One 10k-event run in a fresh process; prints one JSON line."""
    import logging

    from parcel_lakehouse import chaos, lakehouse
    from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
    from parcel_lakehouse.quarantine import SqliteQuarantine
    from parcel_lakehouse.state import StateStore
    logging.basicConfig(level=logging.CRITICAL)
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    t0 = time.perf_counter()
    m = Pipeline(root / "op.db", lakehouse.IcebergSink(table, run_id="raw_ingest"),
                 PipelineConfig(batch_size=batch), chaos.ChaosConfig(),
                 quarantine=SqliteQuarantine(root / "state.db"),
                 state=StateStore(root / "state.db")).run()
    wall = time.perf_counter() - t0
    t = table.refresh()
    rep = m.report()
    print(json.dumps({"batch_size": batch, "wall_s": round(wall, 2),
                      "deliveries_per_s": round(rep["deliveries_consumed"] / wall),
                      "rows_written": rep["rows_written"], "snapshots": len(t.snapshots()),
                      "data_files": t.inspect.files().num_rows,
                      "sink_commit_p95_s": rep["sink_commit_p95_s"],
                      "e2e_latency_p95_s": rep["e2e_latency_p95_s"],
                      "peak_rss_mb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 2**20)}))


def bench_pipeline(work: Path, source: Path, batches=(100, 500, 2000)) -> list[dict]:
    out = []
    for b in batches:
        root = work / f"pipe_{b}"
        shutil.rmtree(root, ignore_errors=True)
        root.mkdir(parents=True)
        shutil.copy(source, root / "op.db")
        r = subprocess.run([sys.executable, "-m", "parcel_lakehouse.bench", "pipeline-child",
                            "--root", str(root), "--batch", str(b)],
                           capture_output=True, text=True, check=True)
        out.append(json.loads(r.stdout.strip().splitlines()[-1]))
        print("  ", out[-1])
    return out


def bench_reads(root: Path) -> dict:
    """On the batch_size=100 lake: incremental apply of one new batch vs full rebuild,
    and the commit-evidence query recovery runs at startup."""
    from parcel_lakehouse import lakehouse, opdb
    from parcel_lakehouse.projections import Projector
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    sink = lakehouse.IcebergSink(table, run_id="raw_ingest")
    p = Projector(root / "proj.duckdb", table)
    t0 = time.perf_counter()
    p.rebuild()
    rebuild_s = time.perf_counter() - t0
    c = opdb.connect(root / "op.db")
    ev = next(opdb.iter_outbox_events(c))
    c.close()
    one = dict(ev, event_id="bench-extra-0001", entity_version=9_999,
               ingestion_time=opdb.utc_now_iso())
    sink.write_batch(99_999, [one])
    t0 = time.perf_counter()
    p.apply_incremental()
    incr_s = time.perf_counter() - t0
    evid = []
    for _ in range(REPEATS):
        t0 = time.perf_counter()
        sink.committed_event_ids("raw_ingest-b000050")
        evid.append(time.perf_counter() - t0)
    p.close()
    out = {"rows": table.refresh().scan().to_arrow().num_rows, "rebuild_s": round(rebuild_s, 3),
           "incremental_one_batch_s": round(incr_s, 3),
           "evidence_lookup_s_median": round(statistics.median(evid), 3)}
    print("  ", out)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd")
    ch = sub.add_parser("pipeline-child")
    ch.add_argument("--root", type=Path, required=True)
    ch.add_argument("--batch", type=int, required=True)
    ap.add_argument("--out", type=Path, default=Path("data/m12/bench"))
    a = ap.parse_args()
    if a.cmd == "pipeline-child":
        pipeline_child(a.root, a.batch)
        return
    from parcel_lakehouse import crashtest, generator, opdb
    shutil.rmtree(a.out, ignore_errors=True)
    a.out.mkdir(parents=True)
    res = {"machine": machine()}
    print(res["machine"])
    print("1) outbox commits (one status change = one transaction)")
    res["outbox"] = bench_outbox(a.out)
    print("2) end-to-end, 10,000 events into Iceberg")
    src = a.out / "source.db"
    c = opdb.connect(src)
    opdb.init_schema(c)
    t0 = time.perf_counter()
    generator.generate(c, generator.GenConfig(n_packages=2_000, max_events=10_000,
                                              p_late_delivery_report=0.05))
    res["generate_10k_s"] = round(time.perf_counter() - t0, 2)
    c.close()
    res["pipeline"] = bench_pipeline(a.out, src)
    print("3) reads")
    res["reads"] = bench_reads(a.out / "pipe_100")
    print("4) crash matrix")
    t0 = time.perf_counter()
    cm = crashtest.run_matrix(a.out / "crash")
    res["crash_matrix"] = {"cases": len(cm), "passed": sum(r.ok for r in cm),
                           "seconds": round(time.perf_counter() - t0, 1)}
    print("  ", res["crash_matrix"])
    (a.out / "results.json").write_text(json.dumps(res, indent=1))
    print(f"wrote {a.out / 'results.json'}")


if __name__ == "__main__":
    main()
