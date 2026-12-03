"""Milestone 12: the crash-test matrix. Real processes, real kills, real files.

Every earlier crash test raised an exception inside a running Python process. An exception
still runs `finally` blocks and leaves the interpreter alive. A real crash does not. Here a
CHILD process runs the pipeline and dies with os._exit(137) at a named point (no cleanup,
no flush, no rollback: the same as `kill -9`), or the parent sends it a real SIGKILL. Then
a fresh child restarts on the same files, and the PARENT checks the invariants.

Crash points (each is a moment between two durable steps of one micro-batch):

    after_intent           ledger PENDING is durable; nothing written to Iceberg yet
    inside_iceberg_commit  Parquet + manifests written, catalog pointer NOT swapped
    after_iceberg_commit   Iceberg committed; state.db does not know yet          (M7's case)
    mid_state_txn          inside the SQLite transaction that records seen ids + checkpoint
    after_state_commit     everything durable; dies before the next batch
    mid_bisection          a poison row splits the batch; dies after the first half commits
    sigkill                the parent kills the child at a random moment (polls progress)
    crash during recovery  after_iceberg_commit, then the restart dies inside recovery's
                           own SQLite transaction, then a third run finishes

Invariants checked after the final run (the guarantees in the README):

    I1  no event_id appears twice in the raw table           (effectively-once)
    I2  every outbox event is in the raw table or quarantined (no loss)
    I3  nothing is in the raw table that the outbox never had (no invention)
    I4  no PENDING ledger rows; checkpoint == last outbox seq (progress settled)
    I5  projection == the projection of a run that never crashed (convergence)
    and it reports orphan files (allowed: cleanup is maintenance's job, M11).

Run:  .venv/bin/python -m parcel_lakehouse.crashtest              (about a minute, stops itself)
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import timedelta
from pathlib import Path

CRASH_EXIT = 137
BUSY_EXIT = 75          # EX_TEMPFAIL: refused, another process holds the consumer (lease.py)
CONSUMER = "raw_ingest"
BATCH = 40
N_EVENTS = 600


# ====================================================================== child side
def _die() -> None:
    os._exit(CRASH_EXIT)           # no finally, no atexit, no flush: like kill -9


def _install_crash(point: str, at: int, catalog_cls) -> None:
    from parcel_lakehouse import lakehouse
    from parcel_lakehouse.state import StateStore

    if point == "after_intent":
        orig = StateStore.begin_batch

        def begin(self, consumer, batch_no, *a, **k):
            orig(self, consumer, batch_no, *a, **k)
            if batch_no == at:
                _die()
        StateStore.begin_batch = begin

    elif point in ("inside_iceberg_commit", "after_iceberg_commit"):
        orig_commit, n = catalog_cls.commit_table, [0]

        def commit(self, *a, **k):
            n[0] += 1
            if point == "inside_iceberg_commit" and n[0] == at:
                _die()                     # data + manifest files exist; pointer not swapped
            out = orig_commit(self, *a, **k)
            if point == "after_iceberg_commit" and n[0] == at:
                _die()
            return out
        catalog_cls.commit_table = commit

    elif point == "mid_state_txn":
        orig_set = StateStore._set_checkpoint

        def set_cp(c, consumer, watermark, batch_no, now):
            if batch_no == at:             # seen_events already inserted, txn still open
                _die()
            return orig_set(c, consumer, watermark, batch_no, now)
        StateStore._set_checkpoint = staticmethod(set_cp)

    elif point == "after_state_commit":
        orig_fin = StateStore.finish_batch

        def fin(self, consumer, batch_no, *a, **k):
            orig_fin(self, consumer, batch_no, *a, **k)
            if batch_no == at:
                _die()
        StateStore.finish_batch = fin

    elif point == "mid_bisection":
        orig_w = lakehouse.IcebergSink.write_batch

        def write(self, batch_no, events, part=""):
            orig_w(self, batch_no, events, part=part)
            if part:                       # the first half-batch that made it in
                _die()
        lakehouse.IcebergSink.write_batch = write

    elif point not in ("none", "sigkill"):
        raise SystemExit(f"unknown crash point {point!r}")


def child(root: Path, point: str, at: int, poison: str | None, delay: float = 0.0) -> None:
    from parcel_lakehouse import chaos, lakehouse
    from parcel_lakehouse.lease import ConsumerBusy
    from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
    from parcel_lakehouse.quarantine import SqliteQuarantine
    from parcel_lakehouse.resilience import FaultInjectingSink, RetryPolicy
    from parcel_lakehouse.state import StateStore

    logging.basicConfig(level=logging.CRITICAL)
    cat = lakehouse.open_catalog(root / "lake")
    table = lakehouse.get_or_create_raw_table(cat)
    sink = lakehouse.IcebergSink(table, run_id=CONSUMER)
    if poison:
        sink = FaultInjectingSink(sink, poison=lambda r: r["event_id"] == poison)
    _install_crash(point, at, type(cat))
    try:
        Pipeline(root / "op.db", sink, PipelineConfig(batch_size=BATCH, consumer_delay_s=delay),
                 chaos.ChaosConfig(p_conflict=0.0),      # conflicts invent new event_ids (M8)
                 quarantine=SqliteQuarantine(root / "state.db"),
                 retry=RetryPolicy(max_attempts=4, base_delay_s=0.01, max_delay_s=0.05),
                 state=StateStore(root / "state.db"), consumer=CONSUMER).run()
    except ConsumerBusy as e:
        print(f"refused: {e}", file=sys.stderr)
        sys.exit(BUSY_EXIT)


# ====================================================================== parent side
@dataclass
class Step:
    point: str = "none"
    at: int = 0
    kill_at_batch: int | None = None      # sigkill: kill once the ledger reaches this batch


@dataclass
class CaseResult:
    name: str
    exits: list = field(default_factory=list)
    after_crash: dict = field(default_factory=dict)     # what the first crash left behind
    recovered: list = field(default_factory=list)       # non-COMMITTED ledger statuses
    raw_rows: int = 0
    duplicates: int = 0
    missing: int = 0
    invented: int = 0
    pending: int = 0
    checkpoint_ok: bool = False
    projection_equal: bool | None = None
    orphans: int = 0
    seconds: float = 0.0

    @property
    def ok(self) -> bool:
        return (self.duplicates == self.missing == self.invented == self.pending == 0
                and self.checkpoint_ok and self.projection_equal is not False)


def make_source(path: Path, n_events: int = N_EVENTS, seed: int = 21) -> None:
    from parcel_lakehouse import generator, opdb
    c = opdb.connect(path)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=seed, n_packages=n_events // 4,
                                              max_events=n_events, p_late_delivery_report=0.05))
    c.close()


def _child_cmd(root: Path, step: Step, poison: str | None, delay: float = 0.0) -> list[str]:
    return [sys.executable, "-m", "parcel_lakehouse.crashtest", "child", "--root", str(root),
            "--point", step.point, "--at", str(step.at), "--poison", poison or "",
            "--delay", str(delay)]


def spawn(root: Path, step: Step = Step(), delay: float = 0.0) -> subprocess.Popen:
    """Start a child without waiting (fencing tests run two at once)."""
    return subprocess.Popen(_child_cmd(root, step, None, delay), env=_env(),
                            stdout=subprocess.DEVNULL, stderr=open(root / "child.err", "a"))


def wait_for_lease(root: Path, epoch: int = 1, batches: int = 1, timeout_s: float = 60) -> None:
    """Block until a child holds the lease at `epoch` and has started `batches` batches."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            c = sqlite3.connect(f"file:{root / 'state.db'}?mode=ro", uri=True, timeout=0.2)
            try:
                r = c.execute("SELECT epoch FROM consumer_leases WHERE consumer = ?", (CONSUMER,)).fetchone()
            finally:
                c.close()
            if r and r[0] == epoch and _ledger_max(root) >= batches:
                return
        except sqlite3.Error:
            pass
        time.sleep(0.01)
    raise TimeoutError(f"no lease at epoch {epoch} after {timeout_s}s")


def new_case(work: Path, source: Path, name: str) -> Path:
    root = work / name
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    shutil.copy(source, root / "op.db")
    return root


def _env() -> dict:
    src = str(Path(__file__).resolve().parents[1])
    return {**os.environ, "PYTHONPATH": src + os.pathsep + os.environ.get("PYTHONPATH", "")}


def _ledger_max(root: Path) -> int:
    try:
        c = sqlite3.connect(f"file:{root / 'state.db'}?mode=ro", uri=True, timeout=0.2)
        try:
            return c.execute("SELECT coalesce(max(batch_no), 0) FROM batch_ledger").fetchone()[0]
        finally:
            c.close()
    except sqlite3.Error:
        return 0


def _run_step(root: Path, step: Step, poison: str | None, rng: random.Random,
              timeout_s: float = 120) -> int:
    p = subprocess.Popen(_child_cmd(root, step, poison), env=_env(),
                         stdout=subprocess.DEVNULL, stderr=open(root / "child.err", "a"))
    if step.kill_at_batch is None:
        return p.wait(timeout=timeout_s)
    deadline = time.monotonic() + timeout_s
    while p.poll() is None and time.monotonic() < deadline:
        if _ledger_max(root) >= step.kill_at_batch:
            time.sleep(rng.uniform(0, 0.03))      # land somewhere inside the next batch
            p.send_signal(signal.SIGKILL)
            break
        time.sleep(0.005)
    return p.wait(timeout=timeout_s)


def _snapshot_state(root: Path) -> dict:
    c = sqlite3.connect(root / "state.db")
    try:
        cp = c.execute("SELECT last_outbox_seq FROM checkpoints WHERE consumer = ?",
                       (CONSUMER,)).fetchone()
        pend = c.execute("SELECT batch_id FROM batch_ledger WHERE status = 'PENDING'").fetchall()
    finally:
        c.close()
    from parcel_lakehouse import lakehouse, maintenance as mt
    t = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    rows = 0 if t.current_snapshot() is None else t.scan().to_arrow().num_rows
    return {"checkpoint": cp[0] if cp else 0, "pending": [r[0] for r in pend], "raw_rows": rows,
            "unreferenced_files": mt.remove_orphans(t, older_than=timedelta(0), dry_run=True).candidates}


def _projection_fp(root: Path) -> str:
    from parcel_lakehouse import lakehouse
    from parcel_lakehouse.projections import Projector
    t = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    p = Projector(root / "check.duckdb", t)
    try:
        p.rebuild()
        return p.fingerprint("current_status")
    finally:
        p.close()


def verify(root: Path, res: CaseResult, reference_fp: str | None) -> CaseResult:
    from parcel_lakehouse import lakehouse, maintenance as mt, opdb
    c = opdb.connect(root / "op.db")
    outbox = {e["event_id"] for e in opdb.iter_outbox_events(c)}
    last_seq = c.execute("SELECT max(outbox_seq) FROM outbox").fetchone()[0]
    c.close()
    s = sqlite3.connect(root / "state.db")
    quarantined = {r[0] for r in s.execute(
        "SELECT event_id FROM quarantine WHERE reason = 'SINK_REJECTED'") if r[0]}
    cp = s.execute("SELECT last_outbox_seq FROM checkpoints WHERE consumer = ?",
                   (CONSUMER,)).fetchone()
    statuses = s.execute("SELECT status, count(*) FROM batch_ledger GROUP BY status").fetchall()
    s.close()
    t = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    ids = Counter(t.scan(selected_fields=("event_id",)).to_arrow()["event_id"].to_pylist())
    res.raw_rows = sum(ids.values())
    res.duplicates = sum(n - 1 for n in ids.values() if n > 1)
    res.missing = len(outbox - set(ids) - quarantined)
    res.invented = len(set(ids) - outbox)
    res.pending = dict(statuses).get("PENDING", 0)
    res.recovered = sorted(f"{st}:{n}" for st, n in statuses if st != "COMMITTED")
    res.checkpoint_ok = bool(cp) and cp[0] == last_seq
    res.orphans = mt.remove_orphans(t, older_than=timedelta(0), dry_run=True).candidates
    if reference_fp is not None:
        res.projection_equal = _projection_fp(root) == reference_fp
    return res


def run_case(work: Path, source: Path, name: str, steps: list[Step], poison: str | None = None,
             reference_fp: str | None = None, seed: int = 0) -> CaseResult:
    root = work / name
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    shutil.copy(source, root / "op.db")
    res, rng, t0 = CaseResult(name), random.Random(seed), time.monotonic()
    for i, step in enumerate(steps):
        res.exits.append(_run_step(root, step, poison, rng))
        if i == 0 and len(steps) > 1:
            res.after_crash = _snapshot_state(root)
    res.seconds = round(time.monotonic() - t0, 2)
    return verify(root, res, reference_fp)


def matrix_cases(poison_id: str) -> list[tuple[str, list[Step], str | None, int]]:
    done = Step()
    cases = [(p, [Step(p, 3), done], None, 0) for p in
             ("after_intent", "inside_iceberg_commit", "after_iceberg_commit",
              "mid_state_txn", "after_state_commit")]
    cases.append(("mid_bisection", [Step("mid_bisection"), done], poison_id, 0))
    cases.append(("crash_during_recovery",
                  [Step("after_iceberg_commit", 3), Step("mid_state_txn", 3), done], None, 0))
    for k, b in enumerate((2, 5, 9)):
        cases.append((f"sigkill_after_b{b}", [Step("sigkill", kill_at_batch=b), done], None, k))
    return cases


def run_matrix(work: Path, parallel: int = 4) -> list[CaseResult]:
    """Two reference runs (no crash, with/without the poison row), then every case,
    `parallel` child processes at a time (bounded memory: about 150 MB each)."""
    work.mkdir(parents=True, exist_ok=True)
    source = work / "source.db"
    if not source.exists():
        make_source(source)
    from parcel_lakehouse import opdb
    c = opdb.connect(source)
    poison_id = c.execute("SELECT event_id FROM outbox ORDER BY outbox_seq LIMIT 1 OFFSET 100").fetchone()[0]
    c.close()
    with ThreadPoolExecutor(max_workers=parallel) as ex:
        refs = {pz: ex.submit(run_case, work, source, f"reference{'_poison' if pz else ''}",
                              [Step()], pz) for pz in (None, poison_id)}
        ref_fp = {pz: _projection_fp(work / f.result().name) for pz, f in refs.items()}
        futs = [ex.submit(run_case, work, source, name, steps, pz, ref_fp[pz], seed)
                for name, steps, pz, seed in matrix_cases(poison_id)]
        return [f.result() for f in futs]


def print_matrix(results: list[CaseResult]) -> None:
    print(f"{'case':<24}{'exits':<15}{'left behind by the crash':<44}{'settled as':<26}"
          f"{'dup':>4}{'miss':>5}{'inv':>4}{'proj':>6}{'orph':>5}  ok")
    for r in results:
        a = r.after_crash
        left = (f"cp={a.get('checkpoint')} pend={len(a.get('pending', []))} "
                f"rows={a.get('raw_rows')} unref={a.get('unreferenced_files')}") if a else "-"
        print(f"{r.name:<24}{str(r.exits):<15}{left:<44}{','.join(r.recovered) or '-':<26}"
              f"{r.duplicates:>4}{r.missing:>5}{r.invented:>4}{str(r.projection_equal)[:5]:>6}"
              f"{r.orphans:>5}  {'PASS' if r.ok else 'FAIL'}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd")
    ch = sub.add_parser("child")
    ch.add_argument("--root", type=Path, required=True)
    ch.add_argument("--point", default="none")
    ch.add_argument("--at", type=int, default=0)
    ch.add_argument("--poison", default="")
    ch.add_argument("--delay", type=float, default=0.0)
    ap.add_argument("--out", type=Path, default=Path("data/m12/crash"))
    ap.add_argument("--parallel", type=int, default=4)
    ap.add_argument("--json", type=Path, help="also write the results here")
    a = ap.parse_args()
    if a.cmd == "child":
        child(a.root, a.point, a.at, a.poison or None, a.delay)
        return
    shutil.rmtree(a.out, ignore_errors=True)
    t0 = time.monotonic()
    res = run_matrix(a.out, a.parallel)
    print_matrix(res)
    print(f"\n{sum(r.ok for r in res)}/{len(res)} cases pass, {time.monotonic() - t0:.0f}s")
    if a.json:
        a.json.write_text(json.dumps([asdict(r) | {"ok": r.ok} for r in res], indent=1, default=str))
    sys.exit(0 if all(r.ok for r in res) else 1)


if __name__ == "__main__":
    main()
