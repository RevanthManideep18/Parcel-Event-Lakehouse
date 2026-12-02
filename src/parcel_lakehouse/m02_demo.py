"""Milestone 2 demo: seeded generator -> outbox -> chaotic delivery -> contract check.

Run:  .venv/bin/python -m parcel_lakehouse.m02_demo [--packages 300 --max-events 2000]
Writes data/m02/run_a/ and data/m02/run_b/ (same seeds) and checks they are byte-identical.
Stops by itself.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import time
from collections import Counter
from pathlib import Path

from parcel_lakehouse import chaos, contract, generator, opdb


def _fresh_db(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        Path(f"{path}{suffix}").unlink(missing_ok=True)
    conn = opdb.connect(path)
    opdb.init_schema(conn)
    return conn


def run_once(out: Path, gcfg: generator.GenConfig, ccfg: chaos.ChaosConfig) -> dict:
    conn = _fresh_db(out / "op.db")
    t0 = time.perf_counter()
    gstats = generator.generate(conn, gcfg)
    gen_s = time.perf_counter() - t0

    deliveries_path = out / "deliveries.jsonl"   # what the consumer will receive (raw)
    truth_path = out / "deliveries.truth.jsonl"  # ground-truth labels, for tests only
    chaos_counts, error_counts = Counter(), Counter()
    valid = invalid = 0
    max_seen_version: dict[str, int] = {}
    out_of_order = 0
    with deliveries_path.open("w") as f_raw, truth_path.open("w") as f_truth:
        for d in chaos.deliver(opdb.iter_outbox_events(conn), ccfg):
            f_raw.write(d.raw + "\n")
            f_truth.write(json.dumps({"chaos": d.chaos, "source_seq": d.source_seq}) + "\n")
            chaos_counts[d.chaos] += 1
            ev, errs = contract.validate(d.raw)
            if ev is None:
                invalid += 1
                error_counts.update(errs)
                continue
            valid += 1
            prev = max_seen_version.get(ev.package_id, 0)
            if ev.entity_version < prev:
                out_of_order += 1          # arrived after a newer version of the same package
            max_seen_version[ev.package_id] = max(prev, ev.entity_version)

    types = Counter(r[0] for r in conn.execute("SELECT event_type FROM outbox"))
    statuses = Counter(r[0] for r in conn.execute("SELECT status FROM packages"))
    conn.close()
    return {
        "generated_events": gstats["events"],
        "generate_seconds": round(gen_s, 2),
        "event_types": dict(types),
        "current_status": dict(sorted(statuses.items())),
        "deliveries": sum(chaos_counts.values()),
        "chaos_labels": dict(sorted(chaos_counts.items())),
        "valid": valid,
        "invalid": invalid,
        "validation_errors": dict(sorted(error_counts.items())),
        "out_of_order_valid_deliveries": out_of_order,
        "sha256": hashlib.sha256(deliveries_path.read_bytes()).hexdigest()[:16],
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, default=Path("data/m02"))
    ap.add_argument("--packages", type=int, default=300)
    ap.add_argument("--max-events", type=int, default=2_000)
    a = ap.parse_args()
    gcfg = generator.GenConfig(n_packages=a.packages, max_events=a.max_events)
    ccfg = chaos.ChaosConfig()

    ra = run_once(a.out / "run_a", gcfg, ccfg)
    rb = run_once(a.out / "run_b", gcfg, ccfg)
    for k, v in ra.items():
        print(f"{k:32} {v}")
    print(f"\nrun_a sha256 {ra['sha256']}  run_b sha256 {rb['sha256']}  "
          f"-> {'IDENTICAL (deterministic)' if ra['sha256'] == rb['sha256'] else 'DIFFERENT (bug!)'}")


if __name__ == "__main__":
    main()
