"""Milestone 1 demo: dual write vs. transactional outbox.

Run:  .venv/bin/python -m parcel_lakehouse.m01_demo
It creates two fresh SQLite files under data/m01/, runs a fixed script, prints
the stored state, and exits.  Nothing keeps running.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from parcel_lakehouse import opdb

PKG = "PKG-000001"  # fictional ID; no personal information anywhere


def _fresh(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        Path(f"{path}{suffix}").unlink(missing_ok=True)
    conn = opdb.connect(path)
    opdb.init_schema(conn)
    return conn


def _show(title: str, conn) -> None:
    print(f"\n--- {title} ---")
    print("packages:")
    for r in opdb.fetch_packages(conn):
        print(f"  {r['package_id']}  status={r['status']:<12} v{r['entity_version']}")
    print("outbox:")
    rows = opdb.fetch_outbox(conn)
    if not rows:
        print("  (empty)")
    for r in rows:
        print(f"  seq={r['outbox_seq']}  v{r['entity_version']}  {r['payload']}")


def run(out_dir: Path) -> dict:
    # Scenario A: naive dual write, crash between the two writes.
    a = _fresh(out_dir / "naive.db")
    opdb.naive_record_status_change(a, PKG, "CREATED", event_time="2026-12-01T08:00:00.000+00:00")
    try:
        opdb.naive_record_status_change(a, PKG, "PICKED_UP",
                                        event_time="2026-12-01T09:00:00.000+00:00",
                                        crash_between_writes=True)
    except opdb.SimulatedCrash as e:
        print(f"[naive] CRASH: {e}")
    _show("A) naive dual write after crash", a)

    # Scenario B: transactional outbox, crash before COMMIT, then a retry.
    b = _fresh(out_dir / "outbox.db")
    opdb.record_status_change(b, PKG, "CREATED", event_time="2026-12-01T08:00:00.000+00:00")
    try:
        opdb.record_status_change(b, PKG, "PICKED_UP",
                                  event_time="2026-12-01T09:00:00.000+00:00",
                                  crash_before_commit=True)
    except opdb.SimulatedCrash as e:
        print(f"\n[outbox] CRASH: {e}")
    _show("B1) transactional outbox after crash (rolled back)", b)

    for status, t in [("PICKED_UP", "09:00"), ("IN_TRANSIT", "11:30"),
                      ("OUT_FOR_DELIVERY", "15:10"), ("DELIVERED", "16:45")]:
        opdb.record_status_change(b, PKG, status, event_time=f"2026-12-01T{t}:00.000+00:00",
                                  location="HUB-NORTH" if status == "IN_TRANSIT" else None)
    _show("B2) transactional outbox after retry + full journey", b)

    result = {
        "naive_state_version": opdb.fetch_packages(a)[0]["entity_version"],
        "naive_outbox_count": len(opdb.fetch_outbox(a)),
        "outbox_state_version": opdb.fetch_packages(b)[0]["entity_version"],
        "outbox_outbox_count": len(opdb.fetch_outbox(b)),
    }
    a.close()
    b.close()
    print("\nsummary:", result)
    print("naive:  state is at v%(naive_state_version)d but only %(naive_outbox_count)d "
          "event(s) exist -> an event was LOST" % result)
    return result


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, default=Path("data/m01"))
    run(p.parse_args().out)


if __name__ == "__main__":
    main()
