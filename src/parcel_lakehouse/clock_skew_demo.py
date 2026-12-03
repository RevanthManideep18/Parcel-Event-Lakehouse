"""Producer clock skew (after M12): what a wrong scanner clock does, how to see it, and how
to keep it from moving the event-time watermark.

    1. same journeys with and without skew: statuses identical (versions decide), times not
    2. detection: time reversals + a per-hub offset estimate, against the configured truth
    3. a RUNAWAY clock (+30 days) and the watermark: "max" vs "source_median"
    4. publishing while data arrives: early finals and restatements under each watermark;
       both still converge to the same numbers (M9)

Run:  .venv/bin/python -m parcel_lakehouse.clock_skew_demo        Stops by itself. data/skew/
"""

from __future__ import annotations

import argparse
import logging
import shutil
import sqlite3
from pathlib import Path

from parcel_lakehouse import chaos, generator, lakehouse, opdb
from parcel_lakehouse.pipeline import Pipeline, PipelineConfig
from parcel_lakehouse.projections import Projector
from parcel_lakehouse.resilience import RetryPolicy
from parcel_lakehouse.state import StateStore
from parcel_lakehouse.windows import WindowPolicy, WindowPublisher

RETRY = RetryPolicy(max_attempts=4, base_delay_s=0.01, max_delay_s=0.05)
CLEAN = chaos.ChaosConfig(p_conflict=0.0, p_malformed=0.0)
SKEW = (("HUB-EAST", 5.0), ("HUB-WEST", -3.0))
RUNAWAY = (("HUB-NORTH", 24.0 * 30),)


def build(root: Path, skew=(), n_packages=600, max_events=4_000, slices: int | None = None,
          policies: dict | None = None):
    """Generate, then ingest (in `slices` steps, publishing after each, if given).
    Returns (projector, publishers, per-slice log)."""
    shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True)
    db = root / "op.db"
    c = opdb.connect(db)
    opdb.init_schema(c)
    generator.generate(c, generator.GenConfig(seed=17, n_packages=n_packages, max_events=max_events,
                                              clock_skew=skew))
    top = c.execute("SELECT max(outbox_seq) FROM outbox").fetchone()[0]
    c.close()
    table = lakehouse.get_or_create_raw_table(lakehouse.open_catalog(root / "lake"))
    proj = Projector(root / "proj.duckdb", table)
    pubs = {k: WindowPublisher(root / f"pub_{k}.duckdb", proj, pol) for k, pol in (policies or {}).items()}
    cuts = [top] if not slices else [round(top * (i + 1) / slices) for i in range(slices)]
    log = []
    for cut in cuts:
        Pipeline(db, lakehouse.IcebergSink(table, run_id="raw_ingest"),
                 PipelineConfig(batch_size=250, max_outbox_seq=cut), CLEAN, retry=RETRY,
                 state=StateStore(root / "state.db")).run()
        proj.apply_incremental()
        log.append({k: p.publish() for k, p in pubs.items()})
    return proj, pubs, log


def publication_stats(pub: WindowPublisher) -> dict:
    [(finals, restated, days)] = pub.sql(
        "SELECT count(*) FILTER (WHERE status = 'FINAL'), count(*) FILTER (WHERE status = 'RESTATED'),"
        " count(DISTINCT window_start) FROM window_versions")
    return {"days": days, "finals": finals, "restatements": restated,
            "latest": dict(pub.sql("SELECT window_start, delivered FROM latest_windows"))}


def hr(t):
    print(f"\n=== {t} ===")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, default=Path("data/skew"))
    a = ap.parse_args()
    logging.basicConfig(level=logging.CRITICAL)

    hr(f"1) the same 600 journeys, honest clocks vs skewed hub clocks {dict(SKEW)}")
    honest, _, _ = build(a.out / "honest")
    skewed, _, _ = build(a.out / "skewed", SKEW)
    q = "SELECT package_id, status FROM current_status"
    print(f"   current_status identical: {dict(honest.sql(q)) == dict(skewed.sql(q))}"
          "  (status follows entity_version, which follows true recording order)")
    m = "SELECT delivered, avg_hours_to_deliver FROM delivery_metrics"
    print(f"   delivered / avg hours: honest {honest.sql(m)[0]}, skewed {skewed.sql(m)[0]}"
          "  (CREATED and DELIVERED carry no hub, so delivery times are untouched)")
    c = sqlite3.connect(a.out / "skewed" / "op.db")
    print("   source rows with a skewed stamp:", c.execute(
        "SELECT json_extract(payload,'$.location'), count(*) FROM outbox WHERE json_extract(payload,"
        "'$.location') IN ('HUB-EAST','HUB-WEST') GROUP BY 1 ORDER BY 1").fetchall())

    hr("2) detection: reversals and per-hub offset estimates (truth: EAST +5 h, WEST -3 h)")
    print(f"   time reversals: honest {honest.sql('SELECT count(*) FROM time_reversals')[0][0]}, "
          f"skewed {skewed.sql('SELECT count(*) FROM time_reversals')[0][0]}")
    print(f"   {'hub':<12}{'scans':>6}{'gap in h':>10}{'gap out h':>10}{'estimate h':>12}{'reversals':>10}  suspect")
    for r in skewed.sql("SELECT * FROM clock_skew_estimates ORDER BY location"):
        print(f"   {r[0]:<12}{r[1]:>6}{r[2]:>10}{r[3]:>10}{r[4]:>12}{r[5]:>10}  {r[6]}")

    hr(f"3) a runaway clock {dict(RUNAWAY)} and the watermark")
    run, _, _ = build(a.out / "runaway", RUNAWAY)
    for name, p in (("honest", honest), ("runaway", run)):
        wms = {k: WindowPublisher(a.out / f"{name}_{k}.duckdb", p, WindowPolicy(watermark_by=k)).watermark()
               for k in ("max", "source_median")}
        print(f"   {name:<8} watermark  max: {wms['max']:%Y-%m-%d %H:%M}   source_median: "
              f"{wms['source_median']:%Y-%m-%d %H:%M}")

    hr("4) publishing in 8 slices while data arrives: early finals and restatements")
    pols = {k: WindowPolicy(watermark_by=k) for k in ("max", "source_median")}
    rows = {}
    for label, skew in (("honest", ()), ("runaway", RUNAWAY)):
        _, pubs, log = build(a.out / f"sliced_{label}", skew, slices=8, policies=pols)
        for k, pub in pubs.items():
            rows[(label, k)] = publication_stats(pub)
            rows[(label, k)]["wm_first"] = f"{log[0][k].watermark:%m-%d %H:%M}"
    print(f"   {'clocks':<9}{'watermark':<15}{'days':>5}{'FINAL':>7}{'RESTATED':>10}  watermark after slice 1")
    for (label, k), s in rows.items():
        print(f"   {label:<9}{k:<15}{s['days']:>5}{s['finals']:>7}{s['restatements']:>10}  {s['wm_first']}")
    same = all(rows[(lbl, "max")]["latest"] == rows[(lbl, "source_median")]["latest"] for lbl in ("honest", "runaway"))
    print(f"   latest numbers equal across both watermarks (convergence, M9): {same}")
    print(f"   runaway == honest once all data is in: "
          f"{rows[('runaway', 'source_median')]['latest'] == rows[('honest', 'source_median')]['latest']}")
    for p in (honest, skewed, run):
        p.close()


if __name__ == "__main__":
    main()
