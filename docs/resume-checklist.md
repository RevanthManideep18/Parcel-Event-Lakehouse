# Resume checklist

Coming back after a break? Do these in order.

1. `cd "~/Desktop/Projects/Project 3"`
2. `.venv/bin/python --version` should print 3.14.x. If `.venv` is broken: `rm -rf .venv && python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`
3. `.venv/bin/pytest`: everything should pass.
4. Re-read the **Status** column in the README milestone table, and the last entry in `docs/learning-journal.md`.
5. Run the latest milestone's demo (currently `.venv/bin/python -m parcel_lakehouse.m07_demo`). Every scenario except the "without evidence check" one must show `0 event_ids twice`. On battery, run it with `caffeinate -i` so the Mac doesn't sleep mid-run.
6. Check `docs/failure-diary.md` for anything left open.

**Current position:** M1–M7 done (M1–M6 pushed). M4–M7 questions are open in the journal. Next up is M8 (DuckDB current-status projection: versions, equal versions, conflicts).
