# Resume checklist

Coming back after a break? Do these in order.

1. `cd "~/Desktop/Projects/Project 3"`
2. `.venv/bin/python --version` should print 3.14.x. If `.venv` is broken: `rm -rf .venv && python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`
3. `.venv/bin/pytest`: everything should pass.
4. Re-read the **Status** column in the README milestone table, and the last entry in `docs/learning-journal.md`.
5. Run the latest milestone's demo (currently `.venv/bin/python -m parcel_lakehouse.m06_demo`). It takes about 2 s; scenarios 2 and 4 must say "NO duplicates", and scenario 6 must show 200 event_ids stored twice (the open M7 gap).
6. Check `docs/failure-diary.md` for anything left open.

**Current position:** M1–M6 done (M1–M5 pushed). M4, M5 and M6 questions are open in the journal. Next up is M7 (crash between the Iceberg commit and the checkpoint: recovery protocol).
