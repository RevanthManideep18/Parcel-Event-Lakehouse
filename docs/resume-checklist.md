# Resume checklist

Coming back after a break? Do these in order.

1. `cd "~/Desktop/Projects/Project 3"`
2. `.venv/bin/python --version` should print 3.14.x. If `.venv` is broken: `rm -rf .venv && python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`
3. `.venv/bin/pytest`: everything should pass.
4. Re-read the **Status** column in the README milestone table, and the last entry in `docs/learning-journal.md`.
5. Run the latest milestone's demo (currently `.venv/bin/python -m parcel_lakehouse.m05_demo`). It takes about 3 s; scenario 1 must show 0 `PKG-000123` rows in the table, and scenarios 4 and 5 must stop with `RetriesExhausted` and `CircuitOpen`.
6. Check `docs/failure-diary.md` for anything left open.

**Current position:** M1–M5 done (M1–M4 pushed). M4 and M5 questions are open in the journal. Next up is M6 (idempotent ingestion and persisted checkpoints).
