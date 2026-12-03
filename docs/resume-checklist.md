# Resume checklist

Coming back after a break? Do these in order.

1. `cd "~/Desktop/Projects/Project 3"`
2. `.venv/bin/python --version` should print 3.14.x. If `.venv` is broken: `rm -rf .venv && python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`
3. `.venv/bin/pytest`: everything should pass.
4. Re-read the **Status** column in the README milestone table, and the last entry in `docs/learning-journal.md`.
5. Run `.venv/bin/python -m parcel_lakehouse.demo` (whole system, about 3 s): step 3 must show `duplicated ids 0`, step 7 `projection == full rebuild: True`. Then `.venv/bin/python -m parcel_lakehouse.crashtest`: 10/10 PASS.
6. Check `docs/failure-diary.md` for anything left open.

**Current position:** all 12 milestones done and pushed (M12 = commit 1a47dcd). Open journal questions: M4–M7. Fencing for two consumers is done (ADR-020, `tests/test_fencing.py`). Possible next steps, none started: a `CONFLICT_RESOLVED` event, producer clock skew in the generator, a steady-state latency benchmark in watch mode.
