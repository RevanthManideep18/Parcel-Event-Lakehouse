# Resume checklist

Coming back after a break? Do these in order.

1. `cd "~/Desktop/Projects/Project 3"`
2. `.venv/bin/python --version` should print 3.14.x. If `.venv` is broken: `rm -rf .venv && python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`
3. `.venv/bin/pytest`: everything should pass.
4. Re-read the **Status** column in the README milestone table, and the last entry in `docs/learning-journal.md`.
5. Run the latest milestone's demo (currently `caffeinate -i .venv/bin/python -m parcel_lakehouse.m09_demo`). Step 6 must show `converged: True` for every allowance, and step 5 must show restatements falling as the allowance grows.
6. Check `docs/failure-diary.md` for anything left open.

**Current position:** M1–M9 done (M1–M8 pushed). Open questions: M4–M7 and M9. Next up is M10 (schema evolution, time travel, replay into a separate target).
