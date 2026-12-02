# Resume checklist

Coming back after a break? Do these in order.

1. `cd "~/Desktop/Projects/Project 3"`
2. `.venv/bin/python --version` should print 3.14.x. If `.venv` is broken: `rm -rf .venv && python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`
3. `.venv/bin/pytest`: everything should pass.
4. Re-read the **Status** column in the README milestone table, and the last entry in `docs/learning-journal.md`.
5. Run the latest milestone's demo (currently `caffeinate -i .venv/bin/python -m parcel_lakehouse.m10_demo`). Step 6 must show `equal 2000/2001` (the missing one is the quarantined v3 event) and `replay equals the source of truth for every package: True`.
6. Check `docs/failure-diary.md` for anything left open.

**Current position:** M1–M10 done (M1–M9 pushed). Open questions: M4–M7 and M10. Next up is M11 (logs and metrics, bounded memory and disk: snapshot expiry, compaction, orphan cleanup).
