# Resume checklist

Coming back after a break? Do these in order.

1. `cd "~/Desktop/Projects/Project 3"`
2. `.venv/bin/python --version` should print 3.14.x. If `.venv` is broken: `rm -rf .venv && python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"`
3. `.venv/bin/pytest`: everything should pass.
4. Re-read the **Status** column in the README milestone table, and the last entry in `docs/learning-journal.md`.
5. Run the latest milestone's demo (currently `caffeinate -i -s .venv/bin/python -m parcel_lakehouse.m11_demo`, on AC power). Step 6 must show `projector == rebuild: True`, and step 7 must show the "with maintenance" line staying flat.
6. Check `docs/failure-diary.md` for anything left open.

**Current position:** M1–M11 done (M1–M10 pushed). Open questions: M4–M7 and M11. Next up is M12 (hardening: crash-test matrix, benchmarks incl. `fullfsync`, demonstration script, the PostgreSQL/Debezium/Kafka design).
