# Demonstration script (about 10 minutes)

For presenting the project to someone else, such as an interviewer or a study group. Everything
runs locally, stops by itself, and uses fictional data.

**Before you start** (on AC power):
```bash
cd "Project 3"
.venv/bin/pytest                 # 212 passed (about 60 s; includes the crash matrix and fencing tests)
```

## Part 1: the story (6 min) — `python -m parcel_lakehouse.demo --pause`

Press Enter between steps. What to say at each one:

| Step | Point at | Say |
|---|---|---|
| 1 outbox | one package's v1…v5 | "State and event are written in **one** transaction, so they can't disagree. That's the outbox pattern. It's not CDC: we read a table, not the database log." |
| 2 crash | `CRASH`, then the ledger `PENDING` row | "Duplicates, late, malformed and reordered deliveries are injected. Then the process dies **after** Iceberg committed but **before** our own state did. Two systems, no shared transaction." |
| 3 restart | `RECOVERED_COMMITTED`, `duplicated ids 0` | "Before reading anything, recovery asks Iceberg: which rows carry this batch's ID? All of them, so the batch is settled without rewriting. Every outbox event is there exactly once. The 40 extra rows are conflicting copies the chaotic transport invented; they get flagged, not hidden." |
| 4 projections | `CONFLICT 5` | "Current status is decided by `entity_version`, never arrival order. Two different payloads for the same version aren't guessed at: they become CONFLICT, and delivery counts are understated, not overstated." |
| 5 windows | FINAL vs PROVISIONAL days | "Deliveries are counted on the day they *happened*. A day becomes FINAL only once the watermark passes its end plus 12 hours of lateness. Later changes become RESTATED versions; nothing published is edited." |
| 6 decisions | 40 decisions, `conflicts 0`, `RESTATED 2026-11-03 … avg_hours` | "Nobody guesses at a conflict, but a person can decide, and the decision is an **event** through the outbox. That's why a replay keeps it. The FINAL day is restated with the same packages but a new average: two packages' start times only became known once their version 1 was settled." |
| 7 health | run 1 `CRIT`, run 2 `recovery WARN`, run 3 all OK | "Every run leaves a report: backlog, latency, duplicates, retries, recoveries. You can tell what happened without reading code." |
| 8 maintenance | files before → after, `projection == rebuild: True` | "Many small commits mean many small files. Compact, expire and remove orphans: the disk shrinks, nothing is lost, and the incremental projection still equals a full rebuild." |

## Part 2: the proof (3 min) — `python -m parcel_lakehouse.crashtest`

Point at the table. "Ten cases. Each one kills a **real process** with `kill -9` semantics at a different moment, including inside the Iceberg catalog commit and inside recovery itself. Then it restarts and checks: no duplicate, nothing missing, nothing invented, checkpoint settled, and the same projection as a run that never crashed."

If asked "how do you know the test can fail?": "I broke recovery on purpose. Four cases went red with 18–36 duplicate rows, and the projection still looked identical. That's why duplicates are checked on the raw table."

## Part 3: the honest limits (1 min)

Open the README's **Known limitations**. Say: single machine (one consumer per name, enforced by an OS lock plus an epoch token, but the token stops short of the Iceberg commit), maintenance with no writer running. Durability covers process crashes: surviving power loss on macOS costs 40× per commit (`docs/benchmarks.md`), and it's off. Then `docs/postgres-debezium-kafka.md`: "Here's what changes with production components, and what doesn't."

## Likely questions

- **"Is this exactly-once?"** No. It's at-least-once delivery plus idempotent writes, which is effectively-once *into this table*, for one consumer process, on one machine.
- **"Why not Kafka?"** The brief rules out always-running services. The comparison doc maps every part to its Kafka equivalent.
- **"What's the latency?"** Set by configuration: poll interval + flush trigger + about 0.03 s of commit. Measured with a live producer: p99 0.23 s at 50 events/s with a 0.1 s wait, or 4.2 s at 10,000 events/hour with a 4 s wait (`docs/benchmarks.md` §5).
- **"What breaks first at scale?"** One Iceberg commit per micro-batch: throughput tracks commits, not rows (100 → 2,000 rows per batch is 6.7× faster). Then the evidence lookup, which is a row scan with no index on `batch_id`.
