# Recovery runbook

For whoever is on call when the raw-ingest pipeline stopped or crashed. Everything lives under the run's data folder (`op.db`, `state.db`, `lake/`).

## 0. Golden rules
- **Never delete `state.db`** to "get it going again". The checkpoint, the dedupe index and the batch ledger all live there. Without them the next run rewrites everything, duplicating every row.
- **Never edit Iceberg data files by hand.** Readers follow the catalog pointer, not the folder.
- **Run one consumer process per consumer name.** Recovery assumes there is no second writer.

## 1. Look before acting
```bash
sqlite3 state.db "SELECT * FROM checkpoints;"
sqlite3 state.db "SELECT batch_id, status, planned_rows, watermark_after, note FROM batch_ledger ORDER BY batch_no DESC LIMIT 5;"
sqlite3 state.db "SELECT reason, count(*) FROM quarantine GROUP BY 1;"
```

## 2. Read the stop reason (from the logs or `Metrics.stop_reason`)
| Stop reason | Meaning | Action |
|---|---|---|
| `outbox drained (bounded mode)` | normal end | nothing |
| `failed: RetriesExhausted` | the sink kept failing *transiently* (disk, locks) | fix the resource (disk space, locks), then rerun. Nothing was skipped. |
| `circuit breaker: …rejected` | a large share of input breaks the contract | inspect the `CONTRACT` quarantine rows: upstream bug or schema change? Fix the source; don't raise the threshold to make it pass. |
| `circuit breaker: sink rejected…` | systemic sink rejection | likely a table/schema problem or a code bug. Inspect the `SINK_REJECTED` rows. |
| `failed: TypeError` / other unknown | a code bug | fix the code. No data was quarantined or skipped. |
| crash or kill with no stop reason | process died | just rerun: step 3 runs automatically. |

## 3. Automatic recovery on restart
On start, the pipeline settles any `PENDING` batch from commit evidence (rows in Iceberg tagged with its `batch_id`):

| Evidence | Ledger becomes | Checkpoint | You do |
|---|---|---|---|
| all planned rows found | `RECOVERED_COMMITTED` | moves to the batch's `watermark_after` | nothing |
| no rows found | `ABORTED` | unchanged; rows are re-delivered | nothing |
| some rows found | `PARTIAL` | unchanged; found rows are deduped on re-delivery | nothing |
| rows found that were never planned | **stops with `RecoveryError`** | unchanged | step 4 |

## 4. When recovery refuses (`RecoveryError`)
This means two writers used the same consumer name, or a `batch_id` was reused, for example because `state.db` was swapped for an older copy.
1. Stop all pipeline processes.
2. Find the rows involved: `table.scan(row_filter="batch_id == '<id>'")`, and check `ingestion_time` and the snapshot history (`table.inspect.snapshots()`).
3. Decide by hand which writer was legitimate. Remove the stray rows with an Iceberg delete (a new snapshot, so it can be audited), or mark the ledger row and document why.
4. Record the incident in `docs/failure-diary.md`.

## 5. "Checkpoint is ahead of the outbox"
`op.db` was replaced or reset. Resuming would skip new rows that reuse old seq numbers. Restore the right `op.db`, or start a **new** consumer name together with a new raw table. Never edit the checkpoint down by hand without reconciling against Iceberg.

## 6. Quarantine triage
- `CONTRACT`: bad input from upstream. Fix it at the source; the fixed events will arrive as new outbox rows.
- `SINK_REJECTED`: valid by contract but not storable. Usually a contract rule is missing; add it.
- `DUPLICATE_CONFLICT`: the same `event_id` with different content. Treat it as a producer bug (ID reuse) and investigate the source.

## 7. What each crash point leaves behind
Measured by `python -m parcel_lakehouse.crashtest` (M12): a real process killed at each point, then restarted. Use it to recognise what you find after a crash. In every case, a plain restart is the whole fix.

| Died… | Left behind | Restart settles it as | Leftovers |
|---|---|---|---|
| after the PENDING intent, before the Iceberg write | PENDING batch, nothing in Iceberg | `ABORTED`, rows re-delivered | none |
| **inside** the Iceberg catalog commit (files written, pointer not swapped) | PENDING batch, unreferenced Parquet/manifest files | `ABORTED`, rows re-delivered | **orphan files** (3 in the test): remove with `maintenance.remove_orphans` |
| after the Iceberg commit, before state.db | PENDING batch, rows in Iceberg | `RECOVERED_COMMITTED`, no rewrite | none |
| inside the SQLite state transaction | SQLite rolled it back, so the same as the row above | `RECOVERED_COMMITTED` | none |
| after the state transaction | nothing pending | nothing to do | none |
| in the middle of poison bisection | PENDING batch, some halves in Iceberg | `PARTIAL`, the rest re-delivered and deduped | none |
| during recovery itself | still PENDING (recovery's own transaction rolled back) | settled by the next start | none |

## 8. Dedupe index retention
Prune with `maintenance.prune_seen_events(state, consumer)`, which forgets only entries with `outbox_seq ≤ checkpoint`. **Never prune by batch count or age**: while a late event holds the checkpoint back, any number of batches can sit above it, and forgetting them duplicates rows on the next restart (ADR-017). Pre-M12 entries (no seq) are never pruned; they disappear only with a rebuild of the consumer into a new table.

## 9. "consumer … is running elsewhere" (`ConsumerBusy`, exit 75)
Another live process holds this consumer name; the message names its pid, host, epoch and start time.
- If that process is legitimately running, **do nothing**: your run was refused before touching anything.
- If you believe it's dead: `ps -p <pid>`. A truly dead process can't hold the lock (the kernel releases it on exit), so a refusal means something *is* alive, possibly stopped (`T` in `ps`). Resume it (`kill -CONT`) or terminate it, then rerun.
- **Never delete `state.db.<consumer>.lock` to get past this.** That creates two holders; the epoch token then stops the older one at its next state write, but one batch may already have reached Iceberg.

## 10. `Fenced: this process holds epoch N, but the current epoch is M`
Another process took over this consumer, usually because the lock file was removed. The fenced process stops without moving the checkpoint. Its in-flight batch stays `PENDING`, and the current holder settles it from evidence on its next start. Find out why two holders existed: `sqlite3 state.db "SELECT * FROM consumer_leases;"`.
