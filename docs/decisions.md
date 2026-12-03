# Architecture decision records

## ADR-001: Transactional outbox instead of dual writes (M1)
**Context:** a status change must update `packages` *and* emit an event.
**Decision:** write both inside one SQLite transaction (`BEGIN IMMEDIATE … COMMIT`). A separate relay publishes outbox rows later.
**Consequences:** no lost or phantom events, as long as the DB commit is durable. Delivery downstream is **at-least-once**, so consumers must be idempotent (M6). Costs: an extra table, and events published with a delay.
**Rejected:** writing state, then appending to a file or queue. A crash between the two steps loses the event.

## ADR-002: `entity_version` assigned under the write lock (M1)
**Decision:** read the current version and write version+1 inside a `BEGIN IMMEDIATE` transaction. `UNIQUE(package_id, entity_version)` in the outbox is a second safety net.
**Why:** this gives a per-package total order that doesn't depend on clocks. Projections (M8) sort by it, not by `event_time`.

## ADR-003: Explicit transaction control in Python's `sqlite3` (M1)
**Decision:** `sqlite3.connect(..., autocommit=True)` (Python ≥ 3.12) plus explicit `BEGIN IMMEDIATE / COMMIT / ROLLBACK`.
**Why:** the legacy default opens transactions implicitly, which hides where a transaction starts. `journal_mode=WAL` lets readers (the relay) proceed while the app writes. `synchronous=FULL` means a commit has been fsynced before it returns.
**Note:** SQLite's *WAL journal* is an internal storage detail. We do **not** read it for change data capture.
**Caveat (M2):** on macOS, `fsync` doesn't force the drive's write cache. SQLite's `PRAGMA fullfsync=ON` uses `F_FULLFSYNC` for real power-loss safety, at a large speed cost. We leave it off for the learning loop and will measure both in M12.

## ADR-004: SQLite and Iceberg are never assumed to share a transaction (planned, M7)
**Decision:** each batch gets a durable `batch_id` that is stored in the Iceberg snapshot summary (`append(..., snapshot_properties=...)`) before the checkpoint is written. Recovery checks Iceberg for that evidence.

## ADR-005: Source stays clean; chaos is injected in a separate delivery layer (M2)
**Decision:** `generator.py` writes realistic journeys and corrections through `record_status_change` / `record_correction`. `chaos.py` adds duplicates, lateness, reordering, corruption and conflicts *between the outbox and the consumer*. Each delivery carries a ground-truth label that tests can read and the consumer never sees.
**Why:** the M1 invariants (one event per version, contiguous versions) still hold at the source, so later we can say exactly *which* layer caused a problem. Malformed and conflicting deliveries are **extra** messages, so the true event is always delivered as well, and tests can compare output against ground truth.
**Trade-off:** in real life the source itself can be dirty (partner feeds, scanners). Our quarantine (M5) handles bad input whatever its origin.

## ADR-006: Corrections are new versions, not updates in place (M2)
**Decision:** `PACKAGE_STATUS_CORRECTED` gets `entity_version = n+1` and carries `corrects_version` and `effective_time`.
**Why:** history is append-only (fits Iceberg well), version order stays a strict +1, and replays reproduce the same result. The cost is that metrics must interpret corrections and recompute old windows (M9).

## ADR-007: Determinism through seeded RNGs and seeded event IDs (M2)
**Decision:** one `random.Random(seed)` per component. Event IDs are drawn from it with `uuid.UUID(int=rng.getrandbits(128), version=4)`. Wall-clock columns (`created_at`, `updated_at`) are kept out of the contract.
**Why:** a failing test or a recovery bug can be replayed exactly. We check this with the SHA-256 of `deliveries.jsonl` across two runs.

## ADR-008: Two threads, a bounded queue, and size-or-time micro-batches (M3)
**Decision:** a producer thread pages through the outbox (`page_size` rows per query) and runs the chaos layer. It puts raw strings on `queue.Queue(maxsize)`. A consumer thread builds batches and flushes when the batch reaches `batch_size` **or** its oldest item has waited `batch_max_wait_s`, whichever comes first.
**Why:**
- *Size* limits memory and keeps sink writes large and efficient.
- *Time* stops a quiet stream from holding a half-full batch forever.
- A full queue blocks `put()`, and that blocking **is** the backpressure: a slow sink automatically slows the reader, so memory never grows.
- Total memory is roughly `page_size + max_in_flight + queue_maxsize + batch_size` deliveries, all bounded by config. A `maxsize` of 0 is rejected, because in Python that means *unlimited*.

**Threads, not processes:** the work is mostly waiting on SQLite and disk, and a thread releases the GIL while it waits. The SQLite connection is created *inside* the producer thread, because a `sqlite3` connection should stay in one thread.
**Stopping:** `stop()` is graceful (read no new rows, flush what's in flight). An error sets `abort` (both threads exit within about 0.1 s). `put`/`get` always use timeouts, so neither thread can block forever on a partner that has died.
**ingestion_time:** one stamp per micro-batch, set by the consumer. That is cheaper, and it's honest, because the whole batch becomes visible together.

## ADR-009: The raw Iceberg table (M4)
**Decision:** `parcel.raw_events`, Iceberg format v2, a persistent `SqlCatalog` in `catalog.db`, and a warehouse on the local disk.
- **Columns:** the 8 contract fields plus `batch_id`, all required. `payload` is stored as canonical JSON **text**.
- **Partitioning:** hidden partitioning by `day(event_time)`.
- **Commits:** one commit per non-empty micro-batch. `batch_id` goes in every row *and* in the snapshot summary (`snapshot_properties`).
- **Disk:** `write.metadata.delete-after-commit.enabled=true` with `previous-versions-max=10` keeps metadata files bounded.

**Why:**
- *Raw = what we received.* The raw table keeps duplicates and conflicts on purpose; cleaning up is the job of later layers (M6, M8). Payload as text means a payload change never forces a change to the raw table's schema.
- *Day partitions* match how metrics are asked for ("deliveries per day"). A query filtering on `event_time` skips whole days.
- The `batch_id` copy in the snapshot is the **commit evidence** that M7's recovery will look for.

**Trade-offs:**
- Late events write into *old* partitions.
- One commit per batch, across 4 days, gives about 2 files per commit: 24 files for 2,128 rows. This is the small-files problem, handled by compaction in M11.
- Payload-as-text means DuckDB must parse JSON in projections.

**Dependency:** writing to a partitioned table with a transform needs `pyiceberg-core` (Rust bindings) in PyIceberg 0.12. A `universal2` abi3 wheel exists for macOS arm64 and Python 3.14.

## ADR-010: Three failure classes, fail closed, quarantine in the state DB (M5)
**Decision:**
- **Transient** (`OSError`, `sqlite3.OperationalError`, `CommitFailedException`, timeouts): retry with capped exponential backoff and full jitter, up to `max_attempts=5`. Then **stop** the pipeline.
- **Permanent** (`ValueError`, `OverflowError`, Arrow errors): no retry. Split the batch in halves until the poison rows are isolated, commit the good parts, and quarantine the poison as `SINK_REJECTED`.
- **Unknown** (`CommitStateUnknownException`, `TypeError` and anything unrecognised): no retry and no quarantine. **Stop** immediately.
- Contract rejects are quarantined as `CONTRACT` *before* the sink write.
- The quarantine is a SQLite table in `state.db`. It is idempotent on `sha256(reason + raw)`, stores raw text truncated to 4 KB, and keeps best-effort `event_id`/`package_id` for triage.
- **Circuit breaker:** stop if more than 50% of a batch (of 20 or more deliveries) is rejected, if the sink rejects more than 50% of a batch's rows, if there are more than 20 sink rejects in a run, or if the quarantine holds more than 5,000 rows.

**Why:**
- *Fail closed:* with an outbox, stopping is safe because the data waits on disk. Skipping is not safe, because it silently loses events. That is why "retries exhausted" means stop, not drop.
- *Unknown means stop:* retrying a commit that may already have happened could duplicate it, and skipping it could lose it. M7 resolves this case by checking for commit evidence instead of guessing.
- *Quarantine in SQLite, next to the checkpoints (M6):* quarantining rows and advancing a checkpoint can then be **one SQLite transaction**. Putting it in Iceberg would need a second commit that can't be made atomic with the raw-table commit.
- *Circuit breaker:* a quarantine is for *rare, data-specific* problems. When "everything is poison", the cause is systemic (a code bug, a schema change, a broken upstream), and quietly quarantining it all hides the outage.

**Costs:**
- Bisection writes extra commits. Measured: 2 poison rows → 15 sub-batch commits instead of 2 batch commits.
- Possible improvement: if the sink exposes a cheap dry run (convert to Arrow without committing), use it to find poison rows without committing.

## ADR-011: Checkpoint = contiguous low watermark; dedupe index next to it (M6)
**Decision:**
- Each queue item is an `Envelope(raw, outbox_seq)`. The seq is *transport metadata*, like a Kafka offset.
- The transport reports how many deliveries it made from each outbox row (`on_schedule`). A `ProgressTracker` marks deliveries done after their batch is durably handled.
- The checkpoint is the highest seq **S** such that every seq ≤ S is finished.
- After each batch, `state.record_batch()` writes the new `(event_id, content_sha)` pairs to `seen_events` **and** moves the checkpoint, in one SQLite transaction.
- Before writing, rows whose `event_id` is already in `seen_events` (or earlier in the same batch) are dropped if the content is identical, and quarantined as `DUPLICATE_CONFLICT` if it differs.
- Batch numbers persist (`last_batch_no`), so batch IDs like `raw_ingest-b000017` stay unique across restarts.

**Why:**
- *Out-of-order safety:* "highest seq seen" would skip late events on restart. The low watermark trades extra re-reading for zero loss.
- *Idempotent writes turn at-least-once delivery into effectively-once results:* the dedupe index makes re-delivery harmless.
- `content_sha` separates a true duplicate from a dangerous reuse of an ID.

**Costs:**
- **Checkpoint lag equals the longest transport delay.** Measured: one event held for up to 1,500 positions kept the checkpoint at seq 132 while the reader was at 1,325, so the restart re-read 1,868 rows and dropped 905 already-written ones.
- `seen_events` grows by one row per event. That's fine at ≤10k; production would expire IDs older than a dedupe window.
- `event_id` dedupe does nothing for conflicts (new IDs); that's M8.

**Not solved here:** the Iceberg commit and the SQLite transaction are separate (ADR-004, M7).

**Simulation note:** on resume the transport seed is derived from the resume position, because restarting with the same seed reused "random" IDs (see the failure diary).

## ADR-012: Write-ahead batch intent + commit evidence instead of a shared transaction (M7)
**Context:** Iceberg and SQLite can't commit together. A crash or an ambiguous error between the two commits must neither duplicate nor lose a batch.

**Decision:**
1. `begin_batch()` writes a durable **intent** before the Iceberg append: a `PENDING` ledger row, the planned `(event_id, sha)` rows, and `watermark_after`. Batch numbers come from `next_batch_no()` and are **never reused**.
2. The append stamps `batch_id` (`{consumer}-b{NNNNNN}{part}`) on every row and in the snapshot summary.
3. `finish_batch()` records seen IDs, moves the checkpoint and marks the ledger row `COMMITTED`, all in one SQLite transaction.
4. On startup, `recover()` asks the sink for **commit evidence**: the event IDs stored under that `batch_id`, read from the row column so it still works after snapshot expiry. All → `RECOVERED_COMMITTED`; none → `ABORTED`; some → `PARTIAL`; unplanned rows → stop.
5. Before every retry, and on `CommitStateUnknownException`, the retry loop asks the same question, so a commit that landed is never repeated.

**Why:** this is the standard way to make a non-transactional pair of systems *recoverable*: a write-ahead log of intent (as in databases' WAL and two-phase commit's "prepare"), plus an idempotency key the downstream system stores (as in Kafka's transactional IDs and Flink's two-phase commit sinks). The decision moves from "hope both commits happen" to "look it up after the fact".

**Assumptions** (tested where possible):
- one consumer process per consumer name;
- the sink's evidence query reads its latest committed state (`table.refresh()`);
- `state.db` is not rolled back to an older copy;
- batch IDs are unique per consumer and table.

**Costs:** measured 0.20 s → 0.22 s for 2,000 events (one extra SQLite transaction per batch). An evidence scan runs only on retries and recovery; it is pruned by manifest min/max stats on the increasing `batch_id`.

**Not covered:** two concurrent writers (that needs fencing or leases), and a `state.db` restored from backup (that needs reconciling the ledger against snapshot history, as the runbook describes).

## ADR-013: Projections are version-ordered, conflict-honest and rebuildable (M8)
**Decision:**
- `proj_versions` (DuckDB) holds one row per `event_id`, with `content_sha = md5(event_type | event_time_us | payload)`.
- Views derive `current_status` (highest `entity_version` per package), `version_conflicts` (same version, more than one `content_sha`), `clean_versions`, `delivery_facts` and `delivery_metrics`.
- **Equal version, same content:** one fact. **Equal version, different content:** status becomes `CONFLICT` with `candidate_statuses`, and that version is left out of the facts (`history_clean = false`).
- **Incremental:** apply snapshots after `last_snapshot_id` oldest-first, reading only data files each snapshot **added** (manifest entries). One DuckDB transaction per apply; idempotent through `INSERT OR IGNORE` on `event_id`. `REPLACE` snapshots (compaction) are skipped; a broken lineage or a delete/overwrite snapshot forces `rebuild()`.
- `rebuild()` recomputes from the current snapshot and is the reference that the incremental path is tested against.

**Why:**
- *Version, not time:* see the M2 journal. Clocks skew and tie, and corrections carry old effective times.
- *No invented tiebreak:* any rule (smallest `event_id`, latest arrival) would be deterministic but **arbitrary**. It would silently report a status that may be false. `CONFLICT` keeps the number honest and visible.
- *Derived means disposable:* the projection file can be deleted at any time; the raw table plus `rebuild()` is the source.

**Costs and trade-offs:**
- Delivery metrics are understated by unresolved conflicts (demo: 243 → 239 delivered).
- Possible resolution (not built): reconcile `CONFLICT` versions against the system of record (`op.db` outbox) or a human decision table.
- The views recompute on read, which is fine at ≤10k events; larger data would materialise `current_status` incrementally.

## ADR-014: Event-time daily windows with a watermark, a 12 h allowance, and versioned restatements (M9)
**Decision:**
- **Windows:** one window per UTC day of *event* time. A delivery counts on the day of its DELIVERED event (the current-status version). A correction removes it from that day (`effective_time`) and is counted there as `revoked`. It is never booked on the day the correction arrived.
- **Watermark:** `W = max(event_time seen) − 1 h`, persisted and never moved backwards.
- **Lifecycle:** a window is `PROVISIONAL` while `W < end + allowance` and `FINAL` after that. The allowance is **12 h**.
- **Publishing:** `publish()` compares the current numbers with the latest published version and *appends* a version: an update while provisional, `FINAL` at close, and `RESTATED` (with the package diff) for any change after close.
- **Storage:** the log lives in its own `published_*.duckdb`, append-only.

**Why:**
- *Event time* answers the business question ("deliveries on 3 Nov"). Arrival time would move numbers between days depending on scanner uploads and pipeline speed.
- *Restate, don't drop:* discarding late data after close (stream processors often do this by default) makes the closed number permanently wrong. Measured on 11-03: kept 3 deliveries later corrected away, missed 2 late-reported ones.
- *Restate, don't adjust the current day:* booking a correction on the day it arrived would make *both* days wrong.
- *Versions, not edits:* people may have acted on a published number, so audit needs both what we said and what we now know.

**Trade-off, measured on the same data (demo step 5):**

| Allowance | Restatements | Days final | Publishes until final (avg) |
|---|---|---|---|
| 0 h | 5 | 3 | 1.7 |
| 12 h | 3 | 2 | 2.5 |
| 48 h | 0 | 1 | 5.0 |

A larger allowance means fewer corrections but later final numbers. 12 h covers most late scans (2–30 h) while keeping a day final by the next afternoon. The right value is a business choice.

**Not built:** materialised window state (the windows are recomputed from the projection on each publish, which is fine at ≤10k events); per-window watermarks for out-of-sync regions; notifying consumers of restatements.

## ADR-015: Add-only schema evolution at both levels; replay into a separate target (M10)
**Decision:**
- **Contract:** versioned payload specs as data. `ContractRegistry` refuses any next version that isn't add-only (optional fields or new event types). Consumers accept every registered version; v1 and v2 coexist during a rolling producer upgrade.
- **Raw table:** the only offered change is `add_optional_column` (idempotent). New attributes are also *promoted*: copied from the payload into a real column by the sink (`PROMOTED`). Projections read from the payload, so they behave the same before and after the column existed.
- **Time travel:** `scan(snapshot_id=…)` reads with *that snapshot's* schema. `Projector.rebuild(snapshot_id)` reproduces a past projection.
- **Replay:** `replay_into()` re-ingests the outbox from seq 0 into a **separate** table (`parcel_replay.raw_events`), with its own state and the latest schema. `compare_raw` compares meaning per source `event_id` (not delivery metadata); `compare_projections` fingerprints the views and lists differing packages. Nothing in the main line is touched.

**Why:**
- *Add-only* is the only rule under which every stored event, every replay and every running consumer keeps working, in both directions.
- *Our readers, not the format, decide what's compatible.* Iceberg **accepts dropping or renaming a column** (it matches columns by field ID), but our incremental reader matches Parquet columns **by name** and our projections parse `payload`. So `check_table_change` refuses those. Iceberg itself refuses type changes and new required columns.
- *Replay to a separate target* is how you verify a fix or a schema change safely (blue/green): compare first, switch readers second.

**Measured (demo):** a replay of 2,000 events takes 0.22 s. It matches the main line for all 2,000 source events, invents 0 rows (main has 21 transport conflict copies), and **resolves all 5 CONFLICT packages** to the source's truth.

**Not built:** switching readers to the replayed table (a catalog-level rename or a view); per-field defaults for new optional fields; rename support (would need readers that use Iceberg field IDs).

## ADR-016: Bounded observability, and maintenance as three jobs run together (M11)
**Decision (observability):**
- `Metrics.report()` gives one flat dict per run. It is persisted in `state.db.run_metrics` (last 500 runs), exported as `metrics.prom` (Prometheus text, written atomically), and emitted as JSON lines in a rotating log (`run_started`, `batch_committed`, `sink_retry`, `poison_quarantined`, `consumer_failed`, `run_finished`).
- Latency and lateness are **fixed-bucket histograms**, so memory doesn't grow with event count; quantiles are bucket upper bounds.
- Definitions:
  - **backlog** = outbox rows after the checkpoint.
  - **e2e latency** = lake commit time − outbox `created_at`. This uses real clocks, so it is meaningful even with fictional event times.
  - **event lateness** = newest event time seen − this event's time.
- `health()` turns a report into OK / WARN / CRIT per check.

**Decision (disk):**
- **compact** each day with ≥ 4 files into one, via `overwrite()`. PyIceberg 0.12 has no rewrite action, so this is a DELETE plus an APPEND in one commit, tagged `pel.maintenance=compaction` and verified to keep the same event IDs.
- **expire** snapshots beyond `keep_last`, but never at or after the oldest consumer position (`protect`).
- **remove_orphans**: delete files no remaining snapshot references, older than a safety margin.
- **prune_seen_events**: keep a window of recent batches in the dedupe index. *(Superseded by ADR-017: unsafe.)*

**Why:**
- *Expiry alone frees nothing:* PyIceberg removes snapshots from metadata but deletes **no files**. Compaction alone *adds* files. Only all three together shrink the disk.
- *Retention respects consumers*, like Kafka retention vs consumer lag. Expiring the projector's last snapshot breaks its lineage and forces a rebuild (tested).
- *Recognise maintenance, don't trust it blindly:* the projector skips a compaction pair only if `deleted-records == added-records`; otherwise it rebuilds.

**Measured (demo, 10,000 events at 100 per batch):**
- **Before:** 407 files, 3,039 KB, 119 snapshots.
- **After `keep_last=5`:** 183 files, 2,192 KB. The 4 older kept snapshots still pin 98 small data files.
- **After `keep_last=1`:** 21 files, 1,184 KB.
- **Six cycles of +800 events:** without maintenance 66 → 336 files (392 → 2,463 KB); with maintenance 54 → 62 files (402 → 576 KB). The remaining growth is the data itself.
- **Run:** about 2,600 deliveries/s including Iceberg commits; peak RSS 155 MB.

**Trade-offs:**
- Every kept snapshot is time travel you can afford. `keep_last=1` gives up snapshot time travel (commit evidence still works through the `batch_id` column).
- The dedupe window must exceed the longest replay overlap (M6 checkpoint lag, 1,719 rows in the demo).
- Maintenance assumes no concurrent writer; the orphan safety margin protects in-progress commits if that is ever violated.

## ADR-017: Prune the dedupe index by checkpoint, not by count (M12)
**Context:** M11 kept "the last 50 batches" of `seen_events`. Your M11 Q2 answer asked whether the lag (outbox positions) and the window (batches of written IDs) even count the same thing. They don't, and neither is the safety condition.

**Decision:** store each seen event's `outbox_seq` (also in `batch_planned_rows`, so recovery keeps it). `prune_seen_events` deletes only entries with `outbox_seq ≤ checkpoint`; `keep_batches` is an optional extra margin, never the rule. Existing files are migrated add-only; entries with an unknown seq are never pruned.

**Why it's safe:** a restart re-delivers only seqs above the checkpoint, and the `ProgressTracker` passes a seq only after **every** delivery made from it (duplicates included) is handled. So an entry at or below the checkpoint can never be looked up again by this consumer.

**Proof:** `test_count_based_pruning_would_duplicate`. With late events holding the checkpoint back, a crash, then the count rule, the restart writes duplicate rows into Iceberg. With the checkpoint rule, none.

**Consequence:** after a run that finishes cleanly, the whole index can go (the demo forgets all 4,040 entries). Its size is bounded by what's *in flight*, not by history. A deliberate re-read from seq 0 into the **same** table is now guaranteed to duplicate, so replays must go to a separate target (M10's `replay_into`).

## ADR-018: Crash tests kill real processes (M12)
**Context:** M6/M7 crash tests raised exceptions inside one Python process. An exception runs `finally` blocks, unwinds open transactions and keeps the interpreter's state; a real crash does none of that.

**Decision:** `crashtest.py` runs the pipeline in a **child process** that dies by `os._exit(137)` at named points: monkeypatched hooks around `begin_batch`, the catalog's `commit_table` (before and after), `_set_checkpoint` (inside the SQLite transaction), `finish_batch`, and the first bisection part. Three more cases are killed by the parent with a real `SIGKILL` once the ledger reaches a batch. A fresh child restarts on the same files. The parent checks five invariants (no duplicate, no loss, nothing invented, settled progress, same projection as an uncrashed run) and reports orphans.

**Why:** it tests what the OS and SQLite actually leave on disk. It also found something the in-process tests couldn't show: SQLite's rollback of a half-done transaction on the next open (`mid_state_txn`).

**Limits:** it can't simulate power loss (fsync semantics), a full disk, or two concurrent consumers. Kill points are chosen by us, plus 3 timed kills; it isn't exhaustive. Runs 4 children at a time (about 133 MB each), about 10 s.

## ADR-019: Keep `synchronous=FULL` without `fullfsync` (M12)
**Measured:** OFF 17,303 / NORMAL 14,520 / FULL 10,162 / FULL + `fullfsync` **250** commits per second on this Mac (median of 3 × 1,000).

**Decision:** keep FULL without `fullfsync` for this project, and document it. The guarantee we test is "survives process and kernel crashes". Power-loss durability can't be tested on a laptop, and paying 40× for an untested claim teaches the wrong habit.

**In production on macOS:** turn `fullfsync` on, and group several changes into one transaction if the 4 ms per commit is too slow. On Linux, plain `fsync` already reaches stable storage on most drives.

## ADR-020: Fencing with an OS lock plus an epoch token (after M12)
**Context:** ADR-012 *assumed* one consumer process per name. Your M12 Q1 answer asked what happens when that assumption breaks.

**Decision:**
1. **Mutual exclusion:** `run()` holds `flock(LOCK_EX | LOCK_NB)` on `<state.db>.<consumer>.lock` for its whole duration. A second holder gets `ConsumerBusy` before reading anything (the crash harness exits 75).
2. **Fencing token:** acquiring bumps `consumer_leases.epoch` (also recording pid, host and time). The StateStore remembers its epoch, and `begin_batch`, `finish_batch`, `record_batch` and recovery's resolutions check it **inside** their transaction. A mismatch raises `Fenced`.
3. **Position reload:** after taking the lease, the pipeline always reloads its checkpoint and next batch number, because `__init__` read them before the lease was held.

**Why a lock, not a heartbeat lease:** on one machine the kernel knows exactly whether the holder is alive. The lock is freed the instant the process dies (even `kill -9`, tested), and is kept while it's merely paused. A timed lease would have to guess, and a wrong guess is exactly what creates zombies. Distributed systems use timed leases because they *can't* know; that's when tokens become essential.

**Why a token as well:** it guards what the lock can't: a deleted or recreated lock file (two inodes, two "holders"), or a file system that doesn't honour `flock`.

**Measured without fencing** (lock and token disabled, second consumer started after the first's 2nd batch, 3 runs): the second consumer crashed with `IntegrityError` every time and the data stayed correct. Both computed the same next batch number, and the ledger's `UNIQUE(batch_id)` refused the second. That protection was accidental: it depends on both deriving identical batch IDs.

**Limits:**
- The token doesn't reach the Iceberg commit. A superseded holder that already passed `begin_batch` can still commit that one batch; its state write is then refused, and the successor's recovery settles it (tested).
- It's safe because the lock stops a successor from starting while the old holder lives. Closing it fully would need the sink to check the token atomically with its commit, as Kafka brokers do with producer epochs.
- `SqliteQuarantine` writes aren't fenced; they're idempotent.

## ADR-021: Human conflict decisions are events in the log (after M12)
**Context:** M8 marks two different payloads for one version as `CONFLICT` and never guesses. In your M10 Q2 answer you pointed out that a real company resolves these by hand, and a hand fix made only in the lakehouse disappears on replay.

**Decision:**
- Contract **v3** adds one event type, `CONFLICT_RESOLVED` `{resolves_version, chosen_event_id, reason, decided_by}`. That's an add-only change, and `check_contract_change(v2, v3)` returns no violations.
- `opdb.record_conflict_resolution()` writes it through the outbox like any change: the package version + 1, status unchanged, one transaction.
- **Projections** treat it as a *control event*:
  - `status_versions` holds facts only; `resolutions` holds the latest decision per (package, version).
  - `effective_versions` keeps only the chosen content at a decided version, and only if the chosen event really is one of that version's events.
  - `current_status` takes its status from the highest *fact* version.
  - Two new views: `resolved_conflicts` and `unmatched_resolutions`. Two new `delivery_metrics` columns: `conflicts_resolved` and `resolutions_unmatched`.
- **The window watermark ignores decisions.** They're stamped when someone decided, and would otherwise finalise every open window at once.

**Why it's safe:**
- A decision can't create a fact, only choose among delivered ones, and an unmatched decision changes nothing.
- The projection is still a pure function of the events: same result in any arrival order (tested), and a rebuild equals incremental.

**Measured (demo):**
- **Decisions:** 40 conflicting versions (5 at a current version, 35 in history), 40 decisions, 0 conflicts left, delivered 473 → 476.
- **Windows:** one FINAL day restated with the same 156 packages but `avg_hours` 19.1177 → 19.0587, because two delivered packages had their *version 1* in conflict, so their start time, and hence their delivery hours, only became known after the decision.
- **Replay:** after the decisions, a replay into a separate table equals the main line on `current_status` and `delivery_facts`. Before this ADR, the main line kept CONFLICT while the replay didn't.

**Consequences:**
- M10's "too-new producer" example moved from v3 to v4.
- The validator now rejects a known event type used with a version that lacks it (`BAD:event_type`). Before, it silently skipped payload validation.
- `PublishReport` restatement reasons now name what changed (`avg_hours`, `revoked`), not only counts.

## ADR-022: Producer clock skew: simulate per hub, detect, and an opt-in robust watermark (after M12)
**Context:** `event_time` is stamped by the producer's clock. M9's watermark is `max(event_time) − 1 h`, so one device whose clock runs ahead can finalise every open day at once.

**Decision:**
- **Generator:** `clock_skew=(("HUB-EAST", 5.0), …)`. Scans at that hub are stamped `true time + offset`; recording order and entity versions follow true time. It draws no random numbers, so existing seeds are unchanged. Only hubs, because only hub scans carry a location.
- **Detection** (projection views):
  - `fact_sequence`: facts in version order.
  - `time_reversals`: event time going backwards between consecutive versions.
  - `clock_skew_estimates`: per hub, (median gap in − median gap out) / 2, flagged when |estimate| ≥ 1 h.
- **Watermark:** `WindowPolicy(watermark_by="source_median")` = the median over sources (each location, plus one bucket for no location) of each source's latest event time, minus the delay. The default stays `max`.

**Measured** (600 packages, `clock_skew_demo`):

| | |
|---|---|
| Statuses and delivery times | identical with or without skew |
| Time reversals | 0 → 199 |
| Estimates | HUB-EAST +5.42 h (true +5), HUB-WEST −3.36 h (true −3), honest hubs within 0.17 h. The ~0.4 h overshoot comes from journeys where both skewed hubs are adjacent |
| Runaway hub (+30 days) | `max` jumped to December 6; `source_median` didn't move |
| Sliced publishing, runaway | `max` produced 11 restatements vs 2 for `source_median` (the same as with honest clocks); latest numbers converged under both |

**Why `source_median` isn't the default:**
- With honest clocks it trailed `max` by about 43 h at the end of the data, because hubs scan mid-journey and go quiet before the last deliveries (source *idleness*). That left 2 of 4 days PROVISIONAL, where `max` finalised all 4. It also gained nothing there: 2 restatements either way.
- So it's a trade: robustness to bad clocks for later finality.
- Stream processors (Flink) take the *minimum* over sources plus an idleness timeout. A median tolerates a minority of bad sources without needing a timeout.

**Not done:** correcting skewed stamps (that needs a fix at the device, or a correction from the source); device-level attribution (needs a device ID in the contract); per-step baselines for the estimator on real data.
