# Failure diary

Real and simulated failures: what happened, why, and what changed.

## 2026-12-01 — M1: dual write loses an event (simulated, on purpose)
- **What:** `naive_record_status_change` committed `PKG-000001 → PICKED_UP (v2)`, then "crashed" before inserting the outbox row.
- **Evidence:** `data/m01/naive.db`. `packages` is at v2, but `outbox` only has v1. The orphan check query returns `('PKG-000001', 2)`.
- **Impact:** downstream would never learn about the pickup. Delivery metrics would be silently wrong, with no error anywhere.
- **Fix:** transactional outbox (ADR-001). The same crash in `record_status_change` rolls back both writes. Pinned by the tests `test_naive_dual_write_loses_an_event` and `test_crash_before_commit_leaves_no_trace`.

## 2026-12-01 — Setup note
- A virtualenv can't be moved (its scripts store absolute paths). It was created in the wrong folder and had to be rebuilt in `Project 3`.

## 2026-12-01 — M2: "durable" commits that are suspiciously fast
- **What:** the generator ran about 8.5k separate `BEGIN IMMEDIATE … COMMIT` transactions with `synchronous=FULL` in 0.88 s, about 0.1 ms per commit. A real flush to the drive usually takes much longer.
- **Why:** on macOS, `fsync()` hands the data to the drive but doesn't force the drive to empty its cache. SQLite only does that with `PRAGMA fullfsync=ON` (`F_FULLFSYNC`).
- **Impact:** commits survive a *process* crash (our test model), but not necessarily a *power cut*.
- **Action:** narrowed the durability claim in the README assumptions; benchmark `fullfsync` on vs off in M12. Lesson: when a measurement looks too good, find out why before you believe it.

## 2026-12-01 — M2: a late event makes the package look stuck
- **What:** in `data/m02/run_a`, `PKG-000101` v4 `OUT_FOR_DELIVERY` arrived at position 82, but v5 `DELIVERED` was held until position 564.
- **Impact (preview):** a naive "latest arrival wins" status would say *out for delivery* for about 480 arrivals, and the delivery would be counted in the wrong hour. M8 and M9 must handle this.

## 2026-12-01 — M3: backpressure metric read 0 while the producer was blocked
- **What:** `test_backpressure_bounds_the_queue` failed. `producer_blocked_s == 0.0` even though the queue was full.
- **Why:** blocked time was only added when `put(timeout=0.1)` gave up. Waits shorter than 0.1 s, which were all of them here, were never counted.
- **Fix:** try `put_nowait()` first. If the queue is full, time the actual wait with `time.monotonic()`. Lesson: a metric that only counts at round-number boundaries hides exactly the small, frequent problems.

## 2026-12-01 — M3: the sink had *more* event_ids than the outbox
- **What:** the first version of `test_bounded_run_stops_and_delivers_everything` expected sink IDs == source IDs and failed because of extra IDs.
- **Why:** the extras are **conflict** deliveries: new `event_id`, existing `(package_id, entity_version)`, valid shape. They pass validation.
- **Lesson:** "no event lost" means sink ⊇ source, not sink == source. Dedupe by `event_id` (M6) won't remove conflicts; the M8 projection must. The test now states both facts.

## 2026-12-01 — M3: every run re-reads the whole outbox (open until M6)
- **What:** the demo's watch run read seq 1..2100 even though runs 1 and 2 had already read 1..2000.
- **Why:** `last_outbox_seq` lives only in memory. A restart is the same as starting from zero, so everything is delivered again.
- **Planned fix:** persisted checkpoints (M6), plus a safe ordering of "Iceberg commit vs checkpoint save" (M7).

## 2026-12-01 — M4: day-partitioned append refused: `pyiceberg_core needs to be installed`
- **What:** the first prototype append to a `day(event_time)`-partitioned table failed inside the writer thread with `NotInstalledError`.
- **Why:** in PyIceberg 0.12, computing transform partitions while writing uses the Rust package `pyiceberg-core`, an optional extra.
- **Fix:** depend on `pyiceberg[...,pyiceberg-core]==0.12.0` (installed core 0.10.1). Found in a scratch prototype *before* writing the module, which is the cheap place to find it.

## 2026-12-01 — M4: DuckDB 2.0 broke two habits from older tutorials
- **What 1:** `con.sql("…").fetchone()` raised `Relations no longer have fetchone()`.
- **What 2:** `con.execute("…").fetchone()` worked, but the *next* query raised `ResourceInUseException: connection has an unfinished result`.
- **Why:** DuckDB 2.0 made relations lazy (each call re-runs the query) and requires a result to be read to the end before the connection is reused.
- **Fix:** `con.execute(q).fetchall()`, or `con.sql(q)` just for display. **Side lesson:** my first rerun piped output through `grep`, which hid the traceback and made it look like the program stopped silently. When something "dies without a trace", capture stderr to its own file.

## 2026-12-01 — M4: a crash mid-commit leaves orphan Parquet files (expected, open until M11)
- **What:** making `commit_table` fail on purpose left 26 Parquet files on disk, while only 24 are referenced (`inspect.files()`).
- **Impact:** no wrong answers, because readers follow the snapshot, not the folder. It does waste disk.
- **Plan:** orphan-file cleanup in M11 (delete unreferenced files older than a safety margin, never newer ones, because those could belong to a commit still in progress).

## 2026-12-01 — M5: a code bug got quarantined as "poison data", every row of it
- **What:** after adding the `part=` argument to sinks, an old test sink without that parameter raised `TypeError` on every write. `TypeError` was classified *permanent*, so the pipeline bisected each batch down to single rows and quarantined **all** of them, with no error raised.
- **Why it's dangerous:** an outage looked like "lots of bad data". The quarantine filled with good events, the raw table stayed empty, and nothing alerted anyone.
- **Fix:** (1) `TypeError`, and anything else unrecognised, is now **unknown**, so the pipeline stops. (2) A poison budget: if the sink rejects more than 50% of a batch, or more than 20 rows in a run, the circuit opens. Tests: `test_code_bug_in_sink_stops_instead_of_quarantining_everything`, `test_systemic_permanent_failure_opens_the_circuit`.
- **Lesson:** a quarantine must only catch problems that are *specific to the data*. Default to stopping.

## 2026-12-01 — M5: contract allowed entity_version > int64
- **What:** while choosing a realistic poison example: the Iceberg column is `long` (int64), but the v1 validator only checked `>= 1`. A version of 2^63 would pass the contract and then fail the sink.
- **Fix:** the contract now enforces `1 <= entity_version <= 2^63-1` (`test_contract_now_bounds_entity_version_to_int64`). Lesson: every sink-level rejection points to a rule the contract is missing.

## 2026-12-01 — M5: bisection is correct but commit-hungry
- **Measured:** 2 poison rows in 200-row batches produced 15 sub-batch commits (`b000009.0.1.1.0.1.0.1.1`…) and 15 splits.
- **Impact:** more snapshots and small files (see the M4 small-files note). Acceptable while poison is rare, which the breaker enforces. A dry-run check is the improvement noted in ADR-010.

## 2026-12-02 — M5: the "hanging" demo was the Mac sleeping
- **What:** the M5 demo seemed to hang for 5 to 17 minutes, twice, but always exited 0 with correct output. A 120 s `alarm` never fired.
- **Why:** the machine went to sleep. Wall-clock time (`date +%s`) kept counting, but the alarm timer and the process were paused. Five more runs took 3.0 to 3.3 s, and three test-suite runs passed 79/79.
- **Lesson:** measure durations with `time.monotonic()`, as the pipeline metrics do. And before you chase a deadlock, check whether time itself stopped.

## 2026-12-02 — M6: the restarted transport reused "random" event IDs
- **What:** the first full M6 demo quarantined 6 rows as `DUPLICATE_CONFLICT`, e.g. `PKG-000267 v5 DELIVERED` under an `event_id` first seen in batch 1 for a different package. None of these IDs exist in the outbox.
- **Why:** they were the transport's *conflict copies*, whose IDs come from the chaos RNG. On restart the transport was rebuilt with the **same seed**, so it issued the same sequence of IDs again, attached to different events.
- **Who caught it:** the new `content_sha` check. Plain `event_id` dedupe would have **silently dropped** those deliveries as "duplicates".
- **Fix:** derive the transport seed from the resume position (fresh runs are unchanged, so M2's hashes still match). Regression test: `test_restart_does_not_reuse_transport_ids`.
- **Real-world lesson:** never reseed an ID generator deterministically on restart. Use `uuid4` from the OS, or IDs that include a durable component.

## 2026-12-02 — M6: the checkpoint lagged 1,193 rows behind the reader
- **What:** after the power cut at batch 6, the reader had read to seq 1,325 but the checkpoint was at seq 132.
- **Why:** an early outbox row was among the "late" deliveries (held for 300–1,500 positions). The low watermark can't pass it until it is written.
- **Impact:** a correct but expensive restart: 1,868 rows re-read and 905 dropped as already seen.
- **Options, not taken yet:** smaller `late_max`; or park late events in durable storage so the checkpoint can move past them. That is the idea behind Kafka's separate retry topics, and the reason Flink keeps state in its checkpoints.

## 2026-12-02 — M6: crash between the Iceberg commit and the state commit duplicates a batch (open until M7)
- **Evidence:** `data/m06/gap`. Batch 4 committed to Iceberg, then the process died before `record_batch()`. The restart re-delivered and rewrote it: 200 event_ids stored twice, and snapshot history shows `raw_ingest-b000004` **twice**.
- **That duplicate batch_id is the clue for M7:** Iceberg already records which batches it committed.

## 2026-12-02 — M7: the M6 gap is closed, and two old tests had to change
- `test_crash_between_sink_commit_and_state_commit_duplicates_until_m7` asserted 50 duplicates. Since M7 it is `…_is_recovered_since_m7` and asserts **0**, plus a `RECOVERED_COMMITTED` resolution.
- The test also had a modelling flaw: the restart used a **new** in-memory sink, which can't remember earlier commits. A real table persists, so the restart must reuse the same sink object.
- `test_iceberg_crash_and_resume…` expected batch 6 to be rewritten under the same number. Since M7 an aborted number is **never reused**, so the rewrite is batch 7.

## 2026-12-02 — M7: proving the tests can fail (mutation check)
- All 16 M7 tests passed on the first run, which is exactly when to be suspicious.
- With recovery switched off: **7 failed**. With retries blind to evidence: **3 failed**. The tests guard the protocol.

## 2026-12-02 — M7: the cost of a retry without evidence, measured
- An error raised *after* a successful commit (for example, the connection dropping just after the commit) made the retry commit batch 1 **again**: 183 event_ids stored twice, exactly batch 1's size. The dedupe index can't help, because it runs *before* the write.
- With the evidence check: 0 duplicates. Lesson: retries need an idempotency key at the target, not only at the source.

## 2026-12-02 — M7: another apparent hang = idle sleep on battery
- The demo "ran" for more than 5 minutes. `pmset -g log` showed `Entering Sleep state due to 'Idle Sleep' … 593 secs`. Same cause as the M5 entry. Long background runs on battery need `caffeinate -i <command>`.

## 2026-12-02 — M8: the "order by event time" bug was caught by only one test
- **Mutation check:** replacing "highest version" with "latest event_time" failed **1** of 14 tests (`test_version_beats_event_time`). Hiding conflicts failed 2, and dropping the payload from `content_sha` failed 4.
- **Why so few:** the generator never produces clock skew; event time always rises with version. So the whole-pipeline tests can't tell the two rules apart.
- **Action:** keep the targeted skew test. A note for M10/M12: add optional scanner clock skew to the generator so the integration tests also cover it.

## 2026-12-02 — M8: the demo first read the warehouse folder directly
- The first "out-of-order package" query used `read_parquet(lake/**/*.parquet)`, which would include **orphan files** from failed commits (M4), and failed anyway because raw Parquet has `payload`, not `status`.
- **Fix:** read through the Iceberg snapshot (`table.scan().to_arrow()`). Rule: never treat a table format's folder as the table.

## 2026-12-02 — M8: 239 delivered in the lakehouse vs 243 in the source
- **Investigated, not a bug:** the 4 missing are exactly the CONFLICT packages whose true status is DELIVERED (`PKG-000058`, `-066`, `-116`, `-355`). Nothing is counted as delivered that wasn't. This is the documented cost of ADR-013.

## 2026-12-02 — M9: "drop late data" looked almost right, by accident
- **Measured:** for 11-03, the drop-after-close policy reported 79; truth was 80; our restated value was 78 (the gap is the 2 truly-delivered CONFLICT packages, M8 policy).
- **Decomposition:** the 79 *kept* 3 deliveries later corrected to EXCEPTION (`PKG-000009`, `-044`, `-154`) and *missed* 2 late-reported deliveries (`PKG-000092`, `-244`). Wrong by +3 and −2, which looks like −1.
- **Lesson:** a total close to the truth proves nothing. That is why every published version stores its package list and every restatement records `added` and `removed`.

## 2026-12-02 — M9: the data had no late data that mattered until the generator learned to delay scans
- **Before M9:** the outbox was in event-time order, and the transport's late events were released at the end of each run, *before* publishing. So no window could ever be reopened, and window logic would have looked correct untested.
- **Fix:** an opt-in `GenConfig.p_late_delivery_report` (scanner offline 2–30 h). Only DELIVERED scans are delayed, so versions stay contiguous, and corrections are recorded after the late delivery. It is off by default, so the M2 hash is unchanged (`7495e1bd58bbf582`).
- **Plus** `PipelineConfig.max_outbox_seq`, to replay "time passing" in slices.

## 2026-12-02 — M9: a revision metric that read 300% for every policy
- Computing "revision = |final − first published| / first published" from `published_*.duckdb` gave ~298% for 0 h, 12 h and 48 h alike.
- **Why:** a day's first publication happens while the day is still in progress, so the metric measured *normal growth* of an open day, not revisions.
- **Fix:** measure from the first FINAL version, and count package churn instead of count change. Result 12 / 6 / 0 packages (vs Δcount 4 / 2 / 0). Lesson: check a metric's denominator against what it is supposed to mean.
- Also: DuckDB 2.0 rejects `x -> expr` lambdas ("Deprecated lambda arrow"); use `lambda x: expr`.

## 2026-12-02 — M10: Iceberg happily dropped the `payload` column
- **Prototype finding:** PyIceberg refused `string → long` and a new required column, but **accepted** `delete_column("payload")`. In Iceberg terms that's a compatible change.
- **For us** it would break every projection (they parse `payload`) and make replays lossy. Our incremental reader also matches columns by name, so even a *rename* would read as NULL.
- **Fix:** an add-only policy in our own code (`add_optional_column`, `check_table_change`). Lesson: "compatible" depends on what your readers rely on.

## 2026-12-02 — M10: a mutation that survived (`union_by_name`)
- Removing `union_by_name` from the incremental Parquet read failed **0** tests.
- **Investigated:** DuckDB without it takes the *first* file's columns. That only breaks a query selecting a column that older files lack. We never do: each read covers one snapshot (one schema), and the weight is read from the payload.
- **Decision:** keep it as a documented safety net and fix the code comment, which had overstated its role. A surviving mutation means either a test gap or code that isn't load-bearing; here it was the second.

## 2026-12-02 — M10: two test/demo bugs found before they misled anyone
- A test named temp databases with `id(cfg)`. Python reuses object IDs, so two runs wrote into the **same** file (`UNIQUE constraint failed`, flaky). Fixed with explicit names.
- The demo printed "main table snapshot unchanged: True" by comparing main with the *replay* table, which is trivially true. Fixed to compare main's snapshot before and after the replay.

## 2026-12-02 — M11: 183 files left after "maintenance" for 4 data files
- **What:** after compact + expire(`keep_last=5`) + orphan cleanup, the table folder still had 82 Parquet and 84 manifest files.
- **Why:** the 4 older snapshots kept by `keep_last=5` were taken *before* some days were compacted, so they still reference the small files (98 data files referenced by *any* snapshot vs 4 by the current one). Correct behaviour: those snapshots must stay readable.
- **Measured:** `keep_last=1` then orphan cleanup took the folder to 21 files / 1,184 KB.
- **Lesson:** retention, not compaction, decides how much disk you get back.

## 2026-12-02 — M11: my own wiring mistakes, caught before commit
- The first `batch_committed` log field `commit_ms` measured the time *since* the commit, not the sink write. Replaced by `sink_write_ms`.
- A leftover placeholder loop referenced a non-existent attribute. All 157 tests passed anyway, because the code path built a mapping that was never read. Lesson: green tests don't prove dead code is harmless; reading the diff does.
- The demo's run helper used the pipeline's in-memory quarantine, then queried `state.db` for a `quarantine` table that didn't exist (`no such table`). Now it passes a `SqliteQuarantine`.

## 2026-12-02 — M11: tests that didn't test what they claimed
- The log-rotation test never rotated: 1,000 events produce about 10 KB, under its 50 KB limit. The test now uses a 3 KB limit and asserts that it rotated.
- It then read the rotated files in name order (`events.jsonl`, `.1`, `.2`), which puts the *newest* first. They are now read oldest-first.
- An expiry test expected 30 new rows but got 31, because the default transport invented one conflict copy. It now uses a transport with no conflicts.

## 2026-12-02 — M11: 1,106 s wall time for 19 s of CPU
- `caffeinate -i` only prevents *idle* sleep. The power log shows `Entering Sleep state due to 'Maintenance Sleep'` on battery. Use `caffeinate -i -s` (and AC power) for long runs. Benchmark with CPU time or `time.perf_counter()` around the work, never the outer wall clock.

## 2026-12-02 — M12: the M11 dedupe pruning rule could duplicate data
- **What:** M11 pruned `seen_events` to "the last N batches". Your Q2 answer questioned whether the window and the checkpoint lag measure the same thing. They don't: lag is in outbox positions, the window is in batches of written IDs (about 95 per batch, not 100).
- **Proved:** with late events holding the checkpoint back, crash at batch 8, prune by count (keep 2), restart → duplicate rows in Iceberg (`test_count_based_pruning_would_duplicate[by_count_UNSAFE]`).
- **Fix:** prune only `outbox_seq ≤ checkpoint` (ADR-017).
- **Lesson:** a retention window must be expressed in the same units as the thing that replays. Here that's the checkpoint, not time or count.

## 2026-12-02 — M12: projections hid 36 duplicate rows
- **What:** a mutation (recovery ignores evidence) made the crash matrix write 18–36 duplicate rows per case, but the projection fingerprint still matched the uncrashed run.
- **Why:** identical duplicates collapse into one version in `proj_versions`, so `current_status` can't see them.
- **Lesson:** check effectively-once on the **raw** table (count per `event_id`). A downstream check that looks right proves nothing about the layer below. Invariant I1 does this.

## 2026-12-02 — M12: README errors found while adding M12
- The guarantees "table" had blank lines between milestone groups. In GitHub Markdown a blank line ends a table, so everything after M3 rendered as plain text with pipes. Fixed by giving each group its own header row.
- The sequence diagram claimed the snapshot properties carry `max_seq`. The code writes `pel.batch_id` and `pel.rows`. Fixed the diagram.
- **Lesson:** docs drift like code. Re-read them against the code before each push.

## 2026-12-02 — After M12: my prediction about two consumers was wrong
- **What I claimed** (M12 Q1 mentor notes): two consumers with the same name would both write the same events, giving duplicates.
- **What happened** (fencing disabled, second consumer started after the first's 2nd batch, 3 runs): the second consumer crashed with `IntegrityError: UNIQUE constraint failed: batch_ledger.batch_id`. Data stayed correct (600 rows, 0 duplicates, 0 missing).
- **Why:** M7's never-reused batch numbers plus `UNIQUE(batch_id)`. Both computed the same next number, and `seen_events` stopped re-writes of rows the first had already recorded.
- **Lesson:** run the experiment before teaching the outcome. The protection was real but accidental (it relies on identical batch IDs), so fencing is still needed, but for a more precise reason than I gave.
- **A first attempt at the experiment** started both consumers at once; one crashed creating the Iceberg catalog (`table iceberg_tables already exists`) before reading any data. Racing *startup* is a different failure from racing *ingest*.

## 2026-12-02 — After M12: two sinks with the same run_id
- A fencing test ran two consumer names with two `ListSink()`s, both defaulting to `run_id="list"`. Both generated `list-b000001`, and the ledger's `UNIQUE(batch_id)` refused the second (fails closed). Fixed the test (`ListSink(run_id="audit_copy")`).
- **Lesson:** batch IDs must be unique across consumers, not just within one. The constraint enforces it; a sink's `run_id` should be its consumer name.

## 2026-12-02 — After M12: the dedupe index was shared by every consumer (since M6)
- **What:** `seen_events` had `PRIMARY KEY (event_id)`, and `lookup()` didn't filter by consumer. A second consumer name on the same `state.db` saw the first one's IDs as "already written" and **silently wrote nothing** (`valid=0`, no error).
- **How it surfaced:** `test_different_consumer_names_run_side_by_side` (fencing) failed on one run in the CONFLICT_RESOLVED work. It had passed before only because the faster consumer happened to finish second. A timing-dependent pass is a bug report you haven't read yet.
- **Fix:** key by `(consumer, event_id)` and pass the consumer to `lookup()`. Old tables are rebuilt once in one transaction (SQLite can't `ALTER` a primary key). There's now a deterministic test that doesn't depend on timing.
- **Lesson:** "idempotent per consumer" was assumed everywhere and checked nowhere, because no test put two consumers on one state file until fencing.

## 2026-12-02 — After M12: the validator skipped checks for a type its version didn't have
- **What:** `validate()` looked up the payload spec for (version, type). If the type was real but absent from that version, the spec was `None`, and the payload was **accepted without any checks**. Harmless while every version had the same types; adding `CONFLICT_RESOLVED` in v3 would have let a v1 `CONFLICT_RESOLVED` with any payload through.
- **Fix:** `BAD:event_type` when the type isn't in its version's spec (tested, mutation-checked).

## 2026-12-02 — After M12: a test that couldn't fail, and a restatement nobody could read
- `test_a_decision_about_an_old_version_does_not_roll_status_back` survived the exact mutation it was written for. It gave the decision version 3 while a later fact had version 4, which can't happen through the outbox (a decision takes the *next* version). With version 5 it fails under the mutation as it should.
- The demo's restatement read "156 → 156 delivered (+0 −0)": a FINAL day was restated with nothing visibly changed. The real change was `avg_hours` (two packages' start times became known when their version 1 was settled). Restatement reasons now name the field that changed.

## 2026-12-02 — After M12: clock skew work
- **The robust watermark has a price I didn't expect to be that large.** With honest clocks, `source_median` trailed `max` by about 43 h at the end of the data (hubs go quiet before the last deliveries), leaving half the days provisional. That's why it's opt-in (ADR-022), not the default.
- **A surviving mutation:** removing the "facts only, no corrections" filter from `fact_sequence` failed no test. In this generator a correction is always stamped later and has no hub, so the filter isn't load-bearing. Kept, with a comment saying so (like M10's `union_by_name`).
- **I repeated an old mistake and caught it:** a new test named temp files with `id(...)`, the exact pattern from the M10 entry (Python reuses object IDs). Renamed to explicit names before committing.

## 2026-12-02 — After M12: the latency benchmark
- **The simulated transport delays by event count, not by time.** Its reorder buffer releases a delivery only after up to 20 *later* positions are read. At 400 events/s that's 0.05 s; at 2.8 events/s it's up to 7 s, and "late" holds of 300–1,500 positions last until the run stops (max 37.9 s measured). Measuring latency with chaos on would have reported the simulation. Chaos is off for the benchmark, with one row showing the effect.
- **My first "designed worst case" left out the commit time**, so every case seemed to beat its own bound. With commit p95 added, the maximum matches within 0.01 s in 4 of 5 cases. The exception is a real but small overhead at very short waits, not yet investigated.
- **My first snapshots-per-hour figure divided by the drain time too**, so it read 779/h for a 4 s cadence (900/h). It now divides by producing time only.
