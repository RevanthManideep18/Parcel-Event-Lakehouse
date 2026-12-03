# Parcel Event Lakehouse

An **outbox-based, single-machine micro-batch system** for parcel events, built as a learning project.
It keeps **current package status** and **reliable delivery metrics** correct even when events arrive
duplicated, late, out of order, malformed, or revised.

What it is **not**: WAL-based CDC, a Kafka replacement, or proof of distributed exactly-once delivery.
Every guarantee we claim is listed in [Guarantees](#guarantees-and-assumptions) and backed by a test.

## Stack (verified 2026-12-01 against PyPI and installed APIs)

| Component | Version | Role |
|---|---|---|
| Python | 3.14.6 | language |
| SQLite (stdlib `sqlite3`) | 3.53.3 | operational DB + outbox + checkpoints |
| PyIceberg `[sql-sqlite,pyarrow,duckdb,pyiceberg-core]` | 0.12.0 (+ pyiceberg-core 0.10.1) | Iceberg tables with a local SQLite catalog; `pyiceberg-core` is required to write day-partitioned tables |
| PyArrow | 26.0.1 | in-memory columnar batches, Parquet |
| DuckDB | 2.0.1 | projections and metrics |
| pytest | 9.2.0 | tests |

No Docker, Kafka, Spark, cloud, credentials, or always-running services. Everything lives under `data/`.

## Architecture

```mermaid
flowchart LR
    subgraph OP["Operational side (SQLite: data/op.db)"]
        APP["Parcel app<br/>record_status_change()"] -->|"ONE transaction"| PK[(packages)]
        APP -->|"same transaction"| OB[(outbox)]
    end
    GEN["Seeded chaos generator<br/>dups / late / out-of-order /<br/>malformed / revised"] --> APP
    OB -->|"bounded producer<br/>reads by outbox_seq"| Q[["bounded queue<br/>(backpressure)"]]
    Q --> C["micro-batch consumer<br/>validate · dedupe · stamp ingestion_time"]
    C -->|"bad events"| QU[(quarantine)]
    C -->|"append + batch_id in<br/>snapshot properties"| ICE[("Iceberg raw_events<br/>catalog: data/catalog.db<br/>files: data/warehouse/")]
    C -->|"after commit"| CK[(checkpoints<br/>SQLite)]
    ICE --> DD["DuckDB projections<br/>current_status · delivery_metrics<br/>event-time windows"]
    ICE -->|"replay from snapshot"| RP["replay target<br/>(compare vs incremental)"]
    C -.-> OBS["logs + metrics"]
```

### Sequence: one event, end to end

```mermaid
sequenceDiagram
    participant App as Parcel app
    participant Op as SQLite op.db
    participant Prod as Producer
    participant Q as Bounded queue
    participant Cons as Consumer
    participant Ice as Iceberg (SQLite catalog)
    participant Ck as Checkpoint (SQLite)

    App->>Op: BEGIN IMMEDIATE
    App->>Op: UPDATE packages (v=n)
    App->>Op: INSERT outbox (v=n)
    App->>Op: COMMIT  (both or neither)
    Prod->>Op: SELECT outbox WHERE seq > checkpoint LIMIT k
    Prod->>Q: put(batch)  (blocks when full = backpressure)
    Cons->>Q: get(batch)
    Cons->>Cons: validate, dedupe, assign batch_id
    Cons->>Ice: append(rows with batch_id, snapshot_properties={pel.batch_id, pel.rows})
    Note over Cons,Ck: ⚡ crash window: Iceberg committed, checkpoint not yet
    Cons->>Ck: finish_batch: seen_events + checkpoint + ledger COMMITTED (one SQLite txn)
    Note over Cons,Ice: Before the append: begin_batch writes a PENDING intent (batch_id, planned rows).<br/>On restart: PENDING → ask Iceberg which rows carry that batch_id → COMMITTED / ABORTED / PARTIAL
```

SQLite and Iceberg are **two separate systems with no shared transaction**. Milestone 7 is all about that ⚡ gap.

## Learning milestones

| # | Milestone | Main concepts | Status |
|---|---|---|---|
| 1 | **Transactional outbox in SQLite** | transactions, atomicity, dual-write problem, entity versions | ✅ |
| 2 | **Event contract + seeded chaos generator** (≤10,000 events) | schema contracts, determinism, seeds, duplicates/late/out-of-order/malformed/revised | ✅ |
| 3 | **Bounded producer → queue → micro-batch consumer** | batching, bounded queues, backpressure, auto-stop vs explicit `--watch` | ✅ |
| 4 | **Raw events in a real Iceberg table** | catalog, metadata files, manifests, snapshots, commits vs a folder of Parquet | ✅ |
| 5 | **Validation, retry limits, quarantine** | poison messages, transient vs permanent errors, dead-letter path | ✅ |
| 6 | **Idempotent ingestion + persisted progress** | at-least-once delivery, dedupe keys, checkpoints | ✅ |
| 7 | **Crash between Iceberg commit and checkpoint** | durable batch identity, commit evidence, recovery protocol | ✅ |
| 8 | **DuckDB current-status projection** | ordering by entity version, equal versions, conflicting payloads, determinism | ✅ |
| 9 | **Event-time windows + late corrections** | event vs ingestion time, watermarks, lateness allowance, provisional results, recomputation | ✅ |
| 10 | **Schema evolution, time travel, replay** | optional fields, rejecting incompatible changes, snapshot reads, replay vs incremental | ✅ |
| 11 | **Observability + bounded resources** | backlog, throughput, delay, duplicates, rejects, failures, recovery; snapshot expiry, compaction | ✅ |
| 12 | **Hardening & delivery** | crash-test matrix with real process kills, checkpoint-safe dedupe pruning, benchmarks (incl. `fullfsync`), demo script, the PostgreSQL/Debezium/Kafka version | ✅ |

## Run it

```bash
python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
.venv/bin/pytest                        # all tests
.venv/bin/python -m parcel_lakehouse.m01_demo   # M1: dual write vs outbox (stops by itself)
.venv/bin/python -m parcel_lakehouse.m02_demo   # M2: generator -> chaos -> contract check, run twice
.venv/bin/python -m parcel_lakehouse.m03_demo   # M3: bounded run, backpressure run, 3 s watch run
.venv/bin/python -m parcel_lakehouse.m04_demo   # M4: pipeline -> Iceberg, inspect, time travel, crash mid-commit
.venv/bin/python -m parcel_lakehouse.m05_demo   # M5: quarantine, retries, poison isolation, fail-closed stops
.venv/bin/python -m parcel_lakehouse.m06_demo   # M6: crash, resume from checkpoint, no duplicates
.venv/bin/python -m parcel_lakehouse.m07_demo   # M7: crashes between Iceberg and SQLite, settled by evidence
.venv/bin/python -m parcel_lakehouse.m08_demo   # M8: projections vs the system of record, determinism, incremental vs rebuild
caffeinate -i .venv/bin/python -m parcel_lakehouse.m09_demo   # M9: daily windows published while data trickles in; restatements
caffeinate -i .venv/bin/python -m parcel_lakehouse.m10_demo   # M10: v1->v2 upgrade, rejected changes, time travel, replay vs incremental
caffeinate -i -s .venv/bin/python -m parcel_lakehouse.m11_demo   # M11: metrics/logs/health at 10k events; compaction, expiry, orphans

.venv/bin/python -m parcel_lakehouse.demo [--pause]   # the whole system in one ~3 s run (see docs/demo-script.md)
.venv/bin/python -m parcel_lakehouse.crashtest        # M12: kill real processes at 10 crash points, check invariants (~10 s)
# a second run with the same consumer name while one is running is refused: ConsumerBusy (fencing, lease.py)
caffeinate -i -s .venv/bin/python -m parcel_lakehouse.bench   # M12: benchmarks -> data/m12/bench/results.json (~1 min)
.venv/bin/python -m parcel_lakehouse.clock_skew_demo  # skewed scanner clocks: detection, and a watermark a runaway clock can't move
caffeinate -i -s .venv/bin/python -m parcel_lakehouse.latency_bench   # live producer + watch mode: exact end-to-end latency (~3 min)
```

## Guarantees and assumptions

Each claim says which milestone adds it. A claim counts only once a test proves it.

| Guarantee | Since | Test |
|---|---|---|
| A package state change and its outbox event commit together or not at all | M1 | `test_crash_before_commit_leaves_no_trace` |
| Every committed state version has exactly one outbox event | M1 | `test_every_state_version_has_exactly_one_event`, `UNIQUE(package_id, entity_version)` |
| One writer at a time, so entity versions are never reused or skipped | M1 | `test_second_writer_waits_for_write_lock` |
| Same seeds give byte-identical outbox events and deliveries | M2 | `test_generator_is_deterministic`, `test_chaos_is_deterministic` |
| Source events are capped at 10,000 per run | M2 | `test_generator_respects_bounds` |
| Every valid outbox event is delivered at least once, even with chaos | M2 | `test_every_clean_event_is_delivered_at_least_once` |
| The validator rejects bad input with a stable error code and never raises on it | M2 | `test_invalid_events_are_rejected_with_a_code` |
| The chaos layer holds at most `max_in_flight` deliveries in memory | M2 | `test_chaos_memory_is_bounded` |
| A bounded run always stops once the outbox is drained | M3 | `test_bounded_run_stops_and_delivers_everything` |
| Watch mode runs only when asked for, and stops on `stop()` or `watch_seconds` | M3 | `test_watch_mode_sees_new_rows_and_stops_on_request`, `test_watch_seconds_ends_watch_mode` |
| The queue never holds more than `queue_maxsize`; a full queue makes the producer wait | M3 | `test_backpressure_bounds_the_queue`, `test_unbounded_config_is_rejected` |
| A micro-batch never exceeds `batch_size`, and a partial batch flushes after `batch_max_wait_s` | M3 | `test_batches_never_exceed_batch_size`, watch test |
| A failure in either thread stops both; no hang, and the error is re-raised | M3 | `test_sink_failure_stops_both_threads_and_raises` |

| Guarantee | Since | Test |
|---|---|---|
| A micro-batch becomes visible in Iceberg all at once or not at all | M4 | `test_crash_before_catalog_commit_leaves_table_unchanged` |
| Each non-empty micro-batch is exactly one snapshot, with `batch_id` in its summary and in its rows | M4 | `test_pipeline_one_snapshot_per_nonempty_batch`, `test_batch_id_in_rows_matches_snapshot_property` |
| Any earlier snapshot can be read (time travel) | M4 | `test_time_travel_reads_earlier_snapshot` |
| The catalog survives a process restart | M4 | `test_catalog_persists_across_reopen` |
| At most 11 `metadata.json` files are kept | M4 | `test_metadata_files_are_bounded` |

| Guarantee | Since | Test |
|---|---|---|
| Every contract-rejected delivery is kept verbatim in the quarantine with its error codes | M5 | `test_contract_rejects_are_quarantined_not_dropped` |
| Re-quarantining the same input does not add rows (`seen_count` goes up instead) | M5 | `test_quarantine_is_idempotent_across_reruns` |
| Transient sink failures are retried with capped, jittered backoff, a limited number of times | M5 | `test_transient_sink_failures_are_retried_and_nothing_is_lost`, `test_retries_are_limited`, `test_backoff_is_capped_and_jittered` |
| When retries run out, the pipeline stops; it never skips data | M5 | `test_retry_exhaustion_stops_the_pipeline` |
| A permanent rejection quarantines only the poison rows; the rest of the batch is committed | M5 | `test_poison_rows_are_isolated_and_the_rest_committed`, `test_poison_isolation_with_real_iceberg` |
| "Unknown" failures (`CommitStateUnknownException`, code bugs) are never retried or quarantined: the pipeline stops | M5 | `test_classify`, `test_code_bug_in_sink_stops_instead_of_quarantining_everything` |
| A circuit breaker stops the run when too much of one batch is bad, or the quarantine grows too large | M5 | `test_systemic_permanent_failure_opens_the_circuit`, `test_flood_of_malformed_input_opens_the_circuit` |

| Guarantee | Since | Test |
|---|---|---|
| The checkpoint never moves past an outbox row that isn't fully handled, even with reordering and late events | M6 | `test_checkpoint_never_passes_an_unwritten_event`, `test_watermark_only_advances_over_contiguous_finished_seqs` |
| A restart resumes after the checkpoint, and batch numbers continue | M6 | `test_resume_reads_only_new_rows_and_continues_batch_numbers`, `test_second_run_reads_nothing_new` |
| An `event_id` is written at most once, across duplicates and across a crash *before* the sink commit | M6 | `test_duplicates_are_dropped_within_a_run`, `test_crash_before_sink_commit_then_restart_gives_exactly_one_copy`, `test_iceberg_crash_and_resume_has_no_duplicate_event_ids` |
| A reused `event_id` with different content is quarantined, not written | M6 | `test_same_event_id_with_different_content_is_quarantined`, `test_restart_does_not_reuse_transport_ids` |
| Seen event IDs and the checkpoint are recorded in one SQLite transaction | M6 | `test_record_batch_is_all_or_nothing` |
| A checkpoint ahead of the outbox (source reset) is refused | M6 | `test_checkpoint_ahead_of_source_is_refused` |

| Guarantee | Since | Test |
|---|---|---|
| A crash at any point between intent, Iceberg commit and state commit leaves exactly one copy of each event and loses none | M7 | `test_crash_matrix_exactly_one_copy_and_nothing_lost` (6 cases), `test_crash_between_sink_commit_and_state_commit_is_recovered_since_m7` |
| `CommitStateUnknownException` is settled by commit evidence (landed → success, not landed → retry) | M7 | `test_commit_state_unknown_is_resolved_by_evidence` |
| A retry never re-commits a batch that already landed | M7 | `test_error_after_a_successful_commit_is_not_retried_into_a_duplicate`, `test_without_evidence_the_same_error_would_duplicate` |
| Batch IDs are never reused, even after an abort | M7 | `test_batch_numbers_are_never_reused_after_abort` |
| Contradictory evidence stops recovery for a human; it never guesses | M7 | `test_stray_rows_under_a_batch_id_stop_recovery`, `test_pending_batch_with_an_evidence_blind_sink_is_refused` |

The M7 tests were mutation-checked: switching recovery off fails 7 of them, and removing the evidence check before retries fails 3.

**What this is not:** distributed exactly-once. These guarantees assume one consumer process per consumer name, one machine, and a sink whose evidence query reads its latest committed state. See the [recovery runbook](docs/recovery-runbook.md).

| Guarantee | Since | Test |
|---|---|---|
| Current status is decided by `entity_version` alone, not by arrival order, batching or event time | M8 | `test_out_of_order_arrival_still_gives_highest_version`, `test_version_beats_event_time` |
| Every non-conflicting package's status equals the operational DB's `packages` table | M8 | `test_current_status_matches_the_operational_database` |
| A version with conflicting content becomes `CONFLICT` (true status among the candidates) and is left out of delivery facts | M8 | `test_equal_version_different_content_is_a_conflict`, `test_conflict_at_an_older_version_keeps_current_status_but_flags_history` |
| The same events give byte-identical projections, whatever the arrival order, batching, duplicates or crash recovery | M8 | `test_same_events_any_arrival_order_any_batching_same_projection` |
| Incremental projection (only newly added files) equals a full rebuild | M8 | `test_incremental_equals_rebuild_after_many_runs` |
| A broken snapshot lineage or a non-append snapshot forces a rebuild instead of a wrong incremental | M8 | `test_broken_lineage_requires_rebuild`, `test_a_delete_snapshot_requires_rebuild` |

| Guarantee | Since | Test |
|---|---|---|
| A delivery is counted in the UTC day it *happened* (event time), whenever it arrived | M9 | `test_window_is_the_event_day_not_the_arrival_day` |
| A day stays PROVISIONAL until watermark ≥ day end + allowance, then becomes FINAL; the watermark never moves backwards | M9 | `test_provisional_until_watermark_passes_end_plus_allowance`, `test_watermark_never_moves_backwards` |
| Late data within the allowance updates provisional numbers; after close it appends a RESTATED version with the packages added/removed. Published versions are never edited | M9 | `test_late_within_allowance_updates_the_provisional_number_quietly`, `test_late_after_close_is_a_restatement_and_history_is_kept`, `test_correction_after_close_restates_and_removes_the_delivery` |
| However data trickles in, the latest published numbers equal one computation over all the data | M9 | `test_sliced_publishing_converges_to_the_full_recompute` |

| Guarantee | Since | Test |
|---|---|---|
| Contract v2 adds an optional field; v1 and v2 events flow together without quarantine; an event from a too-new version (v4 since contract v3 exists) is quarantined | M10 | `test_v2_with_and_without_the_optional_field_is_valid`, `test_mixed_v1_v2_stream_needs_no_quarantine`, `test_a_v4_event_from_a_too_new_producer_is_quarantined` |
| Incompatible contract versions (remove, retype, new required, optional↔required, narrowed range) are refused with reasons | M10 | `test_incompatible_changes_are_rejected_with_reasons` |
| The raw table only gains optional columns; type changes (Iceberg) and drops (our policy) are refused | M10 | `test_add_optional_column_is_idempotent_and_refuses_a_clash`, `test_iceberg_itself_rejects_a_type_change_and_our_policy_rejects_a_drop` |
| Time travel reads an earlier snapshot with its own schema and reproduces the projection as it was then | M10 | `test_time_travel_reads_the_old_schema_and_old_answers` |
| A replay of the outbox into a separate table equals the main line for every source event, without touching it | M10 | `test_replay_into_a_separate_target_matches_and_leaves_main_untouched`, `test_replay_again_is_a_no_op` |

| Guarantee | Since | Test |
|---|---|---|
| Every run reports backlog, throughput, end-to-end latency, event lateness, duplicates, rejects, retries, failures and recoveries; written to `run_metrics`, `metrics.prom` and a JSON event log | M11 | `test_run_report_backlog_latency_lateness_and_counts`, `test_failures_and_recovery_are_logged`, `test_prometheus_file_is_valid_text_format` |
| Observability is bounded: fixed-bucket histograms, rotated logs (≤ (backups+1) × max_bytes), pruned `run_metrics` | M11 | `test_histogram_is_fixed_size_and_quantiles_are_bucket_bounds`, `test_json_event_log_lines_and_rotation`, `test_run_metrics_table_is_pruned` |
| Compaction keeps every row; the projector skips balanced compaction pairs and still equals a rebuild; an unbalanced tagged overwrite forces a rebuild | M11 | `test_compaction_keeps_every_row_and_reduces_files`, `test_projector_skips_compaction_pairs_and_stays_correct`, `test_an_unbalanced_tagged_overwrite_still_forces_a_rebuild` |
| Expiry never removes a snapshot a consumer still needs; orphan cleanup deletes only unreferenced files older than a safety margin | M11 | `test_expiry_protects_the_consumer_position`, `test_orphan_cleanup_frees_disk_but_keeps_the_table_whole` |
| 10,000 events (the cap) leave no in-flight state; the queue stays within its bound | M11 | `test_ten_thousand_events_leave_no_in_flight_state` |

**Known, intended gap:** delivery counts are *understated* by unresolved conflicts, never overstated. In the demo, 239 delivered vs 243 in the source: exactly the 4 truly-delivered packages that are in `CONFLICT`.

| Guarantee | Since | Test |
|---|---|---|
| A real process killed (`os._exit` / `SIGKILL`) at any of 10 points (after intent, inside the Iceberg catalog commit, after it, inside the SQLite state transaction, after it, mid-bisection, during recovery, 3 random kills) restarts to: no duplicate `event_id`, nothing missing, nothing invented, no PENDING batch, checkpoint at the end, and the same projection as a run that never crashed | M12 | `test_crash_matrix` (25 child processes) |
| Dedupe entries are forgotten only when their outbox seq is at or below the checkpoint, so pruning can never cause a duplicate; the old count-based rule provably does | M12 | `test_count_based_pruning_would_duplicate[by_checkpoint]` vs `[by_count_UNSAFE]`, `test_checkpoint_pruning_bounds_the_index_and_keeps_a_margin` |
| A pre-M12 `state.db` is migrated in place; entries with an unknown seq are never pruned | M12 | `test_pre_m12_state_db_is_migrated_and_unknown_seqs_are_never_pruned` |
| **Fencing:** a second live process (or thread) with the same consumer name is refused at start (`ConsumerBusy`, exit 75) and changes nothing; a killed holder's lease is free at once; other consumer names run side by side | after M12 | `test_second_process_is_refused_while_the_first_runs`, `test_kill_releases_the_lease_at_once_and_the_successor_finishes`, `test_same_name_in_the_same_process_is_refused_too`, `test_different_consumer_names_run_side_by_side` |
| A holder whose epoch was superseded can't start a batch or move the checkpoint (`Fenced`); its successor settles the in-flight batch from evidence, with no duplicates | after M12 | `test_superseded_holder_is_fenced_and_its_successor_recovers`, `test_a_fenced_holder_cannot_start_a_new_batch` |
| A pipeline built while another run was active reloads its position after taking the lease (no stale checkpoint) | after M12 | `test_a_pipeline_built_while_another_ran_reloads_its_position` |
| Each consumer has its own dedupe index; two consumer names on one `state.db` don't starve each other (old files are rekeyed in place) | after M12 | `test_each_consumer_has_its_own_dedupe_index`, `test_old_dedupe_table_keyed_by_event_id_alone_is_rekeyed` |
| **Conflict decisions are events** (`CONFLICT_RESOLVED`, contract v3, compatible with v2): a decision settles a CONFLICT, the latest decision wins, it never becomes a status or rolls one back, a decision naming a missing event changes nothing and is reported, and arrival order doesn't matter | after M12 | `test_a_decision_settles_the_conflict_and_never_becomes_a_status_itself`, `test_the_latest_decision_wins_and_the_earlier_one_stays_as_history`, `test_a_decision_naming_a_missing_event_changes_nothing_and_is_reported`, `test_a_decision_about_an_old_version_does_not_roll_status_back`, `test_arrival_order_does_not_matter`, `test_v3_adds_only_a_new_event_type_so_it_is_compatible` |
| Decisions flow through the pipeline, make `current_status` equal the source for every package, and **survive a replay** into a separate table; a late decision doesn't move the window watermark | after M12 | `test_decisions_flow_through_the_pipeline_and_survive_a_replay`, `test_a_late_decision_does_not_move_the_event_time_watermark` |
| **Producer clock skew** (generator, off by default) shifts only the stamp of scans at the skewed hubs; ids, versions and outbox order are unchanged, and so is every package's status | after M12 | `test_skew_only_shifts_the_stamp_of_scans_at_skewed_hubs`, `test_status_does_not_depend_on_clocks` |
| Skewed hub clocks are detected: time reversals appear only with skew, and the per-hub offset estimate flags exactly the skewed hubs (within 0.75 h of the truth) | after M12 | `test_reversals_appear_only_with_skew`, `test_offset_estimates_find_exactly_the_skewed_hubs` |
| With `watermark_by="source_median"`, a runaway clock (+30 days) doesn't move the watermark or cause extra restatements; with `max` it does. Both converge to the same numbers | after M12 | `test_a_runaway_clock_moves_max_but_not_the_source_median`, `test_sliced_publishing_under_a_runaway_clock` |

The crash matrix was mutation-checked: making recovery ignore commit evidence turns 4 of 10 cases red, with 18–36 duplicate rows each, **while the projection stays identical**. Duplicates must be checked on the raw table. The fencing tests were mutation-checked too: removing the OS lock fails 2 of them, and removing the epoch check fails the other 2. So were the decision tests: 5 mutations (ignore decisions, let a decision count as the latest status, let decisions move the watermark, accept the type in any version, share the dedupe index) each fail 1–4 tests.

## Known limitations

- **Single machine.** One live process per consumer name is now *enforced* (fencing, ADR-020): an OS lock plus an epoch token checked in every state transaction. The token doesn't reach the Iceberg commit itself, and `flock` isn't reliable on network file systems, so keep `state.db` on a local disk.
- **Durability = survives process and kernel crashes**, tested by the crash matrix. On macOS, plain `fsync` doesn't flush the drive cache. Surviving power loss needs `PRAGMA fullfsync=ON`, measured at **40× slower** per outbox commit (0.1 ms → 4 ms, [benchmarks](docs/benchmarks.md)), and off by default (ADR-019). Power loss can't be tested here.
- **Maintenance assumes no writer is running.** The orphan safety margin only protects against mistakes.
- **Decisions choose among delivered events only.** `CONFLICT_RESOLVED` can't say "neither is right"; that needs a correction from the source. The decisions in the demo come from a *simulated* operator who checks the source system.
- **Producer clocks: hub clocks only.** Skew is modelled, detected and estimated per hub, because only hub scans carry a location; a skewed courier handheld would need a device ID in the event. The offset estimator assumes gaps into and out of a scan are alike for an honest clock (true for this generator, not for real data without per-step baselines). Skew is reported, not corrected. The robust watermark (`source_median`) is opt-in: with honest clocks it trailed `max` by about 43 h at the end of the demo data and left 2 of 4 days provisional.
- **Commit-evidence lookup is a row scan** (no index on `batch_id`): fine at 10,000 rows (0.16 s), linear in table size.
- Not **CDC** (we read an outbox table, not the database log), not a Kafka replacement, not distributed exactly-once. See [the PostgreSQL/Debezium/Kafka version](docs/postgres-debezium-kafka.md).

**Assumptions:** one machine, one SQLite file per role, one consumer process at a time.

## Where things live on disk (M4)
```
data/m04/lake/catalog.db                                   SQLite catalog: table -> current metadata file
data/m04/lake/warehouse/parcel/raw_events/metadata/        *.metadata.json, snap-*.avro (manifest lists), *-m0.avro (manifests)
data/m04/lake/warehouse/parcel/raw_events/data/event_day=YYYY-MM-DD/*.parquet
data/m06/state.db                                          pipeline state (SQLite): quarantine, checkpoints, seen_events, batch ledger
data/m08/projections.duckdb                                derived projections (rebuildable from the raw table)
data/m09/published_12h.duckdb                              publication log (NOT rebuildable: what was told to whom, when)
data/m11/logs/events.jsonl[.1-.3]                          JSON event log, rotated (≤ 4 × 200 KB)
data/m11/metrics.prom                                      Prometheus text exposition of the last run
data/m12/crash/<case>/                                     one folder per crash case (op.db, state.db, lake/, child.err)
data/m12/bench/results.json                                raw benchmark numbers behind docs/benchmarks.md
```

## Docs

- [docs/event-contract.md](docs/event-contract.md): the event fields and what each one means
- [docs/decisions.md](docs/decisions.md): architecture decision records
- [docs/glossary.md](docs/glossary.md)
- [docs/failure-diary.md](docs/failure-diary.md): things that broke and what we learned
- [docs/recovery-runbook.md](docs/recovery-runbook.md): what to do when the pipeline stops or crashes
- [docs/resume-checklist.md](docs/resume-checklist.md): how to pick the project up after a break
- [docs/learning-journal.md](docs/learning-journal.md): exercises, questions, and your answers
- [docs/benchmarks.md](docs/benchmarks.md): measured numbers, including the price of `fullfsync`
- [docs/demo-script.md](docs/demo-script.md): a 10-minute presentation, step by step
- [docs/postgres-debezium-kafka.md](docs/postgres-debezium-kafka.md): the same design with production components
