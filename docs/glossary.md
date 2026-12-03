# Glossary

Grows with every milestone. (M#) = the milestone where the term is introduced.

- **Transaction (M1):** a group of database changes treated as one unit. It ends with `COMMIT` (keep everything) or `ROLLBACK` (undo everything).
- **Atomicity (M1):** the "A" in ACID. All of a transaction's changes happen, or none do. There is never a half-done state on disk.
- **Durability (M1):** once `COMMIT` returns, the change survives a crash or power loss (needs `fsync`, which is what `synchronous=FULL` turns on).
- **Dual write (M1):** writing the same fact to two places in two separate steps. A crash between the steps leaves them disagreeing.
- **Transactional outbox (M1):** a table in the *same* DB as your business data. You insert the event there in the same transaction as the state change, and a separate process publishes it later.
- **Outbox relay / producer (M1, M3):** the process that reads new outbox rows in order and passes them downstream.
- **Entity version (M1):** a counter per package that goes up by 1 on every change. It gives a reliable order without trusting clocks.
- **`BEGIN IMMEDIATE` (M1):** starts a SQLite transaction and takes the write lock right away. Other writers wait (or fail after `timeout`).
- **Upsert (M1):** `INSERT … ON CONFLICT DO UPDATE`. Insert if the row is new, update it if it exists.
- **WAL journal mode (M1):** SQLite writes changes to a `-wal` side file first, so readers aren't blocked by the writer. Not the same thing as WAL-based CDC.
- **CDC, change data capture (M1, mention only):** reading a database's internal change log (e.g. Postgres WAL via Debezium) to stream its changes. We don't do this.
- **At-least-once delivery (M1, mention only):** every event is delivered one or more times. Duplicates are possible, so the receiver must dedupe.
- **`STRICT` table (M1):** a SQLite table that enforces column types instead of silently accepting anything.

- **Event contract (M2):** the agreed shape and meaning of an event. Producer and consumer both depend on it, and the validator enforces it.
- **Validation error code (M2):** a stable, countable reason why an event was rejected (e.g. `BAD:event_time`). Better than raising an exception, because bad data is expected.
- **Seed / determinism (M2):** a random number generator started from the same seed produces the same sequence, so the same "random" test data every time.
- **Ground truth (M2):** the real answer, known only because we made the data up (`deliveries.truth.jsonl`). Used to grade the pipeline, never as input to it.
- **Duplicate (M2):** the same event (same `event_id`) delivered more than once.
- **Out-of-order (M2):** for one package, a lower `entity_version` arrives after a higher one.
- **Late event (M2):** an event that arrives long after its `event_time`, beyond the normal delay.
- **Malformed event (M2):** input that breaks the contract: invalid JSON, a missing field, a wrong type, an unknown value.
- **Conflict (M2):** two different events claiming the same `(package_id, entity_version)` with different payloads.
- **Revision / correction (M2):** a new event saying an earlier fact was wrong. `effective_time` says when the corrected fact applied.
- **Event time vs ingestion time (M2):** when it happened, vs when we received it. The gap between them is the event delay.
- **Bounded buffer (M2):** a holding area with a fixed maximum size, so memory can't grow without limit.
- **Canonical JSON (M2):** one agreed byte form (sorted keys, no spaces), so equal events compare and hash as equal.

- **Producer / consumer (M3):** one side creates work, the other processes it. Joining them with a queue lets each run at its own pace.
- **Bounded queue (M3):** a queue with a maximum size. `put()` waits when it's full.
- **Backpressure (M3):** a slow downstream automatically slows the upstream, here by blocking `put()`, instead of letting a buffer grow until memory runs out.
- **Micro-batch (M3):** processing small groups of events (here up to 200) rather than one at a time (streaming) or everything at once (batch). Fewer, larger writes, with seconds of delay.
- **Size-or-time flush (M3):** close a batch when it's full *or* when it has waited long enough, whichever comes first.
- **Bounded mode vs watch mode (M3):** bounded mode processes what exists now, then exits. Watch mode keeps polling for new rows, and only when asked (`watch=True`).
- **Polling (M3):** repeatedly asking "anything new?" with a sleep in between. Simple, with a delay of up to one `poll_interval_s`. Kafka consumers also poll, just against a broker.
- **Graceful stop vs abort (M3):** finish in-flight work and then exit, vs exit immediately because something failed.
- **Sentinel (M3):** a special "end of data" marker put on the queue (`_END = object()`), which can never be mistaken for real data.
- **Throughput (M3):** events processed per second.

- **Table format (M4):** rules for describing a table *on top of* plain files: which files belong to it, its schema, its history. Iceberg is one; Delta Lake and Hudi are others.
- **Catalog (M4):** the place that maps a table name to its **current metadata file**. Ours is a single row in SQLite (`iceberg_tables.metadata_location`).
- **Metadata file (M4):** `NNNNN-<uuid>.metadata.json`. Holds the schema(s), partition spec(s), properties, the list of snapshots, and which snapshot is current.
- **Snapshot (M4):** the complete state of the table at one moment. Each commit makes a new one, which points to its parent.
- **Manifest list (M4):** `snap-*.avro`, one per snapshot. It lists the manifests that make up that snapshot.
- **Manifest (M4):** `*-m0.avro`. It lists data files plus per-column stats (min/max, null counts), so readers can skip files.
- **Data file (M4):** a Parquet file of rows. It is immutable: Iceberg never edits a data file, it only adds new ones or stops referencing old ones.
- **Commit (M4):** write new data files and metadata files (invisible so far), then atomically swap the catalog pointer from the old metadata file to the new one. If someone else swapped first, the commit fails (optimistic concurrency).
- **Time travel (M4):** reading an older snapshot: `table.scan(snapshot_id=...)`.
- **Hidden partitioning (M4):** Iceberg computes the partition (here `day(event_time)`) from a column. Queries filter on `event_time`, never on a folder name.
- **Orphan file (M4):** a data file written by a commit that never completed. It sits on disk, but no snapshot references it, so readers never see it.
- **Small files problem (M4):** many tiny files make reads slow and metadata large. The fix is compaction: rewriting many small files into a few large ones.
- **Raw / bronze layer (M4):** the first table, which stores events as received, duplicates included, so that everything later can be rebuilt from it.

- **Transient vs permanent failure (M5):** "might work if I try again later" vs "this data will never be accepted". Retrying a permanent failure can never succeed and blocks everything behind it.
- **Retry with backoff (M5):** wait longer after each failed attempt (×2), up to a cap. **Full jitter** picks a random wait between 0 and that limit, so many clients don't all retry at the same instant (the *thundering herd*).
- **Retry limit (M5):** the maximum number of attempts. After it, you stop or escalate; you never retry forever.
- **Fail closed vs fail open (M5):** on failure, stop and protect correctness (closed) vs carry on and risk silent data loss (open). We fail closed, which only works because the outbox holds the backlog safely.
- **Poison message / poison pill (M5):** one record that always fails. If it isn't isolated it blocks the whole stream, because every retry hits it again.
- **Quarantine / dead-letter queue (DLQ) (M5):** where rejected records are kept *verbatim*, with the reason, so they can be inspected, fixed and replayed later.
- **Bisection (M5):** split a failing batch in halves recursively until the failing rows are isolated. Takes about log2(n) extra rounds per poison row.
- **Circuit breaker (M5):** an automatic stop when the failure rate says the problem is systemic, not just a few bad records.
- **CommitStateUnknown (M5):** the client doesn't know whether its commit landed, for example because the connection dropped after sending. It is the most dangerous failure class: retrying may duplicate the commit and skipping may lose it.

- **Checkpoint / offset (M6):** a saved "I have finished everything up to here", so a restart continues from there instead of from the beginning.
- **Low watermark, progress sense (M6):** the highest position with *everything before it* finished. With out-of-order work, it is lower than "the highest position seen". (A different "watermark", for event time, arrives in M9.)
- **Envelope / transport metadata (M6):** data *about* a message (its outbox seq, like a Kafka partition and offset), kept separate from the message content.
- **At-least-once delivery (M6):** nothing is lost, but some things may arrive twice. That's what you get when you save progress *after* doing the work.
- **At-most-once delivery (M6):** save progress *before* doing the work. Nothing is duplicated, but a crash loses the work. Almost never what you want for business events.
- **Idempotent operation (M6):** doing it twice has the same effect as doing it once. Here, writing an already-seen `event_id` is a no-op.
- **Effectively-once (M6):** at-least-once delivery plus idempotent processing, so the *result* is as if each event were processed exactly once. That is the honest name for what we build. It is not exactly-once *delivery*.
- **Dedupe index (M6):** a store of IDs already processed (`seen_events`). It needs a retention policy in long-running systems.
- **Content hash (M6):** a fingerprint (SHA-256) of the canonical event. Same ID with the same hash is a duplicate; same ID with a different hash is a conflict.
- **Replay overlap (M6):** after a restart, the events between the checkpoint and the crash point are delivered again. Larger when the checkpoint lags.

- **Write-ahead intent (M7):** durably record *what you are about to do* before doing it, so that after a crash you know what might be half-done. Databases do the same with their write-ahead log.
- **Batch ledger (M7):** the table of intents and outcomes: `PENDING` → `COMMITTED` / `RECOVERED_COMMITTED` / `ABORTED` / `PARTIAL`.
- **Durable batch identity (M7):** a batch ID that is unique forever (never reused), so "is batch X in the table?" has one correct answer.
- **Commit evidence (M7):** facts in the *target* system proving a write happened, here rows tagged with the `batch_id`. Recovery reads the evidence instead of guessing.
- **Recovery protocol (M7):** fixed rules that turn "crashed somewhere" into a definite state on restart.
- **Two-phase commit, 2PC (M7, comparison):** a coordinator asks every system to *prepare*, then tells all of them to *commit*. Our ledger is like the coordinator's log, but Iceberg has no "prepare" step, so we use evidence afterwards instead.
- **Mutation testing (M7):** deliberately break the code (here, switch recovery off) and check that the tests fail. If they still pass, they weren't testing that code.
- **Fencing (M7, future):** stopping an old or zombie writer from committing after a new one took over, using a token or lease. It's needed once more than one consumer process can run.

- **Projection / read model (M8):** a table derived from the event history and shaped for one question ("what's the status now?"). It can always be rebuilt from the events.
- **Last-writer-wins by version (M8):** the event with the highest `entity_version` decides the current state, whatever order events arrived in.
- **Version conflict (M8):** two events claim the same `(package_id, entity_version)` with different content. Under our source's rules this can't legitimately happen, so it signals a producer or transport bug.
- **Deterministic projection (M8):** the same set of events always produces the same output, byte for byte. Checked here with a fingerprint (md5 of the sorted rows).
- **Incremental processing (M8):** process only what's new since last time (here, the data files added by new snapshots), instead of everything.
- **Full rebuild / backfill (M8):** recompute everything from the source. Slower, but the reference for correctness.
- **Snapshot lineage (M8):** the parent → child chain of snapshots. Incremental reading needs the last-applied snapshot to be an ancestor of the current one.
- **System of record (M8):** the authoritative source (here `op.db`). The lakehouse is checked against it.
- **Understated vs overstated metric (M8):** missing true cases vs counting false ones. We choose to understate, visibly, rather than overstate.

- **Event-time window (M9):** a bucket of events by *when they happened* (here one UTC day), not when they arrived.
- **Tumbling window (M9):** fixed-size windows that don't overlap (each day is one). Others are sliding/hopping windows (overlapping) and session windows (split by gaps in activity).
- **Watermark, event-time sense (M9):** "we believe nearly all events with time ≤ W have arrived". Here `max(event_time) − bounded delay`. Not the same thing as the M6 progress watermark.
- **Bounded out-of-orderness (M9):** the normal disorder we expect (1 h here), built into the watermark.
- **Allowed lateness (M9):** how long after a window ends we still accept quiet updates (12 h here).
- **Provisional vs final result (M9):** a number that may still change vs one published as settled.
- **Late data (M9):** an event for a window that is already past the watermark. "Too late" means after the allowance, when the window is final.
- **Restatement (M9):** publishing a corrected version of a number that was already final, keeping the old version and recording why it changed.
- **Recomputation (M9):** computing a window's number again from all the facts, rather than patching it by adding or subtracting. Recomputation makes the published numbers converge to the truth.
- **Convergence (M9):** after all data has arrived, the latest published numbers equal a single computation over everything, however the data trickled in.
- **Offsetting errors (M9):** two mistakes in opposite directions that make a total look right. A per-item diff catches them; a single total hides them.

- **Schema evolution (M10):** changing a schema while old data and old producers or consumers still exist.
- **Backward / forward / full compatibility (M10):** *backward*: new readers can read old data. *Forward*: old readers can read new data. *Full*: both. Add-only optional fields give full compatibility.
- **Rolling upgrade (M10):** producers move to the new version one by one, so v1 and v2 events flow at the same time.
- **Schema registry (M10):** the list of accepted versions, plus a gate that refuses incompatible new ones (`ContractRegistry`). Confluent Schema Registry does this for Kafka.
- **Field ID (M10):** Iceberg identifies a column by a permanent number, not its name. That's how Iceberg can rename safely, but only for readers that use field IDs.
- **Promoted column (M10):** a value copied out of a JSON payload into its own typed column, so it gets column statistics and file pruning.
- **Time travel (M10):** reading a table as of an earlier snapshot or timestamp, with that snapshot's schema.
- **Replay / backfill (M10):** re-processing the whole history from the durable log.
- **Blue/green (M10):** build the new version beside the old one, compare, then switch readers. The old one stays untouched until then.

- **Observability (M11):** being able to tell from the outside what the system is doing and why: logs, metrics, health checks.
- **Structured (JSON) logging (M11):** each log line is a JSON object with named fields, so it can be filtered and counted by machines.
- **Log rotation (M11):** start a new file at a size limit and keep only N old ones, so logs can't fill the disk.
- **Histogram with fixed buckets (M11):** count observations per range (≤ 0.1 s, ≤ 0.25 s …). Memory stays constant; quantiles are approximate (bucket bounds). Prometheus uses the same idea.
- **Prometheus text format (M11):** a plain-text `name value` format that monitoring systems scrape. Ours is written to a file, since there's no server.
- **Backlog / consumer lag (M11):** work that exists at the source but isn't safely processed yet (rows after the checkpoint).
- **End-to-end latency (M11):** time from the source commit to the lake commit for one event.
- **Health check (M11):** a rule that turns a metric into OK / WARN / CRIT.
- **Compaction (M11):** rewriting many small files into fewer large ones, with the same rows.
- **Snapshot expiry (M11):** dropping old snapshots from table metadata. It frees disk only together with orphan cleanup.
- **Orphan file (M11):** a file under the table that no snapshot references. Deleted only after a safety margin.
- **Retention (M11):** how much history you keep (snapshots, dedupe IDs, logs, runs). It decides both disk use and what you can still answer (time travel, dedupe, audit).

- **Crash matrix (M12):** a test that crashes the system at every interesting point between durable steps, then checks the same invariants after each restart.
- **`os._exit` vs an exception (M12):** an exception unwinds (runs `finally`, can roll back); `os._exit` ends the process immediately, like `kill -9`. Only the second shows what really reaches disk.
- **SIGKILL (M12):** the signal a process can't catch or ignore (`kill -9`).
- **Invariant (M12):** a statement that must be true after any sequence of events, e.g. "no `event_id` appears twice in the raw table".
- **Mutation testing (M7–M12):** break the code on purpose and check that some test fails. A test suite that stays green against a real bug isn't testing that behaviour.
- **`F_FULLFSYNC` / `PRAGMA fullfsync` (M12):** on macOS, asks the drive itself to flush its cache to stable storage. Plain `fsync` there only hands data to the drive.
- **Log-based CDC (M12 comparison):** reading changes from the database's own write-ahead log (PostgreSQL WAL via a replication slot), instead of polling a table.
- **Replication slot (M12 comparison):** PostgreSQL's bookmark for a CDC reader. WAL is kept until the reader confirms it, so a forgotten slot fills the disk.
- **Consumer lag (M12 comparison):** Kafka's name for the backlog: messages after a consumer group's committed offset.
- **Fencing (M12 comparison):** stopping an old, presumed-dead instance from writing after a new one has taken over (epochs, generation IDs). This project has none; it assumes one consumer process per name.

- **Fencing token / epoch (after M12):** a number that goes up every time someone takes over. Every write carries it, and a write with an old number is refused, so a "zombie" holder that wakes up can't do damage.
- **`flock` (after M12):** an advisory whole-file lock from the OS. The kernel releases it when the holder's process ends for any reason, which makes it an exact liveness signal on one machine. Not reliable on network file systems.
- **Zombie (after M12):** a process everyone believes is dead that is actually paused, and may wake up and keep writing.

- **Control event (after M12):** an event that changes how other events are interpreted, rather than stating a fact. `CONFLICT_RESOLVED` is one: it never becomes a status, and its `event_time` (when someone decided) doesn't move the event-time watermark.
- **Audit trail (after M12):** every decision kept with who made it, why and when, including decisions that were later replaced. Here the replaced decisions stay in `proj_versions`; only the latest per version applies.

- **Clock skew (after M12):** a device's clock is off by some amount, so the times it stamps are wrong even though the events really happened in order.
- **Time reversal (after M12):** within one package, a later version carries an earlier `event_time`. With honest clocks it can't happen here, so it's a skew signal.
- **Per-source watermark (after M12):** compute each source's progress separately and combine them (min, or median here), so one fast or broken source can't move event time for everyone.
- **Source idleness (after M12):** a source that stops sending holds a min- or median-based watermark back. Flink handles it with an idleness timeout; here it showed up as a 43 h lag at the end of the data.

- **Steady state (after M12):** the system's behaviour once start-up effects are over and input arrives at a constant rate. Measured here after a 3 s warm-up.
- **Percentile from an order statistic (after M12):** sort the measurements and take the value at position q × (n − 1). It's exact for the data you have, unlike a histogram's bucket bound.
