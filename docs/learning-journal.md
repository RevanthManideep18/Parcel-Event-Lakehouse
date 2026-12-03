# Learning journal

## M1: Transactional outbox

**Exercise:** add a `CANCELLED` status, and make `record_status_change` refuse any change to a package that is already `DELIVERED` (raise `ValueError`, write nothing). Add a test proving that no `packages` or `outbox` row changed.

**Q1:** In `record_status_change`, the version is read with a `SELECT` and then written as version+1. If we used plain `BEGIN` (deferred) instead of `BEGIN IMMEDIATE`, what could go wrong when two processes update the same package at the same moment?

**Q2:** The outbox makes our side atomic. Name one way the *same* event can still reach the lakehouse **twice**, and say which field lets the consumer notice.

**Exercise:** skipped.

**Your answer, Q1:** with deferred `BEGIN`, both processes can read the same version before either writes. When they try to become writers, one may get a busy/locked error (especially in WAL mode) because its snapshot is out of date. It must retry the *whole* transaction, including the `SELECT`. Otherwise it would keep using the old version.

**Mentor notes:** correct, and you spotted the subtle part: retry the whole transaction, not just the failed statement. Extra details:
- In WAL mode the error is `SQLITE_BUSY_SNAPSHOT`, and it comes back **immediately**. Waiting (the busy timeout) can't fix it, because the snapshot will never become current again.
- In rollback-journal mode, both readers hold SHARED locks and both want to write. SQLite sees the deadlock and fails one of them straight away, again without waiting.
- So SQLite won't silently lose an update. You get an error instead, and `UNIQUE(package_id, entity_version)` is a second safety net. In **PostgreSQL** under READ COMMITTED, the same code *would* silently write v2 twice (a lost update) unless you use `SELECT … FOR UPDATE`, a version check in the `UPDATE`, or SERIALIZABLE isolation.

**Your answer, Q2:** the publisher sends the event successfully, then crashes before marking it as sent in the outbox. On restart it sends the event again. The consumer detects the duplicate using a stable event ID.

**Mentor notes:** correct, and this is the core of at-least-once delivery. In our design the "sent" marker is a consumer checkpoint (the last `outbox_seq`) rather than a flag on the outbox row. The gap is the same, though: written to Iceberg, but the checkpoint not yet saved. That's M7. Two more duplicate sources: (1) a retry after a timeout, when the first attempt actually succeeded; (2) the chaos layer's network-style redelivery. One warning for M8: `event_id` dedupe catches *duplicates*, but a *conflict* has a **new** `event_id` with the same `(package_id, entity_version)`, so it would get through.

## M2: Event contract + seeded chaos generator

**Exercise:** add a sixth corruption to `chaos.CORRUPTIONS` called `naive_local_time`, which sets `event_time` to a timestamp without a timezone (e.g. `"2026-11-02T09:00:00"`). Check that the validator rejects it with `BAD:event_time`, and add the case to the parametrised test. Then run `m02_demo` twice and confirm the hashes still match each other (they will differ from today's hash; explain why).

**Q1:** `PKG-000101`'s `DELIVERED` (v5) arrived about 480 positions after its `OUT_FOR_DELIVERY` (v4). Suppose the consumer keeps "current status" by simply overwriting with whatever arrives last. Describe one wrong answer the business would see, and say which contract field gives you a correct rule that doesn't depend on arrival order.

**Q2:** A correction has `event_time = 2026-11-05 03:25` and `effective_time = 2026-11-03 05:25`. You publish a daily "packages delivered" metric. Which day's number should change when the correction arrives, and what does that mean for a number you already published for 3 November?

**Exercise:** skipped.

**Your answer, Q1:** a package could show an older status if an older event arrived after a newer one, e.g. `IN_TRANSIT` overwriting `DELIVERED`. Use the contract's `event_time` to order events, regardless of arrival order.

**Mentor notes:** you described the failure correctly. (In the real `PKG-000101` trace it's the mirror image: `DELIVERED` arrived *late*, so the package shows `OUT_FOR_DELIVERY` for 482 arrivals. That's stale rather than going backwards, but the cause is the same.) **The field to order by is `entity_version`, not `event_time`.** Why:
1. **Clocks lie.** `event_time` comes from a scanner's clock, which can be skewed, reset or in the wrong timezone. `entity_version` is assigned by the source of truth under the write lock (ADR-002), so it is strictly +1 per package.
2. **Ties.** Two scans can share the same millisecond. Versions never tie for one package. If two events *do* share a version, that is a conflict you want to detect, not a tie to break quietly.
3. **Corrections.** A correction's real-world time (`effective_time`) is *older* than the fact it corrects. Order by that and the correction loses to the mistake it was meant to fix. Its version is higher, so ordering by version applies it correctly.

Rule of thumb: **`entity_version` decides state** (what is true now); **`event_time` / `effective_time` decide windows** (which hour or day a fact belongs to). M8 uses the first, M9 the second.

**Your answer, Q2:** the 3 November delivered count should change, because that's the correction's `effective_time`. The published number has to be restated or backfilled. The correction arrived on 5 November but applies to 3 November.

**Mentor notes:** fully correct. Concretely: 3 Nov DELIVERED goes down by 1 and EXCEPTION goes up by 1, and 5 Nov doesn't change. This is why a published number is only **provisional** until its window closes. M9 chooses the policy: inside the lateness allowance we recompute the window quietly; after it, we either publish a **versioned restatement** (keep the old number, record why it changed) or book an adjustment in the current period, like accounting does. The choice belongs to the business, but it has to be written down and tested.

## M3: Bounded producer → queue → micro-batch consumer

**Exercise:** run `m03_demo` with `consumer_delay_s` at 0.0, 0.01 and 0.05 (edit scenario 2), and write down `producer blocked`, `max queue depth`, wall time and peak memory for each. Then predict, before running it, what changes if you set `queue_maxsize=4096` in the slow scenario. Which numbers move, and does the total wall time improve?

**Q1:** In the slow-consumer run the producer spent 1.44 of 1.56 seconds blocked. Why is that a *good* outcome rather than a problem? What would happen to memory if the queue had no limit, with an outbox of 10 million rows?

**Q2:** The consumer flushes when a batch has 200 items *or* when its oldest item has waited 0.5 s. What goes wrong if you keep only the size rule, and what goes wrong if you keep only the time rule with a very small value such as 1 ms? Think about watch mode at 3 a.m. and about writing to Iceberg (M4), where every flush becomes a commit.

**Exercise:** skipped.

**Your answer, Q1:** the producer waited because the bounded queue was full, so backpressure slowed intake to match the consumer. That keeps memory predictable and avoids dropping work. The long wait also signals that the consumer is a bottleneck to investigate. Without a limit, 10 million outbox rows could pile up in memory and exhaust it.

**Mentor notes:** correct, and "it's a signal to investigate" is a sharp, operator-minded addition: blocked time is the metric that tells you *which* stage to scale. The deeper point is **where the backlog lives**. With a bounded queue, unread work stays in the **outbox on disk**, where it is durable and survives a crash. With an unbounded queue it would sit in RAM, where it is lost on a crash and can exhaust memory. Rough numbers: 10M rows × about 250 bytes of JSON is about 2.5 GB of text, and Python string objects add about 50 bytes each on top. On an 8 GB Mac that means swapping, then the OOM killer. Backpressure doesn't remove the backlog; it moves it somewhere safe.

**Your answer, Q2:** size only: in quiet watch mode the batch may never reach 200, so events sit unflushed for hours. Time only at 1 ms: frequent tiny flushes, possibly one per event, and each Iceberg commit adds overhead. Size gives efficient batches; a reasonable time limit keeps low-volume events moving.

**Mentor notes:** fully correct. M4 makes the cost concrete. Each commit writes at least 1 Parquet file per touched day, 1 manifest, 1 manifest list and 1 metadata.json, then swaps the catalog pointer. Our 11 commits already produced 24 data files and 11 of each metadata kind. At 1 ms you'd create thousands of snapshots per run: slow reads, large metadata, and catalog contention once there are several writers. One more detail: the timer starts with the **oldest item in the batch**, not a fixed clock tick, so the *maximum* extra delay any event can see is `batch_max_wait_s`.

## M4: Raw events in a real Iceberg table

**Exercise:** open the newest `data/m04/lake/warehouse/parcel/raw_events/metadata/*.metadata.json` in your editor and find: `current-snapshot-id`, the `snapshots` array (how many entries?), and the `summary` of the last snapshot, including `pel.batch_id`. Then run the demo again and check which metadata file `catalog.db` points to now: `sqlite3 data/m04/lake/catalog.db "select metadata_location from iceberg_tables"`.

**Q1:** In scenario 6 the crash left 2 Parquet files on disk, yet the table still showed 2,128 rows and the same snapshot. Explain *why* readers didn't see those files, and what single action makes a commit "happen".

**Q2:** The raw table has 2,128 rows but only 2,018 distinct `event_id`s and 2,000 distinct `(package_id, entity_version)`. What do the gaps 2,128 → 2,018 and 2,018 → 2,000 each represent? Should the *raw* table remove them, or a later layer? Give one reason.

**Your answers:** _(pending)_

## M5: Validation, retry limits, quarantine

**Exercise:** in `m05_demo.py` scenario 1, change `transient_times=2` to `transient_times=5` (with `max_attempts=4`). Predict what happens *before* running it: which batch stops the run, how many rows reach Iceberg, and what the quarantine contains. Then run it and compare.

**Q1:** When the sink is down for good, the pipeline *stops* after 4 attempts instead of skipping the batch and moving on. Why is stopping the right choice for *this* system, and what would have to be true for "skip and continue" to be acceptable?

**Q2:** A `CommitStateUnknownException` means "your commit may or may not have landed". Why is retrying it dangerous, why is skipping it dangerous, and what information would you need to decide safely? (This is the heart of M7.)

**Your answers:** _(pending)_

## M6: Idempotent ingestion + persisted progress

**Exercise:** run `m06_demo`, then open `data/m06/state.db` (`sqlite3 data/m06/state.db`). Run `SELECT * FROM checkpoints;` and `SELECT batch_no, count(*) FROM seen_events GROUP BY 1 ORDER BY 1;`. Which batch has the most rows, and why does batch 6 appear even though the first run crashed while writing it?

**Q1:** Why does the checkpoint use the *lowest unfinished* outbox seq instead of the *highest seq read so far*? Describe exactly what would be lost after a crash if we saved "highest seq read".

**Q2:** The pipeline saves progress *after* writing (at-least-once) and makes writes idempotent. What would go wrong if it saved progress *before* writing instead? And why do we still get 200 duplicate rows in scenario 6, even with the dedupe index?

**Your answers:** _(pending)_

## M7: Crash between the Iceberg commit and the checkpoint

**Exercise:** in `data/m07/after_commit`, compare the ledger and the table yourself:
`sqlite3 data/m07/after_commit/state.db "SELECT batch_id, status, note FROM batch_ledger;"`, then in Python:
`lakehouse.IcebergSink(table, run_id="raw_ingest").committed_event_ids("raw_ingest-b000004")`. Does the count match `planned_rows`? Then follow step 1 of `docs/recovery-runbook.md` as if you were on call.

**Q1:** Recovery decides from *evidence in Iceberg* (rows tagged with a batch_id), not from the SQLite checkpoint. Why can't the checkpoint alone answer "did batch 4 land?", and why must batch IDs never be reused for the evidence to mean anything?

**Q2:** The protocol assumes one consumer process per consumer name. Describe what could go wrong if two copies of the pipeline ran at the same time against the same `state.db` and table, and name one mechanism a distributed system uses to prevent it.

**Your answers:** _(pending)_

## M8: DuckDB current-status projection

**Exercise:** open the projection read-only: `.venv/bin/python -c "import duckdb; c=duckdb.connect('data/m08/projections.duckdb', read_only=True); print(c.sql('SELECT * FROM version_conflicts LIMIT 5'))"`. Pick one conflict, find both event_ids in the raw table, and decide which one is real by looking it up in `data/m08/op.db` (`SELECT * FROM outbox WHERE event_id = '...'`). How would you turn that manual lookup into an automatic resolution step, and what would it cost the design?

**Q1:** `PKG-000066`'s latest version has two candidates, `CREATED` and `DELIVERED`. Why does the projection report `CONFLICT` instead of choosing `DELIVERED` (the later-looking status) or the smaller event_id? What would a business user lose and gain under each choice?

**Q2:** The incremental projection reads only the files added by new snapshots. Why does a *delete* snapshot force a full rebuild, while a *compaction* (`REPLACE`) snapshot can safely be skipped?

**Exercise:** skipped.

**Your answer, Q1:** the data doesn't establish which candidate is authoritative. `DELIVERED` assumes the furthest-along status is right; the smaller event ID assumes IDs carry business priority. `CONFLICT` keeps the ambiguity visible and flags the record for review: users get an honest status but lose a clean one until it's resolved. Choosing `DELIVERED` is simple but can overstate deliveries. Choosing the smaller ID is repeatable but arbitrary.

**Mentor notes:** excellent. You weighed all three options on the same two axes (what's gained, what's risked), and that is exactly how to argue a policy. Three details from this dataset:
- **"Furthest along" is not even a safe rule in principle:** corrections go *backwards* (DELIVERED → EXCEPTION), so a rule that prefers progress would ignore every correction.
- **Smaller event_id is a coin flip:** our IDs are random UUIDs, so the rule would be about 50% wrong on these packages, and wrong the same way every time, which makes it harder to notice.
- **The fourth option you named as "review":** the authority exists. `op.db`'s outbox says `PKG-000066` is really DELIVERED, and the `CREATED` copy was the transport's fake. Reconciling against the system of record is the principled resolution; the cost is coupling the lakehouse to the operational DB (or exporting a "known good versions" feed).

**Your answer, Q2:** a delete changes which business rows exist, and an append-only incremental process can't remove rows it already loaded, so a rebuild realigns it. A `REPLACE` (compaction) rewrites files but keeps the same logical rows, so there is nothing to apply.

**Mentor notes:** correct. Two extensions:
1. Deletes *can* be applied incrementally, with more machinery: copy-on-write deletes rewrite data files (you'd diff the removed vs added files of that snapshot to find the vanished `event_id`s), and merge-on-read deletes add *delete files* (position or equality deletes) that you'd read and apply. At our size a rebuild is cheaper to get right.
2. Skipping `REPLACE` is safe *because Iceberg defines REPLACE as "no logical change"*, and it is doubly safe here: even if we did re-read the rewritten files, `INSERT OR IGNORE` on `event_id` would make it a no-op.

(The last line of your pasted answer said the repository "covers raw CSV and Parquet landing" and doesn't implement these rules. That doesn't describe this project, where `projections.py` implements both, so I've left it out; it looks like it came from a different context.)

## M9: Event-time windows + late corrections

**Exercise:** open `data/m09/published_12h.duckdb` read-only and list the history of one day:
`SELECT version, status, delivered, watermark, reason FROM window_versions WHERE window_start = DATE '2026-11-03' ORDER BY version`. Explain each version change in one line. Then rerun the demo with `ALLOWANCES = {"6h": 6, "24h": 24, "72h": 72}` and predict the restatement counts before you look.

**Q1:** A correction made on 5 Nov says a 3 Nov delivery was a mis-scan. Our policy restates 3 Nov and leaves 5 Nov alone. Give one business situation where "book it as an adjustment on 5 Nov" would be the *better* policy, and what that policy gets wrong.

**Q2:** With a 0 h allowance there were 5 restatements; with 48 h, none, but days took 5 publishes to become final. Who in a parcel company would want each setting? What single number would you put on a dashboard to show how much the provisional numbers can still move?

**Exercise:** skipped.

**Your answer, Q1:** booking on 5 Nov is better for finance when 3 Nov sits in a closed accounting period: reopening it would disturb a signed-off close or a settled invoice. Recording the adjustment when it was confirmed keeps the books closed and the correction traceable. The cost: 5 Nov looks like the day it happened, which distorts daily counts and SLA metrics, and 3 Nov stays wrong.

**Mentor notes:** exactly right, and the strongest answer so far. The deeper idea is that *both* views are true, about different times:
- **valid time (event time):** when it happened in the world. Operations and SLAs want this (our M9 view).
- **transaction time (knowledge time):** when *we* learned or recorded it. Accounting wants this ("as reported on 5 Nov").
Keeping both is called **bitemporal** modelling. Our publication log already has the pieces: every version stores its `watermark` and `publish_no`. So "3 Nov as known on 4 Nov" and "adjustments booked on 5 Nov" can both be *derived* from the same append-only history, with no second pipeline. Systems get into trouble when they keep only one of the two clocks.

**Your answer, Q2:** 0 h → dispatch / control tower (freshest numbers, accepts restatements). 48 h → customer service and ops managers (steadier numbers). "Five publishes before final" → finance and billing (settled figures, at the cost of waiting). Dashboard: a *provisional revision rate* = total absolute change from first-published to final, divided by first-published volume, so that rises and falls can't cancel out.

**Mentor notes:** the audience reasoning is good, with one mix-up: "wait 48 h" and "five publishes before final" are the *same* setting. The 48 h allowance is what made days take 5 publishes. The three settings map to: **0 h** → control tower, **12 h** → daily ops review the next afternoon, **48 h** → finance, billing and scorecards.

On the metric, your instinct (absolute change, so changes can't cancel) is right, and I computed it from `data/m09`. **Measured from first publication it reads about 300% for every allowance:** days are first published while still *in progress* (4 deliveries at 02:00), so it measures a day filling up, not being revised. Two refinements make it meaningful:
1. **Measure from when the day closed** (first FINAL version), not first publication.
2. **Count package churn** (|added| + |removed|, from the stored package lists), not |Δcount|, because a count can still hide offsetting moves.

Measured after FINAL: count change 4 / 2 / 0 vs **package churn 12 / 6 / 0** (0 h / 12 h / 48 h). The churn is about 3× the count change, which is your cancellation effect, made visible. So the dashboard number would be: *share of deliveries in final days that changed afterwards* (0 h: 12/186 ≈ 6.5%; 12 h: 6/83 ≈ 7.2%; 48 h: 0/5). (You thought the stored data lacked the volumes for this; it has them, because each published version keeps its package list.)

Side note: DuckDB 2.0 dropped the `x -> …` lambda syntax in favour of `lambda x: …`. That's the third DuckDB 2.0 change in this project.

## M10: Schema evolution, time travel, replay

**Exercise:** in Python, open the main table (`lakehouse.get_or_create_raw_table(lakehouse.open_catalog("data/m10/lake"))`) and print `table.schemas()` and `[ (s.snapshot_id, s.schema_id) for s in table.snapshots() ]`. Which snapshot was the first written with schema 1? Then propose your own contract v3 in `ContractRegistry.current().propose(...)` that *should* be accepted, and one that should be rejected for a reason not in the demo.

**Q1:** Iceberg allowed dropping the `payload` column, but our policy refuses it. Explain the difference between "compatible for the table format" and "compatible for our readers", using one concrete reader in this project that would break.

**Q2:** The replay resolved all 5 CONFLICT packages to the source's truth, while the main line still shows CONFLICT. Should we simply switch the business dashboards to the replayed table? Name one thing you'd check first, and one reason the main line might still be "more right" than a replay in a real company.

**Exercise:** skipped.

**Your answer, Q1:** "Iceberg allows it" means the format can record the change and keep its snapshots readable. It says nothing about whether downstream code can still find or interpret `payload`. A DuckDB/dbt staging model that selects `payload` would break. Our policy protects the reader contract, not just the table's structural validity.

**Mentor notes:** the principle is exactly right: format validity ≠ reader compatibility. One correction: there's no dbt model in *this* project (that was Project 2), and the reader that would break isn't planned, it already exists. It's `projections.py`'s `_INSERT`, which runs `payload::JSON ->> 'status'` on every row (M8). Worth seeing *how* it would break, because the two read paths fail differently:
- **Incremental path** (DuckDB reads Parquet files directly): old files still physically contain `payload`, so old snapshots keep working. It fails only on the first *new* file ("column payload not found"), so the break shows up later, mid-stream.
- **Rebuild / time travel** (Iceberg scan with the *current* schema): `payload` is gone from the schema, so it fails at once, for all data, including history.
The same change breaks the same data at different times depending on the path.

**Your answer, Q2:** no, not until the replay is verified. First check that it used the same complete, committed source and the intended cutoff as the main line. And in a real company, the main line may contain an approved human decision or override that the replay's automated rules don't know about.

**Mentor notes:** both points are strong. The cutoff check is exactly what the demo needed: the v3 event at seq 2001 was in both lines' range, which is why it showed up as "missing from both". Three more checks before switching:
1. Quarantine contents match too (same rejects for the same reasons), not just the rows that were written.
2. **Switching changes published numbers.** Every day that changes becomes a RESTATED version in the publication log (M9), and the business has to be told.
3. Run both lines side by side for a while and compare continuously, not once.

Your override point is the deepest one: **if a decision is not in the log, a replay can't reproduce it.** The design lesson is to record human decisions *as events* too, for example a `CONFLICT_RESOLVED` event in the source log, so that every replay applies them the same way. Today this project has no such event, so a replay could never be more right than the source, and a manual fix in the main line would be lost on replay. That's a real gap, worth noting for M12.

## M11: Observability + bounded resources

**Exercise:** open the last run's metrics: `sqlite3 data/m11/state.db "SELECT run_id, json_extract(report,'$.stop_reason'), json_extract(report,'$.backlog_end'), json_extract(report,'$.e2e_latency_p95_s') FROM run_metrics;"`. Then count event kinds in the log: `.venv/bin/python -c "import json,collections; print(collections.Counter(json.loads(l)['event'] for l in open('data/m11/logs/events.jsonl')))"`. Which single metric would have told you, without reading any code, that run 1 crashed and run 2 recovered?

**Q1:** Snapshot expiry in PyIceberg deleted no files, and `keep_last=5` still left 98 small files pinned after compaction. Explain why "compact, then expire, then remove orphans" must happen in that order, and what you give up by choosing `keep_last=1`.

**Q2:** Run 2's `max_checkpoint_lag` was 1,719 rows, and the dedupe index was pruned to the last 50 batches (5,000 deliveries). Is that window safe? Describe the exact failure that would happen if the window were *smaller* than the checkpoint lag, in terms of what a restart re-delivers.

**Your answers (summary):** Q1: compaction makes the small files unreferenced by the *current* snapshot, expiry drops the old snapshots that still reference them, and only then can orphan cleanup delete them. `keep_last=1` gives up rollback, time travel and the ability to reproduce past table states. Q2: 5,000 > 1,719 leaves about 2.9× headroom, *if both numbers count the same thing*. A window smaller than the lag lets re-delivered IDs miss the index and get written again.

**Mentor notes:**
- Q1 is right. Two additions:
  - Orphan removal *before* expiry isn't dangerous, just useless. The dangerous mistake is a safety margin that's too small while a writer is running.
  - In this project, `keep_last=1` also gives up M10's per-snapshot schema time travel and the `evidence_snapshots` path. Commit evidence survives only because `batch_id` is a column.
- Q2: your "if they count the same thing" caveat is the key point, and they don't:
  - The lag is counted in **outbox positions**.
  - The window is counted in **batches** of *written* event IDs: about 95 per batch here, because duplicates and rejects aren't stored. So it holds about 4,500 IDs, not 5,000, and my question's "5,000 deliveries" was loose.
  - Neither number is the real safety condition. A batch is safe to forget only when **every event in it has an outbox seq at or below the checkpoint**, because a restart replays only seq > checkpoint.
  - So pruning should follow the checkpoint, not a count. That's an M12 hardening item: record each batch's max outbox seq and prune batches whose max seq ≤ checkpoint.
  - The concrete failure: a replayed event that was already in Iceberg is appended again. The raw table then has two rows with one `event_id`. Projections hide this (identical content collapses into one version), but row counts, `compare_raw` and the "one row per event" invariant break.

## M12: Hardening and delivery

**Exercise:** run `.venv/bin/python -m parcel_lakehouse.crashtest`, then look inside `data/m12/crash/inside_iceberg_commit/lake/warehouse/parcel/raw_events/`. Find the files no snapshot references: `maintenance.remove_orphans(table, older_than=timedelta(0), dry_run=True)` counts them. Which files are they (Parquet, manifest, manifest list), and why did the crash leave exactly those? Then plug in your charger and run `caffeinate -i -s .venv/bin/python -m parcel_lakehouse.bench`. Does the `fullfsync` row change on AC power?

**Q1:** The crash matrix passes 10/10, and a mutation proved it can fail. Name one kind of failure it **cannot** find, explain why the design of the test can't see it, and describe how you would test for it.

**Q2:** Throughput tracks Iceberg commits, not rows (batch 100 → 2,000 was 6.7× faster). The business asks: "a delivery scan must be visible in the lake within 5 seconds", at a peak of 10,000 events per hour. Choose `batch_size` and `batch_max_wait_s`. Estimate how many snapshots per day that produces, and say what maintenance then has to do and how often.

**Your answers (summary):** Q1: two writers racing on shared metadata (a manifest) would lose updates, and a one-writer-at-a-time crash matrix can't see it. Test it with two subprocesses ingesting at once, then check both outputs are present. (The answer cited files from a different project's checkout, not this one.) Q2: `batch_size=1000`, `batch_max_wait_s=4`. At about 2.8 events/s the timer flushes, giving about 900 snapshots/hour, 21,600/day. Compact hourly; expire and remove orphans daily.

**Mentor notes:**
- **Q1, right category, wrong layer.**
  - Iceberg already guards its own metadata. PyIceberg's `SqlCatalog.commit_table` swaps the pointer only `WHERE metadata_location = <the one I read>`, and otherwise raises `CommitFailedException("Table has been updated by another process")`. That's optimistic concurrency, so a lost manifest update can't happen there.
  - *(Correction after testing, see the failure diary: the "duplicates" outcome below was a prediction. Measured with fencing disabled, the second consumer crashed with `IntegrityError` on `UNIQUE(batch_id)` and the data stayed correct, 3 of 3 runs. That protection is accidental, so fencing (ADR-020) was still built.)*
  - The real race is in **our** state: two consumers with the same name.
    - Both resume from the same checkpoint and read the same outbox rows.
    - Both run `lookup()` before either runs `finish_batch()`, so both see every ID as new.
    - Both commit to Iceberg; the second commit just retries on top of the first. Result: duplicates, and two ledgers disagreeing about batch numbers.
  - **Why the matrix can't see it:** each case has exactly one live writer by construction (crash, *then* restart).
  - **Test:** start two children with the same consumer name on the same files and assert that one is refused. Today it wouldn't be.
  - **Fix:** a lease or epoch row in `state.db`, taken with `BEGIN IMMEDIATE` at start and checked inside every `finish_batch` transaction (fencing). The README lists this as a known limitation.
- **Q2, the arithmetic is right.** 3,600 / 4 = 900 commits/hour, so about 21,600/day at continuous peak, with about 11 events per commit; `batch_size` never matters. Three corrections:
  1. **The latency budget has another term:** in watch mode the producer polls the outbox every `poll_interval_s` (0.2 s by default). Worst case ≈ poll interval + max wait + commit time (≤ 0.05 s measured). So 4 s works; 4.5 s would be cutting it close.
  2. **Daily expiry is too slow at this cadence.** Every commit rewrites `metadata.json`, and that file lists every live snapshot. With 21,600 snapshots by the end of the day, each commit writes a bigger file than the last, so commit cost grows during the day. Expire **hourly** too, protecting the projector's position. That also keeps the incremental projector's lineage walk short.
  3. **Compaction is a commit too.** It races with the writer, so either pause ingest during compaction or rely on the catalog's conflict check plus a retry. And the orphan safety margin must be longer than any in-progress commit (hours, not seconds).
  - *(Measured later with a live producer, `latency_bench`: your settings at 2.8 events/s gave p50 2.40 s, p99 **4.21 s**, max 4.22 s, about 908 snapshots/hour. The 5 s target holds.)*

