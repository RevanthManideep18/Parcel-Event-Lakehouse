# Benchmarks (M12)

Every number on this page was measured by `python -m parcel_lakehouse.bench` (raw output:
`data/m12/bench/results.json`). Re-run it rather than trusting this page after code changes.

**Machine:** Apple M5, 16 GB RAM, macOS 27.0.1, internal SSD, **on battery** (run under `caffeinate -i -s`).
The design target is an 8 GB M3. The memory numbers below matter more for that target than the speed numbers.
**Software:** Python 3.14.6, SQLite 3.53.3, PyIceberg 0.12.0, PyArrow 26.0.1, DuckDB 2.0.1.
**Date:** 2026-12-02.

## 1. What durability costs: outbox commits

One `record_status_change()` = one `BEGIN IMMEDIATE … COMMIT` that updates `packages` and inserts into `outbox`.
1,000 commits per run, 3 runs per setting, median shown. WAL mode in all cases.

| Setting | Commits/s | ms per commit | What survives |
|---|---:|---:|---|
| `synchronous=OFF` | 17,303 | 0.058 | an app crash; an OS crash or power loss can lose commits or corrupt the file |
| `synchronous=NORMAL` | 14,520 | 0.069 | no corruption; power loss can lose the last commits |
| `synchronous=FULL` (**project default**) | 10,162 | 0.098 | an fsync per commit, but on macOS fsync doesn't flush the drive's cache |
| `FULL` + `fullfsync=ON` | **250** | **4.004** | `F_FULLFSYNC`: the data is on stable storage and survives power loss |

**Reading it:**
- The cost of truly surviving power loss on this Mac is **40×** (0.1 ms → 4 ms per commit).
- The three cheaper settings differ by less than 2× because none of them waits for the drive.
- This is ADR-019: the project keeps `FULL` without `fullfsync`. That's honest for a learning system whose demos must survive process crashes (tested) but not power cuts (not tested, and not testable here).
- A production outbox on macOS would turn `fullfsync` on, or batch several changes per transaction to spread the 4 ms over more events.
- On Linux, plain `fsync` already flushes the drive cache, so `FULL` there is roughly the `fullfsync` row (not measured here).

## 2. End to end: 10,000 events into Iceberg, by batch size

- **Setup:** the source is pre-filled with 10,000 generated events, using the default chaos settings (duplicates, late, reordered, malformed, conflicting).
- **Path:** the full pipeline, from outbox to a real Iceberg commit, with SQLite state and quarantine.
- **Isolation:** each run is its own process, so peak RSS is that run's alone.
- **Repeats:** one run per batch size. Treat differences under about 20% as noise.

| Batch size | Wall s | Deliveries/s | Snapshots | Data files | Sink commit p95 | Peak RSS |
|---:|---:|---:|---:|---:|---:|---:|
| 100 | 3.79 | 2,853 | 109 | 154 | ≤ 0.05 s | 154 MB |
| 500 | 0.94 | 11,537 | 22 | 39 | ≤ 0.05 s | 145 MB |
| 2,000 | 0.57 | 19,078 | 6 | 14 | ≤ 0.05 s | 148 MB |

**Reading it:**
- **Throughput is dominated by the number of Iceberg commits, not rows.** Each commit costs a few milliseconds whatever its size: a manifest, a manifest list, a metadata.json and a catalog row. Going from 100 to 2,000 rows per batch makes it 6.7× faster and leaves 11× fewer files for maintenance to compact.
- **Memory doesn't depend on batch size here** (about 150 MB, mostly the PyArrow/PyIceberg import), because 2,000 rows is still tiny. The bounded queue and transport buffer keep it flat at the 10,000-event cap. Several pipelines fit comfortably in 8 GB.
- **The latency/throughput trade-off** (bigger batches → each event waits longer) is real, but this benchmark can't show it fairly. The source was pre-filled, so "end-to-end latency" here mostly measures how long events sat in the backlog (p95 5–10 s). A fair latency number needs a producer writing *while* the consumer runs (watch mode). That measurement is listed under "not measured" below.

## 3. Reads and recovery

On the batch-size-100 lake (10,094 rows, 154 data files):

| Operation | Time |
|---|---:|
| Full projection rebuild (DuckDB over the current snapshot) | 0.233 s |
| Incremental projection of one new batch (only the files that snapshot added) | 0.014 s |
| Commit-evidence lookup for one batch (what recovery runs at startup) | 0.162 s |

- **Incremental is about 17× faster than a rebuild here.** The gap grows with table size, because a rebuild reads everything and incremental reads only the new files.
- **Evidence lookup is a filtered row scan.** It grows with the table, because there's no index on `batch_id`; partition pruning doesn't help since `batch_id` isn't the partition key. That's acceptable because it runs only for a PENDING batch at startup or after an ambiguous commit. At much larger scale, you would look in snapshot summaries first, since `pel.batch_id` is in every snapshot's properties.

## 4. Crash matrix

10 cases, 25 child processes (4 at a time, about 133 MB each), 8.3 s, all passing. See the [recovery runbook](recovery-runbook.md#what-each-crash-point-leaves-behind) for the table.

## Not measured (and why)

- **Steady-state end-to-end latency** with a live producer: needs a watch-mode harness with a timed producer.
- **Power-loss durability:** can't be tested by software on a laptop. The `fullfsync` row is the cost of the setting that is *designed* to provide it.
- **Anything multi-machine:** out of scope by design.
- **Repeat variance for section 2:** only one run each. Use the order of magnitude, not the digits.
