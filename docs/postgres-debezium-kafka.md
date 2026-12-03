# The same system with PostgreSQL, Debezium and Kafka

This project is an **outbox-based, single-machine micro-batch system**. This page describes how the
same design looks with production components, which parts change, and which parts don't. That last
group is what was worth learning. Nothing here was built or benchmarked; it's a design comparison.

```mermaid
flowchart LR
    APP["Parcel service"] -->|"one transaction"| PG[("PostgreSQL<br/>packages + outbox")]
    PG -->|"WAL, logical replication slot"| DBZ["Debezium Postgres connector<br/>+ Outbox Event Router SMT"]
    DBZ -->|"key = aggregateid (package_id)"| K[["Kafka topic<br/>outbox.event.package<br/>N partitions"]]
    K --> SINK["Iceberg Kafka Connect sink<br/>(workers + coordinator)"]
    SINK -->|"one commit; source offsets<br/>in snapshot summary"| ICE[("Iceberg raw_events<br/>REST / Glue / JDBC catalog<br/>object storage")]
    ICE --> Q["DuckDB / Trino / Spark<br/>projections, windows"]
    K -.->|"bad records"| DLQ[["DLQ topic"]]
```

## Component by component

| Concern | This project | PostgreSQL / Debezium / Kafka version |
|---|---|---|
| Source transaction | SQLite `BEGIN IMMEDIATE`, one writer at a time | PostgreSQL transaction; many concurrent writers. `entity_version` needs row locks (`SELECT … FOR UPDATE`) or optimistic `UPDATE … WHERE version = n` |
| Reading the outbox | our producer polls `outbox_seq > checkpoint` | **log-based CDC**: Debezium reads the WAL through a replication slot. It doesn't poll, sees commits in commit order, and puts no query load on the table |
| Outbox shape | our own columns | Debezium's Outbox Event Router expects `id`, `aggregatetype`, `aggregateid`, `type`, `payload`. It routes by `aggregatetype` (topic `outbox.event.<type>` by default) and uses `aggregateid` as the message key |
| Outbox cleanup | rows kept (≤ 10,000 events) | rows can be deleted right after insert (the WAL already has them), or deleted on a schedule. Watch the **replication slot**: an inactive slot makes PostgreSQL keep WAL forever and fills the disk |
| Transport | in-process bounded queue + simulated chaos | Kafka topic, durable and replicated. Many independent consumer groups can read it, and it can be replayed while retention lasts |
| Ordering | `outbox_seq` total order; the consumer orders by `entity_version` | order only **within a partition**. With key = `package_id`, one package's events stay ordered *unless* the partition count changes or a producer retries without idempotence. Keep ordering by `entity_version` in projections anyway, as here |
| Backpressure | `queue.Queue(maxsize)`, the producer blocks | the consumer pulls at its own speed; the backlog lives in Kafka as **consumer lag**, bounded by topic retention (time or bytes), not by RAM |
| Checkpoint | `checkpoints.last_outbox_seq` + `ProgressTracker` low watermark | **committed offsets per partition**. Same contiguity rule: commit offset n only when everything before n is handled |
| Dedupe | `seen_events` (pruned by checkpoint, M12) | the same need. Kafka's idempotent producer removes *producer-retry* duplicates inside Kafka. It does **not** remove a Debezium re-send after a connector crash, or a consumer re-read after a rebalance |
| Delivery into Kafka | n/a | Debezium is at-least-once: after a crash it resumes from its last committed source offset and re-sends what came after. Newer Kafka Connect versions add exactly-once support for source connectors (KIP-618), and Debezium supports it for some connectors; check the documentation for your version |
| Writing Iceberg | one consumer, write-ahead intent + `batch_id` in rows and snapshot properties | the **Iceberg Kafka Connect sink**: workers write files, and a coordinator does one Iceberg commit and stores the source offsets in the snapshot summary. On restart it reads them back, the same idea as our commit evidence (M7) |
| Poison / bad data | quarantine table, contract codes, bisection | Kafka Connect `errors.tolerance` + a **DLQ topic** for conversion errors. Schema problems are caught earlier by a **schema registry** (Avro/Protobuf/JSON Schema with compatibility modes); our `ContractRegistry` is a small version of that |
| Schema evolution | add-only contract registry + `add_optional_column` | registry compatibility mode `BACKWARD`/`FULL` + Iceberg schema evolution. The same lesson applies: "compatible" depends on your readers (M10) |
| Projections | DuckDB, incremental by new data files | the same, or Flink/Spark streaming. The incremental-vs-rebuild proof (M8) still applies |
| Windows | watermark = max(event_time) − 1 h, 12 h allowance, publication log | Flink event-time windows with watermarks and allowed lateness. **Restatements still need your own publication log**: no engine remembers what you *told* finance |
| Maintenance | compact / expire / orphans, run by hand | the same jobs, scheduled (Spark procedures `rewrite_data_files`, `expire_snapshots`, `remove_orphan_files`), or a managed catalog |
| Observability | `run_metrics`, `metrics.prom`, JSON logs | Prometheus scraping JMX/Connect metrics; consumer lag (e.g. Burrow); replication slot lag (`pg_replication_slots`) |
| Durability | SQLite `FULL`; `fullfsync` costs 40× on macOS (measured) | PostgreSQL `synchronous_commit`; Kafka `acks=all` + `min.insync.replicas` + replication factor 3 |

## What stays exactly the same

These are the ideas the twelve milestones were really about. A bigger stack doesn't remove any of them:

1. **The outbox.** State and event in one source transaction. Debezium reads the outbox; it doesn't replace it. Without an outbox, CDC on business tables gives you *row changes*, not *business events*.
2. **At-least-once plus idempotent writes.** Every hop can redeliver. Dedupe by `event_id` and order by `entity_version` (M6, M8).
3. **The gap between "data committed" and "progress committed".** Still two systems. The Iceberg sink closes it the way M7 did: put the progress *inside* the data commit as evidence, and read it back on restart.
4. **Contiguous checkpoints.** Kafka offsets are per partition, but committing offset n before n−1 is handled loses data, just as it would with our checkpoint.
5. **Event time vs processing time, watermarks, restatements** (M9).
6. **Retention must respect consumers** (M11): Kafka retention vs consumer lag, Iceberg expiry vs readers, the replication slot vs Debezium. Each is the same rule.

## What gets genuinely harder

- **Many writers.** PostgreSQL allows concurrent transactions, so per-package version assignment needs locking, and outbox commit order ≠ insert order. Debezium reads the WAL in commit order, which is why log-based CDC beats polling by an id column there. A polling relay can skip a row whose transaction committed late with a smaller id; this project's single writer can't have that problem.
- **Partitions and rebalances.** Consumers come and go, partitions move, and several consumer instances need **fencing** (Kafka's generation IDs, the transactional producer's epochs). This project enforces one consumer process per name with an OS lock plus an epoch token (ADR-020). That works because one machine knows exactly which processes are alive; across machines you need timed leases, and then the token has to reach the sink too.
- **Replication slots.** A forgotten slot is the classic PostgreSQL-CDC outage: unbounded WAL growth.
- **Snapshots of existing data.** Debezium can snapshot the existing tables first, then stream. Snapshot-to-stream handover is its own source of duplicates.
- **Operating it:** a Kafka cluster, Connect workers, a schema registry, an object store and a catalog service. That's why this project uses none of them.

## What this project has that the bigger stack doesn't give you for free

- A **crash matrix** that kills real processes at every step boundary and checks invariants (M12). Production stacks are tested this way too, but you have to do it.
- A **publication log** with PROVISIONAL / FINAL / RESTATED (M9).
- Checking **duplicates on the raw table**, not on projections: the M12 mutation test showed projections stayed identical with 36 duplicate rows underneath.

## Human decisions are events (built after M12)
When someone resolves a `CONFLICT`, the decision is written as a `CONFLICT_RESOLVED` event through the outbox (ADR-021), so every replay applies it the same way. In the Kafka version it's the same event on the same topic, keyed by `package_id`, so it stays ordered with that package's other events. Consumers that build state (Flink, the Iceberg projections) treat it as a control event.
