# Confluent Cloud for Apache Flink

> **Purpose**: How Cloud Flink differs from OSS Flink — changelog modes, inferred tables, CFU billing, Materialized Tables, Snapshot Queries
> **Confidence**: 0.95
> **Source Verified**: 2026-12-04 — docs.confluent.io (primary, web fetch)

## Overview

Confluent Cloud Flink is **not** OSS Flink with a hosted control plane. Topics become tables
automatically, there is one connector instead of many, watermarks already exist, and parallelism is
not yours to tune. Most OSS Flink SQL examples **fail outright** here — see OSS Divergences.

## The Concept — changelog modes

`'changelog.mode'` takes exactly three values: `append`, `upsert`, `retract`.

Defaults for an **inferred** table (one Flink derived from an existing topic):

| Topic state | Default mode |
|---|---|
| Uncompacted, not a Debezium envelope | `append` |
| Compacted | `upsert` |
| Debezium envelope detected, uncompacted | `retract` |

> "Exception: If the Kafka topic has `cleanup.policy` set to `compact`, the `changelog.mode` is set
> to `upsert` instead."

**Compaction wins over Debezium detection.** Auto-detection of Debezium envelopes applies to schemas
created after 2025-05-19 09:00 UTC. For a manually created table: no primary key → `append`;
declared primary key → `upsert`.

```sql
-- Change a mode. PRIMARY is a reserved keyword, so back-quote it when dropping.
ALTER TABLE `silver.customers` SET ('changelog.mode' = 'upsert');
```

## Primary Keys and Distribution

> "Flink SQL doesn't own the data, so the only mode it supports is NOT ENFORCED."

Only `NOT ENFORCED` primary keys exist, one constraint per statement. `CREATE TABLE` makes PK columns
non-nullable; `ALTER TABLE ADD CONSTRAINT` requires them to be `NOT NULL` already.

> "For upsert mode, the bucket key must be equal to primary key. For append/retract mode, the bucket
> key can be a subset of the primary key."

Consequences, all of which bite: buckets map 1:1 to Kafka partitions (default 6); **custom
partitioning with a PK is UNSUPPORTED in upsert mode**, so needing hash-by-`tenant_id` under a
composite key forces `append` or `retract`; upsert makes a PK **mandatory** (no keyless upsert);
and `PARTITIONED BY` is deprecated in favour of `DISTRIBUTED BY ... INTO n BUCKETS`.

**Dropping a primary key is asymmetric and silently so:**

> "On an append or retract table, DROP CONSTRAINT removes the primary key. On an upsert table, it
> keeps the key and renames the constraint to PRIMARY."

> "To remove the primary key from an upsert table, change the table's changelog mode to retract, and
> then drop the constraint."

Dropping a constraint already named `PRIMARY` *"succeeds but has no effect."* Switching back to
`upsert` silently re-creates a PK on the bucket key, named `PRIMARY`. A mode flip reinterprets
records already on the topic: *"Already existing records in the Kafka topic are treated as
insertions."*

## Inferred Tables

environment = catalog, Kafka cluster = database, topic = table. Tables are *"automatically detected
from information about existing Kafka topics and Schema Registry entries"* — **no DDL needed**.

Metadata columns: `headers` and `timestamp` are read-write; `leader-epoch`, `offset`, `partition`,
`raw-key`, `raw-value`, `timestamp-type`, `topic` are read-only and must be declared `VIRTUAL`. None
are registered in Schema Registry. A `$rowtime TIMESTAMP_LTZ(3) NOT NULL` system column equals the
Kafka record timestamp.

## Watermarks Are Automatic

> "Confluent Cloud for Apache Flink provides a default watermark strategy for all tables, whether
> created automatically from a Kafka topic or from a CREATE TABLE statement."

Applied on `$rowtime`, computed **per Kafka partition**, fixed **180 ms** out-of-orderness, surfaced
as `WATERMARK FOR $rowtime AS SOURCE_WATERMARK()`. Replace with `ALTER TABLE ... MODIFY WATERMARK`,
remove with `DROP WATERMARK`.

**A custom watermark is valid and often necessary** — 180 ms is tiny: *"If your data has
out-of-orderness that exceeds 180ms, choose a custom watermark strategy."* The ordinary OSS form works
(`WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND`). You need not declare one; you may.

The real source of apparent watermark stalls in a low-traffic system is not late data but
**progressive source-idleness detection, which is ON by default** — starting at a 10 s idle timeout
and rising to a 5 min maximum (`sql.tables.scan.idle-timeout`; 0 disables).

## Compute Pools and CFU Billing

CFU = **"Confluent Units for Flink"**, *"a logical unit of processing power."* Billing is for **CFUs
consumed by running statements**, metered per minute, reported in CFU-hours — explicitly *"not for the
size of the pool"*; minimum 1 CFU-minute per statement. `MAX_CFU` caps spend and **can be raised,
never lowered**. Max 50 CFU per pool and per statement (1,000-CFU pools are in Limited Availability;
the single-statement max stays 50). State: 500 GB soft / 1 TB hard. A pool is region-bound —
statements read and write only same-region topics.

*"A compute pool without any running statements scales down to zero."* A **foreground** statement with
no consumer for 5 minutes moves to STOPPED; a **background** statement has no documented idle-stop and
**bills continuously**. Rates: [specs/cost-dimensions.yaml](../specs/cost-dimensions.yaml).

## Materialized Tables

> "a persistent, declarative object that combines a table definition, a continuous query, and the
> ability to evolve the pipeline over time"

GA **2026-05-11**. A regular table needs a separate immutable `INSERT INTO`; a Materialized Table
owns both and evolves in place via `CREATE OR ALTER MATERIALIZED TABLE` writing to the same output
topic. `START_MODE` (default `RESUME_OR_FROM_BEGINNING`) controls replay.

Traps, per mode: **upsert leaves "zombie" rows** — no deletes for keys the new query filters out;
append leaves duplicates after `FROM_BEGINNING`; retract emits no retractions for the old result set.
State is discarded on every evolution, re-running an identical definition rebuilds nothing, they are
barred from statement sets, and views cannot be adopted. Cost: **UNVERIFIED**.

## Snapshot Queries

> "a query that reads data from a table at a specific point in time [...] runs, returns results, and
> then exits"

`SET 'sql.snapshot.mode' = 'now';`. GA **2026-07-17** on AWS, Azure and GCP. **Always `AS OF NOW()`
— *"You can't query an arbitrary point in the past."*** This is not time travel. With Tableflow it
reads historical Tableflow tables UNIONed with live Kafka (~5 min freshness) and **cannot read
non-Tableflow Iceberg or Delta**. SQL hints and `scan.startup.*` / `scan.bounded.*` are ignored;
`sql.snapshot.write-mode = fast-write` trades exactly-once for at-least-once.

## OSS Divergences

**`.claude/kb/streaming/patterns/flink-sql-patterns.md` is OSS Flink and will not run on Confluent
Cloud.** It teaches `'connector' = 'kafka'`, `'upsert-kafka'`, `'format' = 'debezium-json'` and
`'connector' = 'iceberg'` — all invalid here. (Its explicit `WATERMARK ... INTERVAL` is fine.)
Full 16-row table: [reference/oss-flink-divergences.md](../reference/oss-flink-divergences.md).

## Conflicts and Gaps

- `kafka.retention.time`: the option entry says *"Default: 0 (infinite retention)"* but SQL-EXAMPLES
  says 7 days and shows `604800000 ms`. **7 days recorded as effective; the option entry looks wrong.**
- Lightning Tables / `SET LIGHTNING MODE` appears in the ALTER TABLE grammar — **not investigated**.
- Data quality rules are **never executed by Flink SQL** — see
  [concepts/stream-governance.md](stream-governance.md).

## Related

- [patterns/flink-sql-changelog-modes.md](../patterns/flink-sql-changelog-modes.md)
- [concepts/tableflow.md](tableflow.md) — consumes `changelog.mode` to derive write mode
- [streaming/concepts/flink-architecture.md](../../streaming/concepts/flink-architecture.md) — engine internals
