# OSS Flink vs Confluent Cloud Flink — divergences

> **Purpose**: Every place an open-source Flink SQL example breaks on Confluent Cloud for Apache Flink
> **Confidence**: 0.95
> **Source Verified**: 2026-12-04 — docs.confluent.io (primary, web fetch)

## Why this file exists

This repository's `streaming` domain documents **open-source** Flink. Its
`patterns/flink-sql-patterns.md` is correct for OSS Flink and **wrong for Confluent Cloud**: it uses
`'connector' = 'kafka'`, `'connector' = 'upsert-kafka'`, `'format' = 'debezium-json'` and
`'connector' = 'iceberg'`. On Confluent Cloud those produce read-only external tables or hard failures.
(Hand-declared watermarks are *not* in that list — see row 8.)

Neither file is defective. They describe different products. Consult this table before adapting any
OSS Flink SQL to Confluent Cloud, and cross-link rather than editing the streaming domain.

## Divergence table

| # | OSS habit | Confluent Cloud reality |
|---|---|---|
| 1 | `'connector' = 'kafka'` | `connector` defaults to `confluent`. *"Setting `<connector_name>` to a value other than `confluent` [...] creates a read-only external table."* Enumerated values: `confluent`, `faker`, `confluent-jdbc`, `couchbase`, `mongodb`, `rest`, `elastic`, `pinecone`, `s3vectors`, `cosmosdb`. **There is no `kafka`** |
| 2 | `'connector' = 'upsert-kafka'` | Replaced by the single `confluent` connector plus `'changelog.mode' = 'upsert'` |
| 3 | `topic`, `properties.*`, `sink.delivery-guarantee` | *"aren't supported, and a statement that sets them fails with an `Unsupported options found` error"* |
| 4 | `CREATE TABLE` before you can query a topic | Inferred tables — *"automatically detected from information about existing Kafka topics and Schema Registry entries"*. No DDL needed |
| 5 | `PARTITIONED BY (col)` | Deprecated. Use `DISTRIBUTED BY (col) INTO n BUCKETS` |
| 6 | Choose any partitioning alongside a primary key | **Custom partitioning with a PK is UNSUPPORTED in upsert mode.** Bucket key must equal the PK |
| 7 | `DROP CONSTRAINT` always removes the PK | On an **upsert** table it keeps the key and renames the constraint to `PRIMARY`. Switch to `retract` first to actually remove it |
| 8 | Must declare `WATERMARK FOR ts AS ts - INTERVAL '10' SECOND` | **Need not** — one already exists on `$rowtime`, per partition, **180 ms**, as `SOURCE_WATERMARK()`. A custom strategy is still **fully valid**, and documented as the fix when out-of-orderness exceeds 180 ms. Difference of default, not of legality |
| 9 | Source idleness is off unless configured | **On by default and progressive** — 10 s rising to a 5 min maximum (`sql.tables.scan.idle-timeout`, 0 disables) |
| 10 | `scan.startup.mode` defaults to `group-offsets` | Defaults to **`earliest-offset`**. The docs call this out explicitly |
| 11 | `'format' = 'debezium-json'`; write Debezium output | Confluent's Debezium formats are **read-only**. Auto-detected envelopes default `changelog.mode` to `retract` |
| 12 | `SET 'execution.runtime-mode' = 'batch'` | `SET 'sql.snapshot.mode' = 'now'` — and it is always `AS OF NOW()`, never an arbitrary past point |
| 13 | `ALTER TABLE ADD/MODIFY/DROP COLUMN` for physical columns | Not possible. Evolve the schema in Schema Registry instead |
| 14 | Edit a running job's SQL and resubmit | A statement's SQL is **immutable**. Materialized Tables are the exception, via `CREATE OR ALTER` |
| 15 | Hand-tune parallelism, slots, task managers | Autopilot only. 50 CFU per statement ceiling; state capped 500 GB soft / 1 TB hard |
| 16 | Read across regions; unbounded state | Cross-region reads are **forbidden** — a pool is region-bound and statements touch only same-region topics |

## Also different, lower risk

- `'connector' = 'iceberg'` as a sink: Cloud Flink does not write Iceberg. **Tableflow** materializes
  a topic instead, and Flink can only *read* Tableflow tables, via snapshot queries.
- SQL hints and all `scan.startup.*` / `scan.bounded.*` options are ignored in snapshot mode.
- `retract` changelog mode is valid in Flink but **cannot be materialized by Tableflow**.

## Related

- [concepts/cloud-flink.md](../concepts/cloud-flink.md)
- [patterns/flink-sql-changelog-modes.md](../patterns/flink-sql-changelog-modes.md)
- [streaming/patterns/flink-sql-patterns.md](../../streaming/patterns/flink-sql-patterns.md) — the OSS counterpart
