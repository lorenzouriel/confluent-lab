# Tableflow

> **Purpose**: Materializing Kafka topics as Iceberg/Delta tables — write modes, storage, catalogs, maintenance, limits
> **Confidence**: 0.90 (mechanism of deletes is SECONDARY-tier only — see Delete Mechanism)
> **Source Verified**: 2026-12-04 — docs.confluent.io (primary, web fetch) + Tableflow v1 OpenAPI

## Overview

Tableflow turns a Kafka topic into an Apache Iceberg or Delta Lake table continuously. It is
**Confluent Cloud only** — *"Tableflow is not available for Confluent Platform."* No Helm chart, RPM
or container image exists. It replaces a hand-written Iceberg sink job *and* most of its
maintenance. Three per-topic choices are **irreversible**: storage type, bucket, write mode.

## The Concept — write mode is DERIVED, not set

This is the single most misunderstood thing about Tableflow. There is no mode field.

> "Tableflow can operate in two distinct write modes, APPEND and UPSERT. The Tableflow write mode is
> determined by a combination of your topic's Apache Kafka `cleanup.policy` and Flink
> `changelog.mode`."

| `cleanup.policy` | `changelog.mode` | Write mode |
|---|---|---|
| `delete` | `append` | **APPEND** |
| `compact` | `upsert` | **UPSERT** |
| `delete,compact` | `upsert` | **UPSERT** |

**Two surfaces, two spellings.** Above is the **Kafka** property, where the combined value is the comma
list `delete,compact`. The **Flink** option is `'kafka.cleanup-policy' = [delete | compact |
delete-compact]` — hyphen, no comma; `delete,compact` in Flink DDL is rejected.

The v1 OpenAPI exposes `write_mode` only under `status`, `readOnly: true, deprecated: true`,
`enum: [APPEND, UPSERT, UPSERT_HISTORY]` (the third undocumented — **UNVERIFIED**). Settable
`spec.config` fields are only `retention_ms`, `data_retention_ms`, `error_handling` and
`metadata_column_naming_scheme`; the CLI has no upsert flag either.

**`retract` changelog mode is unsupported by Tableflow.** A retract table cannot be materialized at
all — which matters because Flink defaults an uncompacted Debezium-envelope topic to `retract`.

## Semantics

APPEND writes records *"indelibly... exactly-once"* — every record is a new row. UPSERT: *"the Kafka
message key and partition number form the composite primary key of the Tableflow table... retains
the most recent version of data for each key... maintains an additional index table."*

**That primary key is composite `(key, partition)`** — deduplication is partition-scoped, so
**increasing the partition count on a compacted upsert topic creates duplicate rows.** The remedy is
tombstoning affected keys to their *original* partitions: a partition increase is a data-corruption
event here, not a scaling operation.

## Delete Mechanism — SECONDARY tier, deliberately not stated as fact

The documentation **never names the mechanism**: "equality delete", "position delete", "merge-on-read",
"copy-on-write", "deletion vector" and "format version" appear nowhere in the Tableflow doc tree, the
API spec or the CLI reference.

Three Confluent **blog** posts (SECONDARY) agree: *"automatically maintaining 'merge on read'
tables"*; *"Updates and deletes create separate 'delete files,' which are merged and compacted
automatically"*; *"additional logic such as deduplication and equality deletes are applied."*

**Practitioner-level, not contract.** Position deletes are named by no Confluent source; the Iceberg
format version is **UNVERIFIED**. If a decision turns on the delete-file type, inspect
`<table>.delete_files` live or ask support.

Implication regardless of tier: a reading engine must understand Iceberg merge-on-read delete files.
*"Compatible compute engines can reconcile upserts at query time"* — an incompatible engine reads
**wrong results**, it does not fail loudly.

## Storage

| | Bring Your Own Storage | Confluent Managed |
|---|---|---|
| Requires | environment-level **provider integration** | nothing |
| External catalogs | Supported | **Incompatible** |
| Delta Lake | Supported | **BYOS-only** |
| Reader credentials | None vended — engine needs its own bucket access | IRC-vended only |

BYOS: bucket must be in the **same region as the cluster** and start **empty**; single/dual-region GCS
only (**multi-region unsupported**); private-network clusters are BYOS-only. The bucket cannot be
changed, and custom → managed is not a migration. Setup: see the pattern file.

## Maintenance — less configurable than it looks

| Concern | Behaviour |
|---|---|
| Compaction | Automatic, on small-file accumulation. **No schedule, not configurable** |
| Snapshot expiry | Automatic. **Snapshot count hard-bounded 10–100, "not user-configurable"** |
| Orphan-file removal | **UNVERIFIED.** Mentioned only as a Glue optimizer you must NOT enable — it *"can interfere with Tableflow's own commit, retention, and cleanup lifecycle"* |
| `retention_ms` | Default 604800000 (7d), min 86400000 (24h) |
| `data_retention_ms` | Row-level TTL. **Limited Availability**, min non-zero 30d, `"0"` = off |
| `error-handling.mode` | `SUSPEND` (default) / `SKIP` / `LOG`+DLQ (LOG is Avro+Protobuf only) |
| `metadata_column_naming_scheme` | `DEFAULT` / `PORTABLE`. Cloud-dependent: `PORTABLE` on GCP, `DEFAULT` on AWS and Azure |

Do **not** claim Tableflow removes orphan files — it compacts and expires snapshots; the third is
unconfirmed.

## Freshness

> "Tableflow publishes new data to a table approximately every 5 minutes. Higher-throughput topics
> often publish sooner because Tableflow also commits when enough data has accumulated."

**Not tunable** — no freshness or commit-interval field exists in `spec.config` or the CLI. A blog claims upsert lag "under 15 minutes" (vendor claim, no SLA).

## Limits

- **A Schema Registry schema is mandatory for both key and value** — schemaless topics unsupported.
  A SR *serializer* is not required (the magic byte may be absent). Avro/Protobuf/JSON in, Parquet out.
- Schema evolution: **no key-schema changes ever**, no column drops, no new nested fields, no
  conditional/cyclic schemas. JSON Schema fields are alphabetized unless `connect.index` is pinned.
- Upsert scale: max **30 billion unique keys**; <6B ≈ 20,000 events/s, 6–8B ≈ 10,000 events/s, >8B
  *"may see a significant reduction"*. Keys >256 bytes are hashed.
- Flink reads Tableflow tables **only via snapshot queries**, and cannot read non-Tableflow tables.
- All five cluster types, but **not all regions** (AWS ~20/30, Azure ~28/30, GCP ~25/37, indicative); AWS GovCloud and Jio Cloud have none. Max topics per cluster: **UNVERIFIED**.
- GA — Iceberg: AWS 2025-03-19, Azure 2026-01-21, GCP 2026-09-24. Delta 2025-10-21 (BYOS + Unity only). Upsert write mode 2025-10-02.

## Billing

**Two dimensions**: topic-hours (per enabled topic per hour, charged once even with both Iceberg and
Delta on) and GB-processed. GB-processed has **two components** — *data processed* (initial
materialization plus compaction, all tables) and *index data processed* (**upsert only**), which
*"recurs and scales with the index size"* (added 2026-10-16). So upsert carries one extra recurring
component append does not, growing with key cardinality. Offset: Tableflow waives Kafka storage
**replication** charges, "up to ~67% effective savings." Rates **UNVERIFIED** —
[specs/cost-dimensions.yaml](../specs/cost-dimensions.yaml).

## Common Mistakes

### Wrong

Expecting a raw Debezium-envelope topic to materialize. The envelope format (`*-debezium-registry`)
is not natively supported in either write mode, and an uncompacted Debezium topic defaults to
`changelog.mode='retract'`, which Tableflow rejects outright.

### Correct

```json
// Simplest of the two documented routes: ask the connector for after-state only.
"after.state.only": "true"
```

The other is to decode the envelope in a Flink layer and write a clean topic. If you use the
`ExtractNewRecordState` SMT instead, **do not alias it `unwrap`** — *"The `unwrap` alias is reserved by
the connector's internal configuration template, and reusing it causes a configuration validation
error"* — and set `after.state.only` to `false`.

## Related

- [patterns/tableflow-to-iceberg.md](../patterns/tableflow-to-iceberg.md) — end-to-end enablement
- [concepts/cloud-flink.md](cloud-flink.md) — where `changelog.mode` comes from
- [lakehouse/concepts/iceberg-v3.md](../../lakehouse/concepts/iceberg-v3.md) — the format
