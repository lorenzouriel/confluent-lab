# Confluent Quick Reference

> Fast lookup tables. For code examples and sources, see the linked files.
> **Source Verified**: 2026-12-04

## Tableflow write mode — DERIVED, never set

| `cleanup.policy` | `changelog.mode` | Write mode |
|---|---|---|
| `delete` | `append` | APPEND |
| `compact` | `upsert` | UPSERT |
| `delete,compact` | `upsert` | UPSERT |
| any | `retract` | **Cannot be materialized** |

No write-mode setting exists. Spellings above are the **Kafka** property; the **Flink** option is
`kafka.cleanup-policy` with `delete-compact` (hyphen). → [concepts/tableflow.md](concepts/tableflow.md)

## changelog.mode per medallion layer (topics, not Iceberg models)

| Layer | Mode | `cleanup.policy` | Why |
|---|---|---|---|
| `bronze.*` | `append` | `delete` | Immutable landing; cheapest Tableflow path |
| `silver.*` | `upsert` | `compact` | Current-state per key; needs a PK |
| `scd2_*` | `append` | `delete` | History rows are inserts, never updates |
| `gold.*` | `upsert` | `compact` | Serving aggregates per key |

Upsert carries a **recurring, size-scaling** "index data processed" charge append does not.
→ [patterns/flink-sql-changelog-modes.md](patterns/flink-sql-changelog-modes.md)

## Cluster tier

| Need | Tier |
|---|---|
| Lab spine, cheapest | **Basic** (1–50 eCKU, 5 MBps/eCKU ingress, 30 partitions/eCKU) |
| Cluster Linking **destination** | Standard or above — **Basic cannot be a destination** |
| In-cluster RBAC role bindings | Standard or above — **Basic uses ACLs only** |
| 99.99% SLA | Standard/Enterprise at ≥2 eCKU, or multi-zone Dedicated |

→ [concepts/confluent-cloud-platform.md](concepts/confluent-cloud-platform.md)

## Stream Governance package

| Need | Package |
|---|---|
| Schema Registry, tags, REST API, Data Portal, 10-min lineage | **Essentials** ($0 base) |
| Data rules, business metadata, GraphQL, point-in-time lineage | **Advanced** (from $1/hr) |
| Over the included schema count | Essentials **bills**; Advanced **fails** with HTTP 422 |

**The Advanced upgrade is irreversible** — the only exit is deleting the environment.
→ [concepts/stream-governance.md](concepts/stream-governance.md)

## Where data rules do NOT execute

| Surface | Rules run? |
|---|---|
| A client with `kafka-schema-rules` 7.4+ | **Yes** — serializer-side |
| Flink SQL, ksqlDB | **No** (Platform or Cloud) |
| Kafka Connect on Confluent Cloud | **No** |
| Referenced (non-root) schemas | **No**, except inline rules |

A pipeline written only in Flink SQL and Cloud Connect gets **no enforcement**, on any package.

## Name gotchas

| Wrong | Right |
|---|---|
| `confluent_tableflow_catalog_integration` | `confluent_catalog_integration` |
| `{{ config(changelog_mode='upsert') }}` | `{{ config(with={'changelog.mode': 'upsert'}) }}` |
| `{{ config(bucket_key='id') }}` | `{{ config(distributed_by={'columns': ['id'], 'buckets': 4}) }}` |
| `{{ config(primary_key='id') }}` — silently dropped | `schema.yml` constraint **with `expression: "NOT ENFORCED"`** |
| `'connector' = 'kafka'` / `'upsert-kafka'` | `connector` defaults to `confluent`; there is no `kafka` |
| `PARTITIONED BY (col)` | `DISTRIBUTED BY (col) INTO n BUCKETS` |
| "bounded mode" | `sql.snapshot.mode` / `execution_mode` — set automatically |

## Common pitfalls

| Don't | Do |
|---|---|
| Assume you must hand-declare a watermark | One exists: `$rowtime`, per partition, 180 ms — but a custom one is valid, and needed above 180 ms |
| Blame late data for a stalled watermark | Source idleness is **on by default**, 10 s → 5 min |
| Expect `DROP CONSTRAINT` to drop an upsert PK | Switch to `retract` first, then drop |
| Choose custom partitioning with a PK in upsert | Bucket key **must equal** the PK; or use `append` |
| Leave a **background** Flink statement running | No *documented* idle-stop — assume it bills continuously |
| Set `MAX_CFU` generously "for now" | It can be raised, **never lowered** — replace the pool |
| Enable Advanced governance on the kept environment | Use a separate, disposable environment |
| Reuse OSS Flink SQL examples | → [reference/oss-flink-divergences.md](reference/oss-flink-divergences.md) |

## Version stamps

| Thing | Version |
|---|---|
| Terraform provider | `confluentinc/confluent` 2.96.0 |
| dbt adapter | `dbt-confluent` 0.6.0 |
| Flink Materialized Tables / Snapshot Queries | GA 2026-05-11 / 2026-07-17 |

## Related

Orientation and file map: `index.md`. Cost dimensions and per-rate status: `specs/cost-dimensions.yaml`.
