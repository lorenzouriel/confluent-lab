# Confluent Knowledge Base

> **Purpose**: Confluent Cloud for a Kafka + Flink → Iceberg streamhouse — cluster tiers, Tableflow, Cloud Flink, Stream Governance, Terraform and dbt
> **Version Coverage**: Confluent Cloud as of 2026-12; `confluentinc/confluent` 2.96.0; `dbt-confluent` 0.6.0
> **Source Verified**: 2026-12-04 — docs.confluent.io, registry.terraform.io, dbt-confluent source (primary)

## Read this first

This domain documents **Confluent Cloud**, which is not OSS Kafka/Flink with a hosted control plane.
Two facts shape everything else:

1. **Tableflow is Cloud-only.** There is no self-managed path from a Kafka topic to an Iceberg table
   via Tableflow. Choosing Tableflow chooses Confluent Cloud.
2. **Most OSS Flink SQL fails here.** The sibling `streaming` domain is correct for open-source
   Flink and wrong for this product. Before adapting any OSS example, read
   [reference/oss-flink-divergences.md](reference/oss-flink-divergences.md).

## Quick Navigation

### Concepts (< 150 lines each)

| File | Purpose |
|------|---------|
| [concepts/confluent-cloud-platform.md](concepts/confluent-cloud-platform.md) | Cluster types, per-tier features, the limits that decide an architecture |
| [concepts/tableflow.md](concepts/tableflow.md) | Topics → Iceberg/Delta: derived write modes, storage, catalogs, maintenance |
| [concepts/cloud-flink.md](concepts/cloud-flink.md) | Changelog modes, inferred tables, automatic watermarks, CFU billing |
| [concepts/stream-governance.md](concepts/stream-governance.md) | Packages, schema counting, CEL data rules and where they don't run |

### Patterns (< 200 lines each)

| File | Purpose |
|------|---------|
| [patterns/tableflow-to-iceberg.md](patterns/tableflow-to-iceberg.md) | End-to-end topic → Iceberg with BYOS on S3, incl. `provider_integration_id` |
| [patterns/flink-sql-changelog-modes.md](patterns/flink-sql-changelog-modes.md) | Cloud-valid SQL for bronze/silver/gold topics, mode per layer, PK/bucket rules |
| [patterns/terraform-confluent-provider.md](patterns/terraform-confluent-provider.md) | Two-tier state, correct resource names, ACLs on Basic, ephemeral lifecycle |
| [patterns/dbt-confluent-models.md](patterns/dbt-confluent-models.md) | The config keys the adapter really reads; PK/bucket-key coupling |

### Reference (Comprehensive)

| File | Purpose |
|------|---------|
| [reference/oss-flink-divergences.md](reference/oss-flink-divergences.md) | All 16 places an OSS Flink SQL example breaks on Confluent Cloud |

### Specs (Machine-Readable)

| File | Purpose |
|------|---------|
| [specs/cost-dimensions.yaml](specs/cost-dimensions.yaml) | Billable dimensions, units, and per-rate `verified`/`indicative`/`unverified` status |

---

## Quick Reference

- [quick-reference.md](quick-reference.md) — fast lookup tables

---

## Key Concepts

| Concept | Description |
|---------|-------------|
| **Derived write mode** | Tableflow's APPEND/UPSERT is derived from `cleanup.policy` + `changelog.mode`. There is no setting. This is the domain's single most load-bearing fact. |
| **eCKU vs CKU** | Basic/Standard/Enterprise/Freight scale elastically on eCKU; only Dedicated is resized manually, in CKU. |
| **CFU** | "Confluent Units for Flink." Billed for CFUs consumed by *running statements*, not pool size. |
| **Inferred table** | environment = catalog, cluster = database, topic = table. No DDL needed to query a topic. |
| **`NOT ENFORCED` PK** | The only kind Flink SQL has: *"Flink SQL doesn't own the data."* In upsert mode the bucket key must equal it. |
| **One-way governance upgrade** | Essentials → Advanced cannot be reversed; the only exit is deleting the environment. |
| **Client-side rules** | CEL data rules execute in the producer's serializer — never in Flink SQL, ksqlDB, or Cloud Connect. |

---

## Learning Path

| Level | Files |
|-------|-------|
| **Beginner** | `concepts/confluent-cloud-platform.md` → `concepts/tableflow.md` |
| **Intermediate** | `concepts/cloud-flink.md` → `patterns/flink-sql-changelog-modes.md` → `patterns/tableflow-to-iceberg.md` |
| **Advanced** | `concepts/stream-governance.md` → `patterns/terraform-confluent-provider.md` → `patterns/dbt-confluent-models.md` → `reference/oss-flink-divergences.md` |

---

## Agent Usage

| Agent | Primary Files | Use Case |
|-------|---------------|----------|
| `streaming-engineer` | `concepts/cloud-flink.md`, `patterns/flink-sql-changelog-modes.md` | Writing Cloud Flink SQL; choosing a changelog mode |
| `lakehouse-architect` | `concepts/tableflow.md`, `patterns/tableflow-to-iceberg.md` | Topic → Iceberg materialization and table maintenance |
| `ci-cd-specialist` | `patterns/terraform-confluent-provider.md` | Provisioning and tearing down the ephemeral lab |
| `dbt-specialist` | `patterns/dbt-confluent-models.md` | dbt models against Cloud Flink |
| `data-contracts-engineer` | `concepts/stream-governance.md` | Schema contracts and CEL data rules, and their enforcement limits |
| `cloud-finops` / cost work | `specs/cost-dimensions.yaml` | Budget guardrails — note most rates are `unverified` |

---

## Known Gaps

Honest limits of this domain, carried from the build's verification record:

- **Most dollar rates are unverified.** Confluent publishes them only on the interactive pricing
  page. `specs/cost-dimensions.yaml` marks every rate's status; treat `unverified` as "go look".
- **The SCD2 layer has no verified runnable implementation.** The `LEAD` approach is documented as
  expected to fail (Flink supports only `CURRENT ROW` as an OVER upper boundary); `LAG` over
  `$rowtime` is the likely route but is untested here.
- **Rule execution on self-managed Connect is unverified.** The documented restriction names
  Connect *on Confluent Cloud*; a self-managed worker with `kafka-schema-rules` plausibly works.
- **Tableflow orphan-file removal is unverified**; compaction and snapshot expiry are confirmed.
- **ForceNew behaviour** of several Terraform arguments is assumed rather than read from the schema.
- **The delete mechanism (merge-on-read + equality deletes) is SECONDARY-tier**, not stated as fact.

## Related Domains

- `streaming/` — **OSS** Kafka, Flink, Debezium. Correct for open source, wrong for this product.
- `dbt/`, `terraform/`, `medallion/`, `data-modeling/` — generic practice this domain specializes.
