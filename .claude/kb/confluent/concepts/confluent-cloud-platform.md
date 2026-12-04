# Confluent Cloud Platform

> **Purpose**: Cluster types, per-tier feature availability, and the limits that decide an architecture
> **Confidence**: 0.95
> **Source Verified**: 2026-12-04 — docs.confluent.io (primary, web fetch)

## Overview

Confluent Cloud offers **five** Kafka cluster types. Tier choice is not a performance knob — it gates
*features*. Several capabilities people assume are universal are tier-locked, and three of the tier
transitions are one-way doors. Pick the tier from the feature matrix, not from throughput.

## The Concept

```hcl
# Exactly one tier block per cluster. Provider confluentinc/confluent v2.96.0.
resource "confluent_kafka_cluster" "lab" {
  display_name = "streamhouse-lab"
  availability = "SINGLE_ZONE"
  cloud        = "AWS"
  region       = "us-east-1"
  environment { id = confluent_environment.lab.id }

  basic {}          # or standard {} | enterprise {} | dedicated { cku = 2 } | freight {}
}
```

## Cluster Types

| Type | Best for (doc wording) | SLA | Unit | Range |
|---|---|---|---|---|
| **Basic** | "Development, testing, and basic use cases." | 99.5% | eCKU | 1–50 |
| **Standard** | "Production workloads that use public networking." | 99.9% (99.99% w/ 2 eCKU) | eCKU | 1–10 |
| **Enterprise** | "Production workloads that require private networking." | 99.9% (99.99% w/ 2 eCKU) | eCKU | 1–32 |
| **Dedicated** | "High-throughput or private-networking workloads that need dedicated capacity and manual scaling." | 99.95% single-zone / 99.99% multi-zone | **CKU** (manual) | 1–252 AWS |
| **Freight** | "Cost-optimized, high-throughput workloads that tolerate relaxed latency…" | 99.99% | eCKU | 2–152 |

`eCKU` = elastic, auto-scaling (Basic/Standard/Enterprise/Freight). `CKU` = Dedicated only, manual.
"Elastic" is the *behaviour* of eCKU clusters, not a third unit.

## Feature Availability by Tier

Mostly from "Cluster type support by feature"; the Cluster Linking rows come from the Cluster Linking docs. Freight's column is literally "Freight (AWS only)".

| Feature | Basic | Standard | Enterprise | Freight | Dedicated |
|---|---|---|---|---|---|
| **Tableflow** | Yes | Yes | Yes | Yes | Yes |
| **Flink** | Yes | Yes | Yes | Yes | Yes |
| Exactly-once semantics | Yes | Yes | Yes | Yes | Yes |
| Key-based compacted storage | Yes | Yes | Yes | Yes | Yes |
| Cluster Linking **source** | Yes | Yes | Yes* | Yes | Yes* |
| Cluster Linking **destination** | **No** | **No** | Yes* | Yes† | Yes* |
| ksqlDB | Yes | Yes | No | No | Yes |
| Schema **validation** (broker-side) | No | No | No | No | **Yes** |
| Stream Sharing | Yes | Yes | No | No | Yes |
| Private networking | No | No | Yes | Yes | Yes |
| OAuth | No | Yes | Yes | Yes | Yes |
| mTLS | No | No | Yes (AWS/Azure) | Yes | Yes |
| Audit logs | No | Yes | Yes | Yes | Yes |
| Client quotas | No | No | Yes | Yes | Yes |
| Automatic elastic scaling | Yes | Yes | Yes | Yes | **No** |

\* Direction-limited — see [patterns/terraform-confluent-provider.md](../patterns/terraform-confluent-provider.md).
† Freight is contradicted across pages; see Conflicts.

**Not in that table, resolved elsewhere:**

- **Schema Registry** — available on **all five** tiers. It is *environment*-scoped via Stream
  Governance, not cluster-scoped. Do not confuse it with Dedicated-only **schema validation**.
- **RBAC** — all tiers, with one carve-out: *"Basic clusters do not support RBAC roles for resources
  within the Kafka cluster."* On Basic, express in-cluster permissions as **ACLs**.
- **Cluster config edits** — Dedicated only: *"You cannot edit cluster settings on Basic, Standard,
  Enterprise, and Freight clusters."* Topic-level config still works everywhere.

## Cluster Linking Tier Rule

> "Cluster links can only be created with destination clusters that are Dedicated or Enterprise
> Confluent Cloud clusters."

> "Basic and Standard clusters can be source of destination initiated links, but cannot be used as
> the source of source-initiated links."

So a Basic cluster can *feed* a link, but only one the destination initiates — direction is forced,
not chosen. Links are created and managed on the destination. A cluster can be the destination for
at most 10 links.

## Basic-Tier Limits That Bite a Lab

| Limit | Basic | Note |
|---|---|---|
| Partitions (cluster) | 1,500 (30/eCKU) | Ample for a lab |
| Partition create/delete rate | **250 per 5 min** | Bites repeated teardown/rebuild cycles |
| Client connections | 1,000 (20/eCKU) | 10x below Standard |
| Storage per partition | **5 TB** | Only capped tier; all others unlimited |
| Message size | 8 MB | `max.message.bytes` ceiling 8,388,608 |
| API keys | 50 | Ephemeral cycles churn keys — watch the rate |
| `max.compaction.lag.ms` **minimum** | **7 days** | 6 hours on Dedicated. Compaction is **not observable** in a short session |
| In-cluster RBAC | Not supported | Use ACLs |
| Upgrade path | Basic → Standard only | **No downgrade**; no jump to Enterprise/Dedicated/Freight without data migration |

Topic `retention.ms` defaults to 604800000 ms (7 days), editable on all tiers; `-1` = infinite
storage. No per-tier retention-*duration* cap exists — storage binds. Whether `-1` is usable on
Basic given the 5 TB/partition cap is **UNVERIFIED**.

## Common Mistakes

### Wrong

```hcl
# Assumes RBAC role bindings work inside a Basic cluster. They do not.
resource "confluent_role_binding" "connect_writes_bronze" {
  principal   = "User:${confluent_service_account.connect.id}"
  role_name   = "DeveloperWrite"
  crn_pattern = "${confluent_kafka_cluster.lab.rbac_crn}/kafka=.../topic=bronze.*"
}
```

### Correct

```hcl
# On Basic, in-cluster permissions are ACLs. Role bindings still work at environment/org scope.
resource "confluent_kafka_acl" "connect_writes_bronze" {
  kafka_cluster { id = confluent_kafka_cluster.lab.id }
  resource_type = "TOPIC"
  resource_name = "bronze."
  pattern_type  = "PREFIXED"
  principal     = "User:${confluent_service_account.connect.id}"
  host          = "*"
  operation     = "WRITE"
  permission    = "ALLOW"
  rest_endpoint = confluent_kafka_cluster.lab.rest_endpoint
  credentials { key = var.api_key, secret = var.api_secret }
}
```

## Conflicts (unresolved — recorded, not adjudicated)

| Topic | Position A | Position B |
|---|---|---|
| Freight as link destination | `cluster-types.html`: Yes, no asterisk | `cluster-linking/index.html` **contradicts itself** — its supported-types table allows Freight (AWS + private networking) while its own Limitations section says destinations must be Dedicated or Enterprise |
| Cluster Linking per-CKU throughput | `cluster-faq.html`: 50/150 MBps | `cluster-types.html`: 60/180 MBps |
| Freight max eCKU | `cluster-types.html` sizing table: 152 | A second table on the same page: 100 |

No page carries a last-updated date, so **which is newer is UNVERIFIED**. None affects a Basic lab.

## Related

- [concepts/stream-governance.md](stream-governance.md) — Schema Registry is environment-scoped
- [concepts/tableflow.md](tableflow.md) — available on all five tiers, but not all regions
- [patterns/terraform-confluent-provider.md](../patterns/terraform-confluent-provider.md)
