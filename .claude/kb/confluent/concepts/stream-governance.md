# Stream Governance

> **Purpose**: Choose a governance package, and know what its rules can and cannot enforce
> **Confidence**: 0.95
> **Source Verified**: 2026-12-04 — docs.confluent.io (primary, web fetch)

## Overview

Stream Governance is an **environment-level** attribute (`stream_governance_config.package`) that bundles
Schema Registry, Stream Catalog, Stream Lineage and Data Portal. There are exactly **two** packages —
`ESSENTIALS` (the default, attached automatically) and `ADVANCED`. No other tier exists.

## Package matrix

Values verified verbatim 2026-12-04; some row labels are condensed from the docs' own wording.

| Feature | Essentials | Advanced |
|---|---|---|
| Schema Registry | Yes | Yes |
| Schema Registry SLA | 99.5% | 99.99% |
| **Data rules** | **No** | **Yes** |
| Schemas included | 100 | 20,000 |
| Exporters included | 10 | 100 |
| Catalog tags / REST API | Yes | Yes |
| Catalog business metadata / GraphQL API | No | Yes |
| Data Portal | Yes | Yes |
| Lineage, last 10 minutes | Yes | Yes |
| Lineage, point-in-time | No | Yes |
| AsyncAPI export/import | Yes | Yes |

SR calls/sec is read 75 / write 25 on both. Jio Cloud regions cap the SLA at 99.95%. Billing
dimensions and rates: [specs/cost-dimensions.yaml](../specs/cost-dimensions.yaml).

## The upgrade is one-way, for the life of the environment

> *"You can upgrade to an Advanced governance package, but it is not possible to downgrade from
> Advanced to Essentials. The only option is to delete the environment, and start over."*

This compounds with two further constraints: *"You cannot delete a Stream Governance package nor the
Schema Registry cluster within an environment"*, and the Schema Registry region is fixed when the
environment's first Kafka cluster is created and never changes.

So Advanced's hourly base charge (**"starting at $1 per hour"** ≈ $720+/month per environment) is
irreversible until the environment is deleted — which destroys its clusters, topics and schemas with it.

### Don't

```hcl
# Enable Advanced on the long-lived environment to try data rules, then drop back.
# There is no dropping back — the charge runs until the environment is deleted.
resource "confluent_environment" "lab" {
  stream_governance { package = "ADVANCED" }
}
```

### Do

```hcl
# Advanced lives in its own short-lived environment, destroyed with the session.
resource "confluent_environment" "lab" {
  stream_governance { package = "ESSENTIALS" }
}

resource "confluent_environment" "governance_session" {
  count        = var.enable_advanced_governance ? 1 : 0
  display_name = "lab-governance-${var.session_id}"
  stream_governance { package = "ADVANCED" }
}
```

Upgrade paths, when you do want one: `confluent environment update <env-id> --governance-package
advanced`, or `PATCH /org/v2/environments/{id}` with
`{"stream_governance_config":{"package":"ADVANCED"}}`.

## Schema counting, and an inverted cap

The count is **schema versions**, not subjects, and includes soft-deleted versions: *"if the subject
`customer-value` has four schema versions and two are soft-deleted, the schema count is still four."*
Versions created by Flink SQL, Connect and ksqlDB all count; ksqlDB internals prefixed
`_confluent-ksql` do not.

| | Essentials | Advanced |
|---|---|---|
| Included | 100 | 20,000 |
| Default cap | **none enforced** | **20,000, enforced** |
| Over the line | billed per schema per hour | `HTTP 422 Schema Limit Exceeded` |

Counter-intuitive, so worth stating plainly: the cheap package degrades to a bill, the expensive one
degrades to a hard failure. Only a Confluent-approved higher *effective limit* raises Advanced's cap.

## Data rules are CEL, and run in the client

A data contract is *"a formal agreement between an upstream component and a downstream component on
the structure and semantics of data in motion. A schema is only one element of a data contract."*
Rules ride in the registration payload's `ruleSet` (beside the schema text), or inline in the schema.

```json
{
  "schema": "...",
  "ruleSet": { "domainRules": [ {
    "name": "checkSsnLen", "kind": "CONDITION", "type": "CEL",
    "mode": "WRITE", "expr": "size(message.ssn) == 9",
    "params": { "dlq.topic": "bad-data" }, "onFailure": "DLQ"
  } ] }
}
```

`kind` is `CONDITION` or `TRANSFORM`; `mode` is `WRITE`/`READ`/`WRITEREAD` for domain rules and
`UPGRADE`/`DOWNGRADE`/`UPDOWN` for migration rules; `onFailure` defaults to `ERROR` and also accepts
`NONE`, `DLQ` or a custom action. Needs `io.confluent:kafka-schema-rules` on the client, version 7.4+
alongside the serializer.

**Enforcement is client-side, in the serializer — not broker-side.** That is not Schema Validation,
which is a separate broker feature. A producer without the rule executor configured is unconstrained.

### Where rules do not run

| Surface | Status |
|---|---|
| Flink SQL, ksqlDB | *"don't support rules execution in either Confluent Platform or Confluent Cloud"* |
| Kafka Connect on Confluent Cloud | *"doesn't support rules execution"* |
| Referenced (non-root) schemas | Not executed, except inline rules |
| DLQ action from .NET, Go, Python, JavaScript | Not supported |
| Inline rules | No `onSuccess`/`onFailure`; a violation always throws |

A pipeline whose only writers are Cloud Connect and Flink SQL therefore gets **no rule enforcement**,
whatever the package. Enforcement needs a client you control, with the executor on its classpath.

## Lineage: "7 days" is a lookback, not a window

The package table's row label invites a misreading. The lineage graph always shows the last 10 minutes;
Advanced adds pre-set windows up to **24 hours** (*"maximum size of a pre-set time window"*) plus
*"a custom date and time window ... going back 7 days for a selected 1 hour block."* Advanced is not
7 days of continuous lineage. Lineage graph *search* is also an Advanced differentiator.

## Conflicts and Gaps

- **Rule billing scope.** The billing docs say *"Data quality rules are billed per rule, per hour"*
  with encryption as an example; the pricing page mentions only encryption rules. Treat the docs as
  governing — a plain CEL rule is **likely billed**, but the figure is UNVERIFIED.
- UNVERIFIED: Advanced's per-schema overage rate beyond 20,000; the $/rule/hour rate; what happens on
  exceeding the exporter count (not a billing dimension); whether Support can effect a downgrade.
- Self-managed Connect with `kafka-schema-rules` on the classpath plausibly executes rules — the
  documented restriction names Connect *on Confluent Cloud*. **UNVERIFIED**; test before relying on it.

## Related

- [concepts/confluent-cloud-platform.md](confluent-cloud-platform.md)
- [concepts/cloud-flink.md](cloud-flink.md)
- [specs/cost-dimensions.yaml](../specs/cost-dimensions.yaml)
