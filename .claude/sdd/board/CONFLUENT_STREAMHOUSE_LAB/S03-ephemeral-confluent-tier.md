---
id: S03
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Provision and tear down the ephemeral Confluent footprint"
status: backlog
depends_on: [S01]
agent: ci-cd-specialist
files: [infra/ephemeral/main.tf, infra/modules/environment/main.tf, infra/modules/cluster/main.tf, infra/modules/cluster/topics.tf, libs/cflab/src/cflab/cloud/client.py, tests/integration/test_terraform_idempotent.py]
updated: 2026-12-04
---

## Description

Builds the **ephemeral** half of ADR-005: the environment, Basic cluster, topics, service
accounts, ACLs, Schema Registry config and Flink compute pool, all created at session start and
destroyed at session end with local state. Delivers AT-001, AT-002 and AT-003. Also lands
`cflab.cloud.client`, the Confluent Cloud API wrapper that S07's and S10's tests both call, so
it belongs with the infrastructure it inspects rather than duplicated later.

## Actual Plan

1. `infra/ephemeral/providers.tf` — pin `confluentinc/confluent` to **`2.96.0`** exactly
   (the version the whole KB domain is stamped against; see
   `.claude/kb/confluent/patterns/terraform-confluent-provider.md:7`). Provider credentials from
   `CONFLUENT_CLOUD_API_KEY` / `_SECRET`. **No backend block** — local state by design (ADR-007).
2. `infra/modules/environment/main.tf` — **two** `confluent_environment` resources, per the
   corrected ADR-002:
   - `confluent_environment.lab` with `stream_governance { package = "ESSENTIALS" }`, never upgraded.
   - `confluent_environment.governance_session`, `count = var.enable_advanced_governance ? 1 : 0`,
     `package = "ADVANCED"`, named `${var.environment_name}-governance-${var.session_id}`.
   Copy the block from DESIGN Pattern 1 verbatim. **Do not add a package variable to the lab
   environment**: Advanced → Essentials is not permitted and the only exit is deleting the
   environment (`.claude/kb/confluent/concepts/stream-governance.md:44`).
   `variables.tf` takes `environment_name`, `enable_advanced_governance` (bool, default `false`),
   `session_id`. `outputs.tf` exports `environment_id`, `governance_environment_id`
   (via `try(...[0].id, null)`), `schema_registry_id`.
3. `infra/modules/cluster/main.tf` — `confluent_kafka_cluster` with `basic {}`,
   `availability = "SINGLE_ZONE"`, and **no `prevent_destroy`** (this tier must be destroyable).
   Service accounts: `connect` (write bronze), `flink` (read bronze, write silver/gold),
   `terraform` (management), `billing` (isolated, broadest). Permissions use
   **`confluent_kafka_acl` with `pattern_type = "PREFIXED"`, not `confluent_role_binding`** —
   Basic does not support RBAC for in-cluster resources. Copy the ACL block from DESIGN's
   "Don't / Do: in-cluster permissions on Basic".
4. `infra/modules/cluster/topics.tf` — `confluent_kafka_topic` for 16 bronze +
   silver + gold topics, from DESIGN Pattern 1's `locals` block. Bronze:
   `cleanup.policy = "delete"`, `retention.ms = "604800000"`. Silver/gold:
   `cleanup.policy = "compact"`. `config` is a **map (`=`), not a block**. The 16 bronze topic
   names derive from `rcd_data.routing.tables_for("postgres")`
   (`/home/lorenzo/Workspace/Projects/labs/rcd-corp/rcd_data/routing.py:137`), verified to return
   exactly 16 names and to exclude the 3 `LOADTEST_ONLY` tables at `routing.py:50`.
5. `infra/modules/schema-registry/main.tf` — subject compatibility level; DQ rule definitions
   gated behind `var.enable_advanced_governance`. Add a header comment that **registering a rule
   does not enforce it**: enforcement is client-side in the serializer
   (`.claude/kb/confluent/concepts/stream-governance.md:113`). `data.confluent_schema_registry_cluster`
   is a **data source only** and needs `depends_on = [confluent_environment.lab]`.
6. `infra/modules/flink/main.tf` — `confluent_flink_compute_pool`. `max_cfu` is an **enum of
   `5,10,20,30,40,50`**; any other value fails validation
   (`.claude/kb/confluent/patterns/terraform-confluent-provider.md:73`). Default to `5` for the
   session budget. Add a `validation` block mirroring the enum so a bad value fails at plan time,
   not apply time.
7. `infra/ephemeral/main.tf` — composes environment, cluster, schema-registry and flink.
   **Leave a commented `module "tableflow"` placeholder**; S07 fills it. `variables.tf` takes
   region, `enable_advanced_governance`, `session_id`, topic list, session budget.
   `outputs.tf` exports bootstrap endpoint, SR URL and API keys, all marked `sensitive = true`.
8. `libs/cflab/src/cflab/cloud/client.py` — `CloudClient` over the Confluent Cloud REST API with
   methods `list_topics()`, `list_flink_statements()`, `tableflow_state(topic)`,
   `list_environments()`. Typed returns, no retries beyond a single backoff. Uses
   `cflab.config.Settings` from S01.
9. `tests/integration/test_terraform_idempotent.py` — pytest, marked `integration` and `cloud`.
   `test_second_plan_is_empty` asserts `terraform plan -detailed-exitcode` returns 0 after apply
   (AT-002); `test_destroy_leaves_nothing` asserts `CloudClient.list_environments()` contains
   neither environment name after destroy (AT-003).
10. `.github/workflows/terraform-validate.yml` — `fmt -check`, `validate` and `plan` only.
    **Never `apply`** (ADR-007 consequence); assert this by grepping the workflow in CI itself.

## Architecture

```
make up ──> terraform apply (infra/ephemeral, LOCAL state)
   │
   ├─ module environment ──> confluent_environment.lab            [ESSENTIALS, permanent]
   │                     └─> .governance_session  count=0|1       [ADVANCED, disposable]
   ├─ module cluster     ──> basic cluster + 4 service accounts
   │                     └─> confluent_kafka_acl PREFIXED         [NOT role_binding: Basic]
   │                     └─> 16 bronze (delete) + silver/gold (compact) topics
   ├─ module schema-reg  ──> compatibility + rules (gated)        [rules run in serializer]
   └─ module flink       ──> compute pool, max_cfu ∈ {5,10,20,30,40,50}
                                   ▲
   module tableflow ─ commented placeholder ─────── filled by S07
make down ──> terraform destroy ──> CloudClient.list_environments() == []
```

## Acceptance Criteria

- [ ] `terraform validate` exits 0 and the provider is pinned to exactly `2.96.0`
- [ ] `grep -r confluent_role_binding infra/` returns **nothing** (ACLs only, per Basic's limits)
- [ ] The environment module declares two environments and **no** package variable for the
      long-lived one; `grep stream_governance_package infra/` returns nothing
- [ ] `enable_advanced_governance = false` plans zero ADVANCED environments; `true` plans exactly one
- [ ] Topic count in the plan equals 16 bronze plus the declared silver/gold set, and the 16
      names match `routing.tables_for("postgres")` exactly
- [ ] `max_cfu = 7` fails at `terraform plan`, not at apply
- [ ] A second `terraform plan` after apply is empty (AT-002)
- [ ] After `terraform destroy`, `CloudClient.list_environments()` returns neither environment (AT-003)
- [ ] `terraform-validate.yml` contains no `apply`, asserted by a grep step inside the workflow
- [ ] `tests/integration/test_terraform_idempotent.py` skips cleanly with no credentials present
