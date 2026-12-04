---
id: S07
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Materialize bronze topics as Iceberg tables on the lab's own S3 bucket"
status: backlog
depends_on: [S02, S03, S06]
agent: lakehouse-architect
files: [infra/modules/tableflow/main.tf, infra/modules/tableflow/variables.tf, infra/ephemeral/main.tf, tests/integration/test_tableflow_lands_iceberg.py]
updated: 2026-12-04
---

## Description

Enables Tableflow on the topic layers so Kafka topics become Iceberg tables in the S3 bucket
S02 created, with no hand-written sink job. Delivers AT-007 and AT-008. This is the story that
closes the IAM trust cycle S02 deliberately left open, and it depends on S06 because a topic
with no registered schema cannot be enabled at all.

## Actual Plan

1. `infra/modules/tableflow/main.tf` — copy DESIGN Pattern 2b verbatim. Two resources:
   - `confluent_provider_integration.tableflow` with `display_name = "tableflow-${var.session_id}"`,
     `environment { id }`, `aws { customer_role_arn = var.customer_role_arn }`.
   - `confluent_tableflow_topic.layer`, `for_each` over the enabled topics, with
     `byob_aws { bucket_name, provider_integration_id }` — **`provider_integration_id` is
     required**, and the v1.0 design's bucket-plus-role-ARN pair was not sufficient to enable
     anything.
   `credentials {}` must carry a **Tableflow** API key: a Flink API key cannot reach Tableflow
   APIs (`.claude/kb/confluent/patterns/terraform-confluent-provider.md:190`).
2. **Close the IAM cycle, in two passes.** `confluent_provider_integration` exports
   `aws.iam_role_arn` and `aws.external_id`, which are exactly what S02's trust policy variables
   take. Pass 1: apply the ephemeral stack to create the integration. Pass 2: feed both outputs
   into `infra/persistent` and re-apply so the role trusts Confluent. Document this ordering in
   the module header and in the runbook (S11), because an undocumented two-pass apply reads as a
   broken module.
3. `infra/modules/tableflow/variables.tf` — `tableflow_topics` (map), `bucket_name`,
   `customer_role_arn`, `tableflow_api_key`, `tableflow_api_secret`, `environment_id`,
   `cluster_id`, `session_id`. **No write-mode variable**: the mode is derived from
   `cleanup.policy` + `changelog.mode` and there is no settable field in the API, CLI or
   provider (ADR-003).
4. `infra/ephemeral/main.tf` — replace S03's commented placeholder with the real
   `module "tableflow"` block, wired to the persistent tier's `bucket_name` and `role_arn`
   (passed in as variables, not via remote state — the tiers stay decoupled).
5. **Order of operations is load-bearing** and must appear as a comment in the module:
   bucket empty and in the cluster's region → IAM role and provider integration → key *and*
   value schema registered (S06) → `cleanup.policy` and `changelog.mode` set → enable Tableflow
   → only then any catalog integration. Source:
   `.claude/kb/confluent/patterns/tableflow-to-iceberg.md:18-25`.
6. Set `retention_ms` explicitly to `604800000` (7 days, the default) so the value is visible in
   the diff rather than implied, and leave `data_retention_ms` off — it is Limited Availability
   with a 30-day minimum, which a 2–3 hour session cannot exercise.
7. Each session **drops and recreates** the Tableflow-managed tables at seed time, per ADR-005's
   consequence, so bronze Iceberg tables do not accumulate duplicate history across re-seeds and
   AT-015's row-count reconciliation holds. Implement as a documented `make` step calling
   `CloudClient`, not as a Terraform lifecycle hook.
8. `tests/integration/test_tableflow_lands_iceberg.py` — marked `integration`/`cloud`.
   `test_three_layers_materialize` (AT-007) polls `CloudClient.tableflow_state(topic)` up to
   **2x the ~5-minute freshness target** before failing, so lag is distinguished from breakage;
   `test_files_under_bucket_prefix` (AT-008) lists S3 under
   `s3://{prefix}-streamhouse/{layer}/{topic}/` and asserts objects exist — proving BYOS rather
   than Confluent-managed storage.

## Architecture

```
S02 (persistent)                      S03 (ephemeral)
 bucket [empty, cluster region]        environment + cluster + 16 topics (+ schemas from S06)
 iam_role ─ trust policy (vars) ◀──┐            │
                                   │            ▼
                      pass 2       │   confluent_provider_integration
                  iam_role_arn ────┘            │  exports iam_role_arn, external_id
                  external_id                   ▼
                                       confluent_tableflow_topic
                                         byob_aws{bucket_name, provider_integration_id}
                                                 │  [mode DERIVED from cleanup.policy+changelog.mode]
                                                 ▼
                      s3://{prefix}-streamhouse/{layer}/{topic}/   [AT-008]
                      ~5 min freshness; poll 2x before failing     [AT-007]
```

## Acceptance Criteria

- [ ] `confluent_provider_integration` is present and `byob_aws` passes
      `provider_integration_id`; a plan without it fails
- [ ] `grep -rn 'write_mode\|table_mode' infra/modules/tableflow/` returns **nothing**
- [ ] Iceberg tables appear for all three layers within 2x the freshness window (AT-007)
- [ ] S3 objects exist under the documented prefix, and the test asserts BYOS rather than
      managed storage (AT-008)
- [ ] The two-pass IAM apply is documented in the module header and the role's trust policy
      names the integration's `external_id` after pass 2
- [ ] `confluent_tableflow_catalog_integration` appears **nowhere** in the repo (it does not exist)
- [ ] Enabling Tableflow on a topic with no registered value schema fails with a clear error,
      verified once deliberately
- [ ] Re-seeding drops and recreates the managed tables, so bronze row counts reconcile to
      source rather than doubling

## Open Questions

- **Iceberg REST Catalog vs AWS Glue** (DEFINE Open Question #2). *Proposed default: use the
  built-in Iceberg REST Catalog for M1 and add no catalog integration at all* — it needs no AWS
  wiring and M1 has no external reader. Note the constraint that lands at M3: the built-in
  catalog does **not** vend credentials for BYOS buckets, so a Trino/Snowflake reader will need
  its own bucket access regardless. Glue is a one-resource addition later
  (`confluent_catalog_integration`, cluster-level, addable only after a topic materializes).
  Confirm at /define before M3.
