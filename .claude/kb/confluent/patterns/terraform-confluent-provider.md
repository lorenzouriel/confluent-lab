# Terraform Confluent Provider (Two-Tier State)

> **Purpose**: Provision an ephemeral Confluent Cloud lab with `confluentinc/confluent` 2.96.0: correct resource names, ACLs on Basic, persistent/ephemeral state split
> **Confidence**: 0.95
> **Source Verified**: 2026-12-04 — registry.terraform.io / docs.confluent.io (primary, web fetch)

Version stamp: provider `confluentinc/confluent` **2.96.0** (published 2026-11-19); docs and Go source read at tag `v2.96.0`.

## When to Use

- A Confluent Cloud lab created and destroyed per session
- Tableflow on your own S3 bucket (BYOS) without a persistent Confluent footprint
- Avoiding wrong-name and wrong-mechanism traps from earlier designs

## Implementation

### Two-tier state layout

```text
infra/
├── persistent/      # tier 1: AWS only, remote backend. Applied once, never destroyed per session
│   ├── backend.tf   #   S3 state bucket
│   └── s3_iam.tf    #   Tableflow bucket (starts EMPTY, cluster's region) + IAM role Confluent assumes
└── ephemeral/       # tier 2: ALL Confluent resources, local state. apply at start, destroy at end
    └── *.tf         #   environment, cluster, topics, service accounts, ACLs, API keys, Tableflow
```

Why: the bucket and IAM role must outlive a session (Tableflow's bucket choice is irreversible); Confluent
resources bill hourly and should be disposable, and local state leaves nothing to reconcile after `destroy`.
The layout is the lab's design, not a provider rule.

### Provider, environment, Basic cluster (ephemeral tier)

```hcl
terraform {
  required_providers {
    confluent = { source = "confluentinc/confluent", version = "2.96.0" }
  }
}

provider "confluent" {            # Option #1: several clusters per workspace
  cloud_api_key    = var.confluent_cloud_api_key    # or CONFLUENT_CLOUD_API_KEY
  cloud_api_secret = var.confluent_cloud_api_secret # or CONFLUENT_CLOUD_API_SECRET
}

resource "confluent_environment" "lab" {
  display_name = "lab-session"
  stream_governance { package = "ESSENTIALS" }   # ESSENTIALS | ADVANCED
}

resource "confluent_kafka_cluster" "lab" {
  display_name = "lab"
  availability = "SINGLE_ZONE"
  cloud        = "AWS"
  region       = "us-east-1"
  basic {}
  environment { id = confluent_environment.lab.id }
  # No prevent_destroy: registry examples set it, but this tier must be destroyable.
}
```

## Configuration

| Resource / argument | Shape | Note |
|---|---|---|
| `confluent_environment.stream_governance.package` | `ESSENTIALS` or `ADVANCED` | Updatable in the provider (no ForceNew) |
| `confluent_kafka_cluster` tier | Exactly one of `basic{}` `standard{}` `enterprise{}` `dedicated{cku}` `freight{}` | `freight` AWS-only |
| `confluent_kafka_topic.topic_name` | Required, **ForceNew** | `kafka_cluster.id` also ForceNew |
| `confluent_kafka_topic.partitions_count` | Default `6` | Increase in place; **decrease forces replacement** |
| `confluent_kafka_topic.config` | Optional **map** (`=`), not a block | Removing a key resets the server default |
| `confluent_tableflow_topic` storage | One of `managed_storage{}` `byob_aws{}` `azure_data_lake_storage_gen_2{}` `google_cloud_storage{}` | BYOS blocks and args are ForceNew |
| `byob_aws` | `bucket_name`, `provider_integration_id`, both Required | Bucket in the cluster's region |
| `confluent_flink_compute_pool.max_cfu` | Enum `5,10,20,30,40,50` | Other values fail validation |
| `confluent_api_key` | `owner{}` required; `managed_resource{}` present means cluster key | Key is the resource `id` |

## Example Usage

### Don't / Do: catalog integration resource name

```hcl
# Don't: does not exist at v2.96.0
resource "confluent_tableflow_catalog_integration" "glue" { ... }
```

```hcl
# Do: the resource is confluent_catalog_integration
resource "confluent_catalog_integration" "glue" {
  environment   { id = confluent_environment.lab.id }
  kafka_cluster { id = confluent_kafka_cluster.lab.id }
  display_name  = "glue"
  aws_glue { provider_integration_id = confluent_provider_integration.tableflow.id }
  credentials {                       # a TABLEFLOW API key
    key    = confluent_api_key.tableflow.id
    secret = confluent_api_key.tableflow.secret
  }
}
```

Evidence: v2.96.0 `docs/resources` has `confluent_catalog_integration.md` and nothing matching
`*tableflow_catalog*`. External catalogs require BYOS.

### Model the provider integration (required for BYOS)

`provider_integration_id` binds Confluent to the AWS IAM role and is **required** in `byob_aws`. The
original design passed only bucket and role ARN and omitted it. The creating resource is
`confluent_provider_integration`, GA at 2.96.0:

```hcl
resource "confluent_provider_integration" "tableflow" {
  display_name = "tableflow-${var.session_id}"
  environment  { id = confluent_environment.lab.id }
  aws { customer_role_arn = aws_iam_role.tableflow.arn }    # from the persistent tier
}

resource "confluent_tableflow_topic" "orders" {
  environment   { id = confluent_environment.lab.id }
  kafka_cluster { id = confluent_kafka_cluster.lab.id }
  display_name  = confluent_kafka_topic.orders.topic_name   # the Kafka topic name
  byob_aws {
    bucket_name             = var.tableflow_bucket          # from the persistent tier
    provider_integration_id = confluent_provider_integration.tableflow.id
  }
  credentials {
    key    = confluent_api_key.tableflow.id
    secret = confluent_api_key.tableflow.secret
  }
}
```

It exports `id` (shaped `cspi-4xg0q`) plus `aws.iam_role_arn` and `aws.external_id` — the values your
AWS trust policy needs, so the IAM role and this resource are mutually dependent. Break the cycle with
`confluent_provider_integration_setup` / `_authorization`, or apply in two passes.
`customer_role_arn` must be unique per environment; only `aws` is supported today.

### Don't / Do: in-cluster permissions on Basic

Basic clusters do not support RBAC roles for resources within the Kafka cluster. Role bindings still work
at environment and organization scope.

```hcl
# Don't: confluent_role_binding for in-cluster access on a Basic cluster
resource "confluent_role_binding" "connect_write_bronze" { ... }  # topic-scoped crn_pattern
```

```hcl
# Do: an ACL with a PREFIXED pattern, e.g. one service account per topic-name prefix
resource "confluent_kafka_acl" "connect_write_bronze" {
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

If `confluent_role_binding` is used at higher scope, leave `disable_wait_for_ready` unset: skipping
propagation can produce HTTP 403s.

### Governance package lifecycle

`stream_governance { package = ... }` is updatable in the provider, but Confluent does not allow
Advanced → Essentials — the only exit is deleting the environment. So the Advanced session gets its own
short-lived `confluent_environment`, never the long-lived one. The Don't/Do pair and the reasoning live
in [stream-governance](../concepts/stream-governance.md); rates in
[cost-dimensions](../specs/cost-dimensions.yaml).

### Schema Registry in the same apply

`data.confluent_schema_registry_cluster` is a **data source only**; add `depends_on = [confluent_environment.lab]` when both are in one apply.

### Ephemeral lifecycle

- `apply` at session start, `destroy` at the end; the persistent tier is untouched.
- **Re-seed data on every apply.** Do not snapshot and restore cluster state.
- Bucket, storage kind and write mode are one-way per topic: [tableflow-to-iceberg](tableflow-to-iceberg.md).
- Basic caps partition create/delete at 250 per 5 min and API keys at 50; fast cycles can hit them.

## Conflicts and Gaps

- **Terraform vs dbt on storage change**: Terraform destroys and recreates the Tableflow topic (ForceNew).
  The dbt adapter disables and re-enables Tableflow, which Confluent may reject for a while.
- **UNVERIFIED**: ForceNew behaviour of `confluent_kafka_cluster` (`cloud`, `region`, `availability`
  and tier are *assumed* replacement-forcing); the argument-level ForceNew map of
  `confluent_catalog_integration`; the arguments of `confluent_flink_materialized_table`.
- A Flink API key cannot reach Tableflow APIs; use a separate Tableflow key. A provider-level Tableflow key
  overrides a resource-level `credentials {}` block.

## See Also

- [confluent-cloud-platform](../concepts/confluent-cloud-platform.md)
- [stream-governance](../concepts/stream-governance.md)
- [tableflow](../concepts/tableflow.md)
- [tableflow-to-iceberg](tableflow-to-iceberg.md)
- [cost-dimensions](../specs/cost-dimensions.yaml)
- [Terraform modules](../../terraform/concepts/modules.md) (generic module practice)
