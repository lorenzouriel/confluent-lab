# Tableflow to Iceberg (BYOS on AWS S3)

> **Purpose**: End-to-end enablement of a Kafka topic as an Iceberg table, using Bring Your Own Storage on S3
> **Confidence**: 0.90 (delete mechanism SECONDARY, orphan-file removal UNVERIFIED, both labelled)
> **Source Verified**: 2026-12-04 — docs.confluent.io (primary, web fetch)

This is the applied how-to. Explanations (write-mode derivation, semantics, limits) live in
[../concepts/tableflow.md](../concepts/tableflow.md) and are not restated here.

## When to Use

- Landing a bronze/silver/gold topic as an Iceberg table with no hand-written sink job.
- The lab's storage choice: BYOS on S3. External catalogs (Glue) are only possible with BYOS.
- Provisioning Tableflow through Terraform, where the provider integration must be modelled explicitly.

## Implementation

### Order of operations

1. Create the S3 bucket: **same region as the Kafka cluster, and empty**.
2. Create the IAM role and the **provider integration** that binds Confluent to it (environment level).
3. Make sure the topic has a registered key **and** value schema (schemaless topics are unsupported).
4. Set `cleanup.policy` and Flink `changelog.mode` (this is the write-mode decision, see below).
5. Enable Tableflow on the topic, passing `bucket_name` and `provider_integration_id`.
6. Only after the topic materializes, add the external catalog integration (Glue).

> *"To use BYOS, Tableflow requires a provider integration to be configured at the environment level of the topic you're enabling Tableflow on."*

> *"You should start with an empty bucket when you first enable Tableflow. Existing objects in the bucket may cause Tableflow to fail to start or may be lost entirely during initialization."*

### `provider_integration_id` is required for BYOS

The provider integration is the object that binds Confluent to your AWS IAM role. The
`confluent_tableflow_topic` BYOS block takes `byob_aws { bucket_name, provider_integration_id }`.
A module that passes only a bucket and a role ARN is incomplete: model the integration as its own resource.
The creating resource is `confluent_provider_integration` (GA at 2.96.0) — see
[terraform-confluent-provider](terraform-confluent-provider.md). Multiple topics may share one bucket
and integration.

### IAM policy on the integration's role (verbatim action lists)

```json
{ "Version": "2012-10-17", "Statement": [
  { "Effect": "Allow",
    "Action": ["s3:GetBucketLocation", "s3:ListBucketMultipartUploads", "s3:ListBucket"],
    "Resource": ["arn:aws:s3:::<bucket-name>"] },
  { "Effect": "Allow",
    "Action": ["s3:PutObject", "s3:PutObjectTagging", "s3:GetObject", "s3:DeleteObject",
               "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
    "Resource": ["arn:aws:s3:::<bucket-name>/*"] } ] }
```

Cross-account KMS or bucket-versus-role accounts need extra statements (see configure-storage.html).

### Terraform skeleton

```hcl
# Provider: confluentinc/confluent v2.96.0 (2026-11-19). Arguments beyond those named in
# the research notes are NOT verified here; take them from the provider docs.
resource "confluent_tableflow_topic" "bronze" {
  # environment / kafka_cluster / topic identifiers: see terraform-confluent-provider.md
  byob_aws {
    bucket_name             = aws_s3_bucket.tableflow.bucket
    provider_integration_id = <provider integration id>   # resource name UNVERIFIED
  }
}
```

### Don't / Do: the catalog integration resource name

### Don't

```hcl
resource "confluent_tableflow_catalog_integration" "glue" { ... }   # does not exist
```

### Do

```hcl
resource "confluent_catalog_integration" "glue" { ... }   # real name, verified at v2.96.0
```

## Configuration

### Write mode: derived, never set

There is **no settable Tableflow write-mode knob** in the API, CLI, or Terraform. The v1 API exposes
`write_mode` only under `status`, read-only and deprecated. The mode comes from the topic's
`cleanup.policy` plus Flink `changelog.mode`; use the derivation table in
[../concepts/tableflow.md](../concepts/tableflow.md). Set the two inputs in Flink DDL, see
[flink-sql-changelog-modes.md](flink-sql-changelog-modes.md) and [../concepts/cloud-flink.md](../concepts/cloud-flink.md).

> *"Write mode can't be changed while Tableflow is enabled. To change write mode, you must disable Tableflow, change your Kafka or Flink configurations, and then re-enable Tableflow, which creates a new table."*

Decide before first materialization. Storage type, bucket, and write mode are one-way doors per topic.

### Settable `spec.config` fields

| Setting | Default | Description |
|---------|---------|-------------|
| `retention_ms` | `604800000` (7d) | Max snapshot age. Minimum `86400000` (24h) |
| `data_retention_ms` | off (`"0"`) | Row-level TTL. **Limited Availability**, min non-zero 30d. Also a Terraform argument |
| `error-handling.mode` | `SUSPEND` | `SKIP`, or `LOG` to a DLQ (Avro/Protobuf only) |
| `metadata_column_naming_scheme` | cloud-dependent via API/CLI | `DEFAULT` or `PORTABLE` |

Snapshot count is bounded 10 to 100 and is *"not user-configurable"*. Freshness is about 5 minutes and has
no setting. Compaction has no schedule field.

### What Tableflow maintains for you

> *"Tableflow automatically manages table maintenance, compaction, and cleanup across supported catalogs and table formats."*

- **Compaction**: automatic, triggered by small-file accumulation.
- **Snapshot expiry**: a snapshot is removed asynchronously when past `retention_ms` or when more than 100 exist,
  together with data files no remaining snapshot needs.
- **Orphan-file removal: UNVERIFIED.** Docs mention it only as a Glue optimizer you must not enable.
  Do not assert that Tableflow performs it.
- **Delete mechanism: SECONDARY tier.** Confluent blog posts describe merge-on-read with equality deletes;
  the docs never name it. Treat as practitioner-level, not contract (detail in the concept file).

> *"Do not enable Glue table optimization features from the Glue or Lake Formation console when using Tableflow with Iceberg tables registered in the AWS Glue Data Catalog."*

## Example Usage

Enabling by CLI (flag set is documented; the write-mode flag does not exist):

```bash
confluent tableflow topic enable <topic> --cluster <lkc-id> \
  --storage-type <byos-aws-value> --provider-integration <cspi-id> \
  --bucket-name <bucket> --table-formats ICEBERG --retention-ms 604800000
# The value spelling for --storage-type is not captured in the research notes: verify
# against `confluent tableflow topic enable --help` before use.
```

Glue sync, once the topic is materialized:

- A catalog integration is cluster-level, one per catalog type, read-only, and references the provider integration.
- Console generates the Glue permission policy; the literal action list is **UNVERIFIED** (not published).
- Glue database name defaults to the cluster ID; each topic becomes a table.
- Catalog sync stays `PENDING` until at least one topic is enabled.

Credentials: a Flink API key cannot reach Tableflow APIs. dbt's `tableflow` config needs a global API key or OAuth.
Removing the `tableflow` config in dbt does **not** disable Tableflow. Terraform replaces the tableflow topic
if `bucket_name` or `provider_integration_id` changes (ForceNew). dbt instead disables and re-enables.

Reading: the built-in Iceberg REST Catalog does not vend credentials for BYOS buckets, so the reading engine
needs its own bucket access. Flink reads Tableflow tables only via snapshot queries.

Cost: topic-hours, GB-processed, and an upsert-only index component. Rates are deliberately not here; see
[../specs/cost-dimensions.yaml](../specs/cost-dimensions.yaml).

## Conflicts and Gaps

- **Delete mechanism**: SECONDARY (blog) only. Position deletes and Iceberg format version are UNVERIFIED.
- **Orphan-file removal**: UNVERIFIED.
- **Provider integration Terraform resource name**: UNVERIFIED.
- **`UPSERT_HISTORY`** appears in the API status enum and is undocumented: UNVERIFIED.
- **Write-mode immutability**: docs say disable, change, re-enable. Confluent's agent-skills repo (COMMUNITY tier)
  says the mode is cached keyed by topic name in the S3 `table_path`, so both the Tableflow topic and the Kafka
  topic may need recreating. Treat docs as the contract and the other as a warning.
- **Bucket immutability**: true for Terraform (ForceNew); over-strong for the dbt path.
- **Metadata column default is cloud-dependent**: `PORTABLE` on Google Cloud, `DEFAULT` on AWS and
  Azure, per API, CLI and Terraform alike. **On this AWS lab, expect `DEFAULT`** — an earlier note
  claiming the Console defaults to `PORTABLE` is unsupported and would predict the wrong column names.
- Max Tableflow topics per cluster and ADLS RBAC role list: UNVERIFIED (not needed for S3).

## See Also

- [../concepts/tableflow.md](../concepts/tableflow.md)
- [../concepts/cloud-flink.md](../concepts/cloud-flink.md)
- [flink-sql-changelog-modes.md](flink-sql-changelog-modes.md)
- [terraform-confluent-provider.md](terraform-confluent-provider.md)
- [../specs/cost-dimensions.yaml](../specs/cost-dimensions.yaml)
