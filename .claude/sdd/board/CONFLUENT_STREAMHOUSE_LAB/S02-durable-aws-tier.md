---
id: S02
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Provision the durable S3 bucket and the IAM role Tableflow assumes"
status: backlog
depends_on: [S01]
agent: aws-data-architect
files: [infra/persistent/main.tf, infra/modules/storage-aws/main.tf, infra/persistent/outputs.tf]
updated: 2026-12-04
---

## Description

Builds the **persistent** half of ADR-005's two-tier state: an S3 bucket that outlives every
session and the IAM role Confluent assumes to write Iceberg data into it. This is applied once
and never destroyed by `make down`, because Tableflow's bucket choice is irreversible per topic
and losing it loses all Iceberg history. Prerequisite for Story S07, which cannot enable
Tableflow without the role ARN this story outputs.

## Actual Plan

1. `infra/modules/storage-aws/main.tf` — `aws_s3_bucket` with
   `lifecycle { prevent_destroy = true }`, versioning enabled, and
   `aws_s3_bucket_server_side_encryption_configuration`. **The bucket must start empty and sit
   in the same region as the Kafka cluster**; both are hard Tableflow requirements, documented
   verbatim at `.claude/kb/confluent/patterns/tableflow-to-iceberg.md:20` and `:29`
   (*"Existing objects in the bucket may cause Tableflow to fail to start or may be lost
   entirely during initialization"*). Add a `validation` on the region variable asserting it
   equals the Confluent region variable.
2. Same file — `aws_iam_role` with a trust policy, and `aws_iam_role_policy` carrying the
   **two verbatim action lists** from `.claude/kb/confluent/patterns/tableflow-to-iceberg.md:40-51`:
   bucket-level `s3:GetBucketLocation`, `s3:ListBucketMultipartUploads`, `s3:ListBucket` on
   `arn:aws:s3:::<bucket>`; object-level `s3:PutObject`, `s3:PutObjectTagging`, `s3:GetObject`,
   `s3:DeleteObject`, `s3:AbortMultipartUpload`, `s3:ListMultipartUploadParts` on
   `arn:aws:s3:::<bucket>/*`. Do not broaden to `s3:*`.
3. **The trust policy cannot be written yet, and that is expected.** It must name Confluent's
   principal and an `sts:ExternalId` that only exist once
   `confluent_provider_integration` is created in S07 — the resource exports
   `aws.iam_role_arn` and `aws.external_id` while *requiring* `customer_role_arn` as input.
   Ship this story with the trust policy taking both as **variables defaulted to empty**, and a
   comment naming the two-pass apply. S07 supplies the real values. This is the documented
   cycle, not an oversight.
4. `infra/modules/storage-aws/variables.tf` — `bucket_name`, `layer_prefixes`
   (default `["bronze", "silver", "gold"]`), `confluent_principal_arn`, `confluent_external_id`,
   `aws_region`. `outputs.tf` — `bucket_arn`, `bucket_name`, `role_arn`.
5. `infra/persistent/providers.tf` — AWS provider, plus the `backend "s3"` block **commented
   out** with the bootstrap ordering spelled out inline: the backend lives in the bucket this
   stack creates, so the first `apply` runs with local state and then migrates with
   `terraform init -migrate-state` (ADR-007 consequence). `main.tf` composes the module;
   `variables.tf` takes `bucket_prefix` and `aws_region`; `outputs.tf` re-exports
   `bucket_name` and `role_arn` for the ephemeral tier to consume.
6. Prefix layout is fixed and documented as immutable:
   `s3://{prefix}-streamhouse/{layer}/{topic}/` (ADR-005).

## Architecture

```
terraform apply (infra/persistent, ONCE)
        │
        ├──> aws_s3_bucket  [prevent_destroy, versioned, empty at creation]
        │         └── s3://{prefix}-streamhouse/{bronze,silver,gold}/{topic}/
        │
        └──> aws_iam_role + policy  [2 statements, bucket + object scope]
                  ▲
                  │ trust policy needs principal + external_id
                  └──── supplied in pass 2 by S07's confluent_provider_integration
outputs: bucket_name, role_arn ──> consumed by S07
```

## Acceptance Criteria

- [ ] `terraform init && terraform validate` exits 0 in `infra/persistent/`
- [ ] `terraform plan` shows exactly one bucket and one role, and the bucket carries
      `prevent_destroy = true`
- [ ] The IAM policy contains the two action lists verbatim, with **no wildcard action**
      (grep for `"s3:*"` returns nothing)
- [ ] Region validation fails the plan when the bucket region and Confluent region differ
- [ ] The `backend "s3"` block is present but commented, with the migrate-state bootstrap
      documented in the same file
- [ ] `terraform destroy` on this stack is refused while `prevent_destroy` holds, verified by
      running it and capturing the error
- [ ] No `*.tfstate` file is committed (`git status --porcelain` clean after a plan)

## Open Questions

- Terraform state location (DEFINE Open Question #5) is **resolved by ADR-007** and needs no
  further input: S3 backend here, local state for the ephemeral tier.
