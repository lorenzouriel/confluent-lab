# E04 — Lakehouse

> **Goal:** Kafka topics materialized as Iceberg tables in the lab's **own** S3 bucket.
> **Depends on:** E02, E03. **Stories:** 3. **Source:** PLAN.md Phase 4.

Runs in parallel with E05. PLAN.md calls the order of operations "load-bearing" and gives it as a
chain: empty bucket in the cluster's region → role + integration → **key and value schema
registered** → `cleanup.policy` and `changelog.mode` set → enable → only then any catalog
integration. The schema step is why this epic depends on E03-S03.

**Epic done when** all seven of PLAN.md Phase 4's boxes are ticked, distributed below.

---

## E04-S01 — Provider integration and per-topic Tableflow enablement

**Files:** `infra/modules/tableflow/*.tf`
**Depends on:** E02-S03, E03-S03 &nbsp;·&nbsp; **Source:** PLAN.md Phase 4, paragraph 1

### Plan

1. `confluent_provider_integration` plus per-topic `confluent_tableflow_topic` with
   `byob_aws { bucket_name, provider_integration_id }`.
2. **`provider_integration_id` is required** — PLAN.md states flatly that "a bucket and a role
   ARN alone enable nothing". A module taking only those two looks complete and enables nothing,
   so the plan-fails criterion below is the guard.
3. **`credentials {}` needs a Tableflow key.** A Flink key cannot reach these APIs. Wire a
   distinct credential rather than reusing the Flink one, which would fail with an authorization
   error that does not mention key types.
4. **No write-mode argument.** PLAN.md's Phase 3 table and its trap row both record that
   Tableflow's write mode is **derived** from `cleanup.policy` + `changelog.mode`; there is
   nothing to set. The `grep` criterion exists so a future reader cannot add one back.
5. **`confluent_tableflow_catalog_integration` does not exist.** The catalog integration is a
   separate resource and is addable only after a topic has materialized — which is M3 work and
   out of this epic entirely.

### Done when

- [ ] A plan **without** `provider_integration_id` fails *(PLAN Phase 4, box 1)*
- [ ] `grep -rn 'write_mode\|table_mode' infra/modules/tableflow/` returns **nothing**
      *(PLAN Phase 4, box 2)*
- [ ] `confluent_tableflow_catalog_integration` appears **nowhere** in the repo
      *(PLAN Phase 4, box 5)*
- [ ] The Tableflow credential is distinct from the Flink credential
- [ ] E02-S03's composition placeholder is replaced with this module

---

## E04-S02 — Close the IAM trust cycle; own the per-session table lifecycle

**Files:** `infra/persistent/*.tf` (second pass), `infra/ephemeral/main.tf`, `Makefile` (seed step)
**Depends on:** E02-S01, E04-S01 &nbsp;·&nbsp; **Source:** PLAN.md Phase 4, paragraphs 2 and 4

### Plan

1. **Close Phase 2's IAM cycle.** The integration exports `aws.iam_role_arn` and
   `aws.external_id`, "which are exactly what the trust policy wants". The sequence PLAN.md
   gives: apply ephemeral → feed both into persistent → re-apply. This is why E02-S01 shipped
   those variables empty-defaulted.
2. Document the two passes where someone running `make up` will meet them, not only in the
   module. An undocumented two-pass apply reads as a broken module and invites someone to
   "simplify" it into a cycle Terraform cannot resolve.
3. **Each session drops and recreates the managed tables at seed time**, so bronze Iceberg "does
   not double across re-seeds". Implement as a documented seed step driving `CloudClient` from
   E02-S03 — not as a Terraform lifecycle hook, which would couple table data to infrastructure
   state.

### Done when

- [ ] After pass 2, the role's trust policy names the integration's `external_id`
- [ ] Bronze row counts **reconcile to source** after a re-seed rather than doubling
      *(PLAN Phase 4, box 7)*
- [ ] The two-pass apply is documented in both the module and the session runbook path
- [ ] The table lifecycle lives in the seed step, not in Terraform

---

## E04-S03 — Prove Iceberg lands on our own bucket

**Files:** `tests/integration/test_tableflow_lands_iceberg.py`
**Depends on:** E04-S02 &nbsp;·&nbsp; **Source:** PLAN.md Phase 4, boxes 3, 4 and 6

### Plan

1. **AT-007** — Iceberg tables appear for all three layers inside **2× the ~5-minute freshness
   window**. Poll to that bound rather than failing on the first miss: PLAN.md's phrasing
   distinguishes *lagging* from *broken*, and a Tableflow table that is merely late is not a
   defect.
2. **AT-008** — S3 objects exist under `s3://{prefix}-streamhouse/{layer}/{topic}/`. This is the
   assertion that proves **BYOS** rather than Confluent-managed storage, which is a MUST in the
   plan's scope. Checking only that a table exists would pass under managed storage too.
3. **Verify the schemaless failure once, deliberately.** PLAN.md asks that enabling Tableflow on
   a schemaless topic "fails clearly". Knowing the error shape is what turns a future enablement
   failure into a five-minute fix instead of an afternoon.

### Done when

- [ ] Iceberg tables appear for all three layers inside 2× the ~5-min freshness window
      *(AT-007, PLAN Phase 4, box 3)*
- [ ] S3 objects exist under the documented prefix, proving BYOS
      *(AT-008, PLAN Phase 4, box 4)*
- [ ] Enabling on a schemaless topic fails clearly — verified once deliberately
      *(PLAN Phase 4, box 6)*
- [ ] The landing test distinguishes lag from breakage in its failure message
