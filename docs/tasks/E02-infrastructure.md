# E02 — Infrastructure

> **Goal:** both Terraform tiers provision and tear down cleanly, with the ephemeral footprint
> provably gone afterwards. **Depends on:** E01. **Stories:** 4. **Source:** PLAN.md Phase 2.

Two tiers, two lifecycles — PLAN.md's framing. AWS is durable because Tableflow's bucket choice is
irreversible; Confluent is disposable because it bills hourly. Three of this epic's criteria are
`grep` assertions, because each corresponds to a trap in PLAN.md's table that is invisible until
it costs a session.

**Epic done when** all seven of PLAN.md Phase 2's boxes are ticked, distributed below.

> **Copy, do not derive:** the HCL comes from Patterns 1 and 2b of
> `.claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md`, and the two IAM action lists are
> verbatim at `.claude/kb/confluent/patterns/tableflow-to-iceberg.md:40-51` — bucket scope on
> lines 44-46, object scope on 47-50. Transcribe them; a hand-written policy is how `s3:*`
> creeps in.

---

## E02-S01 — Persistent AWS tier: bucket, IAM role, two-pass trust policy

**Files:** `infra/persistent/*.tf`, `infra/modules/storage-aws/*.tf`
**Depends on:** E01-S01 &nbsp;·&nbsp; **Source:** PLAN.md Phase 2, "Persistent (AWS, applied once)"

### Plan

1. S3 bucket with **`prevent_destroy`** and **versioning**. Applied once; never destroyed by a
   session teardown.
2. IAM role with the **two verbatim action lists** PLAN.md cites — bucket-scope and
   object-scope — and **no `s3:*`**. Transcribe them from
   `.claude/kb/confluent/patterns/tableflow-to-iceberg.md:40-51`; a hand-written policy is how
   `s3:*` creeps in.
3. **Region validation asserting bucket region == cluster region.** PLAN.md requires it as a
   validation, so it fails at plan time rather than surfacing later as a Tableflow enablement
   error that does not mention regions.
4. **Ship the trust policy with `principal` and `external_id` as empty-defaulted variables.**
   PLAN.md is explicit that this is "the documented two-pass apply, not an oversight": the values
   do not exist until E04 creates the provider integration that exports them. Comment the two
   passes at the top of the module, or the next reader will treat an empty default as a bug and
   invent values.

### Done when

- [ ] `terraform validate` green in this tier *(PLAN Phase 2, box 1, persistent half)*
- [ ] The bucket carries `prevent_destroy` and versioning; a `destroy` attempt is refused
- [ ] `grep -rn '"s3:\*"' infra/` returns nothing
- [ ] Region validation fails the **plan** when bucket and cluster regions differ
- [ ] The trust-policy variables default to empty and the two-pass apply is documented in-module

---

## E02-S02 — Ephemeral: two environments, Basic cluster, ACLs, topics

**Files:** `infra/ephemeral/providers.tf`, `infra/modules/environment/*.tf`,
`infra/modules/cluster/*.tf`
**Depends on:** E01-S02 &nbsp;·&nbsp; **Source:** PLAN.md Phase 2, "Ephemeral (Confluent, per session)"

### Plan

1. Provider pinned to **exactly `2.96.0`**. PLAN.md gives the version and makes the pin a
   criterion, so a range is a failure, not a preference.
2. **Two environments**: `lab` at ESSENTIALS, **never upgraded**, and a `count`-gated
   `governance_session` at ADVANCED. PLAN.md's trap table gives the reason — the Stream
   Governance upgrade is **irreversible**, and the only exit is deleting the environment. That is
   why there is no package variable on the long-lived environment, and why
   `grep stream_governance_package` returning nothing is a criterion: the absence of the knob
   *is* the design.
3. Basic cluster, **4 service accounts**, and `confluent_kafka_acl` with **`PREFIXED`** patterns.
   **Not** `confluent_role_binding` — PLAN.md's trap table records that Basic has no in-cluster
   RBAC and the symptom is 403s on topic access.
4. **16 bronze topics** (`cleanup.policy=delete`) plus silver/gold (`compact`). Topic names come
   from `rcd_data.routing.tables_for("postgres")` — derive them, do not retype them, so the
   equality criterion holds by construction.

### Done when

- [ ] Provider pinned to exactly `2.96.0` *(PLAN Phase 2, box 1, pin half)*
- [ ] `grep -r confluent_role_binding infra/` and `grep -r stream_governance_package infra/`
      both return **nothing** *(PLAN Phase 2, box 2)*
- [ ] `enable_advanced_governance=false` plans **0** ADVANCED environments; `true` plans
      exactly **1** *(PLAN Phase 2, box 3)*
- [ ] Topic names match `routing.tables_for("postgres")` exactly, **16** of them
      *(PLAN Phase 2, box 4)*
- [ ] Bronze topics are `cleanup.policy=delete`; silver/gold are `compact`

---

## E02-S03 — Ephemeral: Schema Registry, Flink pool, composition, Cloud client

**Files:** `infra/modules/schema-registry/*.tf`, `infra/modules/flink/*.tf`,
`infra/ephemeral/{main,variables,outputs}.tf`, `libs/cflab/src/cflab/cloud/client.py`
**Depends on:** E02-S02 &nbsp;·&nbsp; **Source:** PLAN.md Phase 2, ephemeral paragraph, final two lines

### Plan

1. Schema Registry configuration and a Flink compute pool with **`max_cfu=5`**.
2. **`max_cfu` must fail at plan, not apply.** PLAN.md makes this a criterion, which means a
   `validation` block mirroring the allowed values — a plan-time failure costs seconds, an
   apply-time failure costs a provisioning round trip inside a metered session.
3. Compose the ephemeral tier: environment, cluster, schema-registry, flink. Leave a commented
   placeholder where E04's Tableflow module will go, so the composition point is obvious rather
   than requiring a reread of this story.
4. `libs/cflab/src/cflab/cloud/client.py` — the Cloud API wrapper **PLAN.md says Phases 4 and 6
   both call**. It belongs here, with the infrastructure it inspects, rather than being written
   twice later. It needs at minimum `list_environments()` (E02-S04's teardown proof),
   `list_flink_statements()` (E06-S02's `make down` check) and Tableflow state
   (E04-S03's landing poll).

### Done when

- [ ] `terraform validate` green in the ephemeral tier *(PLAN Phase 2, box 1, ephemeral half)*
- [ ] `max_cfu = 7` fails at **plan**, not apply *(PLAN Phase 2, box 5)*
- [ ] `CloudClient` exposes the three read methods E02-S04, E04-S03 and E06-S02 depend on
- [ ] The Tableflow composition placeholder is present and commented

---

## E02-S04 — Terraform CI, idempotency and teardown proof

**Files:** `.github/workflows/terraform-validate.yml`, `tests/integration/test_terraform_idempotent.py`
**Depends on:** E02-S03 &nbsp;·&nbsp; **Source:** PLAN.md Phase 2, boxes 6 and 7

### Plan

1. `tests/integration/test_terraform_idempotent.py`, marked `integration` and `cloud` so it stays
   out of the default run:
   - **AT-002** — a second `plan` after apply is empty.
   - **AT-003** — after `destroy`, `CloudClient.list_environments()` holds **neither**
     environment. Both, because E02-S02 creates two and only checking the main one would miss a
     leaked ADVANCED environment, which is the expensive one and cannot be downgraded.
2. `.github/workflows/terraform-validate.yml` — `fmt -check`, `validate`, `plan`. **No `apply`.**
3. **The no-apply property is asserted by a grep step inside the workflow**, per PLAN.md. CI with
   apply rights could spend the trial credits this whole plan is built to protect, so the
   constraint is enforced in the file that would violate it.

### Done when

- [ ] A second `plan` after apply is empty *(AT-002, PLAN Phase 2, box 6a)*
- [ ] After `destroy`, `CloudClient.list_environments()` holds neither environment
      *(AT-003, PLAN Phase 2, box 6b)*
- [ ] `terraform-validate.yml` contains no `apply`, asserted by a grep step **inside** the
      workflow *(PLAN Phase 2, box 7)*
- [ ] Both tests skip cleanly with no credentials present
