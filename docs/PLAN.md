# Confluent Streamhouse Lab — Build Plan

> RCD Corp CDC → Kafka → Flink → Iceberg on Confluent Cloud, with the whole cloud footprint
> created and destroyed per session inside a **$25/session** ceiling (~16 sessions of a $400 trial).

**Sources of truth.** This file is the build order and the trap list. It does not restate them:

| For | Read |
|---|---|
| **The work, as epics and stories** | [`tasks/`](tasks/) — 6 epics, 23 stories, derived from this file |
| Requirements, acceptance tests, assumptions | [`DEFINE_CONFLUENT_STREAMHOUSE_LAB.md`](../.claude/sdd/features/DEFINE_CONFLUENT_STREAMHOUSE_LAB.md) (v1.1) |
| Architecture, 7 ADRs, 94-file manifest, code patterns | [`DESIGN_CONFLUENT_STREAMHOUSE_LAB.md`](../.claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md) (v1.1) |
| Verified Confluent facts, with citations | [`.claude/kb/confluent/`](../.claude/kb/confluent/) (12 files, fact-checked 2026-12-04) |

Inline paths below are written **relative to the repository root**, not to this file. `../rcd-corp`
is the sibling source-data repository.

---

## The system, once

```
┌─ LOCAL (docker compose) ────────────────┐   ┌─ CONFLUENT CLOUD (ephemeral) ──────────┐
│ postgres  [wal_level=logical,           │   │ environment  ESSENTIALS (permanent)    │
│            REPLICA IDENTITY FULL]       │   │ environment  ADVANCED   (disposable)   │
│    ▲ generator (rcd-data, :ro mount)    │   │ Basic cluster + ACLs (no RBAC on Basic)│
│    ▲ mutator  → UPDATE / DELETE         │   │ 16 bronze + silver + gold topics       │
│    │                                    │   │ Schema Registry  (32 subjects)         │
│ Debezium worker (self-managed) ─────────┼──▶│ Flink compute pool  max_cfu=5          │
└─────────────────────────────────────────┘   └────────────┬───────────────────────────┘
                                                           │ dbt-confluent 0.6.0
                                               silver (upsert) → gold (upsert) → scd2 (append)
                                                           │
                                                      TABLEFLOW  [write mode DERIVED]
                                                           ▼
┌─ AWS (persistent, survives teardown) ────────────────────────────────────────────────┐
│ s3://{prefix}-streamhouse/{bronze,silver,gold}/{topic}/   +   IAM role Confluent     │
│ assumes.  prevent_destroy.  Bucket starts EMPTY, in the cluster's region.            │
└──────────────────────────────────────────────────────────────────────────────────────┘
```

Two state tiers, on purpose (ADR-005): AWS is durable because Tableflow's bucket choice is
irreversible; Confluent is disposable because it bills hourly.

---

## Build order — 6 phases

| # | Phase | Delivers | Needs | Agent |
|---|---|---|---|---|
| 1 | Foundation | repo, `cflab` config, CI | — | @python-developer |
| 2 | Infrastructure | both Terraform tiers, up and down clean | 1 | @ci-cd-specialist |
| 3 | Source + CDC | 16 bronze topics with `c`/`u`/`d` + tombstones | 1, 2 | @streaming-engineer |
| 4 | Lakehouse | Iceberg tables on our own S3 | 2, 3 | @lakehouse-architect |
| 5 | Medallion | silver + gold, then SCD2 **behind a spike** | 2, 3 | @dbt-specialist |
| 6 | Guardrail + docs | cost watchdog, E2E spine, ADRs | all | @python-developer |

Phases 4 and 5 are independent of each other and can run in parallel.

---

## Phase 1 — Foundation

Everything imports `cflab.config`, so this lands first.

- `pyproject.toml` — uv workspace, Python ≥3.11 (matches rcd-corp), ruff + mypy strict on
  `libs/cflab` + pytest markers `cloud` and `integration` so cloud tests are opt-in.
- `libs/cflab/src/cflab/config.py` — `Settings(BaseSettings)` for env vars, and
  `load_pipeline_spec()` for `pipelines/*/pipeline.yml`.
  **Translation lives here, not in YAML**: `dbt_with()` → `{'changelog.mode': m}`,
  `flink_cleanup_policy()` → `delete | compact | delete-compact`. The lab's `changelog_mode`
  key is the lab's vocabulary, not a vendor key.
- `.gitignore` — `*.tfstate*` with **no exception** (ADR-007), `.env`, `.venv`.
- `tests/contracts/test_no_orchestrator.py` — AT-012: zero `dag.py`, no Airflow in any manifest.
- `.github/workflows/ci.yml` — ruff, mypy, `pytest -m "not cloud and not integration"`.

**Done when**
- [ ] `uv sync` works from a clean clone with no credentials
- [ ] ruff + mypy + pytest green; `ci.yml` references zero secrets
- [ ] `flink_cleanup_policy()` returns `delete-compact`, and a test asserts the comma form
      `delete,compact` is never produced
- [ ] `git check-ignore -v infra/x.tfstate` matches

---

## Phase 2 — Infrastructure

Two tiers, two lifecycles. Copy the HCL from Patterns 1 and 2b of
`.claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md`.

**Persistent (AWS, applied once).** S3 bucket with `prevent_destroy` + versioning; IAM role with
the two verbatim action lists from
`.claude/kb/confluent/patterns/tableflow-to-iceberg.md:40-51` — no
`s3:*`. Region validation asserting bucket region == cluster region.
Ship the trust policy with `principal` and `external_id` as **empty-defaulted variables**; Phase 4
fills them. That is the documented two-pass apply, not an oversight.

**Ephemeral (Confluent, per session).** Provider pinned to **`2.96.0`**. Two environments:
`lab` at ESSENTIALS, never upgraded, and a `count`-gated `governance_session` at ADVANCED.
Basic cluster, 4 service accounts, `confluent_kafka_acl` with `PREFIXED` patterns.
16 bronze topics (`cleanup.policy=delete`) + silver/gold (`compact`); names come from
`rcd_data.routing.tables_for("postgres")`. Flink pool with `max_cfu=5`.
Plus `cflab/cloud/client.py` — the Cloud API wrapper Phases 4 and 6 both call.

**Done when**
- [ ] `terraform validate` green in both tiers; provider pinned to exactly `2.96.0`
- [ ] `grep -r confluent_role_binding infra/` and `grep -r stream_governance_package infra/`
      both return **nothing**
- [ ] `enable_advanced_governance=false` plans 0 ADVANCED environments; `true` plans exactly 1
- [ ] Topic names match `routing.tables_for("postgres")` exactly (16)
- [ ] `max_cfu = 7` fails at **plan**, not apply
- [ ] Second `plan` after apply is empty (AT-002); after `destroy`,
      `CloudClient.list_environments()` holds neither environment (AT-003)
- [ ] `terraform-validate.yml` contains no `apply` — asserted by a grep step inside the workflow

---

## Phase 3 — Source + CDC

**Postgres prerequisites first.** `CREATE PUBLICATION` over the 16 tables explicitly (not
`FOR ALL TABLES`); `REPLICA IDENTITY FULL` on all 16 — **this is what makes AT-005/006 possible
at all**, since without it Postgres emits only the PK in `before`; replication role with
`REPLICATION` + `SELECT` only. Generator installs `rcd-data` **unmodified** from a read-only
mount, with a `.seeded` guard file.

**The mutator is mandatory, not optional.** `../rcd-corp/rcd_data/sinks/postgres_sink.py:34` is
`if_exists="append" if append else "replace"` — there is no UPDATE or DELETE path anywhere in
rcd-corp. Without the mutator, only `c` events exist and Tableflow upsert, Flink changelog
semantics and SCD2 are all dead code. Wrap rcd-corp's **six** state machines
(`../rcd-corp/rcd_data/utils/state_machines.py:41,63,85,101,118,134`), advance live rows, delete a small
fraction to exercise tombstones. `MUTATE_DRY_RUN=true` by default in compose.

**Debezium worker.** Copy Pattern 2 of `.claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md`
verbatim. `pgoutput`; `ExtractNewRecordState` with
`drop.tombstones=false`; Avro + Cloud SR with `USER_INFO`; internal topics at
`replication.factor=3` (Basic rejects 1). Idempotent `PUT` in `register.sh`.
Plus the schema contract: `pipelines/cdc_postgres/schema.yml` transcribed from
`../rcd-corp/docs/sources/postgres.md` (customers `:66`, orders `:194`, order_items `:228`,
payments `:245`), and a contract test asserting an exact column-set match (AT-011).

**Done when**
- [ ] `pg_publication_tables` returns exactly **16**; `relreplident = 'f'` for all 16
- [ ] Restarting the generator does **not** re-seed (guard honoured, row counts unchanged)
- [ ] 16 topics receive records and SR holds **32** subjects (AT-004)
- [ ] An `UPDATE` yields `before` **and** `after` (AT-005); a `DELETE` yields a rewrite record
      **and** a null-value tombstone (AT-006) — the test fails if `drop.tombstones` flips
- [ ] All six state machines bound, and advancement **terminates** for each
- [ ] `run_cycle(dry_run=True)` issues zero writes
- [ ] Schema drift test passes and fails on an invented column (AT-011)
- [ ] No managed Confluent connector anywhere
- [ ] `git -C ../rcd-corp status --porcelain` empty (AT-013)

---

## Phase 4 — Lakehouse

`confluent_provider_integration` + per-topic `confluent_tableflow_topic` with
`byob_aws { bucket_name, provider_integration_id }`. **`provider_integration_id` is required** —
a bucket and a role ARN alone enable nothing. `credentials {}` needs a **Tableflow** key; a Flink
key cannot reach these APIs.

Then close Phase 2's IAM cycle: the integration exports `aws.iam_role_arn` and `aws.external_id`,
which are exactly what the trust policy wants. Apply ephemeral → feed both into persistent →
re-apply.

Order of operations is load-bearing
(`.claude/kb/confluent/patterns/tableflow-to-iceberg.md:18-25`): empty bucket in the
cluster's region → role + integration → **key and value schema registered** → `cleanup.policy`
and `changelog.mode` set → enable → only then any catalog integration.

Each session drops and recreates the managed tables at seed time, so bronze Iceberg does not
double across re-seeds.

**Done when**
- [ ] A plan without `provider_integration_id` fails
- [ ] `grep -rn 'write_mode\|table_mode' infra/modules/tableflow/` returns **nothing**
- [ ] Iceberg tables appear for all three layers inside **2× the ~5-min freshness window** (AT-007)
- [ ] S3 objects exist under `s3://{prefix}-streamhouse/{layer}/{topic}/`, proving BYOS (AT-008)
- [ ] `confluent_tableflow_catalog_integration` appears **nowhere** (it does not exist)
- [ ] Enabling on a schemaless topic fails clearly — verified once deliberately
- [ ] Bronze row counts reconcile to source after a re-seed rather than doubling

---

## Phase 5 — Medallion

Pin `dbt-confluent==0.6.0`; never upgrade `dbt-core` separately.

**The config keys are the whole point of this phase.** Correct forms only:

```python
{{ config(materialized='streaming_table',
          with={'changelog.mode': 'upsert'},                 # DOT, nested in `with`
          distributed_by={'columns': ['id'], 'buckets': 4},
          on_schema_drift='fail') }}
```

`changelog_mode` and `bucket_key` do not exist in the adapter. `primary_key` as a model config is
**silently dropped with no error** — the build succeeds and yields a keyless table that then
breaks upsert mode. The PK is a `schema.yml` model-level constraint and
`expression: "NOT ENFORCED"` **must be supplied by hand**, or Flink rejects the DDL as a parse
error. `constraints.primary_key.columns` **must equal** `distributed_by.columns` in upsert mode.

dbt tests read through Flink **snapshot queries** (`SET 'sql.snapshot.mode' = 'now'`). There is no
dbt-confluent "bounded mode".

**SCD2 is gated behind a spike.** Run `warehouse/spikes/scd2_lag_probe.sql` as a throwaway
statement *before writing any model*. `LEAD` is refuted — OVER supports only `CURRENT ROW` as an
upper boundary, and `ORDER BY` needs a time attribute, which `__source_ts_ms` (BIGINT) is not.
Use `LAG` over `$rowtime`, inline `OVER` only — no `QUALIFY` (not Flink syntax), no named
`WINDOW` clause. Declare a **custom watermark**: the automatic one allows just 180 ms of
out-of-orderness and the docs direct you to replace it when that is exceeded. If the spike fails,
stop, mark it blocked, and `/iterate` ADR-004 — do **not** write a model against an unproven
statement.

With `LAG` the table holds **closed intervals only**: no sentinel, no `is_current`. The current
row lives in `stg_pg__customers`. See the open question below.

**Done when**
- [ ] `dbt run` creates both silver models and the gold aggregate
- [ ] `grep -rnE "changelog_mode|bucket_key|primary_key *=" warehouse/models/` returns **nothing**
- [ ] Zero `type: primary_key` blocks lack `expression: "NOT ENFORCED"`
- [ ] For every upsert model, PK columns == `distributed_by` columns
- [ ] `SHOW CREATE TABLE` shows a PK present (proving it was not silently dropped)
- [ ] `grep -rn "bounded mode" warehouse/` returns nothing
- [ ] Spike outcome **recorded before** any SCD2 model file exists
- [ ] `grep -rn "QUALIFY\|LEAD(" warehouse/` returns nothing
- [ ] `assert_scd2_no_overlap.sql` returns zero rows after the settle window (AT-009, clause 1)
- [ ] `valid_to IS NULL` returns zero rows; no `9999-12-31` literal in the model

---

## Phase 6 — Guardrail + docs

**The guardrail must not key off a rate card.** Most Confluent dollar rates are unverified — all
Kafka Basic rates, all three Tableflow rates, the per-rule governance rate
(`.claude/kb/confluent/specs/cost-dimensions.yaml` records per-rate status). So
`cflab/cloud/cost.py`
reads **observed spend from the billing API** plus a hard 4-hour wall clock and **predicts
nothing**. Import no rate constant.

Three layers (ADR-006): billing alerts at 60%/85%; a cost reminder printed on **every** `make`
invocation; a `--enforce` watchdog that destroys the ephemeral stack on breach — logging loudly
and writing a recovery note naming `make up && make seed` **before** it destroys.

Then the E2E spine: mutate → bronze → silver → Iceberg, with a **per-hop failure message**. A
single opaque timeout on a four-hop chain is not debuggable.

Docs: extract all **seven** ADRs (not five), keeping the `Amended` rows on ADR-002/003/004 — an
extraction that drops them reintroduces the original error. The runbook must name the five
session-costing traps below. `TEACHING.md` must distinguish what Tableflow does for you
(compaction, snapshot expiry) from what is **unconfirmed** (orphan-file removal).

**Done when**
- [ ] `cost.py` imports no rate constant; a grep for a currency literal in `libs/cflab/` is empty
- [ ] Spend **equal** to budget is not breached (explicit boundary test)
- [ ] 4 hours elapsed breaches even at zero spend
- [ ] `--enforce` calls destroy exactly once on breach, **zero** times otherwise
- [ ] The recovery note is written **before** destroy — asserted by ordering
- [ ] Every `make` target prints the cost reminder, including `make help`
- [ ] `make down` deletes Flink **statements**, not just the pool —
      `list_flink_statements()` empty afterwards
- [ ] `test_spine.py` names the failing hop for each of the four hops (verified by forcing one)
- [ ] All seven ADRs extracted; `Amended` rows survive — verified by grep

---

## Traps that cost a session

Collected here because each one burns real credits or a real afternoon.

| Trap | What you would see | The fact |
|---|---|---|
| Stream Governance upgrade | Advanced billing with no way back | **Irreversible.** Only exit is deleting the environment. Hence two environments |
| `primary_key` as a dbt config | Build succeeds, upsert breaks later | Silently dropped, no error. PK is a `schema.yml` constraint |
| Missing `NOT ENFORCED` | Flink parse error | The adapter emits it only if you supply it |
| `LEAD` in SCD2 | Plan-time error | OVER allows only `CURRENT ROW` as upper bound |
| Watermarks look stuck | Pipeline appears hung | Usually **source idleness** (on by default, 10 s → 5 min), not late data |
| `delete,compact` in Flink DDL | Rejected | Flink spells it `delete-compact`; the comma form is the **Kafka** property |
| Role bindings on Basic | 403s on topic access | Basic has no in-cluster RBAC — use `confluent_kafka_acl` |
| Background Flink statement | Bills continuously, silently | No documented idle-stop. Foreground stops after 5 min; background never does |
| BYOS S3 spend | Invisible to the watchdog | Charges land on AWS, outside the $25 Confluent ceiling |
| Re-running `generate` | A fake second insert wave | The `.seeded` guard prevents it (AT-016) |
| Raising partitions on upsert | Duplicate Iceberg rows | PK is composite `(key, partition)` — a data-corruption event, not scaling |
| Expecting compaction to show | Nothing observable in a session | Basic's minimum `max.compaction.lag.ms` is **7 days** |

---

## Open questions — resolve before the phase that needs them

1. **SCD2 shape** (Phase 5, DEFINE OQ #3 / A-006). Proposed: `LAG` over `$rowtime`, closed
   intervals only. The spike decides; if it fails, SCD2 drops to COULD and the MUST spine is
   unaffected.
2. **AT-009's second clause** — *"exactly one row per key is flagged current"* **cannot hold** in
   the closed-interval shape: there is no open interval and no `is_current` column. If Phase 5
   lands as proposed, AT-009 needs amending via `/iterate` on the DEFINE. **Decide this before
   Phase 5**, since it changes an acceptance test, not an implementation detail.
3. **Catalog choice** (Phase 4, DEFINE OQ #2). Proposed: built-in Iceberg REST Catalog for M1,
   no catalog integration at all. M3 constraint either way: the built-in catalog does **not**
   vend credentials for BYOS buckets, so an external reader needs its own bucket access.

Already settled, no input needed: Terraform state (ADR-007), credit guardrail (ADR-006),
re-seeding (ADR-005). Cluster Linking is M4 and has no M1 work.

---

## Scope

**In (M1):** the slice above. **Deferred:** SQL Server CDC and DQ rules (M2), Materialized Tables
and an external reader (M3), Cluster Linking, MongoDB and OTel (M4).

**Out, permanently:** Confluent Platform self-managed, all batch ingestion and therefore Airflow,
MinIO/Nessie/Trino/ClickHouse/Superset/Grafana, Flink Table API, managed source connectors.

---

## Status

This file is the plan. **The work is tracked in [`tasks/`](tasks/)**, one file per epic, as
checkboxes inside each story. One phase here maps to one epic there:

| Phase | Epic | Stories |
|---|---|---|
| 1 Foundation | [E01](tasks/E01-foundation.md) | 3 |
| 2 Infrastructure | [E02](tasks/E02-infrastructure.md) | 4 |
| 3 Source + CDC | [E03](tasks/E03-source-cdc.md) | 4 |
| 4 Lakehouse | [E04](tasks/E04-lakehouse.md) | 3 |
| 5 Medallion | [E05](tasks/E05-medallion.md) | 5 |
| 6 Guardrail + docs | [E06](tasks/E06-guardrail-docs.md) | 4 |

Every "Done when" box in this file appears in exactly one story, so finishing the backlog
finishes the plan.

**Superseded:** an earlier 11-story breakdown lives at
`.claude/sdd/board/CONFLUENT_STREAMHOUSE_LAB/` with a script at
`.claude/skills/sdd-board/board.py` (`show`, `next`, `move`, `check`). It covers the same work at
coarser grain and is **not** kept in step with `tasks/`. Use one or the other, not both — and if
you pick the board, note that `/workflow:build` drives from it.
