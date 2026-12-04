# DEFINE: Confluent Streamhouse Lab

> A Confluent Cloud lab that streams RCD Corp CDC through Kafka and Flink into Apache Iceberg via Tableflow, with the entire cloud footprint created and destroyed per session inside a metered budget.

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | CONFLUENT_STREAMHOUSE_LAB |
| **Date** | 2026-12-03 |
| **Author** | define-agent |
| **Status** | ✅ Complete (Designed) |
| **Clarity Score** | 15/15 |
| **Input Type** | `brainstorm_document` |
| **Source** | `.claude/sdd/features/BRAINSTORM_CONFLUENT_STREAMHOUSE_LAB.md` |

---

## Problem Statement

Confluent Cloud — and specifically Tableflow, which materializes Kafka topics directly into Apache Iceberg — is the commercial standard for streaming-to-lakehouse work, but Lorenzo has no environment in which to operate it: reading documentation builds no fluency in Tableflow's upsert semantics, Flink changelog handling, or CDC update behaviour, and the metered trial ($400 over 30 days, unpausable) punishes learning by trial and error. A parallel OSS plan (`oss-lab`) exists for the same source data and the same medallion goal but was never built, so there is also no basis for comparing an open-source answer against a commercial one.

---

## Target Users

| User | Role | Pain Point |
|------|------|------------|
| Lorenzo | Practitioner | Confluent Cloud, Tableflow and Cloud Flink are the commercial standard in data streaming; documentation does not build operational fluency |
| Lorenzo | Learner | Tableflow upsert modes, Flink changelog semantics and CDC `u`/`d` behaviour need hands-on exercise against real mutations, not insert-only traffic |
| Lorenzo | Portfolio owner | No artifact demonstrates managed-streaming competence, and none compares an OSS and a commercial answer to one problem |
| Lorenzo | Cost-aware engineer | Metered platforms punish architectural carelessness; no existing lab practises designing against a credit budget |
| Students / team | Learners being taught | "Streamhouse" is discussed abstractly; a runnable Kafka→Flink→Iceberg stack with visible bronze/silver/gold Iceberg tables makes it concrete |
| Reviewer / recruiter | Evaluator | Cannot assess streaming architecture from prose; wants `terraform apply` and a queryable Iceberg table |

---

## Goals

| Priority | Goal |
|----------|------|
| **MUST** | Materialize Kafka topics into Apache Iceberg via Tableflow at all three medallion layers (bronze, silver, gold) |
| **MUST** | Capture Postgres CDC through a self-managed Debezium worker into Confluent Cloud topics with schemas registered in Cloud Schema Registry |
| **MUST** | Declare the entire Confluent Cloud footprint in Terraform so it can be created and destroyed per session (`make up` / `make down`) |
| **MUST** | Drive genuine `UPDATE` and `DELETE` traffic against insert-only sources via a mutator service, so CDC emits more than `c` events |
| **MUST** | Transform bronze → silver → gold as Kafka **topics** using dbt-confluent on Confluent Cloud Flink SQL |
| **MUST** | Keep per-session credit consumption within $25, tracked in `docs/COST.md` against actual spend |
| **MUST** | Leave the `rcd-corp` repository unmodified; consume it as a pip-installable generator |
| **MUST** | Contain no orchestrator anywhere in the repository, enforced by a contract test |
| **SHOULD** | Add SQL Server CDC and a Gold model joining Postgres-sourced and SQL Server-sourced entities that share no upstream table |
| **SHOULD** | Implement SCD Type 2 in silver over CDC updates, verified by a no-interval-overlap test |
| **SHOULD** | Enforce a Schema Registry Data Quality Rule that rejects malformed records on write (client-side, in the serializer — the only place rules execute) |
| **SHOULD** | Expose the full topic → Flink → Tableflow graph in Stream Lineage |
| **SHOULD** | Fail contract tests when `pipelines/*/schema.yml` drifts from `rcd-corp/docs/sources/` |
| **COULD** | Serve a gold aggregate from a Materialized Table at seconds-level freshness |
| **COULD** | Read the Iceberg tables from an external engine (Trino or Snowflake) through the catalog |
| **COULD** | Replicate a topic to a second cluster via Cluster Linking and expose one topic through Stream Sharing |
| **COULD** | Publish `docs/CONFLUENT_VS_OSS.md` comparing this lab with `oss-lab` component by component |
| **COULD** | Add MongoDB CDC and OTel signals if credits permit |

---

## Success Criteria

- [ ] `make up` provisions the full Cloud footprint from Terraform in **under 15 minutes**, with zero manual console steps
- [ ] `make down` destroys the footprint leaving **zero billable Confluent resources**, verified by listing the environment
- [ ] Debezium captures all **16** Postgres tables into Cloud topics, with **16** subjects registered in Cloud Schema Registry
- [ ] Debezium emits **≥ 1 `u` and ≥ 1 `d` event** per mutator run, asserted on topic contents rather than assumed
- [ ] **All 3** medallion layers (bronze, silver, gold) exist as topics and are Tableflow-enabled
- [ ] Tableflow writes Iceberg to the user-owned **S3** bucket, and **all 3** layers are queryable through the Iceberg REST Catalog
- [ ] Per-session credit consumption stays **≤ $25**, recorded in `docs/COST.md` after every session with projected-vs-actual variance
- [ ] Total credits last **≥ 12 sessions** (target 16) before the $400 trial is exhausted
- [ ] **100%** of Cloud resources are Terraform-managed — a drift check reports no out-of-band resource
- [ ] A contract test asserts **zero** orchestrator files (no `dag.py`, no Airflow dependency) anywhere in the repository
- [ ] A contract test fails when any column in `pipelines/*/schema.yml` diverges from `rcd-corp/docs/sources/postgres.md`
- [ ] `rcd-corp` has **zero** modified files after a full lab run, verified by `git status` in that repository
- [ ] SCD Type 2 silver models show **zero** overlapping validity intervals per business key *(SHOULD)*
- [ ] A Data Quality Rule rejects **100%** of deliberately malformed test records written by a serializer-equipped producer *(SHOULD)*
- [ ] Stream Lineage displays an unbroken graph from source topic through Flink to the Tableflow Iceberg table *(SHOULD)*
- [ ] A Materialized Table serves a gold aggregate **within 10 seconds** of the source mutation *(COULD)*
- [ ] A Flink Snapshot Query returns a bounded result set from a topic in **under 60 seconds** *(COULD)*
- [ ] A cluster link replicates **≥ 1** topic to a second cluster, and Stream Sharing grants an external consumer access without cluster credentials *(COULD)*

---

## Acceptance Tests

| ID | Scenario | Given | When | Then |
|----|----------|-------|------|------|
| AT-001 | Footprint provisioning | An empty Confluent Cloud organization and valid API credentials in `.env` | `make up` is run | Environment, Basic cluster, Schema Registry, Flink compute pool, topics, API keys and Tableflow config exist; `terraform plan` reports no changes |
| AT-002 | Idempotent re-apply | The footprint is already provisioned | `make up` is run a second time | No resource is created, replaced or destroyed; the command exits 0 |
| AT-003 | Full teardown | A provisioned footprint with data in topics | `make down` is run | Every Confluent resource is destroyed; listing the environment returns nothing billable; the S3 bucket and its Iceberg files remain |
| AT-004 | CDC happy path | Postgres seeded by `rcd-data generate` and the Debezium worker registered | The generator runs `stream` | Each of the 16 tables has a corresponding Cloud topic receiving `c` events, and 16 subjects appear in Schema Registry |
| AT-005 | Mutation produces update events | Postgres holds rows in non-terminal lifecycle states and CDC is active | The mutator service runs one cycle | The relevant topic contains at least one record with `op=u` carrying distinct `before` and `after` images |
| AT-006 | Mutation produces delete events | Postgres holds at least one customer row and CDC is active | The mutator issues a GDPR-erasure `DELETE` | The topic contains an `op=d` record followed by a tombstone (null value) on the same key |
| AT-007 | Tableflow materializes every layer | Bronze, silver and gold topics exist and are Tableflow-enabled | Records flow through all three layers and the materialization interval elapses | Three Iceberg tables are listed in the Iceberg REST Catalog and each returns rows when queried |
| AT-008 | Tableflow targets the user bucket | Tableflow is configured with Bring Your Own Storage pointing at the S3 bucket | A bronze topic materializes | Iceberg data and metadata files appear under the configured S3 prefix, not in Confluent-managed storage |
| AT-009 | SCD Type 2 integrity | A silver SCD2 model built over a CDC topic that has received `u` events | The no-overlap test runs | Zero business keys have overlapping `valid_from`/`valid_to` intervals, and exactly one row per key is flagged current. **The second clause is at risk** — see Open Question 3 |
| AT-010 | Data Quality Rule rejection | A Schema Registry Data Quality Rule constraining `orders.total` to be non-negative, in a Stream Governance **Advanced** environment | A producer **using the Schema Registry serializer with rule enforcement enabled** sends a record with `total = -1` | The write is rejected with a rule-violation error and the record does not appear in the topic |
| AT-011 | Schema drift detection | `pipelines/cdc_postgres/schema.yml` matching `rcd-corp/docs/sources/postgres.md` | A column is renamed in the lab's `schema.yml` only | The contract test fails and names the diverging column |
| AT-012 | No orchestrator | The repository as committed | The orchestrator contract test runs | Zero files named `dag.py` are found, and no Airflow package appears in any dependency manifest |
| AT-013 | Source repository untouched | A clean `rcd-corp` checkout | A full lab session runs end to end | `git status` in `rcd-corp` reports a clean working tree |
| AT-014 | Credit ceiling breach | A session whose projected spend in `docs/COST.md` is $25 | Actual consumption reaches $25 | The cost check reports a breach and names the feature responsible, before the next session begins |
| AT-015 | Re-seed after teardown | A destroyed footprint and a fresh `make up` | `make seed` is run | Topics are repopulated from rcd-corp and the bronze Iceberg table row count matches the Postgres row count |
| AT-016 | Generate during active CDC (error case) | CDC connectors actively capturing from Postgres | `rcd-data generate` is run, which performs `DROP` and recreate | The runbook's documented guard prevents or loudly flags the operation; the failure mode is recorded rather than silently corrupting the connector offsets |
| AT-017 | Materialized Table freshness *(COULD)* | A Materialized Table over a gold aggregate | A source row is mutated in Postgres | The aggregate reflects the change within 10 seconds |
| AT-018 | Cross-system Gold join *(SHOULD)* | Both Postgres and SQL Server CDC landing in silver | The cross-system gold model builds | The resulting topic joins entities from both systems, which share no upstream table, and row counts reconcile to both sources |
| AT-019 | Cluster Linking replication *(COULD)* | Two clusters joined by a cluster link | A record is produced to the source topic | The mirrored topic on the destination cluster contains the same record |
| AT-020 | Stream Sharing access *(COULD)* | A topic shared via Stream Sharing | An external consumer uses only the share invitation | The consumer reads the topic without any cluster API key and cannot list other topics |

---

## Out of Scope

Explicitly NOT included:

- **Confluent Platform self-managed** in any form — Confluent for Kubernetes, Confluent Manager for Apache Flink, Control Center, tiered storage, Freight clusters
- **All batch ingestion** — and therefore Airflow, DuckDB, and the CSV / XLSX / Parquet rcd-corp feeds (44 MB on disk, deliberately unused)
- **MinIO, Nessie, Trino, ClickHouse, Apache Superset, Grafana** — each replaced by a Confluent capability or dropped with no consumer
- **Iceberg maintenance jobs** — compaction and snapshot expiry are platform-owned by Tableflow (confirmed). **Orphan-file removal is not confirmed**: Confluent's docs mention it only as a Glue optimizer you must *not* enable, so it is out of scope here because nothing in the lab will do it, not because Tableflow is known to
- **MongoDB CDC and OTel signals** — deferred to M4, credits permitting
- **Fully managed Confluent source connectors** — require exposing local databases publicly and bill per task-hour
- **Flink Table API** (Python/Java) — Flink SQL plus dbt-confluent already covers transformation
- **Confluent Intelligence / Flink AI model inference** — needs an external model provider and a second bill
- **Apache Spark** and **DuckLake** in any form; the rcd-corp **`loadtest` profile**
- **Great Expectations / Soda Core** — Data Quality Rules plus dbt tests cover quality natively
- **Any modification to the `rcd-corp` repository**
- **Cloud deployment of the lab's own services** — the mutator, generator and Debezium worker stay in local Docker

---

## Constraints

| Type | Constraint | Impact |
|------|------------|--------|
| Technical | **Tableflow is Confluent Cloud only** — not available for Confluent Platform; no Helm chart, RPM or container image | Eliminates every self-hosted deployment option. This single fact determines the architecture |
| Technical | Tableflow BYOS supports only S3, ADLS Gen2 or GCS | Local MinIO cannot be a target. An S3 bucket is a hard prerequisite and a Terraform resource |
| Technical | Once a topic is Tableflow-enabled with custom storage, **the bucket cannot be changed** | Bucket naming and prefix layout must be settled in Design, not iterated on |
| Technical | Tableflow's default materialization target is ~5 minutes | Iceberg cannot serve a seconds-level view; Materialized Tables are required for that access pattern |
| Technical | Sources are **insert-only** — `PostgresSink.write()` uses `if_exists="append"` and `StateMachine.run()` returns the terminal state | The mutator service is mandatory, not optional. Without it, Tableflow upsert mode, Flink changelog semantics and SCD2 are all dead code |
| Technical | `rcd-data generate` performs `DROP` + recreate | Conflicts with active CDC capture; the runbook must guard the sequence |
| Technical | Confluent Cloud Flink bills in CFUs while a statement runs | Continuously-running statements (Materialized Tables) are the dominant cost driver |
| Resource | **$400 trial over 30 days, unpausable**; the organization is suspended when credits end | Forces the ephemeral Terraform lifecycle. Credit consumption is a design constraint on every choice |
| Resource | **$25 per-session credit ceiling**, targeting ≥ 12 sessions | Expensive features may only run during the sessions that study them |
| Resource | Payment method required on file even during the trial | Accepted; a billing alert is the safeguard |
| Resource | Host budget: 16 threads, **~11 GB available RAM**, 242 GB disk | Only Postgres, SQL Server, the Debezium worker, the generator and the mutator run locally |
| Timeline | None stated — the trial clock is the only deadline, and ephemerality defers it | Milestones are credit-bounded rather than date-bounded |
| Organizational | Vendor lock-in accepted knowingly — Tableflow and Materialized Tables transfer to no other platform | `docs/CONFLUENT_VS_OSS.md` is the mitigation: the comparison makes the lock-in explicit and legible |

---

## Technical Context

| Aspect | Value | Notes |
|--------|-------|-------|
| **Deployment Location** | `confluent-lab/` root (greenfield). `infra/` for Terraform, `platform/` by runtime layer, `pipelines/` by source, `warehouse/` for dbt-confluent, `libs/cflab/` for all Python, `services/mutator/` | Hybrid A+C layout inherited from the OSS plan; `infra/` is new, and the Airflow/lakehouse/serving layers are deleted. ~85–95 files, ~55 in M1 |
| **KB Domains** | `streaming`, `lakehouse`, `medallion`, `dbt`, `data-quality`, `data-modeling`, `postgresql`, `sql-server`, `python`, `testing`, `terraform`, `cicd-github-actions`, `sql-patterns` | 13 domains. `streaming/patterns/cdc-patterns.md` and `flink-sql-patterns.md` bear most directly; `lakehouse/concepts/iceberg-v3.md` for table format |
| **KB Gap** | **Closed 2026-12-04.** The `confluent` domain was built via `/kb-build` and registered as the 33rd KB domain | 12 files covering Confluent Cloud, Tableflow, Cloud Flink, Stream Governance, dbt-confluent and Materialized Tables, plus an OSS-Flink divergences reference. Its independent fact-check gate refuted 7 claims the DESIGN relied on; both documents were corrected at v1.1. The OSS plan's 5 gaps (Trino, ClickHouse, MinIO, Nessie, Apicurio) remain moot here |
| **IaC Impact** | **New resources — substantial.** Confluent Terraform provider: environment, Basic cluster, topics, API keys, ACLs, Schema Registry subjects and DQ rules, Flink compute pool and statements, Tableflow per-topic enablement, second cluster and cluster link. Plus AWS: S3 bucket, IAM role for Tableflow, optionally Glue catalog | Terraform is promoted from absent (the OSS plan had only `compose.yaml`) to core. A small local `compose.yaml` still covers sources, Debezium worker, generator and mutator |

**Why This Matters:**

- **Location** → the layout is inherited and already validated; Design should not re-litigate it
- **KB Domains** → 13 apply, but the single most important body of knowledge is missing; Design must either commission it or proceed explicitly ungrounded on Confluent specifics
- **IaC Impact** → the ephemeral lifecycle means Terraform correctness *is* the lab's reliability; a resource left behind bills silently

---

## Data Contract

### Source Inventory

| Source | Type | Volume | Freshness | Owner |
|--------|------|--------|-----------|-------|
| Postgres 16 "RCD Commerce Platform" | OLTP, 16 tables | ~50k rows (`demo`) | Continuous — generator `stream` every 5 min + mutator cycles | This lab (containers), rcd-corp (schema) |
| SQL Server 2025 "RCD ERP" | OLTP, 9 tables | ~30k rows (`demo`) | Continuous — same cadence | This lab (containers), rcd-corp (schema) — M2 |
| Mutator service | Change generator | ~100s of `UPDATE` / `DELETE` per cycle | On demand | This lab |

Postgres and SQL Server share **zero tables by design** — a split by system of record, not a mirror. Cross-engine conformance is therefore a genuine silver-layer responsibility.

### Schema Contract

Authoritative source: `rcd-corp/docs/sources/postgres.md`. Representative of the 16 in-scope tables:

**`orders`** — the reference fact table

| Column | Type | Constraints | PII? |
|--------|------|-------------|------|
| `id` | uuid text | PK, NOT NULL | No |
| `customer_id` | uuid text | FK → `customers.id`, NOT NULL | No |
| `store_id` | uuid text | FK → `stores.id`, NOT NULL | No |
| `channel` | text | NOT NULL; enum `web`/`mobile_app`/`pos`/`marketplace`/`call_center` | No |
| `marketplace` | text \| null | Non-null only when `channel = 'marketplace'` | No |
| `status` | text | NOT NULL; terminal state of `OrderLifecycle` | No |
| `subtotal` | float | NOT NULL; range 29–15,000 | No |
| `shipping` | float | NOT NULL; 0 when `channel = 'pos'`, else 0–50 | No |
| `tax` | float | NOT NULL; 12% of `subtotal` | No |
| `total` | float | NOT NULL; `subtotal + shipping + tax`; **≥ 0** (DQ rule candidate) | No |
| `currency` | text | NOT NULL; enum BRL/MXN/EUR/USD, derived from store country | No |
| `promo_code` | text \| null | ~15% populated | No |
| `created_at` | timestamp | NOT NULL; business hours 09:00–18:00 on `date` | No |
| `date` | date | NOT NULL; partition key | No |

**`customers`** — the PII-bearing dimension, and therefore the SCD2 and GDPR-erasure subject

| Column | Type | Constraints | PII? |
|--------|------|-------------|------|
| `id` | uuid text | PK, NOT NULL | No |
| `name` | text | NOT NULL | **Yes** |
| `email` | text | NOT NULL | **Yes** |
| `phone` | text | NOT NULL | **Yes** |
| `cpf_or_cnpj` | text | NOT NULL; synthetic BR tax ID | **Yes** |
| `segment` | text | NOT NULL; enum `B2C`/`B2B`/`VIP` | No |
| `country` | text | NOT NULL; enum BR/MX/PT/US | No |
| `state`, `city` | text | `state` may be empty string where locale has no states | **Yes** (quasi) |
| `signup_date` | date | NOT NULL; ≤ profile start | No |
| `ltv_tier` | text | NOT NULL | No |
| `preferred_channel` | text | NOT NULL | No |
| `loyalty_points` | int | NOT NULL; 0–49,999 | No |

All PII is **synthetic** (Faker-generated), so no real-data handling obligation attaches — but the columns are the right place to exercise masking and erasure patterns.

### Freshness SLAs

| Layer | Target | Measurement |
|-------|--------|-------------|
| Bronze topic | Within 30 s of the Postgres commit | Debezium `ts_ms` vs topic append timestamp |
| Silver / Gold topic | Within 60 s of the bronze record | Flink statement end-to-end latency |
| Iceberg (all 3 layers) | Within ~5 min of the topic record | Tableflow default materialization target; snapshot commit time vs record timestamp |
| Materialized Table *(COULD)* | Within 10 s of the source mutation | Query result vs Postgres row state |

### Completeness Metrics

- **100%** of the 16 Postgres tables have a corresponding bronze topic and a registered Schema Registry subject
- **Zero** null primary keys in any bronze, silver or gold model
- Bronze Iceberg row count **reconciles to** the Postgres row count after a seed, allowing for in-flight records within the freshness window
- **Zero** overlapping SCD2 validity intervals per business key
- **100%** of deliberately malformed test records are rejected by Data Quality Rules, measured on the serializer path (rules do not execute server-side — see AT-010)
- Cross-system gold models reconcile to **both** Postgres and SQL Server source counts *(M2)*

### Lineage Requirements

- Topic-level lineage from source topic → Flink statement → Tableflow Iceberg table, visible in **Stream Lineage** with no broken edges
- `pipelines/*/schema.yml` traceable to `rcd-corp/docs/sources/postgres.md`, enforced by contract test rather than convention
- `routing.py` as the generator of the pipeline inventory, so an upstream table addition cannot silently drift out of the lab's source list
- Column-level lineage is **not** required — no catalog tool is in scope

---

## Assumptions

| ID | Assumption | If Wrong, Impact | Validated? |
|----|------------|------------------|------------|
| A-001 | A $25 session budget covers a Basic cluster, a Flink compute pool and Tableflow throughput for a 2–3 hour session | Session count drops below 12; milestones M3/M4 become unreachable and the feature scope must shrink to MUST-only | [ ] |
| A-002 | An AWS account with S3 is available, and Tableflow can be granted write access to the bucket via IAM | Falls back to Confluent-managed storage; the "user-owned S3" MUST criterion is void, AWS Glue drops out, and the M3 external-reader goal weakens | [ ] |
| A-003 | A 10-second Materialized Table freshness target is achievable on a Basic cluster | AT-017 fails; the seconds-level serving goal needs a larger cluster tier, which breaks the credit ceiling | [ ] |
| A-004 | `terraform destroy` reliably removes **every** billable Confluent resource, including Tableflow configuration and Flink statements | Credits leak between sessions and the trial ends early. A manual teardown checklist becomes mandatory | [ ] |
| A-005 | Tableflow can express the mode each layer needs — append for bronze, upsert for silver SCD2 and gold aggregates — per topic | The medallion-at-every-layer decision partially collapses; silver/gold may need a different landing strategy | [x] **TRUE, with a correction to the mechanism (2026-12-04).** Per-topic modes work, but the mode is **derived** from `cleanup.policy` + `changelog.mode`, never set: there is no write-mode field in the API, CLI or Terraform. It is also irreversible per topic while Tableflow is enabled. See DESIGN ADR-003 |
| A-006 | dbt-confluent's `streaming_table` materialization can express SCD Type 2 in Flink SQL | SCD2 moves to the Iceberg side with no engine in scope to perform it, or the SHOULD goal is dropped | [ ] **AT RISK — partially refuted (2026-12-04).** The `LEAD`-based form the DESIGN specified at v1.0 **cannot run**: Cloud Flink supports only `CURRENT ROW` as an OVER upper boundary, and `ORDER BY` needs an ascending time attribute. `LAG` over `$rowtime` is the documented direction but is **untested**, and yields closed intervals only. Spike before Build commits — DESIGN file 53a |
| A-007 | A self-managed Debezium worker can authenticate to Confluent Cloud and register subjects in Cloud Schema Registry without a managed connector | The ingestion path reverts to a direct Python producer, losing CDC semantics and with them the mutator, SCD2 and upsert goals | [ ] |
| A-008 | The six rcd-corp lifecycle state machines can be driven forward from already-terminal rows by the mutator | Mutations become arbitrary field churn rather than realistic transitions, weakening the CDC realism the mutator exists to provide | [ ] |
| A-009 | ~11 GB available RAM holds Postgres, SQL Server, the Debezium worker, the generator and the mutator concurrently | SQL Server (M2) cannot run alongside Postgres; M2 requires stopping M1's source, serializing the milestones | [ ] |
| A-010 | Confluent's Basic cluster tier supports Tableflow, Data Quality Rules, Stream Lineage and Cluster Linking | Features requiring Standard/Dedicated tiers push cost well past the ceiling; affected goals demote to out-of-scope | [x] **PARTIALLY FALSE, resolved (2026-12-04).** Tableflow and Stream Lineage: yes on Basic. **Cluster Linking: no** — Basic may be a link *source* only; a destination needs Enterprise or Dedicated (DESIGN ADR-001 isolates this to M4). **Data Quality Rules** need Stream Governance **Advanced**, which is an *environment* property, not a cluster tier — and rules execute client-side regardless. Also: Basic does **not** support RBAC for in-cluster resources, so permissions use `confluent_kafka_acl`, not role bindings |
| A-011 | Topics can be fully re-seeded from rcd-corp after teardown within a session's startup budget | Bootstrap consumes the session; a local topic-state snapshot mechanism becomes necessary | [ ] |

**A-002 and A-010 are the two that can invalidate MUST goals** — validate both before Design completes. A-004 is the one that silently costs money if wrong.

**Validation status at 2026-12-04 (v1.1).** A-005 and A-010 are now resolved against primary sources, both with corrections rather than clean confirmations; A-006 is **at risk** and is the only assumption whose failure would drop a goal. A-002's premise holds, with one addition the DESIGN missed at v1.0: BYOS needs an environment-level **provider integration**, not just a bucket and a role ARN. A-004 remains unvalidated and is now sharper, not softer — a **background** Flink statement has no documented idle-stop and bills continuously, and BYOS S3 charges land on AWS where no Confluent-side watchdog can see them. The remaining assumptions are untouched by this pass.

---

## Clarity Score Breakdown

| Element | Score (0-3) | Notes |
|---------|-------------|-------|
| Problem | 3 | One specific, actionable sentence naming the capability gap, the obstacle (metered unpausable trial), and the secondary motivation (no OSS-vs-commercial comparison). Grounded in a verified product constraint, not a preference |
| Users | 3 | Six personas, each with a distinct pain point. Five are the same individual in different roles, which is honest for a personal lab and still yields non-overlapping requirements — the cost-aware persona alone generates the credit ceiling and `COST.md` |
| Goals | 3 | 18 goals, all MoSCoW-classified. Priorities map cleanly onto the brainstorm's credit-bounded milestones: M1 = MUST, M2 = SHOULD, M3/M4 = COULD |
| Success | 3 | 18 criteria, every one carrying a number, count or binary assertion. Two thresholds (10 s Materialized Table freshness, 60 s Snapshot Query) were quantified during Define rather than supplied by the user, and are registered as A-003 and an open question rather than presented as given |
| Scope | 3 | Out-of-scope is unusually explicit — 12 categories carried from 22 brainstorm YAGNI removals, each with a reason. The layout section additionally names what the repository must *not* contain, and a contract test enforces the most important exclusion |
| **Total** | **15/15** | Above the 12/15 gate |

**Scoring note:** a full score reflects an unusually thorough Phase 0 — seven discovery questions, seven validation checkpoints including one that corrected the scope, and three product facts verified against vendor documentation. It does not mean nothing is unresolved: eleven assumptions are unvalidated and eight design questions are open. Those are Design-phase work, not clarity defects.

---

## Open Questions

Carried into Design. None blocks the phase transition.

1. ~~**Tableflow table mode per layer**~~ — **RESOLVED 2026-12-04.** Expressible per topic, but *derived* from `cleanup.policy` + `changelog.mode` rather than set, and irreversible once enabled. Primary keys are `NOT ENFORCED` only, and in upsert mode the bucket key must equal the PK. See DESIGN ADR-003 (relates to A-005)
2. **Iceberg REST Catalog vs AWS Glue** — the built-in catalog needs no AWS setup; Glue is what an external reader (Trino/Snowflake, M3) would expect. Now that S3 is confirmed, Glue is viable. Decide before M3
3. **Where SCD Type 2 actually runs** — **still the sharpest open question, and now narrower.** It runs in a Flink `streaming_table` (not dbt `snapshot`, which the adapter lacks), but the `LEAD` formulation is refuted and the `LAG` replacement is untested. If `LAG` is adopted, the table holds **closed intervals only** and there is no `is_current` row — which means **AT-009's second clause would need amending** and the current version would be read from the upsert silver table instead. Decide via the DESIGN's file 53a spike before Build writes file 53 (relates to A-006)
4. **Re-seeding strategy after teardown** — replay rcd-corp from scratch, or snapshot topic state locally? Determines session bootstrap time against the $25 ceiling (relates to A-011)
5. **Terraform state location** — local state is simplest but loses the audit trail; remote state adds a dependency to a lab meant to be self-contained
6. **Cluster Linking topology** — direction, which topics, and whether the second cluster sits in a different region. Drives both cost and whether the demo reads as geo-replication or migration
7. **Credit guardrail mechanism** — a hard stop (billing alert plus scheduled `terraform destroy`) or discipline alone? Given that credit exhaustion suspends the organization, a guardrail looks cheap
8. ~~**`confluent` KB domain timing**~~ — **RESOLVED 2026-12-04.** Design was built on vendor documentation directly, then the domain was commissioned before Phase 3 and its fact-check gate caught three ship-blockers in the DESIGN. Both orders happened; the lesson is that the gate, not the domain, was the load-bearing part
9. **S3 bucket and prefix layout** — must be settled before the first Tableflow enablement, because the bucket cannot be changed afterwards

---

## Revision History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-12-03 | define-agent | Initial version. Extracted from `BRAINSTORM_CONFLUENT_STREAMHOUSE_LAB.md`. Two requirements-level gaps resolved with the user during Define: Tableflow storage target (AWS S3 BYOS, confirming A-002's premise) and per-session credit ceiling ($25, ~16 sessions). Clarity 15/15 |
| 1.1 | 2026-12-04 | iterate-agent | **Assumption and open-question resolution from the `confluent` KB domain's fact-check gate** (Open Question 8, now closed). Classified *modifying*; no goal was added, removed or re-prioritised, and clarity stays 15/15. **A-005 and A-010 resolved**, both with corrections: Tableflow's write mode is derived rather than set, and Basic supports Tableflow and Lineage but cannot be a Cluster Linking *destination* nor use RBAC for in-cluster permissions. **A-006 marked AT RISK** — the SCD2 mechanism the DESIGN specified cannot run, and its replacement is untested; this is the only assumption whose failure drops a goal. **AT-010 made achievable**: Data Quality Rules execute client-side in the serializer and never in Flink SQL, ksqlDB or Cloud Connect, so the test is specified on the serializer path and the SHOULD goal and its success criterion now say so — a precision fix, not a weakening. **AT-009 flagged**: its “exactly one row flagged current” clause may not survive the SCD2 spike, and amending it would need its own iterate. Out-of-scope corrected — Tableflow's orphan-file removal is unverified, so it is excluded for want of an actor rather than because the platform is known to handle it. Open Questions 1 and 8 closed, 3 narrowed |

---

## Next Step

**Ready for:** `/build .claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md`
