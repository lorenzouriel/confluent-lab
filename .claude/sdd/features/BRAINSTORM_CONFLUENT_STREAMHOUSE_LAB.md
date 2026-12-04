# BRAINSTORM: Confluent Streamhouse Lab

> Exploratory session to clarify intent and approach before requirements capture

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | CONFLUENT_STREAMHOUSE_LAB |
| **Date** | 2026-12-03 |
| **Author** | brainstorm-agent |
| **Status** | ✅ Complete (Defined) |
| **Derived From** | `BRAINSTORM_OSS_LAKEHOUSE_LAB.md` (reuse + narrow to the streaming slice) |

---

## Initial Idea

**Raw Input:** "Understand this plan here — `oss-lab/.claude/sdd/features/BRAINSTORM_OSS_LAKEHOUSE_LAB.md`. My goal is to reuse and redo on Confluent Lab to train and test but only the Kafka and Flink being upload on Iceberg table. Let's plan which other features from Confluent we can reuse in this flow."

**Context Gathered:**

- `confluent-lab` is greenfield — contains only `.claude/` (34 KB domains, 70+ agents, SDD scaffolding). No source code, no `CLAUDE.md`, not a git repository.
- `confluent-lab` already holds a copy of `BRAINSTORM_OSS_LAKEHOUSE_LAB.md`, byte-identical to oss-lab's except for the status line (`Ready for Define` vs `✅ Complete (Defined)`).
- **`oss-lab` is also still greenfield** — nothing was ever built from its ~210-file plan. "Reuse" therefore means reusing *decisions, structure and findings*, not lifting code. Neither lab blocks the other.
- `rcd-corp` is live and already has data on disk: 40 MB Parquet, 2.1 MB CSV, 2.2 MB XLSX under `output/`. `rcd_data/routing.py` remains the authoritative table→destination map.
- Host capacity has **tightened** since the OSS plan was written: 16 threads, 30 GB total RAM but only **~11 GB available** (the OSS plan assumed ~15 GB free), 242 GB free disk, Docker 29.2.1. This independently penalizes any self-hosted-broker approach.
- KB has strong *generic* streaming coverage (`streaming/`: 4 concepts, 6 patterns incl. `cdc-patterns`, `flink-sql-patterns`, `kafka-fundamentals`) and `lakehouse/` (`iceberg-v3`, `catalog-wars`, `iceberg-operations`).
- KB has **zero Confluent-platform coverage**. A grep for `confluent` returns only client-library imports (`from confluent_kafka import ...`) and passing license remarks. `tableflow` returns nothing at all. This is the single largest KB gap for this build.

**Technical Context Observed (for Define):**

| Aspect | Observation | Implication |
|--------|-------------|-------------|
| Likely Location | `confluent-lab/` root (greenfield). Layout = the OSS plan's hybrid A+C, plus a new top-level `infra/` for Terraform, minus the Airflow/Trino/ClickHouse/MinIO layers | ~85–95 planned files, ~55 in M1 — roughly 40% of the OSS plan's footprint |
| Relevant KB Domains | `streaming`, `lakehouse`, `medallion`, `dbt`, `data-quality`, `data-modeling`, `postgresql`, `sql-server`, `python`, `testing`, `terraform`, `cicd-github-actions`, `sql-patterns` | 13 domains bear on this build |
| IaC Patterns | None existing in either lab. The OSS plan used profile-gated `compose.yaml` only | **Terraform is promoted from absent to core** — the Confluent Terraform provider is how the Cloud footprint exists at all. Local Docker keeps a small `compose.yaml` for sources + Connect |
| KB Gaps Identified | No KB domain covers **Confluent Cloud**, **Tableflow**, **Confluent Cloud Flink**, **Stream Governance** (Data Contracts / Stream Lineage / Stream Catalog), **dbt-confluent**, or **Materialized Tables** | A single new `confluent` KB domain is the right unit of work, not six. Candidate `/create-kb` before Phase 3. Note the OSS plan's 5 gaps (Trino, ClickHouse, MinIO, Nessie, Apicurio) are **all moot here** — those tools are gone |

---

## Discovery Questions & Answers

| # | Question | Answer | Impact |
|---|----------|--------|--------|
| 1 | Tableflow is Confluent Cloud only — which deployment model should the lab target? | **Confluent Cloud** | The decisive choice. Unlocks Tableflow, managed Flink, Stream Governance. Deletes MinIO, Nessie, Apicurio, broker ops and the Iceberg maintenance DAG. Introduces a metered budget as a first-class design constraint |
| 2 | How should rcd-corp data reach Confluent Cloud topics? | **Self-managed Debezium connect worker → Cloud** | Keeps Postgres private and free of tunnels; exercises Connect, CDC `c`/`u`/`d` semantics and Cloud Schema Registry. Confirms the mutator service must carry over |
| 3 | The trial is $400 over 30 days and cannot be paused — how should the lab handle the clock? | **Ephemeral: Terraform up/down per session** | Credits burn only during sessions, stretching the trial across weeks. Forces every Cloud resource to be declarative and every topic to be re-seedable from rcd-corp. Makes IaC demonstrable rather than click-ops |
| 4 | Which Confluent features beyond the spine should be in scope? | **Materialized Tables + Cluster Linking/Stream Sharing** (Tier 3), with Tier 2 confirmed in at Q5 | Materialized Tables replace ClickHouse outright. Cluster Linking adds a second cluster and the multi-cluster topology story |
| 5 | *Clarifying:* was Tier 2 meant to be excluded, or assumed already in? | **Assumed in — keep it** | Resolved a selection that, read literally, would have dropped dbt from the lab entirely while adding the two most expensive Tier 3 items. Data Contracts, Stream Lineage, dbt-confluent, Snapshot Queries and Stream Catalog are all in scope |
| 6 | Which rcd-corp sources seed the lab, and what is the ground truth? | **Postgres CDC only for MVP; SQL Server in M2.** Ground truth = `rcd-corp/docs/sources/*.md` + `foundation/data-dictionary/` | Mirrors the OSS plan's confirmed vertical-slice decision. File feeds (CSV/XLSX/Parquet) are out — with no Airflow/DuckDB they have no ingestion path, and no Confluent feature motivates inventing one |
| 7 | Where should Tableflow materialize to Iceberg? | **Every layer — bronze, silver and gold** | The medallion stays visible *in Iceberg*, preserving the OSS plan's core teaching artifact. Accepts ~3x Iceberg storage and the highest Tableflow throughput billing as the price of that visibility |

**Minimum Questions:** 3 — **7 asked**

---

## Sample Data Inventory

| Type | Location | Count | Notes |
|------|----------|-------|-------|
| Database source (MVP) | Postgres 16, local Docker, owned by this lab | 16 tables, ~50k rows (`demo`) | `customers`, `products`, `employees`, `suppliers`, `stores`, `warehouses`, `orders`, `order_items`, `payments`, `invoices`, `campaigns`, `leads`, `tickets`, `shipments`, `purchase_orders`, `returns` |
| Database source (M2) | SQL Server 2025, local Docker | 9 tables | ERP: finance ledger, MES plant floor, HCM. **Zero table overlap with Postgres, by design** |
| Ground truth (schemas) | `rcd-corp/docs/sources/*.md` | 7 docs / 93 KB | Per-table schemas, row-count formulas, streaming cadence, write semantics |
| Ground truth (business) | `rcd-corp/foundation/data-dictionary/` | 10 domain docs | Column-level business meaning — input for Gold topic/mart naming |
| Ground truth (ERD) | `rcd-corp/docs/erd.html` | 1 | Cross-table relationships for Silver conformance |
| Related code (routing) | `rcd-corp/rcd_data/routing.py` | 1 | Authoritative table→destination map; generates the pipeline inventory |
| Related code (lifecycles) | `rcd-corp/rcd_data/utils/state_machines.py` | 6 classes | `OrderLifecycle`, `TicketLifecycle`, `ShipmentTracking`, `LeadPipeline`, `RecruitmentFunnel`, `ProductionRunStatus` — imported by the mutator |
| Prior plan (reusable) | `oss-lab/.claude/sdd/features/BRAINSTORM_OSS_LAKEHOUSE_LAB.md` | 1 / 47 KB | 16 key decisions, 18 YAGNI removals, 6 layout axes — the reuse substrate for this session |
| Unused on purpose | `rcd-corp/output/{parquet,csv,xlsx}` | 11 files / 44 MB | **Out of scope** — no batch ingestion path exists in this lab |

**How samples will be used:**

- `docs/sources/*.md` is the authoritative schema contract behind `pipelines/cdc_postgres/schema.yml`, and the reference a contract test diffs against — schemas are never inferred from data.
- `state_machines.py` is imported by `libs/cflab/mutate/lifecycles.py` so `UPDATE` sequences follow calibrated, realistic transitions rather than random field churn.
- `routing.py` generates the pipeline inventory, so a table added upstream cannot silently drift out of the lab's source list.
- `foundation/data-dictionary/` drives Gold topic naming and metric definitions.
- Postgres row counts at the `demo` profile set the baseline for `docs/COST.md` credit projections.

---

## Approaches Explored

Three distinct decisions each had their own option set. All three were put to the user and resolved.

### Decision 1 — Deployment model

#### Approach A: Confluent Cloud ⭐ Recommended → **SELECTED**

**Description:** Managed Kafka cluster, Confluent Cloud Flink (CFU-billed), Confluent Cloud Schema Registry, and **Tableflow** materializing topics to Apache Iceberg in a user-owned S3 bucket via Tableflow's built-in Iceberg REST Catalog. Sources stay local; a self-managed Debezium worker bridges them. The whole Cloud footprint is Terraform-declared and torn down between sessions.

**Pros:**

- The only path that exercises **Tableflow** — the feature that *is* the user's stated goal ("Kafka and Flink being upload on Iceberg table").
- Deletes four components from the OSS plan with no replacement needed: MinIO, Nessie, Apicurio, and the Airflow Iceberg-maintenance DAG (Tableflow auto-compacts and expires snapshots).
- Resolves the OSS plan's licence objection for free: Confluent Cloud Schema Registry is included, so the Apicurio substitution becomes unnecessary.
- Fits the ~11 GB RAM reality — only Postgres, the Connect worker, the generator and the mutator run locally.
- Teaches the actual Confluent product surface, which is what makes this lab distinct from `oss-lab` rather than a re-skin of it.

**Cons:**

- A metered budget and a 30-day trial clock become permanent design constraints.
- Requires a payment method on file even during the trial.
- Less of the engine is visible — no broker, JobManager or TaskManager to operate and break, which is real learning the OSS lab would have offered.
- Vendor-specific skills: Tableflow and Materialized Tables transfer to no other platform.

**Why Recommended:** Without Tableflow the lab cannot be about Confluent. Self-managed Confluent Platform would reproduce the OSS lab with Confluent-branded containers and a Flink Iceberg sink job the user would write themselves — the same work, the same lessons, none of the product.

---

#### Approach B: Confluent Platform self-hosted in Docker

**Description:** `cp-kafka` (KRaft), `cp-schema-registry`, `cp-kafka-connect`, Control Center, with open-source Flink writing Iceberg to local MinIO.

**Pros:** Free, local, no clock, no credit card; broker and Flink internals fully visible; Control Center is genuine Confluent-specific surface.

**Cons:** **No Tableflow** — Confluent's docs state it is not available for Confluent Platform, with no Helm chart, RPM or container image. Self-managed Flink (Confluent Manager for Apache Flink) is an Enterprise feature, Kubernetes-oriented, trial-licence only. ~11 GB available RAM makes the full set uncomfortable.

**Why not recommended:** It is the OSS lab again. The user already has that plan, in more depth, for free.

---

#### Approach C: Hybrid — local sources, Cloud spine

**Description:** As Approach A but considered as its own option: databases local, everything streaming in Cloud.

**Resolution:** Not a competing approach — it *is* Approach A once Q2 selected a self-managed Debezium worker. Folded in.

---

### Decision 2 — Ingestion path

| Option | Verdict |
|---|---|
| **Self-managed Debezium worker → Cloud** | ⭐ **SELECTED** — exercises Connect, real CDC `c`/`u`/`d`, Cloud Schema Registry; Postgres stays private; worker runs free locally |
| Python producer straight to Cloud topics | Rejected — simplest and fastest, but no CDC, no Connect, and the mutator/SCD2 learning from the OSS plan is lost |
| Fully managed Confluent Cloud connectors | Rejected — most production-realistic, but requires exposing local Postgres publicly and bills per task-hour plus throughput, burning trial credits fastest |
| Datagen source connector only | Rejected — zero setup, but throwaway synthetic data means no credible modeling and nothing portfolio-worthy |

### Decision 3 — Tableflow medallion boundary

| Option | Verdict |
|---|---|
| **Every layer: bronze, silver, gold** | ⭐ **SELECTED** — the medallion stays visible in Iceberg, which was the OSS plan's central teaching artifact. Costs ~3x storage and the most Tableflow throughput |
| Gold only | Rejected — cheapest and defensible (Kafka as intermediate store), but no replay-from-lakehouse story and the medallion becomes invisible in Iceberg |
| Bronze + gold, silver topic-only | Rejected — good cost/value balance, but silver is exactly where modeling bugs surface and it would be unqueryable |

---

### Confluent feature evaluation — what to reuse in this flow

This table is the direct answer to *"which other features from Confluent can we reuse?"*

**Tier 1 — the spine (in scope, non-negotiable)**

| Feature | Role | Replaces (OSS plan) | Confidence |
|---|---|---|---|
| Confluent Cloud cluster (Basic) | Event bus | Self-hosted Kafka 4.0 KRaft | 0.95 |
| Confluent Cloud Schema Registry | Schema store | Apicurio Registry | 0.95 |
| Confluent Cloud Flink (SQL) | Stream transformation | Self-hosted Flink 2.x | 0.90 |
| **Tableflow → Iceberg** | Topic→Iceberg materialization, auto-compaction, snapshot expiry | Flink Iceberg sink job + MinIO + Nessie + `maintenance_dag.py` | 0.90 |
| Confluent Terraform provider | Declarative Cloud footprint | *nothing — new* | 0.85 |
| Confluent CLI | Operational entrypoint | `kafka-topics.sh` / `topics.sh` | 0.90 |
| Self-managed Debezium connect worker | CDC capture | Same, but producing to Cloud | 0.90 |

**Tier 2 — high reuse value, low credit cost (in scope, confirmed at Q5)**

| Feature | Why it earns its place | Confidence |
|---|---|---|
| **Data Contracts / Data Quality Rules** | Schema Registry enforces *rules* on write, not merely shape. Apicurio cannot do this, so the OSS plan had no equivalent. Extends the lab's contract-test thinking into the platform itself | 0.80 |
| **Stream Lineage** | Visual topic→Flink→Tableflow lineage, included. The OSS plan cut OpenMetadata/DataHub for weight; this is that capability for free | 0.85 |
| **dbt-confluent adapter** | Free, open-source dbt adapter for Confluent Cloud Flink SQL. `streaming_table` / `streaming_source` / `view` materializations, bounded mode for tests, Tableflow support since 0.4. Carries the OSS plan's `warehouse/` investment forward, streaming-native | 0.80 |
| **Flink Snapshot Queries** | Query a topic as a bounded table — the testing and ad-hoc inspection path, since Trino is gone | 0.80 |
| **Stream Catalog / Data Portal** | Tagging and discovery; cheap, demonstrable governance | 0.75 |

**Tier 3 — selected despite cost (in scope)**

| Feature | Why | Cost note |
|---|---|---|
| **Materialized Tables** | Flink-maintained incrementally-updated serving tables. **Replaces ClickHouse entirely**, collapsing the OSS plan's two-serving-engine decision into one Confluent-native answer | A Flink statement running continuously = sustained CFU burn |
| **Cluster Linking + Stream Sharing** | Geo-replication topology and sharing a topic with an external consumer without granting cluster access. Strong enterprise-architecture and portfolio material | Needs a second cluster — roughly doubles cluster cost |

**Tier 3 — not selected**

| Feature | Why not |
|---|---|
| Fully managed source connectors | Requires exposing local databases publicly; billed per task-hour; superseded by the self-managed worker chosen at Q2 |
| Flink Table API (Python/Java) | Flink SQL plus dbt-confluent already covers transformation; a third authoring surface would re-create the "which tool when?" teaching problem |
| Confluent Intelligence / Flink AI model inference | Topical and demo-friendly, but adds an external model provider and a second bill on top of CFUs, for no requirement this lab has |

**Tier 4 — structurally out of scope**

Control Center · Confluent for Kubernetes · Confluent Manager for Apache Flink · tiered storage · Freight clusters — all self-managed or enterprise concerns a Cloud lab never touches.

---

## Data Engineering Context

### Source Systems

| Source | Type | Volume (`demo`) | Freshness | Ingestion Mode |
|--------|------|-----------------|-----------|----------------|
| Postgres 16 "RCD Commerce Platform" | OLTP, 16 tables | ~50k rows | continuous (`stream` every 5 min) + mutator | CDC realtime (M1) |
| SQL Server 2025 "RCD ERP" | OLTP, 9 tables | ~30k rows | continuous + mutator | CDC realtime (M2) |

MongoDB, the three file feeds and the OTel signals are **out of scope** — see Features Removed.

### Data Flow Sketch

```text
rcd-corp generator (pip-installed; repo unmodified)
  ↓
Postgres 16 (local Docker, wal_level=logical)  ←── mutator service (UPDATE / DELETE)
  ↓ WAL
Debezium connect worker (local Docker, SASL_SSL + API key → Cloud)
  ↓
Confluent Cloud
  ├─ Schema Registry  (+ Data Contracts / Data Quality Rules)
  ├─ topics:  bronze.* ──Flink SQL──> silver.* ──Flink SQL──> gold.*
  │                      (authored as dbt-confluent models)
  ├─ Materialized Tables ──> realtime serving        (replaces ClickHouse)
  ├─ Cluster Linking ──> second cluster;  Stream Sharing ──> external consumer
  ├─ Stream Lineage / Stream Catalog                 (replaces OpenMetadata)
  └─ Tableflow ──> Apache Iceberg in user-owned S3
                     + built-in Iceberg REST Catalog (AWS Glue as alternative)
                     + automatic compaction & snapshot expiry
  ↑
Terraform (Confluent provider) — the entire Cloud footprint:  make up / make down
```

### Key Data Questions Explored

| # | Question | Answer | Impact |
|---|----------|--------|--------|
| 1 | Expected data volume? | ~50k rows (`demo`) in M1; `standard` only if credits allow | Tiny by streaming standards — the binding constraint is credits, not throughput |
| 2 | Freshness SLA? | Tableflow's default materialization target is ~5 minutes; Materialized Tables serve the seconds-level view | Confirms two serving paths are still needed, but both now live inside Confluent |
| 3 | Who consumes the output? | Iceberg tables queried by an external engine (M3, undecided); Materialized Tables for the realtime view; Stream Sharing for an external consumer | No BI tool is in scope for M1 — Superset is deferred, not dropped |
| 4 | Do sources ever UPDATE or DELETE? | **No — insert-only.** `PostgresSink.write()` uses `if_exists="append"`, and `StateMachine.run()` returns the *terminal* state | The mutator service is **mandatory**, as in the OSS plan. Without it Debezium emits only `c` events and Tableflow upsert mode, Flink changelog semantics and SCD2 are all dead code |
| 5 | Does Tableflow need Flink? | **No** — Tableflow materializes *a topic*. Flink is the transformer, not the writer | The medallion lives in **topics**, materialized to Iceberg per layer. This is a genuinely different mental model from the OSS plan, where Flink wrote Iceberg directly |
| 6 | Can Tableflow write to local MinIO? | No — Bring Your Own Storage means S3, ADLS Gen2 or GCS; otherwise Confluent-managed storage | An S3 bucket (or Confluent-managed storage) is a hard prerequisite. MinIO cannot be retained from the OSS plan |

### Critical Finding 1: Tableflow is Confluent Cloud only

Confluent's own documentation states Tableflow is not available for Confluent Platform; there is no Helm chart, RPM or container image for self-managed deployment. Self-managed Flink (Confluent Manager for Apache Flink) is separately an Enterprise feature, Kubernetes-oriented, with only a time-limited generated trial licence when none is supplied.

Consequence: *"Kafka and Flink uploading to an Iceberg table, on Confluent"* has exactly one implementation — Confluent Cloud. This single fact drove Decision 1 and, through it, every subsequent choice.

### Critical Finding 2: Tableflow deletes the maintenance layer

Tableflow compacts small files automatically once it detects enough of them, and handles snapshot and version expiration. The OSS plan's `_platform/maintenance_dag.py` — daily `optimize` / `expire_snapshots` / `remove_orphan_files` across every table, and described there as "one of the lab's better demos" — has **no counterpart here**. The small-file problem that streaming commits create by design is solved by the platform.

This is a genuine loss of learning, accepted knowingly: the lab trades hands-on Iceberg maintenance for hands-on Confluent. `docs/TEACHING.md` should state plainly what Tableflow is doing on the user's behalf, so the concept is taught even though the operation is not performed.

### Critical Finding 3: Budget is an architectural constraint, not an afterthought

The trial is $400 over 30 days, cannot be paused, and suspends the organization when it ends. Two selected Tier 3 features (Materialized Tables, Cluster Linking) are the most expensive items on the menu, and Tableflow-at-every-layer triples Iceberg storage against the cheapest option.

Resolution: the ephemeral Terraform model from Q3 is load-bearing, not a convenience. Every Cloud resource must be declarative, every topic re-seedable from rcd-corp, and `docs/COST.md` must carry a per-feature credit projection reviewed before each session. This document has no equivalent in the OSS plan, because a self-hosted lab has no meter.

---

## Proposed Repository Structure

The OSS plan's hybrid A+C layout (`platform/` by runtime layer, `pipelines/` by source), with `infra/` added and the batch/serving layers removed.

```text
confluent-lab/
├── README.md                             # portfolio front door
├── Makefile                              # make up|seed|mutate|down|cost
├── compose.yaml                          # local only: sources + connect + mutator
├── .env.example  .gitignore  LICENSE
├── pyproject.toml  uv.lock
├── .github/workflows/{ci.yml,terraform-validate.yml}
│
├── infra/                                # ── TERRAFORM: the Cloud footprint
│   ├── main.tf  providers.tf  variables.tf  outputs.tf
│   ├── modules/
│   │   ├── environment/                  #   env + Stream Governance package
│   │   ├── cluster/                      #   Basic cluster, topics, API keys, ACLs
│   │   ├── schema-registry/              #   subjects, compatibility, DQ rules
│   │   ├── flink/                        #   compute pool + statements
│   │   ├── tableflow/                    #   per-topic enablement, BYOS bucket, catalog
│   │   └── cluster-link/                 #   second cluster + link + shared topic
│   └── envs/{lab,demo}/
│
├── platform/                             # ── BY RUNTIME LAYER (local)
│   ├── 0-sources/                        #   ← ported from the OSS plan
│   │   ├── postgres/init/{01_publication.sql,02_replica_identity.sql}
│   │   ├── sqlserver/init/{01_create_db,02_enable_cdc_db,03_enable_cdc_tables}.sql
│   │   └── generator/{Dockerfile,entrypoint.sh}
│   └── 1-connect/                        #   ← ported, retargeted at Cloud
│       ├── Dockerfile  connect-distributed.properties
│       └── register.sh                   #   one-shot idempotent PUT per connector
│
├── pipelines/                            # ── BY SOURCE
│   ├── README.md                         #   no dag.py anywhere — there is no orchestrator
│   ├── cdc_postgres/{README.md,pipeline.yml,schema.yml,connector.json}
│   └── cdc_sqlserver/                    #   M2, identical shape
│
├── warehouse/                            # ── dbt-confluent on Cloud Flink SQL
│   ├── dbt_project.yml  profiles.yml  packages.yml
│   ├── models/bronze/                    #   streaming_source per CDC topic
│   ├── models/silver/                    #   streaming_table: dedupe, conform, SCD2
│   ├── models/gold/                      #   streaming_table + materialized tables
│   └── tests/                            #   bounded-mode dbt tests
│
├── services/mutator/{Dockerfile,entrypoint.sh,README.md}   # ← ported
│
├── libs/cflab/                           # ── ALL real Python (thin-spec/fat-package)
│   └── src/cflab/
│       ├── config.py  contracts.py
│       ├── connect/client.py             #   Kafka Connect REST
│       ├── cloud/{client,cost}.py        #   Confluent Cloud API + credit accounting
│       └── mutate/{lifecycles,runner}.py #   imports rcd-corp state machines
│
├── tests/
│   ├── unit/{test_pipeline_spec,test_lifecycles,test_cost_model}.py
│   ├── contracts/{test_schema_matches_rcd_docs,test_every_source_has_a_pipeline,
│   │               test_no_orchestrator_in_repo}.py
│   ├── integration/{test_cdc_postgres,test_tableflow_lands_iceberg}.py
│   └── e2e/test_spine.py                 #   mutate → CDC → bronze → silver → Iceberg
│
└── docs/
    ├── ARCHITECTURE.md  RUNBOOK.md  TEACHING.md  COST.md
    ├── CONFLUENT_VS_OSS.md               #   side-by-side with oss-lab — the comparison
    ├── decisions/001..00N-*.md           #   ADRs
    └── diagrams/
```

**Scale estimate:** ~85–95 planned files (vs the OSS plan's ~210) — ~20 Python, ~15 SQL, ~20 Terraform, ~12 YAML/properties, ~12 Markdown, remainder Dockerfiles/JSON/shell. ~55 land in M1.

### What the layout deliberately does *not* contain

| Absent | Why |
|---|---|
| `platform/2-batch/airflow/` | No batch sources, no orchestrator. The streaming data plane is declarative and always-on |
| `platform/1-lakehouse/{minio,nessie,trino}/` | Tableflow owns storage and catalog; S3 and the Iceberg REST Catalog are Terraform resources, not containers |
| `platform/4-serving/{clickhouse,superset}/` | Materialized Tables replace ClickHouse; no BI tool in M1 |
| `_platform/maintenance_dag.py` | Tableflow auto-compacts and expires snapshots (Critical Finding 2) |
| Any `dag.py`, anywhere | The OSS plan's hardest-won lesson — control plane separate from data plane — is preserved here by having **no orchestrator at all**. A contract test asserts it stays that way |
| A parallel `flink/*.sql` tree | dbt-confluent owns every transformation. Two trees claiming the same job would re-create the "three overlapping engines" problem rejected in the OSS plan |

---

## Selected Approach

| Attribute | Value |
|-----------|-------|
| **Chosen** | Confluent Cloud spine (Approach A), ephemeral Terraform lifecycle, self-managed Debezium ingestion, Tableflow at every medallion layer, Tier 1 + Tier 2 + Materialized Tables + Cluster Linking/Stream Sharing |
| **User Confirmation** | 2026-12-03 — Q1 deployment model → Q2 ingestion path → Q3 cost model → Q4 feature tiers → Q5 Tier 2 clarification → Q6 source scope → Q7 medallion boundary |
| **Reasoning** | Tableflow is Confluent Cloud only, and Tableflow *is* the stated goal — so Cloud is the only deployment that makes this a Confluent lab rather than a re-skin of `oss-lab`. The ephemeral Terraform lifecycle turns the trial's hard constraint into the lab's IaC lesson. Tableflow at every layer preserves the medallion as a visible artifact, which was the OSS plan's central teaching device, and is worth the extra storage. The selected Tier 3 features each *replace* an OSS-plan component (ClickHouse) or add a topology the OSS plan could not reach (multi-cluster), rather than merely adding surface |

---

## Key Decisions Made

| # | Decision | Rationale | Alternative Rejected |
|---|----------|-----------|----------------------|
| 1 | Confluent Cloud, not Confluent Platform | Tableflow is Cloud-only per Confluent's docs; self-managed Flink is Enterprise/Kubernetes with a trial licence only. Self-hosting would reproduce `oss-lab` with Confluent-branded containers | Confluent Platform in Docker; hybrid variants |
| 2 | **Tableflow replaces the Flink Iceberg sink** | A topic property instead of a sink job. Deletes MinIO, Nessie, the catalog decision and the maintenance DAG in one move | Writing a Flink Iceberg sink against S3 by hand |
| 3 | The medallion lives in **topics**, not in Iceberg models | Tableflow materializes topics and does not need Flink. So Flink/dbt transforms `bronze.* → silver.* → gold.*` as topics, and Tableflow materializes each layer | Flink writing Iceberg directly, then an engine transforming Iceberg→Iceberg (there is no such engine in scope) |
| 4 | Tableflow enabled at **all three** layers | Keeps the medallion visible in Iceberg — the OSS plan's central teaching artifact. Worth ~3x storage | Gold-only (cheapest, medallion invisible); bronze+gold (silver unqueryable where bugs surface) |
| 5 | **Ephemeral Terraform lifecycle** | The trial cannot be paused, so the only way to stretch $400 across weeks is to destroy the footprint between sessions. Forces full declarativeness and re-seedable topics | Always-on for 30 days then dead; paid ongoing cluster |
| 6 | Terraform promoted from absent to core | The OSS plan had no IaC beyond `compose.yaml`. Cloud resources have no `compose` equivalent, and ephemerality makes click-ops untenable | Confluent CLI scripts; console click-ops |
| 7 | Self-managed Debezium worker over managed connectors | Keeps Postgres private with no tunnel, costs nothing locally, and still exercises Connect, CDC semantics and Cloud Schema Registry. Managed connectors bill per task-hour | Fully managed Debezium; direct Python producer; Datagen |
| 8 | **Mutator service carries over unchanged** | Sources are insert-only (`if_exists="append"`; terminal-state state machines), so without it Debezium emits only `c` events and Tableflow upsert mode, Flink changelog semantics and SCD2 are all dead code. The OSS plan's finding holds verbatim | Accepting insert-only CDC; patching rcd-corp |
| 9 | **Apicurio objection disappears** | Cloud Schema Registry is included, so the OSS plan's licence-driven substitution is unnecessary — and Data Contracts/DQ Rules do strictly more than Apicurio could | Carrying Apicurio into a Cloud lab |
| 10 | **Materialized Tables replace ClickHouse** | Collapses the OSS plan's two-serving-engine decision into one Confluent-native answer, while still honouring the seconds-level freshness requirement Iceberg cannot meet | ClickHouse + Grafana as in the OSS plan |
| 11 | **dbt-confluent owns every transformation** | Free, open-source adapter for Cloud Flink SQL with streaming materializations and bounded-mode tests. Carries the `warehouse/` investment over and keeps one authoring surface | Raw `flink/*.sql` files; both in parallel; dbt-trino |
| 12 | Stream Lineage + Stream Catalog instead of OpenMetadata | The OSS plan cut catalog/lineage tooling for weight; here it is included and needs no containers | OpenMetadata / DataHub; OpenLineage via Airflow |
| 13 | **No orchestrator at all** | The OSS plan's control-plane/data-plane separation survives in its strongest form: with no batch sources there is nothing to schedule. Enforced by `test_no_orchestrator_in_repo` | Airflow for Tableflow monitoring — the same error the OSS plan caught and rejected |
| 14 | MVP = Postgres CDC only | Repeats the OSS plan's confirmed vertical-slice reasoning: prove the spine with the fewest parts, then repeat a proven pattern | All three CDC databases at once; CDC + OTel |
| 15 | File feeds dropped entirely | With no Airflow or DuckDB they have no ingestion path, and no Confluent feature motivates inventing one. Keeping them would exist only for symmetry with `oss-lab` | A Python file→Kafka producer for symmetry |
| 16 | `docs/COST.md` is a first-class artifact | On a metered platform, credit accounting *is* architecture. Two selected features bill continuously and one triples storage | Treating cost as an operational footnote |
| 17 | `docs/CONFLUENT_VS_OSS.md` is a deliverable | Two labs over the same source data and the same medallion goal, one OSS and one Confluent, is a rare and genuinely valuable comparison — and the clearest justification for building both | Letting the comparison stay implicit |
| 18 | One `confluent` KB domain, not six | Cloud, Tableflow, Cloud Flink, Stream Governance, dbt-confluent and Materialized Tables are one product surface. The OSS plan's 5 gaps are moot — those tools are gone | Six separate KB domains; no KB work |

---

## Features Removed (YAGNI)

| Feature Suggested | Reason Removed | Can Add Later? |
|-------------------|----------------|----------------|
| MinIO | Tableflow writes to S3/ADLS/GCS or Confluent-managed storage; local object storage is not a supported target | No — architecturally incompatible |
| Nessie (and the whole catalog decision) | Tableflow ships a built-in Iceberg REST Catalog; AWS Glue is the alternative | No — superseded |
| Apicurio Registry | Cloud Schema Registry is included, so the licence objection that forced Apicurio no longer applies | No — superseded |
| Trino | No federation requirement in this lab; Flink Snapshot Queries cover bounded inspection | Yes — M3, as an external Iceberg reader |
| ClickHouse | Materialized Tables serve the realtime view natively | Yes |
| Apache Superset | No BI consumer in M1; the Iceberg tables are the deliverable | Yes — M3 |
| Grafana | Nothing self-hosted left to monitor; Confluent Cloud metrics cover the spine | Yes |
| Airflow (entire batch layer) | No batch sources and nothing scheduled. Tableflow absorbs the only genuinely scheduled job (Iceberg maintenance) | Yes, if file feeds ever return |
| DuckDB | Existed in the OSS plan to read XLSX and do file Bronze — both out of scope here | No |
| Iceberg maintenance DAG | Tableflow auto-compacts and expires snapshots (Critical Finding 2) | No — platform-owned |
| Airflow 3.x assets / the Flink→Airflow asset bridge | The OSS plan's open question 5 evaporates with no Airflow. Topic-to-topic lineage is Flink's own concern | No |
| CSV / XLSX / Parquet pipelines | No ingestion path exists without Airflow+DuckDB; no Confluent feature motivates a file→Kafka producer | Yes |
| MongoDB CDC | Deferred past the vertical slice; adds a third connector during the riskiest phase | Yes — M4 |
| OTel signals | Highest-volume source in rcd-corp and so the fastest credit burn; not needed to prove the spine | Yes — M4 |
| Fully managed source connectors | Require exposing local databases publicly; billed per task-hour; superseded by the self-managed worker | Yes |
| Flink Table API (Python/Java) | A third authoring surface alongside Flink SQL and dbt-confluent — re-creates the "which tool when?" problem | Yes |
| Confluent Intelligence / Flink AI inference | Needs an external model provider and a second bill; no requirement in this lab | Yes |
| Control Center, CFK, CMF, tiered storage, Freight clusters | Self-managed or enterprise concerns a Cloud lab never touches | No |
| `loadtest` profile | Same reasoning as the OSS plan, amplified — on a metered platform the credit cost would be severe | No |
| Great Expectations / Soda Core | Data Contracts/DQ Rules plus dbt tests cover quality needs natively | Yes |
| Spark, in any form | Already rejected in the OSS plan; nothing here reopens it | No |

---

## Incremental Validations

| Section | Presented | User Feedback | Adjusted? |
|---------|-----------|---------------|-----------|
| Repo survey + Tableflow-is-Cloud-only finding | ✅ | Selected Confluent Cloud | No — finding accepted as framed |
| Ingestion path options | ✅ | Self-managed Debezium worker | No |
| Trial-clock cost models | ✅ | Ephemeral Terraform up/down | No |
| **Confluent feature menu (4 tiers) + OSS-plan replacement mapping** | ✅ | Selected Materialized Tables + Cluster Linking, but not Tier 2 | **Yes — flagged the tension: the two most expensive Tier 3 items chosen against an ephemeral budget while nearly-free Tier 2 (incl. dbt-confluent) was dropped** |
| Tier 2 clarification | ✅ | "Assumed in — keep it" | **Yes — Tier 2 restored; dbt-confluent survives and `warehouse/` carries over** |
| Source scope + ground truth inventory | ✅ | Postgres CDC only for MVP, SQL Server in M2 | No |
| **Architecture + repo layout + medallion-in-topics model** | ✅ | Tableflow at every layer | No — layout and the Flink-as-transformer model accepted |

**Minimum Validations:** 2 — **7 completed** (one of which corrected the scope)

---

## Suggested Requirements for /define

### Problem Statement (Draft)

Build a Confluent Cloud streaming lab that captures CDC from RCD Corp's local Postgres (then SQL Server) through a self-managed Debezium worker into Confluent Cloud, transforms it across bronze → silver → gold **topics** with dbt-confluent on Cloud Flink SQL, and materializes every layer to Apache Iceberg via Tableflow — with the entire Cloud footprint declared in Terraform so it can be created and destroyed per session inside a metered trial budget.

### Target Users (Draft)

| User | Pain Point |
|------|------------|
| Lorenzo (practitioner) | Confluent Cloud, Tableflow and Cloud Flink are the commercial standard in data streaming, and reading docs does not build operational fluency |
| Lorenzo (learner) | Tableflow's upsert semantics, Flink changelog handling and CDC `u`/`d` behaviour need hands-on exercise against real mutations |
| Lorenzo (portfolio) | No artifact demonstrates managed-streaming competence, and none compares an OSS and a commercial answer to the same problem |
| Lorenzo (cost-aware engineer) | Metered platforms punish architectural carelessness; no existing lab practises designing against a credit budget |
| Students / team (teaching) | "Streamhouse" is discussed abstractly; a runnable Kafka→Flink→Iceberg stack with visible bronze/silver/gold Iceberg tables makes it concrete |
| Reviewer / recruiter | Cannot evaluate streaming architecture from prose; wants `terraform apply` and a queryable Iceberg table |

### Success Criteria (Draft)

- [ ] `make up` creates the entire Confluent Cloud footprint from Terraform; `make down` destroys it leaving no billable resource
- [ ] Debezium captures Postgres CDC from the local worker into Cloud topics, with schemas registered in Cloud Schema Registry
- [ ] The mutator drives genuine `u` and `d` events — asserted, not assumed — so Debezium emits more than `c`
- [ ] `bronze.*`, `silver.*` and `gold.*` topics all exist and are built as dbt-confluent models on Cloud Flink SQL
- [ ] Tableflow materializes **all three** layers to Iceberg in a user-owned S3 bucket, queryable through the Iceberg REST Catalog
- [ ] Silver implements SCD Type 2 over CDC updates, verified by a test asserting no interval overlap
- [ ] A Data Quality Rule in Schema Registry rejects a deliberately malformed record on write
- [ ] Stream Lineage shows the full topic → Flink → Tableflow graph
- [ ] A Materialized Table serves a gold aggregate with seconds-level freshness
- [ ] A cluster link replicates a topic to a second cluster, and Stream Sharing exposes one topic to an external consumer without cluster access
- [ ] Flink Snapshot Queries return bounded results from a topic, serving as the ad-hoc inspection path
- [ ] **No orchestrator exists in the repository** — asserted by a contract test
- [ ] Contract tests fail loudly when `pipelines/*/schema.yml` drifts from `rcd-corp/docs/sources/`
- [ ] `docs/COST.md` projects credit consumption per feature, and a session's actual spend is recorded against it
- [ ] `docs/CONFLUENT_VS_OSS.md` compares this lab with `oss-lab` component by component
- [ ] `rcd-corp` remains unmodified

### Constraints Identified

- **Tableflow is Confluent Cloud only** — no self-managed path exists
- **Metered budget:** $400 over 30 days, cannot be paused; the organization is suspended when it ends. Credit consumption is a design constraint on every choice
- Payment method required on file even during the trial
- Tableflow BYOS requires S3, ADLS Gen2 or GCS — local MinIO is not a supported target
- Once a topic is Tableflow-enabled with custom storage, the bucket cannot be changed
- Host budget: 16 threads, **~11 GB available RAM** (tighter than the OSS plan's assumption), 242 GB disk
- Fixed tool choices: Kafka and Flink, both as Confluent Cloud services
- `rcd-corp` repository must remain unmodified; consumed as a pip-installable generator
- Sources are insert-only; mutation must be introduced by the lab
- `rcd-data generate` performs `DROP` + recreate, which conflicts with active CDC capture
- Vendor lock-in is accepted knowingly: Tableflow and Materialized Tables transfer to no other platform

### Out of Scope (Confirmed)

- Confluent Platform self-managed, Confluent for Kubernetes, Confluent Manager for Apache Flink, Control Center
- All batch ingestion — and therefore Airflow, DuckDB, and the CSV/XLSX/Parquet feeds
- MinIO, Nessie, Trino, ClickHouse, Superset, Grafana
- Iceberg maintenance jobs (platform-owned)
- MongoDB CDC and OTel signals (deferred to M4)
- Fully managed source connectors; Flink Table API; Confluent Intelligence / Flink AI inference
- Spark in any form; DuckLake in any form; the `loadtest` profile
- Modifications to the `rcd-corp` repository

### Open Questions for /design

1. **Tableflow upsert vs append mode per layer.** Bronze is append-only by nature; silver SCD2 and gold aggregates imply upsert. Whether Tableflow's table mode can express this per topic, and what the primary-key requirements are, needs doc verification in Phase 2.
2. **Iceberg REST Catalog vs AWS Glue.** The built-in catalog needs no AWS setup; Glue is more production-realistic and is what an external engine (a future Trino or Snowflake reader in M3) would expect. Decide before M3.
3. **Where SCD2 actually runs.** dbt-confluent's `streaming_table` on Flink is not dbt's `snapshot` materialization. Whether SCD2 is expressed as Flink SQL temporal logic in a streaming model, or deferred to the Iceberg side, is the sharpest unresolved modeling question.
4. **Re-seeding strategy after teardown.** Destroying the footprint destroys topic data. Whether `make seed` replays rcd-corp from scratch or snapshots topic state locally determines how long a session's bootstrap takes.
5. **Terraform state location.** Local state is simplest but loses the audit trail; remote state adds a dependency to a lab meant to be self-contained.
6. **Cluster Linking topology.** Which direction, which topics, and whether the second cluster lives in a different cloud region — drives both the cost model and whether the demo is geo-replication or migration.
7. **Credit guardrails.** Whether to enforce a hard stop (budget alert, scheduled `terraform destroy`) or rely on discipline. Given that the organization is suspended when credits run out, a guardrail looks cheap.
8. **`confluent` KB domain timing.** Six ungrounded feature areas in one new domain — build it before Phase 3, or during?

### Proposed Milestones

| Milestone | Contents |
|---|---|
| **M1 (MVP)** | Terraform footprint + Postgres CDC via self-managed Debezium + mutator → bronze/silver/gold topics via dbt-confluent → Tableflow → Iceberg at all three layers → `make up`/`make down`/`COST.md` |
| M2 | SQL Server CDC + the cross-system Gold join that proves the Postgres/SQL Server split was worth simulating + Data Contracts / DQ Rules + Stream Lineage |
| M3 | Materialized Tables for realtime serving + an external Iceberg reader (Trino or Snowflake) against the catalog + `CONFLUENT_VS_OSS.md` |
| M4 | Cluster Linking + Stream Sharing + (credits permitting) MongoDB CDC and OTel signals |

---

## Session Summary

| Metric | Value |
|--------|-------|
| Questions Asked | 7 (including 1 clarifying correction) |
| Approaches Explored | 3 decision sets — 3 deployment models, 4 ingestion paths, 3 medallion boundaries |
| Confluent Features Evaluated | 25+, tiered 1–4; 14 in scope, 11 explicitly rejected |
| OSS-Plan Components Deleted | 11 (Airflow, DuckDB, MinIO, Nessie, Apicurio, Trino, ClickHouse, Superset, Grafana, maintenance DAG, file pipelines) |
| OSS-Plan Components Ported | 7 (rcd-corp sourcing, source containers, Debezium worker, mutator, thin-spec/fat-package, contract tests, hybrid A+C layout) |
| Features Removed (YAGNI) | 22 |
| Validations Completed | 7 |
| KB Domains Identified | 13 (+1 consolidated gap: `confluent`) |
| Pipelines Scoped | 2 (1 in MVP) |
| Planned Files | ~85–95 (~55 in M1) — ~40% of the OSS plan |
| Critical Findings | 3 (Tableflow is Cloud-only; Tableflow deletes the maintenance layer; budget is an architectural constraint) |
| Design Corrections From Validation | 1 (Tier 2 restored, saving dbt-confluent and the `warehouse/` carryover) |

---

## Next Step

**Ready for:** `/define .claude/sdd/features/BRAINSTORM_CONFLUENT_STREAMHOUSE_LAB.md`
