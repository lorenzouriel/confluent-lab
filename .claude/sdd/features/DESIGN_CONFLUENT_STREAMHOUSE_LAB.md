# DESIGN: Confluent Streamhouse Lab

> Technical design for a Confluent Cloud lab that streams RCD Corp CDC through Kafka and Flink into Apache Iceberg via Tableflow, with an ephemeral Terraform footprint inside a $25-per-session credit ceiling.

## Metadata

| Attribute | Value |
|-----------|-------|
| **Feature** | CONFLUENT_STREAMHOUSE_LAB |
| **Date** | 2026-12-03 |
| **Author** | design-agent |
| **DEFINE** | [DEFINE_CONFLUENT_STREAMHOUSE_LAB.md](./DEFINE_CONFLUENT_STREAMHOUSE_LAB.md) |
| **Status** | Ready for Build |
| **Design Confidence** | 0.85 overall — see Confidence Assessment |

---

## Confidence Assessment

KB-first resolution was run against the 13 domains named in the DEFINE. Confidence is **not uniform**, and the gaps are where Build should be most careful.

| Area | KB Pattern | Agent Match | Confidence | Basis |
|------|-----------|-------------|------------|-------|
| CDC / Debezium connector config | `streaming/patterns/cdc-patterns.md` (0.90) | `@streaming-engineer` | 0.95 | KB carries a full Debezium connector JSON with `ExtractNewRecordState`, tombstone and incremental-snapshot settings |
| Flink SQL transformation | `streaming/patterns/flink-sql-patterns.md` (0.90) + `confluent/reference/oss-flink-divergences.md` | `@streaming-engineer` | 0.90 | The streaming KB targets **OSS** Flink and **will not run here**: `upsert-kafka`, `debezium-json` and `connector='iceberg'` are all invalid. Read the 16-row divergences table before writing any DDL |
| Iceberg table semantics | `lakehouse/concepts/iceberg-v3.md`, `patterns/iceberg-operations.md` | `@lakehouse-architect` | 0.90 | Format knowledge transfers fully; only the *writer* changes |
| Medallion layering | `medallion/` | `@medallion-architect` | 0.95 | Layer responsibilities are tool-independent |
| dbt modelling | `dbt/` (0.95) + `confluent/patterns/dbt-confluent-models.md` (0.95) | `@dbt-specialist` | 0.95 | `dbt-confluent`'s streaming materializations are **not** dbt's `snapshot` (ADR-004). The adapter's real config keys are now pinned for **v0.6.0** — see Pattern 3 |
| Terraform conventions | `terraform/concepts/modules.md` (0.95) + `confluent/patterns/terraform-confluent-provider.md` (0.95) | `@ci-cd-specialist` | 0.95 | Module layout and validation conventions transfer from the generic KB. Provider resource names, the Basic-tier ACL rule and the two-tier state split are now pinned to `confluentinc/confluent` **2.96.0** |
| Data contracts / quality | `data-quality/patterns/schema-validation.md`, `data-contract-authoring.md` | `@data-contracts-engineer`, `@data-quality-analyst` | 0.90 | Contract-authoring approach transfers; Schema Registry rule syntax is vendor-specific |
| Testing | `testing/patterns/{unit-test-patterns,integration-tests,fixture-factories}.md` (0.95) | `@test-generator` | 0.95 | Directly applicable |
| Python / packaging | `python/` (0.95) | `@python-developer` | 0.95 | Directly applicable |
| S3 + IAM for Tableflow | *(none — `aws/` KB covers Lambda/Glue, not this)* | `@aws-data-architect` | 0.80 | Bucket policy and assume-role patterns are standard AWS |
| **Confluent Cloud, Tableflow, Cloud Flink, Stream Governance, Materialized Tables, dbt-confluent** | `confluent/` — 12 files, 0.85–0.95, fact-checked 2026-12-04 | `@streaming-engineer`, `@lakehouse-architect` | **0.90** | Domain commissioned after v1.0 (see Revision History). Its independent gate **refuted 7 claims this design relied on**; v1.1 applies the corrections. Residual risk now sits in SCD2 (ADR-004) and in unverified dollar rates, not in the platform surface |

**Consequence for Build:** as of v1.1 the Confluent-specific resource names, config keys and SQL clauses here are **verified against `.claude/kb/confluent/`**, which carries the primary-source citations. Where a claim still could not be verified it is labelled inline — read those labels as instructions to spike, not as hedging. The KB is the single source of truth: follow its links rather than trust a restatement here.

---

## Architecture Overview

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│                         LOCAL (Docker, ~11 GB budget)                         │
├──────────────────────────────────────────────────────────────────────────────┤
│                                                                               │
│   ┌──────────────┐        ┌───────────────┐        ┌──────────────────┐      │
│   │  generator   │───────▶│  Postgres 16  │◀───────│  mutator service │      │
│   │ (rcd-data)   │ INSERT │ wal_level=    │ UPDATE │ (rcd-corp state  │      │
│   │              │        │   logical     │ DELETE │  machines)       │      │
│   └──────────────┘        └───────┬───────┘        └──────────────────┘      │
│                                   │ WAL / pgoutput                            │
│                                   ▼                                           │
│                        ┌─────────────────────────┐                            │
│                        │  Debezium Connect       │                            │
│                        │  worker (self-managed)  │                            │
│                        │  SASL_SSL + API key ────┼───────┐                    │
│                        └─────────────────────────┘       │                    │
└──────────────────────────────────────────────────────────┼────────────────────┘
                                                            │
┌───────────────────────────────────────────────────────────┼────────────────────┐
│                      CONFLUENT CLOUD (Terraform-managed)  ▼                    │
├───────────────────────────────────────────────────────────────────────────────┤
│                                                                                │
│   ┌─────────────────────┐      ┌──────────────────────────────────────────┐    │
│   │ Schema Registry     │      │          Basic Kafka cluster             │    │
│   │ + Data Contracts /  │◀────▶│                                          │    │
│   │   DQ Rules  (ADR-2) │      │  bronze.pg.*   (16 topics, append)       │    │
│   └─────────────────────┘      │        │                                 │    │
│                                 │        ▼  Flink SQL (dbt-confluent)      │    │
│   ┌─────────────────────┐      │  silver.*      (upsert, PK, compacted)   │    │
│   │ Flink compute pool  │─────▶│        │                                 │    │
│   │ (CFU-billed)        │      │        ▼  Flink SQL (dbt-confluent)      │    │
│   └─────────────────────┘      │  gold.*        (upsert, PK, compacted)   │    │
│                                 └───────┬───────────────┬──────────────────┘    │
│   ┌─────────────────────┐              │               │                       │
│   │ Stream Lineage      │              │               ▼                       │
│   │ Stream Catalog      │              │      ┌────────────────────┐           │
│   └─────────────────────┘              │      │ Materialized Table │  (M3)     │
│                                         │      │  seconds-fresh     │           │
│                        ┌────────────────▼──┐   └────────────────────┘           │
│                        │     TABLEFLOW      │                                   │
│                        │  all 3 layers on   │   ┌────────────────────┐          │
│                        │  auto-compaction + │   │ Enterprise cluster │  (M4)    │
│                        │  snapshot expiry   │   │ ◀── cluster link   │          │
│                        └─────────┬──────────┘   └────────────────────┘          │
└──────────────────────────────────┼────────────────────────────────────────────┘
                                   │
┌──────────────────────────────────▼────────────────────────────────────────────┐
│                       AWS (Terraform-managed, survives teardown)               │
├───────────────────────────────────────────────────────────────────────────────┤
│   S3 bucket  s3://{prefix}-streamhouse/{bronze,silver,gold}/                   │
│     Apache Iceberg data + metadata  ·  IAM role assumed by Tableflow           │
│     Iceberg REST Catalog (Tableflow built-in)  ·  AWS Glue (optional, M3)      │
└───────────────────────────────────────────────────────────────────────────────┘
```

**Two planes, deliberately separated.** The local plane is persistent and free; the Cloud plane is ephemeral and metered; the AWS plane is persistent and nearly free. `make down` destroys only the middle one — Iceberg data survives in S3, which is what makes a $25 session ceiling liveable.

---

## Components

| Component | Purpose | Technology |
|-----------|---------|------------|
| `generator` | Runs `rcd-data generate` once, then `stream` continuously against Postgres | Docker, Python, `rcd-data` package (unmodified) |
| `postgres` | Source of record, 16 tables, CDC-enabled at first boot | Postgres 16, `wal_level=logical`, pgoutput publication |
| `mutator` | Walks live rows through realistic lifecycle transitions with `UPDATE`, plus GDPR-erasure `DELETE` | Docker, Python, imports `rcd_data.utils.state_machines` |
| `connect` | Self-managed Kafka Connect worker running the Debezium Postgres connector, producing to Cloud | Docker, Kafka Connect, Debezium 3.x, Avro + Cloud Schema Registry |
| Confluent Cloud cluster | Event bus; holds bronze/silver/gold topics | Confluent Cloud **Basic** (ADR-001) |
| Cloud Schema Registry | Schema store; Data Contracts and Data Quality Rules | Stream Governance **Essentials** by default, **Advanced** in a separate per-session environment (ADR-002). Rules are enforced **client-side, in the serializer** |
| Flink compute pool | Executes the streaming transformations | Confluent Cloud for Apache Flink, CFU-billed |
| `warehouse` | Declares the medallion as dbt models compiled to Flink SQL | `dbt-confluent` **v0.6.0** (dbt Core 1.12.x; `pip install dbt-confluent`, never upgrade `dbt-core` separately) |
| Tableflow | Materializes each topic layer to Iceberg; owns compaction and snapshot expiry | Confluent Tableflow, Bring Your Own Storage → S3 |
| S3 + IAM | Durable Iceberg storage, survives teardown | AWS S3, IAM role assumed by Tableflow |
| `infra` | Declares and destroys the entire Cloud footprint | Terraform, `confluentinc/confluent` + `hashicorp/aws` providers |
| `libs/cflab` | All real Python: config, contracts, Connect REST client, Cloud API client, cost accounting, mutation engine | Python 3.12, `uv`, pydantic |
| `tests` | Unit, contract, integration, e2e | pytest |

---

## Key Decisions

### ADR-001: Basic cluster for the spine; a separate Enterprise cluster only for the Cluster Linking session

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-12-03 |

**Context:** The DEFINE assumed (A-010) that a Basic cluster supports every selected feature. Research during this phase found that **Basic and Standard clusters cannot be the destination of a cluster link** — Confluent's docs state Basic and Standard may serve only as *sources*, and the destination must be Dedicated or Enterprise. Tableflow, by contrast, **is** supported on Basic. Cluster Linking is a COULD goal; Tableflow is a MUST.

**Choice:** Run the entire spine — all MUST and SHOULD goals — on a single **Basic** cluster. Provision a second **Enterprise** cluster as the cluster-link *destination* only within the M4 session, as a separately-targeted Terraform module (`-target=module.cluster_link`), and destroy it in the same session.

**Rationale:** Basic covers every MUST goal at the lowest cost, which protects the $25 ceiling for the sessions that matter. Enterprise bills $1.75–$2.25 per eCKU-hour and scales to zero when idle, so a 3-hour M4 session costs roughly $6–8 — affordable *once*, ruinous if left running. Dedicated is rejected because Confluent does not publish CKU rates and sells it as pre-provisioned capacity, which is incompatible with an ephemeral lab.

**Alternatives Rejected:**
1. **Enterprise for the whole spine** — would make every session cost $6+ before any Flink or Tableflow usage, cutting the session count from ~16 to ~5 and putting M3/M4 out of reach.
2. **Dedicated destination** — unpublished pricing, pre-provisioned capacity, and a provisioning time measured in tens of minutes; incompatible with `make up`/`make down`.
3. **Drop Cluster Linking** — defensible, but it was explicitly selected during Phase 0, and isolating it to one session makes it affordable rather than impossible.

**Consequences:**
- The cluster-link module must be independently targetable, so `make up` never provisions Enterprise by accident. This is the single most expensive failure mode in the design.
- M4 acceptance tests (AT-019, AT-020) run against a topology that does not exist in M1–M3, so they must be skip-marked rather than failing.
- `docs/COST.md` needs a distinct line item for the M4 session, with a different ceiling than the other sessions.

---

### ADR-002: Stream Governance Essentials by default; Advanced only for the session that studies Data Quality Rules

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-12-03 |
| **Amended** | 2026-12-04 (v1.1) — **mechanism replaced**, decision unchanged. The in-place package toggle is impossible |

**Context:** Two SHOULD goals depend on Stream Governance: a Data Quality Rule rejecting malformed records (AT-010), and Stream Lineage showing the full graph (AT-012 in DEFINE's criteria). There are exactly two packages, Essentials and Advanced. Data rules are **Advanced-only**. The lineage split is narrower than v1.0 claimed: **both** packages show the last **10 minutes** of lineage; Advanced adds *point-in-time* windows (pre-set, up to 24 hours) plus a custom 1-hour block reachable back 7 days, and lineage-graph search. Advanced is **not** 7 days of continuous lineage.

Two vendor constraints found by the `confluent` KB's fact-check gate govern the choice, and neither was known at v1.0:

1. **The upgrade is irreversible.** Confluent does not allow Advanced → Essentials. The only exit from the Advanced charge is **deleting the environment**.
2. **Rules never execute server-side.** CEL data rules are enforced **client-side in the serializer**. The docs state Flink SQL and ksqlDB *"don't support rules execution in either Confluent Platform or Confluent Cloud"*, and Cloud Connect *"doesn't support rules execution"*.

**Choice:** The long-lived lab environment is **always Essentials and never upgraded**. The M2 session that exercises Data Quality Rules provisions a **second, short-lived environment** at Advanced, created and destroyed with that session. `var.enable_advanced_governance` gates it by `count`; the package is never toggled in place on an environment that must survive.

AT-010 is produced through a **client using the Schema Registry serializer with rule enforcement on** — not through the Debezium connector, whose rule execution is unverified for the self-managed worker and documented as unsupported on Cloud Connect.

**Rationale:** Essentials satisfies the lineage goal for live demonstration — its 10-minute view is the same graph Advanced shows, and the lab is only ever up while a session runs. Only the DQ-rule goal genuinely requires Advanced. Advanced is documented as *"starting at $1/hour"* (indicative, not a quote) plus per-rule billing; one session of that is a rounding error, while carrying it across all 16 would exceed the trial's remaining headroom after cluster and Flink costs.

The separate-environment mechanism exists because the obvious design — one variable, raised then lowered — **cannot work**. Discovering that during M2 would have left the lab's only environment billing Advanced with no way back short of deleting it and rebuilding the whole footprint.

**Alternatives Rejected:**
1. **Advanced always** — simpler configuration, but the standing charge compounds across every session for a feature used in one.
2. **Essentials always, drop the DQ-rule goal** — loses the one capability that most clearly exceeds what the OSS plan's Apicurio could do, which was a stated reason for choosing Confluent.

**Consequences:**
- **The governance environment is disposable by construction.** `make down` must destroy it; a leaked Advanced environment bills until deleted and cannot be downgraded. This belongs in the teardown checklist alongside A-004.
- **AT-010 constrains the producer, not the pipeline.** The rejection must be demonstrated from a serializer-equipped client. A malformed row flowing in through CDC is **not** expected to be rejected by the rule — if the lab needs that path guarded, the guard is a Flink filter, not a governance rule.
- **The schema cap behaves differently per package.** Essentials does not hard-fail past 100 schemas; it **bills** (~$0.002/schema/hour, verified). Advanced returns HTTP 422 off an *effective* limit that defaults to 20,000. So the M2 growth to ~50 subjects is a cost line, not a wall — a softer constraint than v1.0 recorded.
- Portfolio screenshots of point-in-time lineage (up to 24 h, or a 1-hour block up to 7 days back) are only obtainable during the Advanced session. The ordinary 10-minute graph is available always.
- Most Stream Governance dollar figures are **unverified** — see `confluent/specs/cost-dimensions.yaml`, which records per-rate status. The credit guardrail must run on observed spend, not on these numbers.

---

### ADR-003: Changelog mode per medallion layer — append for bronze, upsert for silver and gold

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-12-03 |
| **Amended** | 2026-12-04 (v1.1) — mode shown to be **derived, not set**; residual Iceberg-semantics risk partly retired |

**Context:** DEFINE open question 1 and assumption A-005 asked whether Tableflow and Flink can express the mode each layer needs. The Flink side: `changelog.mode` is exactly `append`, `retract` or `upsert`; primary keys exist only as `NOT ENFORCED`; in `upsert` mode **the bucket key must equal the primary key**; and an inferred table defaults to `retract` for a Debezium envelope on an uncompacted topic, `upsert` for a compacted one.

The Tableflow side resolved differently than assumed. **There is no write-mode setting.** Tableflow's mode is *derived* from the topic's Kafka `cleanup.policy` combined with Flink's `changelog.mode` — the v1 API exposes `write_mode` only under `status`, read-only and deprecated, and the CLI has no flag. So the two columns below are not documentation of a mode; they **are** the mode. A `retract` table cannot be materialized by Tableflow at all.

**Choice:**

| Layer | `changelog.mode` | `cleanup.policy` | ⇒ Tableflow mode | Primary key | Rationale |
|---|---|---|---|---|---|
| `bronze.pg.*` | `append` | `delete` | **APPEND** | none | A CDC log is an immutable event stream; every `c`/`u`/`d` is a fact worth keeping |
| `silver.*` | `upsert` | `compact` | **UPSERT** | business key, `NOT ENFORCED` | One current row per entity, so the Iceberg table reads as a dimension rather than a log |
| `silver.scd2_*` | `append` | `delete` | **APPEND** | none | SCD2 history is append-only by definition — a closed interval is never rewritten |
| `gold.*` | `upsert` | `compact` | **UPSERT** | grain key, `NOT ENFORCED` | Aggregates are restated as new facts arrive |

**Two surfaces, two spellings.** `cleanup.policy` above is the **Kafka** property, where a combined value is the comma list `delete,compact`. The **Flink** option is `'kafka.cleanup-policy' = [delete | compact | delete-compact]` — hyphen, no comma. `delete,compact` inside Flink DDL is rejected. Build must not copy one spelling into the other surface.

**Rationale:** This mirrors the medallion's own semantics instead of imposing one mode everywhere. Bronze answers "what happened"; silver answers "what is true now"; gold answers "what is the current measure". Debezium's envelope on an uncompacted bronze topic naturally yields `retract`, so bronze is declared `append` explicitly over the unwrapped payload to keep the raw log intact — the unwrap SMT (`ExtractNewRecordState` with `drop.tombstones=false`) is configured on the connector, so deletes survive as tombstones rather than being erased.

**Alternatives Rejected:**
1. **Upsert everywhere** — would collapse bronze into a current-state table, destroying the replay and audit story that justified Tableflow-at-every-layer in the first place.
2. **Append everywhere** — silver and gold Iceberg tables would become logs requiring the reader to do last-write-wins, pushing modelling work onto every consumer.
3. **Let Flink infer the mode** — inference gives `retract` on bronze, which is correct-ish but implicit; for a teaching lab the mode belongs in the DDL where a reader can see it.

**Consequences:**
- `silver.scd2_*` diverges from the other silver models in mode, which is a teaching asset but must be documented or it reads as an inconsistency.
- The bucket-key-equals-primary-key rule constrains topic partitioning for silver and gold; partition counts cannot be chosen freely.
- Changing a mode later requires `ALTER TABLE`, and dropping a key from an upsert table needs a switch to `retract` first — so the keys in the manifest must be right the first time.
- **Write mode is a one-way door per topic.** It *"can't be changed while Tableflow is enabled"*; changing it means disabling Tableflow, editing config, and re-enabling — which **creates a new table**. Storage type and bucket are equally irreversible. The pair above must be right before the first materialization, not after.
- **Partition count is pinned, and raising it corrupts data.** An upsert Tableflow table's primary key is the composite `(message key, partition)`, so deduplication is partition-scoped: increasing partitions on a compacted topic **creates duplicate rows**. This sharpens the bucket-key constraint above from a tuning limit into a correctness one.
- **Upsert carries an extra recurring cost.** Tableflow's GB-processed dimension has an *index data processed* component that applies to upsert only and *"recurs and scales with the index size"* — so silver and gold cost more than bronze per byte, growing with key cardinality. Rates unverified.
- **Residual risk, partly retired:** Confluent *blog* posts (SECONDARY tier) describe merge-on-read with equality deletes, but the docs never name the mechanism and the Iceberg format version is unverified. The practical consequence stands either way: **a reader that cannot reconcile merge-on-read delete files returns wrong results silently rather than failing**. M3's external reader must be checked against this, and the format inspected live (`<table>.delete_files`) before silver/gold Iceberg semantics are relied on.
- **Compaction is not observable in a session.** On Basic the minimum `max.compaction.lag.ms` is 7 days, so the lab can demonstrate upsert *semantics* but never compaction actually occurring. The teaching material must not promise otherwise.

---

### ADR-004: SCD Type 2 as an explicit Flink streaming model, not dbt's `snapshot`

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-12-03 |
| **Amended** | 2026-12-04 (v1.1) — **`LEAD` refuted**; decision stands, mechanism now a blocking spike |

**Context:** DEFINE open question 3 — the sharpest unresolved modelling question — and assumption A-006. `dbt-confluent` provides `streaming_table`, `streaming_source` and `view` materializations. It does **not** provide dbt's `snapshot`, which is a batch construct built on `dbt_valid_from`/`dbt_valid_to` columns computed by comparing a target table against a source query.

**Choice:** Implement SCD2 as a `streaming_table` model whose SQL derives validity intervals from the CDC stream itself. Declare the model `append` mode (per ADR-003). Do not attempt `dbt snapshot`.

**Mechanism status: AT RISK — spike before building.** v1.0 specified `LEAD` over the Debezium source timestamp. The `confluent` KB establishes two documented reasons that **cannot work** on Confluent Cloud Flink:

1. OVER aggregation *"only supports CURRENT ROW as the upper boundary"* — so `LEAD` cannot look forward at all.
2. `ORDER BY` in an OVER window requires an **ascending time attribute**; the plain `__source_ts_ms` BIGINT column is not one.

The replacement route is `LAG` over `$rowtime` (the system time attribute), emitting a row's interval when its *successor* arrives — `LAG` is the direction Flink documents with a streaming example. **This route is untested.** Build must prove it with a throwaway statement (file 53a) before file 53 is written, and if it fails, SCD2 drops to COULD rather than blocking the MUST spine.

**Rationale:** A CDC stream already contains exactly what a snapshot has to reconstruct — ordered before/after images with timestamps. Deriving intervals from the stream is more direct than diffing a table against itself, and it is incremental by nature. Keeping it inside dbt preserves the single authoring surface chosen in Phase 0 while being honest that the *mechanism* is Flink's, not dbt's.

**Alternatives Rejected:**
1. **`dbt snapshot`** — not available in the adapter, and conceptually wrong: it polls a table where a stream is already ordered.
2. **SCD2 on the Iceberg side** — no engine in scope can perform it; Trino is explicitly out of scope until M3 and even then is read-only in this design.
3. **Drop SCD2 to COULD** — it is one of the clearest payoffs of having built the mutator, and the mutator is a MUST.

**Consequences:**
- The open interval's `valid_to` must be a sentinel (`TIMESTAMP '9999-12-31 00:00:00'`) rather than `NULL`, so the no-overlap test (AT-009) can compare intervals without null handling.
- **A custom watermark is required here, and is valid.** Cloud Flink already supplies a watermark on `$rowtime` — per partition, with a fixed **180 ms** out-of-orderness, surfaced as `SOURCE_WATERMARK()`. 180 ms is far tighter than a CDC path's real out-of-orderness, and the docs direct you to *"choose a custom watermark strategy"* when it is exceeded. The ordinary `WATERMARK FOR ts AS ts - INTERVAL '5' SECOND` form works; an earlier reading that Cloud Flink forbids hand-declared watermarks was wrong.
- Late-arriving CDC events can produce a temporarily overlapping interval before the watermark advances; AT-009 must assert *after* the watermark, and the test needs a settle window sized to the custom strategy, not to 180 ms.
- **Apparent watermark stalls in this lab will usually not be late data.** Progressive source-idleness detection is **on by default** (10 s rising to a 5 min ceiling, `sql.tables.scan.idle-timeout`). A low-traffic seeded topic hits it routinely, and it looks identical to a stuck pipeline. The runbook must name it.
- Correctness depends on the per-key ordering of the source stream. Postgres logical replication guarantees per-transaction ordering, which is sufficient here but worth stating.
- SCD2 is the **one layer of the four with no verified runnable implementation**. It is a SHOULD goal; the MUST spine (bronze/silver/gold to Iceberg) does not depend on it.

---

### ADR-005: Two-tier state — ephemeral Cloud, durable S3; re-seed rather than snapshot

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-12-03 |

**Context:** DEFINE open questions 4 and 9, assumptions A-004 and A-011. `make down` destroys topics, so every session starts empty; but Tableflow's bucket cannot be changed once a topic is enabled, so the S3 layout is a one-way decision.

**Choice:** Split Terraform into two independently-applied stacks:

- `infra/persistent/` — S3 bucket, bucket policy, IAM role for Tableflow, optional Glue catalog. Applied **once**, never destroyed by `make down`.
- `infra/ephemeral/` — environment, cluster, topics, service accounts, API keys, Schema Registry config, Flink pool and statements, Tableflow enablement. Created and destroyed per session.

Sessions re-seed from rcd-corp via `make seed` rather than restoring a topic snapshot. S3 prefix layout is fixed at `s3://{prefix}-streamhouse/{layer}/{topic}/` and documented as immutable.

**Rationale:** The bucket must outlive the cluster or Iceberg history is lost every session, defeating the point of a lakehouse. Re-seeding is chosen over snapshotting because rcd-corp is deterministic and already on disk — replaying ~50k rows at `demo` scale is minutes, whereas a snapshot/restore mechanism is bespoke machinery with its own failure modes. Separating the stacks also means a `terraform destroy` bug can never delete the Iceberg data.

**Alternatives Rejected:**
1. **One stack** — a single `destroy` would take the bucket with it, or `prevent_destroy` would block teardown and leave billable resources alive (the A-004 failure mode).
2. **Local topic snapshot and restore** — faster bootstrap, but bespoke tooling to build and verify, and it would mask whether the pipeline can actually rebuild from source.
3. **Confluent-managed storage** — removes the S3 decision entirely, but was rejected in Define: data would die with the footprint.

**Consequences:**
- Two `terraform apply` surfaces to understand, and the persistent stack needs `prevent_destroy` on the bucket.
- Bronze Iceberg tables accumulate duplicate history across re-seeds unless each session writes to a session-scoped prefix or the table is dropped first. **The runbook must choose one; this design specifies dropping and recreating the Tableflow-managed tables at seed time**, so AT-015's row-count reconciliation holds.
- Iceberg snapshot history does not span sessions, which weakens time-travel demonstrations to within-session only. Accepted.

---

### ADR-006: Hard credit guardrail, not discipline

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-12-03 |

**Context:** DEFINE open question 7 and assumption A-004. Credit exhaustion suspends the organization, and the most expensive resources (Flink statements, an Enterprise cluster) bill continuously whether or not anyone is watching.

**Choice:** Three layers of guard:

1. **A Confluent billing alert** at 60% and 85% of the $400 trial.
2. **`make down` as the default exit** — the `Makefile` prints a reminder with elapsed session cost on every `make` invocation, read from the Cloud billing API via `cflab.cloud.cost`.
3. **A watchdog** — `make up` writes a session deadline file; `cflab.cloud.cost` exposes a `--enforce` mode that a local cron or `systemd` timer invokes to run `terraform destroy` on the ephemeral stack once the session budget or a 4-hour wall clock is exceeded.

**Rationale:** The lab's whole cost model rests on teardown actually happening, and the one thing guaranteed to fail is a human remembering after a long session. A watchdog that destroys a *re-creatable* footprint is low-risk precisely because ADR-005 made the footprint disposable.

**Alternatives Rejected:**
1. **Billing alert only** — alerts arrive hours late and do not act.
2. **Discipline plus a runbook note** — the failure mode (forgetting once, overnight) costs more than the remaining trial.

**Consequences:**
- The watchdog can destroy a footprint mid-work if the budget is misconfigured; it must log loudly and write a recovery note naming `make up && make seed`.
- Requires a Cloud API key with billing read scope, which is a broader credential than the lab otherwise needs — kept in a separate `.env` entry and documented.

---

### ADR-007: Terraform state local by default, S3 backend as a one-line switch

| Attribute | Value |
|-----------|-------|
| **Status** | Accepted |
| **Date** | 2026-12-03 |

**Context:** DEFINE open question 5. The lab is meant to be self-contained and reproducible by a reviewer, but ephemeral state that is lost strands billable resources.

**Choice:** Local state by default for the **ephemeral** stack; **S3 backend with versioning** for the **persistent** stack, reusing the bucket it creates after a one-time bootstrap.

**Rationale:** Losing ephemeral state is recoverable — the resources are disposable and the Confluent CLI can list and delete orphans. Losing persistent state means losing the record of the bucket and IAM role that Iceberg data depends on, so that one deserves a versioned remote backend. A reviewer cloning the repo needs no remote state to run the lab.

**Alternatives Rejected:**
1. **Remote state for both** — adds a mandatory AWS dependency before a reviewer can start.
2. **Local for both** — a lost local state file orphans the bucket policy and IAM role, with no audit trail.

**Consequences:**
- A documented bootstrap ordering problem: the persistent stack's backend lives in the bucket the stack creates, so the first apply runs locally and then migrates. The runbook must spell this out.
- `.gitignore` must exclude `*.tfstate*` without exception, and the CI Terraform job must run `validate`/`plan` only, never `apply`.

---

## File Manifest

**M1 scope (MVP).** M2–M4 files are listed separately below. Agent names refer to `.claude/agents/`.

| # | File | Action | Purpose | Agent | Dependencies |
|---|------|--------|---------|-------|--------------|
| **Root** | | | | | |
| 1 | `pyproject.toml` | Create | uv workspace root; ruff, pytest, mypy config | @python-developer | None |
| 2 | `.gitignore` | Create | Exclude `*.tfstate*`, `.env`, `__pycache__` | (general) | None |
| 3 | `.dockerignore` | Create | Keep build contexts small | (general) | None |
| 4 | `.env.example` | Create | Confluent/AWS credential template, no secrets | (general) | None |
| 5 | `compose.yaml` | Create | Local plane: postgres, generator, connect, mutator | @shell-script-specialist | 4 |
| 6 | `Makefile` | Create | `up seed mutate down cost test` + cost reminder | @shell-script-specialist | 5, 23, 61 |
| 7 | `README.md` | Create | Portfolio front door; architecture summary, quickstart | @code-documenter | 73 |
| **infra/persistent (durable AWS)** | | | | | |
| 8 | `infra/persistent/providers.tf` | Create | AWS provider + backend block | @ci-cd-specialist | None |
| 9 | `infra/persistent/main.tf` | Create | Compose storage module | @aws-data-architect | 11 |
| 10 | `infra/persistent/variables.tf` | Create | `bucket_prefix`, `aws_region` | @ci-cd-specialist | None |
| 11 | `infra/persistent/outputs.tf` | Create | Bucket name, IAM role ARN for Tableflow | @aws-data-architect | 9 |
| 12 | `infra/modules/storage-aws/main.tf` | Create | S3 bucket (`prevent_destroy`), policy, IAM role for Tableflow | @aws-data-architect | None |
| 13 | `infra/modules/storage-aws/variables.tf` | Create | Bucket name, layer prefixes, Confluent principal | @aws-data-architect | None |
| 14 | `infra/modules/storage-aws/outputs.tf` | Create | Bucket ARN, role ARN | @aws-data-architect | 12 |
| **infra/ephemeral (metered Confluent)** | | | | | |
| 15 | `infra/ephemeral/providers.tf` | Create | `confluentinc/confluent` provider, version-pinned | @ci-cd-specialist | None |
| 16 | `infra/ephemeral/main.tf` | Create | Compose environment, cluster, flink, tableflow modules | @ci-cd-specialist | 19-31 |
| 17 | `infra/ephemeral/variables.tf` | Create | Region, `enable_advanced_governance`, `session_id`, topic list, session budget | @ci-cd-specialist | None |
| 18 | `infra/ephemeral/outputs.tf` | Create | Bootstrap endpoint, SR URL, API keys (sensitive) | @ci-cd-specialist | 16 |
| 19 | `infra/modules/environment/main.tf` | Create | `confluent_environment` (always ESSENTIALS) **+ a separate `count`-gated ADVANCED environment** (ADR-002) | @ci-cd-specialist | None |
| 20 | `infra/modules/environment/variables.tf` | Create | Name, `enable_advanced_governance` bool, `session_id`. **No in-place package variable** — the upgrade is irreversible | @ci-cd-specialist | None |
| 21 | `infra/modules/environment/outputs.tf` | Create | Environment ID, SR cluster ID | @ci-cd-specialist | 19 |
| 22 | `infra/modules/cluster/main.tf` | Create | Basic cluster, service accounts, **`confluent_kafka_acl` (NOT `confluent_role_binding`)**, API keys. Basic does not support RBAC for in-cluster resources | @ci-cd-specialist | None |
| 23 | `infra/modules/cluster/topics.tf` | Create | 16 bronze + silver + gold topics; compaction per ADR-003 | @streaming-engineer | 22 |
| 24 | `infra/modules/cluster/variables.tf` | Create | Cluster config, topic spec objects | @ci-cd-specialist | None |
| 25 | `infra/modules/cluster/outputs.tf` | Create | Cluster ID, bootstrap, key/secret | @ci-cd-specialist | 22 |
| 26 | `infra/modules/schema-registry/main.tf` | Create | Subject compatibility; DQ rules gated on Advanced. Registering a rule does not enforce it — enforcement is client-side in the serializer (ADR-002) | @data-contracts-engineer | None |
| 27 | `infra/modules/schema-registry/variables.tf` | Create | Subjects, compatibility level, rules toggle | @data-contracts-engineer | None |
| 28 | `infra/modules/flink/main.tf` | Create | Compute pool + `confluent_flink_statement` per dbt model | @streaming-engineer | None |
| 29 | `infra/modules/flink/variables.tf` | Create | Pool size (CFU), statement list | @streaming-engineer | None |
| 30 | `infra/modules/tableflow/main.tf` | Create | `confluent_provider_integration` + per-topic `confluent_tableflow_topic` with `byob_aws { bucket_name, provider_integration_id }`; `confluent_catalog_integration` for Glue (M3) | @lakehouse-architect | None |
| 31 | `infra/modules/tableflow/variables.tf` | Create | Topic list, bucket, customer role ARN, Tableflow API key. **No write-mode variable** — the mode is derived (ADR-003) | @lakehouse-architect | None |
| **platform/0-sources** | | | | | |
| 32 | `platform/0-sources/postgres/init/01_publication.sql` | Create | `CREATE PUBLICATION` over the 16 tables | (general) | None |
| 33 | `platform/0-sources/postgres/init/02_replica_identity.sql` | Create | `REPLICA IDENTITY FULL` so `before` images exist | (general) | 32 |
| 34 | `platform/0-sources/postgres/init/03_debezium_role.sql` | Create | Least-privilege replication role | (general) | None |
| 35 | `platform/0-sources/generator/Dockerfile` | Create | Installs `rcd-data` from the local path, unmodified | @python-developer | None |
| 36 | `platform/0-sources/generator/entrypoint.sh` | Create | `generate` once (guarded), then `stream` loop | @shell-script-specialist | 35 |
| 37 | `platform/0-sources/README.md` | Create | Why each CDC prerequisite exists | @code-documenter | 32-34 |
| **platform/1-connect** | | | | | |
| 38 | `platform/1-connect/Dockerfile` | Create | Connect worker + Debezium 3.x + Avro converter | @streaming-engineer | None |
| 39 | `platform/1-connect/connect-distributed.properties` | Create | SASL_SSL to Cloud, Cloud SR, internal topic config | @streaming-engineer | None |
| 40 | `platform/1-connect/register.sh` | Create | Idempotent `PUT` of every `pipelines/*/connector.json` | @shell-script-specialist | 44 |
| 41 | `platform/1-connect/README.md` | Create | Why self-managed rather than a managed connector | @code-documenter | 38-40 |
| **pipelines** | | | | | |
| 42 | `pipelines/README.md` | Create | No `dag.py` anywhere, and why (ADR in prose) | @code-documenter | None |
| 43 | `pipelines/cdc_postgres/pipeline.yml` | Create | Declarative spec: tables, topic prefix, keys | @streaming-engineer | None |
| 44 | `pipelines/cdc_postgres/connector.json` | Create | Debezium Postgres config, unwrap SMT, tombstones kept | @streaming-engineer | 43 |
| 45 | `pipelines/cdc_postgres/schema.yml` | Create | Column contract mirroring `rcd-corp/docs/sources/postgres.md` | @data-contracts-engineer | None |
| 46 | `pipelines/cdc_postgres/README.md` | Create | This pipeline's shape and failure modes | @code-documenter | 43-45 |
| **warehouse (dbt-confluent)** | | | | | |
| 47 | `warehouse/dbt_project.yml` | Create | Project config, model paths, layer materializations | @dbt-specialist | None |
| 48 | `warehouse/profiles.yml` | Create | `dbt-confluent` profile → Flink pool, env-var driven | @dbt-specialist | None |
| 49 | `warehouse/packages.yml` | Create | Pinned adapter and utility packages | @dbt-specialist | None |
| 50 | `warehouse/models/bronze/sources.yml` | Create | `streaming_source` declarations for 16 bronze topics | @dbt-specialist | 23 |
| 51 | `warehouse/models/silver/stg_pg__orders.sql` | Create | Upsert streaming table, PK `id` (ADR-003) | @streaming-engineer | 50 |
| 52 | `warehouse/models/silver/stg_pg__customers.sql` | Create | Upsert streaming table, PK `id` | @streaming-engineer | 50 |
| 53a | `warehouse/spikes/scd2_lag_probe.sql` | Create | **SPIKE, run first** — prove `LAG` over `$rowtime` plans and emits before file 53 is written (ADR-004) | @streaming-engineer | 50 |
| 53 | `warehouse/models/silver/scd2_customers.sql` | Create | Append SCD2, closed intervals from `LAG` (ADR-004). **Blocked on 53a** | @streaming-engineer | 52, 53a |
| 54 | `warehouse/models/gold/gold_sales__order_revenue.sql` | Create | Upsert aggregate, grain `(date, channel)` | @streaming-engineer | 51, 52 |
| 55 | `warehouse/models/schema.yml` | Create | dbt tests: not-null, unique, accepted values | @data-quality-analyst | 51-54 |
| 56 | `warehouse/tests/assert_scd2_no_overlap.sql` | Create | Singular test for AT-009 | @data-quality-analyst | 53 |
| 57 | `warehouse/README.md` | Create | Why dbt owns every transformation | @code-documenter | 47-56 |
| **services/mutator** | | | | | |
| 58 | `services/mutator/Dockerfile` | Create | Mutator runtime, installs `cflab` and `rcd-data` | @python-developer | 61 |
| 59 | `services/mutator/entrypoint.sh` | Create | Cycle loop with interval and dry-run flags | @shell-script-specialist | 58 |
| 60 | `services/mutator/README.md` | Create | Why insert-only sources make this mandatory | @code-documenter | 58, 59 |
| **libs/cflab** | | | | | |
| 61 | `libs/cflab/pyproject.toml` | Create | Installable package metadata | @python-developer | None |
| 62 | `libs/cflab/src/cflab/__init__.py` | Create | Package marker, version | @python-developer | 61 |
| 63 | `libs/cflab/src/cflab/config.py` | Create | Pydantic settings from env + `pipeline.yml` loader | @python-developer | 62 |
| 64 | `libs/cflab/src/cflab/contracts.py` | Create | Parse `schema.yml` and `rcd-corp` docs into comparable models | @data-contracts-engineer | 63 |
| 65 | `libs/cflab/src/cflab/connect/client.py` | Create | Kafka Connect REST: register, status, restart | @streaming-engineer | 63 |
| 66 | `libs/cflab/src/cflab/cloud/client.py` | Create | Confluent Cloud API: topics, Flink statements, Tableflow state | @streaming-engineer | 63 |
| 67 | `libs/cflab/src/cflab/cloud/cost.py` | Create | Billing API read, session accounting, `--enforce` watchdog (ADR-006) | @python-developer | 66 |
| 68 | `libs/cflab/src/cflab/mutate/lifecycles.py` | Create | Wraps `rcd_data.utils.state_machines` for forward transitions | @python-developer | 63 |
| 69 | `libs/cflab/src/cflab/mutate/runner.py` | Create | Selects live rows, applies `UPDATE`/`DELETE`, reports counts | @python-developer | 68 |
| **tests** | | | | | |
| 70 | `tests/conftest.py` | Create | Fixtures: config, Postgres, Cloud clients, skip markers | @test-generator | 63 |
| 71 | `tests/unit/test_pipeline_spec.py` | Create | `pipeline.yml` parsing and validation | @test-generator | 63 |
| 72 | `tests/unit/test_lifecycles.py` | Create | Forward transitions are legal and terminate | @test-generator | 68 |
| 73 | `tests/unit/test_cost_model.py` | Create | Session accounting and ceiling breach logic (AT-014) | @test-generator | 67 |
| 74 | `tests/contracts/test_schema_matches_rcd_docs.py` | Create | AT-011 — schema drift detection | @data-contracts-engineer | 64 |
| 75 | `tests/contracts/test_every_source_has_a_pipeline.py` | Create | `routing.py` → pipeline inventory completeness | @test-generator | 64 |
| 76 | `tests/contracts/test_no_orchestrator.py` | Create | AT-012 — zero `dag.py`, no Airflow dependency | @test-generator | None |
| 77 | `tests/contracts/test_rcd_corp_unmodified.py` | Create | AT-013 — `git status` clean in rcd-corp | @test-generator | None |
| 78 | `tests/integration/test_cdc_postgres.py` | Create | AT-004/005/006 — `c`, `u`, `d`, tombstone present | @test-generator | 65, 69 |
| 78a | `tests/integration/test_dq_rule_rejected.py` | Create | AT-010 — produces via an SR-serializer client (**not** the CDC path) against the Advanced env | @data-contracts-engineer | 26, 65 |
| 79 | `tests/integration/test_tableflow_lands_iceberg.py` | Create | AT-007/008 — 3 Iceberg tables in the S3 prefix | @lakehouse-architect | 66 |
| 80 | `tests/integration/test_terraform_idempotent.py` | Create | AT-002 — second `plan` is empty | @ci-cd-specialist | 16 |
| 81 | `tests/e2e/test_spine.py` | Create | mutate → CDC → bronze → silver → SCD2 → Iceberg | @test-generator | 78, 79 |
| **docs** | | | | | |
| 82 | `docs/ARCHITECTURE.md` | Create | This design in reader form, with the diagram | @code-documenter | None |
| 83 | `docs/RUNBOOK.md` | Create | Session lifecycle, generate-vs-CDC guard (AT-016), recovery | @project-docs-manager | None |
| 84 | `docs/COST.md` | Create | Per-feature projection, per-session actuals, M4 exception | @project-docs-manager | 67 |
| 85 | `docs/TEACHING.md` | Create | Narrative order; names what Tableflow does on your behalf | @code-documenter | 82 |
| 86 | `docs/decisions/001-basic-cluster-tier.md` | Create | ADR-001 extracted | @code-documenter | None |
| 87 | `docs/decisions/002-governance-package.md` | Create | ADR-002 extracted | @code-documenter | None |
| 88 | `docs/decisions/003-changelog-modes.md` | Create | ADR-003 extracted | @code-documenter | None |
| 89 | `docs/decisions/004-scd2-in-flink.md` | Create | ADR-004 extracted | @code-documenter | None |
| 90 | `docs/decisions/005-two-tier-state.md` | Create | ADR-005 extracted | @code-documenter | None |
| **CI** | | | | | |
| 91 | `.github/workflows/ci.yml` | Create | ruff, mypy, pytest unit + contracts (no cloud) | @ci-cd-specialist | 70-77 |
| 92 | `.github/workflows/terraform-validate.yml` | Create | `fmt -check`, `validate`, `plan` only — never `apply` | @ci-cd-specialist | 8-31 |

**Total Files (M1):** 94 (92 at v1.0, plus `53a` the SCD2 spike and `78a` the DQ-rule test)

### Deferred files (M2–M4)

| Milestone | Files | Agent |
|---|---|---|
| M2 | `platform/0-sources/sqlserver/init/{01,02,03}.sql`, `pipelines/cdc_sqlserver/{pipeline.yml,connector.json,schema.yml,README.md}`, `warehouse/models/silver/stg_mssql__*.sql`, `warehouse/models/gold/gold_cross__order_to_cash.sql`, DQ-rule definitions in module 26 | @sql-server-specialist, @streaming-engineer, @data-contracts-engineer |
| M3 | `infra/modules/materialized-table/`, `warehouse/models/gold/mv_*.sql`, `docs/CONFLUENT_VS_OSS.md`, optional Glue catalog in module 12 | @streaming-engineer, @code-documenter |
| M4 | `infra/modules/cluster-link/{main,variables,outputs}.tf`, `tests/integration/test_cluster_link.py`, `pipelines/cdc_mongodb/`, `pipelines/otel_signals/` | @ci-cd-specialist, @streaming-engineer |

**Projected total across all milestones:** ~125 files — above the DEFINE's ~85–95 estimate, because splitting Terraform into two stacks (ADR-005) and extracting ADRs added files the brainstorm had not anticipated.

---

## Agent Assignment Rationale

> Agents discovered by globbing `.claude/agents/**/*.md` — 73 found, 15 matched.

| Agent | Files Assigned | Why This Agent |
|-------|----------------|----------------|
| @streaming-engineer | 23, 28, 29, 38, 39, 43, 44, 51-54, 65, 66 | Its description names Flink, Kafka and CDC pipelines explicitly — the closest match to Debezium config, Flink SQL models and Confluent clients. The primary specialist for this build |
| @ci-cd-specialist | 8, 10, 15-22, 24, 25, 80, 91, 92 | Terraform and pipeline specialist. All Terraform scaffolding and both CI workflows |
| @python-developer | 1, 35, 58, 61-63, 67-69 | Package layout, pydantic settings, the mutation engine and cost accounting |
| @code-documenter | 7, 37, 41, 42, 46, 57, 60, 82, 85-90 | Every README and ADR extraction |
| @test-generator | 70-73, 75-78, 81 | pytest fixtures, unit and integration tests |
| @aws-data-architect | 9, 11-14 | S3 bucket, bucket policy and the IAM role Tableflow assumes |
| @lakehouse-architect | 30, 31, 79 | Iceberg semantics: Tableflow enablement, table mode, and asserting tables land |
| @dbt-specialist | 47-50 | dbt project scaffolding, profiles and source declarations |
| @data-contracts-engineer | 26, 27, 45, 64, 74 | Schema contracts, Schema Registry rules, drift detection |
| @data-quality-analyst | 55, 56 | dbt tests and the SCD2 no-overlap singular test |
| @shell-script-specialist | 5, 6, 36, 40, 59 | `compose.yaml`, `Makefile`, and all entrypoint/register shell |
| @project-docs-manager | 83, 84 | Runbook and cost ledger — recurring operational documents |
| @sql-server-specialist | M2 only | SQL Server CDC enablement (Agent + `sys.sp_cdc_enable_table`) |
| @medallion-architect | *(advisory)* | Consulted for layer responsibilities; owns no file |
| (general) | 2-4, 32-34 | `.gitignore`, `.dockerignore`, `.env.example` and three short DDL files need no specialist |

**Notable gap, now mitigated:** no agent covers Confluent Cloud specifically, and `@streaming-engineer` carries the largest share of the build on generic Kafka/Flink grounding. The `confluent` KB domain closes most of that distance (0.70 → 0.90), but it only helps if the agent is pointed at it: **every Confluent-touching task must name the relevant KB file in its brief**. `reference/oss-flink-divergences.md` is the one to hand `@streaming-engineer` first, because its existing Flink instincts are OSS instincts and will produce DDL that does not run.

---

## Code Patterns

> Adapted from the KB domains named above. As of v1.1 the Confluent-specific names, config keys and SQL clauses below are **verified against `.claude/kb/confluent/`** (provider `confluentinc/confluent` 2.96.0, `dbt-confluent` v0.6.0, docs read 2026-12-04). Anything still unproven is marked **SPIKE** inline. For the full enablement path, including the IAM trust cycle, read `confluent/patterns/terraform-confluent-provider.md` and `tableflow-to-iceberg.md` rather than relying on these excerpts.

### Pattern 1: Terraform module — ephemeral Confluent footprint

Follows `terraform/concepts/modules.md`: typed variables with `description` and `validation`, separate `variables.tf`, outputs for composition.

```hcl
# infra/modules/environment/variables.tf
variable "environment_name" {
  type        = string
  description = "Confluent Cloud environment name, e.g. streamhouse-lab"
}

# There is deliberately NO "package" variable for the long-lived environment.
# Advanced -> Essentials is not permitted by Confluent: the only exit from the
# Advanced charge is deleting the environment. A togglable variable would be a
# one-way switch disguised as a knob. See ADR-002.
variable "enable_advanced_governance" {
  type        = bool
  default     = false
  description = <<-EOT
    Provision a SECOND, short-lived environment at Stream Governance ADVANCED
    for the session that exercises Data Quality Rules. Destroyed with the
    session. The lab's main environment stays ESSENTIALS for its whole life.
  EOT
}

variable "session_id" {
  type        = string
  description = "Short unique token per session, used to name disposable resources."
}
```

```hcl
# infra/modules/environment/main.tf
# The lab environment: Essentials for life. Never upgraded in place.
resource "confluent_environment" "lab" {
  display_name = var.environment_name

  stream_governance {
    package = "ESSENTIALS"
  }
}

# The Advanced environment: exists only while the governance session does.
# A separate environment is the ONLY way to give back the Advanced charge.
resource "confluent_environment" "governance_session" {
  count        = var.enable_advanced_governance ? 1 : 0
  display_name = "${var.environment_name}-governance-${var.session_id}"

  stream_governance {
    package = "ADVANCED"
  }
}

output "environment_id" {
  value = confluent_environment.lab.id
}

output "governance_environment_id" {
  value = try(confluent_environment.governance_session[0].id, null)
}

output "schema_registry_id" {
  # confluent_schema_registry_cluster is a DATA SOURCE only; it is created with
  # the environment. depends_on is required when both are in the same apply.
  value = data.confluent_schema_registry_cluster.lab.id
}
```

```hcl
# infra/modules/cluster/topics.tf — compaction per ADR-003
locals {
  # Bronze: append-only CDC log. Uncompacted, bounded retention.
  bronze_topics = {
    for t in var.source_tables : "bronze.pg.${t}" => {
      partitions = 1
      config = {
        "cleanup.policy" = "delete"
        "retention.ms"   = "604800000" # 7 days
      }
    }
  }

  # Silver/Gold: upsert. Compacted, and bucket key must equal the primary key,
  # so partition count is pinned rather than tuned.
  upsert_topics = {
    for name, spec in var.upsert_table_specs : name => {
      partitions = spec.partitions
      config = {
        "cleanup.policy" = "compact"
        "min.cleanable.dirty.ratio" = "0.1"
      }
    }
  }
}

resource "confluent_kafka_topic" "all" {
  for_each = merge(local.bronze_topics, local.upsert_topics)

  kafka_cluster { id = var.cluster_id }
  topic_name       = each.key
  partitions_count = each.value.partitions
  rest_endpoint    = var.rest_endpoint
  config           = each.value.config

  credentials {
    key    = var.api_key
    secret = var.api_secret
  }
}
```

### Pattern 2: Debezium Postgres connector — producing to Confluent Cloud

Adapted from `streaming/patterns/cdc-patterns.md`. Three changes from the KB's MySQL example: the Postgres connector class and `pgoutput` plugin; Cloud Schema Registry with `USER_INFO` auth; and `drop.tombstones=false` retained because tombstones are a tested requirement (AT-006).

`ExtractNewRecordState` is what makes this topic materializable: Tableflow does **not** natively support a raw Debezium envelope, and an uncompacted envelope topic would default to `changelog.mode='retract'`, which Tableflow rejects outright. Unwrapping on the connector is one of the two documented routes (the other is `after.state.only=true`).

> **Trap if this ever moves to Confluent's *managed* Debezium connector:** the SMT alias `unwrap` is **reserved** there — *"the `unwrap` alias is reserved by the connector's internal configuration template, and reusing it causes a configuration validation error."* The alias below is valid for the **self-managed** worker this lab runs (ADR: self-managed Debezium), where SMT aliases are arbitrary. Rename it before any migration to the managed connector.

```json
{
  "name": "cdc-postgres-rcd",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "tasks.max": "1",

    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "${file:/secrets/postgres.properties:user}",
    "database.password": "${file:/secrets/postgres.properties:password}",
    "database.dbname": "rcd",
    "topic.prefix": "bronze.pg",

    "plugin.name": "pgoutput",
    "publication.name": "rcd_publication",
    "slot.name": "rcd_debezium",
    "snapshot.mode": "initial",
    "incremental.snapshot.enabled": "true",

    "table.include.list": "public.customers,public.products,public.employees,public.suppliers,public.stores,public.warehouses,public.orders,public.order_items,public.payments,public.invoices,public.campaigns,public.leads,public.tickets,public.shipments,public.purchase_orders,public.returns",

    "key.converter": "io.confluent.connect.avro.AvroConverter",
    "key.converter.schema.registry.url": "${env:SR_URL}",
    "key.converter.basic.auth.credentials.source": "USER_INFO",
    "key.converter.schema.registry.basic.auth.user.info": "${env:SR_API_KEY}:${env:SR_API_SECRET}",
    "value.converter": "io.confluent.connect.avro.AvroConverter",
    "value.converter.schema.registry.url": "${env:SR_URL}",
    "value.converter.basic.auth.credentials.source": "USER_INFO",
    "value.converter.schema.registry.basic.auth.user.info": "${env:SR_API_KEY}:${env:SR_API_SECRET}",

    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.drop.tombstones": "false",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "transforms.unwrap.add.fields": "op,source.ts_ms,source.lsn"
  }
}
```

### Pattern 2b: Tableflow enablement — the provider integration is not optional

The v1.0 manifest had this module take a bucket and an IAM role ARN. That is **not enough to enable Tableflow**: BYOS requires a *provider integration*, an environment-level object binding Confluent to your role, and `provider_integration_id` is a **required** argument of `byob_aws`. The creating resource is `confluent_provider_integration` (GA at 2.96.0).

```hcl
# infra/modules/tableflow/main.tf
resource "confluent_provider_integration" "tableflow" {
  display_name = "tableflow-${var.session_id}"
  environment { id = var.environment_id }
  aws { customer_role_arn = var.customer_role_arn }   # from the persistent tier
}

resource "confluent_tableflow_topic" "layer" {
  for_each = var.tableflow_topics

  environment   { id = var.environment_id }
  kafka_cluster { id = var.cluster_id }
  display_name  = each.key                            # the Kafka topic name

  byob_aws {
    bucket_name             = var.bucket_name
    provider_integration_id = confluent_provider_integration.tableflow.id
  }

  credentials {                                       # a TABLEFLOW key; a Flink key cannot reach these APIs
    key    = var.tableflow_api_key
    secret = var.tableflow_api_secret
  }
}
```

**There is a genuine circular dependency to break.** `confluent_provider_integration` *exports* `aws.iam_role_arn` and `aws.external_id` — exactly the values the AWS role's trust policy must name — while itself requiring `customer_role_arn` as input. Resolve it with `confluent_provider_integration_setup` / `_authorization`, or apply in two passes. This is why the IAM role sits in the **persistent** tier (ADR-005): the cycle is paid once, not every session.

Note the absences, both deliberate: **no write-mode argument** (derived — ADR-003) and **no Glue block here**. The catalog integration is a separate cluster-level resource, it is `confluent_catalog_integration` (**not** `confluent_tableflow_catalog_integration`, which does not exist), and it can only be added *after* a topic has materialized. M3 work.

### Pattern 3: dbt-confluent silver model — upsert streaming table

Adapted from `streaming/patterns/flink-sql-patterns.md`. The KB's `upsert-kafka` connector and explicit `CREATE TABLE ... WITH (...)` are **OSS Flink**; Confluent Cloud Flink maps topics to tables automatically, so the mode and key move into model config.

**The v1.0 config keys here were wrong and are corrected below.** `changelog_mode` and `bucket_key` have zero matches in the adapter source. `primary_key` is the dangerous one: it is not a model config, and the adapter's validator inspects only its own keys, so a foreign key is **silently dropped with no error** — the build succeeds and yields a table with no primary key, which then breaks upsert mode. The real forms are `with={'changelog.mode': ...}` (dot, nested) and `distributed_by={...}`; the primary key is a model-level **constraint in `schema.yml`**.

```sql
-- warehouse/models/silver/stg_pg__customers.sql
-- One current row per customer. ADR-003: upsert mode, PK = business key,
-- bucket key must equal the primary key (hence distributed_by on the same column).
{{ config(
    materialized    = 'streaming_table',
    with            = {'changelog.mode': 'upsert'},
    distributed_by  = {'columns': ['id'], 'buckets': 4},
    on_schema_drift = 'fail'
) }}

SELECT
    id,
    name,
    email,
    phone,
    cpf_or_cnpj,
    segment,
    country,
    state,
    city,
    signup_date,
    ltv_tier,
    preferred_channel,
    loyalty_points,
    `__op`                                   AS cdc_op,
    TO_TIMESTAMP_LTZ(`__source_ts_ms`, 3)    AS cdc_ts
FROM {{ source('bronze_pg', 'customers') }}
WHERE `__op` <> 'd'
```

The primary key lives in `schema.yml`, and **`expression: "NOT ENFORCED"` is mandatory** — the adapter emits the expression only when you supply one, and Flink's grammar has no bare `PRIMARY KEY (...)` form, so omitting it is a parse error rather than a warning:

```yaml
# warehouse/models/silver/schema.yml
models:
  - name: stg_pg__customers
    columns:
      - {name: id,    data_type: BIGINT}
      - {name: name,  data_type: STRING}
      - {name: email, data_type: STRING}
    constraints:
      - type: primary_key
        columns: [id]
        expression: "NOT ENFORCED"   # REQUIRED — omit it and Flink rejects the DDL
```

`contract: {enforced: true}` is **not** needed for `streaming_table` (its columns always come from yml). It *is* required for `materialized_table`.

### Pattern 4: SCD Type 2 derived from the CDC stream

ADR-004. **SPIKE — this is the one pattern in the document with no verified runnable form.** Build must prove it (file 53a) before writing file 53.

The v1.0 version of this pattern used `LEAD` and **cannot run on Confluent Cloud Flink** for two documented reasons: OVER aggregation *"only supports CURRENT ROW as the upper boundary"*, so no window function may look forward; and `ORDER BY` requires an ascending **time attribute**, which the plain `__source_ts_ms` BIGINT is not. Both would surface as plan-time errors.

`LAG` over `$rowtime` is the route Flink documents with a streaming example, and it inverts the shape: a version's interval is emitted when its **successor** arrives, so the table holds **closed intervals only**.

```sql
-- warehouse/models/silver/scd2_customers.sql
-- SPIKE: LAG direction is the documented one, but this exact statement is UNTESTED.
-- Append-only history. A closed interval is never rewritten, so this model
-- is 'append' while its sibling stg_pg__customers is 'upsert'. See ADR-003.
{{ config(
    materialized = 'streaming_table',
    with         = {'changelog.mode': 'append'}
) }}

-- Inline OVER clauses only: no QUALIFY (not Flink syntax) and no named
-- WINDOW clause, so nothing here depends on an unconfirmed construct.
-- The spike's job is to prove LAG over $rowtime plans at all.
SELECT *
FROM (
    SELECT
        id,
        LAG(name)       OVER (PARTITION BY id ORDER BY `$rowtime`) AS name,
        LAG(email)      OVER (PARTITION BY id ORDER BY `$rowtime`) AS email,
        LAG(segment)    OVER (PARTITION BY id ORDER BY `$rowtime`) AS segment,
        LAG(country)    OVER (PARTITION BY id ORDER BY `$rowtime`) AS country,
        LAG(ltv_tier)   OVER (PARTITION BY id ORDER BY `$rowtime`) AS ltv_tier,
        LAG(`$rowtime`) OVER (PARTITION BY id ORDER BY `$rowtime`) AS valid_from,
        `$rowtime`                                                 AS valid_to,
        LAG(`__op`)     OVER (PARTITION BY id ORDER BY `$rowtime`) AS prev_op
    FROM {{ source('bronze_pg', 'customers') }}
)
-- Drops the first event per key, which has no predecessor to close.
WHERE valid_from IS NOT NULL
```

**Consequence for AT-009, and it is not cosmetic.** There is no open interval and therefore **no `is_current` column**: the current version of a row lives in `stg_pg__customers`, the upsert silver table, and a full SCD2 view is the union of the two. AT-009 as written in the DEFINE asserts *"exactly one row per key is flagged current"*, which this shape cannot satisfy. The spike decides which way to go:

| If the spike shows… | Then |
|---|---|
| `LAG` works, closed-intervals accepted | Amend AT-009 to assert no-overlap over closed intervals + exactly one row per key in `stg_pg__customers`, and expose `is_deleted` as `prev_op = 'd'` in the model's `schema.yml`. **Requires an `/iterate` on the DEFINE.** |
| An open-interval form can be made to run | Keep AT-009 and the `TIMESTAMP '9999-12-31'` sentinel unchanged |
| Neither runs inside the session budget | SCD2 demotes to COULD; the MUST spine is unaffected |

The sentinel and `is_current` are therefore **deliberately absent above** rather than carried forward from v1.0, where they described a statement that would not have started.

```sql
-- warehouse/tests/assert_scd2_no_overlap.sql
-- AT-009. Must run after the watermark settles; see Error Handling.
-- Works unchanged on closed intervals: with no sentinel there are no NULL
-- valid_to values to special-case. Only the is_current half of AT-009 is at risk.
SELECT a.id, a.valid_from, a.valid_to
FROM {{ ref('scd2_customers') }} a
JOIN {{ ref('scd2_customers') }} b
  ON a.id = b.id
 AND a.valid_from <> b.valid_from
 AND a.valid_from < b.valid_to
 AND b.valid_from < a.valid_to
```

### Pattern 5: Mutation runner — making CDC meaningful

Imports rcd-corp's state machines rather than reimplementing transitions, per the DEFINE's A-008.

```python
# libs/cflab/src/cflab/mutate/runner.py
"""Walk live rows through realistic lifecycle transitions.

Sources are insert-only, so without this Debezium emits only `c` events and
Tableflow upsert mode, Flink changelog semantics and SCD2 are all dead code.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import psycopg

from cflab.config import MutatorSettings
from cflab.mutate.lifecycles import next_state


@dataclass(slots=True)
class CycleReport:
    """What one mutation cycle actually changed — asserted by AT-005/AT-006."""

    updated: dict[str, int] = field(default_factory=dict)
    deleted: dict[str, int] = field(default_factory=dict)

    @property
    def total(self) -> int:
        return sum(self.updated.values()) + sum(self.deleted.values())


def run_cycle(settings: MutatorSettings) -> CycleReport:
    report = CycleReport()

    with psycopg.connect(settings.dsn) as conn:
        for table, spec in settings.lifecycles.items():
            rows = _select_mutable(conn, table, spec, settings.batch_size)

            for row_id, current in rows:
                target = next_state(spec.machine, current)
                if target is None:
                    continue  # already terminal — nothing honest to do
                conn.execute(
                    f"UPDATE {table} SET {spec.status_column} = %s WHERE id = %s",
                    (target, row_id),
                )
                report.updated[table] = report.updated.get(table, 0) + 1

        # GDPR-erasure framing: exercises tombstones (AT-006).
        for table in settings.erasure_tables:
            deleted = conn.execute(
                f"DELETE FROM {table} WHERE id IN ("
                f"  SELECT id FROM {table} ORDER BY random() LIMIT %s"
                f") RETURNING id",
                (settings.erasure_batch_size,),
            ).fetchall()
            report.deleted[table] = len(deleted)

        conn.commit()

    return report
```

### Pattern 6: Contract test — schema drift against rcd-corp docs

AT-011. The lab's `schema.yml` is compared to the upstream markdown, so drift fails loudly instead of silently.

```python
# tests/contracts/test_schema_matches_rcd_docs.py
import pytest

from cflab.contracts import load_pipeline_schema, parse_rcd_source_doc

RCD_POSTGRES_DOC = "../rcd-corp/docs/sources/postgres.md"


@pytest.fixture(scope="module")
def upstream() -> dict[str, set[str]]:
    return parse_rcd_source_doc(RCD_POSTGRES_DOC)


def test_every_declared_table_exists_upstream(upstream):
    declared = load_pipeline_schema("pipelines/cdc_postgres/schema.yml")
    missing = set(declared) - set(upstream)
    assert not missing, f"Tables declared in the lab but absent upstream: {sorted(missing)}"


@pytest.mark.parametrize("table", sorted(load_pipeline_schema("pipelines/cdc_postgres/schema.yml")))
def test_columns_match_upstream(table, upstream):
    declared = load_pipeline_schema("pipelines/cdc_postgres/schema.yml")[table]
    expected = upstream[table]

    assert declared == expected, (
        f"Schema drift in {table}:\n"
        f"  only in lab:      {sorted(declared - expected)}\n"
        f"  only in rcd-corp: {sorted(expected - declared)}"
    )
```

### Pattern 7: Configuration structure

```yaml
# pipelines/cdc_postgres/pipeline.yml
name: cdc_postgres
source:
  kind: postgres
  publication: rcd_publication
  slot: rcd_debezium

# NOTE: the keys below are THIS LAB's own config vocabulary, not vendor keys.
# `cflab` translates them; nothing here is passed through verbatim. In particular
# `changelog_mode` becomes dbt's with={'changelog.mode': ...} (Pattern 3) and the
# Flink option is spelled 'kafka.cleanup-policy' with delete-compact, not a comma
# list. Do not copy these spellings into a dbt config or Flink DDL.
topics:
  prefix: bronze.pg
  changelog_mode: append        # ADR-003
  cleanup_policy: delete
  retention_ms: 604800000

tables:
  - name: customers
    primary_key: [id]
    pii_columns: [name, email, phone, cpf_or_cnpj, state, city]
    silver:
      changelog_mode: upsert
      scd2: true
  - name: orders
    primary_key: [id]
    silver:
      changelog_mode: upsert
      scd2: false
    quality_rules:
      - column: total
        rule: "total >= 0"      # AT-010; ADVANCED env + enforced in the SERIALIZER (ADR-002)

tableflow:
  enabled: true
  layers: [bronze, silver, gold]  # all three, per DEFINE
  storage: byos
  bucket_prefix: s3://${BUCKET}/
```

---

## Data Flow

```text
1. make up — Terraform applies the ephemeral stack
   │  environment (ESSENTIALS) → Basic cluster → topics → SR → Flink pool → Tableflow
   ▼
2. make seed — generator runs `rcd-data generate` once against Postgres
   │  16 tables populated; CDC prerequisites already applied at container init
   ▼
3. register.sh PUTs the Debezium connector to the local Connect worker
   │  initial snapshot → `c` events for every row, Avro schemas registered in Cloud SR
   ▼
4. Debezium streams WAL changes to bronze.pg.* topics (append, uncompacted)
   │  unwrap SMT keeps tombstones; op/ts_ms/lsn added as fields
   ▼
5. dbt-confluent run — models compiled to Flink statements on the compute pool
   │  bronze (streaming_source) → silver (upsert) + scd2_* (append) → gold (upsert)
   ▼
6. Tableflow materializes all three layers to Iceberg in S3
   │  ~5 min target freshness; auto-compaction and snapshot expiry are platform-owned
   ▼
7. make mutate — mutator walks live rows forward with UPDATE, plus erasure DELETEs
   │  Debezium now emits `u` and `d`; silver upserts, scd2 closes intervals
   ▼
8. Tests assert the spine: `u`/`d` present, 3 Iceberg tables, no SCD2 overlap
   ▼
9. make down — ephemeral stack destroyed; S3 Iceberg data and local Postgres survive
   │  cost.py records the session's actual spend into docs/COST.md
   ▼
10. Watchdog destroys the stack anyway if the budget or 4-hour clock is exceeded (ADR-006)
```

---

## Integration Points

| External System | Integration Type | Authentication |
|-----------------|-----------------|----------------|
| Confluent Cloud — Kafka | Kafka protocol (producer from Connect worker) | SASL_SSL, cluster API key/secret |
| Confluent Cloud — Schema Registry | REST | Basic auth, SR API key/secret (`USER_INFO`) |
| Confluent Cloud — Management API | REST (Terraform provider + `cflab.cloud.client`) | Cloud API key/secret |
| Confluent Cloud — Billing API | REST (`cflab.cloud.cost`) | Cloud API key with billing read scope — broader than the rest; isolated in `.env` |
| Confluent Cloud — Flink | SQL statements via Terraform and `dbt-confluent` | Flink API key, bound to the compute pool |
| Tableflow → AWS S3 | S3 API, assumed role | IAM role trust policy naming the Confluent principal |
| Iceberg REST Catalog | REST (external readers, M3) | Tableflow-issued catalog credentials |
| AWS — S3, IAM, Glue (M3) | Terraform AWS provider | AWS credentials or SSO profile |
| `rcd-corp` | Local pip install from path; docs read by contract tests | None — filesystem, read-only |
| Postgres | `psycopg` (mutator), logical replication (Debezium) | Separate least-privilege users per role |

---

## Testing Strategy

Every DEFINE acceptance test maps to at least one test file. Cloud-dependent tests are skip-marked so CI stays free.

| Test Type | Scope | Files | Tools | Coverage Goal |
|-----------|-------|-------|-------|---------------|
| Unit | Config parsing, lifecycle transitions, cost model | `tests/unit/test_{pipeline_spec,lifecycles,cost_model}.py` | pytest | 80% of `libs/cflab` |
| Contract | Schema drift, pipeline inventory, no orchestrator, rcd-corp untouched | `tests/contracts/*.py` | pytest, filesystem + `git` | 100% of invariants |
| Integration | CDC event types, Tableflow landing, Terraform idempotency | `tests/integration/*.py` | pytest + Cloud clients | Key paths |
| E2E | mutate → CDC → bronze → silver → SCD2 → Iceberg | `tests/e2e/test_spine.py` | pytest, live stack | Happy path |
| dbt tests | Not-null, unique, accepted values, SCD2 no-overlap | `warehouse/models/schema.yml`, `warehouse/tests/` | dbt-confluent + Flink **snapshot queries** (`SET 'sql.snapshot.mode' = 'now'`) | All silver + gold models |

### Acceptance test coverage map

| DEFINE AT | Covered by | Notes |
|---|---|---|
| AT-001 provisioning | `test_terraform_idempotent.py` (apply fixture) | Requires cloud; skip-marked |
| AT-002 idempotent re-apply | `test_terraform_idempotent.py` | Second `plan` must be empty |
| AT-003 full teardown | `test_terraform_idempotent.py::test_destroy_leaves_nothing` | Lists environment post-destroy |
| AT-004 CDC happy path | `test_cdc_postgres.py::test_all_16_topics_and_subjects` | |
| AT-005 `u` events | `test_cdc_postgres.py::test_update_emits_before_and_after` | Runs `run_cycle` then polls |
| AT-006 `d` events + tombstone | `test_cdc_postgres.py::test_delete_emits_tombstone` | Depends on `drop.tombstones=false` |
| AT-007 three Iceberg tables | `test_tableflow_lands_iceberg.py` | Polls the catalog up to the freshness window |
| AT-008 S3 target | `test_tableflow_lands_iceberg.py::test_files_under_bucket_prefix` | Asserts BYOS, not managed storage |
| AT-009 SCD2 integrity | `warehouse/tests/assert_scd2_no_overlap.sql` | Needs a settle window — see Error Handling |
| AT-010 DQ rule rejection | `test_dq_rule_rejected.py::test_serializer_rejects_negative_total` | **M2**; Advanced environment (ADR-002). **Must produce through an SR-serializer client, not the CDC connector** — rules execute client-side, and Cloud Connect does not run them |
| AT-011 schema drift | `test_schema_matches_rcd_docs.py` | Pure filesystem; runs in CI |
| AT-012 no orchestrator | `test_no_orchestrator.py` | Pure filesystem; runs in CI |
| AT-013 rcd-corp untouched | `test_rcd_corp_unmodified.py` | `git status --porcelain` must be empty |
| AT-014 credit ceiling | `test_cost_model.py` | Logic unit-tested; live check is the watchdog |
| AT-015 re-seed | `test_spine.py::test_row_counts_reconcile` | Depends on ADR-005's drop-and-recreate |
| AT-016 generate during CDC | `test_spine.py::test_generate_guard_blocks` | Asserts the guard, not the corruption |
| AT-017 MV freshness | **M3** — deferred, skip-marked | |
| AT-018 cross-system join | **M2** — deferred, skip-marked | |
| AT-019/020 Cluster Linking | **M4** — deferred, skip-marked | Topology absent in M1-M3 (ADR-001) |

---

## Error Handling

| Error Type | Handling Strategy | Retry? |
|------------|-------------------|--------|
| Connect worker cannot reach Cloud (bad API key, network) | Fail fast at `register.sh` with the REST error body; do not loop silently | No — credential error |
| Debezium replication slot already exists | Reuse it; log the LSN. A stale slot from a crashed session is the normal case | No |
| Replication slot grows unbounded after teardown | **Known hazard:** destroying the Cloud side leaves the local slot accumulating WAL. `make down` must drop the slot; the runbook documents manual recovery | No |
| `rcd-data generate` run while CDC active | Guard in `entrypoint.sh`: refuse if the publication exists and the slot is active (AT-016). `DROP`+recreate would corrupt offsets | No — operator error |
| Flink statement fails (syntax, schema mismatch) | Surface the statement's exception via `cflab.cloud.client`; do not auto-resubmit, which fights Flink's own recovery | No |
| Flink statement stops on a transient fault | Leave it to Flink's restart strategy — the Phase 0 lesson about not re-submitting from an orchestrator | Platform-managed |
| Schema Registry incompatible change | Blocked on write by compatibility level; the contract test should have caught it first | No |
| DQ rule rejects a record | Expected behaviour (AT-010); the producer receives the violation. Do not route to a DLQ in M1 — a quiet DLQ would hide the lesson | No |
| Tableflow materialization lagging | Poll up to 2× the ~5-minute freshness target before failing; distinguish "lagging" from "broken" | Yes — bounded poll |
| SCD2 overlap detected before watermark settles | Test waits a settle window (2× the watermark delay) before asserting; a persistent overlap is a real failure | Yes — once |
| `terraform destroy` partial failure | Watchdog retries once, then writes an orphan report listing resource IDs for the Confluent CLI to clean up. **This is the A-004 money-losing path** — it must be loud | Yes — once, then alert |
| Credit ceiling exceeded mid-session | Watchdog destroys the ephemeral stack and writes a recovery note naming `make up && make seed` | No |
| S3 access denied from Tableflow | Fail at `terraform apply` time by validating the trust policy, not at first materialization | No |

---

## Configuration

| Config Key | Type | Default | Description |
|------------|------|---------|-------------|
| `CONFLUENT_CLOUD_API_KEY` / `_SECRET` | string | — | Management API; used by Terraform |
| `CONFLUENT_BILLING_API_KEY` / `_SECRET` | string | — | Billing read only; isolated per ADR-006 |
| `AWS_REGION` | string | `us-east-1` | Must match the Confluent cloud region for Tableflow |
| `BUCKET_PREFIX` | string | — | S3 bucket name prefix; **immutable once Tableflow is enabled** |
| `enable_advanced_governance` | bool | `false` | Provisions a **separate** disposable ADVANCED environment. The main environment is never upgraded — the change is irreversible (ADR-002) |
| `cluster_type` | string | `BASIC` | `BASIC` for the spine; Enterprise only in the M4 link module (ADR-001) |
| `flink_pool_cfu` | int | `5` | Compute pool max CFU; the dominant cost driver |
| `session_budget_usd` | float | `25.0` | Watchdog ceiling (ADR-006) |
| `session_max_hours` | float | `4.0` | Wall-clock watchdog, independent of spend |
| `rcd_profile` | string | `demo` | `demo` (~50k rows) or `standard` (~2M); `loadtest` forbidden |
| `mutator_interval_seconds` | int | `60` | Cycle cadence |
| `mutator_batch_size` | int | `50` | Rows updated per table per cycle |
| `mutator_erasure_batch_size` | int | `2` | Deletes per cycle — small, because deletes are irreversible |
| `mutator_dry_run` | bool | `false` | Report intended mutations without writing |

---

## Security Considerations

- **No secrets in the repository.** `.env.example` carries key *names* only; `.gitignore` excludes `.env` and `*.tfstate*` without exception. Terraform outputs containing keys are marked `sensitive`.
- **Separate credentials per role.** Distinct service accounts for the Connect worker (write to bronze only), Flink (read bronze, write silver/gold) and Terraform (management). The billing key is isolated because it is the broadest.
- **Least-privilege Postgres users.** The Debezium role has `REPLICATION` and `SELECT` only; the mutator has `UPDATE`/`DELETE` on its target tables and no replication rights.
- **`REPLICA IDENTITY FULL` is a deliberate trade-off.** It is required for `before` images (AT-005) but puts full row contents — including the PII columns in `customers` — into the WAL and therefore into Kafka. Acceptable here only because all PII is synthetic Faker output; a real deployment would need column filtering or masking.
- **IAM trust policy scoped narrowly.** The Tableflow role trusts only the Confluent principal and grants write to the specific bucket prefix, not the account.
- **Terraform state contains secrets.** API keys appear in plaintext in state, which is why ADR-007 puts the persistent stack on a versioned S3 backend and why local state files are never committed.
- **CI never holds cloud credentials.** The Terraform workflow runs `fmt`/`validate`/`plan` only; `apply` is local. Cloud-dependent tests are skip-marked so CI needs no keys.
- **Public networking.** Basic clusters use public endpoints with SASL_SSL. Private networking is out of scope and would force a cluster-tier change.

---

## Observability

| Aspect | Implementation |
|--------|----------------|
| Logging | Structured JSON from `cflab` via `structlog`; Connect worker logs to stdout for `docker compose logs` |
| Connector health | `cflab.connect.client` polls the Connect REST `/status` endpoint; surfaced by `make status` |
| Flink statement health | `cflab.cloud.client` reads statement phase and exceptions; no auto-restart (deliberate — see Error Handling) |
| Consumer lag / throughput | Confluent Cloud metrics in the console. **No self-hosted Prometheus** — the OSS plan's alerting layer is replaced by the platform's own, and that substitution is the point |
| Tableflow freshness | Snapshot commit timestamp vs latest record timestamp, polled by `test_tableflow_lands_iceberg.py` and `make status` |
| Lineage | Stream Lineage — last 10 minutes on **both** packages; Advanced adds point-in-time windows (to 24 h, or a 1-hour block up to 7 days back) and graph search |
| Cost | `cflab.cloud.cost` reads the billing API; `make cost` prints session spend; appended to `docs/COST.md` per session |
| Session audit | `make up` writes a session record (start time, budget, package, cluster type); `make down` closes it with actual spend |

---

## Pipeline Architecture

### DAG Diagram

There is no DAG. The pipeline is declarative and continuous — this is the control-plane/data-plane separation inherited from Phase 0, in its strongest form.

```text
             ┌──── ALWAYS-ON DATA PLANE (no orchestrator) ─────────────────┐
             │                                                              │
 Postgres ───┼─▶ Debezium ──▶ bronze.pg.*  ──▶ Flink ──▶ silver.*  ─────┐  │
 (+mutator)  │   (Connect)     append            (dbt)     upsert        │  │
             │                      │                       │            │  │
             │                      │                       ├─▶ scd2_*   │  │
             │                      │                       │   append   │  │
             │                      │                       ▼            ▼  │
             │                      │                    Flink ──▶ gold.*   │
             │                      │                     (dbt)    upsert   │
             └──────────────────────┼───────────────────────┼─────────┼─────┘
                                    ▼                       ▼         ▼
                            ┌───────────────────────────────────────────┐
                            │   TABLEFLOW (per-topic, platform-owned)   │
                            │   compaction + snapshot expiry included   │
                            └─────────────────┬─────────────────────────┘
                                              ▼
                              Iceberg: bronze / silver / gold  in S3

 ONE-SHOT, OPERATOR-TRIGGERED (not scheduled):
   make up ──▶ terraform apply     make seed ──▶ generate + register
   make mutate ──▶ mutation cycle  make down ──▶ terraform destroy
```

### Partition Strategy

| Table | Partition Key | Granularity | Rationale |
|-------|-------------|-------------|-----------|
| `bronze.pg.*` (Kafka) | Debezium message key = source PK | 1 partition at `demo` scale | Ordering per key is what SCD2 correctness depends on; one partition removes cross-partition ordering risk entirely at this volume |
| `silver.*`, `gold.*` (Kafka) | Business/grain key | Pinned — **bucket key must equal primary key** in upsert mode (ADR-003) | Not a tuning choice; a constraint of upsert mode |
| Iceberg `bronze_pg_orders` | `date` | Daily | rcd-corp already supplies `date` as a partition-friendly key |
| Iceberg `silver_customers` | unpartitioned | — | Small dimension; partitioning would create small files Tableflow then has to compact |
| Iceberg `gold_*` | `date` | Daily | Matches the aggregate grain and typical BI filter |

### Incremental Strategy

| Model | Strategy | Key Column | Lookback |
|-------|----------|------------|----------|
| `bronze.pg.*` | Continuous append (streaming source) | — | None — the stream is the increment |
| `stg_pg__*` | `streaming_table`, upsert | source PK (`id`) | None — last write wins per key |
| `scd2_*` | `streaming_table`, append with `LEAD` intervals | `(id, valid_from)` | Watermark-bounded (see below) |
| `gold_*` | `streaming_table`, upsert on grain | `(date, channel)` | None — restated as facts arrive |

Nothing is `full_refresh` by design: a full refresh in a streaming lab means replaying from the earliest offset, which is `make seed`'s job, not a model's.

### Schema Evolution Plan

| Change Type | Handling | Rollback |
|-------------|----------|----------|
| New column upstream | Avro `BACKWARD` compatibility accepts it; contract test fails until `schema.yml` is updated — intentional friction so drift is noticed | Revert `schema.yml` |
| Type widening | Permitted under `BACKWARD` (e.g. `int` → `long`); Flink statement needs re-submission to see the new field | Revert the schema version in SR |
| Column removal | Breaks `BACKWARD`; requires a compatibility exception, a deprecation note in `schema.yml`, then removal | Re-register the prior schema version |
| Flink statement change | Re-submit the altered statement. **Changing `changelog.mode` requires `ALTER TABLE`; dropping a key from an upsert table keeps the key and renames the constraint to `PRIMARY` unless you switch to `retract` first** (back-quote `PRIMARY` — it is reserved) | `ALTER TABLE` back |
| Iceberg schema | Tableflow propagates topic schema changes; Iceberg handles additive evolution natively | Iceberg schema rollback via snapshot |

### Data Quality Gates

| Gate | Tool | Threshold | Action on Failure |
|------|------|-----------|-------------------|
| Null PK in silver/gold | dbt test (`not_null`) | 0 nulls | Block — model is wrong |
| Uniqueness of silver PK | dbt test (`unique`) | 0 duplicates | Block |
| Accepted values (`channel`, `currency`, `segment`) | dbt test (`accepted_values`) | 0 violations | Block |
| SCD2 interval overlap | `assert_scd2_no_overlap.sql` | 0 overlaps after settle window | Block (AT-009) |
| `orders.total >= 0` on write | Schema Registry **Data Quality Rule**, enforced in the serializer | 100% rejection from serializer-equipped producers | Reject at produce (AT-010) — **M2, Advanced env**. Does **not** guard the CDC path |
| Schema drift vs rcd-corp | Contract test | Exact column-set match | Block CI (AT-011) |
| Bronze↔source row reconciliation | `test_spine.py` | Within the freshness window | Alert, then block if persistent |
| Tableflow freshness | `make status` poll | < 2× the ~5-min target | Alert — distinguishes lag from breakage |

---

## Open Items for Build

Resolved from the DEFINE's nine open questions: **1 → ADR-003**, **3 → ADR-004**, **4 and 9 → ADR-005**, **5 → ADR-007**, **7 → ADR-006**.

**Closed at v1.1 by the `confluent` KB domain** (the v1.0 recommendation, now executed):

| Was | Outcome |
|---|---|
| ~~1. How Tableflow renders an upsert topic as Iceberg~~ | **Partly closed.** Merge-on-read with equality deletes, but on SECONDARY (blog) evidence only — the docs never name the mechanism and the Iceberg format version is unverified. Carried forward as item 3 below, downgraded |
| ~~2. Exact Terraform provider resource and attribute names~~ | **Closed.** Pinned to `confluentinc/confluent` 2.96.0. Corrections applied: `confluent_catalog_integration` (not `*_tableflow_catalog_*`), `confluent_provider_integration` added, `confluent_kafka_acl` in place of `confluent_role_binding` on Basic |
| ~~5. Commission the `confluent` KB domain~~ | **Closed.** 12 files, registered as the 33rd KB domain. Its fact-check gate refuted 7 claims this design relied on; all are corrected in v1.1 |

Remaining, in severity order:

| # | Item | Why it is still open | Severity |
|---|---|---|---|
| 1 | **SCD2 has no verified runnable implementation.** `LEAD` is documented as unable to run; `LAG` over `$rowtime` is the documented direction but untested, and it yields closed intervals only, which conflicts with AT-009's `is_current` clause | The KB resolved what *fails* without establishing what *works*. ADR-004 carries the decision tree | **High** — spike (file 53a) before file 53; may require an `/iterate` on the DEFINE's AT-009 |
| 2 | **Most dollar rates are unverified.** All Kafka Basic rates, all three Tableflow rates and the per-rule governance rate are documented as dimensions with no published figure on the pages fetched | Confluent publishes units, not always prices. `confluent/specs/cost-dimensions.yaml` records per-rate status rather than interpolating | **High** — the $25 guardrail must key off **observed spend plus hard ceilings**, never a predicted rate card. Two specific leaks: a forgotten **background** Flink statement has no documented idle-stop and bills continuously; BYOS S3 cost lands on AWS, invisible to any Confluent-side watchdog |
| 3 | Iceberg delete-file mechanism and format version | SECONDARY-tier only (see above). Practical consequence stands regardless: a reader that cannot reconcile merge-on-read deletes returns **wrong results silently** | Medium — inspect `<table>.delete_files` live before M3's external reader |
| 4 | **Tableflow orphan-file removal is unverified** | Docs mention it only as a Glue optimizer you must *not* enable. Compaction and snapshot expiry **are** confirmed platform-owned; the third is not | Medium — the DEFINE's out-of-scope list overclaims this; corrected there at v1.1 |
| 5 | Rule execution on a **self-managed** Connect worker | The documented restriction names Connect *on Confluent Cloud*. This lab runs a self-managed worker, so its behaviour is genuinely unknown — which is why AT-010 is routed through a serializer client instead | Medium — bounded by the AT-010 design decision |
| 6 | Iceberg REST Catalog vs AWS Glue (DEFINE Q2) | Viable either way; binds only at M3. Note the built-in REST Catalog does **not** vend credentials for BYOS buckets, so an external reader needs its own bucket access | Low — defer to M3 |
| 7 | Cluster Linking topology and direction (DEFINE Q6) | ADR-001 fixed the *tier* and isolated the cost; direction and region are M4 detail | Low — defer to M4 |
| 8 | ForceNew behaviour of several `confluent_kafka_cluster` arguments | `cloud`, `region`, `availability` and tier are *assumed* replacement-forcing; not read from the provider schema | Low — the ephemeral tier is destroyed anyway |

**Recommendation for Build:** start with the two High items. File 53a is a ~20-minute spike that decides whether a SHOULD goal survives; the cost guardrail decides whether the lab survives 16 sessions. Neither blocks the MUST spine, so Build can proceed in parallel — but do not let the SCD2 model be written before 53a returns, and do not ship a cost model that reads rates from this document.

---

## Revision History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-12-03 | design-agent | Initial version from `DEFINE_CONFLUENT_STREAMHOUSE_LAB.md`. Seven ADRs. Two DEFINE assumptions corrected by research: **A-010 partially false** — Tableflow runs on Basic, but Cluster Linking requires an Enterprise/Dedicated destination (ADR-001); and Data Quality Rules require Stream Governance Advanced, not Essentials (ADR-002). Five of nine DEFINE open questions resolved; 92 M1 files manifested across 15 agents |
| 1.1 | 2026-12-04 | iterate-agent | **Corrections from the `confluent` KB domain's independent fact-check gate** (v1.0's own Open Item 5, now executed). Classified *modifying* — no change to problem, users, scope or approach; no downstream code or board exists, so no cascade was required. Seven refuted claims applied, three of them ship-blockers: **(a) ADR-002's mechanism was impossible** — Advanced → Essentials is not permitted, so the governance session moves to its own disposable environment; **(b) the dbt config keys in Pattern 3 did not exist** — `changelog_mode`/`bucket_key`/`primary_key` replaced with `with={'changelog.mode'}`, `distributed_by` and a `schema.yml` constraint carrying the mandatory `expression: "NOT ENFORCED"`; **(c) ADR-004's `LEAD` cannot run** on Cloud Flink, so SCD2 is re-specified around `LAG` over `$rowtime` and marked SPIKE with a new blocking file 53a. Also: `confluent_kafka_acl` replaces `confluent_role_binding` on Basic (tier limitation); `confluent_provider_integration` added as new Pattern 2b, since BYOS cannot be enabled without it; Tableflow write mode documented as **derived**, not settable, with the Kafka-vs-Flink `cleanup.policy` spelling trap; data rules shown to execute **client-side in the serializer**, which redirects AT-010 away from the CDC path and adds file 78a; ADR-002's lineage-window claim corrected (both packages show 10 minutes); “bounded mode” replaced with snapshot queries; and a correction of my own v1.0 reading that Cloud Flink forbids hand-declared watermarks — **it does not**, and at 180 ms this lab needs one. Open Items reworked: v1.0 items 1, 2 and 5 closed; SCD2 and unverified rates promoted to the two High items. 92 → 94 M1 files |

---

## Next Step

**Ready for:** `/build .claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md`
