---
id: S08
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Build the silver and gold medallion layers as dbt-confluent streaming tables"
status: backlog
depends_on: [S03, S06]
agent: dbt-specialist
files: [warehouse/dbt_project.yml, warehouse/models/bronze/sources.yml, warehouse/models/silver/stg_pg__orders.sql, warehouse/models/silver/stg_pg__customers.sql, warehouse/models/gold/gold_sales__order_revenue.sql, warehouse/models/schema.yml]
updated: 2026-12-04
---

## Description

Declares the medallion in dbt: bronze topics as `streaming_source`, two silver upsert tables and
one gold aggregate, with dbt tests over all of them. This is where the v1.0 design's wrong
adapter config keys would have silently produced keyless tables, so the config forms here are
the whole point of the story. Prerequisite for S09 (SCD2 reads silver) and S10's E2E spine.

## Actual Plan

1. `warehouse/packages.yml` — pin `dbt-confluent==0.6.0` (dbt Core 1.12.x).
   Install with `pip install dbt-confluent`; **never upgrade `dbt-core` separately**
   (`.claude/kb/confluent/patterns/dbt-confluent-models.md:7-8`).
2. `warehouse/profiles.yml` — `dbt-confluent` profile pointing at the S03 Flink compute pool,
   every field from an env var, no literals. `dbt_project.yml` — model paths and per-layer
   default materializations.
3. `warehouse/models/bronze/sources.yml` — `streaming_source` declarations for the 16 bronze
   topics. Names must match S03's topic names exactly.
4. `warehouse/models/silver/stg_pg__customers.sql` and `stg_pg__orders.sql` — copy DESIGN
   Pattern 3. **The config keys are the load-bearing part**:
   ```
   {{ config(materialized='streaming_table',
             with={'changelog.mode': 'upsert'},
             distributed_by={'columns': ['id'], 'buckets': 4},
             on_schema_drift='fail') }}
   ```
   Do **not** write `changelog_mode`, `bucket_key` or `primary_key` as model configs. The first
   two have zero matches in the adapter source; `primary_key` is **silently dropped with no
   error**, yielding a table with no primary key that then breaks upsert mode
   (`.claude/kb/confluent/patterns/dbt-confluent-models.md:28-38`).
5. `warehouse/models/silver/schema.yml` — the primary key is a **model-level constraint**, and
   `expression: "NOT ENFORCED"` **must be supplied by hand**; the adapter emits the expression
   only when given one, and Flink has no bare `PRIMARY KEY (...)` form, so omitting it is a parse
   error (`dbt-confluent-models.md:55-67`):
   ```
   constraints:
     - type: primary_key
       columns: [id]
       expression: "NOT ENFORCED"
   ```
   `constraints.primary_key.columns` **must equal** `distributed_by.columns` — in upsert mode the
   bucket key must equal the primary key (`dbt-confluent-models.md:89`). Do **not** add
   `contract: {enforced: true}`: unnecessary for `streaming_table`, required only for
   `materialized_table`.
6. `warehouse/models/gold/gold_sales__order_revenue.sql` — upsert aggregate at grain
   `(date, channel)`, `distributed_by` on both columns and a matching composite PK constraint.
   `GROUP BY` over the silver models via `ref()`.
7. `warehouse/models/schema.yml` — dbt tests: `not_null` and `unique` on every silver/gold PK,
   `accepted_values` on `channel`, `currency` and `segment`. Values must come from
   `pipelines/cdc_postgres/schema.yml` (S06), not be invented here.
8. Running the tests needs a bounded read, and the mechanism is **Flink snapshot queries**:
   `SET 'sql.snapshot.mode' = 'now'`. There is no such thing as a dbt-confluent "bounded mode";
   v1.0 named one and it does not exist. Snapshot queries are always `AS OF NOW()` — not time
   travel.
9. `warehouse/README.md` — why dbt owns every transformation, and the three config keys that do
   **not** exist, so the next reader does not reintroduce them.

## Architecture

```
bronze.pg.<table>  (16 topics, cleanup.policy=delete, append)
      │  sources.yml: streaming_source
      ▼
stg_pg__customers / stg_pg__orders          [streaming_table]
   with={'changelog.mode':'upsert'}  ──┐
   distributed_by={'columns':['id']}   ├── MUST MATCH (upsert: bucket key == PK)
   schema.yml constraints.primary_key ─┘
                  + expression: "NOT ENFORCED"   [omit -> Flink parse error]
      │
      ▼
gold_sales__order_revenue  [upsert, grain (date, channel)]
      │
      └─ dbt tests via SET 'sql.snapshot.mode' = 'now'   [NOT "bounded mode" - not a thing]
```

## Acceptance Criteria

- [ ] `dbt parse` and `dbt compile` succeed; `dbt run` creates both silver models and the gold model
- [ ] `grep -rnE "changelog_mode|bucket_key|primary_key *=" warehouse/models/` returns
      **nothing** — no model config uses a key the adapter does not read
- [ ] Every PK constraint in `schema.yml` carries `expression: "NOT ENFORCED"`; a test or CI grep
      asserts there are zero `type: primary_key` blocks without it
- [ ] For every upsert model, `constraints.primary_key.columns == distributed_by.columns`,
      asserted by a check rather than review
- [ ] `SHOW CREATE TABLE` on a silver model shows a primary key present (proving it was not
      silently dropped)
- [ ] `dbt test` passes with `sql.snapshot.mode = now`, and `grep -rn "bounded mode" warehouse/`
      returns nothing
- [ ] `dbt-confluent` is pinned to `0.6.0` and `dbt-core` is not separately pinned
- [ ] `accepted_values` lists are traceable to `pipelines/cdc_postgres/schema.yml`, not invented
