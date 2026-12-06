# E05 — Medallion

> **Goal:** silver and gold models that actually carry primary keys, and an SCD2 layer only if a
> spike proves one can run. **Depends on:** E02, E03. **Stories:** 5. **Source:** PLAN.md Phase 5.

Runs in parallel with E04. PLAN.md says "the config keys are the whole point of this phase", and
it is right: the failure mode here is silent. A wrong key produces a **keyless table and a green
build**, and the breakage surfaces much later as broken upsert semantics.

**Epic done when** all ten of PLAN.md Phase 5's boxes are ticked, distributed below.

---

## E05-S01 — dbt project scaffold and bronze sources

**Files:** `warehouse/{dbt_project.yml,profiles.yml,packages.yml}`,
`warehouse/models/bronze/sources.yml`
**Depends on:** E02-S03, E03-S03 &nbsp;·&nbsp; **Source:** PLAN.md Phase 5, line 1

### Plan

1. **Pin `dbt-confluent==0.6.0`, and never upgrade `dbt-core` separately.** PLAN.md states both
   halves; the second is the one that breaks an environment quietly.
2. `profiles.yml` targeting the E02-S03 Flink pool.
3. `warehouse/models/bronze/sources.yml` — declarations for the 16 bronze topics. Names must
   match E02-S02's topics exactly, which they will if both derive from the same source rather
   than being retyped.

### Done when

- [ ] `dbt parse` and `dbt compile` succeed against the configured Flink pool
- [ ] `dbt-confluent` is pinned to `0.6.0` and `dbt-core` is not separately pinned
- [ ] Bronze source names match E02-S02's 16 topic names exactly

---

## E05-S02 — Silver and gold models with the real config keys

**Files:** `warehouse/models/silver/*.sql`, `warehouse/models/gold/*.sql`,
`warehouse/models/schema.yml`
**Depends on:** E05-S01 &nbsp;·&nbsp; **Source:** PLAN.md Phase 5, "The config keys are the whole point"

### Plan

1. Use the form PLAN.md gives verbatim:
   ```python
   {{ config(materialized='streaming_table',
             with={'changelog.mode': 'upsert'},                 # DOT, nested in `with`
             distributed_by={'columns': ['id'], 'buckets': 4},
             on_schema_drift='fail') }}
   ```
2. **Three keys that must never appear.** `changelog_mode` and `bucket_key` **do not exist** in
   the adapter. `primary_key` as a model config is **silently dropped with no error** — PLAN.md
   is explicit that "the build succeeds and yields a keyless table that then breaks upsert mode".
   A silent drop is worse than an error, which is why the `grep` below is a criterion and not a
   style note.
3. **The primary key is a `schema.yml` model-level constraint**, and `expression: "NOT ENFORCED"`
   **must be supplied by hand** or Flink rejects the DDL as a parse error. The adapter will not
   add it for you.
4. **`constraints.primary_key.columns` must equal `distributed_by.columns`** in upsert mode.
   Diverging them is accepted at write time and wrong at read time.
5. Gold aggregate at its own grain, with a matching composite key under the same equality rule.
6. `SHOW CREATE TABLE` is the only check that proves a key survived. Run it; a green `dbt run`
   does not prove it.

### Done when

- [ ] `dbt run` creates both silver models and the gold aggregate *(PLAN Phase 5, box 1)*
- [ ] `grep -rnE "changelog_mode|bucket_key|primary_key *=" warehouse/models/` returns
      **nothing** *(PLAN Phase 5, box 2)*
- [ ] **Zero** `type: primary_key` blocks lack `expression: "NOT ENFORCED"`
      *(PLAN Phase 5, box 3)*
- [ ] For every upsert model, PK columns **==** `distributed_by` columns *(PLAN Phase 5, box 4)*
- [ ] `SHOW CREATE TABLE` shows a PK present, proving it was not silently dropped
      *(PLAN Phase 5, box 5)*

---

## E05-S03 — dbt tests through Flink snapshot queries

**Files:** `warehouse/models/schema.yml` (tests), `warehouse/tests/*`
**Depends on:** E05-S02 &nbsp;·&nbsp; **Source:** PLAN.md Phase 5, "dbt tests read through..."

### Plan

1. dbt tests over the silver and gold models.
2. **Execution goes through Flink snapshot queries**: `SET 'sql.snapshot.mode' = 'now'`. A
   streaming table has no natural end, so an unbounded read never returns a result to assert on.
3. **There is no dbt-confluent "bounded mode".** PLAN.md says so directly, and the `grep`
   criterion keeps the phrase out of the repo — it appeared in an earlier plan and is not a real
   setting, so anyone searching for it will find nothing and lose time.

### Done when

- [ ] `dbt test` passes with `sql.snapshot.mode = now`
- [ ] `grep -rn "bounded mode" warehouse/` returns **nothing** *(PLAN Phase 5, box 6)*
- [ ] Every silver and gold model carries at least one test

---

## E05-S04 — **GATE**: prove a runnable SCD2 formulation

**Files:** `warehouse/spikes/scd2_lag_probe.sql`
**Depends on:** E03-S02, E05-S02 &nbsp;·&nbsp; **Source:** PLAN.md Phase 5, "SCD2 is gated behind a spike"

### Plan

1. Run `warehouse/spikes/scd2_lag_probe.sql` as a **throwaway statement, before writing any
   model**. PLAN.md orders it that way and makes "spike outcome recorded before any SCD2 model
   file exists" a criterion.
2. **Do not try `LEAD`.** It is refuted for two reasons PLAN.md names: OVER supports only
   `CURRENT ROW` as an upper boundary, so no window function may look forward; and `ORDER BY`
   needs a time attribute, which `__source_ts_ms` (BIGINT) is not. Both fail at plan time, so
   retrying buys the same error twice.
3. Use **`LAG` over `$rowtime`**, **inline `OVER` only** — no `QUALIFY` (not Flink syntax), no
   named `WINDOW` clause. Keeping to constructs known to exist means a failure is informative
   about `LAG` rather than about syntax.
4. **Declare a custom watermark.** The automatic one allows just **180 ms** of out-of-orderness
   and the docs direct you to replace it when that is exceeded — a CDC path exceeds it easily.
5. Keep the mutator running during the spike. PLAN.md's trap table notes that an apparently
   stuck watermark is usually **source idleness** (on by default, 10 s → 5 min), not late data,
   and the two look identical.
6. **If the spike fails: stop.** Mark it blocked and raise it against the SCD2 decision. PLAN.md
   is explicit — "do **not** write a model against an unproven statement". SCD2 is a SHOULD goal
   and the MUST spine does not depend on it.

### Done when

- [ ] The spike was run and its outcome **recorded before** any SCD2 model file exists
      *(PLAN Phase 5, box 7)*
- [ ] `grep -rn "QUALIFY\|LEAD(" warehouse/` returns **nothing** *(PLAN Phase 5, box 8)*
- [ ] A custom watermark is declared in the spike
- [ ] On failure: nothing was written to `warehouse/models/`, and the blocker is recorded with
      the error

---

## E05-S05 — SCD2 model and the no-overlap test

**Files:** `warehouse/models/silver/scd2_customers.sql`,
`warehouse/tests/assert_scd2_no_overlap.sql`
**Depends on:** E05-S04 &nbsp;·&nbsp; **Source:** PLAN.md Phase 5, final paragraph and boxes 9–10

### Plan

1. Build the model on whatever E05-S04 proved. **Blocked until it passes** — this story does not
   start on a hypothesis.
2. **Closed intervals only.** With `LAG`, PLAN.md states the shape: "no sentinel, no
   `is_current`". The current row lives in `stg_pg__customers` from E05-S02, so a full SCD2 view
   is the union of the two. That is a real consequence to document, not an omission to patch.
3. `assert_scd2_no_overlap.sql` — **AT-009, clause 1**: zero overlapping intervals, asserted
   **after the settle window** sized to E05-S04's custom watermark, not to 180 ms.
4. The absence criteria below are the interesting ones: a `9999-12-31` sentinel or a null
   `valid_to` would mean someone carried forward the open-interval shape the spike ruled out.

### Done when

- [ ] `assert_scd2_no_overlap.sql` returns zero rows after the settle window
      *(AT-009, PLAN Phase 5, box 9)*
- [ ] `valid_to IS NULL` returns zero rows, and **no `9999-12-31` literal** appears in the model
      *(PLAN Phase 5, box 10)*
- [ ] The model declares `changelog.mode = append` and no primary key
- [ ] The closed-interval consequence is documented where a reader of the model will see it

### Open question, carried from PLAN.md

**AT-009's second clause** — *"exactly one row per key is flagged current"* — **cannot hold** in
the closed-interval shape, because there is no open interval and no `is_current` column. PLAN.md
lists this as open question 2 and says to **decide it before this phase**, since it changes an
acceptance test rather than an implementation detail. Do not silently reinterpret the criterion
here.
