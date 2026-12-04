---
id: S09
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Prove a runnable SCD2 formulation, then build it"
status: backlog
depends_on: [S05, S08]
agent: streaming-engineer
files: [warehouse/spikes/scd2_lag_probe.sql, warehouse/models/silver/scd2_customers.sql, warehouse/tests/assert_scd2_no_overlap.sql]
updated: 2026-12-04
---

## Description

The only story in the feature **gated on a spike**, because the formulation the design shipped at
v1.0 cannot run. `LEAD` is refuted on Confluent Cloud Flink, and the `LAG` replacement is the
documented direction but untested, so this story proves a statement plans and emits before it
writes a model around it. SCD2 is a SHOULD goal; if the spike fails twice, the story closes with
SCD2 demoted and the MUST spine is unaffected.

## Actual Plan

1. `warehouse/spikes/scd2_lag_probe.sql` — **run this first, as a throwaway Flink statement, not
   a dbt model.** The smallest statement that settles the question: `LAG(x) OVER (PARTITION BY id
   ORDER BY \`$rowtime\`)` over `bronze.pg.customers`, selecting two columns. Record in the story
   whether it (a) plans, (b) emits rows as new CDC events arrive.
   - Why `LEAD` is not attempted: Cloud Flink OVER aggregation *"only supports CURRENT ROW as the
     upper boundary"*, so no window function may look forward; and `ORDER BY` requires an
     ascending **time attribute**, which the `__source_ts_ms` BIGINT is not. Both are plan-time
     failures, so retrying `LEAD` only buys the same error twice.
   - Use **inline `OVER` clauses only**. No `QUALIFY` (not Flink syntax) and no named `WINDOW`
     clause, so a failure cannot be blamed on an unconfirmed construct.
2. **A custom watermark is required here, and is valid.** The automatic watermark on `$rowtime`
   allows only **180 ms** of out-of-orderness, far tighter than a CDC path, and the docs direct
   you to *"choose a custom watermark strategy"* when it is exceeded. Declare one in the spike
   (`WATERMARK FOR ... AS ... - INTERVAL '5' SECOND`) and size the test's settle window to it,
   not to 180 ms. The belief that Cloud Flink forbids hand-declared watermarks is false.
3. **Before debugging an apparent stall, rule out idleness.** Progressive source-idleness
   detection is on by default (10 s rising to a 5 min ceiling,
   `sql.tables.scan.idle-timeout`). A low-traffic seeded topic hits it routinely and it looks
   identical to a stuck pipeline. Keep the mutator (S05) producing during the spike.
4. `warehouse/models/silver/scd2_customers.sql` — **only if step 1 succeeds.** Copy DESIGN
   Pattern 4: `materialized='streaming_table'`, `with={'changelog.mode': 'append'}`, no PK (a
   declared PK would default the table to upsert). Subquery with inline `OVER` clauses,
   `WHERE valid_from IS NOT NULL` to drop each key's first event, which has no predecessor to close.
5. **The output shape differs from v1.0 and that is the real finding.** With `LAG`, a version's
   interval is emitted when its *successor* arrives, so the table holds **closed intervals only**:
   no open interval, no `TIMESTAMP '9999-12-31'` sentinel, and **no `is_current` column**. The
   current version lives in `stg_pg__customers` (S08); a full SCD2 view is the union of the two.
   Expose `is_deleted` as `prev_op = 'd'` in the model's `schema.yml`.
6. `warehouse/tests/assert_scd2_no_overlap.sql` — the self-join from DESIGN Pattern 4, unchanged.
   It works on closed intervals without modification: with no sentinel there are no NULL
   `valid_to` values to special-case. Run it **after** the watermark settles.
7. If the spike fails: write the finding into the story's notes, `move S09 blocked --note`, and
   open an `/iterate` on ADR-004. Do **not** write file 53 against an unproven statement.

## Architecture

```
STEP 1 (gate):  spikes/scd2_lag_probe.sql  ──> Flink statement, throwaway
                  LAG(...) OVER (PARTITION BY id ORDER BY $rowtime)
                  + custom WATERMERK (180ms default is too tight for CDC)
                      │
          plans & emits? ──no──> blocked + /iterate ADR-004 (SCD2 -> COULD)
                      │yes
                      ▼
STEP 2:  bronze.pg.customers ──> scd2_customers  [append, no PK]
             each arrival closes its PREDECESSOR's interval
             ├─ valid_from = LAG($rowtime)
             └─ valid_to   = $rowtime
                      │
   CLOSED INTERVALS ONLY ──> no is_current, no sentinel
   current row comes from stg_pg__customers (S08)  ──> AT-009 clause 2 at risk
```

## Acceptance Criteria

- [ ] The spike statement is run and its outcome recorded in this task file before any model
      file is created
- [ ] `grep -rn "QUALIFY" warehouse/` returns nothing, and no named `WINDOW` clause is used
- [ ] `grep -rn "LEAD(" warehouse/models/` returns nothing
- [ ] A custom watermark is declared, and the no-overlap test's settle window is sized to it
      rather than to 180 ms
- [ ] `scd2_customers` declares no primary key and `changelog.mode = append`, verified by
      `SHOW CREATE TABLE`
- [ ] `assert_scd2_no_overlap.sql` returns zero rows after the settle window (AT-009, clause 1)
- [ ] Every interval is closed: a query for `valid_to IS NULL` returns zero rows, and no
      `9999-12-31` literal appears in the model
- [ ] If the spike failed, the task is `blocked` with a note and **no** model file was written

## Open Questions

- **Where SCD Type 2 actually runs** (DEFINE Open Question #3, assumption A-006). *Proposed
  default: `LAG` over `$rowtime` with closed intervals only, and the current row read from the
  upsert silver table* — chosen because it fails loudly at plan time rather than emitting
  subtly wrong intervals.
- **AT-009's second clause** (*"exactly one row per key is flagged current"*) **cannot hold** in
  the closed-interval shape. If this story lands as proposed, AT-009 needs amending to assert
  no-overlap over closed intervals plus one current row in `stg_pg__customers`. That is an
  `/iterate` on the DEFINE — confirm there rather than silently reinterpreting the criterion here.
