---
id: S10
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Enforce the credit ceiling and prove the end-to-end spine"
status: backlog
depends_on: [S03, S05, S07, S08]
agent: python-developer
files: [libs/cflab/src/cflab/cloud/cost.py, tests/unit/test_cost_model.py, Makefile, tests/e2e/test_spine.py, tests/contracts/test_rcd_corp_unmodified.py]
updated: 2026-12-04
---

## Description

Makes the lab survivable: a three-layer credit guardrail per ADR-006, the full session lifecycle
in the Makefile, and the end-to-end spine test that proves mutate → CDC → bronze → silver →
Iceberg actually works as one chain. Delivers AT-014 and AT-013. This lands late because the
watchdog can only be trusted once there is a real footprint for it to destroy.

## Actual Plan

1. `libs/cflab/src/cflab/cloud/cost.py` — three responsibilities, per ADR-006:
   - `session_cost()` reading the Confluent **billing API** via `CloudClient` (S03) and returning
     elapsed spend for the current `SESSION_ID`.
   - `check(budget)` returning a typed `BudgetStatus(spend, budget, breached, elapsed)`.
   - `--enforce` mode: invoked by a local cron or `systemd` timer, runs
     `terraform destroy` on the **ephemeral** stack when either the session budget
     (`SESSION_BUDGET_USD`, default 25) or a **4-hour wall clock** is exceeded.
   - **It must log loudly and write a recovery note naming `make up && make seed`** before
     destroying — ADR-006's own consequence, since the watchdog can fire mid-work on a
     misconfigured budget.
2. **The guardrail must not key off a rate card, and this is not a detail.** Most Confluent
   dollar rates are unverified — all Kafka Basic rates, all three Tableflow rates and the
   per-rule governance rate are documented as dimensions with no published figure
   (`.claude/kb/confluent/specs/cost-dimensions.yaml`, which records per-rate status). So
   `cost.py` reads **observed spend from the billing API** plus a hard wall clock, and
   **predicts nothing**. Add a module docstring saying so, and do not import any rate constant.
3. Two leaks the watchdog cannot see, both of which must be named in the docstring and the runbook:
   - A **background** Flink statement has no documented idle-stop and **bills continuously**. A
     foreground statement with no consumer stops after 5 minutes; a background one does not.
     `make down` must therefore delete statements, not just the pool.
   - **BYOS S3 charges land on AWS**, invisible to any Confluent-side watchdog. The S3 cost is
     small but it is not zero and it is not covered by the $25 ceiling as measured here.
4. `Makefile` — extend S04's file at its `# extended by S10` marker: add `mutate`, `cost`,
   `test`, `destroy-ephemeral`. **Every `make` invocation prints a cost reminder** with elapsed
   session spend, implemented as a `$(info ...)` line calling `cflab cost --quiet` so it cannot
   be forgotten. `make up` writes the session deadline file the watchdog reads.
5. `tests/unit/test_cost_model.py` — AT-014, pure unit, no cloud. Cases: spend below budget is
   not breached; spend at exactly budget is **not** breached (boundary stated explicitly); spend
   above is; a 4-hour elapsed time breaches regardless of spend; `--enforce` with a breach calls
   destroy exactly once (spy); `--enforce` without a breach calls it **zero** times.
6. `tests/contracts/test_rcd_corp_unmodified.py` — AT-013. `git -C <rcd-corp> status
   --porcelain` must be empty. Pure filesystem, runs in CI.
7. `tests/contracts/test_every_source_has_a_pipeline.py` — asserts every table in
   `routing.tables_for("postgres")` appears in some `pipelines/*/pipeline.yml`, so a source
   cannot be added to rcd-corp and silently skipped.
8. `tests/e2e/test_spine.py` — marked `integration`/`cloud`, the slowest test in the suite.
   One chain: run `MutationRunner.run_cycle()` (S05) → poll the bronze topic for the `u` event
   (S06) → poll silver for the updated row (S08) → poll S3 for a new Iceberg snapshot (S07).
   Each hop gets a bounded poll with a distinct failure message naming **which hop** broke;
   a single opaque timeout on a four-hop chain is not debuggable.
9. `docs/COST.md` — per-feature projection marked clearly as **indicative, not quoted**,
   per-session actuals table to fill in, and the M4 exception with its own higher ceiling.

## Architecture

```
make <anything> ──> $(info) cost reminder  [elapsed spend, every invocation]

make up   ──> terraform apply + write session deadline file
                   │
cron/systemd ──> cflab cost --enforce
                   ├─ spend > SESSION_BUDGET_USD  ──┐
                   └─ elapsed > 4h ────────────────┤
                                                    ▼
                          log loudly + recovery note ("make up && make seed")
                                                    ▼
                                      terraform destroy (EPHEMERAL only)

reads OBSERVED spend from billing API ── imports ZERO rate constants
blind spots (documented, not guarded): background Flink statements bill continuously;
                                       BYOS S3 charges land on AWS

test_spine.py:  mutate ──> bronze ──> silver ──> Iceberg   [per-hop failure messages]
```

## Acceptance Criteria

- [ ] `cost.py` imports no rate constant and no price literal; a CI grep for a currency literal
      in `libs/cflab/` returns nothing
- [ ] `check()` treats spend **equal** to budget as not breached, asserted as an explicit
      boundary test
- [ ] A 4-hour elapsed session breaches even at zero spend
- [ ] `--enforce` calls `terraform destroy` exactly once on breach and **zero** times otherwise
- [ ] A recovery note naming `make up && make seed` is written **before** destroy runs, verified
      by ordering in the test
- [ ] Every `make` target prints the elapsed-cost reminder, including `make help`
- [ ] `make down` deletes Flink **statements**, not just the compute pool — asserted by
      `CloudClient.list_flink_statements()` returning empty afterwards
- [ ] `test_spine.py` names the failing hop in its assertion message for each of the four hops,
      verified by forcing one hop to fail
- [ ] `test_rcd_corp_unmodified.py` passes (AT-013) and fails if a file in rcd-corp is touched
- [ ] `docs/COST.md` labels every projected figure as indicative and cites
      `specs/cost-dimensions.yaml` for rate status

## Open Questions

- **Credit guardrail mechanism** (DEFINE Open Question #7) is **resolved by ADR-006** — three
  layers, not discipline. No further input needed.
- DESIGN Open Item 2 (unverified rates) is handled here by construction: *observed spend plus a
  hard wall clock, never a prediction*. Flagged so the choice is visible rather than inferred.
