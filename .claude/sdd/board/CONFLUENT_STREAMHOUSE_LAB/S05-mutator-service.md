---
id: S05
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Drive forward state transitions so CDC emits updates and deletes"
status: backlog
depends_on: [S01, S04]
agent: python-developer
files: [libs/cflab/src/cflab/mutate/lifecycles.py, libs/cflab/src/cflab/mutate/runner.py, services/mutator/entrypoint.sh, tests/unit/test_lifecycles.py]
updated: 2026-12-04
---

## Description

rcd-corp's sinks only ever append or replace — `/home/lorenzo/Workspace/Projects/labs/rcd-corp/rcd_data/sinks/postgres_sink.py:34`
is `if_exists="append" if append else "replace"`, with no UPDATE or DELETE path anywhere. So a
CDC lab built on it would see only `c` events, and Tableflow upsert mode, Flink changelog
semantics and SCD2 would all be dead code. This story supplies the missing `u` and `d` traffic
by advancing rcd-corp's own state machines. Prerequisite for S06's AT-005/AT-006 and for S09's
SCD2 entirely.

## Actual Plan

1. `libs/cflab/src/cflab/mutate/lifecycles.py` — wrap, do not reimplement,
   `/home/lorenzo/Workspace/Projects/labs/rcd-corp/rcd_data/utils/state_machines.py`. It defines a `StateMachine` base
   at `state_machines.py:10` and **six** concrete machines, verified present:
   `OrderLifecycle:41`, `TicketLifecycle:63`, `LeadPipeline:85`, `ShipmentTracking:101`,
   `RecruitmentFunnel:118`, `ProductionRunStatus:134`. Expose
   `next_state(machine, current) -> str | None`, returning `None` at a terminal state. Map each
   machine to its `(table, status_column)` pair in one module-level dict named
   `MACHINE_BINDINGS` so the binding is reviewable in one place.
2. `libs/cflab/src/cflab/mutate/runner.py` — `MutationRunner.run_cycle(limit, dry_run)`:
   - select live (non-terminal) rows per bound table, `ORDER BY random() LIMIT n`;
   - compute `next_state`, apply `UPDATE <table> SET <status_col> = %s, updated_at = now()`;
   - for a configured small fraction, issue `DELETE` instead, to exercise tombstones (AT-006);
   - return a typed `CycleReport(updates, deletes, skipped_terminal)`.
   Use `psycopg` with an explicit transaction per cycle. **`dry_run=True` must execute the
   selects and log the intended statements without issuing any write** — it is the only safe way
   to inspect behaviour against a live CDC stream.
3. `services/mutator/Dockerfile` — installs `cflab` and `rcd-data` (the latter `-e` from the
   read-only mount, same as S04). `entrypoint.sh` — loop with `MUTATE_INTERVAL_SECONDS` and
   `MUTATE_DRY_RUN`; `set -euo pipefail`; SIGTERM-clean.
4. Add the `mutator` service to `compose.yaml` (extends S04's file), `depends_on` postgres
   healthy, default `MUTATE_DRY_RUN=true` so an accidental `make up` cannot mutate silently.
5. `tests/unit/test_lifecycles.py` — pytest, matching S01's idiom. Cases, all offline:
   every one of the six machines advances from its initial state; repeated `next_state` calls
   **terminate** rather than cycling (guards against an infinite transition loop);
   `next_state` at a terminal state returns `None`; `MACHINE_BINDINGS` covers exactly the six
   machines and every bound table is in `routing.tables_for("postgres")`.
6. `services/mutator/README.md` — opens with the `postgres_sink.py:34` citation, so the reason
   this service exists is traceable to a line of someone else's code rather than asserted.

## Architecture

```
mutator (every MUTATE_INTERVAL_SECONDS)
  │
  ├─ lifecycles.MACHINE_BINDINGS ──> 6 machines  (state_machines.py:41,63,85,101,118,134)
  │
  └─ runner.run_cycle()
        ├─ SELECT live rows        (non-terminal status)
        ├─ UPDATE status = next    ──> Postgres WAL ──> [`u` event, before+after -> AT-005]
        └─ DELETE (small fraction) ──> Postgres WAL ──> [`d` event + tombstone -> AT-006]
                                                               │
   dry_run=true: selects + logs, ZERO writes ──────────────────┘ (default in compose)
```

## Acceptance Criteria

- [ ] `run_cycle(dry_run=True)` issues zero `UPDATE`/`DELETE` statements, asserted by a
      transaction-level spy or query log, while still reporting a non-zero candidate count
- [ ] `run_cycle(dry_run=False)` returns a `CycleReport` whose `updates` count matches the rows
      whose status column actually changed in Postgres
- [ ] All six state machines are bound in `MACHINE_BINDINGS`, and a test fails if a seventh is
      added to rcd-corp without being bound here
- [ ] Repeated advancement terminates for every machine — no test exceeds a bounded step count
- [ ] At least one `DELETE` path is exercised, leaving a row absent from Postgres
- [ ] `compose.yaml` defaults the mutator to `MUTATE_DRY_RUN=true`
- [ ] `pytest tests/unit/test_lifecycles.py` passes with no database and no credentials
- [ ] rcd-corp is not modified: `git -C /home/lorenzo/Workspace/Projects/labs/rcd-corp status --porcelain` empty
