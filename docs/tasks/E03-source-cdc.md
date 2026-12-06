# E03 — Source + CDC

> **Goal:** 16 bronze topics carrying real `c`, `u` and `d` events with tombstones, and a schema
> contract that fails on drift. **Depends on:** E01, E02. **Stories:** 4.
> **Source:** PLAN.md Phase 3.

The ordering inside this epic is not arbitrary. `REPLICA IDENTITY FULL` must exist before any
connector, or the `before` images AT-005 and AT-006 assert on are never emitted. And the mutator
must exist before the CDC assertions, because without it there is nothing but `c` events to
assert on.

**Epic done when** all nine of PLAN.md Phase 3's boxes are ticked, distributed below.

> **Copy, do not derive:** the Debezium connector config is Pattern 2 of
> `.claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md`. PLAN.md names the load-bearing
> settings inline, so it is reconstructible — but the pattern also carries the 16-entry
> `table.include.list` and the SMT field list, which are tedious to rebuild and easy to get
> subtly wrong.

---

## E03-S01 — Postgres CDC prerequisites and the guarded generator

**Files:** `platform/0-sources/postgres/init/*.sql`, `platform/0-sources/generator/*`,
`compose.yaml`, `Makefile`, `tests/contracts/test_rcd_corp_unmodified.py`
**Depends on:** E01-S02 &nbsp;·&nbsp; **Source:** PLAN.md Phase 3, "Postgres prerequisites first"

### Plan

1. `CREATE PUBLICATION` over the **16 tables explicitly** — **not** `FOR ALL TABLES`. PLAN.md
   insists on the explicit form; it means a new rcd-corp table cannot silently enter the lab.
2. **`REPLICA IDENTITY FULL` on all 16.** PLAN.md: "this is what makes AT-005/006 possible at
   all, since without it Postgres emits only the PK in `before`". Getting this wrong produces a
   pipeline that looks healthy and fails two acceptance tests much later, which is the worst
   possible failure shape.
3. Replication role with **`REPLICATION` + `SELECT` only**.
4. Generator installs `rcd-data` **unmodified from a read-only mount**, with a **`.seeded` guard
   file**. PLAN.md's trap table gives the reason: re-running `generate` fakes a second insert
   wave (AT-016). Read-only mounting is also what keeps AT-013 true by construction rather than
   by discipline.
5. `compose.yaml` with Postgres and the generator; a minimal `Makefile` (`up`, `down`, `seed`).
   E06-S02 extends the Makefile — leave a marker where its targets go.
6. `tests/contracts/test_rcd_corp_unmodified.py` — **AT-013**, `git -C ../rcd-corp status
   --porcelain` empty. It belongs here because this is the story that mounts rcd-corp, and the
   test is the proof that the mount is genuinely read-only.

### Done when

- [ ] `pg_publication_tables` returns exactly **16**; `relreplident = 'f'` for all 16
      *(PLAN Phase 3, box 1)*
- [ ] Restarting the generator does **not** re-seed — guard honoured, row counts unchanged
      *(PLAN Phase 3, box 2)*
- [ ] `git -C ../rcd-corp status --porcelain` is empty *(AT-013, PLAN Phase 3, box 9)*
- [ ] The publication is enumerated explicitly; `grep -r 'FOR ALL TABLES'` returns nothing
- [ ] The replication role cannot write — verified by a failing write attempt

---

## E03-S02 — Mutator: six state machines, updates and deletes

**Files:** `libs/cflab/src/cflab/mutate/*.py`, `services/mutator/*`, `tests/unit/test_lifecycles.py`
**Depends on:** E03-S01 &nbsp;·&nbsp; **Source:** PLAN.md Phase 3, "The mutator is mandatory, not optional"

### Plan

1. PLAN.md states the justification as a fact about someone else's code:
   `rcd-corp/rcd_data/sinks/postgres_sink.py:34` is
   `if_exists="append" if append else "replace"` — **there is no UPDATE or DELETE path anywhere
   in rcd-corp**. So without this service only `c` events exist, and "Tableflow upsert, Flink
   changelog semantics and SCD2 are all dead code". Three later epics rest on this one.
2. Wrap rcd-corp's **six** state machines at
   `rcd_data/utils/state_machines.py:41,63,85,101,118,134` — wrap, not reimplement, so the lab's
   transitions stay realistic rather than becoming arbitrary field churn.
3. Advance live rows, and **delete a small fraction to exercise tombstones**. The deletes are
   what AT-006 needs; they are a requirement, not noise.
4. **`MUTATE_DRY_RUN=true` by default in compose.** PLAN.md sets the default, and it is the right
   one: an accidental `make up` must not mutate a running CDC stream silently.
5. `tests/unit/test_lifecycles.py` — all six machines bound, and **advancement terminates** for
   each. Termination matters because a machine that cycles would generate unbounded update
   traffic against a metered pipeline.

### Done when

- [ ] All six state machines bound, and advancement **terminates** for each
      *(PLAN Phase 3, box 5)*
- [ ] `run_cycle(dry_run=True)` issues **zero** writes *(PLAN Phase 3, box 6)*
- [ ] Compose defaults the mutator to `MUTATE_DRY_RUN=true`
- [ ] A delete path is exercised, leaving a row genuinely absent from Postgres
- [ ] The unit tests run with no database and no credentials

---

## E03-S03 — Debezium worker producing Avro to Cloud

**Files:** `platform/1-connect/*`, `pipelines/cdc_postgres/{pipeline.yml,connector.json}`
**Depends on:** E02-S03, E03-S01 &nbsp;·&nbsp; **Source:** PLAN.md Phase 3, "Debezium worker"

### Plan

1. Connector config per PLAN.md's named settings: **`pgoutput`**; **`ExtractNewRecordState` with
   `drop.tombstones=false`**; **Avro + Cloud SR with `USER_INFO`**. Copy it verbatim from
   the pattern named at the top of this epic rather than retyping the 16-table include list.
2. **Internal topics at `replication.factor=3`** — PLAN.md notes Basic rejects 1. This fails at
   worker startup, so it is cheap to get wrong and cheap to fix, but only if you know.
3. **Idempotent `PUT` in `register.sh`**, so re-registration during a session is safe rather than
   creating a second connector.
4. `pipelines/cdc_postgres/pipeline.yml` — the spec `cflab.config` already parses from E01-S02.
   Its `changelog_mode` key is the lab's vocabulary; nothing may pass it to a vendor API
   untranslated.
5. **No managed Confluent connector anywhere** — PLAN.md makes this a criterion, and the lab is
   self-managed by design.

### Done when

- [ ] 16 topics receive records and SR holds **32** subjects *(AT-004, PLAN Phase 3, box 3)*
- [ ] **No managed Confluent connector anywhere** *(PLAN Phase 3, box 8)*
- [ ] `register.sh` run twice leaves one connector running, not two
- [ ] Internal Connect topics use `replication.factor=3`
- [ ] `drop.tombstones=false` is set — E03-S04's AT-006 depends on it

---

## E03-S04 — Schema contract and the CDC assertions

**Files:** `pipelines/cdc_postgres/schema.yml`, `libs/cflab/src/cflab/contracts.py`,
`tests/contracts/test_schema_matches_rcd_docs.py`, `tests/integration/test_cdc_postgres.py`
**Depends on:** E03-S02, E03-S03 &nbsp;·&nbsp; **Source:** PLAN.md Phase 3, "Plus the schema contract"

### Plan

1. `pipelines/cdc_postgres/schema.yml` — the column contract, transcribed from
   `rcd-corp/docs/sources/postgres.md`. PLAN.md gives real anchors: customers `:66`,
   orders `:194`, order_items `:228`, payments `:245`.
2. `contracts.py` — parse both `schema.yml` and the markdown tables into comparable models, so
   drift is **detected** rather than assumed.
3. `tests/contracts/test_schema_matches_rcd_docs.py` — **AT-011**, exact column-set match.
   Report the difference in both directions; a one-sided check misses a column dropped from the
   contract. Pure filesystem, so it runs in CI with no credentials.
4. `tests/integration/test_cdc_postgres.py` — the two assertions that need the mutator from
   E03-S02: an `UPDATE` yields `before` **and** `after` (AT-005), and a `DELETE` yields a rewrite
   record **and** a null-value tombstone (AT-006). PLAN.md requires that **the test fails if
   `drop.tombstones` flips** — so assert on the tombstone's presence directly, not on a count
   that a rewrite record alone could satisfy.

### Done when

- [ ] An `UPDATE` yields `before` **and** `after` *(AT-005, PLAN Phase 3, box 4a)*
- [ ] A `DELETE` yields a rewrite record **and** a null-value tombstone, and the test **fails if
      `drop.tombstones` flips** *(AT-006, PLAN Phase 3, box 4b)*
- [ ] The schema drift test passes and **fails on an invented column**
      *(AT-011, PLAN Phase 3, box 7)*
- [ ] The drift test runs in CI with no credentials
