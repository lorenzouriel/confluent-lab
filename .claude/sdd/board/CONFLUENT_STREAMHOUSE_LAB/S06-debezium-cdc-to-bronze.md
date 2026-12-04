---
id: S06
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Stream Postgres CDC into 16 bronze topics with Avro and Cloud Schema Registry"
status: backlog
depends_on: [S03, S04, S05]
agent: streaming-engineer
files: [platform/1-connect/connect-distributed.properties, pipelines/cdc_postgres/connector.json, pipelines/cdc_postgres/schema.yml, libs/cflab/src/cflab/connect/client.py, tests/integration/test_cdc_postgres.py, tests/contracts/test_schema_matches_rcd_docs.py]
updated: 2026-12-04
---

## Description

Connects the local source plane to Confluent Cloud: a self-managed Debezium worker producing
Avro into the 16 bronze topics, registering subjects in Cloud Schema Registry. Delivers AT-004,
AT-005, AT-006 and AT-011. Depends on S03 for topics and SR, S04 for the WAL, and S05 for the
`u`/`d` traffic that AT-005 and AT-006 assert on. Prerequisite for S07 (Tableflow needs
registered schemas) and S08 (dbt reads these topics).

## Actual Plan

1. `platform/1-connect/Dockerfile` — Kafka Connect base + Debezium 3.x Postgres plugin +
   `io.confluent.connect.avro.AvroConverter`. Pin every version; a floating Debezium tag changes
   envelope behaviour.
2. `connect-distributed.properties` — `SASL_SSL` with `PLAIN` to the Cloud bootstrap;
   Cloud SR URL with `basic.auth.credentials.source=USER_INFO`. Internal topics
   (`config.storage.topic`, `offset.storage.topic`, `status.storage.topic`) with
   `replication.factor=3` — Basic clusters reject 1.
3. `pipelines/cdc_postgres/pipeline.yml` — the declarative spec `cflab.config` parses (S01).
   Carries the header comment that its `changelog_mode` key is **the lab's vocabulary, not a
   vendor key**, and is translated by `PipelineSpec.dbt_with()`.
4. `pipelines/cdc_postgres/connector.json` — copy DESIGN Pattern 2 verbatim. Load-bearing
   settings: `plugin.name=pgoutput`; `snapshot.mode=initial`;
   `incremental.snapshot.enabled=true`; the 16-entry `table.include.list`, which must equal
   `routing.tables_for("postgres")`; `transforms.unwrap.type=ExtractNewRecordState` with
   `drop.tombstones=false` (AT-006) and `delete.handling.mode=rewrite`;
   `add.fields=op,source.ts_ms,source.lsn`.
   - **Unwrapping is not cosmetic.** Tableflow does not support a raw Debezium envelope, and an
     uncompacted envelope topic defaults to `changelog.mode='retract'`, which Tableflow rejects
     outright. This SMT is what makes S07 possible at all.
   - Keep the alias `unwrap`: valid on a self-managed worker. Carry the DESIGN's inline warning
     that the alias is **reserved** on Confluent's *managed* connector and must be renamed before
     any migration.
5. `platform/1-connect/register.sh` — idempotent `PUT /connectors/{name}/config` for every
   `pipelines/*/connector.json`, with env-var substitution. `PUT`, not `POST`, so re-running is
   safe. Poll `/connectors/{name}/status` until `RUNNING` or fail after a bounded wait.
6. `libs/cflab/src/cflab/connect/client.py` — `ConnectClient.register(name, config)`,
   `.status(name)`, `.restart(name, include_tasks=True)`. Typed; raises on non-2xx with the
   response body included, because Connect's validation errors are the useful part.
7. `pipelines/cdc_postgres/schema.yml` — the column contract, transcribed from
   `/home/lorenzo/Workspace/Projects/labs/rcd-corp/docs/sources/postgres.md`. Real anchors for the four largest tables:
   `customers` at `postgres.md:66`, `orders` at `:194`, `order_items` at `:228`,
   `payments` at `:245`; the remaining 12 headings run from `:94` to `:409`.
8. `libs/cflab/src/cflab/contracts.py` — parse both `schema.yml` and the markdown tables in
   `postgres.md` into comparable `TableContract` models, so drift is detected rather than
   assumed.
9. `tests/contracts/test_schema_matches_rcd_docs.py` — AT-011. Asserts an **exact column-set
   match** per table between `schema.yml` and `postgres.md`, reporting the symmetric difference
   in both directions. Pure filesystem; runs in CI with no cloud.
10. `tests/integration/test_cdc_postgres.py` — marked `integration`/`cloud`. Cases:
    `test_all_16_topics_and_subjects` (AT-004, 16 topics and 32 subjects — key and value);
    `test_update_emits_before_and_after` (AT-005, runs `MutationRunner.run_cycle` from S05 then
    polls); `test_delete_emits_tombstone` (AT-006, asserts a null-value record is present,
    which depends on `drop.tombstones=false`).

## Architecture

```
postgres WAL ──> Debezium (self-managed worker, SASL_SSL)
                      │
                      ├─ ExtractNewRecordState  [unwrap; envelope -> after-state]
                      │    └── WITHOUT this: changelog.mode defaults to `retract`
                      │        and Tableflow (S07) refuses the topic outright
                      ├─ AvroConverter ──> Cloud Schema Registry  [16 topics x 2 = 32 subjects]
                      └──────────────────> bronze.pg.<table>  (cleanup.policy=delete)
                                              │
   mutator (S05) ──> `u` [before+after -> AT-005], `d` + tombstone [AT-006]
   schema.yml  <==exact column-set match==>  rcd-corp/docs/sources/postgres.md  [AT-011]
```

## Acceptance Criteria

- [ ] All **16** bronze topics receive records, and SR holds **32** subjects (key + value each)
- [ ] `table.include.list` equals `routing.tables_for("postgres")` exactly, asserted by a test
      rather than by eye
- [ ] An `UPDATE` produces a record carrying both `before` and `after` (AT-005)
- [ ] A `DELETE` produces a rewrite record **and** a null-value tombstone (AT-006); the test
      fails if `drop.tombstones` is flipped to `true`
- [ ] `register.sh` run twice leaves one connector in `RUNNING` with no duplicate (idempotent `PUT`)
- [ ] `test_schema_matches_rcd_docs.py` passes, and fails loudly if a column is added to
      `schema.yml` that `postgres.md` does not list (AT-011)
- [ ] The connector config carries the managed-connector `unwrap` alias warning in a comment
- [ ] Internal Connect topics use `replication.factor=3`
- [ ] No managed Confluent connector is used anywhere (grep for `confluent_connector` returns nothing)
