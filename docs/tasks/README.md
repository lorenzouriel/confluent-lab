# Backlog — Confluent Streamhouse Lab

Breakdown of [`../PLAN.md`](../PLAN.md) into **6 epics / 23 stories**, one epic per file with its
stories inside. Derived from PLAN.md alone: every fact, file and acceptance criterion below comes
from a PLAN.md section, named in each story's **Source** line. PLAN.md keeps the architecture
diagram, the trap table and the open questions; this backlog holds the work, in order.

## Epics

| Epic | Goal | Stories | Depends on | PLAN source |
|---|---|---|---|---|
| [E01](E01-foundation.md) Foundation | Repo, config library, CI gate | 3 | — | Phase 1 |
| [E02](E02-infrastructure.md) Infrastructure | Both Terraform tiers, up and down clean | 4 | E01 | Phase 2 |
| [E03](E03-source-cdc.md) Source + CDC | 16 bronze topics with `c`/`u`/`d` + tombstones | 4 | E01, E02 | Phase 3 |
| [E04](E04-lakehouse.md) Lakehouse | Iceberg tables on our own S3 | 3 | E02, E03 | Phase 4 |
| [E05](E05-medallion.md) Medallion | Silver + gold, then SCD2 behind a gate | 5 | E02, E03 | Phase 5 |
| [E06](E06-guardrail-docs.md) Guardrail + docs | Cost watchdog, E2E spine, ADRs | 4 | E01–E05 | Phase 6 |

**E04 and E05 are independent of each other** and can run in parallel once E03 lands — PLAN.md
says so directly, and nothing in their file sets overlaps.

## Stories, in dependency order

| ID | Story | Depends on |
|---|---|---|
| E01-S01 | uv workspace, tooling config, ignore rules | — |
| E01-S02 | `cflab.config`: settings, spec loader, vendor translation | E01-S01 |
| E01-S03 | CI gate and the no-orchestrator contract (AT-012) | E01-S01 |
| E02-S01 | Persistent AWS tier: bucket, IAM role, two-pass trust policy | E01-S01 |
| E02-S02 | Ephemeral: two environments, Basic cluster, ACLs, 16+ topics | E01-S02 |
| E02-S03 | Ephemeral: Schema Registry, Flink pool, composition, Cloud client | E02-S02 |
| E02-S04 | Terraform CI, idempotency and teardown proof (AT-002, AT-003) | E02-S03 |
| E03-S01 | Postgres CDC prerequisites and the guarded generator (AT-013) | E01-S02 |
| E03-S02 | Mutator: six state machines, updates and deletes | E03-S01 |
| E03-S03 | Debezium worker producing Avro to Cloud (AT-004) | E02-S03, E03-S01 |
| E03-S04 | Schema contract and the CDC assertions (AT-005, AT-006, AT-011) | E03-S02, E03-S03 |
| E04-S01 | Provider integration and per-topic Tableflow enablement | E02-S03, E03-S03 |
| E04-S02 | Close the IAM trust cycle; own the per-session table lifecycle | E02-S01, E04-S01 |
| E04-S03 | Prove Iceberg lands on our own bucket (AT-007, AT-008) | E04-S02 |
| E05-S01 | dbt project scaffold and bronze sources | E02-S03, E03-S03 |
| E05-S02 | Silver and gold models with the real config keys | E05-S01 |
| E05-S03 | dbt tests through Flink snapshot queries | E05-S02 |
| E05-S04 | **GATE** — prove a runnable SCD2 formulation | E03-S02, E05-S02 |
| E05-S05 | SCD2 model and the no-overlap test (AT-009) | E05-S04 |
| E06-S01 | Cost module: observed spend, no rate card (AT-014) | E02-S03 |
| E06-S02 | Session lifecycle and the destroy watchdog | E06-S01 |
| E06-S03 | End-to-end spine, per-hop failures | E04-S03, E05-S02 |
| E06-S04 | Seven ADRs, runbook, architecture, teaching, README | E06-S02 |

## Conventions

- **One story = one mergeable PR.** If it cannot ship alone, it is sized wrong.
- Acceptance criteria are falsifiable by reading a diff or running a command. Many are literally
  `grep` invocations, taken from PLAN.md — they are cheap to run and they catch the exact
  mistakes PLAN.md's trap table warns about.
- Every PLAN.md "Done when" box appears in **exactly one** story, so finishing the backlog
  finishes the plan. Nothing was added beyond PLAN.md, and nothing dropped.
- Stories marked **GATE** can fail and stop their epic. That is their purpose.
- Read PLAN.md's **Traps that cost a session** table before starting any epic. Most criteria here
  exist because of a row in it.

## Reference material

`.claude/` is present and every path PLAN.md names resolves, line anchors included. Two stories
copy content rather than deriving it, so these are the files to open first:

| Story | Copy from |
|---|---|
| E02-S01 | `.claude/kb/confluent/patterns/tableflow-to-iceberg.md:40-51` — the two verbatim IAM action lists |
| E02-S01, E02-S02 | Patterns 1 and 2b of `.claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md` — the HCL |
| E03-S03 | Pattern 2 of the same DESIGN file — the Debezium connector config |
| E04-S01 | `.claude/kb/confluent/patterns/tableflow-to-iceberg.md:18-25` — the order of operations |

Everything else in this backlog is self-contained: the stories restate the facts they depend on,
so a story can be worked without reading the design documents.
