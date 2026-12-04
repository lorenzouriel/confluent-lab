---
id: S04
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Stand up Postgres with CDC prerequisites and the rcd-corp generator"
status: backlog
depends_on: [S01]
agent: shell-script-specialist
files: [compose.yaml, platform/0-sources/postgres/init/01_publication.sql, platform/0-sources/postgres/init/02_replica_identity.sql, platform/0-sources/generator/entrypoint.sh, Makefile]
updated: 2026-12-04
---

## Description

Brings up the local source plane: Postgres seeded with rcd-corp data, with the three CDC
prerequisites in place before any connector exists. Without `REPLICA IDENTITY FULL` the
`before` images that AT-005 asserts on simply are not emitted, so this must land before S06.
Prerequisite for S05 (which mutates these rows) and S06 (which reads their WAL).

## Actual Plan

1. `platform/0-sources/postgres/init/01_publication.sql` — `CREATE PUBLICATION rcd_publication`
   over the **16** tables returned by `rcd_data.routing.tables_for("postgres")`
   (`/home/lorenzo/Workspace/Projects/labs/rcd-corp/rcd_data/routing.py:137`): campaigns, customers, employees, invoices, leads,
   order_items, orders, payments, products, purchase_orders, returns, shipments, stores,
   suppliers, tickets, warehouses. Verified to exclude the 3 `LOADTEST_ONLY` tables at
   `routing.py:50`. List them explicitly rather than `FOR ALL TABLES`, so a new rcd-corp table
   cannot silently enter the lab.
2. `02_replica_identity.sql` — `ALTER TABLE ... REPLICA IDENTITY FULL` for all 16.
   **This is what makes AT-005 and AT-006 possible**: without it Postgres emits only the primary
   key in `before`, and `delete.handling.mode = rewrite` has nothing to rewrite from.
3. `03_debezium_role.sql` — role with `REPLICATION` and `SELECT` only, no DDL, no write
   (DEFINE's least-privilege constraint). Grant `USAGE` on schema `public` and `SELECT` on the
   16 tables, not on the schema wholesale.
4. `platform/0-sources/generator/Dockerfile` — installs `rcd-data` **from the local path,
   unmodified**: `pip install -e /opt/rcd-corp`. rcd-corp is mounted read-only in compose; AT-013
   asserts it stays untouched, so the image must not copy-and-patch it.
5. `platform/0-sources/generator/entrypoint.sh` — `generate` once then `stream` in a loop, with
   a **guard file** (`/var/lib/rcd/.seeded`) so a container restart does not re-seed. The guard
   is AT-016's generate-vs-CDC concern: re-running `generate` against a live CDC topic produces a
   second full insert wave that looks like real traffic. `set -euo pipefail`; trap SIGTERM to
   exit the stream loop cleanly.
6. `compose.yaml` — services `postgres` (init scripts mounted to
   `/docker-entrypoint-initdb.d/` so they run in filename order), `generator`. Mount
   `/home/lorenzo/Workspace/Projects/labs/rcd-corp` read-only at `/opt/rcd-corp`. Healthcheck on Postgres with `pg_isready`; the
   generator `depends_on: postgres: condition: service_healthy`. Set
   `wal_level=logical`, `max_replication_slots=4`, `max_wal_senders=4` via `command:`.
7. `Makefile` — **minimal version in this story**: `up`, `down`, `seed`, `ps`, `logs`.
   S10 extends it with `mutate`, `cost`, `test` and the cost reminder; leave a
   `# extended by S10` marker comment where those targets go. `.PHONY` on every target.
8. `platform/0-sources/README.md` — why each of the three SQL files exists, written so the
   `REPLICA IDENTITY` reason is unmissable.

## Architecture

```
make up
  │
  ├─> postgres  [wal_level=logical, max_replication_slots=4]
  │     └─ initdb.d/ 01_publication.sql  -> PUBLICATION over exactly 16 tables
  │                  02_replica_identity -> REPLICA IDENTITY FULL  [enables `before` -> AT-005/006]
  │                  03_debezium_role    -> REPLICATION + SELECT only
  │
  └─> generator  (rcd-data installed -e from /opt/rcd-corp, mounted :ro)
        └─ entrypoint.sh: .seeded guard ? skip generate : generate ; then stream loop
                                   ▲
                      AT-016: re-running generate would fake a second insert wave
```

## Acceptance Criteria

- [ ] `make up` reaches a healthy Postgres and the generator seeds without manual steps
- [ ] `SELECT count(*) FROM pg_publication_tables WHERE pubname='rcd_publication'` returns
      exactly **16**
- [ ] `SELECT relreplident FROM pg_class` is `f` (FULL) for all 16 tables, and a query proves it
- [ ] The Debezium role can `SELECT` and replicate but a write attempt fails with a permission error
- [ ] Restarting the generator container does **not** re-run `generate` (guard file honoured),
      verified by row counts unchanged
- [ ] `/home/lorenzo/Workspace/Projects/labs/rcd-corp` is mounted read-only and `git -C /home/lorenzo/Workspace/Projects/labs/rcd-corp status --porcelain` is
      empty after `make up` (pre-check for AT-013)
- [ ] `make down` removes containers and volumes; a following `make up` re-seeds from scratch
- [ ] Makefile carries the `# extended by S10` marker and no `mutate`/`cost` targets yet
