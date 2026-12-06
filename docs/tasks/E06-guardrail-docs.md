# E06 — Guardrail + docs

> **Goal:** make the lab survivable — a watchdog that cannot overspend, a spine test that says
> which hop broke, and documentation that does not overclaim.
> **Depends on:** E01–E05. **Stories:** 4. **Source:** PLAN.md Phase 6.

This epic lands late because a watchdog can only be trusted once there is a real footprint for it
to destroy, and a runbook written before the two-pass IAM apply exists would be fiction.

**Epic done when** all nine of PLAN.md Phase 6's boxes are ticked, distributed below.

> **Background, not input:** `.claude/kb/confluent/specs/cost-dimensions.yaml` records which
> Confluent rates were verified and which were not. Read it to understand *why* E06-S01 imports
> no rate, but import nothing from it — the decision PLAN.md states is to key the guardrail off
> observed spend alone.

---

## E06-S01 — Cost module: observed spend, no rate card

**Files:** `libs/cflab/src/cflab/cloud/cost.py`, `tests/unit/test_cost_model.py`
**Depends on:** E02-S03 &nbsp;·&nbsp; **Source:** PLAN.md Phase 6, "The guardrail must not key off a rate card"

### Plan

1. PLAN.md sets the constraint before the implementation: **most Confluent dollar rates are
   unverified** — all Kafka Basic rates, all three Tableflow rates, the per-rule governance
   rate. So `cost.py` reads **observed spend from the billing API** plus a **hard 4-hour wall
   clock**, and **predicts nothing**. **Import no rate constant.**
   A guardrail built on an unverified rate card fails in the one direction that matters: it
   under-predicts and lets the trial drain.
2. Two independent breach conditions, either sufficient: session budget exceeded, or 4 hours
   elapsed. The wall clock is what catches the real failure — a session left running overnight,
   where spend accrues precisely because nobody is watching the number.
3. `--enforce` destroys the **ephemeral** stack only. The persistent tier holds the Iceberg data
   and must never be in its reach.
4. **Log loudly and write a recovery note naming `make up && make seed` *before* destroying.**
   PLAN.md requires the ordering and makes it a criterion, because the watchdog can fire
   mid-work on a misconfigured budget and the note is the only thing that turns that from data
   loss into a two-minute restart.
5. `tests/unit/test_cost_model.py` — **AT-014**, offline. The boundary case is called out
   explicitly by PLAN.md: spend **equal** to budget is **not** a breach. And `--enforce` must
   call destroy **zero** times when there is no breach, which is the assertion that stops a
   watchdog that destroys on every tick.

### Done when

- [ ] `cost.py` imports no rate constant; a grep for a currency literal in `libs/cflab/` is empty
      *(PLAN Phase 6, box 1)*
- [ ] Spend **equal** to budget is **not** breached — explicit boundary test
      *(PLAN Phase 6, box 2)*
- [ ] 4 hours elapsed breaches **even at zero spend** *(PLAN Phase 6, box 3)*
- [ ] `--enforce` calls destroy exactly **once** on breach and **zero** times otherwise
      *(PLAN Phase 6, box 4)*
- [ ] The recovery note is written **before** destroy — asserted by **ordering**, not presence
      *(PLAN Phase 6, box 5)*
- [ ] `--enforce` cannot target the persistent tier

---

## E06-S02 — Session lifecycle and the destroy watchdog

**Files:** `Makefile` (extends E03-S01), watchdog wiring (cron or systemd timer)
**Depends on:** E06-S01 &nbsp;·&nbsp; **Source:** PLAN.md Phase 6, "Three layers (ADR-006)"

### Plan

1. Three layers, per PLAN.md: **billing alerts at 60%/85%**; a **cost reminder printed on every
   `make` invocation**; and the `--enforce` watchdog from E06-S01 on a cron or systemd timer.
2. Extend E03-S01's Makefile at its marker: `mutate`, `cost`, `test`, and the ephemeral destroy.
   `make up` writes the session deadline the watchdog reads.
3. **Every `make` target prints the reminder, including `make help`.** PLAN.md names `make help`
   specifically — the target someone runs when they do not yet know what they are doing is
   exactly where the running cost should be visible.
4. **`make down` must delete Flink *statements*, not just the pool.** PLAN.md's trap table gives
   the reason: a **background** statement has no documented idle-stop and **bills continuously**
   and silently. A foreground statement stops after 5 minutes; a background one never does, so
   destroying the pool while statements persist is the expensive mistake this criterion prevents.
5. Document, do not try to guard, the two blind spots PLAN.md names: background statements, and
   **BYOS S3 spend, which lands on AWS outside the $25 Confluent ceiling** and is invisible to
   any Confluent-side watchdog.

### Done when

- [ ] Every `make` target prints the cost reminder, **including `make help`**
      *(PLAN Phase 6, box 6)*
- [ ] `make down` deletes Flink **statements**, not just the pool —
      `list_flink_statements()` empty afterwards *(PLAN Phase 6, box 7)*
- [ ] `make up` writes the session deadline the watchdog reads
- [ ] Billing alerts exist at 60% and 85%
- [ ] Both watchdog blind spots are documented where a session operator will see them

---

## E06-S03 — End-to-end spine, per-hop failures

**Files:** `tests/e2e/test_spine.py`
**Depends on:** E04-S03, E05-S02 &nbsp;·&nbsp; **Source:** PLAN.md Phase 6, "Then the E2E spine"

### Plan

1. One chain, four hops: **mutate → bronze → silver → Iceberg**.
2. **Each hop gets its own failure message.** PLAN.md's reason is the whole design of the test:
   "a single opaque timeout on a four-hop chain is not debuggable". A failure must say which hop
   stalled, because the four hops have four entirely different causes and fixes.
3. Bound each poll. The Iceberg hop in particular should reuse E04-S03's 2× freshness window
   rather than inventing a new timeout.
4. Mark `integration` and `cloud`, so the default suite stays offline — this is the slowest test
   in the repo and needs a live stack.

### Done when

- [ ] `test_spine.py` names the failing hop for **each of the four hops** — verified by forcing
      one to fail *(PLAN Phase 6, box 8)*
- [ ] Every hop poll is bounded, and the Iceberg hop reuses the 2× freshness window
- [ ] The spine test skips cleanly with no credentials

---

## E06-S04 — Seven ADRs, runbook, architecture, teaching, README

**Files:** `docs/decisions/00{1..7}-*.md`, `docs/RUNBOOK.md`, `docs/ARCHITECTURE.md`,
`docs/TEACHING.md`, `README.md`
**Depends on:** E06-S02 &nbsp;·&nbsp; **Source:** PLAN.md Phase 6, "Docs"

### Plan

1. **Extract all seven ADRs, not five**, and **keep the `Amended` rows on ADR-002/003/004**.
   PLAN.md states the stakes directly: "an extraction that drops them reintroduces the original
   error". Those three were corrected after review; an extraction that silently reverts to the
   original decision is worse than no extraction, because it carries authority.
2. **`RUNBOOK.md` must name the five session-costing traps.** Draw them from PLAN.md's trap
   table, and give each the **symptom** a reader would actually see — someone reaching for the
   runbook has a symptom, not a cause.
3. `ARCHITECTURE.md` — the design in reader form. State plainly what is **irreversible**:
   Tableflow's storage type, bucket and write mode per topic, and the Stream Governance upgrade.
4. **`TEACHING.md` must distinguish what Tableflow does for you — compaction, snapshot expiry —
   from what is unconfirmed: orphan-file removal.** PLAN.md draws the line. A teaching document
   that overclaims is worse than one that omits, because the reader cannot tell which claims to
   re-check. Add PLAN.md's related point: compaction is **not observable in a session**, so the
   lab demonstrates upsert *semantics*, not compaction occurring.
5. `README.md` — portfolio front door: what it is, the architecture diagram, a quickstart that
   works from a clean clone, and the **$25 session ceiling stated above the fold**.
6. Component READMEs belong to their own epics. Cross-link them; do not restate them.

### Done when

- [ ] **All seven** ADRs extracted; `Amended` rows **survive** — verified by grep
      *(PLAN Phase 6, box 9)*
- [ ] `RUNBOOK.md` names five session-costing traps, each with its **symptom**
- [ ] `TEACHING.md` separates confirmed Tableflow behaviour from unconfirmed, and states that
      compaction is not observable in a session
- [ ] `README.md` quickstart runs from a clean clone and names the $25 ceiling above the fold
- [ ] No ADR extraction contradicts PLAN.md
