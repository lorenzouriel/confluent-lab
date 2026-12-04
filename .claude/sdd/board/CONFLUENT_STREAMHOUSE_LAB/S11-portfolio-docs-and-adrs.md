---
id: S11
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Write the portfolio documentation and extract the ADRs"
status: backlog
depends_on: [S07, S08, S10]
agent: code-documenter
files: [README.md, docs/ARCHITECTURE.md, docs/RUNBOOK.md, docs/TEACHING.md, docs/decisions/001-basic-cluster-tier.md]
updated: 2026-12-04
---

## Description

The lab's purpose is learning and portfolio, so the documentation is deliverable, not packaging.
Extracts the seven ADRs into standalone decision records, writes the runbook that makes a session
survivable, and the teaching narrative that names what Tableflow does on your behalf. Lands last
because a runbook written before the two-pass IAM apply and the watchdog exist would be fiction.

## Actual Plan

1. `docs/decisions/00{1..5}-*.md` — extract ADR-001 through ADR-005 from
   `.claude/sdd/features/DESIGN_CONFLUENT_STREAMHOUSE_LAB.md`, one file each, preserving Context /
   Choice / Rationale / Alternatives Rejected / Consequences. **Carry the `Amended` row** on
   ADR-002, ADR-003 and ADR-004: each was corrected at DESIGN v1.1 and an extraction that drops
   the amendment reintroduces the original error. Add `006-credit-guardrail.md` and
   `007-terraform-state.md` so all seven are extracted, not five.
2. `docs/RUNBOOK.md` — session lifecycle, and five things that will otherwise cost a session:
   - **The two-pass IAM apply** (S07): the provider integration exports the trust-policy values
     the role needs, so pass 1 creates it and pass 2 re-applies the persistent tier.
   - **The persistent-tier bootstrap** (ADR-007): the S3 backend lives in the bucket the stack
     creates, so the first apply is local, then `terraform init -migrate-state`.
   - **Source idleness, not late data** (S09): watermarks appear stuck on a quiet topic because
     progressive idleness detection is on by default, 10 s rising to 5 min.
   - **Background Flink statements bill continuously** (S10): `make down` must delete statements.
   - **The generate-vs-CDC guard** (AT-016, S04): re-running `generate` against a live CDC stream
     fakes a second insert wave. The `.seeded` guard file is what prevents it.
   - Recovery: what to do when the watchdog fires mid-session.
3. `docs/ARCHITECTURE.md` — the design in reader form with the ASCII diagram. State plainly
   which parts are **irreversible**: Tableflow's storage type, bucket and write mode per topic,
   and the Stream Governance upgrade.
4. `docs/TEACHING.md` — narrative order, and honest about the boundary of what was learned:
   name what Tableflow does **on your behalf** (compaction, snapshot expiry) versus what it is
   **not confirmed** to do (orphan-file removal, which the docs mention only as a Glue optimizer
   you must not enable). Note that compaction cannot be observed in a session — Basic's minimum
   `max.compaction.lag.ms` is 7 days — so the lab demonstrates upsert *semantics*, not compaction
   occurring. A teaching doc that overclaims is worse than one that omits.
5. `README.md` — portfolio front door: what it is, the architecture diagram, a quickstart that
   works from a clean clone, the cost ceiling stated up front, and a link to
   `CONFLUENT_VS_OSS.md` as M3 future work.
6. Component READMEs are owned by their own stories (S04, S06, S08, S05) and are **not**
   rewritten here — this story only cross-links them from `ARCHITECTURE.md`.
7. `pipelines/README.md` — no `dag.py` anywhere, and why: the orchestration-free claim is an
   AT-012 contract test, so the prose must match the test rather than restate the aspiration.

## Architecture

```
DESIGN v1.1 (7 ADRs, 3 with Amended rows)
     │  extract, preserving amendments
     ▼
docs/decisions/001..007.md
     │
     ├──> docs/ARCHITECTURE.md ──> README.md  (portfolio front door)
     │         │
     │         └─ cross-links: platform/, pipelines/, warehouse/, services/ READMEs
     │            (owned by S04/S06/S08/S05, not rewritten here)
     │
     ├──> docs/RUNBOOK.md   [2-pass IAM, backend bootstrap, idleness, bg statements, seed guard]
     └──> docs/TEACHING.md  [what Tableflow does FOR you vs what is UNCONFIRMED]
```

## Acceptance Criteria

- [ ] All **seven** ADRs are extracted as individual files, not five
- [ ] The `Amended` row survives extraction for ADR-002, ADR-003 and ADR-004 — verified by grep
- [ ] `RUNBOOK.md` documents the two-pass IAM apply, the backend bootstrap, source idleness,
      background-statement billing and the seed guard, each with the symptom a reader would see
- [ ] `TEACHING.md` distinguishes confirmed Tableflow maintenance (compaction, snapshot expiry)
      from unconfirmed (orphan-file removal) and states that compaction is not observable on Basic
- [ ] `README.md` quickstart is executable from a clean clone and names the $25 session ceiling
      above the fold
- [ ] No ADR file contradicts DESIGN v1.1 — checked by diffing the Choice section of each
      extraction against its source
- [ ] `pipelines/README.md`'s orchestration-free claim matches what
      `tests/contracts/test_no_orchestrator.py` actually asserts
- [ ] No component README is duplicated here; `ARCHITECTURE.md` links to them instead
