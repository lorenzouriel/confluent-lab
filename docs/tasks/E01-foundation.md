# E01 — Foundation

> **Goal:** a repository that lints, type-checks and tests green from a clean clone with **no
> credentials**, exposing the one config entry point every later story imports.
> **Depends on:** nothing. **Stories:** 3. **Source:** PLAN.md Phase 1.

PLAN.md opens Phase 1 with "everything imports `cflab.config`, so this lands first". This epic is
that, plus the one acceptance test that depends on nothing (AT-012) rather than making it wait.

**Epic done when** all four of PLAN.md Phase 1's boxes are ticked, distributed below.

---

## E01-S01 — uv workspace, tooling config, ignore rules

**Files:** `pyproject.toml`, `libs/cflab/pyproject.toml`, `.gitignore`
**Depends on:** — &nbsp;·&nbsp; **Source:** PLAN.md Phase 1, bullets 1 and 3

### Plan

1. Root `pyproject.toml` as a **uv workspace**. `requires-python = ">=3.11"` — PLAN.md states
   this and notes it matches rcd-corp.
2. **ruff** configured, and **mypy strict scoped to `libs/cflab`** specifically, not repo-wide.
   PLAN.md is precise about the scope: service and test code is not held to strict typing.
3. Register pytest markers **`cloud`** and **`integration`**, wired so that cloud tests are
   **opt-in**. The practical form is a default `-m "not cloud and not integration"` in
   `addopts`, matching the invocation PLAN.md gives for CI in bullet 5.
4. `libs/cflab/pyproject.toml` — installable package metadata, so `cflab` can be imported by the
   services and tests that follow.
5. `.gitignore` — `*.tfstate*` **with no exception**, `.env`, `.venv`. PLAN.md attributes the
   no-exception rule to ADR-007; Terraform state arrives in E02 and carries secrets in cleartext,
   so this precedes it rather than following it.

### Done when

- [ ] `uv sync` works from a clean clone with no credentials *(PLAN Phase 1, box 1)*
- [ ] `git check-ignore -v infra/x.tfstate` matches *(PLAN Phase 1, box 4)*
- [ ] A bare `pytest` run collects no `cloud` or `integration` tests
- [ ] mypy strictness applies to `libs/cflab` and not to `tests/`

---

## E01-S02 — `cflab.config`: settings, spec loader, vendor translation

**Files:** `libs/cflab/src/cflab/config.py`, plus its unit test
**Depends on:** E01-S01 &nbsp;·&nbsp; **Source:** PLAN.md Phase 1, bullet 2

### Plan

1. `Settings(BaseSettings)` for env vars, and `load_pipeline_spec()` for
   `pipelines/*/pipeline.yml`. Both must work offline — no cloud call on import or construction,
   or the no-credentials criterion in E01-S01 cannot hold.
2. **Translation lives here, not in YAML.** PLAN.md states this as a rule and gives both
   functions:
   - `dbt_with()` → `{'changelog.mode': m}`
   - `flink_cleanup_policy()` → `delete | compact | delete-compact`
   The lab's `changelog_mode` key is the lab's own vocabulary, **not a vendor key**. Keeping the
   conversion in one tested function is what stops a lab key reaching a vendor API — and PLAN.md's
   trap table records the specific failure: `delete,compact` is the **Kafka** property spelling
   and is rejected inside Flink DDL, where it must be `delete-compact`.
3. The unit test is where the comma form is pinned as impossible, not merely unused.

### Done when

- [ ] `flink_cleanup_policy()` returns `delete-compact`, and a test asserts the comma form
      `delete,compact` is never produced *(PLAN Phase 1, box 3)*
- [ ] `dbt_with()` returns the dotted key nested as PLAN.md writes it, not a flat key
- [ ] Both functions are covered by tests that need no database and no credentials

---

## E01-S03 — CI gate and the no-orchestrator contract

**Files:** `tests/contracts/test_no_orchestrator.py`, `.github/workflows/ci.yml`
**Depends on:** E01-S01 &nbsp;·&nbsp; **Source:** PLAN.md Phase 1, bullets 4 and 5

### Plan

1. `tests/contracts/test_no_orchestrator.py` — **AT-012**: zero `dag.py`, no Airflow in any
   manifest. PLAN.md lists Airflow under permanently-out scope, so this enforces a scope
   boundary rather than a code property. It needs nothing else to exist, which is why it lands
   in Phase 1 rather than with the other contract tests.
2. `.github/workflows/ci.yml` — ruff, mypy, `pytest -m "not cloud and not integration"`, exactly
   the three steps PLAN.md names.
3. **`ci.yml` must reference zero secrets.** PLAN.md makes this a criterion, and it follows from
   the markers in E01-S01: if cloud tests are opt-in and CI does not opt in, CI needs no keys.
   Add a grep step inside the workflow that fails on `secrets.`, so the property is enforced
   rather than trusted — otherwise the first person to "fix" a skipped test by adding credentials
   silently removes it.

### Done when

- [ ] ruff + mypy + pytest green in CI; `ci.yml` references zero secrets *(PLAN Phase 1, box 2)*
- [ ] The zero-secrets property is asserted by a step inside the workflow, not by review
- [ ] `test_no_orchestrator.py` **fails** when a `dag.py` is added anywhere — verified once
      deliberately, since a contract test that cannot fail proves nothing
