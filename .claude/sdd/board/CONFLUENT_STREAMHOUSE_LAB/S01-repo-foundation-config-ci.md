---
id: S01
feature: CONFLUENT_STREAMHOUSE_LAB
title: "Scaffold the uv workspace, cflab config core and the CI gate"
status: ready
depends_on: []
agent: python-developer
files: [pyproject.toml, libs/cflab/src/cflab/config.py, tests/unit/test_pipeline_spec.py, tests/contracts/test_no_orchestrator.py, .github/workflows/ci.yml]
updated: 2026-12-04
---

## Description

Creates the repository every other story imports into: a `uv` workspace, the installable
`cflab` library with its `pipeline.yml` loader, and a CI job that runs ruff, mypy and pytest
with no cloud credentials. **This is the foundation — no other story can land before this one
merges**, because `cflab.config` is the single entry point for every service, test and script
in the build. It also lands AT-012's no-orchestrator contract test, which depends on nothing
and so has no reason to wait.

## Actual Plan

1. `pyproject.toml` (root) — `uv` workspace declaring members `libs/cflab` and `services/*`.
   Pin `requires-python = ">=3.11"` to match rcd-corp's interpreter
   (`/home/lorenzo/Workspace/Projects/labs/rcd-corp/.venv/lib/python3.11`). Configure `[tool.ruff]`,
   `[tool.mypy]` (`strict = true` for `libs/cflab`) and `[tool.pytest.ini_options]` with markers
   `cloud` and `integration` so cloud-touching tests are opt-in.
2. `libs/cflab/pyproject.toml`, `libs/cflab/src/cflab/__init__.py` — package metadata,
   `__version__ = "0.1.0"`.
3. `libs/cflab/src/cflab/config.py` — two responsibilities, kept separate:
   - `Settings(BaseSettings)` reading env vars: `CONFLUENT_CLOUD_API_KEY`,
     `CONFLUENT_CLOUD_API_SECRET`, `SR_URL`, `SR_API_KEY`, `SR_API_SECRET`, `AWS_REGION`,
     `BUCKET_PREFIX`, `SESSION_BUDGET_USD` (default `25`), `SESSION_ID`.
   - `load_pipeline_spec(path) -> PipelineSpec` parsing `pipelines/*/pipeline.yml`.
     `PipelineSpec` mirrors the DESIGN's Pattern 7 keys exactly: `name`, `source`, `topics`
     (`prefix`, `changelog_mode`, `cleanup_policy`, `retention_ms`), `tables[]`
     (`name`, `primary_key`, `pii_columns`, `silver`, `quality_rules`), `tableflow`.
   - **Translation lives here, not in the YAML.** Add `PipelineSpec.dbt_with()` returning
     `{'changelog.mode': <mode>}` and `PipelineSpec.flink_cleanup_policy()` returning
     `delete | compact | delete-compact`. The lab's `changelog_mode: append` key is *not* a
     vendor key, and `delete,compact` is rejected in Flink DDL — see DESIGN Pattern 7's header
     comment and `.claude/kb/confluent/concepts/tableflow.md:28-30`.
4. `.gitignore` — must exclude `*.tfstate*` **without exception** (ADR-007 consequence), plus
   `.env`, `__pycache__`, `.venv`, `BOARD.html`. `.dockerignore` — excludes `.git`, `.venv`,
   `infra/`, `docs/`. `.env.example` — every var from step 3 with empty values, plus a comment
   that `CONFLUENT_CLOUD_API_KEY` for billing read is a **separate, broader** credential
   (ADR-006 consequence).
5. `tests/conftest.py` — fixtures `settings`, `pipeline_spec`, and a `skip_without_cloud`
   autouse marker guard that skips anything marked `cloud` when `CONFLUENT_CLOUD_API_KEY` is unset.
6. `tests/unit/test_pipeline_spec.py` — pytest, matching no existing idiom (greenfield; this
   file establishes it: plain `def test_*` functions, `pytest.raises` for failures). Cases:
   valid spec round-trips; unknown top-level key rejected; `changelog_mode` outside
   `{append, upsert, retract}` rejected; `dbt_with()` returns the dotted key;
   `flink_cleanup_policy()` returns `delete-compact` (hyphen) and **never** `delete,compact`.
7. `tests/contracts/test_no_orchestrator.py` — AT-012. Two assertions: `glob("**/dag.py")`
   returns empty, and no dependency manifest mentions `airflow` (walk `pyproject.toml` files
   and `requirements*.txt`). Excludes `.venv` and `.claude`.
8. `.github/workflows/ci.yml` — jobs `lint` (ruff check, ruff format --check), `types` (mypy
   libs/cflab), `test` (pytest -m "not cloud and not integration"). No AWS or Confluent secrets
   referenced anywhere in the file.

## Architecture

```
.env / env vars ──┐
                  ├──> cflab.config.Settings ──> every service, test, script
pipelines/*.yml ──┘            │
                               ├─ dbt_with()            -> {'changelog.mode': m}  [S08]
                               └─ flink_cleanup_policy() -> delete-compact        [S03]

CI: ruff ──> mypy ──> pytest -m "not cloud" ──> green, zero credentials
```

## Acceptance Criteria

- [ ] `uv sync` succeeds from a clean clone with no AWS or Confluent credentials present
- [ ] `ruff check .`, `ruff format --check .` and `mypy libs/cflab` all exit 0
- [ ] `pytest -m "not cloud and not integration"` passes and collects at least the two test
      files named above
- [ ] `PipelineSpec.flink_cleanup_policy()` returns `delete-compact` for a combined policy, and
      a test asserts the comma form `delete,compact` is never produced
- [ ] `test_no_orchestrator.py` passes and would fail if a file named `dag.py` were added
      anywhere outside `.venv`
- [ ] `.gitignore` matches `*.tfstate*`, verified by `git check-ignore -v infra/x.tfstate`
- [ ] `ci.yml` references zero secrets (grep for `secrets.` returns nothing)
- [ ] Zero new runtime dependencies beyond `pydantic`, `pydantic-settings` and `pyyaml`
