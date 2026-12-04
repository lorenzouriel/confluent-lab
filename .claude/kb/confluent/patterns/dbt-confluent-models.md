# dbt-confluent Models

> **Purpose**: Write dbt models for Confluent Cloud Flink with the config keys the adapter really reads, and keep an upsert model's primary key and bucket key aligned
> **Confidence**: 0.95
> **Source Verified**: 2026-12-04 — dbt-confluent adapter source + docs (primary)

Version-stamped for **`dbt-confluent` v0.6.0** (dbt Core 1.12.x, Python 3.10 to 3.13). Install with
`pip install dbt-confluent`; do not install or upgrade `dbt-core` separately.

## When to Use

- Building silver/gold Flink models as dbt `streaming_table` or `materialized_table` models.
- Setting `changelog.mode`, bucketing, or a primary key on a model without silently losing them.
- Deciding what belongs in dbt versus raw Flink SQL (see Where dbt Fits).

Engine semantics (changelog modes, bucket key rule) are in [cloud-flink](../concepts/cloud-flink.md); not restated here.

## Implementation

Materializations in v0.6.0: `materialized_table`, `streaming_table`, `streaming_source`, `table`,
`view`, `ephemeral`, `function`. `materialized_table` is documented as the standard for continuous
stream processing. **Unsupported:** `incremental`, `snapshot`, `materialized_view`.

### Don't

These forms were in the earlier design and are all wrong:

```sql
{{ config(materialized='streaming_table',
          changelog_mode='upsert',   -- no such key: zero matches in adapter source
          bucket_key='id',           -- no such key: zero matches in adapter source
          primary_key='id') }}       -- not a model config: SILENTLY DROPPED, no error
```

`primary_key` is the dangerous one. The adapter's validator only gathers its own keys (docstring at
`dbt/adapters/confluent/impl.py:926`), so a foreign key is never inspected. The build succeeds and
yields a table with no primary key, which then breaks upsert mode. Also wrong:
`materialized='incremental'`, and a `table`/`view` model carrying `with`.

### Do

Model file, with the real keys:

```sql
{{ config(
    materialized='streaming_table',
    with={'changelog.mode': 'upsert'},                      -- DOT, inside `with`
    distributed_by={'columns': ['id'], 'buckets': 4},       -- DISTRIBUTED BY HASH(id) INTO 4 BUCKETS
    on_schema_drift='fail'
) }}
select id, name, email from {{ ref('bronze_customers') }}
```

Primary key is a dbt **model-level constraint** in `schema.yml`. **You must supply
`expression: "NOT ENFORCED"` yourself** — the adapter does not add it:

```yaml
models:
  - name: silver_customers
    columns:
      - {name: id,    data_type: BIGINT}
      - {name: name,  data_type: STRING}
      - {name: email, data_type: STRING}
    constraints:
      - type: primary_key
        columns: [id]
        expression: "NOT ENFORCED"   # REQUIRED — omit it and Flink rejects the DDL
```

`render_model_constraint` in `dbt/adapters/confluent/impl.py` emits the expression only when you give
one: with `expression=None` the adapter's own unit test pins the output at exactly
`"primary key (id, ts)"`. Flink's grammar is `PRIMARY KEY (column_name, ...) NOT ENFORCED` and
*"the only mode it supports is NOT ENFORCED"* — so the bare form is a parse error, not a warning.
Every working example in the adapter repo supplies `NOT ENFORCED`.

`contract: {enforced: true}` is **not** required for `streaming_table` — its columns always come from
yml, so constraints render unconditionally, and the adapter has a functional regression test covering
a `streaming_table` with a model-level PK and no contract. The enforced contract is a
`materialized_table` requirement.

### The upsert coupling (the main thing readers get wrong)

Cloud Flink rule: *"For upsert mode, the bucket key must be equal to primary key."* The adapter
splits these across two unrelated places, so nothing links them for you:

| Where | Setting | Must agree |
|---|---|---|
| model `config()` | `distributed_by.columns` | = the primary key columns |
| `schema.yml` | `constraints: primary_key.columns` | = `distributed_by.columns` |
| model `config()` | `with={'changelog.mode': 'upsert'}` | upsert makes PK mandatory |

- `distributed_by={'columns': ['id']}` with `primary_key: [id]`: valid.
- `distributed_by` on `tenant_id` with a composite PK `[tenant_id, id]`: **not valid for upsert**; that
  needs `append` or `retract`.
- `distributed_by` is **immutable**: *"cannot be altered without recreating the topic."* On a
  materialized table a change needs `--full-refresh`. Choose columns and bucket count first time.
- Tableflow upsert dedup is per (key, partition); raising buckets later duplicates rows (see
  [tableflow](../concepts/tableflow.md)).

## Configuration

Adapter-owned config keys (closed list): `with`, `distributed_by`, `connector`, `on_schema_drift`,
`statement_name`, `compute_pool_id`, `statement_properties`, `start_mode`, `tableflow`, `language`,
`artifact_id`, `artifact_path`, `path`, `connections`, `ignore_unsupported_config`.

| Key | Applies to | Notes |
|---|---|---|
| `with` | `streaming_table`, `streaming_source`, `materialized_table` | Flink table options; **rejected on `table`, `view`** |
| `distributed_by` | `table`, `streaming_table`, `streaming_source`, `materialized_table` | `{'columns': [...], 'buckets': N}`; `buckets` optional |
| `on_schema_drift` | `streaming_table`, `streaming_source`, `table` | `'fail'` (default) or `'ignore'` |
| `start_mode` | `materialized_table` only | default `RESUME_OR_FROM_BEGINNING` |
| `statement_properties` | `streaming_table`, `materialized_table` | INSERT statement only; DDL options go in `with` |
| `connector` | `streaming_source` | **required** |
| `tableflow` | `table`, `streaming_table`, `streaming_source`, `materialized_table` | needs `table_formats` and `storage` |
| `contract.enforced` | any | standard dbt; needed for PK constraint |

Set an adapter key on a materialization that does not read it and the run **fails naming the key**
(`view` accepts only `statement_name`, `compute_pool_id`, `ignore_unsupported_config`). `ephemeral`
ignores them silently. Foreign keys such as `primary_key` are never inspected. Exempt a key collision
with `ignore_unsupported_config=[...]`. `freshness_interval`, `refresh_mode`, `partition_by` raise a
compile error on `materialized_table`.

`streaming_table` columns come from the yml `columns`, not the SELECT; dbt checks the SELECT matches by
name and type. `streaming_source` bodies are a column list, not a SELECT.

Profile essentials: `type: confluent`, `environment_id`, `dbname` = Kafka cluster **name** (not `lkc-`
id). dbt `database` = environment, `schema` = cluster. The adapter cannot create clusters.

## Example Usage

Tableflow on a model (needs a **global API key** or `auth: oauth`; a Flink key cannot reach Tableflow
APIs; with a scoped key also set `tableflow_api_key`/`tableflow_api_secret` and `database_kafka_cluster_id`):

```sql
{{ config(
    materialized='materialized_table',
    distributed_by={'columns': ['id'], 'buckets': 4},
    tableflow={'table_formats': ['ICEBERG'], 'storage': {'kind': 'Managed'}}
) }}
```

Storage kinds are PascalCase here (`Managed`, `ByobAws`, `AzureDataLakeStorageGen2`,
`GoogleCloudStorage`) versus snake_case Terraform blocks. Removing `tableflow` from a model does **not**
disable it. Changing `storage` disables and re-enables Tableflow, which Confluent may reject for a
while; see [tableflow-to-iceberg](tableflow-to-iceberg.md).

### Where dbt Fits Versus Flink SQL

SCD2 is built as a Flink `streaming_table` using `LEAD`, **not** a dbt `snapshot`. The adapter
marks `snapshot` unsupported: *"dbt snapshots require MERGE/UPDATE operations that Flink does not
support."* A snapshot is a batch diff over mutable rows; streaming SCD2 derives validity ranges from
the changelog as it arrives. The `LEAD` SQL itself is not in the research notes. Changelog semantics:
[flink-sql-changelog-modes](flink-sql-changelog-modes.md).

Testing: unit tests need a prior `dbt run`, break on models that set `alias`, and `--store-failures`
must not be used (a failing test can report `PASS`). "Bounded mode" is not a setting; `execution_mode`
(`streaming_query`, `streaming_ddl`, `snapshot_ddl`, `snapshot`) is set by each materialization.

Cost of continuously running statements: [cost-dimensions](../specs/cost-dimensions.yaml).

## Conflicts and Gaps

- **Resolved against the design:** `changelog_mode`, `bucket_key`, `primary_key` as config keys.
  Evidence: `grep -rn` over the adapter repo, zero matches for the first two; `impl.py:926` for the third.
- **UNVERIFIED:** rendered DDL for a `streaming_table` primary-key constraint (shown only for
  `materialized_table`); the `LEAD` SCD2 SQL; `materialized_table` cost.
- **UNVERIFIED:** whether the earlier-design `streaming_table` choice should become `materialized_table`
  per model; the adapter docs recommend it, the notes do not test upsert zombie-row behaviour here.
- The Confluent launch blog (SECONDARY) lists 3 materializations and calls materialized tables
  roadmap. It is stale; do not cite it for config names. It is also the sole source of "bounded mode".
- `execution_mode` is also readable per model but is primarily a profile setting.

## See Also

- [cloud-flink](../concepts/cloud-flink.md) - changelog modes, bucket key = PK rule, Materialized Tables
- [tableflow](../concepts/tableflow.md) - write mode derived from `cleanup.policy` + `changelog.mode`
- [flink-sql-changelog-modes](flink-sql-changelog-modes.md)
- [tableflow-to-iceberg](tableflow-to-iceberg.md)
- [cost-dimensions](../specs/cost-dimensions.yaml)
