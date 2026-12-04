# Flink SQL Changelog Modes for a Medallion Topic Pipeline

> **Purpose**: Applied Cloud Flink SQL for bronze/silver/gold Kafka topics, choosing `changelog.mode` per layer
> **Confidence**: 0.90 (the SCD2 layer has no verified runnable implementation — see its sketch)
> **Source Verified**: 2026-12-04 — docs.confluent.io (primary, web fetch)

## When to Use

- Building bronze, silver, gold and SCD2 **Kafka topics** with Confluent Cloud Flink, with Tableflow downstream.
- Choosing `changelog.mode`, primary key and bucket key together, before the first row is written.

Mode semantics: [concepts/cloud-flink.md](../concepts/cloud-flink.md). OSS-vs-Cloud syntax:
[reference/oss-flink-divergences.md](../reference/oss-flink-divergences.md). Not restated here.

## Implementation

### Mode per layer

| Layer (Kafka topic) | `changelog.mode` | `cleanup.policy` | Why |
|---|---|---|---|
| Bronze | `append` | `delete` | Immutable facts; the Tableflow-valid pair |
| Silver | `upsert` | `compact` | Latest row per key |
| SCD2 | `append` | `delete` | History rows are facts; nothing is updated in place |
| Gold | `upsert` | `compact` | Aggregates update per key |

Tableflow write mode is **derived**, not set. It comes from `cleanup.policy` plus `changelog.mode`:

> *"Tableflow can operate in two distinct write modes, APPEND and UPSERT. The Tableflow write mode is determined by a combination of your topic's Apache Kafka cleanup.policy and Flink changelog.mode."*

The documented pairs are `delete`+`append` -> APPEND, `compact`+`upsert` -> UPSERT, and `delete,compact`+`upsert` -> UPSERT.
So the two settings in the table are the only lever. See [concepts/tableflow.md](../concepts/tableflow.md).

**`retract` is a dead end for the Iceberg path: Tableflow cannot materialize it.** A Debezium envelope on an
uncompacted topic defaults to `retract`, so declare bronze `append` explicitly. That is required, not stylistic.

### Bronze: pin the mode

```sql
-- Bronze topic is written by Connect (cleanup.policy=delete); Flink exposes it as an inferred table.
-- No CREATE TABLE needed. Pin the mode so a detected Debezium envelope cannot make it retract.
ALTER TABLE `bronze_customers` SET ('changelog.mode' = 'append');
```

### Silver: upsert, bucket key = PK

```sql
CREATE TABLE silver_customers (
  id    BIGINT,
  name  STRING,
  email STRING,
  PRIMARY KEY (id) NOT ENFORCED
) DISTRIBUTED BY HASH(id) INTO 4 BUCKETS
WITH ('changelog.mode' = 'upsert');   -- kafka.cleanup-policy defaults to compact for upsert tables

INSERT INTO silver_customers SELECT id, name, email FROM bronze_customers;
```

> *"For upsert mode, the bucket key must be equal to primary key."*

**Custom partitioning with a PK is UNSUPPORTED in upsert mode.** You give up control of partitioning: the Kafka
message key *is* the PK. Upsert also makes a PK mandatory; there is no keyless upsert.

### Don't

```sql
-- Upsert + bucket key that is only a SUBSET of the PK: violates the upsert rule.
-- (Exact error text is not in the docs: UNVERIFIED.)
CREATE TABLE gold_orders (
  tenant_id BIGINT, order_id BIGINT, amount DECIMAL(18,2),
  PRIMARY KEY (tenant_id, order_id) NOT ENFORCED
) DISTRIBUTED BY HASH(tenant_id) INTO 4 BUCKETS
WITH ('changelog.mode' = 'upsert');
```

### Do

```sql
-- Option 1: keep upsert, bucket on the whole PK.
CREATE TABLE gold_orders (
  tenant_id BIGINT, order_id BIGINT, amount DECIMAL(18,2),
  PRIMARY KEY (tenant_id, order_id) NOT ENFORCED
) DISTRIBUTED BY HASH(tenant_id, order_id) INTO 4 BUCKETS
WITH ('changelog.mode' = 'upsert');

-- Option 2: need hash-by-tenant_id? Then it cannot be upsert. Append allows a PK subset
-- (and an explicit mode, because a declared PK otherwise defaults the table to upsert).
CREATE TABLE gold_orders_by_tenant (
  tenant_id BIGINT, order_id BIGINT, amount DECIMAL(18,2),
  PRIMARY KEY (tenant_id, order_id) NOT ENFORCED
) DISTRIBUTED BY HASH(tenant_id) INTO 4 BUCKETS
WITH ('changelog.mode' = 'append');
```

### Gold: upsert aggregate

```sql
CREATE TABLE gold_customer_totals (
  customer_id BIGINT, order_count BIGINT, total DECIMAL(18,2),
  PRIMARY KEY (customer_id) NOT ENFORCED
) DISTRIBUTED BY HASH(customer_id) INTO 4 BUCKETS
WITH ('changelog.mode' = 'upsert');

INSERT INTO gold_customer_totals
SELECT customer_id, COUNT(*), SUM(amount) FROM silver_orders GROUP BY customer_id;
```

### SCD2: append, via `LEAD`

The project builds SCD2 as a Flink `streaming_table` using `LEAD` in `append` mode, **not** a dbt `snapshot`
(`snapshot` is unsupported by the adapter; see [patterns/dbt-confluent-models.md](dbt-confluent-models.md)).

```sql
-- SKETCH, EXPECTED TO FAIL AS WRITTEN. Two documented reasons from the OVER-aggregation reference:
-- Flink "only supports CURRENT ROW as the upper boundary", so LEAD cannot look forward; and
-- ORDER BY needs an ascending TIME ATTRIBUTE, not the plain column used below. (LAG ships a
-- streaming example; LEAD none.) Kept as the shape of the intent — build SCD2 from LAG over
-- $rowtime instead, and validate before relying on it.
CREATE TABLE customers_scd2 (
  id BIGINT, name STRING, valid_from TIMESTAMP_LTZ(3), valid_to TIMESTAMP_LTZ(3)
) WITH ('changelog.mode' = 'append');   -- no PK: keeps append, avoids the upsert default

INSERT INTO customers_scd2
SELECT id, name, ts AS valid_from,
       LEAD(ts) OVER (PARTITION BY id ORDER BY ts) AS valid_to
FROM bronze_customers;                  -- read the append-only source, not upsert silver
```

Reading bronze rather than silver is **inference**: an upsert source yields updates, which an append table
cannot take. It is not quoted from the docs.

## Configuration

| Setting | Default | Description |
|---------|---------|-------------|
| `changelog.mode` | inferred: `append` / `upsert` (compacted) / `retract` (Debezium, uncompacted). Manual: no PK `append`, PK `upsert` | Exactly `append`, `upsert`, `retract` |
| `connector` | `confluent` | The only connector for Kafka-backed tables |
| `DISTRIBUTED BY ... INTO n BUCKETS` | hash by PK; 6 buckets if `n` omitted | Buckets map 1:1 to Kafka partitions |
| `kafka.cleanup-policy` | `compact` for upsert, `delete` otherwise | Half of the Tableflow write-mode derivation |
| `PRIMARY KEY ... NOT ENFORCED` | none | Only `NOT ENFORCED` exists; one per statement |
| `WATERMARK` | `SOURCE_WATERMARK()` on `$rowtime`, 180 ms | Automatic; a custom strategy is still valid |
| `sql.snapshot.mode` | unset | `now` for snapshot inspection (always `AS OF NOW()`) |

## Example Usage

### Don't: drop a key from an upsert table

```sql
-- Looks like it removes the key. On an upsert table it KEEPS the key and renames
-- the constraint to PRIMARY. Dropping the constraint named PRIMARY succeeds with no effect.
ALTER TABLE silver_customers DROP CONSTRAINT `PK_id`;
```

> *"On an append or retract table, DROP CONSTRAINT removes the primary key. On an upsert table, it keeps the key and renames the constraint to PRIMARY."*

### Do: switch to retract first

```sql
SHOW CREATE TABLE silver_customers;   -- read the constraint name and 'changelog.mode'
ALTER TABLE silver_customers SET ('changelog.mode' = 'retract');
ALTER TABLE silver_customers DROP CONSTRAINT `PRIMARY`;   -- PRIMARY is reserved: back-quote it
```

This is the documented procedure, but it leaves a `retract` table, which Tableflow cannot materialize.
Switching back to `upsert` silently re-creates a PK on the bucket key, named `PRIMARY`.
Adding a PK with `ALTER TABLE` changes neither distribution nor mode, so declare keys in `CREATE TABLE`.

### A mode flip reinterprets history

> *"Already existing records in the Kafka topic are treated as insertions."*

`SET ('changelog.mode' = ...)` rewrites nothing on the topic; it changes how existing records are read.
Going back to `append`, retractions (-U, -D) appear as plain insertions.

### Don't: OSS forms that FAIL on Cloud

```sql
-- OSS Flink only. Invalid on Confluent Cloud (see reference/oss-flink-divergences.md):
--   'connector' = 'kafka' | 'upsert-kafka' | 'iceberg'     'format' = 'debezium-json'
--   topic / properties.* / sink.delivery-guarantee options (a custom WATERMARK is FINE)
```

## Conflicts and Gaps

- **Write mode is a one-way door.** It cannot change while Tableflow is enabled: disable Tableflow, change Kafka or Flink config, re-enable — which creates a new table. Get the pair right before first materialization.
- **Partition count is pinned.** Upsert Tableflow tables key on (message key, partition); raising partitions on a
  compacted topic creates duplicate rows. Set `INTO n BUCKETS` once.
- **Debezium envelope is not natively supported by Tableflow.** Use a decode layer with `changelog.mode='upsert'`, or connector `after.state.only=true` (this lab's route).
- **The SCD2 `LEAD` sketch is expected to fail** for two documented reasons (see its comment); this
  layer has no verified runnable implementation. UNVERIFIED: the error text for bucket key != PK.
- **Upsert costs more than append** on Tableflow (an extra recurring "index data processed" charge). Rates UNVERIFIED.
- **Compaction is not observable** in a short session on Basic (minimum `max.compaction.lag.ms` is 7 days); upsert
  semantics are, compaction occurring is not.

## See Also

- [concepts/cloud-flink.md](../concepts/cloud-flink.md) — changelog mode semantics and defaults
- [concepts/tableflow.md](../concepts/tableflow.md) — write-mode derivation
- [reference/oss-flink-divergences.md](../reference/oss-flink-divergences.md) — OSS forms that fail here
- [patterns/tableflow-to-iceberg.md](tableflow-to-iceberg.md) — enabling materialization
- [patterns/dbt-confluent-models.md](dbt-confluent-models.md) — `with={'changelog.mode': ...}` and `distributed_by`
