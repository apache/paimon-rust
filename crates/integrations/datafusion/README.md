<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Apache Paimon DataFusion Integration

[![crates.io](https://img.shields.io/crates/v/paimon-datafusion.svg)](https://crates.io/crates/paimon-datafusion)
[![docs.rs](https://img.shields.io/docsrs/paimon-datafusion.svg)](https://docs.rs/paimon-datafusion/latest/paimon_datafusion/)

This crate contains the integration of [Apache DataFusion](https://datafusion.apache.org/) and [Apache Paimon](https://paimon.apache.org/).

## Spark-compatible functions

`SQLContext` enables the matching `datafusion-spark` function packages and Spark
EXTRACT/SUBSTRING expression planner by default. Spark functions replace native
functions with the same name; application registrations made afterward take
priority. Paimon-specific Variant functions, metadata SQL and compatibility
extensions remain available.

Additional adapters cover binary length and slicing. The separate `split_index`
extension follows Flink's zero-based contract.

The [SQL guide](../../../docs/rust/pages/sql.md#spark-compatible-functions) describes
the supported subset and migration differences, including legacy `size(NULL)`
behavior, ANSI remainder handling and date-difference result types. This package
does not provide every Spark SQL syntax or cast mode.

## Reading external files

`SQLContext` registers `read_files(path, format => ..., ...)` for CSV, Parquet,
JSON/NDJSON, TEXT and binary files by default. It reuses the session's Catalog
and table FileIO routes like blob reads, then configured DataFusion object stores
or default Paimon FileIO. Storage/process permissions apply. See the
[SQL guide](../../../docs/rust/pages/sql.md#reading-files-with-read_files) for the
Databricks-compatible subset, named options and metadata differences.

## External engine snapshots

Implement `TableEngineResolver::resolve_table_snapshot` to support
`VERSION AS OF <snapshot_id>` on external data tables (integer IDs only), and
`resolve_table_at_timestamp` to support `TIMESTAMP AS OF '<yyyy-MM-dd HH:mm:ss>'`.
The timestamp is read in the local time zone and passed as epoch milliseconds;
the engine picks the snapshot.
Providers must use the snapshot's data and schema. Missing snapshots are errors;
`Ok(None)` means the table is missing. Resolved providers remain read-only.

`SQLContext` needs no dialect setting and resolves snapshots independently of the
current provider. Raw `SessionContext` needs `register_catalog_table_engine` and a
dialect supporting these clauses; it preloads the current provider and propagates
loading errors.

## External engine DDL

`SQLContext` answers `SHOW CREATE TABLE` on an external data table with the resolved
provider's `get_table_definition()`, unchanged. A missing or blank definition is
reported as unsupported.

## Reader memory

Paimon Parquet scans use the memory pool from the executing DataFusion `TaskContext`.
Configure it through a DataFusion `RuntimeEnv`, including with
`SQLContext::builder().with_runtime_env(runtime_env)`. Scan partitions share that
pool with downstream operators and reserve projected row-group working estimates
before data I/O. A scan consumer cannot spill; exhaustion returns
`DataFusionError::ResourcesExhausted` after speculative prefetch has been deferred.

Downstream consumers account for output batches they retain. The reader leaves
Arrow buffers unchanged and releases its working reservation when its decoder is
dropped, including cancellation. Metadata, merge state, transient batches and
allocation overhead are not fully accounted, so the pool is not an RSS limit.

## Scan diagnostics

For primary-key tables, `EXPLAIN` shows the configured `merge_engine` (default
`deduplicate`) and `raw_convertible_splits` in the physical scan. This count
includes planned splits marked as eligible for a raw read. The reader can
still require a merge, for example when a file lacks delete counts.
Query authorization hides both fields, even when pruning removes all splits.

`EXPLAIN ANALYZE` reports `planned_splits`, `planned_files`, and
`planned_file_bytes` for unrestricted Paimon scans. The file-byte count uses
the sizes in metadata after scan planning and before reader-side pruning.

## REST Catalog views and SQL functions

`SQLContext` can read, execute, create, and drop persistent views and SQL scalar functions in a Paimon REST Catalog:

```sql
CREATE VIEW [IF NOT EXISTS] view_name [(column_name, ...)] AS query;
DROP VIEW [IF EXISTS] view_name;

CREATE FUNCTION [IF NOT EXISTS] function_name([parameter_name data_type, ...])
RETURNS data_type
[LANGUAGE SQL]
RETURN scalar_expression;

DROP FUNCTION [IF EXISTS] function_name;
```

- A persistent view is resolved lazily like a table. The `datafusion` dialect is preferred and the
  default view query is used when that dialect is absent. Unqualified relations inside the view
  resolve in the view's owning catalog and database.
- `CREATE VIEW` infers stored field types and nullability from the defining query. An optional
  column list overrides names only and must match the query output. Unqualified relations and REST
  SQL functions are planned in the new view's owning catalog and database. `IF NOT EXISTS` is
  handled atomically by the catalog.
- `DROP VIEW` accepts bare, two-part, and three-part names and sends one direct REST delete request.
  `IF EXISTS` ignores only a missing view. Multiple targets and `CASCADE`, `RESTRICT`, `PURGE`, or
  other drop modifiers are not supported. Catalogs without persistent view support may return
  `Unsupported`.
- A SQL function can be called as `function(args...)` in the current catalog/database or as
  `catalog.database.function(args...)`. Its `definitions.datafusion` value must be a scalar SQL
  expression, it must be deterministic, and it must declare its input parameters and exactly one
  return parameter.
- `CREATE FUNCTION` requires named parameters, one return type, and a scalar `RETURN` expression.
  `LANGUAGE SQL` is optional and SQL is the default, matching Databricks syntax. Determinism is
  inferred and validated from the planned expression before sending the REST create request. Bare,
  two-part, and three-part creation targets are supported; calls remain limited to bare and
  three-part names.
- Persistent `DROP FUNCTION` accepts bare, two-part, and three-part names and sends one direct
  REST delete request. `IF EXISTS` ignores only a missing function. Multiple targets, argument
  signatures, `CASCADE`, `RESTRICT`, and `DROP TEMPORARY FUNCTION` are not supported for Paimon catalogs.
  Catalogs without persistent function support may return `Unsupported`.
- `CREATE OR REPLACE VIEW`, secure views, comments/options, persistent `ALTER VIEW`,
  `CREATE OR REPLACE/ALTER/TEMPORARY FUNCTION`, and persistent `ALTER FUNCTION`
  are not supported. Lambda/file, aggregate/table/multi-return, non-deterministic, Stable/Volatile,
  and non-SQL functions are also not supported.

Use `SQLContext::sql` for function expansion:

Bare calls to registered DataFusion scalar, higher-order, aggregate, and window functions
(including aliases and session UDFs) resolve locally without a REST function
lookup. Use `catalog.database.function(...)` to explicitly call a catalog
function with a colliding name. Catalog lookup errors, including permission
denials, are preserved for those explicit calls and for unknown bare names.
SQL lambda syntax for higher-order functions follows DataFusion's configured
SQL dialect, such as DuckDB.

```rust,ignore
let mut ctx = paimon_datafusion::SQLContext::new();
ctx.register_catalog("paimon", rest_catalog).await?;

ctx.sql("CREATE VIEW daily_scores AS SELECT normalize_score(score) AS score FROM scores").await?;
ctx.sql("CREATE FUNCTION plus_one(x BIGINT) RETURNS BIGINT RETURN x + 1").await?;
let view = ctx.sql("SELECT * FROM analytics_view").await?;
let function = ctx.sql("SELECT plus_one(score) FROM scores").await?;
```

## Materialized views refreshed by Spark

`SQLContext` registers an empty Paimon backing table for
`CREATE MATERIALIZED VIEW [IF NOT EXISTS] name AS query`. Use a Spark-compatible
query over persistent Paimon append tables, including Data Evolution tables. Then run
`REFRESH MATERIALIZED VIEW name` in Spark against the same Paimon catalog and
warehouse to populate the table. See the [SQL guide](../../../docs/rust/pages/sql.md#create-materialized-view).

See the [documentation](https://paimon.apache.org/docs/rust/sql/) for getting started guide and more details.
