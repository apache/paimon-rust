// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;
use std::sync::Arc;

mod common;

#[path = "../testdata/warehouse/mod.rs"]
mod golden_warehouse;
use golden_warehouse::{test_catalog as create_catalog, TestWarehouse};

use common::string_value;
use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::CatalogProvider;
use datafusion::datasource::TableProvider;
use datafusion::logical_expr::{col, lit, TableProviderFilterPushDown};
use datafusion::physical_plan::{displayable, ExecutionPlan};
use datafusion::prelude::SessionConfig;
use paimon::catalog::Identifier;
use paimon::Catalog;
use paimon_datafusion::{PaimonCatalogProvider, PaimonTableProvider, SQLContext};

async fn create_context() -> (TestWarehouse, SQLContext) {
    let (warehouse, catalog) = create_catalog();
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog)
        .await
        .expect("Failed to register catalog");
    (warehouse, ctx)
}

async fn create_provider(table_name: &str) -> (TestWarehouse, PaimonTableProvider) {
    create_provider_with_options(table_name, HashMap::new()).await
}

async fn create_provider_with_options(
    table_name: &str,
    extra_options: HashMap<String, String>,
) -> (TestWarehouse, PaimonTableProvider) {
    let (warehouse, catalog) = create_catalog();
    let identifier = Identifier::new("default", table_name);
    let table = catalog
        .get_table(&identifier)
        .await
        .expect("Failed to get table")
        .copy_with_options(extra_options);

    let provider = PaimonTableProvider::try_new(table).expect("Failed to create table provider");
    (warehouse, provider)
}

async fn read_rows(table_name: &str) -> Vec<(i32, String)> {
    let sql = format!("SELECT id, name FROM paimon.default.{table_name}");
    let batches = collect_query(&sql)
        .await
        .expect("Failed to collect query result");

    assert!(
        !batches.is_empty(),
        "Expected at least one batch from table {table_name}"
    );

    let mut actual_rows = extract_id_name_rows(&batches);
    actual_rows.sort_by_key(|(id, _)| *id);
    actual_rows
}

async fn collect_query(sql: &str) -> datafusion::error::Result<Vec<RecordBatch>> {
    let (_warehouse, ctx) = create_context().await;
    ctx.sql(sql).await?.collect().await
}

fn collect_rows(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for batch in batches {
        for row_index in 0..batch.num_rows() {
            let mut row = Vec::with_capacity(batch.num_columns());
            for column in batch.columns() {
                if column.is_null(row_index) {
                    row.push("NULL".to_string());
                } else {
                    row.push(
                        array_value_to_string(column.as_ref(), row_index)
                            .expect("query result value should format"),
                    );
                }
            }
            rows.push(row);
        }
    }
    rows
}

async fn assert_sql_rows(sql: &str, expected: &[&[&str]]) {
    let batches = collect_query(sql).await.expect("query should succeed");
    let actual = collect_rows(&batches);
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|row| row.iter().map(|value| value.to_string()).collect())
        .collect();
    assert_eq!(actual, expected, "unexpected result for SQL: {sql}");
}

async fn assert_time_travel_schema_evolution_rows(
    tag: &str,
    select_list: &str,
    where_clause: Option<&str>,
    expected: &[&[&str]],
) {
    let sql = match where_clause {
        Some(where_clause) => format!(
            "SELECT {select_list} FROM paimon.default.time_travel_schema_evolution VERSION AS OF '{tag}' WHERE {where_clause} ORDER BY id"
        ),
        None => format!(
            "SELECT {select_list} FROM paimon.default.time_travel_schema_evolution VERSION AS OF '{tag}' ORDER BY id"
        ),
    };
    assert_sql_rows(&sql, expected).await;
}

async fn create_physical_plan(
    sql: &str,
) -> datafusion::error::Result<(TestWarehouse, Arc<dyn ExecutionPlan>)> {
    let (warehouse, ctx) = create_context().await;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    Ok((warehouse, plan))
}

fn extract_id_name_rows(
    batches: &[datafusion::arrow::record_batch::RecordBatch],
) -> Vec<(i32, String)> {
    let mut rows = Vec::new();
    for batch in batches {
        let id_array = batch
            .column_by_name("id")
            .and_then(|column| column.as_any().downcast_ref::<Int32Array>())
            .expect("Expected Int32Array for id column");
        let name_array = batch
            .column_by_name("name")
            .expect("Expected string array for name column");

        for row_index in 0..batch.num_rows() {
            rows.push((
                id_array.value(row_index),
                string_value(name_array.as_ref(), row_index).to_string(),
            ));
        }
    }
    rows
}

fn format_physical_plan(plan: &Arc<dyn ExecutionPlan>) -> String {
    displayable(plan.as_ref()).indent(true).to_string()
}

fn paimon_scan_lines(plan_text: &str) -> Vec<&str> {
    plan_text
        .lines()
        .filter(|line| line.contains("PaimonTableScan:"))
        .collect()
}

#[tokio::test]
async fn test_read_log_table_via_datafusion() {
    let actual_rows = read_rows("simple_log_table").await;
    let expected_rows = vec![
        (1, "alice".to_string()),
        (2, "bob".to_string()),
        (3, "carol".to_string()),
    ];

    assert_eq!(
        actual_rows, expected_rows,
        "Rows should match expected values"
    );
}

#[tokio::test]
async fn test_read_primary_key_table_via_datafusion() {
    let actual_rows = read_rows("simple_dv_pk_table").await;
    let expected_rows = vec![
        (1, "alice-v2".to_string()),
        (2, "bob-v2".to_string()),
        (3, "carol-v2".to_string()),
        (4, "dave-v2".to_string()),
        (5, "eve-v2".to_string()),
        (6, "frank-v1".to_string()),
    ];

    assert_eq!(
        actual_rows, expected_rows,
        "Primary key table rows should match expected values"
    );
}

#[tokio::test]
async fn test_projection_via_datafusion() {
    let batches = collect_query("SELECT id FROM paimon.default.simple_log_table")
        .await
        .expect("Subset projection should succeed");

    assert!(
        !batches.is_empty(),
        "Expected at least one batch from projected query"
    );

    let mut actual_ids = Vec::new();
    for batch in &batches {
        let schema = batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            field_names,
            vec!["id"],
            "Projected query should only return 'id' column"
        );

        let id_array = batch
            .column_by_name("id")
            .and_then(|col| col.as_any().downcast_ref::<Int32Array>())
            .expect("Expected Int32Array for id column");
        for i in 0..id_array.len() {
            actual_ids.push(id_array.value(i));
        }
    }

    actual_ids.sort();
    assert_eq!(
        actual_ids,
        vec![1, 2, 3],
        "Projected id values should match"
    );
}

#[tokio::test]
async fn test_supports_partition_filters_pushdown() {
    let (_warehouse, provider) = create_provider("multi_partitioned_log_table").await;
    let partition_filter = col("dt").eq(lit("2024-01-01"));
    let mixed_and_filter = col("dt").eq(lit("2024-01-01")).and(col("id").gt(lit(1)));
    let data_filter = col("id").gt(lit(1));

    let supports = provider
        .supports_filters_pushdown(&[&partition_filter, &mixed_and_filter, &data_filter])
        .expect("supports_filters_pushdown should succeed");

    assert_eq!(
        supports,
        vec![
            TableProviderFilterPushDown::Exact,
            TableProviderFilterPushDown::Inexact,
            TableProviderFilterPushDown::Inexact,
        ]
    );
}

/// Verifies that `PaimonTableProvider::scan()` produces more than one
/// execution partition for a multi-partition table, and that the reported
/// partition count is still capped by `target_partitions`.
#[tokio::test]
async fn test_scan_partition_count_respects_session_config() {
    let (_warehouse, provider) = create_provider("partitioned_log_table").await;

    // With generous target_partitions, the plan should expose more than one partition.
    let config = SessionConfig::new().with_target_partitions(8);
    let ctx = datafusion::prelude::SessionContext::new_with_config(config);
    let state = ctx.state();
    let plan = provider
        .scan(&state, None, &[], None)
        .await
        .expect("scan() should succeed");

    let partition_count = plan.properties().output_partitioning().partition_count();
    assert!(
        partition_count > 1,
        "partitioned_log_table should produce >1 partitions, got {partition_count}"
    );

    // With target_partitions=1, all splits must be coalesced into a single partition
    let config_single = SessionConfig::new().with_target_partitions(1);
    let ctx_single = datafusion::prelude::SessionContext::new_with_config(config_single);
    let state_single = ctx_single.state();
    let plan_single = provider
        .scan(&state_single, None, &[], None)
        .await
        .expect("scan() should succeed with target_partitions=1");

    assert_eq!(
        plan_single
            .properties()
            .output_partitioning()
            .partition_count(),
        1,
        "target_partitions=1 should coalesce all splits into exactly 1 partition"
    );
}

#[tokio::test]
async fn test_partition_filter_query_via_datafusion() {
    let batches = collect_query(
        "SELECT id, name FROM paimon.default.partitioned_log_table WHERE dt = '2024-01-01'",
    )
    .await
    .expect("Partition filter query should succeed");

    let mut actual_rows = extract_id_name_rows(&batches);
    actual_rows.sort_by_key(|(id, _)| *id);
    assert_eq!(
        actual_rows,
        vec![(1, "alice".to_string()), (2, "bob".to_string())]
    );
}

#[tokio::test]
async fn test_multi_partition_filter_query_via_datafusion() {
    let batches = collect_query(
        "SELECT id, name FROM paimon.default.multi_partitioned_log_table WHERE dt = '2024-01-01' AND hr = 10",
    )
    .await
    .expect("Multi-partition filter query should succeed");

    let mut actual_rows = extract_id_name_rows(&batches);
    actual_rows.sort_by_key(|(id, _)| *id);
    assert_eq!(
        actual_rows,
        vec![(1, "alice".to_string()), (2, "bob".to_string())]
    );
}

#[tokio::test]
async fn test_mixed_and_filter_keeps_residual_datafusion_filter() {
    let batches = collect_query(
        "SELECT id, name FROM paimon.default.partitioned_log_table WHERE dt = '2024-01-01' AND id > 1",
    )
    .await
    .expect("Mixed filter query should succeed");

    let actual_rows = extract_id_name_rows(&batches);

    assert_eq!(actual_rows, vec![(2, "bob".to_string())]);
}

#[tokio::test]
async fn test_partially_translated_filter_keeps_partition_pruning_and_correctness() {
    let sql = "SELECT id, name FROM paimon.default.multi_partitioned_log_table WHERE dt = '2024-01-01' AND hr + 1 > 20 LIMIT 1";
    let (_warehouse, plan) = create_physical_plan(sql)
        .await
        .expect("Physical plan creation should succeed");
    let plan_text = format_physical_plan(&plan);
    let scan_lines = paimon_scan_lines(&plan_text);

    assert!(
        !scan_lines.is_empty(),
        "plan should contain a PaimonTableScan, plan:\n{plan_text}"
    );
    assert!(
        scan_lines
            .iter()
            .any(|line| line.contains("predicate=dt = '2024-01-01'")),
        "The translated partition predicate should still be pushed into PaimonTableScan, plan:\n{plan_text}"
    );
    assert!(
        scan_lines.iter().all(|line| !line.contains("fetch=")),
        "Partially translated filters should not revive the removed fetch contract, plan:\n{plan_text}"
    );

    let batches = collect_query(sql)
        .await
        .expect("Partially translated filter + LIMIT query should succeed");
    let rows = extract_id_name_rows(&batches);

    assert_eq!(
        rows,
        vec![(3, "carol".to_string())],
        "The residual filter should still be enforced above the scan"
    );
}

#[tokio::test]
async fn test_temporal_filter_pushdown_via_datafusion_scan() {
    let (_tmp, sql_context) = common::setup_sql_context().await;
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.temporal_filter_pushdown (
                id INT,
                name STRING,
                ts TIMESTAMP(6),
                lzts TIMESTAMP(6) WITH TIME ZONE
            )",
        )
        .await
        .expect("CREATE TABLE should succeed")
        .collect()
        .await
        .expect("CREATE TABLE should collect");
    sql_context
        .sql(
            "INSERT INTO paimon.test_db.temporal_filter_pushdown VALUES
                (1, 'alice', TIMESTAMP '2024-01-01 00:00:00.123456', TIMESTAMP '2024-01-01 00:00:00.123456+00:00'),
                (2, 'bob', TIMESTAMP '2024-01-01 00:00:00.654321', TIMESTAMP '2024-01-01 00:00:00.654321+00:00'),
                (3, 'carol', TIMESTAMP '2024-01-02 00:00:00.123456', TIMESTAMP '2024-01-02 00:00:00.123456+00:00')",
        )
        .await
        .expect("INSERT should succeed")
        .collect()
        .await
        .expect("INSERT should collect");

    let timestamp_sql = "SELECT id, name FROM paimon.test_db.temporal_filter_pushdown \
        WHERE ts = TIMESTAMP '2024-01-01 00:00:00.123456' AND id + 1 > 2";
    let plan = sql_context
        .sql(timestamp_sql)
        .await
        .expect("SQL planning should succeed")
        .create_physical_plan()
        .await
        .expect("Physical plan creation should succeed");
    let plan_text = format_physical_plan(&plan);
    let scan_lines = paimon_scan_lines(&plan_text);

    assert!(
        !scan_lines.is_empty(),
        "plan should contain a PaimonTableScan, plan:\n{plan_text}"
    );
    assert!(
        scan_lines
            .iter()
            .any(|line| line.contains("predicate=ts = TS(")),
        "Temporal predicate should be pushed into PaimonTableScan, plan:\n{plan_text}"
    );
    assert!(
        !plan_text.contains("FilterExec"),
        "PaimonTableScan should evaluate accepted runtime filters exactly, plan:\n{plan_text}"
    );
    assert!(
        scan_lines
            .iter()
            .any(|line| line.contains("runtime_filters=[")),
        "Residual filter should be retained by PaimonTableScan, plan:\n{plan_text}"
    );

    let rows = common::collect_id_name(&sql_context, timestamp_sql).await;
    assert!(
        rows.is_empty(),
        "Residual filter should remove the row matched by the pushed temporal predicate"
    );

    let local_zoned_sql = "SELECT id, name FROM paimon.test_db.temporal_filter_pushdown \
        WHERE lzts = TIMESTAMP '2024-01-01 00:00:00.654321+00:00' AND id + 1 > 3";
    let plan = sql_context
        .sql(local_zoned_sql)
        .await
        .expect("SQL planning should succeed")
        .create_physical_plan()
        .await
        .expect("Physical plan creation should succeed");
    let plan_text = format_physical_plan(&plan);
    let scan_lines = paimon_scan_lines(&plan_text);

    assert!(
        !scan_lines.is_empty(),
        "plan should contain a PaimonTableScan, plan:\n{plan_text}"
    );
    assert!(
        scan_lines
            .iter()
            .any(|line| line.contains("predicate=lzts = LZTS(")),
        "Local zoned timestamp predicate should be pushed into PaimonTableScan, plan:\n{plan_text}"
    );
    assert!(
        !plan_text.contains("FilterExec"),
        "PaimonTableScan should evaluate accepted runtime filters exactly, plan:\n{plan_text}"
    );
    assert!(
        scan_lines
            .iter()
            .any(|line| line.contains("runtime_filters=[")),
        "Residual filter should be retained by PaimonTableScan, plan:\n{plan_text}"
    );

    let rows = common::collect_id_name(&sql_context, local_zoned_sql).await;
    assert!(
        rows.is_empty(),
        "Residual filter should remove the row matched by the pushed local zoned timestamp predicate"
    );
}

/// Regression test for pre-epoch, sub-millisecond timestamps.
///
/// The BinaryRow write path and the DataFusion literal pushdown path must
/// agree on the `(millis, nanos)` representation of a timestamp. Previously the
/// write path used truncating division while pushdown used euclidean division,
/// so `1969-12-31 23:59:59.999999` (`-1us`) was stored as `(0, -1000)` but the
/// pushed literal became `(-1, 999_000)`. A pushed equality/range predicate on
/// such a value was therefore false-negative and dropped matching rows.
#[tokio::test]
async fn test_negative_temporal_filter_pushdown_via_datafusion_scan() {
    let (_tmp, sql_context) = common::setup_sql_context().await;
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.negative_temporal_pushdown (
                id INT,
                name STRING,
                ts TIMESTAMP(6)
            )",
        )
        .await
        .expect("CREATE TABLE should succeed")
        .collect()
        .await
        .expect("CREATE TABLE should collect");
    // id=1 sits 1us before the epoch (negative micros), id=2 sits at the epoch,
    // id=3 is a normal post-epoch value. Each row is written in its own INSERT so
    // it lands in a separate data file, forcing per-file min/max stats pruning to
    // rely on the pushed predicate rather than a range that happens to overlap.
    for values in [
        "(1, 'neg_us', TIMESTAMP '1969-12-31 23:59:59.999999')",
        "(2, 'epoch', TIMESTAMP '1970-01-01 00:00:00.000000')",
        "(3, 'post', TIMESTAMP '1970-01-01 00:00:00.000001')",
    ] {
        sql_context
            .sql(&format!(
                "INSERT INTO paimon.test_db.negative_temporal_pushdown VALUES {values}"
            ))
            .await
            .expect("INSERT should succeed")
            .collect()
            .await
            .expect("INSERT should collect");
    }

    // Equality on the pre-epoch fractional timestamp must return exactly id=1.
    let eq_sql = "SELECT id, name FROM paimon.test_db.negative_temporal_pushdown \
        WHERE ts = TIMESTAMP '1969-12-31 23:59:59.999999'";
    let plan = sql_context
        .sql(eq_sql)
        .await
        .expect("SQL planning should succeed")
        .create_physical_plan()
        .await
        .expect("Physical plan creation should succeed");
    let plan_text = format_physical_plan(&plan);
    let scan_lines = paimon_scan_lines(&plan_text);
    assert!(
        scan_lines
            .iter()
            .any(|line| line.contains("predicate=ts = TS(")),
        "Temporal predicate should be pushed into PaimonTableScan, plan:\n{plan_text}"
    );

    let rows = common::collect_id_name(&sql_context, eq_sql).await;
    assert_eq!(
        rows,
        vec![(1, "neg_us".to_string())],
        "Pushed equality on a pre-epoch sub-millisecond timestamp must match the stored row"
    );

    // Range predicate across the epoch boundary must keep only the pre-epoch row.
    let range_sql = "SELECT id, name FROM paimon.test_db.negative_temporal_pushdown \
        WHERE ts < TIMESTAMP '1970-01-01 00:00:00.000000'";
    let rows = common::collect_id_name(&sql_context, range_sql).await;
    assert_eq!(
        rows,
        vec![(1, "neg_us".to_string())],
        "Pushed range predicate must order pre-epoch fractional timestamps correctly"
    );
}

#[tokio::test]
async fn test_limit_pushdown_on_data_evolution_table_returns_merged_rows() {
    let batches = collect_query("SELECT id, name FROM paimon.default.data_evolution_table LIMIT 3")
        .await
        .expect("Limit query on data evolution table should succeed");

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows, 3,
        "LIMIT 3 should return exactly 3 rows for data evolution table"
    );

    let mut rows = extract_id_name_rows(&batches);
    rows.sort_by_key(|(id, _)| *id);

    assert_eq!(
        rows,
        vec![
            (1, "alice-v2".to_string()),
            (2, "bob".to_string()),
            (3, "carol-v2".to_string()),
        ],
        "Data evolution table LIMIT 3 should return merged rows"
    );
}

#[tokio::test]
async fn test_limit_pushdown_marks_safe_scan_limit_hint_and_keeps_correctness() {
    let sql = "SELECT id, name FROM paimon.default.simple_log_table LIMIT 2";
    let (_warehouse, plan) = create_physical_plan(sql)
        .await
        .expect("Physical plan creation should succeed");
    let plan_text = format_physical_plan(&plan);
    let scan_lines = paimon_scan_lines(&plan_text);

    assert!(
        scan_lines
            .iter()
            .any(|line| line.contains("limit=2") && !line.contains("fetch=")),
        "Safe LIMIT query should push a scan limit hint into PaimonTableScan, plan:\n{plan_text}"
    );

    let batches = collect_query(sql)
        .await
        .expect("LIMIT query should succeed");
    let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(total_rows, 2, "LIMIT 2 should still return exactly 2 rows");
}

#[tokio::test]
async fn test_offset_limit_pushdown_keeps_correctness_without_fetch_contract() {
    let sql = "SELECT id, name FROM paimon.default.partitioned_log_table OFFSET 1 LIMIT 1";
    let (_warehouse, plan) = create_physical_plan(sql)
        .await
        .expect("Physical plan creation should succeed");
    let plan_text = format_physical_plan(&plan);
    let scan_lines = paimon_scan_lines(&plan_text);

    assert!(
        plan_text.contains("GlobalLimitExec"),
        "OFFSET queries should keep a GlobalLimitExec in DataFusion, plan:\n{plan_text}"
    );
    assert!(
        scan_lines.iter().all(|line| !line.contains("fetch=")),
        "OFFSET + LIMIT should not rely on the removed DataFusion fetch contract in PaimonTableScan, plan:\n{plan_text}"
    );

    let batches = collect_query(sql)
        .await
        .expect("OFFSET + LIMIT query should succeed");

    let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(
        total_rows, 1,
        "OFFSET 1 LIMIT 1 should still return exactly 1 row"
    );
}

#[tokio::test]
async fn test_inexact_filter_limit_keeps_correctness_without_fetch_contract() {
    let sql = "SELECT id, name FROM paimon.default.partitioned_log_table WHERE id > 1 LIMIT 1";
    let (_warehouse, plan) = create_physical_plan(sql)
        .await
        .expect("Physical plan creation should succeed");
    let plan_text = format_physical_plan(&plan);
    let scan_lines = paimon_scan_lines(&plan_text);

    assert!(
        !scan_lines.is_empty(),
        "plan should contain a PaimonTableScan, plan:\n{plan_text}"
    );
    assert!(
        scan_lines.iter().all(|line| !line.contains("fetch=")),
        "Inexact filter queries should not revive the removed fetch contract, plan:\n{plan_text}"
    );

    let batches = collect_query(sql)
        .await
        .expect("Inexact filter + LIMIT query should succeed");
    let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(
        total_rows, 1,
        "Inexact filter + LIMIT should still return exactly 1 row"
    );
}

#[tokio::test]
async fn test_residual_filter_limit_keeps_connector_limit_and_correctness() {
    let sql = "SELECT id, name FROM paimon.default.simple_log_table WHERE id + 1 > 3 LIMIT 1";
    let (_warehouse, plan) = create_physical_plan(sql)
        .await
        .expect("Physical plan creation should succeed");
    let plan_text = format_physical_plan(&plan);
    let scan_lines = paimon_scan_lines(&plan_text);

    assert!(
        !scan_lines.is_empty(),
        "plan should contain a PaimonTableScan, plan:\n{plan_text}"
    );
    assert!(
        scan_lines.iter().all(|line| !line.contains("fetch=")),
        "Residual filter queries should not revive the removed fetch contract, plan:\n{plan_text}"
    );
    assert!(
        scan_lines
            .iter()
            .all(|line| !line.contains(", limit=")),
        "Residual filter queries should not push a scan limit hint when residual filters stay above the scan, plan:\n{plan_text}"
    );

    let batches = collect_query(sql)
        .await
        .expect("Residual filter + LIMIT query should succeed");
    let rows = extract_id_name_rows(&batches);

    assert_eq!(
        rows,
        vec![(3, "carol".to_string())],
        "Residual filter + LIMIT should still return the matching row"
    );
}

// ======================= Catalog Provider Tests =======================
#[tokio::test]
async fn test_query_via_catalog_provider() {
    let (_warehouse, catalog) = create_catalog();
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog)
        .await
        .expect("Failed to register catalog");

    let df = ctx
        .sql("SELECT id, name FROM paimon.default.simple_log_table")
        .await
        .expect("Failed to execute query");

    let batches = df.collect().await.expect("Failed to collect results");
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3, "Expected 3 rows from simple_log_table");
}

#[tokio::test]
async fn test_missing_database_returns_no_schema() {
    let (_warehouse, catalog) = create_catalog();
    let provider = PaimonCatalogProvider::new(
        None,
        Arc::new(catalog),
        Default::default(),
        Default::default(),
        None,
    );

    assert!(
        provider.schema("definitely_missing_database").is_none(),
        "missing databases should not resolve to a schema provider"
    );
}

// ======================= Time Travel Tests =======================

#[tokio::test]
async fn test_time_travel_by_snapshot_id() {
    let (_warehouse, ctx) = create_context().await;

    // Snapshot 1: should contain only the first insert (alice, bob)
    let batches = ctx
        .sql("SELECT id, name FROM paimon.default.time_travel_table VERSION AS OF 1")
        .await
        .expect("time travel query should parse")
        .collect()
        .await
        .expect("time travel query should execute");

    let mut rows = extract_id_name_rows(&batches);
    rows.sort_by_key(|(id, _)| *id);
    assert_eq!(
        rows,
        vec![(1, "alice".to_string()), (2, "bob".to_string())],
        "Snapshot 1 should contain only the first batch of rows"
    );

    // Snapshot 2 (latest): should contain all rows
    let batches = ctx
        .sql("SELECT id, name FROM paimon.default.time_travel_table VERSION AS OF 2")
        .await
        .expect("time travel query should parse")
        .collect()
        .await
        .expect("time travel query should execute");

    let mut rows = extract_id_name_rows(&batches);
    rows.sort_by_key(|(id, _)| *id);
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string()),
            (2, "bob".to_string()),
            (3, "carol".to_string()),
            (4, "dave".to_string()),
        ],
        "Snapshot 2 should contain all rows"
    );
}

#[tokio::test]
async fn test_time_travel_by_tag_name() {
    let (_warehouse, ctx) = create_context().await;

    // Tag 'snapshot1' points to snapshot 1: should contain only (alice, bob)
    let batches = ctx
        .sql("SELECT id, name FROM paimon.default.time_travel_table VERSION AS OF 'snapshot1'")
        .await
        .expect("tag time travel query should parse")
        .collect()
        .await
        .expect("tag time travel query should execute");

    let mut rows = extract_id_name_rows(&batches);
    rows.sort_by_key(|(id, _)| *id);
    assert_eq!(
        rows,
        vec![(1, "alice".to_string()), (2, "bob".to_string())],
        "Tag 'snapshot1' should contain only the first batch of rows"
    );

    // Tag 'snapshot2' points to snapshot 2: should contain all rows
    let batches = ctx
        .sql("SELECT id, name FROM paimon.default.time_travel_table VERSION AS OF 'snapshot2'")
        .await
        .expect("tag time travel query should parse")
        .collect()
        .await
        .expect("tag time travel query should execute");

    let mut rows = extract_id_name_rows(&batches);
    rows.sort_by_key(|(id, _)| *id);
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string()),
            (2, "bob".to_string()),
            (3, "carol".to_string()),
            (4, "dave".to_string()),
        ],
        "Tag 'snapshot2' should contain all rows"
    );
}

#[tokio::test]
async fn time_travel_schema_evolution() {
    assert_time_travel_schema_evolution_rows(
        "before_add_column",
        "id, name",
        None,
        &[&["1", "alice"], &["2", "bob"]],
    )
    .await;
    assert_time_travel_schema_evolution_rows(
        "before_add_column",
        "id, name",
        Some("id = 2"),
        &[&["2", "bob"]],
    )
    .await;

    assert_time_travel_schema_evolution_rows(
        "after_add_column",
        "id, name, age",
        None,
        &[
            &["1", "alice", "NULL"],
            &["2", "bob", "NULL"],
            &["3", "carol", "30"],
            &["4", "dave", "40"],
        ],
    )
    .await;
    assert_time_travel_schema_evolution_rows(
        "after_add_column",
        "id, name, age",
        Some("age IS NOT NULL"),
        &[&["3", "carol", "30"], &["4", "dave", "40"]],
    )
    .await;

    assert_time_travel_schema_evolution_rows(
        "before_rename",
        "id, name, age",
        Some("id >= 3"),
        &[&["3", "carol", "30"], &["4", "dave", "40"]],
    )
    .await;

    assert_time_travel_schema_evolution_rows(
        "after_rename",
        "id, full_name, age",
        None,
        &[
            &["1", "alice", "NULL"],
            &["2", "bob", "NULL"],
            &["3", "carol", "30"],
            &["4", "dave", "40"],
            &["5", "erin", "50"],
            &["6", "frank", "60"],
        ],
    )
    .await;
    assert_time_travel_schema_evolution_rows(
        "after_rename",
        "id, full_name, age",
        Some("full_name LIKE 'f%'"),
        &[&["6", "frank", "60"]],
    )
    .await;

    assert_time_travel_schema_evolution_rows(
        "before_drop",
        "id, full_name, age",
        Some("age >= 50"),
        &[&["5", "erin", "50"], &["6", "frank", "60"]],
    )
    .await;

    assert_time_travel_schema_evolution_rows(
        "after_drop",
        "id, full_name",
        None,
        &[
            &["1", "alice"],
            &["2", "bob"],
            &["3", "carol"],
            &["4", "dave"],
            &["5", "erin"],
            &["6", "frank"],
            &["7", "grace"],
            &["8", "hank"],
        ],
    )
    .await;
    assert_time_travel_schema_evolution_rows(
        "after_drop",
        "id, full_name",
        Some("id > 6"),
        &[&["7", "grace"], &["8", "hank"]],
    )
    .await;

    assert_time_travel_schema_evolution_rows(
        "before_reorder",
        "id, full_name",
        Some("id = 8"),
        &[&["8", "hank"]],
    )
    .await;

    assert_time_travel_schema_evolution_rows(
        "after_reorder",
        "id, full_name",
        None,
        &[
            &["1", "alice"],
            &["2", "bob"],
            &["3", "carol"],
            &["4", "dave"],
            &["5", "erin"],
            &["6", "frank"],
            &["7", "grace"],
            &["8", "hank"],
            &["9", "ivy"],
            &["10", "jane"],
        ],
    )
    .await;
    assert_time_travel_schema_evolution_rows(
        "after_reorder",
        "id, full_name",
        Some("id >= 9"),
        &[&["9", "ivy"], &["10", "jane"]],
    )
    .await;
}

#[tokio::test]
async fn test_time_travel_conflicting_selectors_fail() {
    // Java resolves scan.version before validating conflicts with other selectors.
    for (version, selector) in [
        ("snapshot1", "scan.tag-name"),
        ("1", "scan.snapshot-id"),
        ("watermark-1", "scan.watermark"),
    ] {
        let (_provider_warehouse, provider) = create_provider_with_options(
            "time_travel_table",
            HashMap::from([
                ("scan.version".to_string(), version.to_string()),
                ("scan.timestamp-millis".to_string(), "1234".to_string()),
            ]),
        )
        .await;

        let (_warehouse, ctx) = create_context().await;
        ctx.register_temp_table("paimon.default.time_travel_table", Arc::new(provider))
            .expect("Failed to register temp table");

        let err = ctx
            .sql("SELECT id, name FROM paimon.default.time_travel_table")
            .await
            .expect("query should parse")
            .collect()
            .await
            .expect_err("conflicting time-travel selectors should fail");

        let message = err.to_string();
        assert!(
            message.contains("Only one time-travel selector may be set"),
            "unexpected conflict error for version {version}: {message}"
        );
        for key in [selector, "scan.timestamp-millis"] {
            assert!(
                message.contains(key),
                "conflict error should mention {key}: {message}"
            );
        }
    }
}

#[tokio::test]
async fn test_time_travel_invalid_version_fails() {
    let (_provider_warehouse, provider) = create_provider_with_options(
        "time_travel_table",
        HashMap::from([("scan.version".to_string(), "nonexistent-tag".to_string())]),
    )
    .await;

    let (_warehouse, ctx) = create_context().await;
    ctx.register_temp_table("paimon.default.time_travel_table", Arc::new(provider))
        .expect("Failed to register temp table");

    let err = ctx
        .sql("SELECT id, name FROM paimon.default.time_travel_table")
        .await
        .expect("query should parse")
        .collect()
        .await
        .expect_err("invalid version should fail");

    let message = err.to_string();
    assert!(
        message.contains("is not a valid tag name or snapshot id"),
        "unexpected invalid version error: {message}"
    );
}

/// Verifies that data evolution merge correctly NULL-fills columns that no file in a
/// merge group provides (e.g. a newly added column after MERGE INTO on old rows).
/// Without the fix, `active_file_indices` would be empty and rows would be silently lost.
#[tokio::test]
async fn test_data_evolution_drop_column_null_fill() {
    let batches =
        collect_query("SELECT id, name, extra FROM paimon.default.data_evolution_drop_column")
            .await
            .expect("data_evolution_drop_column query should succeed");

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows, 3,
        "Should return 3 rows (not silently drop rows from merge groups missing the new column)"
    );

    let mut rows: Vec<(i32, String, Option<String>)> = Vec::new();
    for batch in &batches {
        let id_array = batch
            .column_by_name("id")
            .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
            .expect("Expected Int32Array for id");
        let name_array = batch
            .column_by_name("name")
            .expect("Expected string array for name");
        let extra_array = batch
            .column_by_name("extra")
            .expect("Expected string array for extra");

        for i in 0..batch.num_rows() {
            let extra = if extra_array.is_null(i) {
                None
            } else {
                Some(string_value(extra_array.as_ref(), i).to_string())
            };
            rows.push((
                id_array.value(i),
                string_value(name_array.as_ref(), i).to_string(),
                extra,
            ));
        }
    }
    rows.sort_by_key(|(id, _, _)| *id);

    assert_eq!(
        rows,
        vec![
            (1, "alice-v2".to_string(), None),
            (2, "bob".to_string(), None),
            (3, "carol".to_string(), Some("new".to_string())),
        ],
        "Old rows should have extra=NULL, new row should have extra='new'"
    );
}

#[tokio::test]
async fn test_sql_read_format_schema_evolution_add_column() {
    assert_sql_rows(
        "SELECT id, name, age FROM paimon.default.format_schema_evolution_add_column ORDER BY id",
        &[
            &["1", "alice", "NULL"],
            &["2", "bob", "NULL"],
            &["3", "carol", "30"],
            &["4", "dave", "40"],
            &["5", "eve", "50"],
            &["6", "frank", "60"],
        ],
    )
    .await;

    assert_sql_rows(
        "SELECT id, age FROM paimon.default.format_schema_evolution_add_column WHERE age IS NULL ORDER BY id",
        &[&["1", "NULL"], &["2", "NULL"]],
    )
    .await;
}

#[tokio::test]
async fn test_sql_read_partitioned_format_schema_evolution_add_column() {
    assert_sql_rows(
        "SELECT id, name, extra FROM paimon.default.partitioned_format_schema_evolution_add_column WHERE dt = '2024-01-02' ORDER BY id",
        &[
            &["2", "bob", "NULL"],
            &["5", "eve", "avro-extra-1"],
        ],
    )
    .await;

    assert_sql_rows(
        "SELECT id, name, extra FROM paimon.default.partitioned_format_schema_evolution_add_column WHERE dt = '2024-01-01' AND extra IS NULL ORDER BY id",
        &[&["1", "alice", "NULL"]],
    )
    .await;

    assert_sql_rows(
        "SELECT dt, id, extra FROM paimon.default.partitioned_format_schema_evolution_add_column ORDER BY id",
        &[
            &["2024-01-01", "1", "NULL"],
            &["2024-01-02", "2", "NULL"],
            &["2024-01-01", "3", "orc-extra-1"],
            &["2024-01-03", "4", "orc-extra-2"],
            &["2024-01-02", "5", "avro-extra-1"],
            &["2024-01-03", "6", "avro-extra-2"],
        ],
    )
    .await;
}

#[tokio::test]
async fn test_sql_read_format_schema_evolution_type_promotion() {
    assert_sql_rows(
        "SELECT id, value FROM paimon.default.format_schema_evolution_type_promotion ORDER BY id",
        &[
            &["1", "100"],
            &["2", "200"],
            &["3", "3000000000"],
            &["4", "4000000000"],
            &["5", "5000000000"],
            &["6", "6000000000"],
        ],
    )
    .await;

    assert_sql_rows(
        "SELECT id, value FROM paimon.default.format_schema_evolution_type_promotion WHERE value > 3000000000 ORDER BY id",
        &[&["4", "4000000000"], &["5", "5000000000"], &["6", "6000000000"]],
    )
    .await;
}

#[tokio::test]
async fn test_sql_read_schema_evolution_rename_column() {
    assert_sql_rows(
        "SELECT id, renamed_payload FROM paimon.default.schema_evolution_rename_column ORDER BY id",
        &[
            &["1", "parquet-old"],
            &["2", "parquet-old-2"],
            &["3", "orc-new"],
            &["4", "avro-new"],
        ],
    )
    .await;

    assert_sql_rows(
        "SELECT id, renamed_payload FROM paimon.default.schema_evolution_rename_column WHERE renamed_payload LIKE '%new' ORDER BY id",
        &[&["3", "orc-new"], &["4", "avro-new"]],
    )
    .await;
}

#[tokio::test]
async fn test_sql_read_mixed_format_schema_evolution_drop_column() {
    assert_sql_rows(
        "SELECT id, name FROM paimon.default.mixed_format_schema_evolution_drop_column ORDER BY id",
        &[
            &["1", "parquet-alice"],
            &["2", "parquet-bob"],
            &["3", "orc-carol"],
            &["4", "orc-dave"],
            &["5", "avro-eve"],
            &["6", "avro-frank"],
        ],
    )
    .await;

    assert_sql_rows(
        "SELECT id, name FROM paimon.default.mixed_format_schema_evolution_drop_column WHERE name LIKE 'avro-%' ORDER BY id",
        &[&["5", "avro-eve"], &["6", "avro-frank"]],
    )
    .await;
}

#[tokio::test]
async fn test_sql_read_mixed_format_schema_evolution_reorder_move_column() {
    assert_sql_rows(
        "SELECT right_value, left_value, id FROM paimon.default.mixed_format_schema_evolution_reorder_move_column ORDER BY id",
        &[
            &["parquet-right-1", "parquet-left-1", "1"],
            &["parquet-right-2", "parquet-left-2", "2"],
            &["orc-right-3", "orc-left-3", "3"],
            &["orc-right-4", "orc-left-4", "4"],
            &["avro-right-5", "avro-left-5", "5"],
            &["avro-right-6", "avro-left-6", "6"],
        ],
    )
    .await;

    assert_sql_rows(
        "SELECT id, right_value FROM paimon.default.mixed_format_schema_evolution_reorder_move_column WHERE right_value LIKE 'orc-%' ORDER BY id",
        &[&["3", "orc-right-3"], &["4", "orc-right-4"]],
    )
    .await;
}

// ======================= Complex Type Tests =======================

#[tokio::test]
async fn test_read_complex_type_table_via_datafusion() {
    let batches = collect_query(
        "SELECT id, int_array, string_map, row_field FROM paimon.default.complex_type_table ORDER BY id",
    )
    .await
    .expect("Complex type query should succeed");

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3, "Expected 3 rows from complex_type_table");

    // Verify column types exist and are correct
    for batch in &batches {
        let schema = batch.schema();
        assert!(
            schema.field_with_name("int_array").is_ok(),
            "int_array column should exist"
        );
        assert!(
            schema.field_with_name("string_map").is_ok(),
            "string_map column should exist"
        );
        assert!(
            schema.field_with_name("row_field").is_ok(),
            "row_field column should exist"
        );
    }

    // Extract and verify data using Arrow arrays
    let mut rows: Vec<(i32, String, String, String)> = Vec::new();
    for batch in &batches {
        let id_array = batch
            .column_by_name("id")
            .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
            .expect("Expected Int32Array for id");
        let int_array_col = batch.column_by_name("int_array").expect("int_array");
        let string_map_col = batch.column_by_name("string_map").expect("string_map");
        let row_field_col = batch.column_by_name("row_field").expect("row_field");

        for i in 0..batch.num_rows() {
            use datafusion::arrow::util::display::ArrayFormatter;
            let fmt_opts = datafusion::arrow::util::display::FormatOptions::default();

            let arr_fmt = ArrayFormatter::try_new(int_array_col.as_ref(), &fmt_opts).unwrap();
            let map_fmt = ArrayFormatter::try_new(string_map_col.as_ref(), &fmt_opts).unwrap();
            let row_fmt = ArrayFormatter::try_new(row_field_col.as_ref(), &fmt_opts).unwrap();

            rows.push((
                id_array.value(i),
                arr_fmt.value(i).to_string(),
                map_fmt.value(i).to_string(),
                row_fmt.value(i).to_string(),
            ));
        }
    }
    rows.sort_by_key(|(id, _, _, _)| *id);

    assert_eq!(rows[0].0, 1);
    assert_eq!(rows[0].1, "[1, 2, 3]");
    assert_eq!(rows[0].2, "{a: 10, b: 20}");
    assert_eq!(rows[0].3, "{name: alice, value: 100}");

    assert_eq!(rows[1].0, 2);
    assert_eq!(rows[1].1, "[4, 5]");
    assert_eq!(rows[1].2, "{c: 30}");
    assert_eq!(rows[1].3, "{name: bob, value: 200}");

    assert_eq!(rows[2].0, 3);
    assert_eq!(rows[2].1, "[]");
    assert_eq!(rows[2].2, "{}");
    assert_eq!(rows[2].3, "{name: carol, value: 300}");
}

#[tokio::test]
async fn test_single_data_evolution_table_wildcards_hide_row_id() {
    let (_warehouse, ctx) = create_context().await;
    for (sql, expected) in [
        (
            "SELECT * FROM data_evolution_table",
            vec!["id", "name", "value"],
        ),
        (
            "SELECT d.* FROM paimon.default.data_evolution_table AS d",
            vec!["id", "name", "value"],
        ),
        (
            r#"SELECT *, d."_ROW_ID" FROM paimon.default.data_evolution_table AS d
               WHERE d."_ROW_ID" = 0"#,
            vec!["id", "name", "value", "_ROW_ID"],
        ),
    ] {
        let df = ctx.sql(sql).await.unwrap();
        assert!(
            df.schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .eq(expected),
            "{sql}"
        );
        assert!(!df.collect().await.unwrap().is_empty(), "{sql}");
    }

    common::exec(&ctx, "SET datafusion.sql_parser.dialect = 'postgresql'").await;
    let df = ctx
        .sql(r#"SELECT "D".* FROM data_evolution_table AS "D""#)
        .await
        .unwrap();
    assert_eq!(df.schema().fields().len(), 3);

    common::exec(&ctx, "SET datafusion.sql_parser.dialect = 'bigquery'").await;
    let df = ctx
        .sql("SELECT * FROM `paimon.default.data_evolution_table`")
        .await
        .unwrap();
    assert_eq!(df.schema().fields().len(), 3);
}

#[tokio::test]
async fn test_single_table_wildcard_with_only_row_tracking_enabled() {
    let (_warehouse, ctx) = create_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE row_tracked (id INT) WITH ('row-tracking.enabled' = 'true')",
    )
    .await;
    common::exec(&ctx, "INSERT INTO row_tracked VALUES (7)").await;

    for sql in [
        "SELECT * FROM row_tracked",
        "SELECT t.* FROM row_tracked AS t",
    ] {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(collect_rows(&batches), [["7"]], "{sql}");
    }
}

#[tokio::test]
async fn test_single_table_wildcard_keeps_row_id_from_other_sources() {
    let (_warehouse, ctx) = create_context().await;
    let df = ctx
        .sql("SELECT * FROM data_evolution_table CROSS JOIN (SELECT 1 AS marker) q")
        .await
        .unwrap();
    assert!(df.schema().field_with_unqualified_name("_ROW_ID").is_ok());

    common::exec(
        &ctx,
        r#"CREATE TEMPORARY TABLE data_evolution_table AS SELECT 42 AS "_ROW_ID""#,
    )
    .await;
    let df = ctx.sql("SELECT * FROM data_evolution_table").await.unwrap();
    assert_eq!(collect_rows(&df.collect().await.unwrap()), [["42"]]);
}

#[tokio::test]
async fn test_select_row_id_from_data_evolution_table() {
    use datafusion::arrow::array::Int64Array;

    let (_warehouse, ctx) = create_context().await;

    let batches = ctx
        .sql(r#"SELECT "_ROW_ID", id, name FROM paimon.default.data_evolution_table"#)
        .await
        .expect("SQL should parse")
        .collect()
        .await
        .expect("query should execute");

    assert!(!batches.is_empty());
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0);

    for batch in &batches {
        let row_id_col = batch
            .column_by_name("_ROW_ID")
            .expect("_ROW_ID column should exist");
        let row_id_array = row_id_col
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("_ROW_ID should be Int64");
        for i in 0..batch.num_rows() {
            assert!(
                row_id_array.is_valid(i),
                "_ROW_ID should not be null for data evolution table"
            );
            assert!(row_id_array.value(i) >= 0);
        }
    }
}

#[tokio::test]
async fn test_filter_row_id_from_data_evolution_table() {
    use datafusion::arrow::array::Int64Array;

    let (_warehouse, ctx) = create_context().await;

    let all_batches = ctx
        .sql(r#"SELECT "_ROW_ID" FROM paimon.default.data_evolution_table"#)
        .await
        .expect("SQL")
        .collect()
        .await
        .expect("collect");
    let all_count: usize = all_batches.iter().map(|b| b.num_rows()).sum();

    let filtered_batches = ctx
        .sql(r#"SELECT "_ROW_ID", id FROM paimon.default.data_evolution_table WHERE "_ROW_ID" = 0"#)
        .await
        .expect("SQL")
        .collect()
        .await
        .expect("collect");
    let filtered_count: usize = filtered_batches.iter().map(|b| b.num_rows()).sum();

    assert!(filtered_count <= all_count);
    for batch in &filtered_batches {
        let row_id_array = batch
            .column_by_name("_ROW_ID")
            .expect("_ROW_ID")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64");
        for i in 0..batch.num_rows() {
            assert_eq!(row_id_array.value(i), 0);
        }
    }
}

/// Pins that the DataFusion SQL path is always case-sensitive for column names.
///
/// Paimon exposes case-insensitive column matching only through the direct
/// ReadBuilder API (core / C / Python). It cannot be offered via SQL: DataFusion
/// resolves projection/filter columns against the provider schema during logical
/// planning, *before* `TableProvider::scan` runs. `enable_ident_normalization`
/// only lowercases unquoted identifiers at parse time; it does not make schema
/// resolution case-insensitive. So a differently-cased reference fails at
/// planning and never reaches the scan-level resolution. This test documents
/// that boundary so any future attempt to claim SQL-level case-insensitivity has
/// to confront the planner-side resolution first.
#[tokio::test]
async fn test_case_insensitive_column_not_supported_via_sql() {
    let (_tmp, sql_context) = common::setup_sql_context().await;
    // Quote the identifier so DDL parsing preserves the mixed-case field name.
    sql_context
        .sql("CREATE TABLE paimon.test_db.mixed_case_cols (id INT, \"Name\" STRING)")
        .await
        .expect("CREATE TABLE should succeed")
        .collect()
        .await
        .expect("CREATE TABLE should collect");

    // The exact-case (quoted) column resolves and the query plans fine.
    sql_context
        .sql("SELECT \"Name\" FROM paimon.test_db.mixed_case_cols")
        .await
        .expect("exact-case column reference should resolve");

    // An unquoted `name` is normalized to lowercase and fails during logical
    // planning against the `Name` schema field — the scan-level case-insensitive
    // resolution is never reached, confirming SQL reads stay case-sensitive.
    let err = sql_context
        .sql("SELECT name FROM paimon.test_db.mixed_case_cols")
        .await
        .expect_err("case-mismatched column must fail at planning, not resolve case-insensitively");
    let msg = err.to_string().to_lowercase();
    assert!(
        msg.contains("name"),
        "expected a column-resolution error referencing `name`, got: {err}"
    );
}

// ======================= Full-Text Search Tests =======================

mod fulltext_tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use datafusion::arrow::array::Int32Array;
    use paimon::catalog::Identifier;
    use paimon::spec::{GlobalIndexMeta, IndexFileMeta};
    use paimon::table::BranchManager;
    use paimon::{Catalog, CatalogOptions, CommitMessage, FileSystemCatalog, Options, TableCommit};
    use paimon_datafusion::{register_full_text_search, SQLContext};

    use super::common::string_value;
    use paimon_ftindex_core::io::PosWriter;
    use paimon_ftindex_core::{FullTextIndexConfig, FullTextIndexWriter};

    async fn create_fulltext_context() -> (SQLContext, Arc<FileSystemCatalog>, tempfile::TempDir) {
        let tmp = tempfile::tempdir().expect("Failed to create temp dir");
        let warehouse = format!("file://{}", tmp.path().display());
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse);
        let catalog = Arc::new(FileSystemCatalog::new(options).expect("Failed to create catalog"));

        let mut ctx = SQLContext::new();
        ctx.register_catalog("paimon", catalog.clone())
            .await
            .expect("Failed to register catalog");
        register_full_text_search(ctx.ctx(), catalog.clone(), "default");
        run_fulltext_sql(
            &ctx,
            "CREATE TABLE paimon.default.test_fulltext (
                id INT,
                content STRING
            ) WITH (
                'row-tracking.enabled' = 'true',
                'global-index.search-mode' = 'full'
            )",
        )
        .await;
        for insert in [
            "INSERT INTO paimon.default.test_fulltext VALUES (0, 'alphaft lakehouse storage')",
            "INSERT INTO paimon.default.test_fulltext VALUES (1, 'betafft gammaft full-text search')",
            "INSERT INTO paimon.default.test_fulltext VALUES (2, 'alphaft supports indexed queries')",
            "INSERT INTO paimon.default.test_fulltext VALUES (3, 'gammaft over raw fallback rows')",
            "INSERT INTO paimon.default.test_fulltext VALUES (4, 'alphaft tables can be queried')",
        ] {
            run_fulltext_sql(&ctx, insert).await;
        }
        build_fulltext_index(catalog.as_ref()).await;
        (ctx, catalog, tmp)
    }

    async fn build_fulltext_index(catalog: &dyn Catalog) {
        let table = catalog
            .get_table(&Identifier::new("default", "test_fulltext"))
            .await
            .expect("table should exist");
        let content_field_id = table
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == "content")
            .expect("content field")
            .id();

        let mut writer =
            FullTextIndexWriter::new(FullTextIndexConfig::new().with_text_fields(["content"]))
                .expect("full-text writer");
        for (row_id, content) in [
            (0, "alphaft lakehouse storage"),
            (1, "betafft gammaft full-text search"),
            (2, "alphaft supports indexed queries"),
            (3, "gammaft over raw fallback rows"),
            (4, "alphaft tables can be queried"),
        ] {
            writer
                .add_document_fields(row_id, [("content", content)])
                .expect("add full-text document");
        }
        let mut index_bytes = Vec::new();
        writer
            .write(&mut PosWriter::new(&mut index_bytes))
            .expect("write full-text index");

        let index_file_name = "ft-datafusion-fulltext.index";
        table
            .file_io()
            .mkdirs(&format!(
                "{}/index/",
                table.location().trim_end_matches('/')
            ))
            .await
            .expect("create index dir");
        table
            .file_io()
            .new_output(&format!(
                "{}/index/{index_file_name}",
                table.location().trim_end_matches('/')
            ))
            .expect("index output")
            .write(Bytes::from(index_bytes.clone()))
            .await
            .expect("write index file");

        let mut message = CommitMessage::new(Vec::new(), 0, Vec::new());
        message.new_index_files = vec![IndexFileMeta {
            index_type: "full-text".to_string(),
            file_name: index_file_name.to_string(),
            file_size: i64::try_from(index_bytes.len()).unwrap(),
            row_count: 5,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: 4,
                index_field_id: content_field_id,
                extra_field_ids: None,
                index_meta: None,
                source_meta: None,
            }),
        }];
        TableCommit::new(table, "test-user".to_string())
            .commit(vec![message])
            .await
            .expect("commit full-text index manifest");
    }

    async fn run_fulltext_sql(ctx: &SQLContext, sql: &str) {
        ctx.sql(sql)
            .await
            .unwrap_or_else(|e| panic!("Failed to plan `{sql}`: {e}"))
            .collect()
            .await
            .unwrap_or_else(|e| panic!("Failed to execute `{sql}`: {e}"));
    }

    fn extract_id_content_rows(
        batches: &[datafusion::arrow::record_batch::RecordBatch],
    ) -> Vec<(i32, String)> {
        let mut rows = Vec::new();
        for batch in batches {
            let id_array = batch
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                .expect("Expected Int32Array for id");
            let content_array = batch
                .column_by_name("content")
                .expect("Expected string array for content");
            for i in 0..batch.num_rows() {
                rows.push((
                    id_array.value(i),
                    string_value(content_array.as_ref(), i).to_string(),
                ));
            }
        }
        rows.sort_by_key(|(id, _)| *id);
        rows
    }

    /// Search for 'alphaft' — rows 0, 2, 4 contain the token.
    #[tokio::test]
    async fn test_full_text_search_paimon() {
        let (ctx, _catalog, _tmp) = create_fulltext_context().await;
        let batches = ctx
            .sql("SELECT id, content FROM full_text_search('paimon.default.test_fulltext', 'content', 'alphaft', 10)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");

        let rows = extract_id_content_rows(&batches);
        let ids: Vec<i32> = rows.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            ids,
            vec![0, 2, 4],
            "Searching 'alphaft' should match rows 0, 2, 4"
        );
    }

    #[tokio::test]
    async fn test_full_text_search_branch() {
        let (ctx, catalog, _tmp) = create_fulltext_context().await;
        let identifier = Identifier::new("default", "test_fulltext");
        let table = catalog.get_table(&identifier).await.expect("load table");
        let snapshot_manager = table.snapshot_manager();
        let snapshot = snapshot_manager
            .get_latest_snapshot()
            .await
            .expect("load latest snapshot")
            .expect("latest snapshot");
        table
            .tag_manager()
            .create("branch-source", &snapshot)
            .await
            .expect("create tag");
        BranchManager::new(table.file_io().clone(), table.location().to_string())
            .create_branch_from_tag("b1", "branch-source")
            .await
            .expect("create branch");
        table
            .file_io()
            .delete_dir(&snapshot_manager.snapshot_dir())
            .await
            .expect("delete main snapshots");

        let batches = ctx
            .sql("SELECT id, content FROM full_text_search('paimon.default.test_fulltext$branch_b1', 'content', 'alphaft', 10)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("branch query should execute");

        let rows = extract_id_content_rows(&batches);
        let ids: Vec<i32> = rows.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, vec![0, 2, 4]);
    }

    /// Search for 'betafft' — only row 1.
    #[tokio::test]
    async fn test_full_text_search_betafft() {
        let (ctx, _catalog, _tmp) = create_fulltext_context().await;
        let batches = ctx
            .sql("SELECT id, content FROM full_text_search('paimon.default.test_fulltext', 'content', 'betafft', 10)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");

        let rows = extract_id_content_rows(&batches);
        let ids: Vec<i32> = rows.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids, vec![1], "Searching 'betafft' should match row 1");
    }

    /// Search for 'gammaft' — rows 1, 3 contain the token.
    #[tokio::test]
    async fn test_full_text_search_search() {
        let (ctx, _catalog, _tmp) = create_fulltext_context().await;
        let batches = ctx
            .sql("SELECT id, content FROM full_text_search('paimon.default.test_fulltext', 'content', 'gammaft', 10)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");

        let rows = extract_id_content_rows(&batches);
        let ids: Vec<i32> = rows.iter().map(|(id, _)| *id).collect();
        assert_eq!(
            ids,
            vec![1, 3],
            "Searching 'gammaft' should match rows 1, 3"
        );
    }
}

// ======================= Vector Search Tests =======================

mod vector_search_tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{
        ArrayRef, BooleanArray, Float32Builder, Int32Array, ListBuilder, StringArray,
    };
    use datafusion::arrow::datatypes::{
        DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
    };
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::ExecutionPlanProperties;
    use datafusion::prelude::DataFrame;
    use paimon::catalog::Identifier;
    use paimon::spec::{
        ArrayType, DataType, FloatType, IntType, PredicateBuilder, Schema, VarCharType,
    };
    use paimon::table::BranchManager;
    use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
    use paimon_datafusion::{register_vector_search, SQLContext};

    use super::common::string_value;

    fn extract_test_warehouse(archive_name: &str) -> (tempfile::TempDir, String) {
        let archive_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("testdata")
            .join(archive_name);
        let file = std::fs::File::open(&archive_path)
            .unwrap_or_else(|e| panic!("Failed to open {}: {e}", archive_path.display()));
        let decoder = flate2::read::GzDecoder::new(file);
        let mut archive = tar::Archive::new(decoder);

        let tmp = tempfile::tempdir().expect("Failed to create temp dir");
        let db_dir = tmp.path().join("default.db");
        std::fs::create_dir_all(&db_dir).unwrap();
        archive.unpack(&db_dir).unwrap();

        let warehouse = format!("file://{}", tmp.path().display());
        (tmp, warehouse)
    }

    async fn create_vector_search_context(
        archive_name: &str,
    ) -> (SQLContext, Arc<FileSystemCatalog>, tempfile::TempDir) {
        let (tmp, warehouse) = extract_test_warehouse(archive_name);
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse);
        let catalog = Arc::new(FileSystemCatalog::new(options).expect("Failed to create catalog"));

        let mut ctx = SQLContext::new();
        ctx.register_catalog("paimon", catalog.clone())
            .await
            .expect("Failed to register catalog");
        register_vector_search(ctx.ctx(), catalog.clone(), "default");
        (ctx, catalog, tmp)
    }

    async fn create_java_vindex_vector_search_context(
    ) -> (SQLContext, Arc<FileSystemCatalog>, tempfile::TempDir) {
        create_vector_search_context("test_java_vindex_vector.tar.gz").await
    }

    async fn create_empty_vector_search_context(
    ) -> (SQLContext, Arc<FileSystemCatalog>, tempfile::TempDir) {
        let tmp = tempfile::tempdir().expect("Failed to create temp dir");
        let warehouse = format!("file://{}", tmp.path().display());
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse);
        let catalog = Arc::new(FileSystemCatalog::new(options).expect("Failed to create catalog"));

        let mut ctx = SQLContext::new();
        ctx.register_catalog("paimon", catalog.clone())
            .await
            .expect("Failed to register catalog");
        register_vector_search(ctx.ctx(), catalog.clone(), "default");
        (ctx, catalog, tmp)
    }

    fn build_vindex_table_schema() -> Schema {
        let mut options = std::collections::HashMap::new();
        options.insert("row-tracking.enabled".to_string(), "true".to_string());
        options.insert("data-evolution.enabled".to_string(), "true".to_string());
        options.insert("global-index.enabled".to_string(), "true".to_string());
        options.insert(
            "global-index.row-count-per-shard".to_string(),
            "3".to_string(),
        );

        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "embedding",
                DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
            )
            .options(options)
            .build()
            .expect("Failed to build table schema")
    }

    fn build_vector_batch(ids: Vec<i32>, vectors: Vec<Vec<f32>>) -> RecordBatch {
        let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
        let mut vector_builder =
            ListBuilder::new(Float32Builder::new()).with_field(element_field.clone());
        for vector in vectors {
            for value in vector {
                vector_builder.values().append_value(value);
            }
            vector_builder.append(true);
        }

        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("embedding", ArrowDataType::List(element_field), true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)) as ArrayRef,
                Arc::new(vector_builder.finish()) as ArrayRef,
            ],
        )
        .expect("Failed to build vector batch")
    }

    fn extract_ids(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<i32> {
        let mut ids = Vec::new();
        for batch in batches {
            let id_array = batch
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                .expect("Expected Int32Array for id");
            for i in 0..batch.num_rows() {
                ids.push(id_array.value(i));
            }
        }
        ids.sort();
        ids
    }

    /// Like [`extract_ids`] but preserves the row order returned by the query (used to
    /// assert relevance ordering).
    fn extract_ids_in_order(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<i32> {
        let mut ids = Vec::new();
        for batch in batches {
            let id_array = batch
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                .expect("Expected Int32Array for id");
            for i in 0..batch.num_rows() {
                ids.push(id_array.value(i));
            }
        }
        ids
    }

    fn extract_query_result_ids(
        batches: &[datafusion::arrow::record_batch::RecordBatch],
    ) -> Vec<(i32, i32)> {
        let mut rows = Vec::new();
        for batch in batches {
            let query_id_array = batch
                .column_by_name("query_id")
                .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                .expect("Expected Int32Array for query_id");
            let result_id_array = batch
                .column_by_name("result_id")
                .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                .expect("Expected Int32Array for result_id");
            for i in 0..batch.num_rows() {
                rows.push((query_id_array.value(i), result_id_array.value(i)));
            }
        }
        rows.sort();
        rows
    }

    fn extract_index_rows(
        batches: &[datafusion::arrow::record_batch::RecordBatch],
    ) -> Vec<(String, i64, i64, i64, String)> {
        let mut rows = Vec::new();
        for batch in batches {
            let index_type_array = batch
                .column_by_name("index_type")
                .expect("Expected string array for index_type");
            let row_count_array = batch
                .column_by_name("row_count")
                .and_then(|c| {
                    c.as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                })
                .expect("Expected Int64Array for row_count");
            let row_range_start_array = batch
                .column_by_name("row_range_start")
                .and_then(|c| {
                    c.as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                })
                .expect("Expected Int64Array for row_range_start");
            let row_range_end_array = batch
                .column_by_name("row_range_end")
                .and_then(|c| {
                    c.as_any()
                        .downcast_ref::<datafusion::arrow::array::Int64Array>()
                })
                .expect("Expected Int64Array for row_range_end");
            let index_field_name_array = batch
                .column_by_name("index_field_name")
                .expect("Expected string array for index_field_name");

            for row_index in 0..batch.num_rows() {
                rows.push((
                    string_value(index_type_array.as_ref(), row_index).to_string(),
                    row_count_array.value(row_index),
                    row_range_start_array.value(row_index),
                    row_range_end_array.value(row_index),
                    string_value(index_field_name_array.as_ref(), row_index).to_string(),
                ));
            }
        }
        rows.sort_by_key(|row| row.2);
        rows
    }

    async fn range_rows(ctx: &SQLContext, sql: &str) -> Vec<RecordBatch> {
        ctx.sql(sql).await.unwrap().collect().await.unwrap()
    }

    fn scores(batches: &[RecordBatch]) -> Vec<f32> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("__paimon_search_score")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Float32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect()
    }

    #[tokio::test]
    async fn test_vector_search_range_de_java_index() {
        let (ctx, _, _tmp) = create_java_vindex_vector_search_context().await;
        let table = "'test_java_vindex_vector', 'embedding', [1,0,0,0]";
        let rows = range_rows(
            &ctx,
            &format!(
                "SELECT __paimon_search_score, id, \"_ROW_ID\" FROM vector_search(
             {table}, 0, map(['max_distance', 'vector-index.search-mode'], ['1.0', 'detail']))
             ORDER BY id"
            ),
        )
        .await;
        assert_eq!(extract_ids_in_order(&rows), [0, 1]);
        assert_eq!(scores(&rows)[0], 1.0);
        let score_only = range_rows(&ctx, &format!(
            "SELECT __paimon_search_score FROM vector_search({table}, 0, 'max_distance=1') ORDER BY 1 DESC"
        )).await;
        assert_eq!(scores(&score_only), scores(&rows));
        let count = range_rows(
            &ctx,
            &format!("SELECT COUNT(*) AS n FROM vector_search({table}, 0, 'max_distance=1')"),
        )
        .await;
        assert_eq!(
            count[0]
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap()
                .value(0),
            2
        );
        let limited = range_rows(
            &ctx,
            &format!(
                "SELECT id, __paimon_search_score FROM vector_search(
             {table}, 1, 'min_distance=0.001;max_distance=1.0')"
            ),
        )
        .await;
        assert_eq!(extract_ids(&limited), [1]);
        assert_eq!(scores(&limited), scores(&rows)[1..]);
        let empty = range_rows(
            &ctx,
            &format!("SELECT * FROM vector_search({table}, 0, 'max_distance=-1')"),
        )
        .await;
        assert_eq!(empty.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);

        let queries = build_vector_batch(
            vec![10, 20],
            vec![vec![1.0, 0.0, 0.0, 0.0], vec![2.0, 0.0, 0.0, 0.0]],
        );
        let queries = MemTable::try_new(queries.schema(), vec![vec![queries]]).unwrap();
        ctx.register_temp_table("paimon.default.range_queries", Arc::new(queries))
            .unwrap();
        let rows = range_rows(
            &ctx,
            "SELECT q.id AS query_id, r.id AS result_id, r.__paimon_search_score
             FROM paimon.default.range_queries q CROSS JOIN LATERAL vector_search(
                 'test_java_vindex_vector', 'embedding', q.embedding, 0, 'max_distance=1'
             ) r WHERE r.id = 0 ORDER BY query_id",
        )
        .await;
        assert_eq!(extract_query_result_ids(&rows), [(10, 0), (20, 0)]);
        assert_eq!(scores(&rows), [1.0, 0.5]);

        let limited = range_rows(
            &ctx,
            "SELECT q.id AS query_id, r.id AS result_id, r.__paimon_search_score
             FROM paimon.default.range_queries q CROSS JOIN LATERAL vector_search(
                 'test_java_vindex_vector', 'embedding', q.embedding, 1,
                 map(['min_distance', 'max_distance'], [0.001, 1.0])
             ) r ORDER BY query_id",
        )
        .await;
        assert_eq!(extract_query_result_ids(&limited), [(10, 1), (20, 0)]);
        assert_eq!(scores(&limited)[1], 0.5);
    }

    async fn create_pk_vector_search_context() -> (SQLContext, tempfile::TempDir) {
        let (ctx, _, tmp) = create_empty_vector_search_context().await;
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../paimon/testdata/pkvector/pk_vector_ivf_flat");
        // Stage the Java PK fixture under the catalog's default database.
        let mut archive = tar::Builder::new(Vec::new());
        archive.append_dir_all("pk_items", src).unwrap();
        let bytes = archive.into_inner().unwrap();
        tar::Archive::new(bytes.as_slice())
            .unpack(tmp.path().join("default.db"))
            .unwrap();
        (ctx, tmp)
    }

    #[tokio::test]
    async fn test_vector_search_range_preserves_real_map_bounds() {
        let (ctx, _tmp) = create_pk_vector_search_context().await;
        // The first vector's squared L2 distance is the f32 just above 1.21.
        // An exact REAL endpoint must survive widening to DOUBLE.
        for bound in ["CAST(1.21 AS REAL)", "CAST(CAST(1.21 AS REAL) AS DOUBLE)"] {
            let bounds = format!("map(['min_distance','max_distance'], [{bound},{bound}])");
            let table = "'pk_items', 'embedding', [1.1,0.0]";
            for call in [
                format!("vector_search({table}, 0, {bounds})"),
                format!("vector_search({table}, 1, {bounds})"),
            ] {
                let rows = range_rows(&ctx, &format!("SELECT id FROM {call}")).await;
                assert_eq!(extract_ids_in_order(&rows), [0], "{call}");
            }
        }
    }

    #[tokio::test]
    async fn test_vector_search_pk_rejects_score_column_collision() {
        let (ctx, _tmp) = create_pk_vector_search_context().await;
        range_rows(
            &ctx,
            "ALTER TABLE paimon.default.pk_items ADD COLUMN __paimon_search_score REAL",
        )
        .await;
        for call in [
            "vector_search('pk_items','embedding',[0,0],1)",
            "vector_search('pk_items','embedding',[0,0],0,'max_distance=1')",
        ] {
            let sql = format!("SELECT __paimon_search_score FROM {call}");
            let err = ctx
                .sql(&sql)
                .await
                .expect_err("a generated score would shadow user data");
            assert!(
                err.to_string()
                    .contains("reserved column __paimon_search_score"),
                "{err}"
            );
        }
    }

    #[tokio::test]
    async fn test_vector_search_range_pk_java_index() {
        let (ctx, _tmp) = create_pk_vector_search_context().await;
        let table = "'pk_items', 'embedding', [0,0]";
        let range =
            format!("vector_search({table}, 0, map(['min_distance', 'max_distance'], [1,9]))");
        let rows = range_rows(
            &ctx,
            &format!("SELECT id, __paimon_search_score FROM {range} ORDER BY id"),
        )
        .await;
        assert_eq!(extract_ids_in_order(&rows), [1, 2, 3]);
        assert_eq!(scores(&rows)[0], 0.5);
        let limited = range_rows(
            &ctx,
            &format!("SELECT id FROM vector_search({table}, 2, map(['min_distance'], ['1']))"),
        )
        .await;
        assert_eq!(extract_ids_in_order(&limited), [1, 2]);
        let filtered = range_rows(
            &ctx,
            &format!("SELECT id FROM {range} WHERE id > 1 ORDER BY id LIMIT 1"),
        )
        .await;
        assert_eq!(extract_ids(&filtered), [2]);
        let score_only = range_rows(
            &ctx,
            &format!(
                "SELECT __paimon_search_score FROM {range} WHERE __paimon_search_score >= 0.5"
            ),
        )
        .await;
        assert_eq!(scores(&score_only), [0.5]);
        let count = range_rows(&ctx, &format!("SELECT COUNT(*) FROM {range}")).await;
        assert_eq!(
            count[0]
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        let queries = build_vector_batch(vec![10, 20], vec![vec![0.0, 0.0], vec![3.0, 0.0]]);
        let queries = MemTable::try_new(queries.schema(), vec![vec![queries]]).unwrap();
        ctx.register_temp_table("paimon.default.pk_queries", Arc::new(queries))
            .unwrap();
        let rows = range_rows(
            &ctx,
            "SELECT q.id AS query_id, r.id AS result_id, r.__paimon_search_score
             FROM paimon.default.pk_queries q CROSS JOIN LATERAL vector_search(
                 'pk_items', 'embedding', q.embedding, 0, 'min_distance=1;max_distance=1'
             ) r ORDER BY query_id, result_id",
        )
        .await;
        assert_eq!(extract_query_result_ids(&rows), [(10, 1), (20, 2), (20, 4)]);
        assert_eq!(scores(&rows), [0.5; 3]);
    }

    #[tokio::test]
    async fn test_pk_range_limit_caps_positions_before_reading() {
        let (ctx, _tmp) = create_pk_vector_search_context().await;
        let table = "'pk_items', 'embedding', [0,0]";
        let bounds = "'min_distance=1;max_distance=16'";
        let range = format!("vector_search({table}, 0, {bounds})");
        for (call, suffix, search_limit, expected_id) in [
            (range.clone(), "LIMIT 1", "1", 1),
            (
                format!("vector_search({table}, 4, {bounds})"),
                "LIMIT 1",
                "1",
                1,
            ),
            (
                format!("vector_search({table}, 1, {bounds})"),
                "LIMIT 3",
                "1",
                1,
            ),
            // Ordinary ANN search needs its original K for candidate selection.
            (format!("vector_search({table}, 4)"), "LIMIT 1", "4", 0),
            // A sort must see every hit before applying the outer limit.
            (range.clone(), "ORDER BY id DESC LIMIT 1", "unbounded", 4),
        ] {
            let sql = format!("SELECT id FROM {call} {suffix}");
            let plan = ctx
                .sql(&sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let text = super::format_physical_plan(&plan);
            assert!(
                text.contains(&format!("search_limit={search_limit},")),
                "{sql}\n{text}"
            );
            let batches = datafusion::physical_plan::collect(plan, ctx.ctx().task_ctx())
                .await
                .unwrap();
            assert_eq!(extract_ids_in_order(&batches), [expected_id], "{sql}");
        }

        let sql = format!("SELECT id, __paimon_search_score FROM {range} LIMIT 1 OFFSET 1");
        let rows = range_rows(&ctx, &sql).await;
        assert_eq!(extract_ids_in_order(&rows), [2]);
        assert_eq!(scores(&rows), [0.2]);
    }

    #[tokio::test]
    async fn test_vector_search_rejects_invalid_limits_and_bounds() {
        let (ctx, _, _tmp) = create_java_vindex_vector_search_context().await;
        let table = "'test_java_vindex_vector', 'embedding', [1,0,0,0]";
        for args in [
            "0",
            "0, 'vector-index.search-mode=detail'",
            "0, 'min_distance=NaN'",
            "0, 'max_distance=inf'",
            "0, 'max_distance=1;min_distance=2'",
            "0, 'max_distance=1;max_distance=2'",
            "0, NULL",
            "0, 'min_distance=0', 'max_distance=2'",
            "1, 'max_distance=NaN'",
            "-1, 'max_distance=1'",
            "2147483648, 'min_distance=0'",
            "4294967296, 'max_distance=1'",
            "NULL, 'max_distance=1'",
            "0.5, 'max_distance=1'",
        ] {
            let sql = format!("SELECT * FROM vector_search({table}, {args})");
            assert!(ctx.sql(&sql).await.is_err(), "{sql}");
        }
    }

    #[tokio::test]
    async fn test_vector_search_zero_requires_bounds_and_differs_from_sql_limit_zero() {
        let (ctx, _tmp) = window_search_context().await;
        for sql in [
            "SELECT * FROM vector_search('test_java_vindex_vector', 'embedding', [1,0,0,0], 0)",
            "SELECT r.id FROM paimon.default.queries q CROSS JOIN LATERAL vector_search(
                'test_java_vindex_vector', 'embedding', q.embedding, 0, 'vector-index.search-mode=detail'
            ) r",
        ] {
            let error = ctx.sql(sql).await.expect_err("zero without distance bounds");
            assert!(error.to_string().contains("k = 0 requires"), "{error}");
        }
        let sql = "SELECT id FROM vector_search(
            'test_java_vindex_vector', 'embedding', [1,0,0,0], 0, 'max_distance=1'
        )";
        assert_eq!(extract_ids(&range_rows(&ctx, sql).await), [0, 1]);
        assert!(extract_ids(&range_rows(&ctx, &format!("{sql} LIMIT 0")).await).is_empty());
    }

    #[tokio::test]
    async fn test_vector_search_top3() {
        let (ctx, _catalog, _tmp) = create_java_vindex_vector_search_context().await;
        let batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.test_java_vindex_vector', 'embedding', '[1.0, 0.0, 0.0, 0.0]', 3)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");

        let ids = extract_ids(&batches);
        assert_eq!(ids.len(), 3);
        assert!(ids.contains(&0), "exact match [1,0,0,0] should be in top 3");

        let batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.test_java_vindex_vector', 'embedding', [1, 0, 0, 0], 3)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(extract_ids(&batches), ids);

        super::common::assert_sql_error(
            &ctx,
            "SELECT id FROM vector_search('paimon.default.test_java_vindex_vector', 'embedding', [1.0, NULL, 0.0, 0.0], 3)",
            "cannot contain NULL",
        )
        .await;
    }

    #[tokio::test]
    async fn test_compat_call_vector_search_returns_ranked_projected_rows() {
        let (ctx, _catalog, _tmp) = create_java_vindex_vector_search_context().await;
        super::common::assert_sql_error(
            &ctx,
            "CALL sys.vector_search(table => 'default.test_java_vindex_vector', \
             vector_column => 'embedding', query_vector => '1, 0, 0, 0', top_k => 3, \
             \"where\" => 'id = 5')",
            "Argument where is unknown",
        )
        .await;
        let batches = ctx
            .sql(
                "CALL paimon.sys.vector_search(\
                 'default.test_java_vindex_vector', 'embedding', '1, 0, 0, 0', 3, 'id')",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let ids = extract_ids(&batches);
        assert_eq!(ids.len(), 3);
        assert_eq!(ids[0], 0);
        assert!(batches.iter().all(|batch| batch.num_columns() == 1));
    }

    #[tokio::test]
    async fn test_multi_vector_call_matches_table_function() {
        let (ctx, _catalog, _tmp) = create_empty_vector_search_context().await;
        for sql in [
            "CREATE TABLE paimon.default.multi_vector_sql (id INT, chunks FLOAT[][]) \
             WITH ('bucket'='-1', 'row-tracking.enabled'='true', \
             'data-evolution.enabled'='true', 'global-index.enabled'='true', \
             'vector-index.search-mode'='fast')",
            "INSERT INTO paimon.default.multi_vector_sql (id, chunks) VALUES \
             (0, [[1.0, 0.0]]), (1, [[0.0, 1.0]]), (2, [[1.0, 1.0]])",
            "CALL sys.create_global_index(table => 'default.multi_vector_sql', \
             index_column => 'chunks', index_type => 'ivf-flat', \
             options => 'ivf-flat.dimension=2,ivf-flat.nlist=1')",
            "SET 'paimon.ivf.nprobe' = '1'",
            "SET 'paimon.diskann.l_search' = '100'",
        ] {
            ctx.sql(sql)
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .collect()
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }

        for sql in [
            "SELECT id FROM vector_search('paimon.default.multi_vector_sql', 'chunks', \
             '[[1.0, 0.0], [0.0, 1.0]]', 1)",
            "SELECT id FROM vector_search('paimon.default.multi_vector_sql', 'chunks', \
             [[1.0, 0.0], [0.0, 1.0]], 1)",
            "CALL paimon.sys.vector_search('default.multi_vector_sql', 'chunks', \
             '[[1.0, 0.0], [0.0, 1.0]]', 1, 'id')",
        ] {
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_eq!(extract_ids_in_order(&batches), [2], "{sql}");
        }
        super::common::assert_sql_error(
            &ctx,
            "CALL sys.vector_search('default.multi_vector_sql', 'chunks', '[[1.0], [0.0, 1.0]]', 1)",
            "rectangular JSON matrix",
        )
        .await;
    }

    #[tokio::test]
    async fn test_create_centroid_bitmap_prefilters_sql_top_k() {
        let (ctx, _catalog, _tmp) = create_empty_vector_search_context().await;
        for sql in [
            "CREATE TABLE paimon.default.centroid_bitmap_sql \
             (id INT, embedding FLOAT[], tenant INT, status INT) \
             WITH ('bucket'='-1', 'row-tracking.enabled'='true', \
             'data-evolution.enabled'='true', 'global-index.enabled'='true', \
             'vector-index.post-filter.candidates-factor'='1')",
            "INSERT INTO paimon.default.centroid_bitmap_sql (id, embedding, tenant, status) \
             VALUES (0, [0.0, 0.0], 1, 0), (1, [1.0, 0.0], 2, 0), (2, [2.0, 0.0], 1, 3)",
            "CALL sys.create_global_index(table => 'default.centroid_bitmap_sql', \
             index_column => 'embedding', index_type => 'ivf-flat', \
             options => 'ivf-flat.sharding=centroid,ivf-flat.centroid.nlist=1,\
             ivf-flat.nlist=1,ivf-flat.dimension=2,ivf-flat.metric=l2', \
             extra_fields => '{\"tenant\":\"bitmap\",\"status\":\"bitmap\"}')",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let batches = ctx
            .sql(
                "SELECT id FROM vector_search('paimon.default.centroid_bitmap_sql', 'embedding', \
                 '[0.0, 0.0]', 1) WHERE tenant = 2 OR status = 3",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(extract_ids_in_order(&batches), [1]);
    }

    fn lateral_node_with_residual_match(df: &DataFrame) -> String {
        let plan = df
            .clone()
            .into_optimized_plan()
            .unwrap()
            .display_indent()
            .to_string();
        let (above, lateral) = plan.split_once("LateralVectorSearch:").unwrap();
        assert!(
            above
                .lines()
                .any(|line| line.trim_start().starts_with("Filter:") && line.contains("match_")),
            "{plan}"
        );
        lateral.lines().next().unwrap().to_owned()
    }

    fn assert_lateral_match_plan(df: &DataFrame, pushed: bool) {
        let node = lateral_node_with_residual_match(df);
        if pushed {
            assert_eq!(node.matches("op: Match").count(), 1, "{node}");
        } else {
            assert!(node.contains("filter=None"), "{node}");
        }
    }

    #[tokio::test]
    async fn test_centroid_full_text_filters_sql_top_k_and_changes_fields() {
        let (ctx, _catalog, _tmp) = create_empty_vector_search_context().await;
        for sql in [
            r#"CREATE TABLE paimon.default.centroid_text (
                id INT, embedding FLOAT[], content STRING, tag STRING, other INT)
                WITH ('bucket'='-1', 'row-tracking.enabled'='true',
                'data-evolution.enabled'='true', 'global-index.enabled'='true',
                'scalar-index.prefilter.search-mode'='full',
                'vector-index.post-filter.candidates-factor'='1',
                'fields.tag.index-options'='{"tokenizer":"raw"}')"#,
            "INSERT INTO paimon.default.centroid_text (id, embedding, content, tag, other) VALUES
                (0, [0.0, 0.0], 'lake', 'lake house', 10),
                (1, [1.0, 0.0], NULL, 'lake', 20),
                (2, [2.0, 0.0], 'lake storage', 'other', 30)",
            r#"CALL sys.create_global_index(table => 'default.centroid_text',
                index_column => 'embedding', index_type => 'ivf-flat',
                options => 'ivf-flat.sharding=centroid,ivf-flat.centroid.nlist=1,ivf-flat.nlist=1,ivf-flat.dimension=2,ivf-flat.metric=l2',
                extra_fields => '{"content":"full-text"}')"#,
            r#"CALL sys.add_global_index_fields('default.centroid_text', 'embedding',
                'ivf-flat', '{"tag":"full-text","id":"bitmap"}')"#,
            "CALL sys.create_global_index(table => 'default.centroid_text',
             index_column => 'other', index_type => 'btree')",
            r#"ALTER TABLE paimon.default.centroid_text SET TBLPROPERTIES (
                'fields.other.global-index.btree.index-options'='{"btree-index.fallback-scan-max-size":"invalid"}')"#,
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let queries = build_vector_batch(vec![10], vec![vec![0.0, 0.0]]);
        let table = MemTable::try_new(queries.schema(), vec![vec![queries]]).unwrap();
        ctx.register_temp_table("paimon.default.queries", Arc::new(table))
            .unwrap();
        for (filter, expected) in [
            ("MATCH_ALL(r.content, 'storage lake')", 2),
            ("MATCH_ALL(r.content, 'storage lake') AND r.id = 2", 2),
            ("MATCH_ANY(r.tag, 'lake') OR r.id = 2", 1),
            ("MATCH_ANY(r.content, 'missing storage')", 2),
            (
                "MATCH_ANY(r.content, 'storage') AND MATCH_ANY(r.content, 'storage')",
                2,
            ),
        ] {
            let sql = format!(
                "SELECT r.id FROM vector_search('paimon.default.centroid_text',
                'embedding', '[0.0, 0.0]', 1) AS r WHERE {filter}"
            );
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            assert_eq!(extract_ids_in_order(&batches), [expected], "{sql}");

            let sql = format!(
                "SELECT r.id FROM paimon.default.queries q
                 CROSS JOIN LATERAL vector_search('paimon.default.centroid_text',
                 'embedding', q.embedding, 1) AS r WHERE {filter}"
            );
            let df = ctx.sql(&sql).await.unwrap();
            assert_lateral_match_plan(&df, true);
            let batches = df.collect().await.unwrap();
            assert_eq!(extract_ids_in_order(&batches), [expected], "{sql}");
        }
        ctx.sql(r#"CALL sys.drop_global_index_fields(table => 'default.centroid_text',
            index_column => 'embedding', index_type => 'ivf-flat', extra_fields => '{"tag":"full-text"}')"#)
            .await.unwrap().collect().await.unwrap();
    }

    async fn lateral_text_context() -> (SQLContext, Arc<FileSystemCatalog>, tempfile::TempDir) {
        let (ctx, catalog, tmp) = create_empty_vector_search_context().await;
        for sql in [
            r#"CREATE TABLE paimon.default.docs (
                id INT, embedding FLOAT[], content STRING, tag CHAR(3), term STRING)
                WITH ('bucket'='-1', 'row-tracking.enabled'='true',
                'data-evolution.enabled'='true', 'global-index.enabled'='true',
                'vector-index.post-filter.candidates-factor'='1',
                'fields.tag.index-options'='{"tokenizer":"raw"}')"#,
            "INSERT INTO paimon.default.docs (id, embedding, content, tag, term) VALUES
             (0, [0.0, 0.0], 'lake', 'a', 'storage'),
             (1, [1.0, 0.0], 'lake storage', 'b', 'storage'),
             (2, [2.0, 0.0], 'storage', 'c', 'lake')",
            "CALL sys.create_global_index(table => 'default.docs',
             index_column => 'embedding', index_type => 'ivf-flat',
             options => 'ivf-flat.nlist=1,ivf-flat.dimension=2,ivf-flat.metric=l2')",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        (ctx, catalog, tmp)
    }

    #[tokio::test]
    async fn test_lateral_vector_search_full_text_index_across_batches() {
        let (ctx, catalog, _tmp) = lateral_text_context().await;
        let first = build_vector_batch(vec![10, 20], vec![vec![0.0, 0.0], vec![2.0, 0.0]]);
        let second = build_vector_batch(vec![30], vec![vec![0.0, 0.0]]);
        let table = MemTable::try_new(first.schema(), vec![vec![first, second]]).unwrap();
        ctx.register_temp_table("paimon.default.queries", Arc::new(table))
            .unwrap();
        let sql = "SELECT q.id AS query_id, r.id AS result_id FROM paimon.default.queries q
                   CROSS JOIN LATERAL vector_search('docs', 'embedding', q.embedding, 1) AS r
                   WHERE MATCH_ANY(r.content, 'storage')";
        // With one candidate per query, post-filtering cannot reach the second nearest row.
        let df = ctx.sql(sql).await.unwrap();
        assert_lateral_match_plan(&df, true);
        assert_eq!(
            extract_query_result_ids(&df.collect().await.unwrap()),
            [(20, 2)]
        );

        let expected = [(10, 1), (20, 2), (30, 1)];
        ctx.sql(
            "ALTER TABLE paimon.default.docs SET TBLPROPERTIES (
             'vector-index.post-filter.candidates-factor'='3')",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(extract_query_result_ids(&batches), expected);

        for statement in [
            "ALTER TABLE paimon.default.docs SET TBLPROPERTIES (
             'vector-index.post-filter.candidates-factor'='1')",
            "CALL sys.create_global_index(table => 'default.docs',
             index_column => 'content', index_type => 'full-text')",
            "CALL sys.create_global_index(table => 'default.docs',
             index_column => 'term', index_type => 'btree')",
            r#"ALTER TABLE paimon.default.docs SET TBLPROPERTIES (
                'fields.term.global-index.btree.index-options'='{"btree-index.fallback-scan-max-size":"invalid"}')"#,
        ] {
            ctx.sql(statement).await.unwrap().collect().await.unwrap();
        }
        let docs = catalog
            .get_table(&Identifier::new("default", "docs"))
            .await
            .unwrap();
        let filter = PredicateBuilder::new(docs.schema().fields())
            .match_any("content", "storage")
            .unwrap();
        assert!(docs
            .try_prepare_indexed_vector_search_filter(filter)
            .await
            .unwrap()
            .is_some());
        let regular = "SELECT r.id FROM vector_search('docs', 'embedding', '[0.0, 0.0]', 1) AS r
                       WHERE MATCH_ANY(r.content, 'storage')";
        for mode in ["full", "detail", "fast"] {
            let alter = format!(
                "ALTER TABLE paimon.default.docs SET TBLPROPERTIES (
                 'scalar-index.prefilter.search-mode'='{mode}')"
            );
            ctx.sql(&alter).await.unwrap().collect().await.unwrap();
            assert_eq!(search_ids(&ctx, regular).await.unwrap(), [1], "{mode}");
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_eq!(extract_query_result_ids(&batches), expected, "{mode}");
        }
    }

    #[tokio::test]
    async fn test_vector_search_mixed_full_text_tokenizers() {
        let (ctx, _catalog, _tmp) = create_empty_vector_search_context().await;
        let build_text = "CALL sys.create_global_index(table => 'default.docs',
                          index_column => 'content', index_type => 'full-text')";
        for sql in [
            r#"CREATE TABLE paimon.default.docs (id INT, embedding FLOAT[], content STRING)
               WITH ('bucket'='-1', 'row-tracking.enabled'='true',
               'data-evolution.enabled'='true', 'global-index.enabled'='true',
               'vector-index.post-filter.candidates-factor'='1',
               'fields.content.index-options'='{"tokenizer":"raw"}')"#,
            "INSERT INTO paimon.default.docs (id, embedding, content) VALUES
             (0, [1.0, 0.0], 'lake storage'), (1, [0.0, 0.0], 'other')",
            build_text,
            r#"ALTER TABLE paimon.default.docs SET TBLPROPERTIES (
               'fields.content.index-options'='{"tokenizer":"jieba"}')"#,
            "INSERT INTO paimon.default.docs (id, embedding, content) VALUES
             (2, [2.0, 0.0], 'storage lake'), (3, [3.0, 0.0], 'other')",
            build_text,
            "CALL sys.create_global_index(table => 'default.docs',
             index_column => 'embedding', index_type => 'ivf-flat',
             options => 'ivf-flat.nlist=1,ivf-flat.dimension=2,ivf-flat.metric=l2')",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let queries = build_vector_batch(vec![10], vec![vec![0.0, 0.0]]);
        let table = MemTable::try_new(queries.schema(), vec![vec![queries]]).unwrap();
        ctx.register_temp_table("paimon.default.queries", Arc::new(table))
            .unwrap();
        for (mode, expected) in [("full", 0), ("detail", 0), ("fast", 2)] {
            let alter = format!(
                "ALTER TABLE paimon.default.docs SET TBLPROPERTIES (
                 'scalar-index.prefilter.search-mode'='{mode}')"
            );
            ctx.sql(&alter).await.unwrap().collect().await.unwrap();
            for filter in [
                "MATCH_ANY(r.content, 'missing storage')",
                "MATCH_ALL(r.content, 'storage lake')",
            ] {
                for source in [
                    "vector_search('docs', 'embedding', '[0.0, 0.0]', 1)",
                    "paimon.default.queries q CROSS JOIN LATERAL
                     vector_search('docs', 'embedding', q.embedding, 1)",
                ] {
                    let sql = format!("SELECT r.id FROM {source} AS r WHERE {filter}");
                    let ids = search_ids(&ctx, &sql).await.unwrap();
                    assert_eq!(ids, [expected], "{mode}: {sql}");
                }
            }
        }
    }

    #[tokio::test]
    async fn test_lateral_vector_search_residual_text_matches() {
        let (ctx, _catalog, _tmp) = lateral_text_context().await;
        for (filter, expected) in [
            ("MATCH_ANY(r.content, q.term)", vec![1]),
            ("MATCH_ANY(r.tag, 'a  ')", vec![0]),
            ("MATCH_ALL(r.tag, 'a')", vec![]),
        ] {
            let sql = format!(
                "SELECT r.id FROM paimon.default.docs q
                 CROSS JOIN LATERAL vector_search('docs', 'embedding', q.embedding, 1) AS r
                 WHERE {filter}"
            );
            let df = ctx.sql(&sql).await.unwrap();
            assert_lateral_match_plan(&df, false);
            assert_eq!(extract_ids(&df.collect().await.unwrap()), expected, "{sql}");
        }

        for sql in [
            "CREATE TABLE paimon.default.plain (id INT, embedding FLOAT[], content STRING)",
            "CREATE TABLE paimon.default.protected (id INT, embedding FLOAT[], content STRING)
             WITH ('row-tracking.enabled'='true', 'data-evolution.enabled'='true',
                   'query-auth.enabled'='true')",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        for (table, filter) in [
            ("protected", "MATCH_ALL(r.content, 'lake')"),
            ("plain", "MATCH_ALL(r.content, 'lake')"),
            ("plain", "MATCH_ANY(r.content, 'lake') OR r.id = 2"),
        ] {
            let sql = format!(
                "SELECT r.id FROM paimon.default.docs q
                 CROSS JOIN LATERAL vector_search('{table}', 'embedding', q.embedding, 1) AS r
                 WHERE {filter}"
            );
            assert_lateral_match_plan(&ctx.sql(&sql).await.unwrap(), false);
        }

        let sql = "SELECT r.id FROM paimon.default.docs q
                   CROSS JOIN LATERAL vector_search('plain', 'embedding', q.embedding, 1) AS r
                   WHERE r.id = 2 AND MATCH_ANY(r.content, 'lake')";
        let node = lateral_node_with_residual_match(&ctx.sql(sql).await.unwrap());
        assert!(
            node.contains("op: Eq") && !node.contains("op: Match"),
            "{node}"
        );
    }

    #[tokio::test]
    async fn test_add_global_index_shards_uses_selected_partitions_and_respects_gaps() {
        let (ctx, catalog, _tmp) = create_empty_vector_search_context().await;
        let table_name = "centroid_append_sql";
        let append = r#"CALL sys.add_global_index_shards(table => 'default.centroid_append_sql',
                      index_column => 'embedding', index_type => 'IVF-FLAT', partitions => 'p="1"')"#;
        let assert_success = |batches: &[RecordBatch]| {
            assert_eq!(batches.len(), 1);
            assert!(batches[0]
                .schema()
                .field_with_name("result")
                .unwrap()
                .is_nullable());
            let result = batches[0]
                .column_by_name("result")
                .unwrap()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap();
            assert_eq!(result.iter().collect::<Vec<_>>(), [Some(true)]);
        };
        for sql in [
            "CREATE TABLE paimon.default.centroid_append_sql
             (id INT, embedding FLOAT[], p INT) PARTITIONED BY (p)
             WITH ('bucket'='-1', 'row-tracking.enabled'='true', 'data-evolution.enabled'='true',
             'global-index.enabled'='true', 'vector-index.search-mode'='fast',
             'vector-index.post-filter.candidates-factor'='1')",
            "INSERT INTO paimon.default.centroid_append_sql (id, embedding, p) VALUES (0, [0.0, 0.0], 1)",
            r#"CALL sys.create_global_index(table => 'default.centroid_append_sql',
             index_column => 'embedding', index_type => 'ivf-flat',
             options => 'ivf-flat.sharding=centroid,ivf-flat.centroid.nlist=1,ivf-flat.dimension=2,ivf-flat.metric=l2',
             extra_fields => '{"id":"bitmap"}')"#,
            "INSERT INTO paimon.default.centroid_append_sql (id, embedding, p) VALUES (1, [1.0, 0.0], 1), (2, NULL, 1)",
            append,
            "INSERT INTO paimon.default.centroid_append_sql (id, embedding, p) VALUES (3, [0.0, 0.0], 2)",
            "INSERT INTO paimon.default.centroid_append_sql (id, embedding, p) VALUES (4, [4.0, 0.0], 1)",
            append,
        ] {
            let result = ctx.sql(sql)
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .collect()
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            if sql == append {
                assert_success(&result);
            }
        }
        let table = catalog
            .get_table(&Identifier::new("default", table_name))
            .await
            .unwrap();
        let manager = table.snapshot_manager();
        let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
        let entries = paimon::spec::IndexManifest::read(
            table.file_io(),
            &manager.manifest_path(snapshot.index_manifest().unwrap()),
        )
        .await
        .unwrap();
        let mut router_ranges = entries
            .iter()
            .filter_map(|entry| {
                let meta = entry.index_file.global_index_meta.as_ref()?;
                (meta.index_meta.as_deref()?.get(9) == Some(&b'R'))
                    .then_some((meta.row_range_start, meta.row_range_end))
            })
            .collect::<Vec<_>>();
        router_ranges.sort_unstable();
        assert_eq!(router_ranges, [(0, 2), (4, 4)]);
        for id in [1, 4] {
            let sql = format!(
                "SELECT id FROM vector_search('paimon.default.centroid_append_sql',
                              'embedding', '[0.0, 0.0]', 1) WHERE id = {id}"
            );
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            assert_eq!(extract_ids_in_order(&batches), [id]);
        }
        for sql in [
            append,
            "CALL sys.add_global_index_shards('default.centroid_append_sql', 'embedding', 'ivf-flat', '', NULL)",
        ] {
            let result = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            assert_success(&result);
        }
        assert_eq!(
            manager.get_latest_snapshot_id().await.unwrap(),
            Some(snapshot.id())
        );

        // A gap starts a new independent range. A null vector alone cannot
        // carry the index type of the existing scalar field.
        for row in ["(5, [5.0, 0.0], 2)", "(6, NULL, 1)"] {
            let sql = format!(
                "INSERT INTO paimon.default.centroid_append_sql (id, embedding, p) VALUES {row}"
            );
            ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        }
        let before = manager.get_latest_snapshot_id().await.unwrap();
        let error = ctx.sql(append).await.unwrap_err();
        assert!(error.to_string().contains("at least one non-null vector"));
        assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), before);
    }

    /// `vector_search` must return rows in relevance order, not file order. Querying
    /// id 2's vector ranks `[2, 5, 1]` by L2 distance, which differs from the
    /// ascending-id file order `[1, 2, 5]` the pre-fix scan produced.
    #[tokio::test]
    async fn test_vector_search_orders_by_relevance() {
        let (ctx, catalog, _tmp) = create_empty_vector_search_context().await;
        let identifier = Identifier::new("default", "vindex_order_e2e");
        catalog
            .create_table(&identifier, build_vindex_table_schema(), false)
            .await
            .expect("Failed to create table");
        let table = catalog
            .get_table(&identifier)
            .await
            .expect("Failed to load table");

        let write_builder = table
            .new_write_builder()
            .with_commit_user("test-user")
            .expect("Failed to configure write builder");
        let mut table_write = write_builder
            .new_write()
            .expect("Failed to create table write");
        table_write
            .write_arrow_batch(&build_vector_batch(
                vec![0, 1, 2, 3, 4, 5],
                vec![
                    vec![1.0, 0.0],
                    vec![0.9, 0.1],
                    vec![0.0, 1.0],
                    vec![-1.0, 0.0],
                    vec![0.0, -1.0],
                    vec![0.7, 0.3],
                ],
            ))
            .await
            .expect("Failed to write vector batch");
        let messages = table_write
            .prepare_commit()
            .await
            .expect("Failed to prepare commit");
        write_builder
            .new_commit()
            .commit(messages)
            .await
            .expect("Failed to commit vector data");

        ctx.sql(
            "CALL sys.create_global_index( \
             table => 'default.vindex_order_e2e', \
             index_column => 'embedding', \
             index_type => 'ivf-flat', \
             options => 'ivf-flat.dimension=2,ivf-flat.nlist=1,ivf-flat.distance.metric=l2')",
        )
        .await
        .expect("vindex index build SQL should parse")
        .collect()
        .await
        .expect("vindex index build SQL should execute");

        let batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.vindex_order_e2e', 'embedding', '[0.0, 1.0]', 3)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");

        let ordered = extract_ids_in_order(&batches);
        assert_eq!(
            ordered,
            vec![2, 5, 1],
            "vector_search must return rows best-first by relevance, not in file order"
        );

        // The full-projection path (`SELECT *`, i.e. projection = None) must stay
        // ordered too, and round-trip the other columns.
        let star_batches = ctx
            .sql("SELECT * FROM vector_search('paimon.default.vindex_order_e2e', 'embedding', '[0.0, 1.0]', 3)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");
        assert_eq!(
            extract_ids_in_order(&star_batches),
            vec![2, 5, 1],
            "SELECT * must also be relevance-ordered"
        );

        // An outer LIMIT truncates the ranked result: top-2 of [2, 5, 1] is [2, 5].
        let limited = ctx
            .sql("SELECT id FROM vector_search('paimon.default.vindex_order_e2e', 'embedding', '[0.0, 1.0]', 3) LIMIT 2")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");
        assert_eq!(extract_ids_in_order(&limited), vec![2, 5]);
    }

    /// Regression: direct and lateral vector search results containing a string column
    /// must align the Paimon read's `Utf8` arrays with the provider's `Utf8View` schema.
    #[tokio::test]
    async fn test_vector_search_casts_string_column() {
        let (ctx, catalog, _tmp) = create_empty_vector_search_context().await;
        let identifier = Identifier::new("default", "vindex_string_e2e");

        let mut options = std::collections::HashMap::new();
        options.insert("row-tracking.enabled".to_string(), "true".to_string());
        options.insert("data-evolution.enabled".to_string(), "true".to_string());
        options.insert("global-index.enabled".to_string(), "true".to_string());
        options.insert(
            "global-index.row-count-per-shard".to_string(),
            "3".to_string(),
        );
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::new(64).unwrap()))
            .column(
                "embedding",
                DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
            )
            .options(options)
            .build()
            .expect("Failed to build table schema");
        catalog
            .create_table(&identifier, schema, false)
            .await
            .expect("Failed to create table");
        let table = catalog
            .get_table(&identifier)
            .await
            .expect("Failed to load table");

        let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
        let mut vector_builder =
            ListBuilder::new(Float32Builder::new()).with_field(element_field.clone());
        for vector in [vec![1.0, 0.0], vec![0.0, 1.0], vec![0.7, 0.3]] {
            for value in vector {
                vector_builder.values().append_value(value);
            }
            vector_builder.append(true);
        }
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, true),
            ArrowField::new("embedding", ArrowDataType::List(element_field), true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec!["zero", "one", "two"])) as ArrayRef,
                Arc::new(vector_builder.finish()) as ArrayRef,
            ],
        )
        .expect("Failed to build batch");

        let write_builder = table
            .new_write_builder()
            .with_commit_user("test-user")
            .expect("Failed to configure write builder");
        let mut table_write = write_builder
            .new_write()
            .expect("Failed to create table write");
        table_write
            .write_arrow_batch(&batch)
            .await
            .expect("Failed to write batch");
        let messages = table_write
            .prepare_commit()
            .await
            .expect("Failed to prepare commit");
        write_builder
            .new_commit()
            .commit(messages)
            .await
            .expect("Failed to commit data");

        ctx.sql(
            "CALL sys.create_global_index( \
             table => 'default.vindex_string_e2e', \
             index_column => 'embedding', \
             index_type => 'ivf-flat', \
             options => 'ivf-flat.dimension=2,ivf-flat.nlist=1,ivf-flat.distance.metric=l2')",
        )
        .await
        .expect("vindex index build SQL should parse")
        .collect()
        .await
        .expect("vindex index build SQL should execute");

        // The point of this test is that the string `name` column round-trips without
        // a Utf8/Utf8View schema-cast error (guarded by the successful collect below).
        // Relevance ordering is covered by test_vector_search_orders_by_relevance, so
        // here we only assert the hit set, order-independently.
        let batches = ctx
            .sql("SELECT id, name FROM vector_search('paimon.default.vindex_string_e2e', 'embedding', '[0.0, 1.0]', 2)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query with a string column should execute");
        let mut ids = extract_ids_in_order(&batches);
        ids.sort();
        assert_eq!(ids, vec![1, 2]);

        let query_batch = build_vector_batch(vec![10], vec![vec![0.0, 1.0]]);
        let query_table = MemTable::try_new(query_batch.schema(), vec![vec![query_batch]])
            .expect("Failed to create query vector table");
        ctx.register_temp_table("paimon.default.string_queries", Arc::new(query_table))
            .expect("Failed to register query vector table");

        let lateral_batches = ctx
            .sql(
                "SELECT r.id, r.name \
                 FROM paimon.default.string_queries q \
                 CROSS JOIN LATERAL vector_search( \
                     'paimon.default.vindex_string_e2e', \
                     'embedding', \
                     q.embedding, \
                     2 \
                 ) AS r",
            )
            .await
            .expect("lateral vector search SQL should parse")
            .collect()
            .await
            .expect("lateral vector search with a string column should execute");
        let mut lateral_ids = extract_ids_in_order(&lateral_batches);
        lateral_ids.sort();
        assert_eq!(lateral_ids, vec![1, 2]);
        let mut lateral_names = lateral_batches
            .iter()
            .flat_map(|batch| {
                let names = batch.column_by_name("name").expect("Expected name column");
                (0..batch.num_rows())
                    .map(|row| string_value(names.as_ref(), row).to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        lateral_names.sort();
        assert_eq!(lateral_names, vec!["one", "two"]);
    }

    #[tokio::test]
    async fn test_vector_search_branch() {
        let (ctx, catalog, _tmp) = create_java_vindex_vector_search_context().await;
        let identifier = Identifier::new("default", "test_java_vindex_vector");
        let table = catalog.get_table(&identifier).await.expect("load table");
        let snapshot_manager = table.snapshot_manager();
        let snapshot = snapshot_manager
            .get_latest_snapshot()
            .await
            .expect("load latest snapshot")
            .expect("latest snapshot");
        table
            .tag_manager()
            .create("branch-source", &snapshot)
            .await
            .expect("create tag");
        BranchManager::new(table.file_io().clone(), table.location().to_string())
            .create_branch_from_tag("b1", "branch-source")
            .await
            .expect("create branch");
        table
            .file_io()
            .delete_dir(&snapshot_manager.snapshot_dir())
            .await
            .expect("delete main snapshots");

        let batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.test_java_vindex_vector$branch_b1', 'embedding', '[1.0, 0.0, 0.0, 0.0]', 3)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("branch query should execute");

        let ids = extract_ids(&batches);
        assert_eq!(ids.len(), 3);
        assert!(ids.contains(&0));
    }

    #[tokio::test]
    async fn test_vector_search_top6_returns_all() {
        let (ctx, _catalog, _tmp) = create_java_vindex_vector_search_context().await;
        let batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.test_java_vindex_vector', 'embedding', '[1.0, 0.0, 0.0, 0.0]', 6)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");

        let ids = extract_ids(&batches);
        assert_eq!(ids, vec![0, 1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn test_vector_search_without_matching_index_returns_empty() {
        let (ctx, catalog, _tmp) = create_java_vindex_vector_search_context().await;
        let table = catalog
            .get_table(&Identifier::new("default", "test_java_vindex_vector"))
            .await
            .expect("load table");
        let dropped = table
            .new_global_index_drop_builder()
            .with_index_column("embedding")
            .with_index_type("ivf-flat")
            .execute()
            .await
            .expect("drop vector indexes");
        assert!(
            dropped > 0,
            "the fixture must have a vector index to remove"
        );

        let batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.test_java_vindex_vector', 'embedding', '[1.0, 0.0, 0.0, 0.0]', 10)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");

        let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
        assert_eq!(
            total_rows, 0,
            "vector_search without a matching vindex index should not fall back to a full table scan"
        );
    }

    #[tokio::test]
    async fn test_vector_search_rejects_missing_column() {
        let (ctx, _catalog, _tmp) = create_java_vindex_vector_search_context().await;
        let error = ctx
            .sql("SELECT id FROM vector_search('paimon.default.test_java_vindex_vector', 'missing_embedding', '[1.0]', 10)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("Search column 'missing_embedding' does not exist"));
    }

    async fn window_search_context() -> (SQLContext, tempfile::TempDir) {
        let (tmp, warehouse) = extract_test_warehouse("test_java_vindex_vector.tar.gz");
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse);
        let catalog = Arc::new(FileSystemCatalog::new(options).unwrap());
        let mut ctx = SQLContext::new();
        ctx.register_catalog("paimon", catalog).await.unwrap();
        let batch = build_vector_batch(vec![10], vec![vec![1.0, 0.0, 0.0, 0.0]]);
        let queries = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
        ctx.register_temp_table("paimon.default.queries", Arc::new(queries))
            .unwrap();
        (ctx, tmp)
    }

    async fn search_ids(ctx: &SQLContext, sql: &str) -> Result<Vec<i32>, String> {
        let batches = ctx
            .sql(sql)
            .await
            .map_err(|e| e.to_string())?
            .collect()
            .await
            .map_err(|e| e.to_string())?;
        Ok(extract_ids_in_order(&batches))
    }

    const VECTOR_SQL: &str = "SELECT id FROM vector_search( \
        'paimon.default.test_java_vindex_vector', 'embedding', '[1.0, 0.0, 0.0, 0.0]', 1)";
    const LATERAL_SQL: &str = "SELECT r.id FROM paimon.default.queries q \
        CROSS JOIN LATERAL vector_search( \
        'paimon.default.test_java_vindex_vector', 'embedding', q.embedding, 1) AS r";
    const BASE_SQL: &str = "SELECT id FROM paimon.default.test_java_vindex_vector";

    #[tokio::test]
    async fn test_data_evolution_search_reads_hits_from_the_index_snapshot() {
        let (ctx, _tmp) = window_search_context().await;
        let hybrid = "SELECT id FROM hybrid_search( \
            'paimon.default.test_java_vindex_vector', \
            array(named_struct('field', 'embedding', 'query_vector', array(1.0, 0.0, 0.0, 0.0), \
                'limit', 3, 'weight', 1.0)), array(), 3, 'rrf')";
        let expected = search_ids(&ctx, hybrid).await.unwrap();
        assert!(!expected.is_empty());
        for (key, value) in [
            ("incremental-between", "1,1"),
            ("scan.file-creation-time-millis", "9223372036854775807"),
        ] {
            ctx.sql(&format!("SET 'paimon.{key}' = '{value}'"))
                .await
                .unwrap();
            assert!(search_ids(&ctx, BASE_SQL).await.unwrap().is_empty());
            for sql in [
                VECTOR_SQL,
                LATERAL_SQL,
                &format!("{LATERAL_SQL} WHERE r.id = 0"),
            ] {
                assert_eq!(search_ids(&ctx, sql).await.unwrap(), [0], "{sql}");
            }
            assert_eq!(search_ids(&ctx, hybrid).await.unwrap(), expected);
            ctx.sql(&format!("RESET 'paimon.{key}'")).await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_data_evolution_full_text_search_uses_the_index_snapshot() {
        let (ctx, _tmp) = window_search_context().await;
        for sql in [
            "CREATE TABLE paimon.default.ft_build (id INT, name VARCHAR(100)) WITH ( \
             'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true', \
             'global-index.enabled' = 'true', 'global-index.row-count-per-shard' = '2')",
            "INSERT INTO paimon.default.ft_build (id, name) VALUES \
             (1, 'apache paimon lake'), (2, 'rust engine'), (3, NULL), (4, 'paimon rust reader')",
            "CALL sys.create_global_index(table => 'default.ft_build', \
             index_column => 'name', index_type => 'Full-Text')",
        ] {
            ctx.sql(sql).await.unwrap().collect().await.unwrap();
        }
        let query = "CALL sys.full_text_search(table => 'default.ft_build', \
            column => 'name', query => 'paimon', top_k => 10, projection => 'id, name')";
        let mut ids = search_ids(&ctx, query).await.unwrap();
        ids.sort_unstable();
        assert_eq!(ids, [1, 4]);
        ctx.sql("SET 'paimon.incremental-between' = '1,1'")
            .await
            .unwrap();
        assert!(search_ids(&ctx, "SELECT id FROM paimon.default.ft_build")
            .await
            .unwrap()
            .is_empty());
        let mut actual = search_ids(&ctx, query).await.unwrap();
        actual.sort_unstable();
        assert_eq!(actual, ids);
    }

    #[tokio::test]
    async fn test_vector_search_java_vindex_table() {
        let (ctx, _catalog, _tmp) = create_java_vindex_vector_search_context().await;
        let batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.test_java_vindex_vector', 'embedding', '[1.0, 0.0, 0.0, 0.0]', 3)")
            .await
            .expect("SQL should parse")
            .collect()
            .await
            .expect("query should execute");

        let ids = extract_ids(&batches);
        assert_eq!(ids, vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn test_vector_search_filters_without_scalar_index() {
        let (ctx, _catalog, _tmp) = create_java_vindex_vector_search_context().await;
        let batches = ctx.sql(
            "SELECT id FROM vector_search('paimon.default.test_java_vindex_vector', 'embedding', '[1.0, 0.0, 0.0, 0.0]', 1) WHERE id = 2",
        ).await.unwrap().collect().await.unwrap();
        assert_eq!(extract_ids_in_order(&batches), vec![2]);

        let queries = build_vector_batch(
            vec![10, 20],
            vec![vec![1.0, 0.0, 0.0, 0.0], vec![0.0, 1.0, 0.0, 0.0]],
        );
        let table = MemTable::try_new(queries.schema(), vec![vec![queries]]).unwrap();
        ctx.register_temp_table("paimon.default.unindexed_filter_queries", Arc::new(table))
            .unwrap();
        let batches = ctx.sql(
            "SELECT q.id AS query_id, r.id AS result_id FROM paimon.default.unindexed_filter_queries q \
             CROSS JOIN LATERAL vector_search('paimon.default.test_java_vindex_vector', 'embedding', q.embedding, 1) AS r \
             WHERE r.id = 2 ORDER BY query_id",
        ).await.unwrap().collect().await.unwrap();
        assert_eq!(extract_query_result_ids(&batches), vec![(10, 2), (20, 2)]);
    }

    #[tokio::test]
    async fn test_vector_search_lateral_join_uses_query_vectors() {
        let (ctx, _catalog, _tmp) = create_java_vindex_vector_search_context().await;
        ctx.sql(
            "CALL sys.create_global_index( \
             table => 'default.test_java_vindex_vector', \
             index_column => 'id', \
             index_type => 'btree')",
        )
        .await
        .expect("BTree index build SQL should parse")
        .collect()
        .await
        .expect("BTree index build SQL should execute");
        let query_batch = build_vector_batch(
            vec![10, 20],
            vec![vec![1.0, 0.0, 0.0, 0.0], vec![0.0, 1.0, 0.0, 0.0]],
        );
        let query_table = MemTable::try_new(query_batch.schema(), vec![vec![query_batch]])
            .expect("Failed to create query vector table");
        ctx.register_temp_table("paimon.default.queries", Arc::new(query_table))
            .expect("Failed to register query vector table");

        let batches = ctx
            .sql(
                "SELECT q.id AS query_id, r.id AS result_id \
                 FROM paimon.default.queries q \
                 CROSS JOIN LATERAL vector_search('paimon.default.test_java_vindex_vector', 'embedding', q.embedding, 2) AS r \
                 ORDER BY query_id, result_id",
            )
            .await
            .expect("lateral vector_search SQL should parse")
            .collect()
            .await
            .expect("lateral vector_search query should execute");

        let rows = extract_query_result_ids(&batches);
        assert_eq!(rows, vec![(10, 0), (10, 1), (20, 1), (20, 2)]);

        let filtered = ctx
            .sql(
                "SELECT q.id AS query_id, r.id AS result_id \
                 FROM paimon.default.queries q \
                 CROSS JOIN LATERAL vector_search('paimon.default.test_java_vindex_vector', 'embedding', q.embedding, 1) AS r \
                 WHERE r.id = 2 \
                 ORDER BY query_id, result_id",
            )
            .await
            .expect("filtered lateral vector_search SQL should parse")
            .collect()
            .await
            .expect("filtered lateral vector_search query should execute");
        assert_eq!(
            extract_query_result_ids(&filtered),
            vec![(10, 2), (20, 2)],
            "the target-side filter must be applied before each lateral Top-K"
        );

        let mixed_filter = ctx
            .sql(
                "SELECT q.id AS query_id, r.id AS result_id \
                 FROM paimon.default.queries q \
                 CROSS JOIN LATERAL vector_search('paimon.default.test_java_vindex_vector', 'embedding', q.embedding, 1) AS r \
                 WHERE q.id = 10 AND r.id = 2 \
                 ORDER BY query_id, result_id",
            )
            .await
            .expect("mixed-filter lateral vector_search SQL should parse")
            .collect()
            .await
            .expect("mixed-filter lateral vector_search query should execute");
        assert_eq!(
            extract_query_result_ids(&mixed_filter),
            vec![(10, 2)],
            "target-only conjuncts must be pre-filtered while left conjuncts remain residual"
        );

        let cross_side_filter = ctx
            .sql(
                "SELECT q.id AS query_id, r.id AS result_id \
                 FROM paimon.default.queries q \
                 CROSS JOIN LATERAL vector_search('paimon.default.test_java_vindex_vector', 'embedding', q.embedding, 1) AS r \
                 WHERE r.id = 2 AND q.id = r.id * 5 \
                 ORDER BY query_id, result_id",
            )
            .await
            .expect("cross-side filtered lateral vector_search SQL should parse")
            .collect()
            .await
            .expect("cross-side filtered lateral vector_search query should execute");
        assert_eq!(
            extract_query_result_ids(&cross_side_filter),
            vec![(10, 2)],
            "cross-side conjuncts must remain residual"
        );
    }

    #[tokio::test]
    async fn test_lateral_vector_search_sequential_partitions_share_scalar_prefilter_snapshot() {
        check_lateral_snapshot(
            "SELECT r.id \
             FROM paimon.default.refresh_queries q \
             CROSS JOIN LATERAL vector_search('paimon.default.test_java_vindex_vector', \
                 'embedding', q.embedding, 1) AS r WHERE r.id = 6",
            &[],
            &[6],
            extract_ids_in_order,
        )
        .await;
    }

    #[tokio::test]
    async fn test_lateral_vector_search_pins_snapshot_with_options_only() {
        check_lateral_snapshot(
            "SELECT r.id \
             FROM paimon.default.refresh_queries q \
             CROSS JOIN LATERAL vector_search('paimon.default.test_java_vindex_vector', \
                 'embedding', q.embedding, 10, 'vector-index.search-mode=detail') AS r",
            &[0, 1, 2, 3, 4, 5],
            &[0, 6, 1, 2, 3, 4, 5],
            extract_ids_in_order,
        )
        .await;
    }

    #[tokio::test]
    async fn test_lateral_range_search_pins_snapshot_without_filter() {
        check_lateral_snapshot(
            "SELECT r.id \
             FROM paimon.default.refresh_queries q \
             CROSS JOIN LATERAL vector_search('paimon.default.test_java_vindex_vector', \
                 'embedding', q.embedding, 0, 'max_distance=0;vector-index.search-mode=detail') AS r",
            &[0],
            &[0, 6],
            extract_ids,
        )
        .await;
    }

    async fn check_lateral_snapshot(
        sql: &str,
        before: &[i32],
        after: &[i32],
        ids: fn(&[RecordBatch]) -> Vec<i32>,
    ) {
        let (ctx, catalog, _tmp) = create_java_vindex_vector_search_context().await;
        ctx.sql(
            "CALL sys.create_global_index( \
             table => 'default.test_java_vindex_vector', \
             index_column => 'id', \
             index_type => 'btree')",
        )
        .await
        .expect("initial BTree index build SQL should parse")
        .collect()
        .await
        .expect("initial BTree index build should execute");

        let first_query_batch = build_vector_batch(vec![10], vec![vec![1.0, 0.0, 0.0, 0.0]]);
        let second_query_batch = build_vector_batch(vec![20], vec![vec![1.0, 0.0, 0.0, 0.0]]);
        let query_table = MemTable::try_new(
            first_query_batch.schema(),
            vec![vec![first_query_batch], vec![second_query_batch]],
        )
        .expect("Failed to create partitioned query vector table");
        ctx.register_temp_table("paimon.default.refresh_queries", Arc::new(query_table))
            .expect("Failed to register query vector table");

        let dataframe = ctx.sql(sql).await.expect("lateral SQL should parse");
        let physical_plan = dataframe
            .create_physical_plan()
            .await
            .expect("physical plan should be created");
        assert_eq!(
            physical_plan.output_partitioning().partition_count(),
            2,
            "the regression requires sequential execution of two input partitions"
        );

        let task_context = ctx.ctx().task_ctx();
        let first = datafusion::physical_plan::common::collect(
            physical_plan
                .execute(0, Arc::clone(&task_context))
                .expect("first partition should start"),
        )
        .await
        .expect("first partition should finish");
        assert_eq!(ids(&first), before);

        let identifier = Identifier::new("default", "test_java_vindex_vector");
        let table = catalog
            .get_table(&identifier)
            .await
            .expect("load vector target table");
        let write_builder = table
            .new_write_builder()
            .with_commit_user("test-user")
            .expect("configure target append");
        let mut writer = write_builder.new_write().expect("create target writer");
        writer
            .write_arrow_batch(&build_vector_batch(vec![6], vec![vec![1.0, 0.0, 0.0, 0.0]]))
            .await
            .expect("append target row");
        let messages = writer
            .prepare_commit()
            .await
            .expect("prepare target append");
        write_builder
            .new_commit()
            .commit(messages)
            .await
            .expect("commit target append");

        ctx.sql(
            "CALL sys.create_global_index( \
             table => 'default.test_java_vindex_vector', \
             index_column => 'embedding', \
             index_type => 'ivf-flat', \
             options => 'ivf-flat.dimension=4,ivf-flat.nlist=1,ivf-flat.distance.metric=l2')",
        )
        .await
        .expect("incremental vector index build SQL should parse")
        .collect()
        .await
        .expect("incremental vector index build should execute");
        ctx.sql(
            "CALL sys.create_global_index( \
             table => 'default.test_java_vindex_vector', \
             index_column => 'id', \
             index_type => 'btree')",
        )
        .await
        .expect("incremental BTree index build SQL should parse")
        .collect()
        .await
        .expect("incremental BTree index build should execute");

        let second = datafusion::physical_plan::common::collect(
            physical_plan
                .execute(1, Arc::clone(&task_context))
                .expect("second partition should start"),
        )
        .await
        .expect("second partition should finish");
        assert_eq!(
            ids(&second),
            before,
            "sequential partitions in one execution must use the same snapshot"
        );

        drop(task_context);
        let refreshed = datafusion::physical_plan::common::collect(
            physical_plan
                .execute(1, ctx.ctx().task_ctx())
                .expect("refreshed execution should start"),
        )
        .await
        .expect("refreshed execution should finish");
        assert_eq!(
            ids(&refreshed),
            after,
            "a reused physical plan must refresh the snapshot for a new execution"
        );
    }

    #[tokio::test]
    async fn test_diskann_build_then_vector_search_query() {
        let (ctx, catalog, _tmp) = create_empty_vector_search_context().await;
        let identifier = Identifier::new("default", "diskann_build_query_e2e");
        catalog
            .create_table(&identifier, build_vindex_table_schema(), false)
            .await
            .expect("Failed to create table");
        let table = catalog
            .get_table(&identifier)
            .await
            .expect("Failed to load table");

        let write_builder = table
            .new_write_builder()
            .with_commit_user("test-user")
            .expect("Failed to configure write builder");
        let mut table_write = write_builder
            .new_write()
            .expect("Failed to create table write");
        table_write
            .write_arrow_batch(&build_vector_batch(
                vec![0, 1, 2, 3, 4, 5],
                vec![
                    vec![1.0, 0.0],
                    vec![0.9, 0.1],
                    vec![0.0, 1.0],
                    vec![-1.0, 0.0],
                    vec![0.0, -1.0],
                    vec![0.7, 0.3],
                ],
            ))
            .await
            .expect("Failed to write vector batch");
        let messages = table_write
            .prepare_commit()
            .await
            .expect("Failed to prepare commit");
        write_builder
            .new_commit()
            .commit(messages)
            .await
            .expect("Failed to commit vector data");

        ctx.sql("CALL sys.create_global_index(table => 'default.diskann_build_query_e2e', index_column => 'embedding', index_type => 'diskann', options => 'diskann.dimension=2,diskann.distance.metric=cosine,diskann.pq.bits=4,diskann.pq.m=1')")
            .await
            .expect("DiskANN index build SQL should parse")
            .collect()
            .await
            .expect("DiskANN index build SQL should execute");

        let index_batches = ctx
            .sql("SELECT index_type, row_count, row_range_start, row_range_end, index_field_name FROM paimon.default.`diskann_build_query_e2e$table_indexes` WHERE index_type = 'diskann'")
            .await
            .expect("index metadata SQL should parse")
            .collect()
            .await
            .expect("index metadata query should execute");
        let index_rows = extract_index_rows(&index_batches);
        assert_eq!(
            index_rows,
            vec![
                ("diskann".to_string(), 3, 0, 2, "embedding".to_string()),
                ("diskann".to_string(), 3, 3, 5, "embedding".to_string()),
            ]
        );

        let search_batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.diskann_build_query_e2e', 'embedding', '[1.0, 0.0]', 2)")
            .await
            .expect("vector_search SQL should parse")
            .collect()
            .await
            .expect("vector_search query should execute");
        let ids = extract_ids(&search_batches);
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&0), "exact vector match should be returned");
        assert!(
            ids.iter().any(|id| matches!(id, 1 | 5)),
            "one same-direction neighbor should be returned, got {ids:?}"
        );
    }

    #[tokio::test]
    async fn test_vindex_build_then_vector_search_query() {
        let (ctx, catalog, _tmp) = create_empty_vector_search_context().await;
        let identifier = Identifier::new("default", "vindex_build_query_e2e");
        catalog
            .create_table(&identifier, build_vindex_table_schema(), false)
            .await
            .expect("Failed to create table");
        let table = catalog
            .get_table(&identifier)
            .await
            .expect("Failed to load table");

        let write_builder = table
            .new_write_builder()
            .with_commit_user("test-user")
            .expect("Failed to configure write builder");
        let mut table_write = write_builder
            .new_write()
            .expect("Failed to create table write");
        table_write
            .write_arrow_batch(&build_vector_batch(
                vec![0, 1, 2, 3, 4, 5],
                vec![
                    vec![1.0, 0.0],
                    vec![0.9, 0.1],
                    vec![0.0, 1.0],
                    vec![-1.0, 0.0],
                    vec![0.0, -1.0],
                    vec![0.7, 0.3],
                ],
            ))
            .await
            .expect("Failed to write vector batch");
        let messages = table_write
            .prepare_commit()
            .await
            .expect("Failed to prepare commit");
        write_builder
            .new_commit()
            .commit(messages)
            .await
            .expect("Failed to commit vector data");

        ctx.sql(
            "CALL sys.create_global_index( \
             table => 'default.vindex_build_query_e2e', \
             index_column => 'embedding', \
             index_type => 'ivf-flat', \
             options => 'ivf-flat.dimension=2,ivf-flat.nlist=1,ivf-flat.distance.metric=l2')",
        )
        .await
        .expect("vindex index build SQL should parse")
        .collect()
        .await
        .expect("vindex index build SQL should execute");

        ctx.sql(
            "CALL sys.create_global_index( \
             table => 'default.vindex_build_query_e2e', \
             index_column => 'id', \
             index_type => 'btree')",
        )
        .await
        .expect("BTree index build SQL should parse")
        .collect()
        .await
        .expect("BTree index build SQL should execute");

        let index_batches = ctx
            .sql("SELECT index_type, row_count, row_range_start, row_range_end, index_field_name FROM paimon.default.`vindex_build_query_e2e$table_indexes` WHERE index_type = 'ivf-flat'")
            .await
            .expect("index metadata SQL should parse")
            .collect()
            .await
            .expect("index metadata query should execute");
        let index_rows = extract_index_rows(&index_batches);
        assert_eq!(
            index_rows,
            vec![
                ("ivf-flat".to_string(), 3, 0, 2, "embedding".to_string()),
                ("ivf-flat".to_string(), 3, 3, 5, "embedding".to_string()),
            ]
        );

        let search_batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.vindex_build_query_e2e', 'embedding', '[1.0, 0.0]', 2)")
            .await
            .expect("vector_search SQL should parse")
            .collect()
            .await
            .expect("vector_search query should execute");
        let ids = extract_ids(&search_batches);
        assert_eq!(ids, vec![0, 1]);

        let filtered_batches = ctx
            .sql("SELECT id FROM vector_search('paimon.default.vindex_build_query_e2e', 'embedding', '[1.0, 0.0]', 2) WHERE id >= 4")
            .await
            .expect("filtered vector_search SQL should parse")
            .collect()
            .await
            .expect("filtered vector_search query should execute");
        assert_eq!(
            extract_ids_in_order(&filtered_batches),
            vec![5, 4],
            "the scalar predicate must be applied before vector Top-K without losing rank order"
        );
    }
}

// ======================= Hybrid Search Tests =======================

mod hybrid_search_tests {
    use std::sync::Arc;

    use super::common::{
        assert_sql_error, collect_id_name_from_batches_in_order, collect_id_name_in_batch_order,
        exec, row_count, setup_cached_sql_context,
    };
    use datafusion::arrow::array::{Array, Int64Array, StringViewArray};
    use datafusion::arrow::array::{Float32Array, Int32Array};
    use datafusion::arrow::record_batch::RecordBatch;
    use paimon::catalog::Identifier;
    use paimon::table::BranchManager;
    use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
    use paimon_datafusion::SQLContext;

    fn extract_test_warehouse(archive_name: &str) -> (tempfile::TempDir, String) {
        let archive_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("testdata")
            .join(archive_name);
        let file = std::fs::File::open(&archive_path)
            .unwrap_or_else(|e| panic!("Failed to open {}: {e}", archive_path.display()));
        let decoder = flate2::read::GzDecoder::new(file);
        let mut archive = tar::Archive::new(decoder);

        let tmp = tempfile::tempdir().expect("Failed to create temp dir");
        let db_dir = tmp.path().join("default.db");
        std::fs::create_dir_all(&db_dir).unwrap();
        archive.unpack(&db_dir).unwrap();

        let warehouse = format!("file://{}", tmp.path().display());
        (tmp, warehouse)
    }

    async fn create_hybrid_search_context(
    ) -> (SQLContext, Arc<FileSystemCatalog>, tempfile::TempDir) {
        let (tmp, warehouse) = extract_test_warehouse("test_java_vindex_vector.tar.gz");
        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, warehouse);
        let catalog = Arc::new(FileSystemCatalog::new(options).expect("Failed to create catalog"));

        let mut ctx = SQLContext::new();
        ctx.register_catalog("paimon", catalog.clone())
            .await
            .expect("Failed to register catalog");
        (ctx, catalog, tmp)
    }

    fn extract_ids(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<i32> {
        let mut ids = Vec::new();
        for batch in batches {
            let id_array = batch
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                .expect("Expected Int32Array for id");
            for i in 0..batch.num_rows() {
                ids.push(id_array.value(i));
            }
        }
        ids.sort();
        ids
    }

    fn extract_scored_ids(
        batches: &[datafusion::arrow::record_batch::RecordBatch],
    ) -> Vec<(i32, f32)> {
        let mut rows = Vec::new();
        for batch in batches {
            let id_array = batch
                .column_by_name("id")
                .and_then(|column| column.as_any().downcast_ref::<Int32Array>())
                .expect("Expected Int32Array for id");
            let score_array = batch
                .column_by_name("__paimon_search_score")
                .and_then(|column| column.as_any().downcast_ref::<Float32Array>())
                .expect("Expected Float32Array for __paimon_search_score");
            for row in 0..batch.num_rows() {
                rows.push((id_array.value(row), score_array.value(row)));
            }
        }
        rows
    }

    fn extract_scores(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<f32> {
        let mut scores = Vec::new();
        for batch in batches {
            assert_eq!(batch.num_columns(), 1, "only the score column was selected");
            let score_array = batch
                .column_by_name("__paimon_search_score")
                .and_then(|column| column.as_any().downcast_ref::<Float32Array>())
                .expect("Expected Float32Array for __paimon_search_score");
            scores.extend((0..batch.num_rows()).map(|row| score_array.value(row)));
        }
        scores
    }

    const PK_SEARCH: &str = r#"hybrid_search(
        'test_db.docs',
        array(named_struct('field', 'embedding', 'query_vector', array(1.0, 0.0), 'limit', 3)),
        array(named_struct('column', 'name', 'query', '{"match":{"query":"paimon"}}')),
        2, 'rrf')"#;

    async fn create_empty_pk_hybrid_table() -> (tempfile::TempDir, SQLContext) {
        let (tmp, ctx) = setup_cached_sql_context().await;
        ctx.set_current_database("test_db").await.unwrap();
        exec(
            &ctx,
            r#"CREATE TABLE docs (
                id INT NOT NULL, name STRING, embedding VECTOR<FLOAT, 2>, PRIMARY KEY (id)
            ) WITH (
                'bucket'='1', 'write-only'='true', 'deletion-vectors.enabled'='true',
                'target-file-row-num'='2',
                'pk-full-text.index.columns'='name', 'pk-vector.index.columns'='embedding',
                'fields.embedding.pk-vector.index.type'='ivf-flat',
                'fields.embedding.pk-vector.distance.metric'='l2',
                'fields.embedding.pk-vector.index.options'='{"nlist":1}'
            )"#,
        )
        .await;
        (tmp, ctx)
    }

    async fn create_pk_hybrid_search_context() -> (tempfile::TempDir, SQLContext) {
        let (tmp, ctx) = create_empty_pk_hybrid_table().await;
        exec(
            &ctx,
            "INSERT INTO docs VALUES
                (1, 'first', CAST([1, 0] AS VECTOR<FLOAT, 2>)),
                (2, 'second', CAST([2, 0] AS VECTOR<FLOAT, 2>)),
                (3, 'paimon', CAST([3, 0] AS VECTOR<FLOAT, 2>))",
        )
        .await;
        exec(&ctx, "CALL sys.compact(table => 'test_db.docs')").await;
        (tmp, ctx)
    }

    async fn query(ctx: &SQLContext, sql: &str) -> Vec<RecordBatch> {
        ctx.sql(sql).await.unwrap().collect().await.unwrap()
    }

    #[tokio::test]
    async fn test_pk_hybrid_search_projects_fused_scores_in_rank_order() {
        let (_tmp, ctx) = create_pk_hybrid_search_context().await;
        // Rows 1 and 3 both have position 0 in different compacted files.
        assert_eq!(row_count(&ctx, "SELECT file_path FROM docs$files").await, 2);
        // Vector ranks 1, 2, 3. Only row 3 matches the text, so it wins fusion
        // even though it falls outside the final K in the vector route.
        let rows = query(
            &ctx,
            &format!("SELECT __paimon_search_score, name, id FROM {PK_SEARCH}"),
        )
        .await;
        assert_eq!(
            collect_id_name_from_batches_in_order(&rows),
            [(3, "paimon".into()), (1, "first".into())]
        );
        let scores = extract_scored_ids(&rows);
        assert!((scores[0].1 - (1.0 / 63.0 + 1.0 / 61.0)).abs() < 1e-6);
        assert!((scores[1].1 - 1.0 / 61.0).abs() < 1e-6);
        let only_scores = query(
            &ctx,
            &format!("SELECT __paimon_search_score FROM {PK_SEARCH}"),
        )
        .await;
        assert_eq!(extract_scores(&only_scores), [scores[0].1, scores[1].1]);
        let count = query(&ctx, &format!("SELECT COUNT(*) FROM {PK_SEARCH}")).await;
        assert_eq!(
            count[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            2
        );

        let all = query(&ctx, &format!("SELECT * FROM {PK_SEARCH}")).await;
        let schema = all[0].schema();
        assert_eq!(schema.fields().len(), 4);
        assert_eq!(schema.field(3).name(), "__paimon_search_score");
        assert!(schema.field(3).is_nullable());
        assert_eq!(extract_scored_ids(&all), scores);
    }

    #[tokio::test]
    async fn test_pk_hybrid_search_applies_sql_filters_and_limits_after_fusion() {
        let (_tmp, ctx) = create_pk_hybrid_search_context().await;
        let sql = format!("SELECT id FROM {PK_SEARCH}");
        for (suffix, expected) in [
            ("LIMIT 1", vec![3]),
            ("LIMIT 1 OFFSET 1", vec![1]),
            ("WHERE id = 2", vec![]),
            ("WHERE id <> 3 LIMIT 1", vec![1]),
            ("WHERE __paimon_search_score > 0.02", vec![3]),
        ] {
            let rows = query(&ctx, &format!("{sql} {suffix}")).await;
            assert_eq!(extract_ids(&rows), expected, "{suffix}");
        }
    }

    #[tokio::test]
    async fn test_pk_hybrid_search_validates_routes_on_an_empty_table() {
        let (_tmp, ctx) = create_empty_pk_hybrid_table().await;
        let rows = query(&ctx, &format!("SELECT id FROM {PK_SEARCH}")).await;
        assert!(rows.iter().all(|batch| batch.num_rows() == 0));
        let invalid = PK_SEARCH.replace(r#"{"match":{"query":"paimon"}}"#, "");
        assert_sql_error(
            &ctx,
            &format!("SELECT id FROM {invalid}"),
            "Query text cannot be empty",
        )
        .await;
    }

    #[tokio::test]
    async fn test_pk_hybrid_search_empty_hits_and_mixed_routes() {
        let (_tmp, ctx) = create_pk_hybrid_search_context().await;
        let rows = query(
            &ctx,
            r#"SELECT __paimon_search_score FROM hybrid_search('test_db.docs', array(),
                array(named_struct('column', 'name', 'query', '{"match":{"query":"absent"}}')), 2)"#,
        )
        .await;
        assert!(rows.iter().all(|batch| batch.num_rows() == 0));
        let mixed = PK_SEARCH.replace("'name'", "'unindexed'");
        assert_sql_error(&ctx, &format!("SELECT id FROM {mixed}"), "address spaces").await;
    }

    #[tokio::test]
    async fn test_pk_hybrid_search_keeps_planned_snapshot_across_compaction() {
        let (_tmp, ctx) = create_pk_hybrid_search_context().await;
        let sql = format!("SELECT id, name FROM {PK_SEARCH}");
        let plan = ctx
            .sql(&sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        exec(&ctx, "DELETE FROM docs WHERE id = 3").await;
        exec(
            &ctx,
            "INSERT INTO docs VALUES (1, 'updated', CAST([1, 0] AS VECTOR<FLOAT, 2>))",
        )
        .await;
        exec(&ctx, "CALL sys.compact(table => 'test_db.docs')").await;
        let prior = datafusion::physical_plan::collect(plan, ctx.ctx().task_ctx())
            .await
            .unwrap();
        assert_eq!(
            collect_id_name_from_batches_in_order(&prior),
            [(3, "paimon".into()), (1, "first".into())]
        );
        assert_eq!(
            collect_id_name_in_batch_order(&ctx, &sql).await,
            [(1, "updated".into()), (2, "second".into())]
        );
    }

    #[tokio::test]
    async fn test_hybrid_search_exposes_ranked_scores() {
        let (ctx, _catalog, _tmp) = create_hybrid_search_context().await;
        let batches = ctx
            .sql(
                "SELECT __paimon_search_score, id FROM hybrid_search( \
                 'paimon.default.test_java_vindex_vector', \
                 array(named_struct( \
                   'field', 'embedding', \
                   'query_vector', array(1.0, 0.0, 0.0, 0.0), \
                   'limit', 3, \
                   'weight', 1.0)), \
                 array(), \
                 3, \
                 'rrf') \
                 ORDER BY __paimon_search_score DESC",
            )
            .await
            .expect("hybrid_search score SQL should parse")
            .collect()
            .await
            .expect("hybrid_search score query should execute");

        let rows = extract_scored_ids(&batches);
        assert_eq!(rows.len(), 3);
        for ((id, score), (expected_id, expected_score)) in
            rows.into_iter()
                .zip([(0, 1.0 / 61.0), (1, 1.0 / 62.0), (2, 1.0 / 63.0)])
        {
            assert_eq!(id, expected_id);
            assert!(
                (score - expected_score).abs() < 1e-6,
                "score for id {id}: expected {expected_score}, got {score}"
            );
        }
    }

    #[tokio::test]
    async fn test_hybrid_search_score_only_and_empty_results() {
        let (ctx, _catalog, _tmp) = create_hybrid_search_context().await;
        let score_batches = ctx
            .sql(
                "SELECT __paimon_search_score FROM hybrid_search( \
                 'paimon.default.test_java_vindex_vector', \
                 array(named_struct( \
                   'field', 'embedding', \
                   'query_vector', array(1.0, 0.0, 0.0, 0.0), \
                   'limit', 3, \
                   'weight', 1.0)), \
                 array(), \
                 3, \
                 'rrf') \
                 ORDER BY __paimon_search_score DESC",
            )
            .await
            .expect("score-only hybrid_search SQL should parse")
            .collect()
            .await
            .expect("score-only hybrid_search query should execute");

        let scores = extract_scores(&score_batches);
        assert_eq!(scores.len(), 3);
        for (score, expected) in scores.into_iter().zip([1.0 / 61.0, 1.0 / 62.0, 1.0 / 63.0]) {
            assert!((score - expected).abs() < 1e-6);
        }

        let missing_error = ctx
            .sql(
                "SELECT __paimon_search_score FROM hybrid_search( \
                 'paimon.default.test_java_vindex_vector', \
                 array(named_struct( \
                   'field', 'missing_embedding', \
                   'query_vector', array(1.0), \
                   'limit', 3, \
                   'weight', 1.0)), \
                 array(), \
                 3, \
                 'rrf')",
            )
            .await
            .expect("invalid-column hybrid_search SQL should parse")
            .collect()
            .await
            .expect_err("an unknown vector column must not silently return empty");
        assert!(missing_error.to_string().contains("does not exist"));
        super::common::exec(
            &ctx,
            "CREATE TABLE paimon.default.hybrid_empty (id INT, embedding ARRAY<FLOAT>) \
             WITH ('row-tracking.enabled' = 'true')",
        )
        .await;
        let empty_batches = ctx
            .sql(
                "SELECT __paimon_search_score FROM hybrid_search( \
             'paimon.default.hybrid_empty', \
             array(named_struct('field', 'embedding', 'query_vector', array(1.0), 'limit', 3)), \
             array(), 3, 'rrf')",
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            empty_batches
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            0
        );
    }

    #[tokio::test]
    async fn test_hybrid_search_score_with_fulltext_definition() {
        let (_tmp, ctx) = super::common::setup_sql_context().await;
        super::common::exec(
            &ctx,
            "CREATE TABLE paimon.test_db.hybrid_raw_fulltext (id INT, content STRING) \
             WITH ( \
               'row-tracking.enabled' = 'true', \
               'bucket' = '-1', \
               'data-evolution.enabled' = 'true', \
               'global-index.enabled' = 'true', \
               'global-index.search-mode' = 'full')",
        )
        .await;
        super::common::exec(
            &ctx,
            "INSERT INTO paimon.test_db.hybrid_raw_fulltext (id, content) VALUES \
             (1, 'paimon search'), (2, 'other'), (3, 'paimon table')",
        )
        .await;

        const SEARCH: &str = "hybrid_search( \
             'paimon.test_db.hybrid_raw_fulltext', \
             array(), \
             array(named_struct( \
               'column', 'content', \
               'query', '{\"match\":{\"query\":\"paimon\"}}', \
               'limit', 10, \
               'weight', 1.0)), \
             10, \
             'rrf')";
        // Java returns empty without a full-text definition, even in FULL mode.
        let before = ctx
            .sql(&format!("SELECT id FROM {SEARCH}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(before.iter().all(|batch| batch.num_rows() == 0));
        super::common::exec(
            &ctx,
            "CALL sys.create_global_index(table => 'test_db.hybrid_raw_fulltext', \
             index_column => 'content', index_type => 'full-text')",
        )
        .await;
        let explicit_sql = format!("SELECT id, __paimon_search_score FROM {SEARCH} ORDER BY id");
        let explicit_batches = ctx
            .sql(&explicit_sql)
            .await
            .expect("row-tracking-only score SQL should parse")
            .collect()
            .await
            .expect("row-tracking-only score query should execute");

        let mut ids = Vec::new();
        for batch in &explicit_batches {
            let id_array = batch
                .column_by_name("id")
                .and_then(|column| column.as_any().downcast_ref::<Int32Array>())
                .expect("id column");
            let score_array = batch
                .column_by_name("__paimon_search_score")
                .and_then(|column| column.as_any().downcast_ref::<Float32Array>())
                .expect("score column");
            assert_eq!(score_array.null_count(), 0);
            for row in 0..batch.num_rows() {
                ids.push(id_array.value(row));
                assert!(score_array.value(row) > 0.0);
            }
        }
        assert_eq!(ids, vec![1, 3]);

        let limited_sql = format!("SELECT id, __paimon_search_score FROM {SEARCH} LIMIT 2");
        let limited_batches = ctx
            .sql(&limited_sql)
            .await
            .expect("row-tracking-only limited SQL should parse")
            .collect()
            .await
            .expect("row-tracking-only limited query should execute");
        assert_eq!(extract_scored_ids(&limited_batches).len(), 2);

        let projected_sql = format!("SELECT id FROM {SEARCH} ORDER BY id");
        let projected_batches = ctx
            .sql(&projected_sql)
            .await
            .expect("row-tracking-only projected SQL should parse")
            .collect()
            .await
            .expect("row-tracking-only projected query should execute");
        assert_eq!(extract_ids(&projected_batches), vec![1, 3]);

        let count_sql = format!("SELECT COUNT(*) AS matches FROM {SEARCH}");
        let count_batches = ctx
            .sql(&count_sql)
            .await
            .expect("row-tracking-only aggregate SQL should parse")
            .collect()
            .await
            .expect("row-tracking-only aggregate query should execute");
        let matches = count_batches
            .first()
            .and_then(|batch| batch.column_by_name("matches"))
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .expect("matches column");
        assert_eq!(matches.value(0), 2);

        let star_sql = format!("SELECT * FROM {SEARCH}");
        let star_batches = ctx
            .sql(&star_sql)
            .await
            .expect("row-tracking-only SELECT * SQL should parse")
            .collect()
            .await
            .expect("row-tracking-only SELECT * query should execute");
        assert_eq!(
            star_batches
                .iter()
                .map(|batch| batch.num_rows())
                .sum::<usize>(),
            2
        );
        for batch in &star_batches {
            assert_eq!(batch.num_columns(), 4);
            assert!(batch.column_by_name("__paimon_search_score").is_some());
            assert!(batch.column_by_name("_ROW_ID").is_some());
        }
        let mut text = star_batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("content")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .iter()
                    .map(|value| value.unwrap().to_string())
            })
            .collect::<Vec<_>>();
        text.sort();
        assert_eq!(text, vec!["paimon search", "paimon table"]);
    }

    #[tokio::test]
    async fn test_hybrid_search_multiple_vector_routes_spark_shape() {
        let (ctx, _catalog, _tmp) = create_hybrid_search_context().await;
        let batches = ctx
            .sql(
                "SELECT id FROM hybrid_search( \
                 'paimon.default.test_java_vindex_vector', \
                 array(named_struct( \
                   'field', 'embedding', \
                   'query_vector', array(1.0, 0.0, 0.0, 0.0), \
                   'limit', 3, \
                   'weight', 1.0), \
                 named_struct( \
                   'field', 'embedding', \
                   'query_vector', array(0.9, 0.1, 0.0, 0.0), \
                   'limit', 3, \
                   'weight', 1.0)), \
                 array(), \
                 3, \
                 'rrf')",
            )
            .await
            .expect("hybrid_search SQL should parse")
            .collect()
            .await
            .expect("hybrid_search query should execute");

        assert_eq!(extract_ids(&batches), vec![0, 1, 2]);
    }

    #[tokio::test]
    async fn test_hybrid_search_branch() {
        let (ctx, catalog, _tmp) = create_hybrid_search_context().await;
        let identifier = Identifier::new("default", "test_java_vindex_vector");
        let table = catalog.get_table(&identifier).await.expect("load table");
        let snapshot = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .expect("load latest snapshot")
            .expect("latest snapshot");
        table
            .tag_manager()
            .create("branch-source", &snapshot)
            .await
            .expect("create tag");
        BranchManager::new(table.file_io().clone(), table.location().to_string())
            .create_branch_from_tag("b1", "branch-source")
            .await
            .expect("create branch");

        let batches = ctx
            .sql(
                "SELECT id FROM hybrid_search( \
                 'paimon.default.test_java_vindex_vector$branch_b1', \
                 array(named_struct( \
                   'field', 'embedding', \
                   'query_vector', array(1.0, 0.0, 0.0, 0.0), \
                   'limit', 3, \
                   'weight', 1.0)), \
                 array(), \
                 3, \
                 'rrf')",
            )
            .await
            .expect("hybrid_search SQL should parse")
            .collect()
            .await
            .expect("branch query should execute");

        assert_eq!(extract_ids(&batches), vec![0, 1, 2]);
    }
}
