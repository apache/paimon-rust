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

//! Self-contained baselines for scan-pruning statistics counters.

mod common;

use std::collections::HashMap;

use datafusion::arrow::array::Int64Array;
use datafusion::physical_plan::displayable;
use paimon::catalog::Identifier;
use paimon::spec::{Datum, Predicate, PredicateBuilder};
use paimon::{Catalog, Table};

async fn setup_stats_table() -> (tempfile::TempDir, std::sync::Arc<paimon::FileSystemCatalog>) {
    let (tmp, catalog) = common::create_test_env();
    let sql_context = common::create_sql_context(catalog.clone()).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.stats_append (
                id INT, value INT, dt STRING
             ) PARTITIONED BY (dt)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.stats_append VALUES
         (1, 10, '2024-01-01'), (2, 20, '2024-01-01')",
    )
    .await;
    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.stats_append VALUES
         (100, 1000, '2024-01-02'), (101, 1010, '2024-01-02')",
    )
    .await;
    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.stats_append VALUES
         (200, 2000, '2024-01-03'), (201, 2010, '2024-01-03')",
    )
    .await;

    (tmp, catalog)
}

async fn load_table(
    catalog: &std::sync::Arc<paimon::FileSystemCatalog>,
    table_name: &str,
) -> Table {
    catalog
        .get_table(&Identifier::new("test_db", table_name))
        .await
        .unwrap()
}

fn stats_counter(plan_text: &str, key: &str) -> usize {
    let needle = format!("{key}=");
    let start = plan_text
        .find(&needle)
        .unwrap_or_else(|| panic!("statistics counter {key} not found in plan:\n{plan_text}"))
        + needle.len();
    let end = plan_text[start..]
        .find(|c: char| !c.is_ascii_digit())
        .map(|offset| start + offset)
        .unwrap_or(plan_text.len());
    plan_text[start..end].parse().unwrap()
}

fn stats_manifest_counts(plan_text: &str) -> (usize, usize) {
    let needle = "manifests=";
    let start = plan_text
        .find(needle)
        .unwrap_or_else(|| panic!("manifest counts not found in plan:\n{plan_text}"))
        + needle.len();
    let rest = &plan_text[start..];
    let slash = rest
        .find('/')
        .unwrap_or_else(|| panic!("manifest counts missing slash in plan:\n{plan_text}"));
    let after: usize = rest[..slash].parse().unwrap();
    let before_len = rest[slash + 1..]
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len() - slash - 1);
    let before: usize = rest[slash + 1..slash + 1 + before_len].parse().unwrap();
    (after, before)
}

/// `NOT IN` must prune a data file whose min and max are both a forbidden
/// literal, and must not change what the query returns. Each INSERT here writes
/// one file holding a single distinct value, so `value NOT IN (20)` leaves the
/// 20-only file with min == max == 20.
#[tokio::test]
async fn test_scan_stats_records_not_in_data_stats_pruning() {
    let (tmp, catalog) = common::create_test_env();
    let sql_context = common::create_sql_context(catalog.clone()).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql("CREATE TABLE paimon.test_db.stats_not_in (id INT, value INT)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    for (id, value) in [(1, 10), (2, 20), (3, 30)] {
        common::exec(
            &sql_context,
            &format!("INSERT INTO paimon.test_db.stats_not_in VALUES ({id}, {value})"),
        )
        .await;
    }

    let table = load_table(&catalog, "stats_not_in").await;
    let fields = table.schema().fields();
    let pb = PredicateBuilder::new(fields);

    let _plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let all_stats = _plan.stats().clone();
    assert_eq!(all_stats.final_files, 3);

    let mut reader = table.new_read_builder();
    reader.with_filter(pb.is_not_in("value", vec![Datum::Int(20)]).unwrap());
    let _not_in_plan = reader.new_scan().plan().await.unwrap();
    let not_in_stats = _not_in_plan.stats().clone();

    assert_eq!(
        not_in_stats.manifest_entries_pruned_by_data_stats, 1,
        "the file holding only 20 should be pruned: {not_in_stats:?}"
    );
    assert_eq!(not_in_stats.final_files, 2);

    let rows = common::collect_id_value(
        &sql_context,
        "SELECT id, value FROM paimon.test_db.stats_not_in WHERE value NOT IN (20) ORDER BY id",
    )
    .await;
    assert_eq!(rows, vec![(1, 10), (3, 30)]);
    drop(tmp);
}

#[tokio::test]
async fn test_scan_stats_prune_string_predicates() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    common::exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.events (id INT, category STRING, sku STRING, shard INT)
         PARTITIONED BY (shard) WITH ('metadata.stats-mode' = 'full')",
    )
    .await;
    // Each file has one non-null category, two distinct SKUs sharing a prefix, and a null row.
    let rows = (0..8)
        .map(|i| {
            let category = if i == 4 { "app-east" } else { "app-west" };
            format!(
                "({i}0, '{category}', 'K{i}A42', {i}), ({i}1, '{category}', 'K{i}B43', {i}),
                 ({i}2, NULL, NULL, {i})"
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    common::exec(
        &ctx,
        &format!("INSERT INTO paimon.test_db.events VALUES {rows}"),
    )
    .await;

    let table = load_table(&catalog, "events").await;
    let all = table.new_read_builder().new_scan().plan().await.unwrap();
    assert_eq!(all.stats().final_files, 8);
    for (filter, files) in [
        ("category = 'app-east'", 1),
        ("category LIKE '%east'", 1),
        ("category LIKE '%-eas%'", 1),
        ("category LIKE '%south'", 0),
        ("category LIKE '%app'", 0),
        ("sku NOT LIKE 'K4%'", 7),
        ("sku NOT LIKE 'K4%' OR sku IS NULL", 8),
    ] {
        let sql = format!("SELECT id, shard AS value FROM paimon.test_db.events WHERE {filter}");
        let plan = ctx
            .sql(&sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan_text = displayable(plan.as_ref()).indent(true).to_string();
        assert_eq!(stats_counter(&plan_text, "files"), files, "{plan_text}");
        assert_eq!(
            stats_counter(&plan_text, "data_stats_pruned"),
            8 - files,
            "{plan_text}"
        );

        // Project the condition without filtering so the reference scan reads every file.
        let mut expected = common::collect_id_value(
            &ctx,
            &format!(
                "SELECT id, CASE WHEN {filter} THEN shard ELSE CAST(-1 AS INT) END AS value
                 FROM paimon.test_db.events"
            ),
        )
        .await;
        expected.retain(|&(_, shard)| shard >= 0);
        let actual = common::collect_id_value(&ctx, &sql).await;
        assert_eq!(actual, expected, "{filter}");
    }
}

#[tokio::test]
async fn test_string_predicates_with_truncated_stats() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    common::exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.truncated (category STRING, sku STRING, short_sku STRING, tag STRING)
         WITH ('metadata.stats-mode' = 'truncate(3)', 'fields.short_sku.stats-mode' = 'truncate(2)',
               'fields.tag.stats-mode' = 'truncate(1)')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.truncated VALUES
         ('app-east', 'K4A42', 'K4A42', '\u{10ffff}x'), ('app-east', 'K4B43', 'K4B43', NULL)",
    )
    .await;
    let table = load_table(&catalog, "truncated").await;
    let pb = PredicateBuilder::new(table.schema().fields());
    let like =
        |field: &str, pattern: &str| pb.like(field, Datum::String(pattern.into()), None).unwrap();
    for (predicate, files) in [
        (like("category", "%east"), 1),
        (like("category", "%-eas%"), 1),
        // [K4A, K4C] proves the prefix, [K4, K5] does not.
        (Predicate::negate(like("sku", "K4%")), 0),
        (Predicate::negate(like("short_sku", "K4%")), 1),
        // The largest Unicode scalar cannot be incremented to form an upper bound.
        (Predicate::negate(like("tag", "\u{10ffff}%")), 1),
    ] {
        let mut reader = table.new_read_builder();
        reader.with_filter(predicate.clone());
        let plan = reader.new_scan().plan().await.unwrap();
        assert_eq!(plan.stats().final_files, files, "{predicate}");
    }
}

#[tokio::test]
async fn test_scan_stats_records_partition_pruning() {
    let (_tmp, catalog) = setup_stats_table().await;
    let table = load_table(&catalog, "stats_append").await;

    let _all_plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let all_stats = _all_plan.stats().clone();
    assert_eq!(_all_plan.snapshot_id(), Some(3));
    assert_eq!(all_stats.final_files, 3);

    let fields = table.schema().fields();
    let pb = PredicateBuilder::new(fields);
    let mut partition_reader = table.new_read_builder();
    partition_reader.with_filter(
        pb.equal("dt", Datum::String("2024-01-01".to_string()))
            .unwrap(),
    );
    let _partition_plan = partition_reader.new_scan().plan().await.unwrap();
    let partition_stats = _partition_plan.stats().clone();
    assert!(
        partition_stats.manifest_files_after_partition_pruning
            < partition_stats.manifest_files_before_partition_pruning
            || partition_stats.manifest_entries_pruned_by_partition > 0,
        "partition predicate should prune at manifest or entry level: {partition_stats:?}"
    );
    assert!(
        partition_stats.final_files < all_stats.final_files,
        "partition pruning should reduce final files: all={all_stats:?}, filtered={partition_stats:?}"
    );
}

#[tokio::test]
async fn test_sql_between_records_partition_pruning_stats() {
    let (_tmp, catalog) = setup_stats_table().await;
    let sql_context = common::create_sql_context(catalog).await;
    let sql = "SELECT id, value FROM paimon.test_db.stats_append
               WHERE dt BETWEEN '2024-01-01' AND '2024-01-02'";

    let plan = sql_context
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    let (manifests_after, manifests_before) = stats_manifest_counts(&plan_text);
    let partition_pruned = stats_counter(&plan_text, "partition_pruned");
    assert!(
        manifests_after < manifests_before || partition_pruned > 0,
        "SQL BETWEEN over partition column should prune at manifest or entry level:\n{plan_text}"
    );

    let rows = common::collect_id_value(&sql_context, sql).await;
    assert_eq!(rows, vec![(1, 10), (2, 20), (100, 1000), (101, 1010)]);
}

#[tokio::test]
async fn test_sql_row_id_predicates_prune_row_files() {
    let (_tmp, catalog) = common::create_test_env();
    let ctx = common::create_sql_context(catalog.clone()).await;
    common::exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.row_lookup (id INT, value INT) WITH (
            'file.format' = 'row',
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true'
        )",
    )
    .await;
    for values in [
        "(10, 100), (11, 110), (12, 120)",
        "(20, 200), (21, 210), (22, 220)",
        "(30, 300), (31, 310), (32, 320)",
    ] {
        common::exec(
            &ctx,
            &format!("INSERT INTO paimon.test_db.row_lookup (id, value) VALUES {values}"),
        )
        .await;
    }
    let table = load_table(&catalog, "row_lookup").await;
    let unfiltered = table.new_read_builder().new_scan().plan().await.unwrap();
    assert_eq!(unfiltered.stats().final_files, 3);

    for filter in [
        r#""_ROW_ID" BETWEEN 1 AND 2 OR "_ROW_ID" BETWEEN 7 AND 8"#,
        r#""_ROW_ID" IN (8, 2, 7, 1)"#,
    ] {
        let sql = format!("SELECT id, value FROM paimon.test_db.row_lookup WHERE {filter}");
        let plan = ctx
            .sql(&sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let plan_text = displayable(plan.as_ref()).indent(true).to_string();
        let scan = plan_text
            .lines()
            .find(|line| line.contains("PaimonTableScan:"))
            .unwrap();
        assert_eq!(stats_counter(scan, "files"), 2, "{plan_text}");
        assert!(!scan.contains("merge_engine="), "{scan}");
        assert!(!scan.contains("raw_convertible_splits="), "{scan}");
        let rows = common::collect_id_value(&ctx, &sql).await;
        assert_eq!(rows, vec![(11, 110), (12, 120), (31, 310), (32, 320)]);
    }
}

#[tokio::test]
async fn test_count_star_uses_statistics_without_scan_stats() {
    let (_tmp, catalog) = setup_stats_table().await;
    let sql_context = common::create_sql_context(catalog).await;
    let sql = "SELECT COUNT(*) FROM paimon.test_db.stats_append";

    let df = sql_context.sql(sql).await.unwrap();
    let plan = df.create_physical_plan().await.unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    assert!(
        !plan_text.contains("PaimonTableScan"),
        "COUNT(*) should be satisfied from exact scan statistics without data scan:\n{plan_text}"
    );
    assert!(
        !plan_text.contains("stats="),
        "COUNT(*) statistics rewrite should remove the scan node before scan_stats display:\n{plan_text}"
    );

    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0);
    assert_eq!(count, 6);
}

#[tokio::test]
async fn explain_analyze_reports_planned_file_metrics_after_pruning() {
    let (_tmp, catalog) = setup_stats_table().await;
    let ctx = common::create_sql_context(catalog).await;
    let rows = ctx.sql(
        "EXPLAIN ANALYZE SELECT id, value FROM paimon.test_db.stats_append WHERE dt = '2024-01-02'"
    ).await.unwrap().collect().await.unwrap();
    let plan = rows
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|i| common::string_value(batch.column(1).as_ref(), i))
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(stats_counter(&plan, "planned_splits"), 1, "{plan}");
    assert_eq!(stats_counter(&plan, "planned_files"), 1, "{plan}");
    assert!(stats_counter(&plan, "planned_file_bytes") > 0, "{plan}");
}

#[tokio::test]
async fn explain_analyze_counts_the_planned_files_once_in_a_recursive_cte() {
    let (_tmp, catalog) = setup_stats_table().await;
    let ctx = common::create_sql_context(catalog).await;
    let rows = ctx
        .sql(
            "EXPLAIN ANALYZE WITH RECURSIVE steps AS (
                SELECT CAST(0 AS BIGINT) AS n
                UNION ALL
                SELECT n + id FROM steps CROSS JOIN paimon.test_db.stats_append
                WHERE n < 200 AND dt = '2024-01-02' AND id = 100
             ) SELECT n FROM steps",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let plan = rows
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(|i| common::string_value(batch.column(1).as_ref(), i))
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(stats_counter(&plan, "planned_splits"), 1, "{plan}");
    assert_eq!(stats_counter(&plan, "planned_files"), 1, "{plan}");
}

#[tokio::test]
async fn test_scan_stats_records_bucket_limit_and_time_travel() {
    let (tmp, catalog) = common::create_test_env();
    let sql_context = common::create_sql_context(catalog.clone()).await;
    common::exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    common::exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.stats_pk (
            id INT NOT NULL, value INT,
            PRIMARY KEY (id)
         ) WITH ('bucket' = '4')",
    )
    .await;
    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.stats_pk VALUES
         (1, 10), (2, 20), (3, 30), (4, 40)",
    )
    .await;
    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.stats_pk VALUES
         (5, 50), (6, 60), (7, 70), (8, 80)",
    )
    .await;

    let table = load_table(&catalog, "stats_pk").await;
    let fields = table.schema().fields();
    let pb = PredicateBuilder::new(fields);
    let mut bucket_reader = table.new_read_builder();
    bucket_reader.with_filter(pb.equal("id", Datum::Int(1)).unwrap());
    let _bucket_plan = bucket_reader.new_scan().plan().await.unwrap();
    let bucket_stats = _bucket_plan.stats().clone();
    assert!(
        bucket_stats.manifest_entries_pruned_by_bucket > 0,
        "bucket-key predicate should prune manifest entries by bucket: {bucket_stats:?}"
    );

    let _full_plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let full_stats = _full_plan.stats().clone();
    let mut limit_reader = table.new_read_builder();
    limit_reader.with_limit(1);
    let _limit_plan = limit_reader.new_scan().plan().await.unwrap();
    let limit_stats = _limit_plan.stats().clone();
    assert!(
        limit_stats.limit_early_stopped,
        "LIMIT should stop split construction early when no data residual exists: {limit_stats:?}"
    );
    assert!(
        limit_stats.split_candidates_built < full_stats.split_candidates_built,
        "LIMIT should build fewer split candidates: limited={limit_stats:?}, full={full_stats:?}"
    );

    let snapshot_one_table = table.copy_with_options(HashMap::from([(
        "scan.version".to_string(),
        "1".to_string(),
    )]));
    let _snapshot_one_plan = snapshot_one_table
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap();
    let snapshot_one_stats = _snapshot_one_plan.stats().clone();
    assert_eq!(_snapshot_one_plan.snapshot_id(), Some(1));

    let _latest_plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let latest_stats = _latest_plan.stats().clone();
    assert_eq!(_latest_plan.snapshot_id(), Some(2));
    assert!(
        snapshot_one_stats.final_files < latest_stats.final_files,
        "time travel should plan from the selected snapshot: snapshot1={snapshot_one_stats:?}, latest={latest_stats:?}"
    );

    drop(tmp);
}

#[tokio::test]
async fn explain_primary_key_merge_details() {
    let (_tmp, ctx) = common::setup_sql_context().await;
    for (name, option, engine, raw) in [
        ("dedup", "", "deduplicate", 1),
        (
            "partial",
            ", 'merge-engine' = 'partial-update'",
            "partial-update",
            0,
        ),
    ] {
        let table = format!("paimon.test_db.{name}");
        common::exec(
            &ctx,
            &format!(
                "CREATE TABLE {table} (id INT NOT NULL, v INT, pt INT NOT NULL, PRIMARY KEY (id, pt))
                 PARTITIONED BY (pt) WITH ('bucket' = '1', 'write-only' = 'true'{option})"
            ),
        )
        .await;
        // Only pt=1 has overlapping files. The single file in pt=2 is
        // raw convertible for deduplicate but not for partial-update.
        common::exec(
            &ctx,
            &format!("INSERT INTO {table} VALUES (1, 10, 1), (2, 20, 2)"),
        )
        .await;
        common::exec(&ctx, &format!("INSERT INTO {table} VALUES (1, 11, 1)")).await;

        for (filter, splits, expected_raw) in [
            ("", 2, raw),
            (" WHERE pt = 1", 1, 0),
            (" WHERE pt = 2", 1, raw),
            (" WHERE pt = 3", 0, 0),
        ] {
            let plan = ctx
                .sql(&format!("SELECT * FROM {table}{filter}"))
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let text = displayable(plan.as_ref()).indent(true).to_string();
            assert!(text.contains(&format!("merge_engine={engine}")), "{text}");
            assert_eq!(stats_counter(&text, ", splits"), splits, "{text}");
            assert_eq!(
                stats_counter(&text, "raw_convertible_splits"),
                expected_raw,
                "{text}"
            );
        }
    }
}

#[tokio::test]
async fn test_physical_plan_displays_scan_stats_summary() {
    let (_tmp, catalog) = setup_stats_table().await;
    let sql_context = common::create_sql_context(catalog).await;
    let plan = sql_context
        .sql("SELECT id FROM paimon.test_db.stats_append LIMIT 1")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();

    assert!(!plan_text.contains("merge_engine="), "{plan_text}");
    assert!(
        !plan_text.contains("raw_convertible_splits="),
        "{plan_text}"
    );
    assert!(
        plan_text.contains("stats=") && plan_text.contains("splits_before_limit="),
        "physical plan should include scan scan_stats summary:\n{plan_text}"
    );
}

/// Equality-based negative pruning must fail open for FLOAT and DOUBLE. Two
/// files here are exactly the shapes the writer produces for the two ways the
/// rule breaks: `[1.0, NaN]` reports `min == max == 1.0` over two rows because
/// NaN goes into neither min/max nor the null count, and a file holding only
/// `-0.0` reports `min = -0.0, max = 0.0`. Keep pruning conservative for both
/// layouts and let DataFusion apply its own NaN and signed-zero semantics.
#[tokio::test]
async fn test_not_equal_keeps_float_files_with_nan_or_signed_zero() {
    let (_tmp, catalog) = common::create_test_env();
    let sql_context = common::create_sql_context(catalog.clone()).await;
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    sql_context
        .sql("CREATE TABLE paimon.test_db.stats_float (id INT, d DOUBLE)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.stats_float VALUES \
         (1, CAST(1.0 AS DOUBLE)), (2, CAST('NaN' AS DOUBLE))",
    )
    .await;
    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.stats_float VALUES (3, CAST(-0.0 AS DOUBLE))",
    )
    .await;

    for (sql, expected) in [
        // The NaN row satisfies `<> 1.0`; pruning the file used to drop it.
        (
            "SELECT id FROM paimon.test_db.stats_float WHERE d <> 1.0 ORDER BY id",
            vec![2, 3],
        ),
        // DataFusion 55 treats signed zeroes as equal, matching its native
        // in-memory reader; NaN and 1.0 still differ from zero.
        (
            "SELECT id FROM paimon.test_db.stats_float WHERE d <> 0.0 ORDER BY id",
            vec![1, 2],
        ),
        (
            "SELECT id FROM paimon.test_db.stats_float WHERE d NOT IN (1.0, 2.0) ORDER BY id",
            vec![2, 3],
        ),
    ] {
        let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
        let mut ids = Vec::new();
        for batch in &batches {
            let column = batch
                .column_by_name("id")
                .and_then(|c| {
                    c.as_any()
                        .downcast_ref::<datafusion::arrow::array::Int32Array>()
                })
                .expect("id column");
            for row in 0..column.len() {
                ids.push(column.value(row));
            }
        }
        assert_eq!(ids, expected, "wrong rows for `{sql}`");
    }
}

/// DataFusion 55 compares both zero signs as equal. Paimon's own predicates
/// retain Arrow/Java total-order semantics, including when pruning partitions.
/// Compare against an unfiltered in-memory copy so an inexact pushdown cannot
/// silently remove rows before DataFusion applies its residual.
#[tokio::test]
async fn test_float_zero_pushdown_matches_native_datafusion() {
    use std::sync::Arc;

    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use datafusion::prelude::SessionContext;

    fn ids(batches: &[RecordBatch]) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect()
    }

    let (_tmp, catalog) = common::create_test_env();
    let sql_context = common::create_sql_context(catalog).await;
    common::exec(&sql_context, "CREATE SCHEMA paimon.test_db").await;
    for (name, partitioning) in [
        ("zero_data", ""),
        ("zero_partitions", "PARTITIONED BY (f, d)"),
    ] {
        common::exec(
            &sql_context,
            &format!(
                "CREATE TABLE paimon.test_db.{name} \
                 (id INT, f FLOAT, d DOUBLE, items ARRAY<DOUBLE>) {partitioning}"
            ),
        )
        .await;
        common::exec(
            &sql_context,
            &format!(
                "INSERT INTO paimon.test_db.{name} VALUES \
                 (1, CAST(-0.0 AS FLOAT), CAST(-0.0 AS DOUBLE), [CAST(-0.0 AS DOUBLE)]), \
                 (2, CAST(0.0 AS FLOAT), CAST(0.0 AS DOUBLE), [CAST(0.0 AS DOUBLE)]), \
                 (3, -1.0, -1.0, [-1.0]), (4, 1.0, 1.0, [1.0]), \
                 (5, CAST('NaN' AS FLOAT), CAST('NaN' AS DOUBLE), [CAST('NaN' AS DOUBLE)]), \
                 (6, NULL, NULL, NULL)"
            ),
        )
        .await;
        let batches = sql_context
            .sql(&format!("SELECT * FROM paimon.test_db.{name}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let native = SessionContext::new();
        native
            .register_table(
                "native",
                Arc::new(MemTable::try_new(batches[0].schema(), vec![batches]).unwrap()),
            )
            .unwrap();

        let mut predicates = Vec::new();
        for column in ["f", "d"] {
            for zero in ["0.0", "-0.0"] {
                for operator in ["=", "<>", "<", "<=", ">", ">="] {
                    predicates.push(format!("{column} {operator} {zero}"));
                }
                predicates.extend([
                    format!("{zero} = {column}"),
                    format!("{column} IN ({zero}, 1.0)"),
                    format!("{column} NOT IN ({zero}, 1.0)"),
                    format!("{column} BETWEEN {zero} AND 1.0"),
                    format!("{column} BETWEEN -1.0 AND {zero}"),
                    format!("{column} NOT BETWEEN {zero} AND 1.0"),
                    format!("{column} NOT BETWEEN -1.0 AND {zero}"),
                    format!("NOT ({column} = {zero})"),
                    format!("NOT ({column} <= {zero})"),
                    format!("{column} = {zero} AND id > 0"),
                    format!("{column} = {zero} OR id = 4"),
                ]);
            }
        }
        // Array membership continues to distinguish zero signs in DataFusion 55.
        for function in ["array_has", "array_has_any", "array_has_all"] {
            let needle = if function == "array_has" {
                "0.0"
            } else {
                "[0.0]"
            };
            predicates.push(format!("{function}(items, {needle})"));
        }
        for predicate in predicates {
            let actual = sql_context
                .sql(&format!(
                    "SELECT id FROM paimon.test_db.{name} WHERE {predicate} ORDER BY id"
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let expected = native
                .sql(&format!(
                    "SELECT id FROM native WHERE {predicate} ORDER BY id"
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(ids(&actual), ids(&expected), "{name}: {predicate}");
        }
    }
}
