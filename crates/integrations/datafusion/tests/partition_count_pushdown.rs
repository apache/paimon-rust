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

//! `SELECT <partition cols>, COUNT(*) ... GROUP BY <partition cols>` must be
//! answered from manifests — no table scan in the plan — and still agree with
//! counting rows, including on data-evolution tables.

use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::physical_plan::displayable;
use paimon::catalog::Identifier;
use paimon::spec::IndexManifest;
use paimon::table::SnapshotManager;
use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
use paimon_datafusion::SQLContext;
use tempfile::TempDir;

async fn exec(ctx: &SQLContext, sql: &str) {
    ctx.sql(sql)
        .await
        .unwrap_or_else(|e| panic!("Failed to plan `{sql}`: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("Failed to execute `{sql}`: {e}"));
}

/// Rows as `(leading columns joined by '|', trailing Int64 count)`, sorted.
async fn rows(ctx: &SQLContext, sql: &str) -> Vec<(String, i64)> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for batch in &batches {
        let last = batch.num_columns() - 1;
        let counts = batch
            .column(last)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap_or_else(|| panic!("last column of `{sql}` must be Int64"));
        for row in 0..batch.num_rows() {
            let key = (0..last)
                .map(|c| array_value_to_string(batch.column(c), row).unwrap())
                .collect::<Vec<_>>()
                .join("|");
            assert!(!counts.is_null(row));
            out.push((key, counts.value(row)));
        }
    }
    out.sort();
    out
}

async fn scans_table(ctx: &SQLContext, sql: &str) -> bool {
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    rendered.contains("PaimonTableScan")
}

fn row(key: &str, count: i64) -> (String, i64) {
    (key.to_string(), count)
}

/// A data-evolution table partitioned by `(dt, content_key)` whose `name` column
/// was rewritten by MERGE INTO, so several files cover the same rows.
async fn setup() -> (TempDir, Arc<FileSystemCatalog>, SQLContext) {
    let temp_dir = TempDir::new().unwrap();
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        format!("file://{}", temp_dir.path().display()),
    );
    let catalog = Arc::new(FileSystemCatalog::new(options).unwrap());
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog.clone())
        .await
        .unwrap();

    exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (\
            id INT NOT NULL, name STRING, dt STRING, content_key STRING\
         ) PARTITIONED BY (dt, content_key) WITH (\
            'row-tracking.enabled' = 'true',\
            'data-evolution.enabled' = 'true'\
         )",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.t (id, name, dt, content_key) VALUES \
            (1, 'a', '2024-01-01', 'head'), (2, 'b', '2024-01-01', 'head'), \
            (3, 'c', '2024-01-01', 'tail'), (4, 'd', '2024-01-02', 'head')",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.t (id, name, dt, content_key) VALUES \
            (5, 'e', '2024-01-02', 'head'), (6, 'f', '2024-01-03', 'tail')",
    )
    .await;
    exec(
        &ctx,
        "CREATE TEMPORARY TABLE paimon.test_db.src AS \
         SELECT * FROM (VALUES (1, 'a2'), (2, 'b2'), (4, 'd2')) AS s(id, name)",
    )
    .await;
    exec(
        &ctx,
        "MERGE INTO paimon.test_db.t t USING paimon.test_db.src s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = s.name",
    )
    .await;
    (temp_dir, catalog, ctx)
}

#[tokio::test]
async fn test_grouped_count_with_partition_filter_is_answered_from_manifests() {
    let (_tmp, _catalog, ctx) = setup().await;
    let sql = "SELECT dt, COUNT(*) AS row_count FROM paimon.test_db.t \
               WHERE content_key = 'head' GROUP BY dt";

    assert!(
        !scans_table(&ctx, sql).await,
        "count must not scan the table"
    );
    assert_eq!(
        rows(&ctx, sql).await,
        vec![row("2024-01-01", 2), row("2024-01-02", 2)]
    );

    // COUNT(id) is not rewritten and really reads the rows: an independent oracle.
    let oracle = "SELECT dt, COUNT(id) FROM paimon.test_db.t \
                  WHERE content_key = 'head' GROUP BY dt";
    assert!(scans_table(&ctx, oracle).await);
    assert_eq!(rows(&ctx, oracle).await, rows(&ctx, sql).await);
}

#[tokio::test]
async fn test_mixed_partition_predicates_preserve_count_exactness() {
    use paimon::spec::{Datum, Predicate, PredicateBuilder};

    let (_tmp, catalog, ctx) = setup().await;
    for condition in [
        "dt IN ('2024-01-01', '2024-01-02') AND dt > '2024-01-01'",
        "dt IN ('2024-01-01', '2024-01-02', '2024-01-03', '2024-01-04', '2024-01-05') AND dt > '2024-01-01'",
    ] {
        let sql = format!("SELECT dt, COUNT(*) FROM paimon.test_db.t WHERE content_key = 'head' AND {condition} GROUP BY dt");
        assert!(!scans_table(&ctx, &sql).await, "{sql}");
        assert_eq!(rows(&ctx, &sql).await, vec![row("2024-01-02", 2)], "{sql}");
        assert_eq!(
            rows(&ctx, &sql.replace("COUNT(*)", "COUNT(id)")).await,
            vec![row("2024-01-02", 2)],
            "ordinary scan: {sql}"
        );
    }
    let sql = "SELECT COUNT(*) FROM paimon.test_db.t WHERE content_key = 'head' AND dt = '2024-01-01' AND dt > '2024-01-01'";
    assert_eq!(rows(&ctx, sql).await, vec![row("", 0)]);

    // Native predicates bypass SQL simplification. Both count APIs must enforce
    // the full predicate, independently of the ordinary scan's shared helper.
    let table = catalog
        .get_table(&Identifier::new("test_db", "t"))
        .await
        .unwrap();
    let pb = PredicateBuilder::new(table.schema().fields());
    let greater = pb
        .greater_than("dt", Datum::String("2024-01-01".into()))
        .unwrap();
    let head = pb
        .equal("content_key", Datum::String("head".into()))
        .unwrap();
    let dates = pb
        .is_in(
            "dt",
            vec![
                Datum::String("2024-01-01".into()),
                Datum::String("2024-01-02".into()),
            ],
        )
        .unwrap();
    for (date_filter, expected) in [
        (dates, vec![("2024-01-02", "head", Some(2))]),
        (
            pb.equal("dt", Datum::String("2024-01-01".into())).unwrap(),
            vec![],
        ),
    ] {
        let predicate = Predicate::and(vec![date_filter, greater.clone(), head.clone()]);
        let partial = table
            .partition_row_counts_with_filter(Some(predicate.clone()))
            .await
            .unwrap();
        let exact = table
            .exact_partition_row_counts_with_filter(Some(predicate))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(partial, exact);
        let actual: Vec<_> = exact
            .iter()
            .map(|count| {
                (
                    count.partition_row.get_string(0).unwrap(),
                    count.partition_row.get_string(1).unwrap(),
                    count.record_count,
                )
            })
            .collect();
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn test_table_alias_preserves_count_pushdown_and_eligibility() {
    let (_tmp, _catalog, ctx) = setup().await;
    for sql in [
        "SELECT p.dt, COUNT(*) FROM paimon.test_db.t AS p GROUP BY p.dt",
        "SELECT p.dt AS day, COUNT(*) AS n, COUNT(*) AS n2 FROM paimon.test_db.t AS p \
         WHERE p.content_key = 'head' GROUP BY p.dt ORDER BY day LIMIT 1",
        "SELECT COUNT(*) FROM paimon.test_db.t AS p WHERE p.content_key = 'tail'",
        "SELECT p.dt, COUNT(*) FROM paimon.test_db.t AS p WHERE p.dt = 'missing' GROUP BY p.dt",
        "SELECT p.dt, COUNT(*) FROM paimon.test_db.t VERSION AS OF 1 AS p GROUP BY p.dt",
    ] {
        assert!(!scans_table(&ctx, sql).await, "{sql}");
        assert_eq!(
            rows(&ctx, sql).await,
            rows(&ctx, &sql.replace("COUNT(*)", "COUNT(p.id)")).await,
            "{sql}"
        );
    }
    for sql in [
        "SELECT p.dt, COUNT(*) FROM paimon.test_db.t AS p WHERE p.id > 2 GROUP BY p.dt",
        "SELECT p.name, COUNT(*) FROM paimon.test_db.t AS p GROUP BY p.name",
        "SELECT p.dt, COUNT(*) FROM (SELECT * FROM paimon.test_db.t ORDER BY id LIMIT 2) AS p GROUP BY p.dt",
    ] {
        assert!(scans_table(&ctx, sql).await, "{sql}");
        assert_eq!(rows(&ctx, sql).await, rows(&ctx, &sql.replace("COUNT(*)", "COUNT(p.id)")).await, "{sql}");
    }
}

#[tokio::test]
async fn test_distinct_and_grouping_without_count_skip_rewrite() {
    let (_tmp, _catalog, ctx) = setup().await;
    for sql in [
        "SELECT DISTINCT dt FROM paimon.test_db.t",
        "SELECT dt FROM paimon.test_db.t GROUP BY dt",
    ] {
        assert!(scans_table(&ctx, sql).await, "{sql}");
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let mut values = Vec::new();
        for batch in batches {
            for row in 0..batch.num_rows() {
                values.push(array_value_to_string(batch.column(0), row).unwrap());
            }
        }
        values.sort();
        assert_eq!(values, ["2024-01-01", "2024-01-02", "2024-01-03"]);
    }
    // The outer COUNT needs no projected columns from the DISTINCT result.
    let sql = "SELECT COUNT(*) FROM (SELECT DISTINCT dt FROM paimon.test_db.t) d";
    assert!(scans_table(&ctx, sql).await);
    assert_eq!(rows(&ctx, sql).await, vec![row("", 3)]);
}

#[tokio::test]
async fn test_physical_plan_pins_snapshot() {
    let (_tmp, _catalog, ctx) = setup().await;
    let plan = ctx
        .sql("SELECT dt, COUNT(*) FROM paimon.test_db.t GROUP BY dt")
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();

    exec(
        &ctx,
        "INSERT INTO paimon.test_db.t (id, name, dt, content_key) \
         VALUES (7, 'g', '2099-01-01', 'head')",
    )
    .await;
    let batches = datafusion::physical_plan::collect(plan, ctx.ctx().task_ctx())
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        3
    );
    assert_eq!(
        rows(
            &ctx,
            "SELECT dt, COUNT(*) FROM paimon.test_db.t GROUP BY dt"
        )
        .await
        .len(),
        4
    );
}

#[tokio::test]
async fn test_manifest_reads_are_deferred_until_execution() {
    let (_tmp, catalog, ctx) = setup().await;
    let sql = "SELECT dt, COUNT(*) FROM paimon.test_db.t GROUP BY dt";
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    let rendered = displayable(plan.as_ref()).indent(true).to_string();
    assert!(rendered.contains("StreamingTableExec"), "{rendered}");
    assert!(!rendered.contains("PaimonTableScan"), "{rendered}");

    // If planning had already read the manifests, deleting the list now would
    // not affect this plan. Lazy execution must observe the missing file.
    let table = catalog
        .get_table(&Identifier::new("test_db", "t"))
        .await
        .unwrap();
    let snapshots = SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let snapshot = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    table
        .file_io()
        .delete_file(&snapshots.manifest_path(snapshot.delta_manifest_list()))
        .await
        .unwrap();

    ctx.sql(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .collect()
        .await
        .expect("EXPLAIN must not read manifests");
    assert!(
        datafusion::physical_plan::collect(plan, ctx.ctx().task_ctx())
            .await
            .is_err(),
        "manifest reads must happen during execution"
    );
}

#[tokio::test]
async fn test_grouped_count_shapes() {
    let (_tmp, _catalog, ctx) = setup().await;

    let all_keys =
        "SELECT dt, content_key, COUNT(*) FROM paimon.test_db.t GROUP BY dt, content_key";
    assert!(!scans_table(&ctx, all_keys).await);
    assert_eq!(
        rows(&ctx, all_keys).await,
        vec![
            row("2024-01-01|head", 2),
            row("2024-01-01|tail", 1),
            row("2024-01-02|head", 2),
            row("2024-01-03|tail", 1),
        ]
    );

    let filtered = "SELECT content_key, COUNT(*) AS c FROM paimon.test_db.t \
                    WHERE dt IN ('2024-01-01', '2024-01-03') \
                    GROUP BY content_key HAVING COUNT(*) > 1 ORDER BY c DESC";
    assert!(!scans_table(&ctx, filtered).await);
    assert_eq!(
        rows(&ctx, filtered).await,
        vec![row("head", 2), row("tail", 2)]
    );

    // A fetch-capable source must not truncate partition counts below aggregation.
    let limited = "SELECT dt, COUNT(*) FROM paimon.test_db.t \
                   GROUP BY dt ORDER BY dt LIMIT 1";
    assert_eq!(rows(&ctx, limited).await, vec![row("2024-01-01", 3)]);

    let ungrouped = "SELECT COUNT(*) FROM paimon.test_db.t WHERE content_key = 'tail'";
    assert!(!scans_table(&ctx, ungrouped).await);
    assert_eq!(rows(&ctx, ungrouped).await, vec![row("", 2)]);

    let no_match = "SELECT COUNT(*) FROM paimon.test_db.t WHERE content_key = 'nope'";
    assert_eq!(rows(&ctx, no_match).await, vec![row("", 0)]);
    let no_match_grouped = "SELECT dt, COUNT(*) FROM paimon.test_db.t \
                            WHERE content_key = 'nope' GROUP BY dt";
    assert!(rows(&ctx, no_match_grouped).await.is_empty());

    let historical = "SELECT dt, COUNT(*) FROM paimon.test_db.t VERSION AS OF 1 GROUP BY dt";
    assert!(!scans_table(&ctx, historical).await);
    assert_eq!(
        rows(&ctx, historical).await,
        vec![row("2024-01-01", 3), row("2024-01-02", 1)]
    );
}

#[tokio::test]
async fn test_count_preserves_query_schema_after_ddl() {
    let (_tmp, _catalog, ctx) = setup().await;
    // DDL advances the table schema but leaves the latest data snapshot on the
    // old schema. Dropping a column moves the partition column's field index.
    exec(&ctx, "ALTER TABLE paimon.test_db.t DROP COLUMN name").await;
    let sql = "SELECT dt, COUNT(*) FROM paimon.test_db.t \
               WHERE dt = '2024-01-01' GROUP BY dt";
    let oracle = "SELECT dt, COUNT(id) FROM paimon.test_db.t \
                  WHERE dt = '2024-01-01' GROUP BY dt";
    assert_eq!(rows(&ctx, oracle).await, vec![row("2024-01-01", 3)]);
    assert!(!scans_table(&ctx, sql).await);
    assert_eq!(rows(&ctx, sql).await, rows(&ctx, oracle).await);
}

#[tokio::test]
async fn test_ineligible_counts_still_scan() {
    let (_tmp, _catalog, ctx) = setup().await;

    // A data-column filter cannot be decided from manifests.
    let data_filter = "SELECT dt, COUNT(*) FROM paimon.test_db.t WHERE id > 2 GROUP BY dt";
    assert!(scans_table(&ctx, data_filter).await);
    assert_eq!(
        rows(&ctx, data_filter).await,
        vec![
            row("2024-01-01", 1),
            row("2024-01-02", 2),
            row("2024-01-03", 1)
        ]
    );

    // Nor can grouping by a data column.
    let data_group = "SELECT name, COUNT(*) FROM paimon.test_db.t GROUP BY name";
    assert!(scans_table(&ctx, data_group).await);
    assert_eq!(rows(&ctx, data_group).await.len(), 6);

    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.pk (id INT NOT NULL, dt STRING NOT NULL, v INT, \
            PRIMARY KEY (id, dt)) PARTITIONED BY (dt) WITH ('bucket' = '1')",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.pk VALUES (1, 'a', 1), (2, 'a', 1)",
    )
    .await;
    // A second version of key 1: two physical rows, one logical row.
    exec(&ctx, "INSERT INTO paimon.test_db.pk VALUES (1, 'a', 2)").await;

    let primary_key = "SELECT dt, COUNT(*) FROM paimon.test_db.pk GROUP BY dt";
    assert!(scans_table(&ctx, primary_key).await);
    assert_eq!(rows(&ctx, primary_key).await, vec![row("a", 2)]);
}

/// A deletion vector that does not record its cardinality leaves the manifests
/// unable to give an exact count; the rewritten plan must then count by reading.
#[tokio::test]
async fn test_deletion_vector_zero_groups_and_unknown_cardinality_fallback() {
    let temp_dir = TempDir::new().unwrap();
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        format!("file://{}", temp_dir.path().display()),
    );
    let catalog = Arc::new(FileSystemCatalog::new(options).unwrap());
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog.clone())
        .await
        .unwrap();

    exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.t (id INT NOT NULL, name STRING, dt STRING) \
         PARTITIONED BY (dt) WITH (\
            'row-tracking.enabled' = 'true',\
            'data-evolution.enabled' = 'true',\
            'deletion-vectors.enabled' = 'true'\
         )",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.t (id, name, dt) VALUES \
            (1, 'a', '2024-01-01'), (2, 'b', '2024-01-01'), (3, 'c', '2024-01-02')",
    )
    .await;
    exec(
        &ctx,
        "CREATE TEMPORARY TABLE paimon.test_db.del AS SELECT * FROM (VALUES (1)) AS s(id)",
    )
    .await;
    exec(
        &ctx,
        "MERGE INTO paimon.test_db.t t USING paimon.test_db.del s ON t.id = s.id \
         WHEN MATCHED THEN DELETE",
    )
    .await;

    let sql = "SELECT dt, COUNT(*) FROM paimon.test_db.t GROUP BY dt";
    let expected = vec![row("2024-01-01", 1), row("2024-01-02", 1)];
    assert!(!scans_table(&ctx, sql).await);
    assert_eq!(rows(&ctx, sql).await, expected);

    // Removing every row from a partition must remove its GROUP BY key instead
    // of producing a synthetic `(partition, 0)` row.
    exec(
        &ctx,
        "CREATE TEMPORARY TABLE paimon.test_db.del2 AS SELECT * FROM (VALUES (3)) AS s(id)",
    )
    .await;
    exec(
        &ctx,
        "MERGE INTO paimon.test_db.t t USING paimon.test_db.del2 s ON t.id = s.id \
         WHEN MATCHED THEN DELETE",
    )
    .await;
    let expected = vec![row("2024-01-01", 1)];
    assert_eq!(rows(&ctx, sql).await, expected);
    assert_eq!(
        rows(
            &ctx,
            "SELECT dt, COUNT(id) FROM paimon.test_db.t GROUP BY dt"
        )
        .await,
        expected
    );

    // Erase the cardinalities, as written by producers that never recorded them.
    let table = catalog
        .get_table(&Identifier::new("test_db", "t"))
        .await
        .unwrap();
    let snapshots = SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let snapshot = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    let path = snapshots.manifest_path(snapshot.index_manifest().unwrap());
    let mut entries = IndexManifest::read(table.file_io(), &path).await.unwrap();
    let mut erased = 0;
    for entry in &mut entries {
        for vector in entry
            .index_file
            .deletion_vectors_ranges
            .iter_mut()
            .flat_map(|ranges| ranges.values_mut())
        {
            vector.cardinality = None;
            erased += 1;
        }
    }
    assert!(
        erased > 0,
        "the delete must have produced a deletion vector"
    );
    table.file_io().delete_file(&path).await.unwrap();
    IndexManifest::write(table.file_io(), &path, &entries)
        .await
        .unwrap();

    // The fallback is selected lazily during execution, so it is intentionally
    // absent from the physical plan produced above.
    assert!(!scans_table(&ctx, sql).await);
    assert_eq!(rows(&ctx, sql).await, expected);

    // Both fields are strings: reading the old snapshot's `name` column at the
    // new schema's `dt` index would silently produce a wrong grouping key.
    exec(&ctx, "ALTER TABLE paimon.test_db.t DROP COLUMN name").await;
    assert_eq!(
        rows(
            &ctx,
            "SELECT dt, COUNT(id) FROM paimon.test_db.t GROUP BY dt"
        )
        .await,
        expected
    );
    assert_eq!(rows(&ctx, sql).await, expected);
    assert_eq!(
        rows(
            &ctx,
            "SELECT dt, COUNT(*) FROM paimon.test_db.t \
             WHERE dt = '2024-01-01' GROUP BY dt"
        )
        .await,
        expected
    );

    // The lazily planned fallback must use the same pinned snapshot.
    let plan = ctx
        .sql(sql)
        .await
        .unwrap()
        .create_physical_plan()
        .await
        .unwrap();
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.t (id, dt) VALUES (4, '2099-01-01')",
    )
    .await;
    let batches = datafusion::physical_plan::collect(plan, ctx.ctx().task_ctx())
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    assert_eq!(
        rows(&ctx, sql).await,
        vec![row("2024-01-01", 1), row("2099-01-01", 1)]
    );
}

#[tokio::test]
async fn test_pinned_empty_view_is_used_by_count_pushdown_and_row_scan() {
    let (_tmp, catalog, ctx) = setup().await;
    let table = catalog
        .get_table(&Identifier::new("test_db", "t"))
        .await
        .unwrap();
    ctx.register_temp_table(
        "paimon.test_db.pinned",
        Arc::new(
            paimon_datafusion::PaimonTableProvider::try_new(table)
                .unwrap()
                .with_snapshot(None),
        ),
    )
    .unwrap();
    assert_eq!(
        rows(&ctx, "SELECT COUNT(*) FROM paimon.test_db.pinned").await,
        vec![row("", 0)]
    );
    assert_eq!(
        rows(&ctx, "SELECT COUNT(id) FROM paimon.test_db.pinned").await,
        vec![row("", 0)]
    );
    let grouped = "SELECT dt, COUNT(*) FROM paimon.test_db.pinned GROUP BY dt";
    assert!(!scans_table(&ctx, grouped).await);
    assert!(rows(&ctx, grouped).await.is_empty());
    assert!(!rows(
        &ctx,
        "SELECT dt, COUNT(*) FROM paimon.test_db.t GROUP BY dt"
    )
    .await
    .is_empty());
}

#[tokio::test]
async fn test_ungrouped_count_on_unpartitioned_and_empty_tables() {
    let (_tmp, _catalog, ctx) = setup().await;
    exec(&ctx, "CREATE TABLE paimon.test_db.flat (id INT NOT NULL)").await;

    let sql = "SELECT COUNT(*) FROM paimon.test_db.flat";
    assert!(!scans_table(&ctx, sql).await);
    assert_eq!(rows(&ctx, sql).await, vec![row("", 0)]);

    exec(&ctx, "INSERT INTO paimon.test_db.flat VALUES (1), (2)").await;
    exec(&ctx, "INSERT INTO paimon.test_db.flat VALUES (3)").await;
    assert_eq!(rows(&ctx, sql).await, vec![row("", 3)]);
}

async fn setup_deletion_vectors(
    second_partition: &str,
) -> (TempDir, Arc<FileSystemCatalog>, SQLContext) {
    let fixture = setup().await;
    let ctx = &fixture.2;
    exec(
        ctx,
        "CREATE TABLE paimon.test_db.dv (id INT NOT NULL, dt STRING) \
        PARTITIONED BY (dt) WITH ('row-tracking.enabled'='true', \
        'data-evolution.enabled'='true', 'deletion-vectors.enabled'='true')",
    )
    .await;
    exec(
        ctx,
        "INSERT INTO paimon.test_db.dv (id, dt) VALUES (1, 'known'), (2, 'known')",
    )
    .await;
    exec(ctx, &format!("INSERT INTO paimon.test_db.dv (id, dt) VALUES (3, '{second_partition}'), (4, '{second_partition}')")).await;
    exec(
        ctx,
        "CREATE TEMPORARY TABLE paimon.test_db.del AS SELECT 3 AS id",
    )
    .await;
    exec(
        ctx,
        "MERGE INTO paimon.test_db.dv t USING paimon.test_db.del s \
        ON t.id = s.id WHEN MATCHED THEN DELETE",
    )
    .await;
    fixture
}

#[tokio::test]
async fn test_removed_file_deletion_vector_does_not_reduce_count() {
    let (_tmp, catalog, ctx) = setup_deletion_vectors("known").await;
    let sql = "SELECT dt, COUNT(*) FROM paimon.test_db.dv GROUP BY dt";
    let oracle = "SELECT dt, COUNT(id) FROM paimon.test_db.dv GROUP BY dt";
    assert_eq!(rows(&ctx, sql).await, vec![row("known", 3)]);
    assert_eq!(rows(&ctx, oracle).await, vec![row("known", 3)]);

    let table = catalog
        .get_table(&Identifier::new("test_db", "dv"))
        .await
        .unwrap();
    let snapshots = SnapshotManager::new(table.file_io().clone(), table.location().to_owned());
    let snapshot = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    let entries = IndexManifest::read(
        table.file_io(),
        &snapshots.manifest_path(snapshot.index_manifest().unwrap()),
    )
    .await
    .unwrap();
    let entry = entries
        .iter()
        .find(|entry| entry.index_file.deletion_vectors_ranges.is_some())
        .unwrap();
    let ranges = entry.index_file.deletion_vectors_ranges.as_ref().unwrap();
    assert_eq!(ranges.len(), 1);
    let (removed_name, vector) = ranges.iter().next().unwrap();
    assert_eq!(vector.cardinality, Some(1));
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let removed = plan
        .splits()
        .iter()
        .flat_map(|s| s.data_files())
        .find(|f| &f.file_name == removed_name)
        .unwrap()
        .clone();
    assert_eq!(removed.row_count, 2);

    // Remove the data file and its DV together, as required by commit validation.
    let mut message =
        paimon::table::CommitMessage::new(entry.partition.clone(), entry.bucket, vec![]);
    message.deleted_files.push(removed);
    message.deleted_index_files.push(entry.index_file.clone());
    table
        .new_write_builder()
        .new_commit()
        .commit(vec![message])
        .await
        .unwrap();
    let after = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    // Model a legacy snapshot that retained the removed file's DV. Build this
    // reader-compatibility fixture directly; new commits must reject that state.
    let mut metadata = serde_json::to_value(&after).unwrap();
    metadata["indexManifest"] = serde_json::json!(snapshot.index_manifest());
    let snapshot_path = snapshots.snapshot_path(after.id());
    table.file_io().delete_file(&snapshot_path).await.unwrap();
    table
        .file_io()
        .new_output(&snapshot_path)
        .unwrap()
        .write(serde_json::to_vec(&metadata).unwrap().into())
        .await
        .unwrap();
    assert_eq!(
        snapshots
            .get_snapshot(after.id())
            .await
            .unwrap()
            .index_manifest(),
        snapshot.index_manifest()
    );
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    assert!(plan
        .splits()
        .iter()
        .flat_map(|s| s.data_files())
        .all(|f| &f.file_name != removed_name));
    assert!(scans_table(&ctx, oracle).await);
    assert!(!scans_table(&ctx, sql).await);
    let expected = rows(&ctx, oracle).await;
    assert_eq!(expected, vec![row("known", 2)]);
    assert_eq!(rows(&ctx, sql).await, expected);
    let counts = table.partition_row_counts().await.unwrap();
    assert_eq!(counts.len(), 1);
    assert_eq!(counts[0].record_count, Some(2));
}

#[tokio::test]
async fn test_internal_count_column_name_collision_skips_rewrite() {
    let (_tmp, _catalog, ctx) = setup().await;
    exec(&ctx, "CREATE TABLE paimon.test_db.collision (id INT NOT NULL, __paimon_partition_row_count STRING) PARTITIONED BY (__paimon_partition_row_count)").await;
    exec(&ctx, "INSERT INTO paimon.test_db.collision VALUES (1, 'p')").await;
    // The existing ungrouped-count optimization is still allowed to run.
    let sql = "SELECT COUNT(*) FROM paimon.test_db.collision";
    assert_eq!(rows(&ctx, sql).await, vec![row("", 1)]);
    let grouped = "SELECT __paimon_partition_row_count, COUNT(*) \
        FROM paimon.test_db.collision GROUP BY __paimon_partition_row_count";
    assert!(scans_table(&ctx, grouped).await);
    assert_eq!(rows(&ctx, grouped).await, vec![row("p", 1)]);
}

#[derive(Debug, Default)]
struct ReadTrace(std::sync::Mutex<Vec<String>>);

#[async_trait::async_trait]
impl paimon::io::FileBlockCache for ReadTrace {
    async fn get(&self, _: &str, _: std::ops::Range<u64>) -> Option<bytes::Bytes> {
        None
    }
    async fn put(&self, path: &str, _: u64, _: bytes::Bytes) {
        // Always miss: a put records one block actually fetched from the backend.
        self.0.lock().unwrap().push(path.to_owned());
    }
    async fn invalidate_path(&self, _: &str) {}
    async fn invalidate_prefix(&self, _: &str) {}
}

struct FallbackWarnings(std::sync::Mutex<Vec<String>>);

impl log::Log for FallbackWarnings {
    fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
        metadata.level() == log::Level::Warn
            && metadata.target() == "paimon_datafusion::partition_count_pushdown"
    }

    fn log(&self, record: &log::Record<'_>) {
        if self.enabled(record.metadata()) {
            self.0.lock().unwrap().push(record.args().to_string());
        }
    }

    fn flush(&self) {}
}

static FALLBACK_WARNINGS: FallbackWarnings = FallbackWarnings(std::sync::Mutex::new(Vec::new()));

#[tokio::test]
async fn test_unknown_cardinality_falls_back_before_data_manifests() {
    log::set_logger(&FALLBACK_WARNINGS).unwrap();
    log::set_max_level(log::LevelFilter::Warn);
    // Other tests may log concurrently, but only this test registers "observed".
    let warnings = || {
        FALLBACK_WARNINGS
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|message| message.contains("table=observed,"))
            .cloned()
            .collect::<Vec<_>>()
    };
    let (_tmp, catalog, _fixture_ctx) = setup_deletion_vectors("unknown").await;
    let table = catalog
        .get_table(&Identifier::new("test_db", "dv"))
        .await
        .unwrap();
    let snapshots = SnapshotManager::new(table.file_io().clone(), table.location().to_owned());
    let snapshot = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    let index_path = snapshots.manifest_path(snapshot.index_manifest().unwrap());
    let mut entries = IndexManifest::read(table.file_io(), &index_path)
        .await
        .unwrap();
    let mut erased = 0;
    for vector in entries
        .iter_mut()
        .flat_map(|entry| entry.index_file.deletion_vectors_ranges.iter_mut())
        .flat_map(|ranges| ranges.values_mut())
    {
        vector.cardinality = None;
        erased += 1;
    }
    assert_eq!(erased, 1);
    table.file_io().delete_file(&index_path).await.unwrap();
    IndexManifest::write(table.file_io(), &index_path, &entries)
        .await
        .unwrap();
    // The existing API still returns all partitions, including partial counts.
    let counts = table.partition_row_counts().await.unwrap();
    assert_eq!(counts.len(), 2);
    assert_eq!(
        counts.iter().filter(|c| c.record_count == Some(2)).count(),
        1
    );
    assert_eq!(
        counts.iter().filter(|c| c.record_count.is_none()).count(),
        1
    );

    let mut manifests = Vec::new();
    for list in [
        snapshot.base_manifest_list(),
        snapshot.delta_manifest_list(),
    ] {
        manifests.extend(
            paimon::spec::ManifestList::read(table.file_io(), &snapshots.manifest_path(list))
                .await
                .unwrap(),
        );
    }
    let trace = Arc::new(ReadTrace::default());
    let observed = paimon::Table::new(
        table
            .file_io()
            .clone()
            .with_file_block_cache(trace.clone(), 1024 * 1024, "meta,data")
            .unwrap(),
        table.identifier().clone(),
        table.location().to_owned(),
        table.schema().clone(),
        None,
    );
    assert!(observed
        .exact_partition_row_counts_with_filter(None)
        .await
        .unwrap()
        .is_none());
    assert!(trace.0.lock().unwrap().iter().all(|path| !manifests
        .iter()
        .any(|meta| path.ends_with(meta.file_name()))));

    let ctx = SQLContext::new();
    ctx.ctx()
        .register_table(
            "observed",
            Arc::new(paimon_datafusion::PaimonTableProvider::try_new(observed).unwrap()),
        )
        .unwrap();
    let oracle = "SELECT dt, COUNT(id) FROM observed GROUP BY dt";
    let sql = "SELECT dt, COUNT(*) FROM observed GROUP BY dt";
    assert!(scans_table(&ctx, oracle).await);
    assert!(!scans_table(&ctx, sql).await);
    assert!(
        warnings().is_empty(),
        "planning must not warn about a fallback"
    );
    trace.0.lock().unwrap().clear();
    let expected = rows(&ctx, oracle).await;
    assert_eq!(expected, vec![row("known", 2), row("unknown", 1)]);
    let ordinary_reads = std::mem::take(&mut *trace.0.lock().unwrap());
    assert_eq!(rows(&ctx, sql).await, expected);
    let messages = warnings();
    assert_eq!(messages.len(), 1, "one warning per fallback execution");
    assert!(messages[0].contains("metadata cannot determine exact counts"));
    assert!(messages[0].contains(&format!("snapshot_id=Some({})", snapshot.id())));
    let optimized_reads = std::mem::take(&mut *trace.0.lock().unwrap());
    for manifest in manifests {
        let ordinary = ordinary_reads
            .iter()
            .filter(|path| path.ends_with(manifest.file_name()))
            .count();
        let optimized = optimized_reads
            .iter()
            .filter(|path| path.ends_with(manifest.file_name()))
            .count();
        assert_eq!(ordinary, 1);
        assert_eq!(
            optimized, ordinary,
            "fallback must not aggregate data manifests first"
        );
    }

    // An unknown DV outside the selected partitions must not force a fallback.
    assert_eq!(
        rows(
            &ctx,
            "SELECT dt, COUNT(*) FROM observed WHERE dt = 'known' GROUP BY dt"
        )
        .await,
        vec![row("known", 2)]
    );
    assert!(trace
        .0
        .lock()
        .unwrap()
        .iter()
        .all(|path| !path.ends_with(".parquet")));
    assert_eq!(warnings().len(), 1, "exact metadata must not warn");

    // Alias qualification must also preserve filters in the deferred fallback.
    let aliased = "SELECT src.dt, COUNT(*) FROM observed AS src \
                   WHERE src.dt = 'unknown' GROUP BY src.dt";
    assert!(!scans_table(&ctx, aliased).await);
    assert_eq!(warnings().len(), 1);
    assert_eq!(rows(&ctx, aliased).await, vec![row("unknown", 1)]);
    assert_eq!(warnings().len(), 2);
}

/// A table that stores or is given `incremental-between-timestamp` reads the
/// changes of the window, not its partitions' manifest totals, so a count over it
/// must read the same rows the scan returns.
#[tokio::test]
async fn test_count_of_an_incremental_window_counts_the_rows_the_window_reads() {
    let (_tmp, catalog, ctx) = setup().await;
    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.w (id INT NOT NULL, dt STRING) PARTITIONED BY (dt)",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.w VALUES (1, 'a'), (2, 'a')",
    )
    .await;
    let table = catalog
        .get_table(&Identifier::new("test_db", "w"))
        .await
        .unwrap();
    let snapshots = SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let before = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    exec(&ctx, "INSERT INTO paimon.test_db.w VALUES (3, 'b')").await;
    let after = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    assert!(after.time_millis() > before.time_millis());
    let window = format!("{},{}", before.time_millis(), after.time_millis());

    let grouped = "SELECT dt, COUNT(*) FROM paimon.test_db.w GROUP BY dt";
    let total = "SELECT COUNT(*) FROM paimon.test_db.w";
    // Without a window the manifests answer both counts.
    assert!(!scans_table(&ctx, grouped).await);
    assert_eq!(rows(&ctx, grouped).await, vec![row("a", 2), row("b", 1)]);
    assert_eq!(rows(&ctx, total).await, vec![row("", 3)]);

    // Set for the session.
    exec(
        &ctx,
        &format!("SET 'paimon.incremental-between-timestamp' = '{window}'"),
    )
    .await;
    assert!(scans_table(&ctx, grouped).await);
    assert_eq!(rows(&ctx, grouped).await, vec![row("b", 1)]);
    assert_eq!(rows(&ctx, total).await, vec![row("", 1)]);
    exec(&ctx, "RESET 'paimon.incremental-between-timestamp'").await;
    assert!(!scans_table(&ctx, grouped).await);
    assert_eq!(rows(&ctx, total).await, vec![row("", 3)]);

    for (key, value, expected) in [
        ("incremental-between", "1,2", 1),
        ("scan.creation-time-millis", "9999999999999", 0),
        ("scan.file-creation-time-millis", "9999999999999", 0),
    ] {
        exec(&ctx, &format!("SET 'paimon.{key}' = '{value}'")).await;
        assert!(scans_table(&ctx, grouped).await, "{key}");
        assert_eq!(rows(&ctx, total).await, vec![row("", expected)], "{key}");
        exec(&ctx, &format!("RESET 'paimon.{key}'")).await;
    }

    // Stored in the table's options.
    exec(
        &ctx,
        &format!(
            "ALTER TABLE paimon.test_db.w SET TBLPROPERTIES \
             ('incremental-between-timestamp' = '{window}')"
        ),
    )
    .await;
    assert!(scans_table(&ctx, grouped).await);
    assert_eq!(rows(&ctx, grouped).await, vec![row("b", 1)]);
    assert_eq!(rows(&ctx, total).await, vec![row("", 1)]);
}
