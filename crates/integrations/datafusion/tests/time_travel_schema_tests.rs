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

//! Time travel must read old snapshots with the snapshot's schema version,
//! not the latest one.

use std::sync::Arc;

use arrow_schema::DataType::{Utf8, Utf8View};
use common::create_sql_context;
use paimon::{CatalogOptions, FileSystemCatalog, Options};
use paimon_datafusion::{PaimonCatalogProvider, SQLContext};
use tempfile::TempDir;

mod common;
#[path = "create_branch/support.rs"]
mod resolved_catalog;

async fn setup_evolved_table() -> (TempDir, SQLContext) {
    let (tmp, catalog) = common::create_test_env();
    let ctx = create_sql_context(catalog).await;
    create_evolved_table(&tmp, &ctx).await;
    (tmp, ctx)
}

/// Build a table with two schema versions and one snapshot per version:
/// snapshot 1 (schema 0: id, name) and snapshot 2 (schema 1: + age).
///
/// The second schema version is written directly as a `schema-1` file (column
/// DDL beyond options is not needed for this test and keeps it independent of
/// ALTER TABLE support).
async fn create_evolved_table(temp_dir: &TempDir, sql_context: &SQLContext) {
    sql_context
        .sql("CREATE TABLE paimon.default.t (id INT, name STRING)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql("INSERT INTO paimon.default.t VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Evolve the schema: append an `age INT` column as schema-1.
    let schema_dir = temp_dir.path().join("default.db").join("t").join("schema");
    let schema0: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(schema_dir.join("schema-0")).unwrap())
            .unwrap();
    let mut schema1 = schema0.clone();
    schema1["id"] = serde_json::json!(1);
    schema1["fields"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"id": 2, "name": "age", "type": "INT"}));
    schema1["highestFieldId"] = serde_json::json!(2);
    std::fs::write(
        schema_dir.join("schema-1"),
        serde_json::to_string(&schema1).unwrap(),
    )
    .unwrap();

    sql_context
        .sql("INSERT INTO paimon.default.t VALUES (4, 'd', 14), (5, 'e', 15)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
}

fn column_names(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> Vec<String> {
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().to_string())
        .collect()
}

fn total_rows(batches: &[datafusion::arrow::record_batch::RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

fn set_snapshot_watermark(temp_dir: &TempDir, snapshot_id: i64, watermark: i64) {
    let path = temp_dir
        .path()
        .join("default.db")
        .join("t")
        .join("snapshot")
        .join(format!("snapshot-{snapshot_id}"));
    let mut snapshot: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    snapshot["watermark"] = serde_json::json!(watermark);
    std::fs::write(path, serde_json::to_string(&snapshot).unwrap()).unwrap();
}

#[tokio::test]
async fn test_time_travel_on_quoted_table_name_with_spaces() {
    use datafusion::arrow::array::Int32Array;

    let temp_dir = TempDir::new().unwrap();
    let mut options = Options::new();
    options.set(
        CatalogOptions::WAREHOUSE,
        format!("file://{}", temp_dir.path().display()),
    );
    let sql_context = create_sql_context(Arc::new(FileSystemCatalog::new(options).unwrap())).await;

    for sql in [
        r#"CREATE TABLE paimon.default."with space" (id INT)"#,
        r#"INSERT INTO paimon.default."with space" VALUES (8)"#,
    ] {
        sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    }

    for separator in [" ", "\u{00a0}"] {
        for clause in [
            "VERSION AS OF 1",
            "FOR VERSION AS OF 1",
            "TIMESTAMP AS OF '2099-01-01 00:00:00'",
            "FOR TIMESTAMP AS OF '2099-01-01 00:00:00'",
        ] {
            let sql = format!(r#"SELECT id FROM{separator}paimon.default."with space" {clause}"#);
            let batches = sql_context
                .sql(&sql)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(total_rows(&batches), 1, "{sql}");
            let ids = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(ids.value(0), 8, "{sql}");
        }
    }
}

#[tokio::test]
async fn test_for_version_as_of_in_subquery_and_join() {
    let (_tmp, ctx) = setup_evolved_table().await;
    let batches = ctx
        .sql(
            "SELECT a.*, b.age FROM (SELECT * FROM paimon.default.t FOR VERSION AS OF 1) a \
             JOIN paimon.default.t FOR VERSION AS OF 2 b ON a.id = b.id",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name", "age"]);
    assert_eq!(total_rows(&batches), 3);
}

#[tokio::test]
async fn test_for_version_as_of_skips_comments_without_losing_filter() {
    let (_tmp, ctx) = setup_evolved_table().await;
    for sql in [
        "SELECT * FROM t -- snapshot of t\nFOR VERSION AS OF 1 WHERE id = 1",
        "SELECT * FROM t /* snapshot */ FOR VERSION AS OF 1 WHERE id = 1",
        "SELECT * FROM t FOR /* snapshot */ VERSION AS OF 1 WHERE id = 1",
        "SELECT * FROM t/* 快照 */FOR/**/VERSION AS OF 1 WHERE id = 1",
        "SELECT * FROM paimon./**/default/**/.t FOR VERSION AS OF 1 WHERE id = 1",
        "SELECT * FROM t /* outer /* inner */ t */ FOR VERSION AS OF 1 WHERE id = 1",
    ] {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(column_names(&batches), vec!["id", "name"], "{sql}");
        assert_eq!(total_rows(&batches), 1, "{sql}");
    }
}

#[tokio::test]
async fn test_version_as_of_uses_snapshot_schema() {
    let (_tmp, sql_context) = setup_evolved_table().await;

    // Old snapshot: only the old columns, even with SELECT *.
    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t VERSION AS OF 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name"]);
    assert_eq!(total_rows(&batches), 3);

    // A column added later does not exist at snapshot 1.
    let err = sql_context
        .sql("SELECT age FROM paimon.default.t VERSION AS OF 1")
        .await
        .expect_err("selecting a column added after the snapshot should fail at planning");
    assert!(
        err.to_string().contains("age"),
        "error should mention the missing column: {err}"
    );

    // Latest read still sees the evolved schema and all rows.
    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name", "age"]);
    assert_eq!(total_rows(&batches), 5);
}

#[tokio::test]
async fn test_version_as_of_java_watermark_prefix() {
    let temp_dir = TempDir::new().expect("Failed to create temp dir");
    let warehouse = format!("file://{}", temp_dir.path().display());
    let mut options = Options::new();
    options.set(CatalogOptions::WAREHOUSE, warehouse);
    let catalog = Arc::new(FileSystemCatalog::new(options).unwrap());
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE TABLE paimon.default.t (id INT)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    for id in 1..=3 {
        sql_context
            .sql(&format!("INSERT INTO paimon.default.t VALUES ({id})"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }
    set_snapshot_watermark(&temp_dir, 1, 1);
    set_snapshot_watermark(&temp_dir, 3, 10);

    for (watermark, expected_rows) in [(1, 1), (9, 3), (10, 3)] {
        let batches = sql_context
            .sql(&format!(
                "SELECT * FROM paimon.default.t VERSION AS OF 'watermark-{watermark}'"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(total_rows(&batches), expected_rows);
    }

    let df = sql_context
        .sql("SELECT * FROM paimon.default.t VERSION AS OF 'watermark-11'")
        .await
        .unwrap();
    let err = df.collect().await.expect_err("watermark 11 must not match");
    assert!(
        err.to_string().contains("watermark[11]"),
        "error should name the unmatched watermark: {err}"
    );
}

#[tokio::test]
async fn test_session_scan_version_uses_snapshot_schema() {
    let (_tmp, sql_context) = setup_evolved_table().await;

    sql_context
        .sql("SET 'paimon.scan.version' = '1'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name"]);
    assert_eq!(total_rows(&batches), 3);

    // Ordinary INSERT retains the selected schema, while its commit publishes
    // to the latest table state. The session's historical reader stays fixed.
    sql_context
        .sql("INSERT INTO paimon.default.t VALUES (6, 'f')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let historical = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&historical), vec!["id", "name"]);
    assert_eq!(total_rows(&historical), 3);

    // Other write statements are rejected up front instead of silently
    // ignoring the active selector and writing to the latest state.
    for sql in [
        "UPDATE paimon.default.t SET name = 'x' WHERE id = 1",
        "DELETE FROM paimon.default.t WHERE id = 1",
        "TRUNCATE TABLE paimon.default.t",
    ] {
        let err = match sql_context.sql(sql).await {
            Err(e) => e.to_string(),
            Ok(df) => match df.collect().await {
                Err(e) => e.to_string(),
                Ok(_) => panic!("{sql} should fail while scan.version is set"),
            },
        };
        assert!(
            err.contains("time-travel option"),
            "{sql} should mention the active time-travel option: {err}"
        );
    }

    // A selector resolving to the current schema also permits INSERT without
    // making newly published rows visible through the pinned read.
    sql_context
        .sql("SET 'paimon.scan.version' = '2'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql("INSERT INTO paimon.default.t VALUES (7, 'g', 17)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let pinned = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&pinned), vec!["id", "name", "age"]);
    assert_eq!(total_rows(&pinned), 5);

    sql_context
        .sql("RESET 'paimon.scan.version'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name", "age"]);
    assert_eq!(total_rows(&batches), 7);
    let appended = sql_context
        .sql("SELECT id, age FROM paimon.default.t WHERE id >= 6 ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids = appended[0]
        .column(0)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int32Array>()
        .unwrap();
    let ages = appended[0]
        .column(1)
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Int32Array>()
        .unwrap();
    assert_eq!(ids.iter().collect::<Vec<_>>(), vec![Some(6), Some(7)]);
    assert_eq!(ages.iter().collect::<Vec<_>>(), vec![None, Some(17)]);
}

#[tokio::test]
async fn test_write_guard_rejects_catalog_selected_views() {
    use common::{assert_sql_error, collect_id_value, exec};
    use paimon::catalog::{Catalog, Identifier};
    use std::collections::HashMap;

    let (_tmp, catalog) = common::create_test_env();
    let live = create_sql_context(catalog.clone()).await;
    for sql in [
        "CREATE TABLE paimon.default.t (id INT, pt INT) PARTITIONED BY (pt)",
        "INSERT INTO paimon.default.t VALUES (10, 1)",
        "CALL sys.create_tag(table => 'default.t', tag => 'first')",
        "CALL sys.create_branch(table => 'default.t', branch => 'dev', tag => 'first')",
        "INSERT INTO paimon.default.t VALUES (20, 2)",
    ] {
        exec(&live, sql).await;
    }
    let table = catalog
        .get_table(&Identifier::new("default", "t"))
        .await
        .unwrap();
    let selector = HashMap::from([("scan.snapshot-id".into(), "1".into())]);
    let pinned = table
        .copy_with_time_travel_strict(selector.clone())
        .await
        .unwrap();
    let branch = table.copy_with_branch("dev").await.unwrap();
    let query = "SELECT id, pt AS value FROM paimon.default.t";

    // No session option or table suffix identifies these read-only views.
    for (view, error) in [
        (table.copy_with_options(selector), "historical"),
        (pinned, "historical"),
        (branch.clone(), "branch"),
    ] {
        let ctx = resolved_catalog::context_with_table(catalog.clone(), view).await;
        assert_eq!(collect_id_value(&ctx, query).await, [(10, 1)]);
        for sql in [
            "UPDATE paimon.default.t SET id = 11 WHERE pt = 1",
            "DELETE FROM paimon.default.t WHERE pt = 1",
            "INSERT OVERWRITE paimon.default.t PARTITION (pt = 1) VALUES (11)",
            "ALTER TABLE paimon.default.t DROP PARTITION (pt = 1)",
            "TRUNCATE TABLE paimon.default.t",
        ] {
            assert_sql_error(&ctx, sql, error).await;
        }
    }
    assert_eq!(collect_id_value(&live, query).await, [(10, 1), (20, 2)]);
    assert_eq!(
        table.snapshot_manager().list_all_ids().await.unwrap(),
        [1, 2]
    );
    assert_eq!(branch.snapshot_manager().list_all_ids().await.unwrap(), [1]);
}

#[tokio::test]
async fn test_write_guard_rejects_snapshot_id_and_tag_name_selectors() {
    // scan.snapshot-id and scan.tag-name are first-class time-travel selectors,
    // so the SQL write guard must reject writes while either is set. Otherwise a
    // write proceeds against the latest catalog table while reads in the same
    // session resolve a historical snapshot (e.g. the data-evolution UPDATE path
    // reads _ROW_ID from a pinned snapshot and then writes to the latest state,
    // updating against stale row ids).
    for (key, value) in [
        ("paimon.scan.snapshot-id", "1"),
        ("paimon.scan.tag-name", "some-tag"),
    ] {
        let (_tmp, sql_context) = setup_evolved_table().await;
        sql_context
            .sql(&format!("SET '{key}' = '{value}'"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        for sql in [
            "UPDATE paimon.default.t SET name = 'x' WHERE id = 1",
            "DELETE FROM paimon.default.t WHERE id = 1",
            "TRUNCATE TABLE paimon.default.t",
        ] {
            let err = match sql_context.sql(sql).await {
                Err(e) => e.to_string(),
                Ok(df) => match df.collect().await {
                    Err(e) => e.to_string(),
                    Ok(_) => panic!("{sql} should fail while {key} is set"),
                },
            };
            assert!(
                err.contains("time-travel option"),
                "{sql} should be rejected while {key} is set: {err}"
            );
        }
    }
}

#[tokio::test]
async fn test_write_guard_rejects_watermark_selector_including_drop_partition() {
    // scan.watermark is a time-travel selector too; a write — including DROP
    // PARTITION, which commits a data-deleting snapshot — must be rejected while
    // it is set, or the mutation commits against the latest table while the
    // session's reads resolve a historical snapshot.
    let temp_dir = TempDir::new().expect("Failed to create temp dir");
    let warehouse = format!("file://{}", temp_dir.path().display());
    let mut options = Options::new();
    options.set(CatalogOptions::WAREHOUSE, warehouse);
    let catalog = Arc::new(FileSystemCatalog::new(options).unwrap());
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE TABLE paimon.default.p (id INT, pt STRING) PARTITIONED BY (pt) WITH ('bucket' = '1', 'bucket-key' = 'id')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql("INSERT INTO paimon.default.p VALUES (1, 'a'), (2, 'b')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    sql_context
        .sql("SET 'paimon.scan.watermark' = '100'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    for sql in [
        "ALTER TABLE paimon.default.p DROP PARTITION (pt = 'a')",
        "DELETE FROM paimon.default.p WHERE id = 1",
    ] {
        let err = match sql_context.sql(sql).await {
            Err(e) => e.to_string(),
            Ok(df) => match df.collect().await {
                Err(e) => e.to_string(),
                Ok(_) => panic!("{sql} should fail while scan.watermark is set"),
            },
        };
        assert!(
            err.contains("time-travel option") && err.contains("scan.watermark"),
            "{sql} should be rejected while scan.watermark is set: {err}"
        );
    }
}

#[tokio::test]
async fn test_relation_planner_version_as_of_uses_snapshot_schema() {
    let (_tmp, sql_context) = setup_evolved_table().await;

    // Going through the raw SessionContext exercises PaimonRelationPlanner's
    // synchronous hook (and its runtime bridge) instead of the SQLContext
    // rewrite path. `VERSION AS OF` needs a dialect with table versioning.
    sql_context
        .ctx()
        .sql("SET datafusion.sql_parser.dialect = 'databricks'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let batches = sql_context
        .ctx()
        .sql("SELECT * FROM paimon.\"default\".t VERSION AS OF 1")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name"]);
    assert_eq!(total_rows(&batches), 3);
}

fn backdate_first_snapshot(tmp: &TempDir) {
    // Both snapshots commit within milliseconds while `TIMESTAMP AS OF` has
    // second precision; rewrite snapshot 1's commit time to a fixed old value
    // so a timestamp between the two snapshots exists.
    let snapshot1_path = tmp
        .path()
        .join("default.db")
        .join("t")
        .join("snapshot")
        .join("snapshot-1");
    let mut snapshot1: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&snapshot1_path).unwrap()).unwrap();
    snapshot1["timeMillis"] = serde_json::json!(86_400_000u64); // 1970-01-02
    std::fs::write(&snapshot1_path, serde_json::to_string(&snapshot1).unwrap()).unwrap();
}

#[tokio::test]
async fn test_time_travel_preserves_string_view_setting() {
    let (tmp, catalog) = common::create_test_env();
    let mut ctx = create_sql_context(catalog.clone()).await;
    create_evolved_table(&tmp, &ctx).await;
    backdate_first_snapshot(&tmp);

    // SQLContext resolves the catalog by name, while DataFusion holds its Arrow settings.
    ctx.register_catalog("classic", catalog.clone())
        .await
        .unwrap();
    let provider = PaimonCatalogProvider::new(
        Some("classic".into()),
        catalog,
        Default::default(),
        ctx.blob_reader_registry(),
        None,
    )
    .with_schema_force_view_types(false);
    ctx.ctx().register_catalog("classic", Arc::new(provider));
    common::exec(&ctx, "SET datafusion.sql_parser.dialect = 'databricks'").await;

    for (catalog, expected) in [("paimon", Utf8View), ("classic", Utf8)] {
        for clause in [
            "",
            "VERSION AS OF 1",
            "TIMESTAMP AS OF '1970-01-03 00:00:00'",
        ] {
            let sql = format!(r#"SELECT * FROM {catalog}."default".t {clause}"#);
            for (route, df) in [
                ("SQLContext", ctx.sql(&sql).await.unwrap()),
                ("RelationPlanner", ctx.ctx().sql(&sql).await.unwrap()),
            ] {
                assert_eq!(
                    df.schema().field(1).data_type(),
                    &expected,
                    "{route}: {sql}"
                );
                let batches = df.collect().await.unwrap();
                if clause.is_empty() {
                    assert_eq!(column_names(&batches), ["id", "name", "age"]);
                    assert_eq!(total_rows(&batches), 5);
                } else {
                    assert_eq!(column_names(&batches), ["id", "name"]);
                    assert_eq!(total_rows(&batches), 3);
                }
                for batch in batches {
                    assert_eq!(batch.column(1).data_type(), &expected, "{route}: {sql}");
                }
            }
        }
    }
}

#[tokio::test]
async fn test_for_timestamp_as_of() {
    let (tmp, ctx) = setup_evolved_table().await;
    backdate_first_snapshot(&tmp);
    for sql in [
        "SELECT * FROM t FOR TIMESTAMP AS OF '1970-01-03 00:00:00' WHERE id = 1",
        "SELECT * FROM paimon.default.t for timestamp as of '1970-01-03 00:00:00' AS a WHERE a.id = 1",
        "SELECT * FROM t /* snapshot */ TIMESTAMP AS OF '1970-01-03 00:00:00' WHERE id = 1",
        "SELECT * FROM t -- snapshot of t\nFOR TIMESTAMP AS OF '1970-01-03 00:00:00' WHERE id = 1",
    ] {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        assert_eq!(column_names(&batches), vec!["id", "name"], "{sql}");
        assert_eq!(total_rows(&batches), 1, "{sql}");
    }

    let batches = ctx
        .sql(
            "SELECT a.*, b.age FROM t FOR TIMESTAMP AS OF '1970-01-03 00:00:00' a \
             JOIN t FOR VERSION AS OF 2 b ON a.id = b.id",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name", "age"]);
    assert_eq!(total_rows(&batches), 3);
}

#[tokio::test]
async fn test_timestamp_as_of_uses_snapshot_schema() {
    let (tmp, sql_context) = setup_evolved_table().await;
    backdate_first_snapshot(&tmp);

    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t TIMESTAMP AS OF '1970-01-03 00:00:00'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name"]);
    assert_eq!(total_rows(&batches), 3);

    sql_context
        .sql("SET 'paimon.scan.timestamp' = '1970-01-03 00:00:00.123'")
        .await
        .unwrap();
    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name"]);
    assert_eq!(total_rows(&batches), 3);
    let error = match sql_context
        .sql("DELETE FROM paimon.default.t WHERE id = 1")
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("writes with scan.timestamp must fail"),
    };
    assert!(error.to_string().contains("scan.timestamp"), "{error}");
    sql_context
        .sql("RESET 'paimon.scan.timestamp'")
        .await
        .unwrap();
    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name", "age"]);
    assert_eq!(total_rows(&batches), 5);
}

#[tokio::test]
async fn test_session_scan_timestamp_overlap_reads_earlier_snapshot() {
    const CHILD: &str = "PAIMON_SCAN_TIMESTAMP_SQL_OVERLAP_CHILD";
    if std::env::var_os(CHILD).is_none() {
        // The system local timezone is process-global. Isolate this case so
        // parallel tests cannot change how the ambiguous time is resolved.
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "test_session_scan_timestamp_overlap_reads_earlier_snapshot",
            ])
            .env("TZ", "America/New_York")
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed:\n{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let (tmp, sql_context) = setup_evolved_table().await;
    for (snapshot_id, time_millis) in [
        (1, 1_730_610_000_000_u64), // 2024-11-03T05:00:00Z
        (2, 1_730_613_600_000_u64), // 2024-11-03T06:00:00Z
    ] {
        let path = tmp
            .path()
            .join("default.db/t/snapshot")
            .join(format!("snapshot-{snapshot_id}"));
        let mut snapshot: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        snapshot["timeMillis"] = serde_json::json!(time_millis);
        std::fs::write(path, serde_json::to_vec(&snapshot).unwrap()).unwrap();
    }

    sql_context
        .sql("SET 'paimon.scan.timestamp' = '2024-11-03 01:30:00'")
        .await
        .unwrap();
    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name"]);
    assert_eq!(total_rows(&batches), 3);

    sql_context
        .sql("SET 'paimon.scan.timestamp' = '2024-11-03 02:00:00'")
        .await
        .unwrap();
    let batches = sql_context
        .sql("SELECT * FROM paimon.default.t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(column_names(&batches), vec!["id", "name", "age"]);
    assert_eq!(total_rows(&batches), 5);
}
