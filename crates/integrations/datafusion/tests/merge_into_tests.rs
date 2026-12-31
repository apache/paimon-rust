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

//! MERGE INTO integration tests for data evolution tables.
//!
//! Covers row tracking, `_ROW_ID` stability, multiple merges, self-merge,
//! join on `_ROW_ID`, and error path validation.
//! Reference: Java Paimon's `RowTrackingTestBase`.

mod common;

use std::sync::Arc;

use arrow_array::{Array, Int32Array, Int64Array};
use common::string_value;
use paimon::catalog::Identifier;
use paimon::table::SnapshotManager;
use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
use paimon_datafusion::SQLContext;
use tempfile::TempDir;

// ======================= Helpers =======================

const MERGE_TABLE_CONFIGS: [(&str, &str); 2] = [
    ("merge_ident_cow", ""),
    (
        "merge_ident_data_evolution",
        "WITH (
            'data-evolution.enabled' = 'true',
            'row-tracking.enabled' = 'true'
        )",
    ),
];

fn create_test_env() -> (TempDir, Arc<FileSystemCatalog>) {
    let temp_dir = TempDir::new().expect("Failed to create temp dir");
    let warehouse = format!("file://{}", temp_dir.path().display());
    let mut options = Options::new();
    options.set(CatalogOptions::WAREHOUSE, warehouse);
    let catalog = FileSystemCatalog::new(options).expect("Failed to create catalog");
    (temp_dir, Arc::new(catalog))
}

async fn create_sql_context(catalog: Arc<FileSystemCatalog>) -> SQLContext {
    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog).await.unwrap();
    ctx
}

async fn setup_data_evolution_table(sql_context: &SQLContext, deletion_vectors: bool) {
    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .expect("CREATE SCHEMA failed");
    sql_context
        .sql(&format!(
            "CREATE TABLE paimon.test_db.target (\
                id INT NOT NULL, name STRING, value INT\
            ) WITH (\
                'data-evolution.enabled' = 'true',\
                'row-tracking.enabled' = 'true',\
                'deletion-vectors.enabled' = '{deletion_vectors}'\
            )",
        ))
        .await
        .expect("CREATE TABLE failed");
}

async fn collect_rows_3col(sql_context: &SQLContext, sql: &str) -> Vec<(i32, String, i32)> {
    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batch.column(1);
        let values = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((
                ids.value(i),
                string_value(names.as_ref(), i).to_string(),
                values.value(i),
            ));
        }
    }
    rows
}

async fn collect_row_ids(sql_context: &SQLContext, sql: &str) -> Vec<(i64, i32)> {
    let batches = sql_context.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let row_ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.push((row_ids.value(i), ids.value(i)));
        }
    }
    rows
}

async fn assert_merge_error(sql_context: &SQLContext, sql: &str, expected_substring: &str) {
    let result = match sql_context.sql(sql).await {
        Ok(df) => df.collect().await,
        Err(err) => Err(err),
    };
    let err_msg = result.expect_err("Expected MERGE to fail").to_string();
    assert!(
        err_msg.contains(expected_substring),
        "Error message '{err_msg}' does not contain '{expected_substring}'"
    );
}

async fn register_source(sql_context: &SQLContext, sql: &str) {
    sql_context.sql(sql).await.unwrap().collect().await.unwrap();
}

async fn assert_merge_insert_identifier(
    table_column: &str,
    insert_column: &str,
    query_column: &str,
    enable_ident_normalization: bool,
) {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    if !enable_ident_normalization {
        sql_context
            .sql("SET datafusion.sql_parser.enable_ident_normalization = false")
            .await
            .unwrap();
    }

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.merge_ident_source \
         AS SELECT * FROM (VALUES (1, 42)) AS t(id, source_value)",
    )
    .await;

    for (table_name, options) in MERGE_TABLE_CONFIGS {
        sql_context
            .sql(&format!(
                "CREATE TABLE paimon.test_db.{table_name} (
                    id INT NOT NULL,
                    {table_column} INT
                ) {options}"
            ))
            .await
            .unwrap();

        sql_context
            .sql(&format!(
                "MERGE INTO paimon.test_db.{table_name} t
                 USING paimon.test_db.merge_ident_source s ON t.id = s.id
                 WHEN NOT MATCHED THEN
                 INSERT (id, {insert_column}) VALUES (s.id, s.source_value)"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let batches = sql_context
            .sql(&format!(
                "SELECT {query_column} FROM paimon.test_db.{table_name}"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            1
        );

        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert!(!values.is_null(0), "{table_name} wrote NULL");
        assert_eq!(values.value(0), 42, "{table_name} wrote the wrong value");
    }
}

// ======================= Functional Tests =======================

#[tokio::test]
async fn test_merge_insert_preserves_quoted_identifier() {
    assert_merge_insert_identifier("\"MixedCase\"", "\"MixedCase\"", "\"MixedCase\"", true).await;
}

#[tokio::test]
async fn test_merge_insert_normalizes_unquoted_identifier_by_default() {
    assert_merge_insert_identifier("MIXEDCASE", "MIXEDCASE", "mixedcase", true).await;
}

#[tokio::test]
async fn test_merge_insert_respects_disabled_identifier_normalization() {
    assert_merge_insert_identifier("MixedCase", "MixedCase", "\"MixedCase\"", false).await;
}

#[tokio::test]
async fn test_merge_insert_rejects_unknown_and_duplicate_columns() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.merge_ident_source \
         AS SELECT * FROM (VALUES (1, 42)) AS t(id, source_value)",
    )
    .await;

    for (table_name, options) in MERGE_TABLE_CONFIGS {
        sql_context
            .sql(&format!(
                "CREATE TABLE paimon.test_db.{table_name} (
                    id INT NOT NULL,
                    value INT
                ) {options}"
            ))
            .await
            .unwrap();

        for (columns, expected_error) in [
            ("id, missing", "No field named missing"),
            ("id, ID", "Duplicate column 'id' in MERGE INSERT"),
        ] {
            let sql = format!(
                "MERGE INTO paimon.test_db.{table_name} t
                 USING paimon.test_db.merge_ident_source s ON t.id = s.id
                 WHEN NOT MATCHED THEN
                 INSERT ({columns}) VALUES (s.id, s.source_value)"
            );
            assert_merge_error(&sql_context, &sql, expected_error).await;
        }
    }
}

#[tokio::test]
async fn test_merge_update_rejects_unknown_and_duplicate_target_columns() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.merge_update_source \
         AS SELECT * FROM (VALUES (1)) AS t(id)",
    )
    .await;

    for (table_name, options) in MERGE_TABLE_CONFIGS {
        sql_context
            .sql(&format!(
                "CREATE TABLE paimon.test_db.{table_name} (
                    id INT,
                    value INT
                ) {options}"
            ))
            .await
            .unwrap();
        sql_context
            .sql(&format!(
                "INSERT INTO paimon.test_db.{table_name} (id, value) VALUES (1, 10)"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        for (assignments, expected_error) in [
            ("\"VALUE\" = 3", "No field named \"VALUE\""),
            (
                "value = 3, VALUE = 4",
                "Duplicate column 'value' in MERGE UPDATE",
            ),
        ] {
            let sql = format!(
                "MERGE INTO paimon.test_db.{table_name} t
                 USING paimon.test_db.merge_update_source s ON t.id = s.id
                 WHEN MATCHED THEN UPDATE SET {assignments}"
            );
            assert_merge_error(&sql_context, &sql, expected_error).await;
        }
    }
}

#[tokio::test]
async fn test_row_id_values_after_insert() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20), (3, 'charlie', 30)")
        .await.unwrap().collect().await.unwrap();

    let batches = sql_context
        .sql("SELECT \"_ROW_ID\" FROM paimon.test_db.target ORDER BY \"_ROW_ID\"")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let mut row_ids = Vec::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            row_ids.push(col.value(i));
        }
    }

    assert_eq!(
        row_ids,
        vec![0, 1, 2],
        "_ROW_ID should be 0-based sequential"
    );
    // Verify uniqueness
    let mut deduped = row_ids.clone();
    deduped.sort();
    deduped.dedup();
    assert_eq!(
        deduped.len(),
        row_ids.len(),
        "_ROW_ID values must be unique"
    );
}

#[tokio::test]
async fn test_row_id_stability_after_merge_into() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20), (3, 'charlie', 30)")
        .await.unwrap().collect().await.unwrap();

    // Capture _ROW_ID -> id mapping before merge
    let before = collect_row_ids(
        &sql_context,
        "SELECT \"_ROW_ID\", id FROM paimon.test_db.target ORDER BY id",
    )
    .await;

    // Register source and execute MERGE INTO
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.source1 AS SELECT * FROM (VALUES (1, 'ALICE'), (3, 'CHARLIE')) AS t(id, name)",
    )
    .await;

    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.source1 s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Capture _ROW_ID -> id mapping after merge
    let after = collect_row_ids(
        &sql_context,
        "SELECT \"_ROW_ID\", id FROM paimon.test_db.target ORDER BY id",
    )
    .await;

    // _ROW_ID must be identical for all rows
    assert_eq!(
        before, after,
        "_ROW_ID values must not change after MERGE INTO"
    );

    // Verify data correctness
    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "ALICE".to_string(), 10),
            (2, "bob".to_string(), 20),
            (3, "CHARLIE".to_string(), 30),
        ]
    );
}

#[tokio::test]
async fn test_multiple_merge_into_different_columns() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20)")
        .await.unwrap().collect().await.unwrap();

    // First MERGE: update name for id=1
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_name AS SELECT * FROM (VALUES (1, 'ALICE')) AS t(id, name)",
    )
    .await;
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_name s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Second MERGE: update value for id=2
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_value AS SELECT * FROM (VALUES (2, 200)) AS t(id, value)",
    )
    .await;
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_value s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET value = s.value",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![(1, "ALICE".to_string(), 10), (2, "bob".to_string(), 200),]
    );
}

#[tokio::test]
async fn test_merge_into_with_non_paimon_source() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20)")
        .await.unwrap().collect().await.unwrap();

    // Source is a plain DataFusion in-memory table, not Paimon
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.df_source AS SELECT * FROM (VALUES (2, 'BOB_UPDATED')) AS t(id, name)",
    )
    .await;

    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.df_source s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string(), 10),
            (2, "BOB_UPDATED".to_string(), 20),
        ]
    );
}

#[tokio::test]
async fn test_merge_into_join_on_row_id() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20), (3, 'charlie', 30)")
        .await.unwrap().collect().await.unwrap();

    // Get _ROW_ID for id=2
    let row_id_map = collect_row_ids(
        &sql_context,
        "SELECT \"_ROW_ID\", id FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    let row_id_of_2 = row_id_map.iter().find(|(_, id)| *id == 2).unwrap().0;

    // Create source with that row_id
    register_source(
        &sql_context,
        &format!(
            "CREATE TEMPORARY TABLE paimon.test_db.rid_source AS SELECT * FROM (VALUES ({row_id_of_2}, 'BOB')) AS t(row_id, name)"
        ),
    )
    .await;

    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.rid_source s ON t.\"_ROW_ID\" = s.row_id \
             WHEN MATCHED THEN UPDATE SET name = s.name",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string(), 10),
            (2, "BOB".to_string(), 20),
            (3, "charlie".to_string(), 30),
        ]
    );
}

#[tokio::test]
async fn test_self_merge() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20)")
        .await.unwrap().collect().await.unwrap();

    // Self-merge: target used as both target and source
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.target s \
             ON t.\"_ROW_ID\" = s.\"_ROW_ID\" \
             WHEN MATCHED THEN UPDATE SET name = UPPER(s.name)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![(1, "ALICE".to_string(), 10), (2, "BOB".to_string(), 20),]
    );
}

#[tokio::test]
async fn test_row_count_after_merge() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20), (3, 'charlie', 30)")
        .await.unwrap().collect().await.unwrap();

    // Snapshot 1: 3 rows inserted
    let table = catalog
        .get_table(&Identifier::new("test_db", "target"))
        .await
        .unwrap();
    let snap_mgr = SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let snap1 = snap_mgr.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(snap1.next_row_id(), Some(3));

    // MERGE INTO: update 1 row
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_count AS SELECT * FROM (VALUES (1, 'ALICE')) AS t(id, name)",
    )
    .await;
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_count s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Snapshot 2: MERGE INTO should NOT allocate new row IDs
    let snap2 = snap_mgr.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(
        snap2.next_row_id(),
        Some(3),
        "MERGE INTO should not allocate new row IDs"
    );
}

// ======================= Error Path Tests =======================

// ======================= WHEN NOT MATCHED THEN INSERT Tests =======================

#[tokio::test]
async fn test_merge_into_update_and_insert() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (2, 'bob', 20), (3, 'charlie', 30)")
        .await.unwrap().collect().await.unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_ui AS SELECT * FROM (VALUES (1, 'alice', 11), (2, 'BOB', 22)) AS t(id, name, value)",
    )
    .await;

    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_ui s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name \
             WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, s.value)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string(), 11),   // inserted
            (2, "BOB".to_string(), 20),     // updated (name only)
            (3, "charlie".to_string(), 30), // untouched
        ]
    );
}

#[tokio::test]
async fn test_conditional_matched_update_and_insert() {
    let (_tmp, sql_context) = setup_conditional_merge(false).await;

    assert_eq!(
        common::dml_count(
            &sql_context,
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_conditional s ON t.id = s.id \
             WHEN MATCHED AND s.version > t.value THEN UPDATE SET name = s.name \
             WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, 40)",
        )
        .await,
        2,
    );
    assert_eq!(
        collect_rows_3col(
            &sql_context,
            "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
        )
        .await,
        vec![
            (1, "ALICE".to_string(), 10),
            (2, "bob".to_string(), 20),
            (3, "charlie".to_string(), 30),
            (4, "dave".to_string(), 40),
            (5, "eve".to_string(), 50),
        ],
    );
}

#[tokio::test]
async fn test_conditional_matched_delete_and_insert() {
    let (_tmp, sql_context) = setup_conditional_merge(true).await;

    assert_eq!(
        common::dml_count(
            &sql_context,
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_conditional s ON t.id = s.id \
             WHEN MATCHED AND s.version > t.value THEN DELETE \
             WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, 40)",
        )
        .await,
        2,
    );
    assert_eq!(
        collect_rows_3col(
            &sql_context,
            "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
        )
        .await,
        vec![
            (2, "bob".to_string(), 20),
            (3, "charlie".to_string(), 30),
            (4, "dave".to_string(), 40),
            (5, "eve".to_string(), 50),
        ],
    );
}

async fn setup_conditional_merge(deletion_vectors: bool) -> (TempDir, SQLContext) {
    let (tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog).await;
    setup_data_evolution_table(&sql_context, deletion_vectors).await;
    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.target (id, name, value) VALUES \
         (1, 'alice', 10), (2, 'bob', 20), (3, 'charlie', 30), (5, 'eve', 50)",
    )
    .await;
    // The first three rows match ON and produce TRUE, FALSE, and NULL, respectively.
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_conditional AS SELECT * FROM \
         (VALUES (1, 'ALICE', 11), (2, 'BOB', 19), (3, 'CHARLIE', NULL), (4, 'dave', 41)) \
         AS s(id, name, version)",
    )
    .await;
    (tmp, sql_context)
}

#[tokio::test]
async fn test_merge_into_insert_only() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (2, 'bob', 20), (3, 'charlie', 30)")
        .await.unwrap().collect().await.unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_io AS SELECT * FROM (VALUES (1, 'alice', 11), (2, 'BOB', 22)) AS t(id, name, value)",
    )
    .await;

    // Only INSERT, no MATCHED clause — matched row id=2 should be untouched
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_io s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, s.value)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string(), 11),   // inserted
            (2, "bob".to_string(), 20),     // untouched
            (3, "charlie".to_string(), 30), // untouched
        ]
    );
}

#[tokio::test]
async fn test_merge_into_insert_all_columns() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (2, 'bob', 20)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Source schema matches target: (id, name, value)
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_star AS SELECT * FROM (VALUES (1, 'alice', 10), (2, 'BOB', 22)) AS t(id, name, value)",
    )
    .await;

    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_star s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name \
             WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, s.value)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string(), 10), // inserted
            (2, "BOB".to_string(), 20),   // updated name
        ]
    );
}

#[tokio::test]
async fn test_merge_into_insert_partial_columns() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (2, 'bob', 20)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_partial AS SELECT * FROM (VALUES (1, 'alice'), (2, 'BOB')) AS t(id, name)",
    )
    .await;

    // INSERT only id and name, value should be NULL (but our schema has INT, so this tests partial insert)
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_partial s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, 0)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string(), 0), // inserted with value=0
            (2, "bob".to_string(), 20),  // untouched
        ]
    );
}

#[tokio::test]
async fn test_merge_into_insert_with_predicate() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Source has 3 rows, only id=1 matches target
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_pred AS SELECT * FROM (VALUES (1, 'ALICE', 11), (2, 'bob', 20), (3, 'charlie', 30)) AS t(id, name, value)",
    )
    .await;

    // Only insert when value > 25
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_pred s ON t.id = s.id \
             WHEN NOT MATCHED AND s.value > 25 THEN INSERT (id, name, value) VALUES (s.id, s.name, s.value)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string(), 10), // untouched (matched but no UPDATE clause)
            (3, "charlie".to_string(), 30), // inserted (value=30 > 25)
                                          // id=2 not inserted (value=20 <= 25)
        ]
    );
}

#[tokio::test]
async fn test_merge_into_row_id_for_inserted_rows() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (2, 'bob', 20), (3, 'charlie', 30)")
        .await.unwrap().collect().await.unwrap();

    // Before merge: _ROW_ID should be 0, 1
    let before = collect_row_ids(
        &sql_context,
        "SELECT \"_ROW_ID\", id FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(before, vec![(0, 2), (1, 3)]);

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_rid AS SELECT * FROM (VALUES (1, 'alice', 11), (2, 'BOB', 22)) AS t(id, name, value)",
    )
    .await;

    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_rid s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name \
             WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, s.value)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // After merge: existing rows keep their _ROW_ID, new row gets next available
    let after = collect_row_ids(
        &sql_context,
        "SELECT \"_ROW_ID\", id FROM paimon.test_db.target ORDER BY id",
    )
    .await;

    // id=1 is new → _ROW_ID=2 (next after 0,1)
    // id=2 updated → _ROW_ID=0 (preserved)
    // id=3 untouched → _ROW_ID=1 (preserved)
    assert_eq!(after, vec![(2, 1), (0, 2), (1, 3)]);

    // Verify next_row_id in snapshot
    let table = catalog
        .get_table(&Identifier::new("test_db", "target"))
        .await
        .unwrap();
    let snap_mgr = SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let snap = snap_mgr.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(
        snap.next_row_id(),
        Some(3),
        "next_row_id should be 3 after inserting 1 new row"
    );
}

#[tokio::test]
async fn test_merge_into_rejects_duplicate_matched_updates() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_dup AS SELECT * FROM (VALUES (1, 'ALICE'), (1, 'ALICIA')) AS t(id, name)",
    )
    .await;

    assert_merge_error(
        &sql_context,
        "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_dup s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = s.name",
        "duplicate UPDATE",
    )
    .await;
}

#[tokio::test]
async fn test_when_matched_delete_with_deletion_vectors() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, true).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_del AS SELECT * FROM (VALUES (1)) AS t(id)",
    )
    .await;

    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_del s ON t.id = s.id \
             WHEN MATCHED THEN DELETE",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(rows, vec![(2, "bob".to_string(), 20)]);
}

#[tokio::test]
async fn test_multiple_matched_disjoint_updates() {
    let (_tmp, ctx) = setup_conditional_merge(false).await;
    let rows = "SELECT id, name, value FROM paimon.test_db.target ORDER BY id";
    let merge = "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_conditional s
                 ON t.id = s.id
                 WHEN MATCHED AND s.version > t.value THEN UPDATE SET name = s.name
                 WHEN MATCHED THEN UPDATE SET value = t.value + 1";
    assert_eq!(common::dml_count(&ctx, merge).await, 3);
    assert_eq!(
        collect_rows_3col(&ctx, rows).await,
        [
            (1, "ALICE".into(), 10),
            (2, "bob".into(), 21),
            (3, "charlie".into(), 31),
            (5, "eve".into(), 50)
        ]
    );

    // Only the fallback fires. The first update's column must stay untouched.
    let fallback = "MERGE INTO paimon.test_db.target t USING (SELECT 1 AS id) s ON t.id = s.id
                    WHEN MATCHED AND s.id = 2 THEN UPDATE SET name = 'unused'
                    WHEN MATCHED THEN UPDATE SET value = 99";
    assert_eq!(common::dml_count(&ctx, fallback).await, 1);
    assert_eq!(
        collect_rows_3col(&ctx, rows).await[0],
        (1, "ALICE".into(), 99)
    );
}

#[tokio::test]
async fn test_multiple_matched_global_index_checks_only_columns_updated_in_its_partition() {
    for action in ["THROW_ERROR", "DROP_PARTITION_INDEX"] {
        let (_tmp, ctx) = common::setup_sql_context().await;
        common::exec(
            &ctx,
            &format!(
                "CREATE TABLE paimon.test_db.target (id INT, name STRING, value INT, pt STRING)
                 PARTITIONED BY (pt) WITH ('data-evolution.enabled' = 'true',
                 'row-tracking.enabled' = 'true', 'global-index.enabled' = 'true',
                 'global-index.column-update-action' = '{action}')"
            ),
        )
        .await;
        common::exec(
            &ctx,
            "INSERT INTO paimon.test_db.target (id, name, value, pt)
             VALUES (1, 'alice', 10, 'a'), (2, 'bob', 20, 'b')",
        )
        .await;
        common::exec(
            &ctx,
            "CALL sys.create_global_index(table => 'test_db.target', index_column => 'name',
             index_type => 'btree', partitions => 'pt=b')",
        )
        .await;
        let index = "SELECT file_name FROM paimon.test_db.`target$table_indexes`
                     WHERE partition = '{b}' AND index_type = 'btree' AND index_field_name = 'name'";
        assert_eq!(common::row_count(&ctx, index).await, 1);

        let merge = "MERGE INTO paimon.test_db.target t USING (VALUES (1), (2)) s(id)
                     ON t.id = s.id
                     WHEN MATCHED AND t.pt = 'a' THEN UPDATE SET name = 'ALICE'
                     WHEN MATCHED THEN UPDATE SET value = 22";
        assert_eq!(common::dml_count(&ctx, merge).await, 2);
        assert_eq!(common::row_count(&ctx, index).await, 1, "{action}");
        let rows = "SELECT id, name, value FROM paimon.test_db.target ORDER BY id";
        assert_eq!(
            collect_rows_3col(&ctx, rows).await,
            [(1, "ALICE".into(), 10), (2, "bob".into(), 22)]
        );

        let indexed_update = "MERGE INTO paimon.test_db.target t USING (SELECT 2 AS id) s
                              ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = 'BOB'";
        if action == "THROW_ERROR" {
            assert_merge_error(&ctx, indexed_update, "globally indexed columns").await;
            assert_eq!(common::row_count(&ctx, index).await, 1);
        } else {
            assert_eq!(common::dml_count(&ctx, indexed_update).await, 1);
            assert_eq!(common::row_count(&ctx, index).await, 0);
        }
    }
}

#[tokio::test]
async fn test_multiple_matched_overlapping_updates_survive_compaction() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    common::exec(&ctx, "CREATE SCHEMA paimon.test_db").await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.target (id INT, name STRING, value INT)
         WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true',
               'write-only' = 'true', 'compaction.min.file-num' = '2')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.target (id, name, value)
         VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30), (4, 'd', 40)",
    )
    .await;
    let files = "SELECT * FROM paimon.test_db.`target$files`";
    let rows = r#"SELECT id, name, value FROM paimon.test_db.target ORDER BY "_ROW_ID""#;
    assert_eq!(common::row_count(&ctx, files).await, 1);
    common::exec(&ctx, "SET datafusion.execution.batch_size = 1").await;
    let merge = "MERGE INTO paimon.test_db.target t USING (VALUES (4), (1), (2), (3)) s(id)
                 ON t.id = s.id
                 WHEN MATCHED AND s.id % 2 = 1 THEN UPDATE SET name = upper(t.name), value = t.value + 1
                 WHEN MATCHED THEN UPDATE SET value = t.value + 2, id = s.id + 10";
    assert_eq!(common::dml_count(&ctx, merge).await, 4);
    // One base file and one partial file each for name, value and id.
    assert_eq!(common::row_count(&ctx, files).await, 4);
    let table = catalog
        .get_table(&Identifier::new("test_db", "target"))
        .await
        .unwrap();
    let plan = table.new_read_builder().new_scan().plan().await.unwrap();
    let mut data_files = plan
        .splits()
        .iter()
        .flat_map(|s| s.data_files())
        .collect::<Vec<_>>();
    data_files.sort_by_key(|file| file.max_sequence_number);
    let (base, partials) = data_files.split_first().unwrap();
    assert!(base.write_cols.is_none());
    assert!(base.first_row_id.is_some());
    let sequence = partials[0].max_sequence_number;
    assert!(sequence > base.max_sequence_number);
    let mut columns = Vec::new();
    for file in partials {
        assert_eq!(file.first_row_id, base.first_row_id);
        assert_eq!(file.max_sequence_number, sequence);
        let written = file.write_cols.as_ref().unwrap();
        assert_eq!(written.len(), 1);
        columns.push(written[0].as_str());
    }
    columns.sort_unstable();
    assert_eq!(columns, ["id", "name", "value"]);
    assert_eq!(
        collect_rows_3col(&ctx, rows).await,
        [
            (1, "A".into(), 11),
            (12, "b".into(), 22),
            (3, "C".into(), 31),
            (14, "d".into(), 42)
        ]
    );

    let second = "MERGE INTO paimon.test_db.target t USING (VALUES (1), (14)) s(id)
                  ON t.id = s.id
                  WHEN MATCHED AND s.id = 1 THEN UPDATE SET name = lower(t.name), value = t.value + 5
                  WHEN MATCHED THEN UPDATE SET value = t.value - 5, name = upper(t.name)";
    assert_eq!(common::dml_count(&ctx, second).await, 2);
    assert_eq!(common::row_count(&ctx, files).await, 5);
    let expected = [
        (1, "a".into(), 16),
        (12, "b".into(), 22),
        (3, "C".into(), 31),
        (14, "D".into(), 37),
    ];
    assert_eq!(collect_rows_3col(&ctx, rows).await, expected);
    common::exec(&ctx, "CALL sys.compact(table => 'test_db.target')").await;
    assert_eq!(common::row_count(&ctx, files).await, 1);
    assert_eq!(collect_rows_3col(&ctx, rows).await, expected);
}

#[tokio::test]
async fn test_multiple_matched_cdc_commits_once() {
    let (_tmp, catalog) = create_test_env();
    let ctx = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&ctx, true).await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'a', 10), (2, 'b', 20)",
    )
    .await;
    let table = catalog
        .get_table(&Identifier::new("test_db", "target"))
        .await
        .unwrap();
    let snapshots = table.snapshot_manager();
    let before = snapshots.get_latest_snapshot().await.unwrap().unwrap();
    let ids = r#"SELECT "_ROW_ID", id FROM paimon.test_db.target ORDER BY id"#;
    let original = collect_row_ids(&ctx, ids).await;
    let merge = "MERGE INTO paimon.test_db.target t
                 USING (VALUES (1, 'DELETE'), (2, 'UPDATE'), (3, 'INSERT')) s(id, op)
                 ON t.id = s.id
                 WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
                 WHEN MATCHED AND s.op = 'UPDATE' THEN UPDATE SET value = 22
                 WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, 'c', 30)";
    assert_eq!(common::dml_count(&ctx, merge).await, 3);
    assert_eq!(
        snapshots.get_latest_snapshot_id().await.unwrap(),
        Some(before.id() + 1)
    );
    assert_eq!(
        collect_row_ids(&ctx, ids).await,
        [original[1], (before.next_row_id().unwrap(), 3)]
    );
    assert_eq!(
        collect_rows_3col(
            &ctx,
            "SELECT id, name, value FROM paimon.test_db.target ORDER BY id"
        )
        .await,
        [(2, "b".into(), 22), (3, "c".into(), 30)]
    );
}

#[tokio::test]
async fn test_multiple_matched_first_true_or_no_action() {
    let (_tmp, ctx) = setup_conditional_merge(false).await;
    let merge = "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_conditional s
                 ON t.id = s.id
                 WHEN MATCHED AND s.version > t.value THEN UPDATE SET name = 'first'
                 WHEN MATCHED AND s.version IS NOT NULL THEN UPDATE SET name = 'second'
                 WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, 40)";
    assert_eq!(common::dml_count(&ctx, merge).await, 3);
    assert_eq!(
        collect_rows_3col(
            &ctx,
            "SELECT id, name, value FROM paimon.test_db.target ORDER BY id"
        )
        .await,
        [
            (1, "first".into(), 10),
            (2, "second".into(), 20),
            (3, "charlie".into(), 30),
            (4, "dave".into(), 40),
            (5, "eve".into(), 50)
        ]
    );
}

#[tokio::test]
async fn test_multiple_matched_duplicates_count_only_selected_actions() {
    let (_tmp, ctx) = setup_conditional_merge(true).await;
    let source = "MERGE INTO paimon.test_db.target t
                  USING (VALUES (1, 1), (1, 2), (4, 3)) s(id, flag) ON t.id = s.id";
    let rows = "SELECT id, name, value FROM paimon.test_db.target ORDER BY id";
    let before = collect_rows_3col(&ctx, rows).await;
    for (first, second) in [
        ("UPDATE SET name = 'new'", "UPDATE SET value = 99"),
        ("UPDATE SET name = 'new'", "DELETE"),
        ("DELETE", "DELETE"),
    ] {
        let sql = format!(
            "{source} WHEN MATCHED AND s.flag = 1 THEN {first}
             WHEN MATCHED THEN {second}
             WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, 'new', 40)"
        );
        assert_merge_error(&ctx, &sql, "duplicate UPDATE/DELETE").await;
        assert_eq!(collect_rows_3col(&ctx, rows).await, before);
    }
    let sql = format!(
        "{source} WHEN MATCHED AND s.flag = 1 THEN UPDATE SET value = 99
         WHEN MATCHED AND s.flag = 3 THEN DELETE"
    );
    assert_eq!(common::dml_count(&ctx, &sql).await, 1);
    assert_eq!(
        collect_rows_3col(&ctx, rows).await[0],
        (1, "alice".into(), 99)
    );
}

#[tokio::test]
async fn test_multiple_matched_failure_does_not_publish_or_leave_staged_files() {
    let (tmp, ctx) = common::setup_sql_context().await;
    common::exec(
        &ctx,
        "CREATE TABLE paimon.test_db.target (id INT, name STRING, value INT, pt STRING)
         PARTITIONED BY (pt) WITH ('data-evolution.enabled' = 'true',
         'row-tracking.enabled' = 'true', 'deletion-vectors.enabled' = 'true')",
    )
    .await;
    common::exec(
        &ctx,
        "INSERT INTO paimon.test_db.target (id, name, value, pt)
         VALUES (1, 'a', 10, 'a'), (2, 'b', 20, 'a'), (3, 'c', 30, 'a')",
    )
    .await;
    // Block only the INSERT destination, after both updates and the delete are staged.
    std::fs::write(
        tmp.path().join("test_db.db/target/pt=b"),
        b"blocked directory",
    )
    .unwrap();
    let files = common::files_under(tmp.path());
    let rows = "SELECT id, name, value FROM paimon.test_db.target ORDER BY id";
    let before = collect_rows_3col(&ctx, rows).await;
    for (value, error) in [("bad", "Cannot cast"), ("22", "Failed to create directory")] {
        let sql = format!(
            "MERGE INTO paimon.test_db.target t
             USING (VALUES (1, 'new'), (2, '{value}'), (3, 'delete'), (4, 'insert')) s(id, v)
             ON t.id = s.id
             WHEN MATCHED AND s.id = 1 THEN UPDATE SET name = s.v
             WHEN MATCHED AND s.id = 3 THEN DELETE
             WHEN MATCHED THEN UPDATE SET value = CAST(s.v AS INT)
             WHEN NOT MATCHED THEN INSERT (id, name, value, pt) VALUES (s.id, s.v, 40, 'b')"
        );
        assert_merge_error(&ctx, &sql, error).await;
        assert_eq!(collect_rows_3col(&ctx, rows).await, before);
        assert_eq!(common::files_under(tmp.path()), files);
    }
}

async fn assert_merge_plan_error(ctx: &SQLContext, sql: &str, expected: &str) {
    let df = ctx.sql(sql).await.unwrap();
    let error = df.create_physical_plan().await.unwrap_err().to_string();
    assert!(error.contains(expected), "{error}");
}

#[tokio::test]
async fn test_multiple_matched_delete_requires_deletion_vectors() {
    let (_tmp, ctx) = setup_conditional_merge(false).await;
    assert_merge_plan_error(
        &ctx,
        "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_conditional s ON t.id = s.id
         WHEN MATCHED AND s.id = 1 THEN UPDATE SET name = s.name
         WHEN MATCHED AND FALSE THEN DELETE",
        "deletion-vectors.enabled",
    )
    .await;
}

#[tokio::test]
async fn test_rejects_partition_column_in_set() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.part_target (\
                pt STRING, id INT NOT NULL, name STRING\
            ) PARTITIONED BY (pt) WITH (\
                'data-evolution.enabled' = 'true',\
                'row-tracking.enabled' = 'true'\
            )",
        )
        .await
        .unwrap();

    sql_context
        .sql("INSERT INTO paimon.test_db.part_target (pt, id, name) VALUES ('a', 1, 'alice')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_pt AS SELECT * FROM (VALUES (1, 'b')) AS t(id, pt)",
    )
    .await;

    assert_merge_plan_error(
        &sql_context,
        "MERGE INTO paimon.test_db.part_target t USING paimon.test_db.src_pt s ON t.id = s.id \
         WHEN MATCHED AND s.id = 1 THEN UPDATE SET name = 'new' \
         WHEN MATCHED THEN UPDATE SET pt = s.pt",
        "Cannot update partition column",
    )
    .await;
}

#[tokio::test]
async fn test_rejects_enabling_data_evolution_without_row_tracking() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    let error = sql_context
        .sql(
            "CREATE TABLE paimon.test_db.no_tracking (\
                id INT NOT NULL, name STRING\
            ) WITH ('data-evolution.enabled' = 'true')",
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("row-tracking.enabled"));
}

#[tokio::test]
async fn test_rejects_enabling_data_evolution_after_first_snapshot() {
    let (_tmp, sql_context) = common::setup_sql_context().await;
    common::exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.tracked (id INT) WITH ('row-tracking.enabled' = 'true')",
    )
    .await;

    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.tracked VALUES (1)",
    )
    .await;

    let error = sql_context
        .sql("ALTER TABLE paimon.test_db.tracked SET TBLPROPERTIES('data-evolution.enabled' = 'true')")
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("Change 'data-evolution.enabled' is not supported yet."));
}

#[tokio::test]
async fn test_successive_merges_read_file_group() {
    // Verifies that a second MERGE INTO correctly reads columns from the file group
    // (base file + partial-column files created by the first merge), not just a single file.
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20)")
        .await.unwrap().collect().await.unwrap();

    // First MERGE: update 'name' column → creates a partial-column file for 'name'
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_m1 AS SELECT * FROM (VALUES (1, 'ALICE'), (2, 'BOB')) AS t(id, name)",
    )
    .await;
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_m1 s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Verify first merge result
    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![(1, "ALICE".to_string(), 10), (2, "BOB".to_string(), 20),]
    );

    // Second MERGE: update 'name' again → must read the merged 'name' from file group
    // (base file has original 'name', partial file has updated 'name' from first merge)
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_m2 AS SELECT * FROM (VALUES (1, 'Alice_v2')) AS t(id, name)",
    )
    .await;
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_m2 s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![(1, "Alice_v2".to_string(), 10), (2, "BOB".to_string(), 20),]
    );
}

#[tokio::test]
async fn test_successive_merges_different_columns_read_file_group() {
    // First merge updates 'name', second merge updates 'value'.
    // The second merge must correctly read 'value' from the file group
    // even though a partial-column file for 'name' now exists.
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10), (2, 'bob', 20)")
        .await.unwrap().collect().await.unwrap();

    // First MERGE: update 'name'
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_dc1 AS SELECT * FROM (VALUES (1, 'ALICE')) AS t(id, name)",
    )
    .await;
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_dc1 s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = s.name",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    // Second MERGE: update 'value' — reads from file group (base + name-partial)
    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_dc2 AS SELECT * FROM (VALUES (1, 100), (2, 200)) AS t(id, value)",
    )
    .await;
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_dc2 s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET value = s.value",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![(1, "ALICE".to_string(), 100), (2, "bob".to_string(), 200),]
    );
}

#[tokio::test]
async fn test_merge_insert_reordered_columns() {
    // Verifies that INSERT with columns in a different order than the table schema
    // still maps data correctly (columns matched by name, not position).
    // Table schema: (id INT, name STRING, value INT)
    // INSERT specifies: (value, name, id) — reversed order
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;
    setup_data_evolution_table(&sql_context, false).await;

    sql_context
        .sql("INSERT INTO paimon.test_db.target (id, name, value) VALUES (1, 'alice', 10)")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_reorder AS SELECT * FROM (VALUES (2, 'bob', 20), (1, 'ALICE', 11)) AS t(id, name, value)",
    )
    .await;

    // INSERT columns in reversed order: (value, name, id)
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.target t USING paimon.test_db.src_reorder s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (value, name, id) VALUES (s.value, s.name, s.id)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let rows = collect_rows_3col(
        &sql_context,
        "SELECT id, name, value FROM paimon.test_db.target ORDER BY id",
    )
    .await;
    assert_eq!(
        rows,
        vec![
            (1, "alice".to_string(), 10), // untouched (matched, no UPDATE clause)
            (2, "bob".to_string(), 20),   // inserted — columns must be correctly mapped
        ]
    );
}

#[tokio::test]
async fn test_merge_insert_reordered_columns_on_partitioned_table() {
    // Verifies column reordering on a partitioned table where mis-mapping
    // would cause data to land in the wrong partition.
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.part_tbl (\
                dt STRING, id INT NOT NULL, name STRING\
            ) PARTITIONED BY (dt) WITH (\
                'data-evolution.enabled' = 'true',\
                'row-tracking.enabled' = 'true'\
            )",
        )
        .await
        .unwrap();

    sql_context
        .sql("INSERT INTO paimon.test_db.part_tbl (dt, id, name) VALUES ('2024-01-01', 1, 'alice')")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_pt_reorder AS SELECT * FROM (VALUES (2, 'bob', '2024-02-01'), (1, 'ALICE', '2024-01-01')) AS t(id, name, dt)",
    )
    .await;

    // INSERT with columns in different order than table schema: (name, id, dt) vs table (dt, id, name)
    sql_context
        .sql(
            "MERGE INTO paimon.test_db.part_tbl t USING paimon.test_db.src_pt_reorder s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (name, id, dt) VALUES (s.name, s.id, s.dt)",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let batches = sql_context
        .sql("SELECT dt, id, name FROM paimon.test_db.part_tbl ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let mut rows = Vec::new();
    for batch in &batches {
        let dts = batch.column(0);
        let ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batch.column(2);
        for i in 0..batch.num_rows() {
            rows.push((
                string_value(dts.as_ref(), i).to_string(),
                ids.value(i),
                string_value(names.as_ref(), i).to_string(),
            ));
        }
    }

    assert_eq!(
        rows,
        vec![
            ("2024-01-01".to_string(), 1, "alice".to_string()), // untouched
            ("2024-02-01".to_string(), 2, "bob".to_string()), // inserted — dt must be partition, not name
        ]
    );
}

#[tokio::test]
async fn test_rejects_table_with_primary_keys() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    let error = sql_context
        .sql(
            "CREATE TABLE paimon.test_db.pk_target (\
                id INT NOT NULL, name STRING, PRIMARY KEY (id)\
            ) WITH (\
                'row-tracking.enabled' = 'true'\
            )",
        )
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("Cannot define primary-key for row tracking table"));
}

#[tokio::test]
async fn test_rejects_primary_key_table_without_data_evolution() {
    let (_tmp, catalog) = create_test_env();
    let sql_context = create_sql_context(catalog.clone()).await;

    sql_context
        .sql("CREATE SCHEMA paimon.test_db")
        .await
        .unwrap();
    sql_context
        .sql(
            "CREATE TABLE paimon.test_db.pk_plain_target (\
                id INT NOT NULL, name STRING, PRIMARY KEY (id)\
            ) WITH ('bucket' = '1')",
        )
        .await
        .unwrap();

    register_source(
        &sql_context,
        "CREATE TEMPORARY TABLE paimon.test_db.src_pk_plain AS SELECT * FROM (VALUES (1, 'ALICE')) AS t(id, name)",
    )
    .await;

    assert_merge_error(
        &sql_context,
        "MERGE INTO paimon.test_db.pk_plain_target t USING paimon.test_db.src_pk_plain s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET name = s.name",
        "primary-key tables without data-evolution",
    )
    .await;
}
