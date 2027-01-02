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

//! Paimon system tables end-to-end via DataFusion SQL.

mod common;

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, BooleanArray, Int32Array, Int64Array, Int8Array, ListArray, StringArray,
    TimestampMillisecondArray,
};
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use paimon::catalog::Identifier;
use paimon::{Catalog, CatalogOptions, FileSystemCatalog, Options};
use paimon_datafusion::SQLContext;

use common::string_value;

const FIXTURE_TABLE: &str = "test_tantivy_fulltext";

fn extract_test_warehouse() -> (tempfile::TempDir, String) {
    let archive_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("testdata/test_tantivy_fulltext.tar.gz");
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

async fn create_context() -> (SQLContext, Arc<dyn Catalog>, tempfile::TempDir) {
    let (tmp, warehouse) = extract_test_warehouse();
    let mut options = Options::new();
    options.set(CatalogOptions::WAREHOUSE, warehouse);
    let catalog = FileSystemCatalog::new(options).expect("Failed to create catalog");
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);

    let mut ctx = SQLContext::new();
    ctx.register_catalog("paimon", catalog.clone())
        .await
        .expect("Failed to register catalog");
    (ctx, catalog, tmp)
}

async fn run_sql(ctx: &SQLContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql)
        .await
        .unwrap_or_else(|e| panic!("Failed to plan `{sql}`: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("Failed to execute `{sql}`: {e}"))
}

async fn read_metadata(
    table: paimon::table::Table,
    name: &str,
) -> paimon::Result<paimon::table::ArrowRecordBatchStream> {
    let batch = table.new_system_read(name)?.read().await?;
    Ok(Box::pin(futures::stream::iter([Ok(batch)])))
}

// Error text of `sql`, whether it surfaces at planning or execution.
async fn query_error(ctx: &SQLContext, sql: &str) -> String {
    match ctx.sql(sql).await {
        Err(e) => e.to_string(),
        Ok(df) => df
            .collect()
            .await
            .expect_err(&format!("`{sql}` must fail"))
            .to_string(),
    }
}

#[tokio::test]
async fn test_query_auth_system_tables_fail_closed() {
    let (ctx, _catalog, _tmp) = create_context().await;
    run_sql(
        &ctx,
        "CREATE TABLE paimon.default.qa (id INT) WITH (
            'query-auth.enabled' = 'true',
            's3.secret-key' = 'persisted-secret'
        )",
    )
    .await;

    // Rust cannot yet apply query-auth filters or masks to table and system-table
    // data. Metadata paths, including persisted options, must fail closed.
    for sql in [
        "SELECT * FROM paimon.default.qa",
        "SELECT * FROM paimon.default.qa$audit_log",
        "SELECT * FROM paimon.default.qa$files",
        "SELECT * FROM paimon.default.qa$file_indexes",
        "SELECT value FROM paimon.default.qa$options WHERE key = 's3.secret-key'",
        "SELECT * FROM paimon.default.qa$schemas",
        "SELECT * FROM paimon.default.qa$statistics",
        "SELECT * FROM paimon.default.qa$partitions",
        "SELECT * FROM paimon.default.qa$partitions VERSION AS OF 9999",
        "SELECT * FROM paimon.default.qa$manifests",
        "SELECT * FROM paimon.default.qa$table_indexes",
        "SELECT * FROM paimon.default.qa$buckets",
    ] {
        let err = query_error(&ctx, sql).await;
        assert!(
            err.contains("query-auth.enabled"),
            "`{sql}` should fail closed, got: {err}"
        );
    }

    run_sql(&ctx, "CREATE TABLE paimon.default.qa_dynamic (id INT)").await;
    run_sql(&ctx, "SET 'paimon.query-auth.enabled' = 'true'").await;
    for sql in [
        "SELECT * FROM paimon.default.qa_dynamic",
        "SELECT * FROM paimon.default.qa_dynamic$audit_log",
        "SELECT * FROM paimon.default.qa_dynamic$files",
        "SELECT * FROM paimon.default.qa_dynamic$file_indexes",
        "SELECT * FROM paimon.default.qa_dynamic$options",
        "SELECT * FROM paimon.default.qa_dynamic$schemas",
        "SELECT * FROM paimon.default.qa_dynamic$partitions",
        "SELECT * FROM paimon.default.qa_dynamic$manifests",
        "SELECT * FROM paimon.default.qa_dynamic$table_indexes",
        "SELECT * FROM paimon.default.qa_dynamic$buckets",
    ] {
        let err = query_error(&ctx, sql).await;
        assert!(
            err.contains("query-auth.enabled"),
            "dynamic auth should make `{sql}` fail closed, got: {err}"
        );
    }
    run_sql(&ctx, "RESET 'paimon.query-auth.enabled'").await;

    run_sql(&ctx, "SET 'paimon.s3.secret-key' = 'session-secret'").await;
    let batches = run_sql(
        &ctx,
        "SELECT value FROM paimon.default.qa_dynamic$options \
         WHERE key = 's3.secret-key'",
    )
    .await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
    run_sql(&ctx, "RESET 'paimon.s3.secret-key'").await;
}

#[tokio::test]
async fn test_audit_log_rejects_dynamic_sequence_number_option() {
    let (ctx, _catalog, _tmp) = create_context().await;
    run_sql(
        &ctx,
        "CREATE TABLE paimon.default.audit_dynamic_sequence (
            id INT NOT NULL,
            PRIMARY KEY (id)
        ) WITH ('bucket' = '1')",
    )
    .await;

    run_sql(
        &ctx,
        "SET 'paimon.table-read.sequence-number.enabled' = 'true'",
    )
    .await;
    let err = query_error(
        &ctx,
        "SELECT * FROM paimon.default.audit_dynamic_sequence$audit_log",
    )
    .await;
    assert!(
        err.contains("table-read.sequence-number.enabled")
            && err.contains("not supported by dynamic options"),
        "unexpected error: {err}"
    );
    run_sql(&ctx, "RESET 'paimon.table-read.sequence-number.enabled'").await;
}

#[tokio::test]
async fn test_audit_log_respects_dynamic_time_travel() {
    let (ctx, _catalog, _tmp) = create_context().await;
    run_sql(&ctx, "CREATE TABLE paimon.default.audit_tt (id INT)").await;
    run_sql(&ctx, "INSERT INTO paimon.default.audit_tt VALUES (1)").await;
    run_sql(&ctx, "INSERT INTO paimon.default.audit_tt VALUES (2)").await;

    run_sql(&ctx, "SET 'paimon.scan.version' = '1'").await;
    let batches = run_sql(
        &ctx,
        "SELECT COUNT(*) FROM paimon.default.audit_tt$audit_log",
    )
    .await;
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
    run_sql(&ctx, "RESET 'paimon.scan.version'").await;
}

#[tokio::test]
async fn test_audit_log_system_table_keeps_row_kinds_and_sequence_numbers() {
    let (ctx, catalog, _tmp) = create_context().await;
    run_sql(
        &ctx,
        "CREATE TABLE paimon.default.audit_rows (
            id INT NOT NULL,
            value INT,
            PRIMARY KEY (id)
        ) WITH (
            'bucket' = '1',
            'merge-engine' = 'deduplicate',
            'changelog-producer' = 'input',
            'table-read.sequence-number.enabled' = 'true'
        )",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("default", "audit_rows"))
        .await
        .unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(datafusion::arrow::datatypes::Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("value", DataType::Int32, true),
            Field::new("_VALUE_KIND", DataType::Int8, false),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 1, 2])),
            Arc::new(Int32Array::from(vec![10, 20, 10, 25])),
            Arc::new(Int8Array::from(vec![0, 0, 3, 2])),
        ],
    )
    .unwrap();
    let builder = table.new_write_builder();
    let mut write = builder.new_write().unwrap();
    write.write_arrow_batch(&batch).await.unwrap();
    let messages = write.prepare_commit().await.unwrap();
    builder.new_commit().commit(messages).await.unwrap();

    let batches = run_sql(
        &ctx,
        "SELECT \"_SEQUENCE_NUMBER\", rowkind, id, value
         FROM paimon.default.audit_rows$audit_log
         WHERE rowkind = '-D' OR id = 2
         ORDER BY id",
    )
    .await;
    let mut rows = Vec::new();
    for batch in &batches {
        let sequence = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let rowkind = batch.column(1);
        let id = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let value = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                sequence.value(row),
                string_value(rowkind.as_ref(), row).to_string(),
                id.value(row),
                value.value(row),
            ));
        }
    }
    assert_eq!(
        rows,
        vec![(2, "-D".to_string(), 1, 10), (3, "+U".to_string(), 2, 25)]
    );

    let batches = run_sql(
        &ctx,
        "SELECT id FROM paimon.default.audit_rows$audit_log WHERE value = 20",
    )
    .await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);

    let batches = run_sql(
        &ctx,
        "SELECT COUNT(*) FROM paimon.default.audit_rows$audit_log",
    )
    .await;
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );

    run_sql(&ctx, "CREATE TABLE paimon.default.append_rows (id INT)").await;
    run_sql(
        &ctx,
        "INSERT INTO paimon.default.append_rows VALUES (1), (2)",
    )
    .await;
    let batches = run_sql(
        &ctx,
        "SELECT rowkind FROM paimon.default.append_rows$audit_log",
    )
    .await;
    assert!(batches.iter().all(|batch| {
        (0..batch.num_rows()).all(|row| string_value(batch.column(0).as_ref(), row) == "+I")
    }));
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);

    let explain = run_sql(
        &ctx,
        "EXPLAIN SELECT id FROM paimon.default.audit_rows$audit_log WHERE id = 2",
    )
    .await;
    assert!(explain.iter().any(|batch| {
        (0..batch.num_rows()).any(|row| {
            let plan = string_value(batch.column(1).as_ref(), row);
            plan.contains("PaimonAuditLogScan") && plan.contains("predicate=")
        })
    }));
}

#[tokio::test]
async fn test_first_row_audit_log_merges_level_zero_before_filtering() {
    let (ctx, _catalog, _tmp) = create_context().await;
    run_sql(
        &ctx,
        "CREATE TABLE paimon.default.first_row_audit (
            id INT NOT NULL,
            value INT,
            PRIMARY KEY (id)
        ) WITH (
            'bucket' = '1',
            'merge-engine' = 'first-row'
        )",
    )
    .await;
    run_sql(
        &ctx,
        "INSERT INTO paimon.default.first_row_audit VALUES (1, 10)",
    )
    .await;
    run_sql(
        &ctx,
        "INSERT INTO paimon.default.first_row_audit VALUES (1, 20)",
    )
    .await;

    let batches = run_sql(
        &ctx,
        "SELECT value FROM paimon.default.first_row_audit$audit_log",
    )
    .await;
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values(),
        &[10]
    );

    let batches = run_sql(
        &ctx,
        "SELECT value FROM paimon.default.first_row_audit$audit_log WHERE value = 20",
    )
    .await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 0);
}

#[tokio::test]
async fn test_audit_log_system_table_matches_deletion_vector_visibility() {
    let (ctx, _catalog, _tmp) = create_context().await;
    run_sql(
        &ctx,
        "CREATE TABLE paimon.default.dv_audit (id INT NOT NULL) WITH (
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true',
            'deletion-vectors.enabled' = 'true'
        )",
    )
    .await;
    run_sql(
        &ctx,
        "INSERT INTO paimon.default.dv_audit (id) VALUES (1), (2)",
    )
    .await;
    run_sql(&ctx, "DELETE FROM paimon.default.dv_audit WHERE id = 1").await;

    let batches = run_sql(
        &ctx,
        "SELECT rowkind, id FROM paimon.default.dv_audit$audit_log",
    )
    .await;
    assert_eq!(string_value(batches[0].column(0).as_ref(), 0), "+I");
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values(),
        &[2]
    );
}

#[tokio::test]
async fn test_options_system_table() {
    let (ctx, catalog, _tmp) = create_context().await;
    let sql = format!("SELECT key, value FROM paimon.default.{FIXTURE_TABLE}$options");
    let batches = run_sql(&ctx, &sql).await;

    assert!(!batches.is_empty(), "$options should return ≥1 batch");
    let schema = batches[0].schema();
    assert_eq!(schema.field(0).name(), "key");
    assert_eq!(schema.field(1).name(), "value");

    let mut actual: Vec<(String, String)> = Vec::new();
    for batch in &batches {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("key column is Utf8");
        let values = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("value column is Utf8");
        for i in 0..batch.num_rows() {
            actual.push((keys.value(i).to_string(), values.value(i).to_string()));
        }
    }
    actual.sort();

    let identifier = Identifier::new("default".to_string(), FIXTURE_TABLE.to_string());
    let table = catalog
        .get_table(&identifier)
        .await
        .expect("fixture table should load");
    let mut expected: Vec<(String, String)> = table
        .schema()
        .options()
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    expected.sort();

    assert_eq!(actual, expected, "$options rows should match table options");
}

#[tokio::test]
async fn test_table_indexes_system_table() {
    let (ctx, catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$table_indexes");
    let batches = run_sql(&ctx, &sql).await;

    assert!(!batches.is_empty(), "$table_indexes should return ≥1 batch");

    let dv_meta_fields = vec![
        Arc::new(Field::new("f0", DataType::Utf8, false)),
        Arc::new(Field::new("f1", DataType::Int32, false)),
        Arc::new(Field::new("f2", DataType::Int32, false)),
        Arc::new(Field::new("_CARDINALITY", DataType::Int64, true)),
    ]
    .into();
    let expected_columns = [
        ("partition", DataType::Utf8),
        ("bucket", DataType::Int32),
        ("index_type", DataType::Utf8),
        ("file_name", DataType::Utf8),
        ("file_size", DataType::Int64),
        ("row_count", DataType::Int64),
        (
            "dv_ranges",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(dv_meta_fields),
                true,
            ))),
        ),
        ("row_range_start", DataType::Int64),
        ("row_range_end", DataType::Int64),
        ("index_field_id", DataType::Int32),
        ("index_field_name", DataType::Utf8),
        ("scan_snapshot_id", DataType::Int64),
    ];
    let arrow_schema = batches[0].schema();
    assert_eq!(arrow_schema.fields().len(), expected_columns.len());
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }

    let identifier = Identifier::new("default".to_string(), FIXTURE_TABLE.to_string());
    let table = catalog
        .get_table(&identifier)
        .await
        .expect("fixture table should load");
    let sm =
        paimon::table::SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let latest = sm
        .get_latest_snapshot()
        .await
        .unwrap()
        .expect("fixture has snapshots");
    let index_manifest = latest
        .index_manifest()
        .expect("fixture should have an index manifest");
    let expected_entries =
        paimon::spec::IndexManifest::read(table.file_io(), &sm.manifest_path(index_manifest))
            .await
            .unwrap()
            .into_iter()
            .filter(|entry| entry.kind == paimon::spec::FileKind::Add)
            .collect::<Vec<_>>();

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows,
        expected_entries.len(),
        "$table_indexes rows should match the latest index manifest entries"
    );

    let batch = &batches[0];
    let partitions = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("partition is Utf8");
    let buckets = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("bucket is Int32");
    let index_types = batch
        .column(2)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("index_type is Utf8");
    let file_names = batch
        .column(3)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("file_name is Utf8");
    let file_sizes = batch
        .column(4)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("file_size is Int64");
    let row_counts = batch
        .column(5)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("row_count is Int64");
    let dv_ranges = batch
        .column(6)
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("dv_ranges is ListArray");
    let row_range_starts = batch
        .column(7)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("row_range_start is Int64");
    let row_range_ends = batch
        .column(8)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("row_range_end is Int64");
    let index_field_ids = batch
        .column(9)
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("index_field_id is Int32");
    let index_field_names = batch
        .column(10)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("index_field_name is Utf8");
    let scan_snapshot_ids = batch
        .column(11)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("scan_snapshot_id is Int64");

    for (row, expected) in expected_entries.iter().enumerate() {
        assert!(!partitions.is_null(row), "partition should be non-null");
        assert_eq!(buckets.value(row), expected.bucket);
        assert_eq!(index_types.value(row), expected.index_file.index_type);
        assert_eq!(file_names.value(row), expected.index_file.file_name);
        assert_eq!(file_sizes.value(row), expected.index_file.file_size);
        assert_eq!(row_counts.value(row), expected.index_file.row_count);
        assert_eq!(
            dv_ranges.is_null(row),
            expected.index_file.deletion_vectors_ranges.is_none()
        );

        if let Some(global_meta) = &expected.index_file.global_index_meta {
            assert_eq!(row_range_starts.value(row), global_meta.row_range_start);
            assert_eq!(row_range_ends.value(row), global_meta.row_range_end);
            assert_eq!(index_field_ids.value(row), global_meta.index_field_id);
            let expected_field_name = table
                .schema()
                .fields()
                .iter()
                .find(|field| field.id() == global_meta.index_field_id)
                .map(|field| field.name());
            assert_eq!(
                (!index_field_names.is_null(row)).then(|| index_field_names.value(row)),
                expected_field_name
            );
            let expected_scan_snapshot_id = global_meta
                .source_meta
                .as_deref()
                .filter(|bytes| {
                    paimon::spec::DataEvolutionIndexSourceMeta::is_data_evolution_meta(Some(bytes))
                })
                .and_then(|bytes| {
                    paimon::spec::DataEvolutionIndexSourceMeta::deserialize(bytes).ok()
                })
                .map(|meta| meta.scan_snapshot_id());
            assert_eq!(
                (!scan_snapshot_ids.is_null(row)).then(|| scan_snapshot_ids.value(row)),
                expected_scan_snapshot_id
            );
        } else {
            assert!(row_range_starts.is_null(row));
            assert!(row_range_ends.is_null(row));
            assert!(index_field_ids.is_null(row));
            assert!(index_field_names.is_null(row));
            assert!(scan_snapshot_ids.is_null(row));
        }
    }
}

#[tokio::test]
async fn test_table_indexes_scan_snapshot_id_sql() {
    let (ctx, _catalog, _tmp) = create_context().await;
    run_sql(
        &ctx,
        "CREATE TABLE paimon.default.de_idx_snap (id INT, val STRING) WITH (
            'row-tracking.enabled' = 'true',
            'data-evolution.enabled' = 'true',
            'global-index.enabled' = 'true'
        )",
    )
    .await;
    run_sql(
        &ctx,
        "INSERT INTO paimon.default.de_idx_snap (id, val) VALUES (1, 'a'), (2, 'b')",
    )
    .await;
    run_sql(
        &ctx,
        "CALL paimon.sys.create_global_index(table => 'default.de_idx_snap', index_column => 'id', index_type => 'btree')",
    )
    .await;

    let batches = run_sql(
        &ctx,
        "SELECT index_type, index_field_name, scan_snapshot_id
         FROM paimon.default.`de_idx_snap$table_indexes`
         WHERE scan_snapshot_id = 1",
    )
    .await;
    let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 1);
    assert_eq!(
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "btree"
    );
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "id"
    );
    assert_eq!(
        batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1
    );
}

#[tokio::test]
async fn test_unknown_system_table_name_returns_not_found() {
    let (ctx, _catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$nonsense");
    let err = ctx
        .sql(&sql)
        .await
        .expect_err("unknown system table should not resolve");
    let msg = err.to_string();
    assert!(
        msg.contains("nonsense") || msg.to_lowercase().contains("not found"),
        "unexpected error for unknown system table: {msg}"
    );
}

#[tokio::test]
async fn test_schemas_system_table() {
    let (ctx, catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$schemas");
    let batches = run_sql(&ctx, &sql).await;

    assert!(!batches.is_empty(), "$schemas should return ≥1 batch");

    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("schema_id", DataType::Int64),
        ("fields", DataType::Utf8),
        ("partition_keys", DataType::Utf8),
        ("primary_keys", DataType::Utf8),
        ("options", DataType::Utf8),
        ("comment", DataType::Utf8),
        (
            "update_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }

    let identifier = Identifier::new("default".to_string(), FIXTURE_TABLE.to_string());
    let table = catalog
        .get_table(&identifier)
        .await
        .expect("fixture table should load");
    let all_schemas = table
        .schema_manager()
        .list_all()
        .await
        .expect("list_all should succeed");
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows,
        all_schemas.len(),
        "$schemas rows should match list_all() length"
    );

    let mut ids: Vec<i64> = Vec::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("schema_id is Int64");
        for i in 0..batch.num_rows() {
            ids.push(col.value(i));
        }
    }
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(ids, sorted, "schema_id column should be ascending");

    // The last row's JSON columns must round-trip to the current schema.
    let last_batch = batches.last().unwrap();
    let last_idx = last_batch.num_rows() - 1;
    let latest = table.schema();
    let json_columns: [(usize, &str, String); 4] = [
        (
            1,
            "fields",
            serde_json::to_string(latest.fields()).expect("serialize fields"),
        ),
        (
            2,
            "partition_keys",
            serde_json::to_string(latest.partition_keys()).expect("serialize partition_keys"),
        ),
        (
            3,
            "primary_keys",
            serde_json::to_string(latest.primary_keys()).expect("serialize primary_keys"),
        ),
        (
            4,
            "options",
            serde_json::to_string(latest.options()).expect("serialize options"),
        ),
    ];
    for (col_idx, col_name, expected) in &json_columns {
        let col = last_batch
            .column(*col_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap_or_else(|| panic!("column {col_name} is not Utf8"));
        // Parse both sides before comparing: `options` is a HashMap whose
        // JSON key order is non-deterministic across `HashMap` instances.
        let actual: serde_json::Value = serde_json::from_str(col.value(last_idx))
            .unwrap_or_else(|e| panic!("parse actual `{col_name}`: {e}"));
        let expected: serde_json::Value = serde_json::from_str(expected)
            .unwrap_or_else(|e| panic!("parse expected `{col_name}`: {e}"));
        assert_eq!(
            actual, expected,
            "latest-row `{col_name}` JSON should round-trip"
        );
    }
}

#[tokio::test]
async fn test_missing_base_table_for_system_table_errors() {
    let (ctx, _catalog, _tmp) = create_context().await;
    let sql = "SELECT * FROM paimon.default.does_not_exist$options";
    let err = ctx
        .sql(sql)
        .await
        .expect_err("missing base table should error");
    let msg = err.to_string();
    assert!(
        msg.contains("does_not_exist") && msg.contains("$options"),
        "expected error to mention both base table and system name, got: {msg}"
    );
}

#[tokio::test]
async fn test_statistics_system_table() {
    let (ctx, _, tmp) = create_context().await;
    let table = tmp.path().join("default.db").join(FIXTURE_TABLE);
    let path = table.join("snapshot/snapshot-2");
    let mut snapshot: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    snapshot["statistics"] = "stats-1".into();
    std::fs::write(path, serde_json::to_vec(&snapshot).unwrap()).unwrap();
    std::fs::create_dir_all(table.join("statistics")).unwrap();
    std::fs::write(
        table.join("statistics/stats-1"),
        r#"{"snapshotId":1,"schemaId":0,"mergedRecordCount":10,"mergedRecordSize":1000,"colStats":{}}"#,
    ).unwrap();

    let sql = format!(
        r#"SELECT colstat, "mergedRecordSize"
           FROM paimon.default.{FIXTURE_TABLE}$statistics
           WHERE snapshot_id = 1 AND "mergedRecordCount" > 5"#
    );
    let batches = run_sql(&ctx, &sql).await;
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(string_value(batches[0].column(0).as_ref(), 0), "{ }");
    assert_eq!(
        batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        1000
    );
}

#[tokio::test]
async fn test_snapshots_system_table() {
    let (ctx, catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$snapshots");
    let batches = run_sql(&ctx, &sql).await;

    assert!(!batches.is_empty(), "$snapshots should return ≥1 batch");

    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("snapshot_id", DataType::Int64),
        ("schema_id", DataType::Int64),
        ("commit_user", DataType::Utf8),
        ("commit_identifier", DataType::Int64),
        ("commit_kind", DataType::Utf8),
        (
            "commit_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
        ("base_manifest_list", DataType::Utf8),
        ("delta_manifest_list", DataType::Utf8),
        ("changelog_manifest_list", DataType::Utf8),
        ("total_record_count", DataType::Int64),
        ("delta_record_count", DataType::Int64),
        ("changelog_record_count", DataType::Int64),
        ("watermark", DataType::Int64),
        ("next_row_id", DataType::Int64),
        ("operation", DataType::Utf8),
        ("writer_version", DataType::Utf8),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }

    // Row count must match the snapshot directory listing.
    let identifier = Identifier::new("default".to_string(), FIXTURE_TABLE.to_string());
    let table = catalog
        .get_table(&identifier)
        .await
        .expect("fixture table should load");
    let sm =
        paimon::table::SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let all = sm.list_all().await.expect("list_all should succeed");
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        total_rows,
        all.len(),
        "$snapshots rows should match list_all() length"
    );

    // snapshot_id column must be ascending.
    let mut ids: Vec<i64> = Vec::new();
    for batch in &batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("snapshot_id is Int64");
        for i in 0..batch.num_rows() {
            ids.push(col.value(i));
        }
    }
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(ids, sorted, "snapshot_id should be ascending");

    // commit_kind column must contain a known variant.
    let last_batch = batches.last().unwrap();
    let kind_col = last_batch
        .column(4)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("commit_kind is Utf8");
    let kind = kind_col.value(last_batch.num_rows() - 1);
    assert!(
        ["APPEND", "COMPACT", "OVERWRITE", "ANALYZE"].contains(&kind),
        "unexpected commit_kind: {kind}"
    );
}

#[tokio::test]
async fn test_consumers_system_table() {
    let (ctx, _catalog, tmp) = create_context().await;
    let table = format!("paimon.default.{FIXTURE_TABLE}$consumers");

    let batches = run_sql(&ctx, &format!("SELECT * FROM {table}")).await;
    assert!(!batches.is_empty(), "$consumers should return a batch");
    let schema = batches[0].schema();
    assert_eq!(schema.field(0).name(), "consumer_id");
    assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    assert_eq!(schema.field(1).name(), "next_snapshot_id");
    assert_eq!(schema.field(1).data_type(), &DataType::Int64);
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );

    let consumer_dir = tmp
        .path()
        .join("default.db")
        .join(FIXTURE_TABLE)
        .join("consumer");
    std::fs::create_dir_all(&consumer_dir).unwrap();
    std::fs::write(consumer_dir.join("consumer-id2"), r#"{"nextSnapshot":6}"#).unwrap();
    std::fs::write(
        consumer_dir.join("consumer-id1"),
        r#"{"nextSnapshot":5,"ignored":"value"}"#,
    )
    .unwrap();
    std::fs::write(consumer_dir.join("not-a-consumer"), "not json").unwrap();

    let batches = run_sql(&ctx, &format!("SELECT * FROM {table} ORDER BY consumer_id")).await;
    let batch = &batches[0];
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("consumer_id is Utf8");
    let snapshots = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("next_snapshot_id is Int64");
    assert_eq!(ids.iter().flatten().collect::<Vec<_>>(), vec!["id1", "id2"]);
    assert_eq!(snapshots.values(), &[5, 6]);

    // A filtered point lookup must not read unrelated consumer files.
    std::fs::write(consumer_dir.join("consumer-bad"), "{").unwrap();
    let cases: [(&str, &[(&str, i64)]); 5] = [
        ("consumer_id = 'id1'", &[("id1", 5)]),
        ("consumer_id IN ('id2', 'missing')", &[("id2", 6)]),
        ("consumer_id = 'missing'", &[]),
        ("consumer_id = 'id1 '", &[]),
        ("consumer_id IN ('id1', 'id1 ')", &[("id1", 5)]),
    ];
    for (predicate, expected) in cases {
        let batches = run_sql(
            &ctx,
            &format!("SELECT consumer_id, next_snapshot_id FROM {table} WHERE {predicate}"),
        )
        .await;
        let mut actual = Vec::new();
        for batch in batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let snapshots = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for row in 0..batch.num_rows() {
                actual.push((ids.value(row).to_string(), snapshots.value(row)));
            }
        }
        assert_eq!(
            actual,
            expected
                .iter()
                .map(|(id, snapshot)| (id.to_string(), *snapshot))
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn test_branches_system_table_empty_when_no_branch_dir() {
    let (ctx, _catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$branches");
    let batches = run_sql(&ctx, &sql).await;

    // Schema must be present even with zero rows.
    assert!(!batches.is_empty(), "$branches should return ≥1 batch");
    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("branch_name", DataType::Utf8),
        (
            "create_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 0, "fixture has no branch dir, expected 0 rows");
}

#[tokio::test]
async fn test_branches_system_table_with_seeded_branches() {
    let (ctx, _catalog, tmp) = create_context().await;

    let table_dir = tmp.path().join("default.db").join(FIXTURE_TABLE);
    let branch_dir = table_dir.join("branch");
    std::fs::create_dir_all(&branch_dir).expect("create branch dir");
    std::fs::create_dir_all(branch_dir.join("branch-b1")).unwrap();
    std::fs::create_dir_all(branch_dir.join("branch-b2")).unwrap();

    let sql = format!("SELECT branch_name FROM paimon.default.{FIXTURE_TABLE}$branches");
    let batches = run_sql(&ctx, &sql).await;
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2, "expected two seeded branches");

    let mut names: Vec<String> = Vec::new();
    for batch in &batches {
        let names_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("branch_name is Utf8");
        for i in 0..batch.num_rows() {
            names.push(names_col.value(i).to_string());
        }
    }
    let mut sorted_names = names.clone();
    sorted_names.sort();
    assert_eq!(names, sorted_names, "branch_name should be ascending");
    assert_eq!(names, vec!["b1".to_string(), "b2".to_string()]);
}

#[tokio::test]
async fn test_tags_system_table_empty_when_no_tag_dir() {
    let (ctx, _catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$tags");
    let batches = run_sql(&ctx, &sql).await;

    // Schema must be present even with zero rows.
    assert!(!batches.is_empty(), "$tags should return ≥1 batch");
    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("tag_name", DataType::Utf8),
        ("snapshot_id", DataType::Int64),
        ("schema_id", DataType::Int64),
        (
            "commit_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
        ("record_count", DataType::Int64),
        (
            "create_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
        ("time_retained", DataType::Utf8),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 0, "fixture has no tag dir, expected 0 rows");
}

#[tokio::test]
async fn test_tags_system_table_with_seeded_tags() {
    let (ctx, catalog, tmp) = create_context().await;

    let identifier = Identifier::new("default".to_string(), FIXTURE_TABLE.to_string());
    let table = catalog.get_table(&identifier).await.unwrap();
    let sm =
        paimon::table::SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let earliest = sm.list_all().await.unwrap().into_iter().next().unwrap();

    let table_dir = tmp.path().join("default.db").join(FIXTURE_TABLE);
    let tag_dir = table_dir.join("tag");
    std::fs::create_dir_all(&tag_dir).expect("create tag dir");
    let src = table_dir
        .join("snapshot")
        .join(format!("snapshot-{}", earliest.id()));
    std::fs::copy(&src, tag_dir.join("tag-v1")).unwrap();
    std::fs::copy(&src, tag_dir.join("tag-v2")).unwrap();

    let sql = format!("SELECT tag_name, snapshot_id FROM paimon.default.{FIXTURE_TABLE}$tags");
    let batches = run_sql(&ctx, &sql).await;
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2, "expected two seeded tags");

    let mut names: Vec<String> = Vec::new();
    let mut snap_ids: Vec<i64> = Vec::new();
    for batch in &batches {
        let names_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("tag_name is Utf8");
        let snap_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("snapshot_id is Int64");
        for i in 0..batch.num_rows() {
            names.push(names_col.value(i).to_string());
            snap_ids.push(snap_col.value(i));
        }
    }
    let mut sorted_names = names.clone();
    sorted_names.sort();
    assert_eq!(names, sorted_names, "tag_name should be ascending");
    assert_eq!(names, vec!["v1".to_string(), "v2".to_string()]);
    assert_eq!(snap_ids, vec![earliest.id(), earliest.id()]);
}

/// A tag file written by Java carries `tagCreateTime` and `tagTimeRetained`
/// alongside the snapshot fields; both columns must surface those values instead
/// of NULL. The retention is rendered as ISO-8601, matching Java's
/// `Duration.toString()`.
#[tokio::test]
async fn test_tags_system_table_surfaces_create_time_and_retention() {
    let (ctx, catalog, tmp) = create_context().await;

    let identifier = Identifier::new("default".to_string(), FIXTURE_TABLE.to_string());
    let table = catalog.get_table(&identifier).await.unwrap();
    let sm =
        paimon::table::SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let earliest = sm.list_all().await.unwrap().into_iter().next().unwrap();

    let table_dir = tmp.path().join("default.db").join(FIXTURE_TABLE);
    let tag_dir = table_dir.join("tag");
    std::fs::create_dir_all(&tag_dir).expect("create tag dir");
    let src = table_dir
        .join("snapshot")
        .join(format!("snapshot-{}", earliest.id()));
    let snapshot_json = std::fs::read_to_string(&src).unwrap();

    // Jackson emits LocalDateTime as an array and Duration as decimal seconds.
    let mut with_meta: serde_json::Value = serde_json::from_str(&snapshot_json).unwrap();
    let map = with_meta.as_object_mut().unwrap();
    map.insert(
        "tagCreateTime".to_string(),
        serde_json::json!([2024, 1, 2, 3, 4, 5]),
    );
    map.insert("tagTimeRetained".to_string(), serde_json::json!(259_200.0));
    std::fs::write(
        tag_dir.join("tag-with-meta"),
        serde_json::to_string(&with_meta).unwrap(),
    )
    .unwrap();
    // A tag without the fields keeps both columns NULL.
    std::fs::copy(&src, tag_dir.join("tag-plain")).unwrap();

    let sql = format!(
        "SELECT tag_name, create_time, time_retained \
         FROM paimon.default.{FIXTURE_TABLE}$tags ORDER BY tag_name"
    );
    let batches = run_sql(&ctx, &sql).await;

    let mut rows: Vec<(String, Option<i64>, Option<String>)> = Vec::new();
    for batch in &batches {
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("tag_name is Utf8");
        let created = batch
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMillisecondArray>()
            .expect("create_time is Timestamp(ms)");
        let retained = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("time_retained is Utf8");
        for i in 0..batch.num_rows() {
            rows.push((
                names.value(i).to_string(),
                (!created.is_null(i)).then(|| created.value(i)),
                (!retained.is_null(i)).then(|| retained.value(i).to_string()),
            ));
        }
    }

    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, "plain");
    assert_eq!(rows[0].1, None, "a tag without the field stays NULL");
    assert_eq!(rows[0].2, None);
    assert_eq!(rows[1].0, "with-meta");
    // 2024-01-02T03:04:05 UTC
    assert_eq!(rows[1].1, Some(1_704_164_645_000));
    assert_eq!(rows[1].2.as_deref(), Some("PT72H"));
}

#[tokio::test]
async fn test_manifests_system_table() {
    let (ctx, catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$manifests");
    let batches = run_sql(&ctx, &sql).await;

    assert!(!batches.is_empty(), "$manifests should return ≥1 batch");
    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("file_name", DataType::Utf8),
        ("file_size", DataType::Int64),
        ("num_added_files", DataType::Int64),
        ("num_deleted_files", DataType::Int64),
        ("schema_id", DataType::Int64),
        ("min_partition_stats", DataType::Utf8),
        ("max_partition_stats", DataType::Utf8),
        ("min_row_id", DataType::Int64),
        ("max_row_id", DataType::Int64),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }

    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert!(total_rows > 0, "fixture should have at least one manifest");

    for batch in &batches {
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("file_name is Utf8");
        let sizes = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("file_size is Int64");
        for i in 0..batch.num_rows() {
            assert!(!names.value(i).is_empty(), "file_name must be non-empty");
            assert!(sizes.value(i) >= 0, "file_size must be non-negative");
        }
    }

    let identifier = Identifier::new("default".to_string(), FIXTURE_TABLE.to_string());
    let table = catalog.get_table(&identifier).await.unwrap();
    let sm =
        paimon::table::SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let latest = sm
        .get_latest_snapshot()
        .await
        .unwrap()
        .expect("fixture has snapshots");
    let mut expected = paimon::spec::ManifestList::read(
        table.file_io(),
        &sm.manifest_path(latest.base_manifest_list()),
    )
    .await
    .unwrap()
    .len();
    expected += paimon::spec::ManifestList::read(
        table.file_io(),
        &sm.manifest_path(latest.delta_manifest_list()),
    )
    .await
    .unwrap()
    .len();
    if let Some(changelog) = latest.changelog_manifest_list() {
        expected += paimon::spec::ManifestList::read(table.file_io(), &sm.manifest_path(changelog))
            .await
            .unwrap()
            .len();
    }
    assert_eq!(
        total_rows, expected,
        "$manifests rows should match base + delta + changelog manifest entries of the latest snapshot"
    );
}

#[tokio::test]
async fn test_manifests_system_table_partition_stats() {
    let (_tmp, sql_context) = common::setup_sql_context().await;
    common::exec(
        &sql_context,
        "CREATE TABLE paimon.test_db.manifest_stats (id INT, pt INT) PARTITIONED BY (pt)",
    )
    .await;
    common::exec(
        &sql_context,
        "INSERT INTO paimon.test_db.manifest_stats VALUES (1, 1), (2, 2)",
    )
    .await;

    let batches = sql_context
        .sql(
            "SELECT min_partition_stats, max_partition_stats \
             FROM paimon.test_db.manifest_stats$manifests",
        )
        .await
        .expect("$manifests query should plan")
        .collect()
        .await
        .expect("$manifests query should execute");

    let mut stats = Vec::new();
    for batch in &batches {
        let mins = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("min_partition_stats is Utf8");
        let maxs = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("max_partition_stats is Utf8");
        for row in 0..batch.num_rows() {
            stats.push((
                (!mins.is_null(row)).then(|| mins.value(row).to_string()),
                (!maxs.is_null(row)).then(|| maxs.value(row).to_string()),
            ));
        }
    }
    stats.sort();

    assert!(
        !stats.is_empty(),
        "$manifests should return partition stats"
    );

    let min_partition = stats
        .iter()
        .filter_map(|(min, _)| min.as_deref())
        .map(single_int_partition_stat)
        .min();
    let max_partition = stats
        .iter()
        .filter_map(|(_, max)| max.as_deref())
        .map(single_int_partition_stat)
        .max();

    assert_eq!(min_partition, Some(1));
    assert_eq!(max_partition, Some(2));
}

#[tokio::test]
async fn test_files_system_table() {
    let (ctx, catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$files");
    let batches = run_sql(&ctx, &sql).await;

    assert!(
        !batches.is_empty(),
        "$files should return at least one batch"
    );
    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("partition", DataType::Utf8),
        ("bucket", DataType::Int32),
        ("file_path", DataType::Utf8),
        ("file_format", DataType::Utf8),
        ("schema_id", DataType::Int64),
        ("level", DataType::Int32),
        ("record_count", DataType::Int64),
        ("file_size_in_bytes", DataType::Int64),
        ("min_key", DataType::Utf8),
        ("max_key", DataType::Utf8),
        ("null_value_counts", DataType::Utf8),
        ("min_value_stats", DataType::Utf8),
        ("max_value_stats", DataType::Utf8),
        ("min_sequence_number", DataType::Int64),
        ("max_sequence_number", DataType::Int64),
        (
            "creation_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
        ("deleteRowCount", DataType::Int64),
        ("file_source", DataType::Utf8),
        ("first_row_id", DataType::Int64),
        (
            "write_cols",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        ),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }

    let identifier = Identifier::new("default".to_string(), FIXTURE_TABLE.to_string());
    let table = catalog.get_table(&identifier).await.unwrap();
    let plan = table
        .new_read_builder()
        .new_scan()
        .with_scan_all_files()
        .plan()
        .await
        .unwrap();
    let expected_rows: usize = plan
        .splits()
        .iter()
        .map(|split| split.data_files().len())
        .sum();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, expected_rows);
    assert!(total_rows > 0, "fixture should contain data files");

    for batch in &batches {
        let paths = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("file_path is Utf8");
        let formats = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("file_format is Utf8");
        let null_counts = batch
            .column(10)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("null_value_counts is Utf8");
        for i in 0..batch.num_rows() {
            assert!(!paths.value(i).is_empty(), "file_path must be non-empty");
            assert!(
                !formats.value(i).is_empty(),
                "file_format must be non-empty"
            );
            assert!(
                null_counts.value(i).starts_with('{') && null_counts.value(i).ends_with('}'),
                "null_value_counts should be Java-map-like"
            );
        }
    }
}

fn single_int_partition_stat(value: &str) -> i32 {
    value
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .expect("partition stats should use row cast braces")
        .parse()
        .expect("partition stats should contain one int partition value")
}

#[tokio::test]
async fn test_partition_timestamps_match_local_file_creation_times() {
    let (ctx, catalog, _tmp) = create_context().await;
    let table = catalog
        .get_table(&Identifier::new("default", FIXTURE_TABLE))
        .await
        .unwrap();
    let core = table
        .new_system_read("partitions")
        .unwrap()
        .read()
        .await
        .unwrap();
    let sql = format!("SELECT last_update_time FROM paimon.default.{FIXTURE_TABLE}$partitions");
    let batches = run_sql(&ctx, &sql).await;
    let actual = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap()
                .iter()
        })
        .collect::<Vec<_>>();
    let expected = core
        .column_by_name("last_update_time")
        .unwrap()
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
        .unwrap()
        .iter()
        .collect::<Vec<_>>();
    assert!(!expected.is_empty());
    assert_eq!(actual, expected);
    let files = run_sql(
        &ctx,
        &format!("SELECT creation_time FROM paimon.default.{FIXTURE_TABLE}$files"),
    )
    .await;
    let last_file = files
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .unwrap()
                .iter()
                .flatten()
        })
        .max()
        .unwrap();
    assert_eq!(actual, vec![Some(last_file)]);
}

#[tokio::test]
async fn test_partitions_system_table() {
    let (ctx, _catalog, _tmp) = create_context().await;
    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$partitions");
    let batches = run_sql(&ctx, &sql).await;

    assert!(!batches.is_empty(), "$partitions should return ≥1 batch");

    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("partition", DataType::Utf8),
        ("record_count", DataType::Int64),
        ("file_size_in_bytes", DataType::Int64),
        ("file_count", DataType::Int64),
        (
            "last_update_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
        (
            "created_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
        ("created_by", DataType::Utf8),
        ("updated_by", DataType::Utf8),
        ("options", DataType::Utf8),
        ("total_buckets", DataType::Int32),
        ("done", DataType::Boolean),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }

    let mut partition_strings: Vec<Option<String>> = Vec::new();
    let mut record_counts: Vec<i64> = Vec::new();
    let mut file_counts: Vec<i64> = Vec::new();
    let mut file_sizes: Vec<i64> = Vec::new();
    for batch in &batches {
        let parts = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("partition is Utf8");
        let rc = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("record_count is Int64");
        let sz = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("file_size_in_bytes is Int64");
        let fc = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("file_count is Int64");
        for i in 0..batch.num_rows() {
            partition_strings.push(if parts.is_null(i) {
                None
            } else {
                Some(parts.value(i).to_string())
            });
            record_counts.push(rc.value(i));
            file_sizes.push(sz.value(i));
            file_counts.push(fc.value(i));
        }
    }

    for fc in &file_counts {
        assert!(*fc >= 1, "file_count must be ≥ 1 per partition");
    }
    for sz in &file_sizes {
        assert!(*sz >= 0, "file_size_in_bytes must be non-negative");
    }
    for rc in &record_counts {
        assert!(*rc >= 0, "record_count must be non-negative");
    }

    let mut sorted = partition_strings.clone();
    sorted.sort();
    assert_eq!(
        partition_strings, sorted,
        "rows should be sorted by partition string"
    );

    // Cols 5-8 stay null with FileSystemCatalog (no metastore audit metadata).
    for batch in &batches {
        for col_idx in 5..=8 {
            for i in 0..batch.num_rows() {
                assert!(
                    batch.column(col_idx).is_null(i),
                    "column {col_idx} row {i} should be null"
                );
            }
        }
    }
    // total_buckets defaults to 0 and done to false on FileSystemCatalog.
    for batch in &batches {
        let tb = batch
            .column(9)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("total_buckets is Int32");
        let done = batch
            .column(10)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("done is Boolean");
        for i in 0..batch.num_rows() {
            assert_eq!(tb.value(i), 0, "total_buckets default for FS catalog");
            assert!(!done.value(i), "done default for FS catalog");
        }
    }
}

#[tokio::test]
async fn test_aggregation_fields_system_table() {
    let (ctx, _catalog, _tmp) = create_context().await;
    run_sql(
        &ctx,
        "CREATE TABLE paimon.default.agg_fields (
            id INT NOT NULL,
            total BIGINT,
            PRIMARY KEY (id)
        ) WITH (
            'bucket' = '1',
            'merge-engine' = 'aggregation',
            'fields.total.aggregate-function' = 'sum'
        )",
    )
    .await;

    let batches = run_sql(
        &ctx,
        "SELECT * FROM paimon.default.agg_fields$aggregation_fields",
    )
    .await;
    assert!(
        !batches.is_empty(),
        "$aggregation_fields should return ≥1 batch"
    );

    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("field_name", DataType::Utf8),
        ("field_type", DataType::Utf8),
        ("function", DataType::Utf8),
        ("function_options", DataType::Utf8),
        ("comment", DataType::Utf8),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }
    // MARKER_AGG_FIELDS
    let mut rows: std::collections::BTreeMap<String, (String, String, String)> =
        std::collections::BTreeMap::new();
    for batch in &batches {
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let types = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let functions = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let function_options = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            rows.insert(
                names.value(i).to_string(),
                (
                    types.value(i).to_string(),
                    functions.value(i).to_string(),
                    function_options.value(i).to_string(),
                ),
            );
        }
    }

    let total = rows.get("total").expect("total field must appear");
    assert!(!total.0.is_empty(), "field_type must be rendered");
    assert_eq!(total.1, "[sum]", "configured aggregate function");
    assert_eq!(
        total.2, "[fields.total.aggregate-function]",
        "the option key that set the function"
    );

    let id = rows.get("id").expect("id field must appear");
    assert!(!id.0.is_empty(), "field_type must be rendered");
    assert_eq!(
        id.1, "[]",
        "a field with no fields.* option has no function"
    );
    assert_eq!(
        id.2, "[]",
        "a field with no fields.* option has no option key"
    );

    let filtered = run_sql(
        &ctx,
        "SELECT \"function\" FROM paimon.default.agg_fields$aggregation_fields WHERE field_name = 'total'",
    )
    .await;
    assert_eq!(filtered.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(string_value(filtered[0].column(0).as_ref(), 0), "[sum]");
}

#[tokio::test]
async fn test_buckets_system_table() {
    let (ctx, _catalog, _tmp) = create_context().await;

    // Ground truth: aggregate the tested $files table by (partition, bucket).
    // $buckets must reproduce it exactly (same partition rendering, same per-file values).
    let files = run_sql(
        &ctx,
        &format!(
            "SELECT partition, bucket, record_count, file_size_in_bytes \
             FROM paimon.default.{FIXTURE_TABLE}$files"
        ),
    )
    .await;
    let mut expected: std::collections::BTreeMap<(String, i32), (i64, i64, i64)> =
        std::collections::BTreeMap::new();
    for batch in &files {
        let parts = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let buckets = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let rc = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sz = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let e = expected
                .entry((parts.value(i).to_string(), buckets.value(i)))
                .or_default();
            e.0 += rc.value(i);
            e.1 += sz.value(i);
            e.2 += 1;
        }
    }
    assert!(!expected.is_empty(), "fixture should contain data files");

    let sql = format!("SELECT * FROM paimon.default.{FIXTURE_TABLE}$buckets");
    let batches = run_sql(&ctx, &sql).await;
    assert!(!batches.is_empty(), "$buckets should return ≥1 batch");

    let arrow_schema = batches[0].schema();
    let expected_columns = [
        ("partition", DataType::Utf8),
        ("bucket", DataType::Int32),
        ("record_count", DataType::Int64),
        ("file_size_in_bytes", DataType::Int64),
        ("file_count", DataType::Int64),
        (
            "last_update_time",
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
    ];
    for (i, (name, dtype)) in expected_columns.iter().enumerate() {
        let field = arrow_schema.field(i);
        assert_eq!(field.name(), name, "column {i} name");
        assert_eq!(field.data_type(), dtype, "column {i} type");
    }

    let mut actual: std::collections::BTreeMap<(String, i32), (i64, i64, i64)> =
        std::collections::BTreeMap::new();
    for batch in &batches {
        let parts = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let buckets = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let rc = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let sz = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let fc = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let prev = actual.insert(
                (parts.value(i).to_string(), buckets.value(i)),
                (rc.value(i), sz.value(i), fc.value(i)),
            );
            assert!(
                prev.is_none(),
                "$buckets must emit one row per (partition, bucket)"
            );
        }
    }

    assert_eq!(
        actual, expected,
        "$buckets must aggregate $files by (partition, bucket)"
    );
}

#[tokio::test]
async fn test_file_key_ranges_matches_file_metadata() {
    use futures::TryStreamExt;
    let (ctx, catalog, _tmp) = create_context().await;
    let table = catalog
        .get_table(&Identifier::new("default", FIXTURE_TABLE))
        .await
        .unwrap();
    let expected = run_sql(&ctx, &format!("SELECT partition, bucket, file_path, file_format, schema_id, level, record_count, file_size_in_bytes, min_key, max_key, first_row_id FROM paimon.default.{FIXTURE_TABLE}$files")).await;
    let actual: Vec<_> = read_metadata(table.clone(), "file_key_ranges")
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(actual[0].num_columns(), 11);
    assert!(actual[0].num_rows() > 0);
    let projected = run_sql(&ctx, &format!("SELECT file_path FROM paimon.default.{FIXTURE_TABLE}$file_key_ranges WHERE record_count > 0 LIMIT 1")).await;
    assert_eq!(projected[0].num_rows(), 1);
    assert_eq!(projected[0].num_columns(), 1);
    let empty = table
        .new_system_read("file_key_ranges")
        .unwrap()
        .with_snapshot(None)
        .read()
        .await
        .unwrap();
    assert_eq!(empty.num_rows(), 0);
}

#[tokio::test]
async fn test_resolved_system_table_reader_preserves_guards_and_schema() {
    use futures::TryStreamExt;
    let (_ctx, catalog, _tmp) = create_context().await;
    let table = catalog
        .get_table(&Identifier::new("default", FIXTURE_TABLE))
        .await
        .unwrap();
    for name in [
        "snapshots",
        "schemas",
        "options",
        "manifests",
        "files",
        "buckets",
        "tags",
        "branches",
        "consumers",
        "file_key_ranges",
        "table_indexes",
        "partitions",
    ] {
        let stream = read_metadata(table.clone(), name).await.unwrap();
        let schema = table.new_system_read(name).unwrap().schema();
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        assert!(!schema.fields().is_empty(), "{name}");
        assert!(
            batches.iter().all(|batch| batch.schema() == schema),
            "{name}"
        );
    }
    let error = match read_metadata(table.clone(), "unknown").await {
        Ok(_) => panic!("Unknown system table must be rejected"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains("requires a catalog or is unknown"));
    let denied = table.copy_with_options(std::collections::HashMap::from([(
        "query-auth.enabled".to_string(),
        "true".to_string(),
    )]));
    let error = match read_metadata(denied, "options").await {
        Ok(_) => panic!("Authorization must be checked before reading metadata"),
        Err(error) => error.to_string(),
    };
    assert!(error.contains("query-auth.enabled"));
}

#[tokio::test]
async fn test_options_ignore_resolved_dynamic_overrides() {
    use futures::TryStreamExt;
    let (_ctx, catalog, _tmp) = create_context().await;
    let table = catalog
        .get_table(&Identifier::new("default", FIXTURE_TABLE))
        .await
        .unwrap();
    let copy = table.copy_with_options(std::collections::HashMap::from([
        ("file.format".to_string(), "csv".to_string()),
        ("metadata.runtime-only".to_string(), "private".to_string()),
    ]));
    let batches: Vec<_> = read_metadata(copy, "options")
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let rows: std::collections::HashMap<_, _> = batches
        .iter()
        .flat_map(|batch| {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let values = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..batch.num_rows())
                .map(|index| {
                    (
                        keys.value(index).to_string(),
                        values.value(index).to_string(),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(&rows, table.schema().options());
    assert!(!rows.contains_key("metadata.runtime-only"));
}

#[tokio::test]
async fn test_core_system_read_filters_before_projection() {
    use paimon::spec::{Datum, Predicate, PredicateOperator};
    let (_ctx, catalog, _tmp) = create_context().await;
    let table = catalog
        .get_table(&Identifier::new("default", FIXTURE_TABLE))
        .await
        .unwrap();
    let mut read = table.new_system_read("snapshots").unwrap();
    let field = read.read_type()[0].clone();
    read.with_projection(&["commit_user"]).unwrap();
    read.with_filter(Predicate::Leaf {
        column: field.name().to_string(),
        index: 0,
        data_type: field.data_type().clone(),
        op: PredicateOperator::Gt,
        literals: vec![Datum::Long(0)],
    })
    .unwrap();
    read.with_limit(1);
    let rows = read.read().await.unwrap();
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(rows.schema().fields().len(), 1);
    assert_eq!(rows.schema().field(0).name(), "commit_user");
    read.with_limit(0);
    let rows = read.read().await.unwrap();
    assert_eq!(rows.num_rows(), 0);
    assert_eq!(rows.schema(), read.schema());
}

#[tokio::test]
async fn test_table_indexes_projection_and_predicate_pushdown_sql() {
    use datafusion::arrow::array::StructArray;
    use paimon::spec::{
        CommitKind, DeletionVectorMeta, FileKind, GlobalIndexMeta, IndexFileMeta, IndexManifest,
        IndexManifestEntry, Snapshot,
    };

    let (ctx, catalog, _tmp) = create_context().await;
    run_sql(
        &ctx,
        "CREATE TABLE paimon.default.idx_pushdown (pt INT, id INT, vec STRING) PARTITIONED BY (pt)",
    )
    .await;

    let table = catalog
        .get_table(&Identifier::new("default", "idx_pushdown"))
        .await
        .unwrap();
    let file_io = table.file_io();
    let location = table.location();

    let partition_bytes = |pt: i32| {
        let mut bytes = Vec::with_capacity(20);
        bytes.extend_from_slice(&1_i32.to_be_bytes()); // arity = 1
        bytes.extend_from_slice(&[0_u8; 8]); // null-bits header
        bytes.extend_from_slice(&pt.to_le_bytes()); // field 0 (int)
        bytes.extend_from_slice(&[0_u8; 4]); // 8-byte slot padding
        bytes
    };

    let dv_pt1 = IndexManifestEntry {
        version: 1,
        kind: FileKind::Add,
        partition: partition_bytes(1),
        bucket: 0,
        index_file: IndexFileMeta {
            index_type: "DELETION_VECTORS".into(),
            file_name: "dv-pt1.idx".into(),
            file_size: 120,
            row_count: 2,
            deletion_vectors_ranges: Some(
                [
                    (
                        "data-pt1-0.parquet".to_string(),
                        DeletionVectorMeta {
                            offset: 1,
                            length: 26,
                            cardinality: Some(3),
                        },
                    ),
                    (
                        "data-pt1-1.parquet".to_string(),
                        DeletionVectorMeta {
                            offset: 31,
                            length: 18,
                            cardinality: None,
                        },
                    ),
                ]
                .into_iter()
                .collect(),
            ),
            external_path: None,
            global_index_meta: None,
        },
    };
    let dv_pt2 = IndexManifestEntry {
        version: 1,
        kind: FileKind::Add,
        partition: partition_bytes(2),
        bucket: 1,
        index_file: IndexFileMeta {
            index_type: "DELETION_VECTORS".into(),
            file_name: "dv-pt2.idx".into(),
            file_size: 80,
            row_count: 1,
            deletion_vectors_ranges: Some(
                [(
                    "data-pt2-0.parquet".to_string(),
                    DeletionVectorMeta {
                        offset: 4,
                        length: 16,
                        cardinality: Some(7),
                    },
                )]
                .into_iter()
                .collect(),
            ),
            external_path: None,
            global_index_meta: None,
        },
    };
    let deleted_dv = IndexManifestEntry {
        version: 1,
        kind: FileKind::Delete,
        partition: partition_bytes(1),
        bucket: 0,
        index_file: IndexFileMeta {
            index_type: "DELETION_VECTORS".into(),
            file_name: "dv-deleted.idx".into(),
            file_size: 40,
            row_count: 1,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: None,
        },
    };
    let btree_pt1 = IndexManifestEntry {
        version: 1,
        kind: FileKind::Add,
        partition: partition_bytes(1),
        bucket: 0,
        index_file: IndexFileMeta {
            index_type: "btree".into(),
            file_name: "btree-0.idx".into(),
            file_size: 512,
            row_count: 100,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: 99,
                index_field_id: 1,
                extra_field_ids: None,
                index_meta: None,
                source_meta: None,
            }),
        },
    };
    let ivf_pt2 = IndexManifestEntry {
        version: 1,
        kind: FileKind::Add,
        partition: partition_bytes(2),
        bucket: 0,
        index_file: IndexFileMeta {
            index_type: "ivf-pq".into(),
            file_name: "ivf-0.idx".into(),
            file_size: 2048,
            row_count: 150,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 100,
                row_range_end: 249,
                index_field_id: 2,
                extra_field_ids: None,
                index_meta: None,
                source_meta: None,
            }),
        },
    };

    IndexManifest::write(
        file_io,
        &format!("{location}/manifest/index-manifest-snap1"),
        &[dv_pt1.clone(), btree_pt1.clone()],
    )
    .await
    .unwrap();
    IndexManifest::write(
        file_io,
        &format!("{location}/manifest/index-manifest-snap2"),
        &[
            deleted_dv,
            dv_pt1.clone(),
            dv_pt2.clone(),
            btree_pt1.clone(),
            ivf_pt2.clone(),
        ],
    )
    .await
    .unwrap();

    for (snap_id, index_manifest) in [(1_i64, "index-manifest-snap1"), (2, "index-manifest-snap2")]
    {
        let snapshot = Snapshot::builder()
            .version(3)
            .id(snap_id)
            .schema_id(0)
            .base_manifest_list(format!("manifest-list-base-{snap_id}"))
            .delta_manifest_list(format!("manifest-list-delta-{snap_id}"))
            .index_manifest(Some(index_manifest.to_string()))
            .commit_user("test".to_string())
            .commit_identifier(snap_id)
            .commit_kind(CommitKind::APPEND)
            .time_millis((snap_id * 1000) as u64)
            .build();
        let bytes = serde_json::to_vec(&snapshot).unwrap();
        file_io
            .new_output(&format!("{location}/snapshot/snapshot-{snap_id}"))
            .unwrap()
            .write(bytes.into())
            .await
            .unwrap();
    }
    file_io
        .new_output(&format!("{location}/snapshot/LATEST"))
        .unwrap()
        .write(b"2".as_slice().into())
        .await
        .unwrap();

    // 1. Inspection-style aggregation with IN filter and no dv_ranges projection.
    let batches = run_sql(
        &ctx,
        "SELECT partition, index_type, index_field_name, SUM(row_count) AS total_rows, COUNT(*) AS cnt \
         FROM paimon.default.idx_pushdown$table_indexes \
         WHERE index_type IN ('btree', 'ivf-pq') \
         GROUP BY partition, index_type, index_field_name \
         ORDER BY index_type",
    )
    .await;
    let mut agg_rows = Vec::new();
    for batch in &batches {
        let partitions = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let types = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let field_names = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let total_rows = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let cnts = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..batch.num_rows() {
            agg_rows.push((
                partitions.value(i).to_string(),
                types.value(i).to_string(),
                field_names.value(i).to_string(),
                total_rows.value(i),
                cnts.value(i),
            ));
        }
    }
    assert_eq!(
        agg_rows,
        vec![
            (
                "{1}".to_string(),
                "btree".to_string(),
                "id".to_string(),
                100,
                1
            ),
            (
                "{2}".to_string(),
                "ivf-pq".to_string(),
                "vec".to_string(),
                150,
                1
            ),
        ]
    );

    // 2. Console-style pagination with VERSION AS OF, index_field_id IS NOT NULL, and window count.
    let page = run_sql(
        &ctx,
        "SELECT partition, bucket, index_field_id, index_type, row_range_start, row_range_end, \
                file_name, file_size, COUNT(*) OVER() AS result_row_count \
         FROM paimon.default.idx_pushdown$table_indexes VERSION AS OF 2 \
         WHERE index_field_id IS NOT NULL \
         ORDER BY file_name \
         LIMIT 1 OFFSET 0",
    )
    .await;
    let page_rows: usize = page.iter().map(|b| b.num_rows()).sum();
    assert_eq!(page_rows, 1);
    let b = &page[0];
    assert_eq!(
        b.column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "{1}"
    );
    assert_eq!(
        b.column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        1
    );
    assert_eq!(
        b.column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "btree"
    );
    assert_eq!(
        b.column(6)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "btree-0.idx"
    );
    assert_eq!(
        b.column(8)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );

    let snap1 = run_sql(
        &ctx,
        "SELECT file_name FROM paimon.default.idx_pushdown$table_indexes VERSION AS OF 1 \
         WHERE index_field_id IS NOT NULL",
    )
    .await;
    let snap1_files: Vec<String> = snap1
        .iter()
        .flat_map(|batch| {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..batch.num_rows())
                .map(|i| col.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(snap1_files, vec!["btree-0.idx"]);

    // 3. SELECT * filtered to DELETION_VECTORS verifies both location-filtered in-place
    // decoding (FilterByLocation) and non-location bookmark-rewound decoding (Read).
    let expected_dv_summary = vec![
        (
            "dv-pt1.idx".to_string(),
            vec![
                ("data-pt1-0.parquet".to_string(), 1, 26, Some(3)),
                ("data-pt1-1.parquet".to_string(), 31, 18, None),
            ],
        ),
        (
            "dv-pt2.idx".to_string(),
            vec![("data-pt2-0.parquet".to_string(), 4, 16, Some(7))],
        ),
    ];
    for sql in [
        "SELECT * FROM paimon.default.idx_pushdown$table_indexes \
         WHERE index_type = 'DELETION_VECTORS' ORDER BY file_name",
        "SELECT * FROM paimon.default.idx_pushdown$table_indexes \
         WHERE index_field_id IS NULL ORDER BY file_name",
    ] {
        let dv_only = run_sql(&ctx, sql).await;
        let mut dv_summary = Vec::new();
        for batch in &dv_only {
            let names = batch
                .column(3)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let dv_ranges = batch
                .column(6)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                assert!(!dv_ranges.is_null(i));
                let items = dv_ranges.value(i);
                let structs = items.as_any().downcast_ref::<StructArray>().unwrap();
                let f0 = structs
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let f1 = structs
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let f2 = structs
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let card = structs
                    .column(3)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let entries: Vec<_> = (0..structs.len())
                    .map(|j| {
                        (
                            f0.value(j).to_string(),
                            f1.value(j),
                            f2.value(j),
                            (!card.is_null(j)).then(|| card.value(j)),
                        )
                    })
                    .collect();
                dv_summary.push((names.value(i).to_string(), entries));
            }
        }
        assert_eq!(dv_summary, expected_dv_summary, "sql: {sql}");
    }

    // 4. COUNT(*) empty projection (unfiltered and filtered).
    let count_all = run_sql(
        &ctx,
        "SELECT COUNT(*) FROM paimon.default.idx_pushdown$table_indexes",
    )
    .await;
    assert_eq!(
        count_all[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        4
    );
    let count_global = run_sql(
        &ctx,
        "SELECT COUNT(*) FROM paimon.default.idx_pushdown$table_indexes WHERE index_field_id IS NOT NULL",
    )
    .await;
    assert_eq!(
        count_global[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        2
    );

    // 5. Four-valued negation, OR/AND with deferred `partition`, and `index_field_name` filter.
    let collect_file_names = |batches: Vec<RecordBatch>| -> Vec<String> {
        batches
            .iter()
            .flat_map(|batch| {
                let col = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..batch.num_rows())
                    .map(|i| col.value(i).to_string())
                    .collect::<Vec<_>>()
            })
            .collect()
    };

    assert_eq!(
        collect_file_names(
            run_sql(
                &ctx,
                "SELECT file_name FROM paimon.default.idx_pushdown$table_indexes \
                 WHERE NOT (index_field_id = 1 AND index_type = 'btree') \
                 ORDER BY file_name",
            )
            .await
        ),
        vec!["dv-pt1.idx", "dv-pt2.idx", "ivf-0.idx"]
    );
    assert_eq!(
        collect_file_names(
            run_sql(
                &ctx,
                "SELECT file_name FROM paimon.default.idx_pushdown$table_indexes \
                 WHERE NOT (index_field_id = 1 AND index_type = 'DELETION_VECTORS') \
                 ORDER BY file_name",
            )
            .await
        ),
        vec!["btree-0.idx", "ivf-0.idx"]
    );
    assert_eq!(
        collect_file_names(
            run_sql(
                &ctx,
                "SELECT file_name FROM paimon.default.idx_pushdown$table_indexes \
                 WHERE index_type = 'btree' OR partition = '{2}' \
                 ORDER BY file_name",
            )
            .await
        ),
        vec!["btree-0.idx", "dv-pt2.idx", "ivf-0.idx"]
    );
    assert_eq!(
        collect_file_names(
            run_sql(
                &ctx,
                "SELECT file_name FROM paimon.default.idx_pushdown$table_indexes \
                 WHERE index_field_id IS NOT NULL AND partition = '{2}' \
                 ORDER BY file_name",
            )
            .await
        ),
        vec!["ivf-0.idx"]
    );
    assert_eq!(
        collect_file_names(
            run_sql(
                &ctx,
                "SELECT file_name FROM paimon.default.idx_pushdown$table_indexes \
                 WHERE index_field_name = 'vec' \
                 ORDER BY file_name",
            )
            .await
        ),
        vec!["ivf-0.idx"]
    );
}
