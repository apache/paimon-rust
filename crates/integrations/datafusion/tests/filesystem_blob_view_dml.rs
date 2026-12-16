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

//! DataFusion regressions for mutations of primary-key BLOB views and filtering of referenced nulls.

mod common;
use arrow_array::{Array, LargeBinaryArray};
use common::{collect_id_name, dml_count, exec, setup_sql_context};
use paimon::spec::BlobViewStruct;
use paimon_datafusion::SQLContext;

async fn setup(pk: bool) -> (tempfile::TempDir, SQLContext) {
    let (root, ctx) = setup_sql_context().await;
    exec(
        &ctx,
        "CREATE TABLE paimon.test_db.src (id INT, name STRING, picture BLOB)
                WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true')",
    )
    .await;
    exec(
        &ctx,
        "INSERT INTO paimon.test_db.src (id, name, picture)
                VALUES (1, 'Alice', X'616C696365'), (2, 'Bob', NULL)",
    )
    .await;
    if pk {
        exec(
            &ctx,
            "CREATE TABLE paimon.test_db.v (id INT, name STRING, picture BLOB, PRIMARY KEY(id))
             WITH ('bucket' = '1', 'primary-key.nullable' = 'true', 'blob-view-field' = 'picture')",
        )
        .await;
    } else {
        exec(
            &ctx,
            "CREATE TABLE paimon.test_db.v (id INT, name STRING, picture BLOB)
                    WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true',
                          'blob-view-field' = 'picture')",
        )
        .await;
    }
    exec(
        &ctx,
        r#"INSERT INTO paimon.test_db.v (id, name, picture)
                  SELECT id, name, sys.blob_view('test_db.src', 'picture', "_ROW_ID")
                  FROM paimon.test_db.src"#,
    )
    .await;
    (root, ctx)
}

async fn assert_reference(ctx: &SQLContext, id: i32) {
    exec(ctx, "SET 'paimon.blob-view.resolve.enabled' = 'false'").await;
    let batches = ctx
        .sql(&format!(
            "SELECT picture FROM paimon.test_db.v WHERE id={id}"
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let pictures = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    assert!(!pictures.is_null(0), "lost reference {batches:?}");
    let reference = BlobViewStruct::deserialize(pictures.value(0)).unwrap();
    assert_eq!(reference.identifier().full_name(), "test_db.src");
    assert_eq!(reference.field_id(), 2);
    assert_eq!(reference.row_id(), i64::from(id) - 1);
    exec(ctx, "RESET 'paimon.blob-view.resolve.enabled'").await;
}

#[tokio::test]
async fn primary_key_update_preserves_unassigned_view_column() {
    let (_root, ctx) = setup(true).await;
    assert_eq!(
        dml_count(&ctx, "UPDATE paimon.test_db.v SET name='other' WHERE id=1").await,
        1
    );
    assert_reference(&ctx, 1).await;
}

#[tokio::test]
async fn primary_key_delete_accepts_a_row_with_a_view() {
    let (_root, ctx) = setup(true).await;
    exec(&ctx, "DELETE FROM paimon.test_db.v WHERE id=1").await;
    assert_eq!(
        common::row_count(&ctx, "SELECT id FROM paimon.test_db.v WHERE id=1").await,
        0
    );
}

#[tokio::test]
async fn primary_key_update_preserves_reference_to_null() {
    let (_root, ctx) = setup(true).await;
    assert_reference(&ctx, 2).await;
    assert_eq!(
        dml_count(&ctx, "UPDATE paimon.test_db.v SET name='other' WHERE id=2").await,
        1
    );
    assert_reference(&ctx, 2).await;
}

#[tokio::test]
async fn explicit_assignment_replaces_the_reference() {
    let (_root, ctx) = setup(true).await;
    let update = "UPDATE paimon.test_db.v SET picture = NULL WHERE picture IS NOT NULL";
    assert_eq!(dml_count(&ctx, update).await, 1);
    assert_reference(&ctx, 2).await;
    exec(&ctx, "SET 'paimon.blob-view.resolve.enabled' = 'false'").await;
    let rows = collect_id_name(
        &ctx,
        "SELECT id, name FROM paimon.test_db.v WHERE picture IS NULL",
    )
    .await;
    assert_eq!(rows, vec![(1, "Alice".to_string())]);
}

#[tokio::test]
async fn mutation_expressions_read_logical_values_and_preserve_references() {
    let (_root, ctx) = setup(true).await;
    exec(
        &ctx,
        "UPDATE paimon.test_db.v
               SET name = CASE WHEN picture IS NULL THEN 'empty' ELSE 'present' END",
    )
    .await;
    assert_eq!(
        collect_id_name(&ctx, "SELECT id, name FROM paimon.test_db.v ORDER BY id").await,
        vec![(1, "present".to_string()), (2, "empty".to_string())]
    );
    assert_reference(&ctx, 1).await;
    assert_reference(&ctx, 2).await;
    exec(&ctx, "DELETE FROM paimon.test_db.v WHERE picture IS NULL").await;
    assert_eq!(
        collect_id_name(&ctx, "SELECT id, name FROM paimon.test_db.v").await,
        vec![(1, "present".to_string())]
    );
}

#[tokio::test]
async fn mutation_matches_nullable_keys_when_filtering_on_a_view() {
    let (_root, ctx) = setup(true).await;
    exec(
        &ctx,
        r#"INSERT INTO paimon.test_db.v (id, name, picture)
                  SELECT NULL, name, sys.blob_view('test_db.src', 'picture', "_ROW_ID")
                  FROM paimon.test_db.src WHERE id = 2"#,
    )
    .await;
    let update = "UPDATE paimon.test_db.v SET name = 'changed'
                  WHERE id IS NULL AND picture IS NULL";
    assert_eq!(dml_count(&ctx, update).await, 1);
    let delete = "DELETE FROM paimon.test_db.v WHERE name = 'changed' AND picture IS NULL";
    assert_eq!(dml_count(&ctx, delete).await, 1);
}

#[tokio::test]
async fn evolution_is_null_keeps_a_row_with_a_non_null_reference() {
    let (_root, ctx) = setup(false).await;
    let rows = collect_id_name(
        &ctx,
        "SELECT id, name FROM paimon.test_db.v WHERE picture IS NULL",
    )
    .await;
    assert_eq!(rows, vec![(2, "Bob".to_string())]);
}
