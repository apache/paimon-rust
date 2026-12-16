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

mod review_java_parity {
    use super::*;

    async fn query(ctx: &SQLContext, sql: &str) -> Vec<arrow_array::RecordBatch> {
        ctx.sql(sql).await.unwrap().collect().await.unwrap()
    }

    #[tokio::test]
    async fn mutation_does_not_cross_match_signed_zero_keys() {
        for ty in ["DOUBLE", "FLOAT"] {
            check_signed_zero(ty).await;
        }
    }

    async fn check_signed_zero(ty: &str) {
        let (_root, ctx) = setup(true).await;
        let create = format!(
            "CREATE TABLE paimon.test_db.z (
                 k {ty} NOT NULL, name STRING, picture BLOB, PRIMARY KEY(k))
             WITH ('bucket' = '1', 'blob-view-field' = 'picture')"
        );
        exec(&ctx, &create).await;
        let insert = format!(
            r#"INSERT INTO paimon.test_db.z (k, name, picture)
               SELECT CASE WHEN id=1 THEN CAST('-0.0' AS {ty}) ELSE CAST('0.0' AS {ty}) END,
                      name, sys.blob_view('test_db.src', 'picture', "_ROW_ID")
               FROM paimon.test_db.src"#
        );
        exec(&ctx, &insert).await;
        let select = "SELECT CAST(k AS DOUBLE), picture FROM paimon.test_db.z";
        assert_eq!(common::row_count(&ctx, select).await, 2);
        let count = dml_count(
            &ctx,
            "UPDATE paimon.test_db.z
             SET name = CASE WHEN picture IS NULL THEN 'empty' ELSE 'present' END",
        )
        .await;

        exec(&ctx, "SET 'paimon.blob-view.resolve.enabled' = 'false'").await;
        let rows = query(&ctx, select).await;
        let mut refs = Vec::new();
        for batch in &rows {
            let keys = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap();
            let views = batch
                .column(1)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                let row_id = BlobViewStruct::deserialize(views.value(i))
                    .unwrap()
                    .row_id();
                refs.push((keys.value(i).is_sign_positive(), row_id));
            }
        }
        refs.sort_unstable();
        assert_eq!((count, refs), (2, vec![(false, 0), (true, 1)]));
    }

    async fn count_values(pk: bool) {
        let (_root, ctx) = setup(pk).await;
        let scan = query(&ctx, "SELECT id, picture FROM paimon.test_db.v").await;
        let actual = scan
            .iter()
            .map(|b| b.num_rows() - b.column(1).null_count())
            .sum::<usize>();
        assert_eq!(actual, 1);
        let result = query(
            &ctx,
            "SELECT COUNT(picture), COUNT(*) FROM paimon.test_db.v",
        )
        .await;
        let count = |i| {
            result[0]
                .column(i)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0)
        };
        assert_eq!((count(0), count(1)), (1, 2));
    }

    #[tokio::test]
    async fn primary_key_count_uses_resolved_nulls() {
        count_values(true).await;
    }

    #[tokio::test]
    async fn evolution_count_uses_resolved_nulls() {
        count_values(false).await;
    }

    #[tokio::test]
    async fn evolution_identity_update_keeps_reference_to_null() {
        let (_root, ctx) = setup(false).await;
        assert_reference(&ctx, 2).await;
        assert_eq!(
            dml_count(
                &ctx,
                "UPDATE paimon.test_db.v SET picture = picture WHERE id = 2"
            )
            .await,
            1
        );
        assert_reference(&ctx, 2).await;
        let sql =
            "UPDATE paimon.test_db.v SET picture = picture, name = 'changed' WHERE picture IS NULL";
        assert_eq!(dml_count(&ctx, sql).await, 1);
        assert_reference(&ctx, 2).await;
        assert_eq!(
            collect_id_name(&ctx, "SELECT id, name FROM paimon.test_db.v WHERE id = 2").await,
            [(2, "changed".to_owned())]
        );
    }

    #[tokio::test]
    async fn evolution_identity_update_keeps_reference_to_payload() {
        let (_root, ctx) = setup(false).await;
        exec(
            &ctx,
            "UPDATE paimon.test_db.v SET picture = picture WHERE id = 1",
        )
        .await;
        assert_reference(&ctx, 1).await;
        exec(
            &ctx,
            "UPDATE paimon.test_db.v SET picture = NULL WHERE id = 1",
        )
        .await;
        exec(&ctx, "SET 'paimon.blob-view.resolve.enabled' = 'false'").await;
        assert_eq!(
            common::row_count(
                &ctx,
                "SELECT id FROM paimon.test_db.v WHERE picture IS NULL"
            )
            .await,
            1
        );
    }

    #[tokio::test]
    async fn evolution_merge_identity_update_keeps_references() {
        let (_root, ctx) = setup(false).await;
        let merge = "MERGE INTO paimon.test_db.v AS t USING (SELECT 2 AS id) AS s
                     ON t.id = s.id WHEN MATCHED THEN UPDATE SET picture = t.picture";
        assert_eq!(dml_count(&ctx, merge).await, 1);
        assert_reference(&ctx, 2).await;
    }

    #[tokio::test]
    async fn blob_view_function_preserves_dotted_objects_and_catalog_qualifiers() {
        let (_root, ctx) = setup(false).await;
        let batches = query(
            &ctx,
            "SELECT sys.blob_view('test_db.src.v1', 2, 0),
                    sys.blob_view('paimon.test_db.src', 'picture', 0)",
        )
        .await;
        for (index, expected) in ["test_db.src.v1", "test_db.src"].iter().enumerate() {
            let bytes = batches[0]
                .column(index)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(0);
            let view = BlobViewStruct::deserialize(bytes).unwrap();
            assert_eq!(view.identifier().full_name(), *expected);
            assert_eq!(view.field_id(), 2);
        }
    }

    // The first row either points at an unavailable external file (only
    // validity may be read), or the second points past the upstream table.
    async fn two_references(pk: bool, missing_file: bool) -> (tempfile::TempDir, SQLContext) {
        let (root, ctx) = setup_sql_context().await;
        let (options, value, row_id) = if missing_file {
            (
                ", 'blob-descriptor-field' = 'picture'",
                format!(
                    "path_to_descriptor('file://{}/missing.bin')",
                    root.path().display()
                ),
                r#""_ROW_ID""#,
            )
        } else {
            (
                "",
                "X'616C696365'".to_string(),
                r#"CASE WHEN id = 1 THEN "_ROW_ID" ELSE 99 END"#,
            )
        };
        let create = format!(
            "CREATE TABLE paimon.test_db.src (id INT, picture BLOB)
             WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true'{options})"
        );
        exec(&ctx, &create).await;
        let insert =
            format!("INSERT INTO paimon.test_db.src (id, picture) VALUES (1, {value}), (2, NULL)");
        exec(&ctx, &insert).await;
        let create_view = if pk {
            "CREATE TABLE paimon.test_db.v (id INT NOT NULL, picture BLOB, PRIMARY KEY(id))
             WITH ('bucket' = '1', 'blob-view-field' = 'picture')"
        } else {
            "CREATE TABLE paimon.test_db.v (id INT, picture BLOB)
             WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true',
                   'blob-view-field' = 'picture')"
        };
        exec(&ctx, create_view).await;
        let insert_view = format!(
            "INSERT INTO paimon.test_db.v (id, picture)
             SELECT id, sys.blob_view('test_db.src', 'picture', {row_id}) FROM paimon.test_db.src"
        );
        exec(&ctx, &insert_view).await;
        (root, ctx)
    }

    async fn limit_query(pk: bool) {
        let (_root, ctx) = two_references(pk, false).await;
        let filtered = "SELECT id FROM paimon.test_db.v WHERE picture IS NOT NULL LIMIT 1";
        assert_eq!(common::row_count(&ctx, filtered).await, 1);
        let rows = query(&ctx, "SELECT picture FROM paimon.test_db.v LIMIT 1").await;
        assert_eq!(
            rows[0]
                .column(0)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(0),
            b"alice"
        );
    }

    #[tokio::test]
    async fn primary_key_limit_skips_later_references() {
        limit_query(true).await;
    }

    #[tokio::test]
    async fn evolution_limit_skips_later_references() {
        limit_query(false).await;
    }

    async fn sql_null_check(pk: bool) {
        let (_root, ctx) = two_references(pk, true).await;
        let sql = "SELECT id FROM paimon.test_db.v WHERE picture IS NOT NULL";
        assert_eq!(common::row_count(&ctx, sql).await, 1);
        let counts = query(
            &ctx,
            "SELECT COUNT(*) FROM paimon.test_db.v WHERE picture IS NOT NULL",
        )
        .await;
        assert_eq!(
            counts[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0),
            1
        );
    }

    #[tokio::test]
    async fn primary_key_null_test_does_not_materialize_payloads() {
        sql_null_check(true).await;
    }

    #[tokio::test]
    async fn evolution_null_test_does_not_materialize_payloads() {
        sql_null_check(false).await;
    }

    #[tokio::test]
    async fn evolution_view_filter_preserves_collection_checksums() {
        for (ty, value) in [
            ("ARRAY<BLOB>", "[X'6669727374']"),
            ("MAP(STRING, BLOB)", "map(['k'], [X'6669727374'])"),
        ] {
            let (root, ctx) = setup(false).await;
            let create = format!(
                "CREATE TABLE paimon.test_db.mixed (id INT, picture BLOB, payload {ty})
                 WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true',
                       'blob-view-field' = 'picture')"
            );
            exec(&ctx, &create).await;
            let insert = format!(
                "INSERT INTO paimon.test_db.mixed (id, picture, payload)
                 SELECT 1, sys.blob_view('test_db.src', 2, 0), {value}"
            );
            exec(&ctx, &insert).await;
            let path = common::files_under(root.path())
                .into_iter()
                .find(|p| {
                    p.extension().is_some_and(|ext| ext == "blob")
                        && p.components().any(|part| part.as_os_str() == "mixed")
                })
                .unwrap();
            let mut bytes = std::fs::read(&path).unwrap();
            let pos = bytes.windows(5).position(|w| w == b"first").unwrap();
            bytes[pos] ^= 1;
            std::fs::write(&path, bytes).unwrap();
            let error = ctx
                .sql("SELECT payload FROM paimon.test_db.mixed WHERE picture IS NOT NULL")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap_err();
            assert!(error.to_string().to_lowercase().contains("crc"), "{error}");
        }
    }

    #[tokio::test]
    async fn frame_descriptor_works_with_descriptor_to_string() {
        use paimon::spec::VideoFrameDescriptor;
        let (root, ctx) = setup_sql_context().await;
        let file = root.path().join("movie");
        std::fs::write(&file, b"encoded").unwrap();
        let frame = VideoFrameDescriptor::new(format!("file://{}", file.display()), 0, 7, 3)
            .unwrap()
            .serialize();
        let bytes = frame
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        exec(
            &ctx,
            "CREATE TABLE paimon.test_db.frames (id INT, picture BLOB)
             WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true',
                   'video-frame-field' = 'picture')",
        )
        .await;
        exec(
            &ctx,
            &format!("INSERT INTO paimon.test_db.frames (id, picture) VALUES (1, X'{bytes}')"),
        )
        .await;
        exec(
            &ctx,
            "CREATE TABLE paimon.test_db.v (id INT, picture BLOB)
             WITH ('data-evolution.enabled' = 'true', 'row-tracking.enabled' = 'true',
                   'blob-view-field' = 'picture')",
        )
        .await;
        exec(
            &ctx,
            r#"INSERT INTO paimon.test_db.v (id, picture)
               SELECT id, sys.blob_view('test_db.frames', 'picture', "_ROW_ID")
               FROM paimon.test_db.frames"#,
        )
        .await;
        exec(&ctx, "SET 'paimon.blob-as-descriptor' = 'true'").await;
        let batches = query(&ctx, "SELECT picture FROM paimon.test_db.v").await;
        let descriptor = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap()
            .value(0);
        let stored = VideoFrameDescriptor::deserialize(descriptor).unwrap();
        assert_eq!(stored.frame_index(), 3);
        let result = query(
            &ctx,
            "SELECT descriptor_to_string(picture) FROM paimon.test_db.v",
        )
        .await;
        let formatted = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
            .value(0);
        assert_eq!(formatted, format!(
            "VideoFrameDescriptor{{payload=BlobDescriptor{{version=2, uri='{}', offset=0, length=7}}, frameIndex=3}}",
            stored.payload_descriptor().uri()
        ));
    }
}
