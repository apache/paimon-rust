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

//! Filesystem BLOB view regression tests for projections, filtering, descriptors and incremental reads.

use arrow_array::{Array, ArrayRef, Int32Array, LargeBinaryArray, RecordBatch, StringArray};
use futures::TryStreamExt;
use paimon::catalog::{Catalog, Identifier};
use paimon::common::Options;
use paimon::spec::{
    BlobDescriptor, BlobType, BlobViewStruct, DataType, Datum, IntType, Predicate,
    PredicateBuilder, Schema, VideoFrameDescriptor,
};
use paimon::table::{AuditLogTable, IncrementalScanMode};
use paimon::{CatalogOptions, FileSystemCatalog, Table};
use std::{collections::HashMap, sync::Arc};
use Layout::{Evolution, PrimaryKey};

#[derive(Clone, Copy)]
enum Layout {
    PrimaryKey,
    Evolution,
}

struct Fixture {
    root: tempfile::TempDir,
    catalog: FileSystemCatalog,
    source: Table,
    view: Table,
}

async fn create_table(
    catalog: &FileSystemCatalog,
    name: &str,
    layout: Layout,
    storage: Option<&str>,
    with_payload: bool,
) -> Table {
    let mut schema = Schema::builder()
        .column("id", DataType::Int(IntType::with_nullable(false)))
        .column("picture", DataType::Blob(BlobType::new()));
    if with_payload {
        schema = schema.column("payload", DataType::Blob(BlobType::new()));
    }
    if let Some(key) = storage {
        schema = schema.option(key, "picture");
    }
    schema = match layout {
        PrimaryKey => schema.primary_key(["id"]).option("bucket", "1"),
        Evolution => schema
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true"),
    };
    let id = Identifier::new("db", name);
    catalog
        .create_table(&id, schema.build().unwrap(), false)
        .await
        .unwrap();
    catalog.get_table(&id).await.unwrap()
}

async fn setup(layout: Layout, storage: Option<&str>, with_payload: bool) -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let mut options = Options::new();
    options.set(CatalogOptions::WAREHOUSE, root.path().to_string_lossy());
    let catalog = FileSystemCatalog::new(options).unwrap();
    catalog
        .create_database("db", false, HashMap::new())
        .await
        .unwrap();
    let source = create_table(&catalog, "src", Evolution, storage, false).await;
    let view = create_table(
        &catalog,
        "view",
        layout,
        Some("blob-view-field"),
        with_payload,
    )
    .await;
    Fixture {
        root,
        catalog,
        source,
        view,
    }
}

async fn write(table: &Table, pictures: Vec<Option<&[u8]>>, payloads: Option<Vec<Option<&[u8]>>>) {
    let mut columns = vec![
        Arc::new(Int32Array::from_iter_values(1..=pictures.len() as i32)) as ArrayRef,
        Arc::new(LargeBinaryArray::from(pictures)),
    ];
    if let Some(payloads) = payloads {
        columns.push(Arc::new(LargeBinaryArray::from(payloads)));
    }
    let batch = RecordBatch::try_new(
        paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
        columns,
    )
    .unwrap();
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    builder
        .new_commit()
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

fn reference(row: i64) -> Vec<u8> {
    BlobViewStruct::new(Identifier::new("db", "src"), 1, row)
        .serialize()
        .unwrap()
}

fn option(table: &Table, name: &str, value: bool) -> Table {
    table.copy_with_options(HashMap::from([(name.into(), value.to_string())]))
}

async fn read(
    table: &Table,
    filter: Option<Predicate>,
    limit: Option<usize>,
    projection: &[&str],
) -> Vec<RecordBatch> {
    let mut builder = table.new_read_builder();
    if !projection.is_empty() {
        builder.with_projection(projection).unwrap();
    }
    if let Some(predicate) = filter {
        builder.with_filter(predicate);
    }
    if let Some(limit) = limit {
        builder.with_limit(limit);
    }
    let plan = builder.new_scan().plan().await.unwrap();
    builder
        .new_read()
        .unwrap()
        .to_arrow(plan.splits())
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

fn blob<'a>(batch: &'a RecordBatch, name: &str) -> &'a [u8] {
    let values = batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .unwrap();
    assert!(!values.is_null(0));
    values.value(0)
}

fn ids(batches: &[RecordBatch]) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect()
}

#[tokio::test]
async fn is_null_checks_upstream_values_before_limit() {
    for layout in [PrimaryKey, Evolution] {
        let f = setup(layout, None, false).await;
        write(&f.source, vec![Some(b"first"), None], None).await;
        write(
            &f.view,
            vec![Some(&reference(0)), Some(&reference(1))],
            None,
        )
        .await;
        let predicate = PredicateBuilder::new(f.view.schema().fields())
            .is_null("picture")
            .unwrap();
        for table in [&f.view, &option(&f.view, "blob-as-descriptor", true)] {
            let result = read(table, Some(predicate.clone()), Some(1), &["id"]).await;
            assert_eq!(ids(&result), [2]);
        }
        let raw = option(&f.view, "blob-view.resolve.enabled", false);
        assert!(ids(&read(&raw, Some(predicate), None, &["id"]).await).is_empty());
    }
}

#[tokio::test]
async fn null_checks_skip_unneeded_external_payloads() {
    for layout in [PrimaryKey, Evolution] {
        let f = setup(layout, Some("blob-descriptor-field"), false).await;
        let missing = format!("file://{}/missing.bin", f.root.path().display());
        let descriptor = BlobDescriptor::new(missing, 0, 5).serialize();
        write(&f.source, vec![Some(&descriptor), None], None).await;
        write(
            &f.view,
            vec![Some(&reference(0)), Some(&reference(1))],
            None,
        )
        .await;
        let predicates = PredicateBuilder::new(f.view.schema().fields());
        let present = predicates.is_not_null("picture").unwrap();
        assert_eq!(ids(&read(&f.view, Some(present), None, &["id"]).await), [1]);
        // A projected payload is still unnecessary if the row is filtered out.
        let absent = predicates.is_null("picture").unwrap();
        let result = read(&f.view, Some(absent), None, &[]).await;
        assert_eq!(ids(&result), [2]);
        assert!(result
            .iter()
            .all(|batch| batch.column(1).null_count() == batch.num_rows()));
    }
}

#[tokio::test]
async fn managed_blob_predicates_and_limit_precede_output_lookups() {
    for (second, limit) in [(Some(b"second".as_slice()), Some(1)), (None, None)] {
        let f = setup(PrimaryKey, None, true).await;
        write(&f.source, vec![Some(b"good")], None).await;
        write(
            &f.view,
            vec![Some(&reference(0)), Some(&reference(99))],
            Some(vec![Some(b"first"), second]),
        )
        .await;
        let predicate = PredicateBuilder::new(f.view.schema().fields())
            .is_not_null("payload")
            .unwrap();
        let result = read(&f.view, Some(predicate), limit, &[]).await;
        assert_eq!(ids(&result), [1]);
        assert_eq!(blob(&result[0], "picture"), b"good");
    }
}

#[tokio::test]
async fn evolution_applies_ordinary_conjuncts_before_lookup() {
    let f = setup(Evolution, None, false).await;
    write(&f.source, vec![Some(b"good")], None).await;
    write(
        &f.view,
        vec![Some(&reference(0)), Some(&reference(99))],
        None,
    )
    .await;
    let predicates = PredicateBuilder::new(f.view.schema().fields());
    let filter = Predicate::and(vec![
        predicates.equal("id", Datum::Int(1)).unwrap(),
        predicates.is_not_null("picture").unwrap(),
    ]);
    let result = read(&f.view, Some(filter), None, &[]).await;
    assert_eq!(ids(&result), [1]);
    assert_eq!(blob(&result[0], "picture"), b"good");
}

#[tokio::test]
async fn evolution_or_retains_unprojected_row_ids_for_blob_filters() {
    let f = setup(Evolution, None, true).await;
    write(&f.source, vec![None, Some(b"good")], None).await;
    write(
        &f.view,
        vec![
            Some(&reference(0)),
            Some(&reference(1)),
            Some(&reference(1)),
        ],
        Some(vec![None, Some(b"two"), Some(b"three")]),
    )
    .await;
    let fields = f.view.schema().fields_with_read_metadata();
    let predicates = PredicateBuilder::new(&fields);
    for field in ["picture", "payload"] {
        let filter = Predicate::or(vec![
            predicates.equal("_ROW_ID", Datum::Long(1)).unwrap(),
            predicates.is_null(field).unwrap(),
        ]);
        let rows = read(&f.view, Some(filter), None, &["id", "picture"]).await;
        assert_eq!(ids(&rows), [1, 2]);
    }
}

#[tokio::test]
async fn renamed_projection_resolves_by_field_id() {
    for layout in [PrimaryKey, Evolution] {
        let f = setup(layout, None, false).await;
        write(&f.source, vec![Some(b"good")], None).await;
        write(&f.view, vec![Some(&reference(0))], None).await;
        let mut builder = f.view.new_read_builder();
        builder.with_read_type(vec![f.view.schema().fields()[1]
            .clone()
            .with_name("alias".into())]);
        let plan = builder.new_scan().plan().await.unwrap();
        let rows: Vec<_> = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(blob(&rows[0], "alias"), b"good");
    }
}

#[tokio::test]
async fn incremental_and_audit_reads_agree_with_snapshot_reads() {
    for layout in [PrimaryKey, Evolution] {
        let f = setup(layout, None, false).await;
        write(&f.source, vec![Some(b"good")], None).await;
        write(&f.view, vec![Some(&reference(0))], None).await;
        let sequence = matches!(layout, PrimaryKey);
        let table = option(&f.view, "table-read.sequence-number.enabled", sequence);
        let builder = table.new_read_builder();
        let plan = builder
            .new_incremental_scan(IncrementalScanMode::Delta, 0, 1)
            .plan()
            .await
            .unwrap();
        let reader = builder.new_read().unwrap();
        let splits = plan.data_splits();
        let audit = AuditLogTable::new(table.clone());
        for stream in [reader.to_arrow(&splits), reader.to_incremental_arrow(&plan)] {
            let rows: Vec<_> = stream.unwrap().try_collect().await.unwrap();
            assert_eq!(blob(&rows[0], "picture"), b"good");
        }
        for stream in [
            reader.to_arrow_with_row_kind(&splits),
            reader.to_audit_log_arrow(&plan),
            audit.new_read().unwrap().to_arrow(&splits),
        ] {
            let rows: Vec<_> = stream.unwrap().try_collect().await.unwrap();
            assert_eq!(blob(&rows[0], "picture"), b"good");
            let kind = rows[0]
                .column_by_name("rowkind")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(kind.value(0), "+I");
        }
        let rows: Vec<_> = reader
            .to_audit_log_arrow(&plan)
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            rows[0].column_by_name("_SEQUENCE_NUMBER").is_some(),
            sequence
        );
    }
}

#[tokio::test]
async fn nested_views_preserve_frame_metadata_and_read_the_encoded_range() {
    let f = setup(Evolution, Some("video-frame-field"), false).await;
    let path = f.root.path().join("video.data");
    std::fs::write(&path, b"header-encoded").unwrap();
    let frame = VideoFrameDescriptor::new(format!("file://{}", path.display()), 7, 7, 3)
        .unwrap()
        .serialize();
    write(&f.source, vec![Some(&frame)], None).await;
    // The video writer copies the range to a managed file with a new URI.
    let source = read(&f.source, None, None, &[]).await;
    let stored = blob(&source[0], "picture");
    assert_eq!(
        VideoFrameDescriptor::deserialize(stored)
            .unwrap()
            .frame_index(),
        3
    );
    write(&f.view, vec![Some(&reference(0))], None).await;
    let nested = create_table(
        &f.catalog,
        "nested",
        PrimaryKey,
        Some("blob-view-field"),
        false,
    )
    .await;
    let via = BlobViewStruct::new(f.view.identifier().clone(), 1, 0)
        .serialize()
        .unwrap();
    write(&nested, vec![Some(&via)], None).await;
    for table in [&f.view, &nested] {
        let rows = read(table, None, None, &[]).await;
        assert_eq!(blob(&rows[0], "picture"), b"encoded");
        let descriptors = option(table, "blob-as-descriptor", true);
        let rows = read(&descriptors, None, None, &[]).await;
        assert_eq!(blob(&rows[0], "picture"), stored);
    }
}

#[tokio::test]
async fn legacy_inline_descriptor_resolves_and_reserializes_in_current_format() {
    let f = setup(Evolution, Some("blob-descriptor-field"), false).await;
    let path = f.root.path().join("data.bin");
    std::fs::write(&path, b"hello").unwrap();
    let current = BlobDescriptor::new(format!("file://{}", path.display()), 0, 5).serialize();
    // v1 has a version byte followed by the URI length, without the v2 magic.
    let mut legacy = vec![1];
    legacy.extend_from_slice(&current[9..]);
    write(&f.source, vec![Some(&legacy)], None).await;
    write(&f.view, vec![Some(&reference(0))], None).await;
    let rows = read(&f.view, None, None, &[]).await;
    assert_eq!(blob(&rows[0], "picture"), b"hello");
    let descriptors = option(&f.view, "blob-as-descriptor", true);
    let rows = read(&descriptors, None, None, &[]).await;
    assert_eq!(blob(&rows[0], "picture"), current);
}

#[tokio::test]
async fn evolution_mixed_projection_skips_excluded_managed_payloads() {
    let f = setup(Evolution, None, true).await;
    write(&f.source, vec![Some(b"good")], None).await;
    write(
        &f.view,
        vec![Some(&reference(0)), Some(&reference(0))],
        Some(vec![Some(b"first"), Some(b"second")]),
    )
    .await;
    let plan = f.view.new_read_builder().new_scan().plan().await.unwrap();
    let file = plan.splits()[0]
        .data_files()
        .iter()
        .find(|file| file.file_name.ends_with(".blob"))
        .unwrap();
    let path = f
        .root
        .path()
        .join("db.db/view/bucket-0")
        .join(&file.file_name);
    let mut bytes = std::fs::read(&path).unwrap();
    // Damage only the second entry's magic. The index can still select row 1.
    let index = bytes.windows(6).position(|w| w == b"second").unwrap() - 4;
    bytes[index] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    let filter = PredicateBuilder::new(f.view.schema().fields())
        .equal("id", Datum::Int(1))
        .unwrap();
    let rows = read(&f.view, Some(filter), None, &[]).await;
    assert_eq!(ids(&rows), [1]);
    assert_eq!(blob(&rows[0], "payload"), b"first");
    assert_eq!(blob(&rows[0], "picture"), b"good");
}

#[tokio::test]
async fn restored_tables_resolve_and_standalone_tables_preserve_views() {
    let f = setup(Evolution, None, false).await;
    write(&f.source, vec![Some(b"good")], None).await;
    write(&f.view, vec![Some(&reference(0))], None).await;
    let table = &f.view;
    let restored = f
        .catalog
        .table_from_resolved_schema(
            table.identifier().clone(),
            table.location().into(),
            table.schema().clone(),
            "main",
        )
        .unwrap();
    let standalone = Table::from_resolved_schema(
        table.file_io().clone(),
        table.identifier().clone(),
        table.location().into(),
        table.schema().clone(),
        "main",
    )
    .unwrap();
    let rows = read(&restored, None, None, &[]).await;
    assert_eq!(blob(&rows[0], "picture"), b"good");
    let descriptors = option(&restored, "blob-as-descriptor", true);
    let rows = read(&descriptors, None, None, &[]).await;
    assert!(BlobDescriptor::is_blob_descriptor(blob(
        &rows[0], "picture"
    )));
    let opt_out = option(&restored, "blob-view.resolve.enabled", false);
    for table in [&standalone, &opt_out] {
        let rows = read(table, None, None, &[]).await;
        assert_eq!(blob(&rows[0], "picture"), reference(0));
    }
}

mod review_java_parity {
    use super::*;

    #[tokio::test]
    async fn object_name_with_a_dot_uses_the_java_identifier() {
        let f = setup(Evolution, None, false).await;
        let upstream = create_table(&f.catalog, "src.v1", Evolution, None, false).await;
        write(&upstream, vec![Some(b"correct")], None).await;

        // Both object paths exist. Java Identifier.fromString("db.src.v1") looks up db / src.v1.
        let other_id = Identifier::new("db.src", "v1");
        f.catalog
            .create_database("db.src", false, HashMap::new())
            .await
            .unwrap();
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::with_nullable(false)))
            .column("picture", DataType::Blob(BlobType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        f.catalog
            .create_table(&other_id, schema, false)
            .await
            .unwrap();
        let other = f.catalog.get_table(&other_id).await.unwrap();
        write(&other, vec![Some(b"wrong")], None).await;

        let reference = BlobViewStruct::new(upstream.identifier().clone(), 1, 0)
            .serialize()
            .unwrap();
        write(&f.view, vec![Some(&reference)], None).await;
        let result = read(&f.view, None, None, &[]).await;
        assert_eq!(
            std::str::from_utf8(blob(&result[0], "picture")).unwrap(),
            "correct"
        );
    }

    async fn disjunction(layout: Layout) {
        let f = setup(layout, Some("blob-descriptor-field"), false).await;
        let uri = format!("file://{}/missing.bin", f.root.path().display());
        let d = BlobDescriptor::new(uri, 0, 3).serialize();
        write(&f.source, vec![Some(&d)], None).await;
        write(&f.view, vec![Some(&reference(0))], None).await;
        let pb = PredicateBuilder::new(f.view.schema().fields());
        let filter = Predicate::or(vec![
            pb.equal("id", Datum::Int(1)).unwrap(),
            pb.equal("picture", Datum::Bytes(b"abc".to_vec())).unwrap(),
        ]);
        let rows = read(&f.view, Some(filter), None, &["id"]).await;
        assert_eq!(ids(&rows), vec![1]);
    }

    #[tokio::test]
    async fn primary_key_or_short_circuits_view_payloads() {
        disjunction(PrimaryKey).await;
    }

    #[tokio::test]
    async fn evolution_or_short_circuits_view_payloads() {
        disjunction(Evolution).await;
    }

    #[tokio::test]
    async fn projecting_a_view_keeps_negated_blob_predicate_null_semantics() {
        let f = setup(Evolution, None, true).await;
        write(&f.source, vec![Some(b"good")], None).await;
        write(
            &f.view,
            vec![Some(&reference(0)), Some(&reference(0))],
            Some(vec![None, Some(b"y")]),
        )
        .await;
        let filter = Predicate::Not(Box::new(
            PredicateBuilder::new(f.view.schema().fields())
                .equal("payload", Datum::Bytes(b"x".to_vec()))
                .unwrap(),
        ));
        let control = read(&f.view, Some(filter.clone()), Some(1), &["id"]).await;
        let projected = read(&f.view, Some(filter), Some(1), &["id", "picture"]).await;
        assert_eq!(ids(&control), vec![2]);
        assert_eq!(ids(&projected), vec![2]);
    }

    #[tokio::test]
    async fn upsert_view_key() {
        let f = setup(Evolution, None, false).await;
        write(&f.source, vec![Some(b"good")], None).await;
        write(&f.view, vec![Some(&reference(0))], None).await;
        let wb = f.view.new_write_builder();
        let mut update = wb.new_update().unwrap();
        update.with_update_type(vec!["id".into()]).unwrap();
        let sample = RecordBatch::try_new(
            paimon::arrow::build_target_arrow_schema(f.view.schema().fields()).unwrap(),
            vec![
                Arc::new(Int32Array::from(vec![2])),
                Arc::new(LargeBinaryArray::from(vec![reference(0).as_slice()])),
            ],
        )
        .unwrap();
        let messages = update
            .upsert_by_arrow_with_key(vec![sample], vec!["picture".into()])
            .await
            .unwrap();
        wb.new_commit().commit(messages).await.unwrap();
        let rows = read(&f.view, None, None, &[]).await;
        assert_eq!(ids(&rows), vec![2]);
    }

    async fn check_merge(upstream: Option<&[u8]>) {
        use arrow_array::BooleanArray;
        use paimon::table::{MergeAssignment, MergeCondition, MergeSource, WhenMatched};
        let f = setup(Evolution, None, false).await;
        write(&f.source, vec![upstream], None).await;
        write(&f.view, vec![Some(&reference(0))], None).await;
        let wb = f.view.new_write_builder();
        let update = wb.new_update().unwrap();
        let input = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
            ("new_id", Arc::new(Int32Array::from(vec![2])) as ArrayRef),
        ])
        .unwrap();
        // Only the second clause matches. The condition sees the logical
        // value, while the update must keep the original reference.
        let expect_null = upstream.is_none();
        let clauses = vec![
            WhenMatched {
                condition: Some(MergeCondition {
                    target_columns: vec!["picture".into()],
                    source_columns: vec!["new_id".into()],
                    evaluate: Arc::new(move |batch| {
                        Box::pin(async move {
                            let picture = batch.column_by_name("t.picture").unwrap();
                            assert_eq!(picture.is_null(0), expect_null);
                            if !expect_null {
                                assert_eq!(blob(&batch, "t.picture"), b"good");
                            }
                            let array = batch
                                .column_by_name("s.new_id")
                                .unwrap()
                                .as_any()
                                .downcast_ref::<Int32Array>()
                                .unwrap();
                            Ok(BooleanArray::from_iter(
                                array.iter().map(|v| v.map(|x| x == 3)),
                            ))
                        })
                    }),
                }),
                delete: false,
                assignments: vec![(
                    "picture".into(),
                    MergeAssignment::Value(paimon::table::UpdateAssignment::Scalar(Arc::new(
                        LargeBinaryArray::from(vec![None::<&[u8]>]),
                    ))),
                )],
            },
            WhenMatched {
                condition: None,
                delete: false,
                assignments: vec![("id".into(), MergeAssignment::SourceColumn("new_id".into()))],
            },
        ];
        let messages = update
            .merge_into(
                MergeSource::Batches(vec![input]),
                vec![("id".into(), "id".into())],
                clauses,
                vec![],
            )
            .await
            .unwrap();
        wb.new_commit().commit(messages).await.unwrap();
        let raw = option(&f.view, "blob-view.resolve.enabled", false);
        let rows = read(&raw, None, None, &[]).await;
        assert_eq!(ids(&rows), vec![2]);
        assert_eq!(blob(&rows[0], "picture"), reference(0));
    }
    #[tokio::test]
    async fn merge_unassigned_view_null() {
        check_merge(None).await;
    }
    #[tokio::test]
    async fn merge_unassigned_view_value() {
        check_merge(Some(b"good")).await;
    }

    #[tokio::test]
    async fn merge_table_view_keys_and_direct_assignments_keep_references() {
        use paimon::table::{MergeAssignment, MergeSource, UpdateAssignment, WhenMatched};
        let f = setup(Evolution, None, false).await;
        write(&f.source, vec![Some(b"good"), Some(b"good"), None], None).await;
        write(
            &f.view,
            vec![Some(&reference(0)), Some(&reference(2))],
            None,
        )
        .await;
        let source = create_table(
            &f.catalog,
            "other",
            Evolution,
            Some("blob-view-field"),
            false,
        )
        .await;
        write(
            &source,
            vec![Some(&reference(1)), Some(&reference(2))],
            None,
        )
        .await;
        let wb = f.view.new_write_builder();
        let update = wb.new_update().unwrap();
        let messages = update
            .merge_into(
                MergeSource::Table(Arc::new(source)),
                vec![("picture".into(), "picture".into())],
                vec![WhenMatched {
                    condition: None,
                    delete: false,
                    assignments: vec![
                        (
                            "picture".into(),
                            MergeAssignment::SourceColumn("picture".into()),
                        ),
                        (
                            "id".into(),
                            MergeAssignment::Value(UpdateAssignment::Scalar(Arc::new(
                                Int32Array::from(vec![3]),
                            ))),
                        ),
                    ],
                }],
                vec![],
            )
            .await
            .unwrap();
        wb.new_commit().commit(messages).await.unwrap();
        let raw = option(&f.view, "blob-view.resolve.enabled", false);
        let rows = read(&raw, None, None, &[]).await;
        assert_eq!(ids(&rows), [3, 2]);
        assert_eq!(blob(&rows[0], "picture"), reference(1));
    }

    #[tokio::test]
    async fn view_predicate_preserves_managed_blob_checks() {
        let f = setup(Evolution, None, true).await;
        write(&f.source, vec![Some(b"good")], None).await;
        write(
            &f.view,
            vec![Some(&reference(0))],
            Some(vec![Some(b"first")]),
        )
        .await;
        let plan = f.view.new_read_builder().new_scan().plan().await.unwrap();
        let file = plan.splits()[0]
            .data_files()
            .iter()
            .find(|file| file.file_name.ends_with(".blob"))
            .unwrap();
        let path = f
            .root
            .path()
            .join("db.db/view/bucket-0")
            .join(&file.file_name);
        let mut bytes = std::fs::read(&path).unwrap();
        let pos = bytes.windows(5).position(|w| w == b"first").unwrap();
        bytes[pos] ^= 1;
        std::fs::write(&path, bytes).unwrap();
        let present = PredicateBuilder::new(f.view.schema().fields())
            .is_not_null("picture")
            .unwrap();
        for pred in [None, Some(present)] {
            let mut rb = f.view.new_read_builder();
            rb.with_projection(&["id", "payload"]).unwrap();
            if let Some(p) = pred {
                rb.with_filter(p);
            }
            let p = rb.new_scan().plan().await.unwrap();
            let result = rb
                .new_read()
                .unwrap()
                .to_arrow(p.splits())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await;
            let error = result.unwrap_err();
            assert!(error.to_string().to_lowercase().contains("crc"), "{error}");
        }
        let unchecked = option(&f.view, "blob.read.verify-crc", false);
        let present = PredicateBuilder::new(f.view.schema().fields())
            .is_not_null("picture")
            .unwrap();
        let rows = read(&unchecked, Some(present), None, &["payload"]).await;
        assert_eq!(blob(&rows[0], "payload"), b"girst");
    }
}
