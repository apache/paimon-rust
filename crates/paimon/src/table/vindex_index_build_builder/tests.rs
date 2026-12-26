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

use super::extraction::{validate_vector_batch, validate_vector_batch_ranges};
use super::planning::{plan_vindex_shards, VindexIndexShard};
use super::validation::{
    checked_training_sample_index, checked_training_vector_count, checked_vector_bytes,
    find_index_field, validate_vector_field,
};

const INDEX_DIR: &str = "index";
use crate::catalog::Identifier;
use crate::io::{FileIO, FileIOBuilder};
use crate::spec::stats::BinaryTableStats;
use crate::spec::{
    ArrayType, BinaryRow, CoreOptions, DataField, DataFileMeta, DataType, FileKind, FloatType,
    GlobalIndexMeta, IndexFileMeta, IndexManifest, IntType, ManifestEntry, Schema, TableSchema,
    ROW_ID_FIELD_NAME,
};
use crate::table::source::exclude_row_ranges;
use crate::table::{CommitMessage, RowRange, SnapshotManager, Table, TableCommit, TableWrite};
use crate::vindex::IVF_FLAT_IDENTIFIER;
use crate::{Error, Result};
use arrow_array::builder::{FixedSizeListBuilder, Float32Builder, Int64Builder, ListBuilder};
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use chrono::{DateTime, Utc};
use std::collections::HashMap;
use std::sync::Arc;

fn data_file(name: &str, first_row_id: Option<i64>, row_count: i64) -> DataFileMeta {
    DataFileMeta {
        file_name: name.to_string(),
        file_size: 128,
        row_count,
        min_key: vec![],
        max_key: vec![],
        key_stats: BinaryTableStats::new(vec![], vec![], vec![]),
        value_stats: BinaryTableStats::new(vec![], vec![], vec![]),
        min_sequence_number: 0,
        max_sequence_number: 0,
        schema_id: 0,
        level: 0,
        extra_files: vec![],
        creation_time: Some(
            "2024-09-06T07:45:55.039+00:00"
                .parse::<DateTime<Utc>>()
                .unwrap(),
        ),
        delete_row_count: None,
        embedded_index: None,
        first_row_id,
        write_cols: None,
        external_path: None,
        file_source: None,
        value_stats_cols: None,
        column_max_sequence_numbers: None,
    }
}

fn manifest_entry(file: DataFileMeta) -> ManifestEntry {
    ManifestEntry::new(FileKind::Add, vec![], 0, 1, file, 2)
}

fn table_options(rows_per_shard: &str) -> HashMap<String, String> {
    HashMap::from([
        ("row-tracking.enabled".to_string(), "true".to_string()),
        ("data-evolution.enabled".to_string(), "true".to_string()),
        ("global-index.enabled".to_string(), "true".to_string()),
        (
            "global-index.row-count-per-shard".to_string(),
            rows_per_shard.to_string(),
        ),
    ])
}

fn test_table(options: HashMap<String, String>) -> Table {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .options(options)
        .build()
        .unwrap();
    Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("default", "test_table"),
        "memory:/test_vindex_builder".to_string(),
        TableSchema::new(0, &schema),
        None,
    )
}

#[test]
fn echoed_schema_keeps_table_semantics_and_procedure_overrides() {
    for kind in ["ivf-flat", "diskann"] {
        let mut options = table_options("100");
        options.extend(HashMap::from([
            (format!("{kind}.dimension"), "2".into()),
            (format!("{kind}.metric"), "cosine".into()),
            ("nlist".into(), "ignored table property".into()),
            ("sharding".into(), "ignored table property".into()),
            ("index.type".into(), "ignored table property".into()),
            ("vindex.build.granule.enabled".into(), "true".into()),
        ]));
        let table = test_table(options.clone());
        let field = find_index_field(&table, "embedding").unwrap();
        let mut builder = super::VindexIndexBuildBuilder::new(&table, kind);
        let (_, expected, _) = builder.configured_options("embedding", field).unwrap();
        builder.with_options(options.clone());
        let (_, actual, _) = builder.configured_options("embedding", field).unwrap();
        assert_eq!(actual.native_options, expected.native_options);
        assert!(!actual.native_options.contains_key("nlist"));
        assert_eq!(actual.native_options["metric"], "cosine");
        // A canonical declaration alone cannot inject a procedure metric default.
        options.insert(
            format!("global-index.{kind}.index-columns"),
            "embedding".into(),
        );
        builder.with_options(options.clone());
        assert_eq!(
            builder
                .configured_options("embedding", field)
                .unwrap()
                .1
                .native_options["metric"],
            "cosine"
        );
        options.insert(format!("{kind}.metric"), "l2".into());
        builder.with_options(options);
        let (_, actual, _) = builder.configured_options("embedding", field).unwrap();
        assert_eq!(actual.native_options["metric"], "l2");
        assert!(!actual.native_options.contains_key("nlist"));
        // Direct SDK calls keep native aliases, including values equal to schema properties.
        builder.with_options(HashMap::from([
            ("metric".into(), "l2".into()),
            ("dimension".into(), "2".into()),
        ]));
        assert_eq!(
            builder
                .configured_options("embedding", field)
                .unwrap()
                .1
                .native_options["metric"],
            "l2"
        );
        if kind == "ivf-flat" {
            builder.with_options(HashMap::from([(
                "nlist".into(),
                "ignored table property".into(),
            )]));
            assert_eq!(
                builder
                    .configured_options("embedding", field)
                    .unwrap()
                    .1
                    .native_options["nlist"],
                "ignored table property"
            );
        }
    }
}

#[test]
fn procedure_legacy_family_keeps_its_metric_default_and_flat_override() {
    let table = test_table(HashMap::from([("ivf-flat.metric".into(), "cosine".into())]));
    let field = find_index_field(&table, "embedding").unwrap();
    let mut builder = super::VindexIndexBuildBuilder::new(&table, "ivf-flat");
    let mut options = HashMap::from([
        (
            "global-index.vector.index-columns".into(),
            "embedding".into(),
        ),
        (
            "fields.embedding.global-index.vector.index-type".into(),
            "ivf-flat".into(),
        ),
        (
            "fields.embedding.global-index.vector.index-options".into(),
            r#"{"metric":"cosine"}"#.into(),
        ),
    ]);
    builder.with_options(options.clone());
    assert_eq!(
        builder
            .configured_options("embedding", field)
            .unwrap()
            .1
            .native_options["metric"],
        "inner_product"
    );
    options.insert("ivf-flat.metric".into(), "l2".into());
    builder.with_options(options);
    assert_eq!(
        builder
            .configured_options("embedding", field)
            .unwrap()
            .1
            .native_options["metric"],
        "inner_product"
    );
    builder.with_options(HashMap::from([("ivf-flat.metric".into(), "l2".into())]));
    assert_eq!(
        builder
            .configured_options("embedding", field)
            .unwrap()
            .1
            .native_options["metric"],
        "l2"
    );
}

fn plan(entries: Vec<ManifestEntry>, rows_per_shard: i64) -> Result<Vec<VindexIndexShard>> {
    plan_with_indexed(entries, rows_per_shard, &[])
}

fn plan_with_indexed(
    entries: Vec<ManifestEntry>,
    rows_per_shard: i64,
    indexed: &[RowRange],
) -> Result<Vec<VindexIndexShard>> {
    let table = test_table(table_options(&rows_per_shard.to_string()));
    let core = CoreOptions::new(table.schema().options());
    plan_vindex_shards(
        table.location(),
        table.schema().partition_keys(),
        table.schema().fields(),
        &core,
        1,
        entries,
        rows_per_shard,
        indexed,
    )
}

#[test]
fn test_planner_splits_single_file_across_shards() {
    let shards = plan(vec![manifest_entry(data_file("a", Some(0), 25))], 10).unwrap();

    assert_eq!(
        shards
            .iter()
            .map(|s| (s.row_range_start, s.row_range_end))
            .collect::<Vec<_>>(),
        vec![(0, 9), (10, 19), (20, 24)]
    );
}

#[test]
fn test_planner_rejects_missing_first_row_id() {
    let err = plan(vec![manifest_entry(data_file("a", None, 5))], 10)
        .expect_err("missing first_row_id should fail");
    assert!(
        matches!(err, Error::DataInvalid { message, .. } if message.contains("missing first_row_id"))
    );
}

#[test]
fn test_validate_vector_field_accepts_array_float() {
    let field = DataField::new(
        0,
        "embedding".to_string(),
        DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
    );
    assert!(validate_vector_field(&field).is_ok());
}

fn vector_batch(rows: Vec<Option<Vec<Option<f32>>>>, row_ids: Vec<Option<i64>>) -> RecordBatch {
    let mut vector_builder = ListBuilder::new(Float32Builder::new());
    for row in rows {
        match row {
            Some(values) => {
                for value in values {
                    match value {
                        Some(value) => vector_builder.values().append_value(value),
                        None => vector_builder.values().append_null(),
                    }
                }
                vector_builder.append(true);
            }
            None => vector_builder.append(false),
        }
    }
    let mut row_id_builder = Int64Builder::new();
    for row_id in row_ids {
        match row_id {
            Some(value) => row_id_builder.append_value(value),
            None => row_id_builder.append_null(),
        }
    }
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new(
            "embedding",
            ArrowDataType::List(Arc::new(ArrowField::new(
                "item",
                ArrowDataType::Float32,
                true,
            ))),
            true,
        ),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(vector_builder.finish()) as ArrayRef,
            Arc::new(row_id_builder.finish()) as ArrayRef,
        ],
    )
    .unwrap()
}

fn extract_vectors_from_batches(
    batches: &[RecordBatch],
    index_column: &str,
    dimension: i32,
    row_range_start: i64,
    expected_row_count: i64,
) -> Result<Vec<f32>> {
    let dimension = usize::try_from(dimension).map_err(|e| Error::DataInvalid {
        message: format!("Invalid vindex dimension: {dimension}"),
        source: Some(Box::new(e)),
    })?;
    let mut expected_row_id = row_range_start;
    let mut vectors = Vec::new();
    for batch in batches {
        vectors.extend_from_slice(
            &validate_vector_batch(batch, index_column, dimension, &mut expected_row_id)?.values,
        );
    }
    if expected_row_id - row_range_start != expected_row_count {
        return Err(Error::DataInvalid {
            message: format!(
                "vindex vector extraction expected {expected_row_count} rows, got {}",
                expected_row_id - row_range_start
            ),
            source: None,
        });
    }
    Ok(vectors)
}

#[test]
fn test_extract_vectors_accepts_list_float32_and_row_ids() {
    let batch = vector_batch(
        vec![
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0), Some(4.0)]),
        ],
        vec![Some(10), Some(11)],
    );

    let vectors = extract_vectors_from_batches(&[batch], "embedding", 2, 10, 2).unwrap();

    assert_eq!(vectors, vec![1.0, 2.0, 3.0, 4.0]);
}

#[test]
fn test_ranged_vector_validation_accepts_gaps_across_batches() {
    let ranges = vec![RowRange::new(10, 11), RowRange::new(15, 16)];
    let batches = [
        vector_batch(
            vec![
                Some(vec![Some(1.0), Some(2.0)]),
                Some(vec![Some(3.0), Some(4.0)]),
            ],
            vec![Some(10), Some(11)],
        ),
        vector_batch(
            vec![
                Some(vec![Some(5.0), Some(6.0)]),
                Some(vec![Some(7.0), Some(8.0)]),
            ],
            vec![Some(15), Some(16)],
        ),
    ];
    let mut range_index = 0;
    let mut expected_row_id = ranges[0].from();

    for batch in &batches {
        validate_vector_batch_ranges(
            batch,
            "embedding",
            2,
            &ranges,
            &mut range_index,
            &mut expected_row_id,
        )
        .unwrap();
    }

    assert_eq!(range_index, ranges.len());
    assert_eq!(expected_row_id, 17);
}

#[test]
fn test_ranged_vector_validation_rejects_bad_row_ids() {
    let ranges = vec![RowRange::new(10, 11), RowRange::new(15, 16)];
    for row_ids in [
        vec![Some(10), Some(10)],
        vec![Some(10), Some(15)],
        vec![Some(9), Some(10)],
        vec![Some(10), Some(11), Some(16), Some(15)],
        vec![Some(10), Some(11), Some(15), Some(16), Some(17)],
    ] {
        let rows = row_ids.len();
        let batch = vector_batch(vec![Some(vec![Some(1.0), Some(2.0)]); rows], row_ids);
        let mut range_index = 0;
        let mut expected_row_id = ranges[0].from();
        assert!(validate_vector_batch_ranges(
            &batch,
            "embedding",
            2,
            &ranges,
            &mut range_index,
            &mut expected_row_id,
        )
        .is_err());
    }
}

#[test]
fn test_extract_vectors_rejects_dimension_mismatch() {
    let batch = vector_batch(vec![Some(vec![Some(1.0)])], vec![Some(0)]);

    let err = extract_vectors_from_batches(&[batch], "embedding", 2, 0, 1)
        .expect_err("dimension mismatch should fail");

    assert!(
        matches!(err, Error::DataInvalid { message, .. } if message.contains("dimension mismatch"))
    );
}

#[test]
fn test_extract_vectors_handles_sliced_list_offsets() {
    let batch = vector_batch(
        vec![
            Some(vec![None, Some(0.0)]),
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0), Some(4.0)]),
        ],
        vec![Some(9), Some(10), Some(11)],
    )
    .slice(1, 2);

    let vectors = extract_vectors_from_batches(&[batch], "embedding", 2, 10, 2).unwrap();

    assert_eq!(vectors, vec![1.0, 2.0, 3.0, 4.0]);
}

#[test]
fn test_extract_vectors_handles_sliced_fixed_size_list() {
    let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), 2);
    for row in [[0.0, 0.0], [1.0, 2.0], [3.0, 4.0]] {
        vectors.values().append_slice(&row);
        vectors.append(true);
    }
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new(
            "embedding",
            ArrowDataType::FixedSizeList(
                Arc::new(ArrowField::new("item", ArrowDataType::Float32, true)),
                2,
            ),
            true,
        ),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(vectors.finish()) as ArrayRef,
            Arc::new(Int64Array::from(vec![9, 10, 11])) as ArrayRef,
        ],
    )
    .unwrap()
    .slice(1, 2);

    let vectors = extract_vectors_from_batches(&[batch], "embedding", 2, 10, 2).unwrap();

    assert_eq!(vectors, vec![1.0, 2.0, 3.0, 4.0]);
}

#[test]
fn test_training_sample_count_and_indexes_match_java() {
    assert_eq!(checked_training_vector_count(10, 0.01).unwrap(), 1);
    assert_eq!(checked_training_vector_count(10, 0.25).unwrap(), 3);
    assert_eq!(checked_training_vector_count(10, 1.0).unwrap(), 10);
    assert_eq!(checked_training_vector_count(3, 0.9).unwrap(), 3);
    assert_eq!(
        (0..4)
            .map(|sample| checked_training_sample_index(sample, 10, 4).unwrap())
            .collect::<Vec<_>>(),
        vec![0, 2, 5, 7]
    );
    assert!(checked_vector_bytes(usize::MAX, 2).is_err());
    assert!(checked_training_sample_index(usize::MAX, usize::MAX, 1).is_err());
}

fn test_table_with_io(file_io: FileIO, table_path: &str, schema: Schema) -> Table {
    Table::new(
        file_io,
        Identifier::new("default", "test_table"),
        table_path.to_string(),
        TableSchema::new(0, &schema),
        None,
    )
}

fn vindex_schema_builder(options: HashMap<String, String>) -> crate::spec::SchemaBuilder {
    Schema::builder()
        .option("write-only", "true")
        .column("id", DataType::Int(IntType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .options(options)
}

fn vindex_e2e_options(rows_per_shard: &str) -> HashMap<String, String> {
    let mut options = table_options(rows_per_shard);
    // A small, valid IVF config so the (optional) native build can run; the
    // no-op/incremental fix is exercised before or independently of it.
    options.insert("ivf-flat.dimension".to_string(), "2".to_string());
    options.insert("ivf-flat.nlist".to_string(), "2".to_string());
    options
}

fn vindex_e2e_table(table_path: &str, rows_per_shard: &str) -> Table {
    test_table_with_io(
        FileIOBuilder::new("memory").build().unwrap(),
        table_path,
        vindex_schema_builder(vindex_e2e_options(rows_per_shard))
            .build()
            .unwrap(),
    )
}

async fn setup_dirs(file_io: &FileIO, table_path: &str) {
    file_io
        .mkdirs(&format!("{table_path}/snapshot/"))
        .await
        .unwrap();
    file_io
        .mkdirs(&format!("{table_path}/manifest/"))
        .await
        .unwrap();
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
    .unwrap()
}

async fn write_vectors(table: &Table, ids: Vec<i32>, vectors: Vec<Vec<f32>>) {
    let mut table_write = TableWrite::new(table, "test-user".to_string()).unwrap();
    table_write
        .write_arrow_batch(&build_vector_batch(ids, vectors))
        .await
        .unwrap();
    let messages = table_write.prepare_commit().await.unwrap();
    TableCommit::new(table.clone(), "test-user".to_string())
        .commit(messages)
        .await
        .unwrap();
}

#[tokio::test]
async fn planned_global_index_validates_dimension_before_empty_snapshot() {
    let path = "memory:/planned_global_index_empty_dimension";
    let table = vindex_e2e_table(path, "2");
    setup_dirs(table.file_io(), path).await;
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding")
        .with_options(HashMap::from([(
            "ivf-flat.dimension".into(),
            (i32::MAX as u64 + 1).to_string(),
        )]));
    for error in [
        builder.plan().await.unwrap_err(),
        builder.build().await.unwrap_err(),
    ] {
        assert!(error.to_string().contains("dimension is too large"));
    }
}

#[tokio::test]
async fn planned_global_index_shards_keep_snapshot_schema_and_physical_coverage() {
    let path = "memory:/planned_global_index_shards";
    let mut options = vindex_e2e_options("2");
    options.insert("ivf-flat.nlist".into(), "1".into());
    options.insert("deletion-vectors.enabled".into(), "true".into());
    let table = test_table_with_io(
        FileIOBuilder::new("memory").build().unwrap(),
        path,
        vindex_schema_builder(options).build().unwrap(),
    );
    setup_dirs(table.file_io(), path).await;
    write_vectors(&table, vec![1, 2, 3, 4], vec![vec![1., 0.]; 4]).await;
    let write = table.new_write_builder();
    write
        .new_commit()
        .commit(
            write
                .new_update()
                .unwrap()
                .delete_by_row_id(vec![1])
                .await
                .unwrap(),
        )
        .await
        .unwrap();
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding");
    let plan = builder.plan().await.unwrap();
    let snapshot_id = plan.snapshot_id().unwrap();
    let plan: crate::table::GlobalIndexBuildPlan =
        serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    let shards = plan.shards();
    assert_eq!(
        shards.iter().map(|s| s.row_range()).collect::<Vec<_>>(),
        vec![RowRange::new(0, 1), RowRange::new(2, 3)]
    );
    assert!(shards
        .iter()
        .all(|shard| shard.snapshot_id() == snapshot_id));
    write_vectors(&table, vec![5, 6], vec![vec![0., 1.]; 2]).await;
    // Changing the builder after planning cannot change a worker's source or field.
    builder
        .with_index_column("id")
        .with_options(HashMap::from([("ivf-flat.dimension".into(), "999".into())]));
    let messages = builder.build_shard(&shards[0]).await.unwrap();
    assert_eq!(messages.len(), 1);
    let file = &messages[0].new_index_files[0];
    assert_eq!(
        file.row_count, 2,
        "deleted vectors remain in physical build coverage"
    );
    let meta = file.global_index_meta.as_ref().unwrap();
    assert_eq!(
        (
            meta.row_range_start,
            meta.row_range_end,
            meta.index_field_id
        ),
        (0, 1, 1)
    );
    assert_eq!(
        latest_vindex_index_files(&table).await.len(),
        0,
        "workers do not commit"
    );
    assert_eq!(
        table
            .file_io()
            .list_status(&format!("{path}/index/"))
            .await
            .unwrap()
            .iter()
            .filter(|status| status.path.contains("vector-ivf-flat-global-index-"))
            .count(),
        1,
        "one task must not build another shard or later append"
    );
    write.new_commit().commit(messages).await.unwrap();
    let plan = table
        .new_global_index_build_builder()
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding")
        .plan()
        .await
        .unwrap();
    assert_eq!(
        plan.shards()
            .iter()
            .map(|s| s.row_range())
            .collect::<Vec<_>>(),
        vec![RowRange::new(2, 3), RowRange::new(4, 5)]
    );
}

#[tokio::test]
async fn planned_global_index_shards_recheck_worker_authorization_and_table_identity() {
    let path = "memory:/planned_global_index_authorization";
    let table = vindex_e2e_table(path, "2");
    setup_dirs(table.file_io(), path).await;
    write_vectors(&table, vec![1, 2], vec![vec![1., 0.]; 2]).await;
    let plan = table
        .new_global_index_build_builder()
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding")
        .plan()
        .await
        .unwrap();
    let shard = &plan.shards()[0];
    let denied = table.copy_with_options(HashMap::from([(
        "query-auth.enabled".into(),
        "true".into(),
    )]));
    let error = denied
        .new_global_index_build_builder()
        .build_shard(shard)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("query-auth"));
    let other = vindex_e2e_table("memory:/different_table", "2");
    let error = other
        .new_global_index_build_builder()
        .build_shard(shard)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("different table"));
}

#[tokio::test]
async fn vector_build_with_deletion_vectors_preserves_physical_coverage() {
    for granule in [false, true] {
        for deleted in [vec![0, 2], vec![0, 1, 2, 3]] {
            let path = format!("memory:/vector_build_dv_{granule}_{}", deleted.len());
            let mut options = vindex_e2e_options("10");
            options.insert("ivf-flat.metric".into(), "l2".into());
            options.insert("deletion-vectors.enabled".into(), "true".into());
            options.insert("vindex.build.granule.enabled".into(), granule.to_string());
            let table = test_table_with_io(
                FileIOBuilder::new("memory").build().unwrap(),
                &path,
                vindex_schema_builder(options).build().unwrap(),
            );
            setup_dirs(table.file_io(), &path).await;
            write_vectors(
                &table,
                vec![1, 2, 3, 4],
                vec![vec![1., 0.], vec![0., 1.], vec![1., 1.], vec![2., 2.]],
            )
            .await;
            let writer = table.new_write_builder();
            let delete = writer.new_update().unwrap();
            writer
                .new_commit()
                .commit(delete.delete_by_row_id(deleted.clone()).await.unwrap())
                .await
                .unwrap();
            let mut builder = table.new_global_index_build_builder();
            builder
                .with_index_type(IVF_FLAT_IDENTIFIER)
                .with_index_column("embedding");
            let messages = builder.build().await.unwrap();
            let files = messages
                .iter()
                .flat_map(|m| &m.new_index_files)
                .collect::<Vec<_>>();
            assert_eq!(files.len(), 1);
            assert_eq!(files[0].row_count, 4);
            let meta = files[0].global_index_meta.as_ref().unwrap();
            assert_eq!((meta.row_range_start, meta.row_range_end), (0, 3));
            writer.new_commit().commit(messages).await.unwrap();
            let result = table
                .new_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vector(vec![1., 1.])
                .with_limit(10)
                .with_options(HashMap::from([("ivf.nprobe".into(), "10".into())]))
                .execute()
                .await
                .unwrap();
            let mut ids = result.row_ids().unwrap().row_ids.clone();
            ids.sort_unstable();
            assert_eq!(
                ids,
                if deleted.len() == 2 {
                    vec![1, 3]
                } else {
                    vec![]
                }
            );
            // The closest physical vector (row 2) is deleted. Top-K must
            // continue to a live candidate rather than return an empty result.
            for data_evolution in [true, false] {
                let view = table.copy_with_options(HashMap::from([(
                    "data-evolution.enabled".into(),
                    data_evolution.to_string(),
                )]));
                let result = view
                    .new_vector_search_builder()
                    .with_vector_column("embedding")
                    .with_query_vector(vec![1., 1.])
                    .with_limit(1)
                    .with_options(HashMap::from([("ivf.nprobe".into(), "10".into())]))
                    .execute()
                    .await
                    .unwrap();
                assert_eq!(
                    result.row_ids().unwrap().row_ids,
                    if deleted.len() == 2 { vec![1] } else { vec![] }
                );
            }
            assert!(builder.build().await.unwrap().is_empty());

            write_vectors(&table, vec![5, 6], vec![vec![3., 3.], vec![4., 4.]]).await;
            let messages = builder.build().await.unwrap();
            let file = &messages[0].new_index_files[0];
            assert_eq!(file.row_count, 2);
            let meta = file.global_index_meta.as_ref().unwrap();
            assert_eq!((meta.row_range_start, meta.row_range_end), (4, 5));
            writer
                .new_commit()
                .commit(delete.delete_by_row_id(vec![1, 4]).await.unwrap())
                .await
                .unwrap();
            writer.new_commit().commit(messages).await.unwrap();
            let result = table
                .new_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vector(vec![1., 1.])
                .with_limit(10)
                .with_options(HashMap::from([("ivf.nprobe".into(), "10".into())]))
                .execute()
                .await
                .unwrap();
            let mut ids = result.row_ids().unwrap().row_ids.clone();
            ids.sort_unstable();
            assert_eq!(
                ids,
                if deleted.len() == 2 {
                    vec![3, 5]
                } else {
                    vec![5]
                }
            );
            assert!(builder.build().await.unwrap().is_empty());
        }
    }
}

/// Commit a synthetic vindex `IndexFileMeta` covering `[start, end]` for
/// `field_id` directly into the index manifest, without invoking the native
/// builder. Mirrors the BTree tests so the incremental gap logic can
/// be exercised without a trained vector index. Writes the same `index_type`
/// (`ivf-flat`) the builder-under-test uses, so the gap helper matches it.
async fn commit_synthetic_vindex_index(table: &Table, field_id: i32, start: i64, end: i64) {
    let synthetic = IndexFileMeta {
        index_type: IVF_FLAT_IDENTIFIER.to_string(),
        file_name: format!("vector-ivf-flat-synthetic-{start}-{end}.index"),
        file_size: 1,
        row_count: end - start + 1,
        deletion_vectors_ranges: None,
        external_path: None,
        global_index_meta: Some(GlobalIndexMeta {
            row_range_start: start,
            row_range_end: end,
            index_field_id: field_id,
            extra_field_ids: None,
            source_meta: None,
            index_meta: None,
        }),
    };
    let mut message = CommitMessage::new(BinaryRow::new(0).to_serialized_bytes(), 0, vec![]);
    message.new_index_files = vec![synthetic];
    TableCommit::new(table.clone(), "test-user".to_string())
        .commit(vec![message])
        .await
        .unwrap();
}

async fn latest_vindex_index_files(table: &Table) -> Vec<IndexFileMeta> {
    let snapshot_manager =
        SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let snapshot = snapshot_manager
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let Some(index_manifest_name) = snapshot.index_manifest() else {
        return Vec::new();
    };
    IndexManifest::read(
        table.file_io(),
        &snapshot_manager.manifest_path(index_manifest_name),
    )
    .await
    .unwrap()
    .into_iter()
    .filter(|entry| {
        entry.kind == FileKind::Add && entry.index_file.index_type == IVF_FLAT_IDENTIFIER
    })
    .map(|entry| entry.index_file)
    .collect()
}

/// Row-id coverage of the committed data files, read back from the data
/// manifest (never hard-coded) and merged into contiguous ranges. Mirrors
/// how `execute` gathers `manifest_entries`.
async fn data_row_id_coverage(table: &Table) -> Vec<RowRange> {
    let snapshot_manager =
        SnapshotManager::new(table.file_io().clone(), table.location().to_string());
    let snapshot = snapshot_manager
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let entries = table
        .new_read_builder()
        .new_scan()
        .with_scan_all_files()
        .plan_manifest_entries(&snapshot)
        .await
        .unwrap();
    let ranges = entries
        .iter()
        .filter(|entry| *entry.kind() == FileKind::Add)
        .filter_map(|entry| {
            entry
                .file()
                .row_id_range()
                .map(|(start, end)| RowRange::new(start, end))
        })
        .collect::<Vec<_>>();
    crate::table::merge_row_ranges(ranges)
}

/// Second build with the whole coverage already indexed must be a clean
/// no-op (returns 0), not an overlap error. Reaches `Ok(0)` before the
/// native build, so it runs in CI without a trained index. This is the core
/// bug fix: today the second call errors with the overlap message.
#[tokio::test]
async fn vindex_second_build_without_new_data_is_noop() {
    let table_path = "memory:/test_vindex_second_build_noop";
    let table = vindex_e2e_table(table_path, "10");
    setup_dirs(table.file_io(), table_path).await;

    write_vectors(&table, vec![1, 2], vec![vec![1.0, 0.0], vec![0.0, 1.0]]).await;
    write_vectors(&table, vec![3], vec![vec![1.0, 1.0]]).await;

    // Fully index the coverage via a synthetic manifest entry.
    let coverage = data_row_id_coverage(&table).await;
    assert_eq!(coverage.len(), 1, "data must be one contiguous range");
    let field_id = find_index_field(&table, "embedding").unwrap().id();
    commit_synthetic_vindex_index(&table, field_id, coverage[0].from(), coverage[0].to()).await;

    let names_before = latest_vindex_index_files(&table)
        .await
        .iter()
        .map(|f| f.file_name.clone())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(!names_before.is_empty());

    let built = table
        .new_global_index_build_builder()
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding")
        .execute()
        .await
        .unwrap();
    assert_eq!(built, 0, "fully-indexed table must build nothing on re-run");

    let names_after = latest_vindex_index_files(&table)
        .await
        .iter()
        .map(|f| f.file_name.clone())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        names_before, names_after,
        "re-run must not add or remove index manifest entries"
    );
}

/// Real end-to-end incremental build. `paimon-vindex-core` is pure Rust and
/// trains/serializes an IVF-flat index in CI without a native lib, so this
/// asserts SUCCESS end-to-end (mirroring btree's incremental test): build #1
/// indexes the initial rows, an appended batch is indexed by build #2, every
/// new index file's row range lies entirely in the appended gap `[n, ..]`
/// (`n` derived from the manifest, never hard-coded), and build-#1's index
/// files are retained untouched (append-only). No overlap error, no tolerated
/// native-build failure -- the build must actually succeed.
#[tokio::test]
async fn vindex_incremental_build_indexes_only_new_rows() {
    let table_path = "memory:/test_vindex_incremental";
    let table = vindex_e2e_table(table_path, "10");
    setup_dirs(table.file_io(), table_path).await;

    // Build #1 over the initial batch via a real end-to-end build.
    write_vectors(
        &table,
        vec![1, 2, 3],
        vec![vec![1.0, 0.0], vec![0.0, 1.0], vec![1.0, 1.0]],
    )
    .await;
    let first_built = table
        .new_global_index_build_builder()
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding")
        .with_options(HashMap::from([(
            "ivf-flat.train.sample-ratio".to_string(),
            "0.9".to_string(),
        )]))
        .execute()
        .await
        .unwrap();
    assert!(first_built > 0, "first build must index the initial rows");

    // First appended row-id, derived from the data manifest (never hard-coded).
    let indexed_coverage = data_row_id_coverage(&table).await;
    assert_eq!(indexed_coverage.len(), 1);
    let n = indexed_coverage[0].to() + 1;

    let first_names = latest_vindex_index_files(&table)
        .await
        .iter()
        .map(|f| f.file_name.clone())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(first_names.len(), 1, "one shard must write one index file");

    // Append a second batch (new row-ids [n..]).
    write_vectors(
        &table,
        vec![4, 5, 6],
        vec![vec![2.0, 0.0], vec![0.0, 2.0], vec![2.0, 2.0]],
    )
    .await;

    // End-to-end: build #2 must SUCCEED and index the appended rows.
    let second_built = table
        .new_global_index_build_builder()
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding")
        .with_options(HashMap::from([(
            "vindex.build.granule.enabled".to_string(),
            "false".to_string(),
        )]))
        .execute()
        .await
        .unwrap();
    assert!(second_built > 0, "appended rows must be indexed");

    let all_files = latest_vindex_index_files(&table).await;
    let all_names = all_files
        .iter()
        .map(|f| f.file_name.clone())
        .collect::<std::collections::BTreeSet<_>>();

    // Every build-#1 file is still present (append-only, no rewrite/delete).
    assert!(
        first_names.iter().all(|name| all_names.contains(name)),
        "build #1 index files must be retained untouched"
    );

    // Every build-#2 file covers only the appended gap [n, ..], never the
    // already-indexed prefix.
    let new_files = all_files
        .iter()
        .filter(|f| !first_names.contains(&f.file_name))
        .collect::<Vec<_>>();
    assert!(!new_files.is_empty(), "build #2 must add new index files");
    for file in new_files {
        let meta = file
            .global_index_meta
            .as_ref()
            .expect("global index meta on new vindex file");
        assert!(
            meta.row_range_start >= n,
            "new index file range must start at or after {n}, got [{}, {}]",
            meta.row_range_start,
            meta.row_range_end
        );
    }
}

#[tokio::test]
async fn vindex_small_training_sample_preserves_tail_cluster_recall() {
    let table_path = "memory:/test_vindex_small_sample_recall";
    let mut options = table_options("1000");
    for (key, value) in [
        ("ivf-sq.dimension", "1"),
        ("ivf-sq.nlist", "1"),
        ("ivf-sq.metric", "l2"),
        ("ivf-sq.train.sample-ratio", "0.1"),
    ] {
        options.insert(key.to_string(), value.to_string());
    }
    let table = test_table_with_io(
        FileIOBuilder::new("memory").build().unwrap(),
        table_path,
        vindex_schema_builder(options).build().unwrap(),
    );
    setup_dirs(table.file_io(), table_path).await;
    write_vectors(
        &table,
        (0..1000).collect(),
        (0..1000)
            .map(|id| {
                vec![if id < 450 {
                    0.0
                } else if id < 900 {
                    1.0
                } else {
                    100.0
                }]
            })
            .collect(),
    )
    .await;
    assert_eq!(
        table
            .new_global_index_build_builder()
            .with_index_type(crate::vindex::IVF_SQ_IDENTIFIER)
            .with_index_column("embedding")
            .execute()
            .await
            .unwrap(),
        1
    );

    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![100.0])
        .with_limit(10)
        .with_options(HashMap::from([(
            "ivf-sq.nprobe".to_string(),
            "1".to_string(),
        )]))
        .execute()
        .await
        .unwrap();
    let row_ids = &result.row_ids().unwrap().row_ids;
    assert_eq!(row_ids.len(), 10);
    // Equal-distance IDs need not have a stable order; all hits must be in the tail cluster.
    assert!(
        row_ids.iter().all(|row_id| (900..1000).contains(row_id)),
        "{result:?}"
    );
}

/// Every eighth data file holds a cluster the other files do not. With 4,096 one-page
/// files the granule planner reads 512 of them first, one per stratum of eight, so a
/// fixed position in the stratum would train without ever seeing that cluster.
#[tokio::test]
async fn vindex_granule_training_sees_file_periodic_cluster() {
    const FILES: usize = 4_096;
    const ROWS_PER_FILE: usize = 256;
    let table_path = "memory:/test_vindex_granule_periodic_cluster";
    let mut options = table_options("2000000");
    for (key, value) in [
        ("ivf-sq.dimension", "1"),
        ("ivf-sq.nlist", "1"),
        ("ivf-sq.metric", "l2"),
        ("target-file-size", "1b"),
    ] {
        options.insert(key.to_string(), value.to_string());
    }
    let table = test_table_with_io(
        FileIOBuilder::new("memory").build().unwrap(),
        table_path,
        vindex_schema_builder(options).build().unwrap(),
    );
    setup_dirs(table.file_io(), table_path).await;
    let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
    for file in 0..FILES {
        let value = if file % 8 == 7 {
            100.0
        } else {
            (file % 2) as f32
        };
        let first_id = (file * ROWS_PER_FILE) as i32;
        table_write
            .write_arrow_batch(&build_vector_batch(
                (first_id..first_id + ROWS_PER_FILE as i32).collect(),
                vec![vec![value]; ROWS_PER_FILE],
            ))
            .await
            .unwrap();
    }
    let messages = table_write.prepare_commit().await.unwrap();
    TableCommit::new(table.clone(), "test-user".to_string())
        .commit(messages)
        .await
        .unwrap();

    assert_eq!(
        table
            .new_global_index_build_builder()
            .with_index_type(crate::vindex::IVF_SQ_IDENTIFIER)
            .with_index_column("embedding")
            .execute()
            .await
            .unwrap(),
        1
    );

    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![100.0])
        .with_limit(10)
        .with_options(HashMap::from([(
            "ivf-sq.nprobe".to_string(),
            "1".to_string(),
        )]))
        .execute()
        .await
        .unwrap();
    let row_ids = &result.row_ids().unwrap().row_ids;
    assert_eq!(row_ids.len(), 10);
    // Equal-distance IDs need not have a stable order; all hits must be in the periodic cluster.
    assert!(
        row_ids
            .iter()
            .all(|row_id| (*row_id as usize / ROWS_PER_FILE) % 8 == 7),
        "{result:?}"
    );
}

#[tokio::test]
async fn vindex_granule_training_sees_one_oversized_row_group() {
    use crate::arrow::format::parquet::parquet_granules;
    use parquet::arrow::AsyncArrowWriter;
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;

    const FILES: usize = 4_096;
    const SMALL_ROWS: usize = 128;
    const LARGE_ROWS: usize = 524_288;
    let total_rows = (FILES - 1) * SMALL_ROWS + LARGE_ROWS;
    // Reuse physical file contents; logical row IDs are assigned by the commit.
    let mut contents = Vec::new();
    for (rows, value) in [(SMALL_ROWS, 0.0), (SMALL_ROWS, 1.0), (LARGE_ROWS, 100.0)] {
        let batch = build_vector_batch((0..rows as i32).collect(), vec![vec![value]; rows]);
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows))
            .set_offset_index_disabled(true)
            .set_dictionary_enabled(false)
            .set_compression(Compression::UNCOMPRESSED)
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            AsyncArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).await.unwrap();
        writer.close().await.unwrap();
        contents.push(bytes::Bytes::from(bytes));
    }

    // The control uses full spill. Three real snapshot identities exercise the
    // production seed derivation, without adding a seed override to the builder.
    for (granule_enabled, snapshots) in [(false, 1), (true, 1), (true, 2), (true, 3)] {
        let table_path = format!("memory:/oversized_granule_{granule_enabled}_{snapshots}");
        let mut options = table_options("2000000");
        for (key, value) in [
            ("ivf-sq.dimension", "1"),
            ("ivf-sq.nlist", "1"),
            ("ivf-sq.metric", "l2"),
        ] {
            options.insert(key.to_string(), value.to_string());
        }
        let table = test_table_with_io(
            FileIOBuilder::new("memory").build().unwrap(),
            &table_path,
            vindex_schema_builder(options).build().unwrap(),
        );
        setup_dirs(table.file_io(), &table_path).await;
        let mut files = Vec::new();
        for index in 0..FILES {
            let large = index == FILES - 1;
            let bytes = &contents[if large { 2 } else { index % 2 }];
            let name = format!("data-{index:04}.parquet");
            table
                .file_io()
                .new_output(&format!("{table_path}/bucket-0/{name}"))
                .unwrap()
                .write(bytes.clone())
                .await
                .unwrap();
            let mut file = data_file(
                &name,
                None,
                if large { LARGE_ROWS } else { SMALL_ROWS } as i64,
            );
            file.file_size = bytes.len() as i64;
            file.file_source = Some(0); // APPEND: the commit assigns row IDs.
            files.push(file);
        }
        for group in files.chunks(FILES.div_ceil(snapshots)) {
            TableCommit::new(table.clone(), "test-user".to_string())
                .commit(vec![CommitMessage::new(
                    BinaryRow::new(0).to_serialized_bytes(),
                    0,
                    group.to_vec(),
                )])
                .await
                .unwrap();
        }
        let snapshot = SnapshotManager::new(table.file_io().clone(), table_path.clone())
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.id(), snapshots as i64);
        let entries = table
            .new_read_builder()
            .new_scan()
            .with_scan_all_files()
            .plan_manifest_entries(&snapshot)
            .await
            .unwrap();
        let large_file = entries
            .iter()
            .find(|entry| entry.file().row_count == LARGE_ROWS as i64)
            .unwrap()
            .file();
        let (large_start, large_end) = large_file.row_id_range().unwrap();
        let input = table
            .file_io()
            .new_input(&large_file.data_file_path(&format!("{table_path}/bucket-0")))
            .unwrap();
        let (physical_granules, has_offset_index) = parquet_granules(
            Box::new(input.reader().await.unwrap()),
            large_file.file_size as u64,
            "embedding",
            true,
        )
        .await
        .unwrap();
        assert!(!has_offset_index);
        assert_eq!(physical_granules.len(), 1);
        assert_eq!(physical_granules[0].row_count, LARGE_ROWS as i64);

        let mut builder =
            super::VindexIndexBuildBuilder::new(&table, crate::vindex::IVF_SQ_IDENTIFIER);
        builder
            .with_index_column("embedding")
            .with_options(HashMap::from([(
                "vindex.build.granule.enabled".to_string(),
                granule_enabled.to_string(),
            )]));
        if granule_enabled {
            let shards = plan_vindex_shards(
                table.location(),
                table.schema().partition_keys(),
                table.schema().fields(),
                &CoreOptions::new(table.schema().options()),
                snapshot.id(),
                entries,
                2_000_000,
                &[],
            )
            .unwrap();
            assert_eq!(shards.len(), 1);
            let plan = builder
                .plan_granules(&shards[0], "embedding", total_rows, 65_536)
                .await
                .unwrap();
            // The independently trained cluster occupies half the logical rows
            // and projected bytes, so selecting it must trigger the byte gate.
            assert!(plan.rest.is_empty(), "snapshot {}", snapshot.id());
            assert_eq!(plan.first, vec![RowRange::new(0, total_rows as i64 - 1)]);
        }
        assert_eq!(
            table
                .new_global_index_build_builder()
                .with_index_column("embedding")
                .with_index_type(crate::vindex::IVF_SQ_IDENTIFIER)
                .with_options(HashMap::from([(
                    "vindex.build.granule.enabled".to_string(),
                    granule_enabled.to_string()
                )]))
                .execute()
                .await
                .unwrap(),
            1
        );
        let result = table
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![100.0])
            .with_limit(10)
            .with_options(HashMap::from([(
                "ivf-sq.nprobe".to_string(),
                "1".to_string(),
            )]))
            .execute()
            .await
            .unwrap();
        let row_ids = &result.row_ids().unwrap().row_ids;
        assert_eq!(row_ids.len(), 10);
        assert!(
            row_ids
                .iter()
                .all(|row| (large_start as u64..=large_end as u64).contains(row)),
            "granule={granule_enabled}, snapshot={snapshots}: {result:?}"
        );
    }
}

#[tokio::test]
async fn vindex_upload_failure_preserves_committed_index() {
    use crate::io::multipart_test::{Fault, MultipartProvider};

    for fault in [Fault::Part, Fault::Close] {
        // A small backend part limit makes the tiny test index use multipart.
        let provider = MultipartProvider::new(128);
        let table_path = "memory:/test_vindex_upload_failure";
        let table = test_table_with_io(
            provider.file_io(),
            table_path,
            vindex_schema_builder(vindex_e2e_options("3"))
                .build()
                .unwrap(),
        );
        setup_dirs(table.file_io(), table_path).await;
        write_vectors(
            &table,
            vec![1, 2, 3],
            vec![vec![1.0, 0.0], vec![0.0, 1.0], vec![1.0, 1.0]],
        )
        .await;
        table
            .new_global_index_build_builder()
            .with_index_type(IVF_FLAT_IDENTIFIER)
            .with_index_column("embedding")
            .execute()
            .await
            .unwrap();
        let existing = latest_vindex_index_files(&table).await;
        let old_path = format!("{table_path}/{INDEX_DIR}/{}", existing[0].file_name);
        let mut search = table.new_vector_search_builder();
        search
            .with_vector_column("embedding")
            .with_query_vector(vec![1.0, 0.0])
            .with_limit(1);
        let old_result = search.execute().await.unwrap();
        assert!(!old_result.row_ids().unwrap().row_ids.is_empty());

        write_vectors(&table, vec![4, 5, 6, 7, 8, 9], vec![vec![-1.0, 0.0]; 6]).await;
        let snapshots = SnapshotManager::new(table.file_io().clone(), table_path.to_string());
        let before = snapshots.get_latest_snapshot().await.unwrap().unwrap();
        {
            let mut state = provider.state.lock().unwrap();
            state.fault = fault;
            state.fail_on_index = state.index_writes + 2;
            state.concurrency.clear();
        }
        let error = table
            .new_global_index_build_builder()
            .with_index_type(IVF_FLAT_IDENTIFIER)
            .with_index_column("embedding")
            .execute()
            .await
            .expect_err("injected upload must fail");
        assert!(
            error.to_string().contains("injected multipart failure"),
            "{error}"
        );
        let after = snapshots.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(before.id(), after.id());
        assert_eq!(before.index_manifest(), after.index_manifest());
        assert_eq!(
            search.execute().await.unwrap().row_ids().unwrap().row_ids,
            old_result.row_ids().unwrap().row_ids
        );
        let files = table
            .file_io()
            .list_status(&format!("{table_path}/{INDEX_DIR}/"))
            .await
            .unwrap();
        assert_eq!(
            files.len(),
            1,
            "failed and previously written new shards must be removed"
        );
        assert!(table.file_io().exists(&old_path).await.unwrap());
        let state = provider.state.lock().unwrap();
        assert_eq!(state.concurrency, [8, 8]);
        // The AsyncWrite adapter cannot abort: object deletion leaves the upload
        // for storage lifecycle cleanup. Keep this distinct from committed files.
        assert_eq!(state.uploads.len(), 1);
    }
}

#[tokio::test]
async fn vindex_build_cleans_written_shards_when_later_shard_fails() {
    let table_path = "memory:/test_vindex_abort_written_shard";
    let table = vindex_e2e_table(table_path, "2");
    setup_dirs(table.file_io(), table_path).await;
    write_vectors(
        &table,
        vec![1, 2, 3],
        vec![vec![1.0, 0.0], vec![0.0, 1.0], vec![1.0]],
    )
    .await;

    let error = table
        .new_global_index_build_builder()
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding")
        .execute()
        .await
        .expect_err("the second shard has an invalid vector dimension");

    assert!(error.to_string().contains("dimension mismatch"));
    assert!(table
        .file_io()
        .list_status(&format!("{table_path}/{INDEX_DIR}/"))
        .await
        .unwrap()
        .is_empty());
}

/// A field that already carries a DIFFERENT index type (`diskann`) over an
/// overlapping row range must not block a vindex (`ivf-flat`) build on the
/// same field: the two indexes have distinct identities and coexist. Before
/// the full-identity fix, the overlap guard keyed only on field id + range
/// and spuriously rejected this build with the "overlaps requested row
/// range" error.
#[tokio::test]
async fn vindex_build_coexists_with_different_index_type_on_same_field() {
    let table_path = "memory:/test_vindex_coexist_diff_type";
    let table = vindex_e2e_table(table_path, "10");
    setup_dirs(table.file_io(), table_path).await;

    write_vectors(
        &table,
        vec![1, 2, 3],
        vec![vec![1.0, 0.0], vec![0.0, 1.0], vec![1.0, 1.0]],
    )
    .await;

    // Pre-existing `diskann` index covering the full data range on the SAME
    // field the vindex build will target.
    let coverage = data_row_id_coverage(&table).await;
    assert_eq!(coverage.len(), 1, "data must be one contiguous range");
    let field_id = find_index_field(&table, "embedding").unwrap().id();
    let diskann = IndexFileMeta {
        index_type: "diskann".to_string(),
        file_name: "diskann-synthetic-0.index".to_string(),
        file_size: 1,
        row_count: (coverage[0].to() - coverage[0].from() + 1) as i64,
        deletion_vectors_ranges: None,
        external_path: None,
        global_index_meta: Some(GlobalIndexMeta {
            row_range_start: coverage[0].from(),
            row_range_end: coverage[0].to(),
            index_field_id: field_id,
            extra_field_ids: None,
            source_meta: None,
            index_meta: None,
        }),
    };
    let mut message = CommitMessage::new(BinaryRow::new(0).to_serialized_bytes(), 0, vec![]);
    message.new_index_files = vec![diskann];
    TableCommit::new(table.clone(), "test-user".to_string())
        .commit(vec![message])
        .await
        .unwrap();

    // Building `ivf-flat` on the same field must NOT trip the overlap guard.
    // A native-build failure over the tiny synthetic dataset is tolerated;
    // only the overlap error is forbidden.
    let result = table
        .new_global_index_build_builder()
        .with_index_type(IVF_FLAT_IDENTIFIER)
        .with_index_column("embedding")
        .execute()
        .await;
    match result {
        Ok(_) => {}
        Err(Error::DataInvalid { message, .. }) => {
            assert!(
                    !message.contains("overlaps requested row range"),
                    "vindex build must coexist with a different-type index on the same field; got: {message}"
                );
        }
        Err(other) => panic!("unexpected error from vindex build: {other:?}"),
    }
}

/// Regression: a first build (no existing index) must equal the pre-change
/// full build -- subtracting an empty `indexed` yields full coverage.
#[test]
fn vindex_first_build_indexes_full_coverage() {
    let full = plan(vec![manifest_entry(data_file("a", Some(0), 25))], 10).unwrap();
    let gapped =
        plan_with_indexed(vec![manifest_entry(data_file("a", Some(0), 25))], 10, &[]).unwrap();
    // Empty `indexed` must not alter the shard layout.
    assert_eq!(
        full.iter()
            .map(|s| (s.row_range_start, s.row_range_end))
            .collect::<Vec<_>>(),
        gapped
            .iter()
            .map(|s| (s.row_range_start, s.row_range_end))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        full.iter()
            .map(|s| (s.row_range_start, s.row_range_end))
            .collect::<Vec<_>>(),
        vec![(0, 9), (10, 19), (20, 24)],
        "first build must cover the full row range across shards"
    );
}

/// Planner-level mid-coverage hole, mirroring BTree: with a single
/// shard cell (rows_per_shard large enough to hold all data) the grid never
/// splits, so the only split is the indexed hole itself. An indexed range
/// strictly inside the data coverage must carve the build into exactly the
/// two contiguous segments on either side of the hole -- both bounds pinned,
/// and neither segment may span or touch the hole.
#[test]
fn vindex_plan_splits_gap_around_mid_coverage_indexed_hole() {
    // Data row-ids [0, 9]; one shard cell [0, 99] so the grid never splits.
    let n = 9;
    let hole_start = 4;
    let hole_end = 6;
    let shards = plan_with_indexed(
        vec![manifest_entry(data_file("a", Some(0), n + 1))],
        100,
        &[RowRange::new(hole_start, hole_end)],
    )
    .unwrap();

    let ranges = shards
        .iter()
        .map(|s| (s.row_range_start, s.row_range_end))
        .collect::<Vec<_>>();
    // Exactly the two contiguous segments around the hole.
    assert_eq!(
        ranges,
        vec![(0, hole_start - 1), (hole_end + 1, n)],
        "mid-coverage hole must split into exactly the two segments around it"
    );
    // Every emitted range is contiguous and none spans or touches the hole.
    for (start, end) in &ranges {
        assert!(end >= start, "range must be non-empty: [{start}, {end}]");
        assert!(
            *end < hole_start || *start > hole_end,
            "shard [{start}, {end}] must not overlap indexed hole [{hole_start}, {hole_end}]"
        );
    }
    // Together the shards cover exactly coverage - indexed.
    let expected = exclude_row_ranges(
        &[RowRange::new(0, n)],
        &[RowRange::new(hole_start, hole_end)],
    )
    .into_iter()
    .map(|r| (r.from(), r.to()))
    .collect::<Vec<_>>();
    assert_eq!(
        ranges, expected,
        "shards must cover exactly coverage minus the indexed hole"
    );
}

/// Planner-level incremental prefix. Strengthens
/// `vindex_incremental_build_indexes_only_new_rows`, which asserts only a
/// one-sided lower bound (`row_range_start >= n`): an indexed prefix [0, k]
/// must leave EXACTLY the suffix [k+1, N] on both bounds, split along the
/// shard grid, with nothing re-indexed inside the prefix.
#[test]
fn vindex_plan_incremental_prefix_leaves_suffix() {
    // Data row-ids [0, 24], rows_per_shard = 10 -> cells [0,9],[10,19],[20,29].
    // Indexed prefix [0, 9] fully fills the first cell, so the build must be
    // exactly [10, 19] and [20, 24] (the suffix split along the grid).
    let n = 24;
    let k = 9; // prefix [0, k] == the first full shard cell
    let shards = plan_with_indexed(
        vec![manifest_entry(data_file("a", Some(0), n + 1))],
        10,
        &[RowRange::new(0, k)],
    )
    .unwrap();

    let ranges = shards
        .iter()
        .map(|s| (s.row_range_start, s.row_range_end))
        .collect::<Vec<_>>();
    assert_eq!(
        ranges,
        vec![(k + 1, 19), (20, n)],
        "indexed prefix must leave exactly the suffix, split along the shard grid"
    );
    // Both bounds pinned (this is what the one-sided existing check omits).
    assert_eq!(ranges.first().unwrap().0, k + 1, "suffix must start at k+1");
    assert_eq!(ranges.last().unwrap().1, n, "suffix must end at N");
    // Contiguous, and no shard reaches back into the indexed prefix.
    for pair in ranges.windows(2) {
        assert_eq!(
            pair[1].0,
            pair[0].1 + 1,
            "ranges must be contiguous: {:?} then {:?}",
            pair[0],
            pair[1]
        );
    }
    for (start, end) in &ranges {
        assert!(
            *start > k,
            "shard [{start}, {end}] must not re-index the prefix [0, {k}]"
        );
    }
}

#[path = "sparse_tests.rs"]
mod sparse_tests;

#[path = "centroid_tests.rs"]
mod centroid_tests;

#[path = "multi_vector_tests.rs"]
mod multi_vector_tests;
