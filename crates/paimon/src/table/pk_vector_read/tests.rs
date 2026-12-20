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

use super::*;
use crate::catalog::Identifier;
use crate::io::{FileIO, FileIOBuilder};
use crate::spec::stats::BinaryTableStats;
use crate::spec::{
    BinaryRow, DataField, DataFileMeta, DataType, Datum, FloatType, IntType, Predicate,
    PredicateBuilder, Schema, TableSchema,
};
use crate::table::data_file_reader::DataFileReader;
use crate::table::pk_vector_orchestrator::{PkVectorCandidate, PkVectorSearchSplit};
use crate::table::source::DataSplitBuilder;
use crate::table::vector_scan::Scan;
use crate::table::vector_search_test_utils::{
    build_vindex_segment_bytes, pk_vector_table, vector_search_log_start, vector_search_logs_since,
};
use crate::table::{Table, TableCommit, TableWrite};
use crate::vindex::pkvector::metric::VectorSearchMetric;
use crate::vindex::{DISKANN_IDENTIFIER, IVF_FLAT_IDENTIFIER};
use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use paimon_vindex_core::index::VectorIndexReader as VIndexReader;
use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

fn pk_data_file(name: &str, row_count: i64, first_row_id: Option<i64>) -> DataFileMeta {
    DataFileMeta {
        file_name: name.to_string(),
        file_size: 1,
        row_count,
        min_key: Vec::new(),
        max_key: Vec::new(),
        key_stats: BinaryTableStats::empty(),
        value_stats: BinaryTableStats::empty(),
        min_sequence_number: 0,
        max_sequence_number: 0,
        schema_id: 1,
        level: 0,
        extra_files: Vec::new(),
        creation_time: None,
        delete_row_count: None,
        embedded_index: None,
        file_source: None,
        value_stats_cols: None,
        external_path: None,
        first_row_id,
        write_cols: None,
        column_max_sequence_numbers: None,
    }
}

fn pk_candidate(
    split_index: usize,
    bucket: i32,
    file: &str,
    pos: i64,
    distance: f32,
) -> PkVectorCandidate {
    PkVectorCandidate {
        split_index,
        partition: BinaryRow::new(0),
        bucket,
        data_file_name: file.to_string(),
        row_position: pos,
        distance,
    }
}

// Candidate with a fixed empty (arity-0) partition and bucket 0, keyed only by
// (split_index, file, position) — the dimensions the rerank core groups on.
fn cand_at(split_index: usize, file: &str, pos: i64, dist: f32) -> PkVectorCandidate {
    pk_candidate(split_index, 0, file, pos, dist)
}

/// The single data-file name every rerank fixture writes.
const RERANK_FILE: &str = "part-0.parquet";

/// Serialize a Paimon deletion-vector blob covering `deleted_rows` and write it
/// at `path`, returning the matching `DeletionFile`. Byte layout mirrors the
/// position-read tests: `[length][magic][roaring bitmap][0]`.
async fn write_deletion_blob(
    file_io: &FileIO,
    path: &str,
    deleted_rows: &[u32],
) -> crate::table::source::DeletionFile {
    use roaring::RoaringBitmap;

    const MAGIC_NUMBER: i32 = 1581511376;
    let mut bitmap = RoaringBitmap::new();
    for row in deleted_rows {
        bitmap.insert(*row);
    }
    let mut bitmap_bytes = Vec::new();
    bitmap.serialize_into(&mut bitmap_bytes).unwrap();
    let bitmap_length = 4 + bitmap_bytes.len() as i32;
    let mut blob = Vec::new();
    blob.extend_from_slice(&bitmap_length.to_be_bytes());
    blob.extend_from_slice(&MAGIC_NUMBER.to_be_bytes());
    blob.extend_from_slice(&bitmap_bytes);
    blob.extend_from_slice(&0i32.to_be_bytes());
    file_io
        .new_output(path)
        .unwrap()
        .write(bytes::Bytes::from(blob))
        .await
        .unwrap();
    crate::table::source::DeletionFile::new(
        path.to_string(),
        0,
        bitmap_length as i64,
        Some(deleted_rows.len() as i64),
    )
}

/// Write a single-file vector data file (`FixedSizeList<Float32>` of width
/// `dim`) holding `rows` (a `None` entry is a NULL vector row) as Parquet, and
/// return a vector-only `DataFileReader`, the enclosing `PkVectorSearchSplit`,
/// and the vector `DataField`. When `deleted_rows` is non-empty a deletion
/// vector covering those physical positions is attached to the split, so the
/// position read drops them exactly as `PkVectorIndexedSplitRead::read` does.
///
/// This is the position-only analogue of the old `ArrayReader`: rerank now
/// re-reads real stored rows through `PkVectorPositionRead`, so the fixtures
/// exercise that path rather than an in-memory preloaded column.
async fn vector_rerank_fixture(
    table_path: &str,
    dim: u32,
    rows: &[Option<Vec<f32>>],
    deleted_rows: &[u32],
) -> (DataFileReader, PkVectorSearchSplit, DataField) {
    use crate::arrow::build_target_arrow_schema;
    use crate::arrow::format::{FormatFileWriter, ParquetFormatWriter};
    use crate::spec::VectorType;
    use crate::table::schema_manager::SchemaManager;

    let vector_type = VectorType::try_new(true, dim, DataType::Float(FloatType::new())).unwrap();
    let vector_field = DataField::new(0, "embedding".to_string(), DataType::Vector(vector_type));
    let read_fields = vec![vector_field.clone()];
    let arrow_schema = build_target_arrow_schema(&read_fields).unwrap();

    let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), dim as i32).with_field(
        Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
    );
    for row in rows {
        match row {
            Some(values) => {
                for v in values {
                    builder.values().append_value(*v);
                }
                builder.append(true);
            }
            None => {
                for _ in 0..dim {
                    builder.values().append_value(0.0);
                }
                builder.append(false);
            }
        }
    }
    let vec_array = builder.finish();
    let batch =
        arrow_array::RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(vec_array)]).unwrap();

    let file_io = FileIOBuilder::new("memory").build().unwrap();
    let bucket_path = format!("{table_path}/bucket-0");
    let output = file_io
        .new_output(&format!("{bucket_path}/{RERANK_FILE}"))
        .unwrap();
    let mut writer: Box<dyn FormatFileWriter> = Box::new(
        ParquetFormatWriter::new(
            &output,
            arrow_schema.clone(),
            "zstd",
            1,
            None,
            &HashMap::new(),
        )
        .await
        .unwrap(),
    );
    writer.write(&batch).await.unwrap();
    let file_size = writer.close().await.unwrap().file_size;

    let schema_id = 1;
    let file_meta = pk_data_file(RERANK_FILE, rows.len() as i64, Some(0));
    let file_meta = DataFileMeta {
        file_size: file_size as i64,
        schema_id,
        ..file_meta
    };

    let mut split_builder = DataSplitBuilder::new()
        .with_snapshot(1)
        .with_partition(BinaryRow::new(0))
        .with_bucket(0)
        .with_bucket_path(bucket_path)
        .with_total_buckets(1)
        .with_data_files(vec![file_meta]);
    if !deleted_rows.is_empty() {
        let df =
            write_deletion_blob(&file_io, &format!("{table_path}/index/dv-0"), deleted_rows).await;
        split_builder = split_builder.with_data_deletion_files(vec![Some(df)]);
    }
    let data_split = split_builder.build().unwrap();
    let split = PkVectorSearchSplit {
        data_split,
        ann_segments: Vec::new(),
        active_files: Vec::new(),
    };

    let schema_manager = SchemaManager::new(file_io.clone(), table_path.to_string());
    let reader = DataFileReader::new(
        file_io,
        schema_manager,
        schema_id,
        read_fields.clone(),
        |fields| Ok(fields.to_vec()),
        read_fields,
        Vec::new(),
    );
    (reader, split, vector_field)
}

/// One Java `DataOutput#writeUTF` value (u16-BE length + modified UTF-8), used
/// to assemble the `PrimaryKeyIndexSourceMeta` frame below.
fn java_write_utf(s: &str) -> Vec<u8> {
    let mut body = Vec::new();
    for c in s.encode_utf16() {
        if (0x0001..=0x007F).contains(&c) {
            body.push(c as u8);
        } else if c > 0x07FF {
            body.push(0xE0 | (c >> 12) as u8);
            body.push(0x80 | ((c >> 6) & 0x3F) as u8);
            body.push(0x80 | (c & 0x3F) as u8);
        } else {
            body.push(0xC0 | (c >> 6) as u8);
            body.push(0x80 | (c & 0x3F) as u8);
        }
    }
    let mut out = (body.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(&body);
    out
}

/// The Java `PrimaryKeyIndexSourceMeta` frame: `i32-BE version=1`, `i32-BE
/// data_level`, `i32-BE count`, then per source file a `writeUTF` name and an
/// `i64-BE` row count.
fn pk_source_meta_bytes(data_level: i32, files: &[(&str, i64)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&data_level.to_be_bytes());
    out.extend_from_slice(&(files.len() as i32).to_be_bytes());
    for (name, rows) in files {
        out.extend_from_slice(&java_write_utf(name));
        out.extend_from_slice(&rows.to_be_bytes());
    }
    out
}

fn pk_vector_batch<const DIM: usize>(first: i32, vectors: &[[f32; DIM]]) -> RecordBatch {
    let ids: Vec<i32> = (first..first + vectors.len() as i32).collect();
    let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut vec_builder = FixedSizeListBuilder::new(Float32Builder::new(), DIM as i32)
        .with_field(element_field.clone());
    for v in vectors {
        for &x in v {
            vec_builder.values().append_value(x);
        }
        vec_builder.append(true);
    }
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new(
            "embedding",
            ArrowDataType::FixedSizeList(element_field, DIM as i32),
            true,
        ),
    ]));
    RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int32Array::from(ids)) as ArrayRef,
            Arc::new(vec_builder.finish()) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Build a committed primary-key vector table (memory FS) over `vectors`
/// (dimension 2): write a real data file via the write path, promote its meta
/// to a compacted, non-level-0 file (the PK index-source precondition), then
/// build + commit a real vindex IVF-flat ANN segment naming that file. Single
/// bucket, `nlist = 1`, so the ANN search is exact. Returns the opened table,
/// ready for vector search.
async fn build_committed_pk_vector_table(vectors: &[[f32; 2]]) -> Table {
    build_committed_pk_vector_table_with_index(vectors, "l2", IVF_FLAT_IDENTIFIER).await
}

fn pk_vector_schema<const DIM: usize>(
    metric: &str,
    index_type: &str,
) -> crate::spec::SchemaBuilder {
    use crate::spec::VectorType;

    Schema::builder()
        .option("write-only", "true")
        .column("id", DataType::Int(IntType::new()))
        .column(
            "embedding",
            DataType::Vector(
                VectorType::try_new(true, DIM as u32, DataType::Float(FloatType::new())).unwrap(),
            ),
        )
        .primary_key(["id"])
        .option("bucket", "1")
        .option("deletion-vectors.enabled", "true")
        .option("pk-vector.index.columns", "embedding")
        .option("fields.embedding.pk-vector.index.type", index_type)
        .option("fields.embedding.pk-vector.distance.metric", metric)
}

async fn build_committed_pk_vector_table_with_index<const DIM: usize>(
    vectors: &[[f32; DIM]],
    metric: &str,
    index_type: &str,
) -> Table {
    use crate::spec::{GlobalIndexMeta, IndexFileMeta};
    use crate::table::CommitMessage;
    use bytes::Bytes;
    use paimon_vindex_core::index::{VectorIndexConfig, VectorIndexTrainer, VectorIndexWriter};
    use paimon_vindex_core::io::PosWriter;

    let table_path = "memory:/pk_vector_route_test";
    let schema = pk_vector_schema::<DIM>(metric, index_type).build().unwrap();
    let file_io = FileIOBuilder::new("memory").build().unwrap();
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "pk_vector_route_test"),
        table_path.to_string(),
        TableSchema::new(0, &schema),
        None,
    );
    for dir in ["snapshot", "manifest", "index"] {
        file_io
            .mkdirs(&format!("{table_path}/{dir}"))
            .await
            .unwrap();
    }

    let batch = pk_vector_batch(0, vectors);

    // Real data-file meta via the write path (these messages are not committed
    // as-is; the meta is promoted below and committed with the index).
    let mut writer = TableWrite::new(&table, "route-test".to_string()).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    let base = &messages[0];
    let base_meta = base.new_files[0].clone();
    let bucket = base.bucket;
    let partition = base.partition.clone();
    let data_file_name = base_meta.file_name.clone();
    let row_count = base_meta.row_count;

    // PK index-source precondition: compacted, non-level-0, first_row_id pinned.
    let indexed_meta = DataFileMeta {
        level: 1,
        file_source: Some(1),
        first_row_id: Some(0),
        ..base_meta
    };

    // Both fixture formats support exhaustive float32 range reads.
    let n = vectors.len();
    let flat: Vec<f32> = vectors.iter().flat_map(|v| v.iter().copied()).collect();
    let seg_ids: Vec<i64> = (0..n as i64).collect();
    let mut native = HashMap::from([
        (
            "index.type".into(),
            crate::vindex::native_index_type(index_type).unwrap().into(),
        ),
        ("dimension".into(), DIM.to_string()),
        ("metric".into(), metric.to_string()),
    ]);
    if index_type == DISKANN_IDENTIFIER {
        native.insert("diskann.raw-vector-encoding".into(), "f32".into());
        native.insert("pq.bits".into(), "4".into());
    } else {
        native.insert("nlist".into(), "1".into());
    }
    let config = VectorIndexConfig::from_options(&native).unwrap();
    let training = VectorIndexTrainer::train(config, &flat, n).unwrap();
    let mut ann_writer = VectorIndexWriter::new(training);
    ann_writer.add_vectors(&seg_ids, &flat, n).unwrap();
    let mut seg_bytes = Vec::new();
    {
        let mut out = PosWriter::new(&mut seg_bytes);
        ann_writer.write(&mut out).unwrap();
    }
    let index_file_name = format!("vector-{index_type}-route.index");
    let index_file_size = seg_bytes.len() as u64;
    file_io
        .new_output(&format!("{table_path}/index/{index_file_name}"))
        .unwrap()
        .write(Bytes::from(seg_bytes))
        .await
        .unwrap();

    let vector_field_id = schema
        .fields()
        .iter()
        .find(|f| f.name() == "embedding")
        .unwrap()
        .id();
    let index_file = IndexFileMeta {
        index_type: index_type.to_string(),
        file_name: index_file_name,
        file_size: i64::try_from(index_file_size).unwrap(),
        row_count,
        deletion_vectors_ranges: None,
        external_path: None,
        global_index_meta: Some(GlobalIndexMeta {
            row_range_start: 0,
            row_range_end: row_count - 1,
            index_field_id: vector_field_id,
            extra_field_ids: None,
            source_meta: Some(pk_source_meta_bytes(1, &[(&data_file_name, row_count)])),
            index_meta: None,
        }),
    };

    let mut message = CommitMessage::new(partition, bucket, vec![indexed_meta]);
    message.new_index_files = vec![index_file];
    TableCommit::new(table.clone(), "route-test".to_string())
        .commit(vec![message])
        .await
        .unwrap();
    table
}

#[tokio::test]
async fn rerank_aligns_recomputed_distance_by_position_column() {
    use crate::arrow::build_target_arrow_schema;
    use crate::arrow::format::{FormatFileWriter, ParquetFormatWriter};
    use crate::spec::VectorType;
    use crate::table::schema_manager::SchemaManager;

    // A vector data file with 4 physical rows: positions 0,1,3 hold vectors
    // and position 2 (a NON-candidate) holds a NULL vector. Candidates sit at
    // non-contiguous positions {1, 3}. The ANN-reported distances are
    // deliberately reversed relative to the true stored vectors; after rerank
    // each candidate must carry compute_distance(query, vec_at_its_position),
    // proving alignment is by the _PKEY_VECTOR_POSITION column value, not batch
    // order. Position 2's NULL is never read (it is not a candidate), so it
    // cannot trip the null-vector guard.
    let vector_type = VectorType::try_new(true, 2, DataType::Float(FloatType::new())).unwrap();
    let vector_field = DataField::new(0, "embedding".to_string(), DataType::Vector(vector_type));
    let read_fields = vec![vector_field.clone()];
    let arrow_schema = build_target_arrow_schema(&read_fields).unwrap();

    // pos0=[7,0], pos1=[1,0], pos2=NULL, pos3=[4,0].
    let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(Arc::new(
        ArrowField::new("element", ArrowDataType::Float32, true),
    ));
    for row in [
        Some([7.0f32, 0.0]),
        Some([1.0, 0.0]),
        None,
        Some([4.0, 0.0]),
    ] {
        match row {
            Some([a, b]) => {
                builder.values().append_value(a);
                builder.values().append_value(b);
                builder.append(true);
            }
            None => {
                builder.values().append_value(0.0);
                builder.values().append_value(0.0);
                builder.append(false);
            }
        }
    }
    let vec_array = builder.finish();
    let batch =
        arrow_array::RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(vec_array)]).unwrap();

    let file_io = FileIOBuilder::new("memory").build().unwrap();
    let table_path = "memory:/rerank_positional";
    let bucket_path = format!("{table_path}/bucket-0");
    let file_name = "part-0.parquet";
    let output = file_io
        .new_output(&format!("{bucket_path}/{file_name}"))
        .unwrap();
    let mut writer: Box<dyn FormatFileWriter> = Box::new(
        ParquetFormatWriter::new(
            &output,
            arrow_schema.clone(),
            "zstd",
            1,
            None,
            &HashMap::new(),
        )
        .await
        .unwrap(),
    );
    writer.write(&batch).await.unwrap();
    let file_size = writer.close().await.unwrap().file_size;

    let schema_id = 1;
    let file_meta = pk_data_file(file_name, 4, Some(0));
    let file_meta = DataFileMeta {
        file_size: file_size as i64,
        schema_id,
        ..file_meta
    };
    let data_split = DataSplitBuilder::new()
        .with_snapshot(1)
        .with_partition(BinaryRow::new(0))
        .with_bucket(0)
        .with_bucket_path(bucket_path)
        .with_total_buckets(1)
        .with_data_files(vec![file_meta])
        .build()
        .unwrap();
    let split = PkVectorSearchSplit {
        data_split,
        ann_segments: Vec::new(),
        active_files: Vec::new(),
    };

    let schema_manager = SchemaManager::new(file_io.clone(), table_path.to_string());
    let reader = DataFileReader::new(
        file_io,
        schema_manager,
        schema_id,
        read_fields.clone(),
        |fields| Ok(fields.to_vec()),
        read_fields.clone(),
        Vec::new(),
    );

    let query = vec![1.0f32, 0.0];
    // ANN-reported distances reversed vs. truth: pos1 reported worse (0.9) than
    // pos3 (0.1), but the true L2 distances are pos1=0 and pos3=9.
    let indexed = vec![cand_at(0, file_name, 1, 0.9), cand_at(0, file_name, 3, 0.1)];

    let out = rerank_indexed_positional(
        &reader,
        indexed,
        &[split],
        &query,
        VectorSearchMetric::L2,
        2,
        &vector_field,
    )
    .await
    .unwrap();

    // Best-first after exact recompute: pos1 (d=0) then pos3 (d=9), each
    // carrying the distance computed from its OWN position's stored vector.
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].row_position, 1);
    assert_eq!(out[0].distance, 0.0);
    assert_eq!(out[1].row_position, 3);
    assert_eq!(out[1].distance, 9.0);
}

#[tokio::test]
async fn rerank_recomputes_distance_and_reorders() {
    // pos0=[9,0], pos1=[1,0]; query=[1,0]. The ANN-reported distances are
    // reversed relative to the truth (pos0 reported best at 0.1, pos1 worst at
    // 0.9), so an implementation that trusted the ANN order would emit pos0
    // first. Exact L2 recompute yields pos0=64, pos1=0, so the output must
    // reorder to pos1-then-pos0 with the recomputed distances.
    let (reader, split, vector_field) = vector_rerank_fixture(
        "memory:/rerank_reorder",
        2,
        &[Some(vec![9.0, 0.0]), Some(vec![1.0, 0.0])],
        &[],
    )
    .await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![
        cand_at(0, RERANK_FILE, 0, 0.1),
        cand_at(0, RERANK_FILE, 1, 0.9),
    ];

    let out = rerank_indexed_positional(
        &reader,
        indexed,
        &[split],
        &query,
        VectorSearchMetric::L2,
        2,
        &vector_field,
    )
    .await
    .unwrap();

    assert_eq!(out.len(), 2);
    assert_eq!(out[0].row_position, 1);
    assert_eq!(out[0].distance, 0.0);
    assert_eq!(out[1].row_position, 0);
    assert_eq!(out[1].distance, 64.0);
    // Order genuinely changed vs. the ANN-reported best-first (which was pos0).
    assert!(out[0].distance < out[1].distance);
}

#[tokio::test]
async fn rerank_is_independent_of_fast_mode_reranks_indexed() {
    // The rerank core takes only the indexed (fast-path) candidates and always
    // recomputes their true distance; there is no fast/exact switch that can
    // skip it. The single candidate carries a bogus ANN distance (0.42) but its
    // stored vector equals the query, so the recomputed L2 distance is exactly
    // 0.0 — proving the indexed candidate WAS reranked rather than passed
    // through with its ANN distance.
    let (reader, split, vector_field) =
        vector_rerank_fixture("memory:/rerank_indexed", 2, &[Some(vec![1.0, 0.0])], &[]).await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![cand_at(0, RERANK_FILE, 0, 0.42)];

    let out = rerank_indexed_positional(
        &reader,
        indexed,
        &[split],
        &query,
        VectorSearchMetric::L2,
        1,
        &vector_field,
    )
    .await
    .unwrap();

    assert_eq!(out.len(), 1);
    assert_eq!(out[0].row_position, 0);
    assert_ne!(out[0].distance, 0.42);
    assert_eq!(out[0].distance, 0.0);
}

#[tokio::test]
async fn rerank_fails_loud_on_null_vector() {
    // A NULL vector stored AT a candidate position must fail loud rather than
    // silently scoring it: the candidate genuinely has no vector to rerank on.
    let (reader, split, vector_field) =
        vector_rerank_fixture("memory:/rerank_null", 2, &[None], &[]).await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![cand_at(0, RERANK_FILE, 0, 0.1)];

    let err = rerank_indexed_positional(
        &reader,
        indexed,
        &[split],
        &query,
        VectorSearchMetric::L2,
        1,
        &vector_field,
    )
    .await
    .err()
    .expect("null vector at a candidate position must fail loud");
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("null vector")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn rerank_fails_loud_on_leftover_candidate() {
    // pos1 is deleted by the deletion vector, so the position read returns no
    // row for it. The search path already DV-filters, so a deleted candidate
    // reaching rerank is a real inconsistency: the leftover guard must fail
    // loud rather than silently dropping the candidate.
    let (reader, split, vector_field) = vector_rerank_fixture(
        "memory:/rerank_leftover",
        2,
        &[Some(vec![1.0, 0.0]), Some(vec![2.0, 0.0])],
        &[1],
    )
    .await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![
        cand_at(0, RERANK_FILE, 0, 0.1),
        cand_at(0, RERANK_FILE, 1, 0.9),
    ];

    let err = rerank_indexed_positional(
        &reader,
        indexed,
        &[split],
        &query,
        VectorSearchMetric::L2,
        2,
        &vector_field,
    )
    .await
    .err()
    .expect("a candidate returning no row must fail loud");
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("failed to read")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn rerank_fails_loud_on_dimension_mismatch() {
    // Stored vectors are 3-dimensional but the query is 2-dimensional. The
    // vector extraction validates each stored row against the query dimension
    // and fails loud, so the recompute never runs against mismatched vectors.
    let (reader, split, vector_field) =
        vector_rerank_fixture("memory:/rerank_dim", 3, &[Some(vec![1.0, 0.0, 0.0])], &[]).await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![cand_at(0, RERANK_FILE, 0, 0.1)];

    let err = rerank_indexed_positional(
        &reader,
        indexed,
        &[split],
        &query,
        VectorSearchMetric::L2,
        1,
        &vector_field,
    )
    .await
    .err()
    .expect("dimension mismatch must fail loud");
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("dimension")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn rerank_fails_loud_on_duplicate_candidate_position() {
    // Two candidates addressing the same (split_index, file, position) is a
    // programming error upstream: the dedup guard fires before any read.
    let (reader, split, vector_field) =
        vector_rerank_fixture("memory:/rerank_dup", 2, &[Some(vec![1.0, 0.0])], &[]).await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![
        cand_at(0, RERANK_FILE, 0, 0.1),
        cand_at(0, RERANK_FILE, 0, 0.9),
    ];

    let err = rerank_indexed_positional(
        &reader,
        indexed,
        &[split],
        &query,
        VectorSearchMetric::L2,
        2,
        &vector_field,
    )
    .await
    .err()
    .expect("duplicate candidate position must fail loud");
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("duplicate")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn rerank_fails_loud_on_unexpected_position() {
    // Every position the read surfaces must resolve to a candidate keyed by
    // (split_index, file, position). Here the plan carries two splits for the
    // SAME (partition, bucket, file), so `split_index_of` resolves the file to
    // the LAST plan index (1). The single candidate is tagged with split_index
    // 0, so its by_key entry is (0, file, 0) while the read looks up
    // (1, file, 0). The lookup misses and the unexpected-position guard fires
    // rather than silently dropping the surfaced row.
    let (reader, split, vector_field) =
        vector_rerank_fixture("memory:/rerank_unexpected", 2, &[Some(vec![1.0, 0.0])], &[]).await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![cand_at(0, RERANK_FILE, 0, 0.1)];

    // Two plan entries for the same file: split_index_of ends up mapping the
    // file to plan index 1, not the candidate's split_index 0.
    let dup = PkVectorSearchSplit {
        data_split: split.data_split.clone(),
        ann_segments: Vec::new(),
        active_files: Vec::new(),
    };
    let plan = vec![dup, split];

    let err = rerank_indexed_positional(
        &reader,
        indexed,
        &plan,
        &query,
        VectorSearchMetric::L2,
        1,
        &vector_field,
    )
    .await
    .err()
    .expect("a read position absent from the candidate map must fail loud");
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("unexpected position")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn rerank_fails_loud_on_file_not_in_plan() {
    // A candidate references a (partition, bucket, file) that is absent from
    // plan_splits. build_indexed_splits groups it into an indexed split, but the
    // split_index_of lookup — built only from plan_splits — has no entry, so the
    // kernel fails loud rather than reading an unplanned file.
    let (reader, _split, vector_field) =
        vector_rerank_fixture("memory:/rerank_noplan", 2, &[Some(vec![1.0, 0.0])], &[]).await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![cand_at(0, RERANK_FILE, 0, 0.1)];

    // Empty plan: the candidate's file resolves in no plan split.
    let err = rerank_indexed_positional(
        &reader,
        indexed,
        &[],
        &query,
        VectorSearchMetric::L2,
        1,
        &vector_field,
    )
    .await
    .err()
    .expect("a candidate file absent from the plan must fail loud");
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("not found in plan")),
        "unexpected error: {err:?}"
    );
}

#[tokio::test]
async fn rerank_reads_only_candidate_positions_not_whole_column() {
    // A 6-row file where every NON-candidate position (0, 2, 4, 5) holds a NULL
    // vector "poison" and only the two candidate positions (1, 3) hold real
    // vectors. The rerank read is told to fetch only positions {1, 3}; every
    // row it surfaces is looked up in the candidate map, and any position not in
    // the map trips the "unexpected position" guard (a surfaced NULL row would
    // additionally trip the null-vector guard). So if the read had surfaced any
    // of the poison rows, rerank would fail. It succeeds and returns exactly the
    // two candidates at positions {1, 3}, which proves the position selection
    // reaching the read contained only the candidate positions (not the whole
    // column).
    let rows = &[
        None,                 // pos0 poison (non-candidate)
        Some(vec![1.0, 0.0]), // pos1 candidate
        None,                 // pos2 poison (non-candidate)
        Some(vec![3.0, 0.0]), // pos3 candidate
        None,                 // pos4 poison (non-candidate)
        None,                 // pos5 poison (non-candidate)
    ];
    let (reader, split, vector_field) =
        vector_rerank_fixture("memory:/rerank_spy", 2, rows, &[]).await;
    let query = vec![1.0f32, 0.0];
    let indexed = vec![
        cand_at(0, RERANK_FILE, 1, 0.9),
        cand_at(0, RERANK_FILE, 3, 0.1),
    ];

    let out = rerank_indexed_positional(
        &reader,
        indexed,
        &[split],
        &query,
        VectorSearchMetric::L2,
        2,
        &vector_field,
    )
    .await
    .unwrap_or_else(|e| {
        panic!("only candidate positions are read, so the poison NULLs never decode: {e:?}")
    });

    assert_eq!(out.len(), 2, "exactly the candidate count of rows was read");
    let mut positions: Vec<i64> = out.iter().map(|c| c.row_position).collect();
    positions.sort_unstable();
    assert_eq!(
        positions,
        vec![1, 3],
        "only candidate positions reached the read"
    );
    // Recomputed distances confirm each surviving row is its own candidate's vector.
    assert_eq!(out[0].row_position, 1);
    assert_eq!(out[0].distance, 0.0);
    assert_eq!(out[1].row_position, 3);
    assert_eq!(out[1].distance, 4.0);
}

#[test]
fn verify_segment_metric_accepts_matching_vindex_metric() {
    // Real IVF segment trained with L2; configured metric L2 => Ok.
    let bytes = bytes::Bytes::from(build_vindex_segment_bytes("l2"));
    let reader = VIndexReader::open(Cursor::new(bytes)).unwrap();
    verify_segment_metric(
        VectorSearchMetric::L2,
        VectorSearchMetric::from_vindex(reader.metadata().metric),
    )
    .expect("matching metric must pass");
}

#[test]
fn verify_segment_metric_rejects_mismatched_vindex_metric() {
    // Real IVF segment trained with L2; configured metric Cosine => fail loud.
    let bytes = bytes::Bytes::from(build_vindex_segment_bytes("l2"));
    let reader = VIndexReader::open(Cursor::new(bytes)).unwrap();
    let err = verify_segment_metric(
        VectorSearchMetric::Cosine,
        VectorSearchMetric::from_vindex(reader.metadata().metric),
    )
    .expect_err("mismatched metric must fail loud");
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. }
            if message.contains("does not match configured metric")
                && message.contains("l2")
                && message.contains("cosine")),
        "unexpected error: {err:?}"
    );
}

// ---- Search results retain scored positions and the planned source context. ----
#[tokio::test]
async fn persisted_metric_skips_empty_segments_and_rejects_mixed_payloads() {
    let table = build_committed_pk_vector_table(&[[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]]).await;
    let scan = crate::table::pk_vector_scan::PkVectorScan::new(&table, 1, None);
    let plan = scan.plan().await.unwrap();
    let read_table = table.copy_with_options(HashMap::from([(
        "fields.embedding.distance.metric".into(),
        "inner_product".into(),
    )]));
    let read = PkVectorRead::new(
        &read_table,
        &HashMap::new(),
        None,
        "embedding",
        &[&[0.0, 1.0]],
        2,
    );

    // The second bucket is an independent source unit; source file names may
    // coincide across buckets without overlapping segment ownership.
    let mut other = plan.splits[0].clone();
    other.data_split = DataSplitBuilder::new()
        .with_snapshot(plan.snapshot_id)
        .with_partition(other.data_split.partition().clone())
        .with_bucket(1)
        .with_bucket_path("memory:/pk_vector_route_test/bucket-1".into())
        .with_total_buckets(2)
        .with_data_files(other.data_split.data_files().to_vec())
        .build()
        .unwrap();
    let mut with_empty = plan.clone();
    let mut empty = other.clone();
    let segment = &mut empty.ann_segments[0];
    segment.row_count = 0;
    segment.path = "memory:/missing-empty-payload".into();
    with_empty.splits.insert(0, empty);
    let results = read.read(with_empty).await.unwrap();
    assert_eq!(
        results[0]
            .positions()
            .unwrap()
            .iter()
            .map(|p| p.score)
            .collect::<Vec<_>>(),
        vec![1.0, 0.5]
    );

    let mut mixed = plan;
    let bytes = build_vindex_segment_bytes("cosine");
    let segment = &mut other.ann_segments[0];
    segment.path = "memory:/mixed-cosine-payload".into();
    segment.file_size = bytes.len() as u64;
    table
        .file_io()
        .new_output(&segment.path)
        .unwrap()
        .write(bytes::Bytes::from(bytes))
        .await
        .unwrap();
    mixed.splits.push(other);
    let error = read
        .read(mixed)
        .await
        .expect_err("mixed persisted metrics must fail");
    assert!(
        error
            .to_string()
            .contains("does not match configured metric"),
        "{error}"
    );
}

#[tokio::test]
async fn reader_uses_planned_splits_after_index_manifest_is_removed() {
    let table = build_committed_pk_vector_table(&[[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]]).await;
    let options = HashMap::new();
    let query = [0.0, 1.0];
    let params =
        PkVectorSearchParams::resolve(&table, &options, None, "embedding", &[&query], 2, None)
            .unwrap();
    let scan =
        crate::table::pk_vector_scan::PkVectorScan::new(&table, params.vector_field.id(), None);
    let read = PkVectorRead::new(&table, &options, None, "embedding", &[&query], 2);
    let plan = scan.plan().await.unwrap();
    let snapshot_id = plan.snapshot_id;
    let manager = table.snapshot_manager();
    let snapshot = manager.get_snapshot(snapshot_id).await.unwrap();
    let manifest_path = manager.manifest_path(snapshot.index_manifest().unwrap());
    table.file_io().delete_file(&manifest_path).await.unwrap();
    assert!(
        scan.plan().await.is_err(),
        "a second plan must need the removed manifest"
    );

    // Reading must use the original per-bucket source context, without replanning.
    let mut results = read.read(plan).await.unwrap();
    assert_eq!(results.len(), 1);
    let result = results.pop().unwrap();
    assert_eq!(result.snapshot_id(), Some(snapshot_id));
    assert_eq!(
        result
            .positions()
            .unwrap()
            .iter()
            .map(|c| c.row_position)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(
        result
            .positions()
            .unwrap()
            .iter()
            .map(|c| c.score)
            .collect::<Vec<_>>(),
        vec![1.0, 0.5]
    );
    assert_eq!(result.splits().unwrap().len(), 1);

    let batches: Vec<RecordBatch> = result
        .new_read_builder()
        .with_projection(&["id"])
        .read()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(
        ids,
        vec![1, 2],
        "materialization must also use the retained plan"
    );
}

#[tokio::test]
async fn execute_returns_scored_positions_and_publishes_diagnostics() {
    let log_start = vector_search_log_start();
    let _timing = crate::vindex::enable_vector_search_timing_for_test();
    // query [0,1]: squared-L2 distances pos1=0 < pos2=1 < pos0=2, so the
    // strict-gap top-2 is [pos1, pos2] (best-first, not physical order).
    let table = build_committed_pk_vector_table(&[[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]]).await;
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0.0, 1.0])
        .with_limit(2)
        .execute()
        .await
        .unwrap();
    let positions = result.positions().unwrap();

    // Two nearest neighbours recalled, best-first, without materialization.
    assert_eq!(positions.len(), 2, "top-2 positions expected");
    assert_eq!(positions[0].row_position, 1, "nearest is position 1");
    assert_eq!(positions[1].row_position, 2, "second nearest is position 2");
    assert_eq!(
        positions.iter().map(|p| p.score).collect::<Vec<_>>(),
        vec![1.0, 0.5]
    );

    // Every position retains the source file and snapshot needed for a later read.
    assert_eq!(result.snapshot_id(), Some(1), "first commit -> snapshot 1");
    let splits = result.splits().unwrap();
    assert_eq!(splits.len(), 1);
    assert_eq!(splits[0].snapshot_id(), 1);
    assert_eq!(splits[0].scores(), Some([1.0, 0.5].as_slice()));
    assert_eq!(
        splits[0].row_ranges(),
        Some([crate::table::RowRange::new(1, 2)].as_slice())
    );
    assert!(
        positions.iter().all(|p| {
            p.data_file_name == splits[0].data_files()[0].file_name
                && p.bucket == splits[0].bucket()
                && p.partition.to_serialized_bytes() == splits[0].partition().to_serialized_bytes()
        }),
        "positions must refer to their retained source split"
    );

    let logs = vector_search_logs_since(log_start);
    assert!(
        logs.iter().any(|entry| {
            entry.contains("event=paimon_vindex_reader")
                && entry.contains("vector-ivf-flat-route.index")
        }),
        "PK vector search must publish vindex reader timing"
    );
    assert!(
        logs.iter().any(|entry| {
            entry.contains("event=paimon_vector_range_io")
                && entry.contains("vector-ivf-flat-route.index")
        }),
        "PK vector search must publish range-I/O timing"
    );
}

/// A table with no snapshot yields empty positions and splits without inventing
/// a snapshot or changing the result's PK address space.
#[tokio::test]
async fn execute_empty_plan_yields_empty_pk_result() {
    let table = pk_vector_table(&[
        ("pk-vector.index.columns", "embedding"),
        ("fields.embedding.pk-vector.index.type", IVF_FLAT_IDENTIFIER),
        ("fields.embedding.pk-vector.distance.metric", "l2"),
    ]);
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0; 128])
        .with_limit(3)
        .execute()
        .await
        .unwrap();
    assert!(
        result.positions().unwrap().is_empty(),
        "no data -> no positions"
    );
    assert!(
        result.splits().unwrap().is_empty(),
        "no data -> no source splits"
    );
    assert_eq!(result.snapshot_id(), None);
    assert!(result.row_ids().is_err());
}

/// The vector residual is derived from the DATA conjuncts of the filter:
/// partition-only conjuncts are enforced by scan planning (`PkVectorScan`
/// pushes the whole filter through the normal scan) and must not enter the
/// per-row residual, so a partition-only filter yields no residual at all.
#[test]
fn residual_uses_only_data_conjuncts_of_the_filter() {
    use crate::spec::VarCharType;
    use crate::table::bucket_filter::split_partition_and_data_predicates;

    // Partitioned table: `dt` (partition key) + `id`.
    let schema = Schema::builder()
        .column("dt", DataType::VarChar(VarCharType::string_type()))
        .column("id", DataType::Int(IntType::new()))
        .partition_keys(["dt"])
        .build()
        .unwrap();
    let ts = TableSchema::new(0, &schema);
    let fields = ts.fields();
    let partition_keys = ts.partition_keys();
    let pb = PredicateBuilder::new(fields);

    // Partition-only `dt = 'a'` -> no residual data predicate (residual skipped;
    // the partition is enforced by planning alone).
    let (_p, data) = split_partition_and_data_predicates(
        pb.equal("dt", Datum::String("a".to_string())).unwrap(),
        fields,
        partition_keys,
    );
    assert!(
        data.is_empty(),
        "partition-only filter must leave no residual data predicate"
    );

    // Data-only `id > 5` -> kept as the residual.
    let (_p, data) = split_partition_and_data_predicates(
        pb.greater_than("id", Datum::Int(5)).unwrap(),
        fields,
        partition_keys,
    );
    assert_eq!(data.len(), 1, "data-only filter must remain the residual");

    // `dt = 'a' AND id > 5` -> only the data conjunct enters the residual.
    let (_p, data) = split_partition_and_data_predicates(
        Predicate::and(vec![
            pb.equal("dt", Datum::String("a".to_string())).unwrap(),
            pb.greater_than("id", Datum::Int(5)).unwrap(),
        ]),
        fields,
        partition_keys,
    );
    assert_eq!(
        data.len(),
        1,
        "AND(partition, data) residual must drop the partition conjunct"
    );

    // `dt = 'a' OR id > 5` is a single mixed conjunct: it is NOT partition-only,
    // so it stays whole in the residual (evaluated against the materialized
    // partition column), rather than being dropped or split.
    let mixed = Predicate::or(vec![
        pb.equal("dt", Datum::String("a".to_string())).unwrap(),
        pb.greater_than("id", Datum::Int(5)).unwrap(),
    ]);
    let (_p, data) = split_partition_and_data_predicates(mixed.clone(), fields, partition_keys);
    assert_eq!(
        data,
        vec![mixed],
        "a mixed partition/data conjunct must stay whole in the residual"
    );
}

#[tokio::test]
async fn reader_rejects_mixed_valid_payload_types_including_empty_markers() {
    for cross_bucket in [false, true] {
        let table = build_committed_pk_vector_table(&[[1.0, 0.0], [0.0, 1.0]]).await;
        let scan = crate::table::pk_vector_scan::PkVectorScan::new(&table, 1, None);
        let mut plan = scan.plan().await.unwrap();
        assert_eq!(plan.splits[0].ann_segments.len(), 1);
        let mut other = plan.splits[0].ann_segments[0].clone();
        other.index_type = "ivf-pq".into();
        other.row_count = 0;
        if cross_bucket {
            let mut split = plan.splits[0].clone();
            split.data_split = DataSplitBuilder::new()
                .with_snapshot(plan.snapshot_id)
                .with_partition(split.data_split.partition().clone())
                .with_bucket(1)
                .with_bucket_path("memory:/pk_vector_route_test/bucket-1".into())
                .with_total_buckets(2)
                .with_data_files(split.data_split.data_files().to_vec())
                .build()
                .unwrap();
            split.ann_segments = vec![other];
            plan.splits.push(split);
        } else {
            plan.splits[0].ann_segments.push(other);
        }
        let reader = PkVectorRead::new(
            &table,
            &HashMap::new(),
            None,
            "embedding",
            &[&[1.0, 0.0]],
            1,
        );
        let err = reader.read(plan).await.unwrap_err();
        assert!(err.to_string().contains("multiple index types"), "{err}");
    }
}

#[tokio::test]
async fn distance_range_pk_filters_before_top_k_and_preserves_positions() {
    use crate::table::VectorDistanceRange;
    // Both tiny distances round to a score of 1.0. Ranking and range
    // membership must still use the original distances.
    let table =
        build_committed_pk_vector_table(&[[0.0002, 0.0], [0.0001, 0.0], [0.0, 0.0], [2.0, 0.0]])
            .await;
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![0.0, 0.0])
        .with_distance_range(VectorDistanceRange::closed(1e-10, 4.0).unwrap());
    let all = search.execute().await.unwrap();
    let positions = all.positions().unwrap();
    assert_eq!(
        positions.iter().map(|p| p.row_position).collect::<Vec<_>>(),
        [1, 0, 3]
    );
    assert_eq!(positions[2].score, 0.2);
    assert_eq!(all.snapshot_id(), Some(1));
    use futures::TryStreamExt;
    let rows: Vec<RecordBatch> = all
        .new_read_builder()
        .with_projection(&["id"])
        .read()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    let top = search.with_limit(1).execute().await.unwrap();
    assert_eq!(top.positions().unwrap()[0].row_position, 1);
    let predicate = PredicateBuilder::new(table.schema().fields())
        .greater_than("id", Datum::Int(1))
        .unwrap();
    let filtered = search.with_filter(predicate).execute().await.unwrap();
    assert_eq!(filtered.positions().unwrap()[0].row_position, 3);
}

#[tokio::test]
async fn distance_range_pk_merges_raw_files_and_ann_per_query() {
    use crate::table::VectorDistanceRange;
    let table = build_committed_pk_vector_table(&[[0.0, 0.0], [2.0, 0.0], [4.0, 0.0]]).await;
    append_compacted_pk_vectors(&table, &[[0.0, 0.0], [1.0, 0.0], [5.0, 0.0]]).await;
    let mut batch = table.new_batch_vector_search_builder();
    batch
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![0.0, 0.0], vec![4.0, 0.0], vec![20.0, 0.0]])
        .with_distance_range(VectorDistanceRange::closed(1.0, 4.0).unwrap());
    let all = batch.execute().await.unwrap();
    assert_eq!(all.len(), 3);
    for result in &all[..2] {
        let hits = result.positions().unwrap();
        assert_eq!(hits.iter().map(|p| p.score).collect::<Vec<_>>(), [0.5, 0.2]);
        assert_ne!(hits[0].data_file_name, hits[1].data_file_name);
    }
    assert!(all[2].is_empty());
    let top = batch.with_limit(1).execute().await.unwrap();
    assert_eq!(top[0].positions().unwrap()[0].score, 0.5);
    let fast = batch
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "fast".into(),
        )]))
        .execute()
        .await
        .unwrap();
    assert_eq!(fast[0].positions().unwrap()[0].score, 0.2);
}

async fn append_compacted_pk_vectors<const DIM: usize>(table: &Table, vectors: &[[f32; DIM]]) {
    append_compacted_pk_batch(table, &pk_vector_batch(3, vectors)).await;
}

async fn append_compacted_pk_batch(table: &Table, batch: &RecordBatch) {
    let mut writer = TableWrite::new(table, "range-test".into()).unwrap();
    writer.write_arrow_batch(batch).await.unwrap();
    // Like Top-K, PK fallback reads compacted sources only. Use a second
    // level so the original segment still covers all of level 1.
    let mut messages = writer.prepare_commit().await.unwrap();
    for file in messages
        .iter_mut()
        .flat_map(|message| &mut message.new_files)
    {
        file.level = 2;
        file.file_source = Some(1);
    }
    TableCommit::new(table.clone(), "range-test".into())
        .commit(messages)
        .await
        .unwrap();
}

#[tokio::test]
async fn pk_vector_true_filter_skips_residual_selection() {
    let table = build_committed_pk_vector_table(&[[1.0, 0.0], [0.0, 1.0]]).await;
    let filter = Predicate::and(vec![]);
    let scan = crate::table::pk_vector_scan::PkVectorScan::new(&table, 1, Some(filter.clone()));
    let plan = scan.plan().await.unwrap();
    assert!(filtered_row_ranges(&table, Some(&filter), &plan)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn pk_vector_residual_rebinds_saved_array_filter() -> crate::Result<()> {
    use crate::spec::{ArrayType, BigIntType, RowType, SchemaChange};

    let schema = pk_vector_schema::<2>("l2", IVF_FLAT_IDENTIFIER)
        .column(
            "items",
            DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
                DataField::new(3, "key".into(), DataType::Int(IntType::new())),
            ])))),
        )
        .option("vector-index.search-mode", "full")
        .build()?;
    let old = TableSchema::new(0, &schema);
    let pb = PredicateBuilder::new(old.fields());
    let filter = pb.array_contains(pb.nested_field("items", &["key"])?, Datum::Int(7))?;
    let current = old.apply_changes(vec![SchemaChange::UpdateColumnType {
        field_names: vec!["items".into(), "element".into(), "key".into()],
        new_data_type: DataType::BigInt(BigIntType::new()),
        keep_nullability: true,
    }])?;
    let table = Table::new(
        FileIOBuilder::new("memory").build()?,
        Identifier::new("default", "pk_array_filter"),
        "memory:/pk_array_filter".into(),
        current,
        None,
    );
    let arrow_schema = crate::arrow::build_target_arrow_schema(table.schema().fields())?;
    let rows = r#"{"id":0,"embedding":[1,0],"items":[{"key":8}]}
                  {"id":1,"embedding":[0,1],"items":[{"key":7}]}"#;
    let batch = arrow_json::ReaderBuilder::new(arrow_schema)
        .build(Cursor::new(rows))
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    append_compacted_pk_batch(&table, &batch).await;

    let single = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_filter(filter.clone())
        .with_limit(1)
        .execute()
        .await?;
    let batch = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0]])
        .with_filter(filter)
        .with_limit(1)
        .execute()
        .await?;
    for result in [&single, &batch[0]] {
        assert_eq!(result.positions()?[0].row_position, 1);
    }
    Ok(())
}

#[tokio::test]
async fn distance_range_pk_cosine_matches_f32_indexes_at_rounding_boundaries() {
    use crate::table::VectorDistanceRange;
    let vectors = [[1.0, 0.0001], [4.0, 3.0], [1.0, 0.0]];
    for kind in [IVF_FLAT_IDENTIFIER, DISKANN_IDENTIFIER] {
        let table = build_committed_pk_vector_table_with_index(&vectors, "cosine", kind).await;
        append_compacted_pk_vectors(&table, &vectors).await;
        let mut search = table.new_vector_search_builder();
        search
            .with_vector_column("embedding")
            .with_query_vector(vec![1.0, 0.0]);
        for (range, expected) in [
            (
                VectorDistanceRange::closed(0., 0.).unwrap(),
                vec![0, 0, 2, 2],
            ),
            (VectorDistanceRange::at_least(0.2).unwrap(), vec![]),
            (VectorDistanceRange::at_least(0.19).unwrap(), vec![1, 1]),
        ] {
            let result = search.with_distance_range(range).execute().await.unwrap();
            let mut rows = result
                .positions()
                .unwrap()
                .iter()
                .map(|p| p.row_position)
                .collect::<Vec<_>>();
            rows.sort_unstable();
            assert_eq!(rows, expected, "{kind} {range:?}");
        }
    }
}

#[tokio::test]
async fn distance_range_pk_raw_and_f32_indexes_agree_at_simd_boundaries() {
    use crate::table::vector_search_test_utils::RANGE_ROUNDING_CASES;
    use crate::table::VectorDistanceRange;
    use paimon_vindex_core::distance::fvec_distance;

    for (metric, query, stored, scalar) in RANGE_ROUNDING_CASES {
        let native = f64::from(fvec_distance(&query, &stored, metric));
        for kind in [IVF_FLAT_IDENTIFIER, DISKANN_IDENTIFIER] {
            let table =
                build_committed_pk_vector_table_with_index(&[stored; 3], metric.as_str(), kind)
                    .await;
            append_compacted_pk_vectors(&table, &[stored; 3]).await;
            for bound in [scalar, native] {
                let hits = table
                    .new_vector_search_builder()
                    .with_vector_column("embedding")
                    .with_query_vector(query.to_vec())
                    .with_distance_range(VectorDistanceRange::closed(bound, bound).unwrap())
                    .execute()
                    .await
                    .unwrap();
                // Each of the two files has three identical copies.
                let positions = hits.positions().unwrap();
                assert_eq!(
                    positions.len(),
                    if bound == native { 6 } else { 0 },
                    "{kind} {metric:?} at {bound}"
                );
            }
        }
    }
}

#[tokio::test]
async fn scheduled_primary_key_batch_preserves_snapshot_query_order_and_refinement() {
    use crate::table::search_task::SEARCH_TASK_WINDOW;
    use crate::table::{
        SearchScanSplit, SearchTask, SearchTaskExecutor, SearchTaskResult, VectorScanPlan,
    };
    use std::sync::Mutex;
    struct Executor {
        table: Table,
        sizes: Mutex<Vec<usize>>,
    }

    #[async_trait::async_trait]
    impl SearchTaskExecutor for Executor {
        async fn execute(&self, tasks: Vec<SearchTask>) -> crate::Result<Vec<SearchTaskResult>> {
            self.sizes.lock().unwrap().push(tasks.len());
            let (context, frames) = SearchTask::serialize_batch(&tasks)?;
            let mut results = Vec::new();
            for frame in frames.into_iter().rev() {
                let result = self.table.execute_search_task(&frame, &context).await?;
                results.push(SearchTaskResult::deserialize(&result)?);
            }
            Ok(results)
        }
    }

    let original =
        build_committed_pk_vector_table(&[[-2., 0.], [0., 0.], [1., 0.], [3., 0.], [4., 0.]]).await;
    let table = original.copy_with_options(HashMap::from([
        (
            "fields.embedding.distance.metric".into(),
            "inner_product".into(),
        ),
        ("vector-index.search-mode".into(), "detail".into()),
    ]));
    let executor = Executor {
        table: original,
        sizes: Mutex::default(),
    };
    let mut builder = table.new_batch_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1., 0.], vec![-2., 0.], vec![1., 0.]])
        .with_limit(2)
        .with_options(HashMap::from([("ivf.refine_factor".into(), "2".into())]));
    let source = builder.new_scan().unwrap().plan().await.unwrap();
    let SearchScanSplit::PrimaryKey {
        data_split,
        payloads,
        ..
    } = &source.splits()[0]
    else {
        panic!("expected a primary-key bucket");
    };
    // Reuse the file in distinct buckets with different physical selections.
    // Query 0 needs the raw hit in window two and the ANN hit in window three.
    let middle = SEARCH_TASK_WINDOW as i32;
    let last = 2 * middle;
    let file = &data_split.data_files()[0].file_name;
    let splits = (0..=last)
        .rev()
        .map(|bucket| {
            let raw = bucket == middle;
            let pos = if raw {
                4
            } else if bucket == last {
                3
            } else {
                0
            };
            SearchScanSplit::PrimaryKey {
                data_split: DataSplitBuilder::new()
                    .with_snapshot(data_split.snapshot_id())
                    .with_partition(data_split.partition().clone())
                    .with_bucket(bucket)
                    .with_total_buckets(last + 1)
                    .with_bucket_path(data_split.bucket_path().to_string())
                    .with_data_files(data_split.data_files().to_vec())
                    .build()
                    .unwrap(),
                payloads: if raw { vec![] } else { payloads.clone() },
                uncovered_data_files: if raw { vec![file.clone()] } else { vec![] },
                row_ranges_by_file: HashMap::from([(file.clone(), vec![RowRange::new(pos, pos)])]),
            }
        })
        .collect();
    let plan = VectorScanPlan::new(source.snapshot().cloned(), splits).unwrap();
    let reader = builder.new_read().unwrap();
    let local = reader.read(plan.clone()).await.unwrap();
    let scheduled = reader
        .read_with_executor(plan.clone(), &executor)
        .await
        .unwrap();
    assert_eq!(
        *executor.sizes.lock().unwrap(),
        [SEARCH_TASK_WINDOW, SEARCH_TASK_WINDOW, 1]
    );
    assert_eq!(scheduled.len(), 3);
    let hits = |result: &GlobalIndexResult| {
        result
            .positions()
            .unwrap()
            .iter()
            .map(|p| (p.bucket, p.row_position, p.score))
            .collect::<Vec<_>>()
    };
    assert_eq!(hits(&scheduled[0]), [(middle, 4, 4.), (last, 3, 3.)]);
    assert_eq!(hits(&scheduled[1]), [(0, 0, 4.), (1, 0, 4.)]);
    assert_eq!(hits(&scheduled[2]), hits(&scheduled[0]));
    for (expected, actual) in local.iter().zip(&scheduled) {
        assert_eq!(actual.snapshot_id(), plan.snapshot_id());
        assert_eq!(hits(expected), hits(actual));
        assert!(actual
            .positions()
            .unwrap()
            .iter()
            .all(|p| &p.data_file_name == file));
    }
    let empty = VectorScanPlan::new(plan.snapshot().cloned(), vec![]).unwrap();
    let results = reader.read_with_executor(empty, &executor).await.unwrap();
    assert_eq!(results.len(), 3);
    assert!(results
        .iter()
        .all(|result| result.positions().unwrap().is_empty()));
    assert_eq!(executor.sizes.lock().unwrap().len(), 3);
}
