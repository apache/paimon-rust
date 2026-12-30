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

//! Cross-language read-back of a primary-key vector table WRITTEN BY JAVA.
//!
//! Unlike `pk_vector_baseline_test` (which builds its table entirely on the Rust
//! write path), this test opens a table directory produced by Apache Paimon's
//! Java writer with the production `ivf-flat` primary-key vector indexer, and
//! asserts Rust reads + searches it correctly. It validates the cross-language
//! contract at the table-metadata layer (snapshot / manifest / data-file
//! `level`+`file_source` / `GlobalIndexMeta` / the `PrimaryKeyIndexSourceMeta` frame);
//! the ANN segment interior is the same native core on both sides
//! (`paimon-vindex-core` <-> its JNI wrapper), so a divergence here would be a
//! real metadata-parse bug, not a fixture artifact.
//!
//! Physical-position contract: Java never writes `first_row_id` on a primary-key
//! table (row-tracking is forbidden for PK tables), so the committed data files
//! below carry NO `first_row_id`. Row identity is therefore physical
//! `(file, position)`. Search returns those positions with scores; a projected
//! result read must retrieve the same rows without inventing global row IDs.

use std::collections::HashMap;
use std::path::Path;

use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
use arrow_array::{Array, ArrayRef, Float32Array, Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use paimon::catalog::Identifier;
use paimon::io::{FileIO, FileIOBuilder};
use paimon::table::{SchemaManager, Table};
use std::sync::Arc;

const VECTOR_COLUMN: &str = "embedding";
const FIXTURE: &str = "testdata/pkvector/pk_vector_ivf_flat";

/// The exact vectors the Java generator wrote, `id == row position`. Query is
/// `[0, 0]`; squared-L2 distances are the squared norms `[0, 1, 4, 9, 16]`.
const VECTORS: &[[f32; 2]] = &[[0.0, 0.0], [1.0, 0.0], [2.0, 0.0], [3.0, 0.0], [4.0, 0.0]];

fn l2_score(distance: f32) -> f32 {
    1.0 / (1.0 + distance)
}

/// Brute-force exact squared-L2 top-k over the fixture rows -> `(position, distance)`
/// ascending by distance. `position == vector index == id` because the fixture
/// pins `id == row position`.
fn analytic_topk(query: &[f32], k: usize) -> Vec<(u64, f32)> {
    let mut scored: Vec<(u64, f32)> = VECTORS
        .iter()
        .enumerate()
        .map(|(pos, v)| {
            let dist: f32 = v
                .iter()
                .zip(query.iter())
                .map(|(a, b)| (a - b) * (a - b))
                .sum();
            (pos as u64, dist)
        })
        .collect();
    scored.sort_by(|a, b| a.1.total_cmp(&b.1));
    scored.truncate(k);
    scored
}

/// Open the committed Java-written table directory. Copies the fixture into a
/// fresh temp dir first so the read path has a private `file://` root (mirrors
/// how `global_index_scanner.rs` fixtures stage into a temp dir), and so a stray
/// write during read can never mutate the committed testdata.
async fn open_java_fixture() -> (tempfile::TempDir, Table) {
    let manifest_dir = env!("CARGO_MANIFEST_DIR");
    let src = Path::new(manifest_dir).join(FIXTURE);
    let tmp = tempfile::tempdir().expect("create temp dir");
    let dst = tmp.path().join("pk_vector_ivf_flat");
    copy_dir(&src, &dst);

    let location = format!("file://{}", dst.display());
    let file_io: FileIO = FileIOBuilder::new("file").build().expect("build fs FileIO");
    let schema = SchemaManager::new(file_io.clone(), location.clone())
        .latest()
        .await
        .expect("failed to list schemas")
        .expect("fixture table has no schema");
    let table = Table::new(
        file_io,
        Identifier::new("default", "pk_vector_ivf_flat"),
        location,
        (*schema).clone(),
        None,
    );
    (tmp, table)
}

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if from.is_dir() {
            copy_dir(&from, &to);
        } else {
            std::fs::copy(&from, &to).unwrap();
        }
    }
}

fn batch_i32(batches: &[RecordBatch], col: &str) -> Vec<i32> {
    batches
        .iter()
        .flat_map(|b| {
            let idx = b.schema().index_of(col).unwrap();
            b.column(idx)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

fn batch_f32(batches: &[RecordBatch], col: &str) -> Vec<f32> {
    batches
        .iter()
        .flat_map(|b| {
            let idx = b.schema().index_of(col).unwrap();
            b.column(idx)
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect()
}

// Gated off Windows: the fixture is opened via a `file://` URL built from a
// tempdir path, matching how the sibling `pk_vector_baseline_test` and
// `rest_catalog_test` gate their `file://` tempdir tests.
#[cfg(not(target_os = "windows"))]
#[tokio::test]
async fn reads_back_java_written_pk_vector_table() {
    let (_tmp, table) = open_java_fixture().await;
    let query = vec![0.0f32, 0.0];
    let k = 3;

    let expected = analytic_topk(&query, k);
    let expected_ids: Vec<i32> = expected.iter().map(|(id, _)| *id as i32).collect();
    let expected_scores: Vec<f32> = expected.iter().map(|(_, d)| l2_score(*d)).collect();
    // Guard against silent drift of the analytic ground truth.
    assert_eq!(
        expected_ids,
        vec![0, 1, 2],
        "fixture top-3 ids must be [0, 1, 2]"
    );

    // Java PK files need no first_row_id: the result retains physical positions.
    let scored = table
        .new_vector_search_builder()
        .with_vector_column(VECTOR_COLUMN)
        .with_query_vector(query.clone())
        .with_limit(k)
        .execute()
        .await
        .unwrap();
    assert!(scored.row_ids().is_err());
    assert_eq!(
        scored
            .positions()
            .unwrap()
            .iter()
            .map(|p| p.row_position as i32)
            .collect::<Vec<_>>(),
        expected_ids
    );

    // the result reader materializes rows by physical position, so it MUST succeed
    // and emit the top-k best-first. The `id` column cross-checks the
    // position->id mapping (the fixture pins them equal) and `__paimon_search_score`
    // carries the metric score.
    let mut builder = table.new_vector_search_builder();
    builder
        .with_vector_column(VECTOR_COLUMN)
        .with_query_vector(query)
        .with_limit(k);
    let batches = async {
        builder
            .execute()
            .await?
            .new_read_builder()
            .with_projection(&["id"])
            .read()
            .await
    }
    .await
    .expect("primary-key vector read over the Java fixture failed")
    .try_collect::<Vec<_>>()
    .await
    .expect("collecting read batches failed");

    let ids = batch_i32(&batches, "id");
    assert_eq!(
        ids, expected_ids,
        "materialized `id` column must be best-first and match the analytic top-k"
    );

    let scores = batch_f32(&batches, "__paimon_search_score");
    assert_eq!(scores.len(), k);
    for (got, want) in scores.iter().zip(&expected_scores) {
        assert!(
            (got - want).abs() < 1e-4,
            "materialized score diverges: got {got}, want {want}"
        );
    }
}

#[cfg(not(target_os = "windows"))]
#[tokio::test]
async fn primary_key_search_uses_table_metric_for_refinement_and_range_validation() {
    use paimon::table::VectorDistanceRange;

    let (_tmp, original) = open_java_fixture().await;
    let table = original.copy_with_options(HashMap::from([(
        "fields.embedding.distance.metric".into(),
        "inner_product".into(),
    )]));
    // Java's PrimaryKeyBatchVectorRead recalls from the L2 index, then
    // reranks the four candidates using the table's inner product.
    let mut batch = table.new_batch_vector_search_builder();
    batch
        .with_vector_column(VECTOR_COLUMN)
        .with_query_vectors(vec![vec![1., 0.], vec![4., 0.]])
        .with_limit(2);
    let hits = |result: &paimon::table::GlobalIndexResult| {
        result
            .positions()
            .unwrap()
            .iter()
            .map(|p| (p.row_position, p.score))
            .collect::<Vec<_>>()
    };
    let ann = batch.execute().await.unwrap();
    assert_eq!(hits(&ann[0]), [(1, 1.), (0, 0.5)]);
    assert_eq!(hits(&ann[1]), [(4, 1.), (3, 0.5)]);
    let refined = batch
        .with_options(HashMap::from([("ivf.refine_factor".into(), "2".into())]))
        .execute()
        .await
        .unwrap();
    assert_eq!(hits(&refined[0]), [(3, 3.), (2, 2.)]);
    assert_eq!(hits(&refined[1]), [(4, 16.), (3, 12.)]);

    let mut single = table.new_vector_search_builder();
    single
        .with_vector_column(VECTOR_COLUMN)
        .with_query_vector(vec![1., 0.])
        .with_limit(2);
    // The explicit metric guard always checks the persisted index.
    let error = single
        .with_expected_distance_metric("inner_product")
        .execute()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("index uses l2"), "{error}");
    let expected_l2 = single
        .with_expected_distance_metric("l2")
        .execute()
        .await
        .unwrap();
    assert_eq!(hits(&expected_l2), hits(&ann[0]));
    let error = single
        .with_distance_range(VectorDistanceRange::closed(0., 4.).unwrap())
        .execute()
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("does not match configured metric"),
        "{error}"
    );
}

#[cfg(not(target_os = "windows"))]
fn extra_vector() -> RecordBatch {
    let element = Arc::new(Field::new("element", DataType::Float32, true));
    let mut vector =
        FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(element.clone());
    vector.values().append_slice(&[0.5, 0.0]);
    vector.append(true);
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("embedding", DataType::FixedSizeList(element, 2), true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![100])) as ArrayRef,
            Arc::new(vector.finish()),
        ],
    )
    .unwrap()
}

#[cfg(not(target_os = "windows"))]
#[tokio::test]
async fn mixed_index_and_table_metrics_use_comparable_scores() {
    let (_tmp, table) = open_java_fixture().await;
    let write_only = table.copy_with_options(HashMap::from([("write-only".into(), "true".into())]));
    let write_builder = write_only.new_write_builder();
    let mut writer = write_builder.new_write().unwrap();
    writer.write_arrow_batch(&extra_vector()).await.unwrap();
    let mut messages = writer.prepare_commit().await.unwrap();
    // Simulate a compacted file that has no ANN segment.
    messages[0].new_files[0].level = 1;
    messages[0].new_files[0].file_source = Some(1);
    paimon::table::TableCommit::new(write_only, "unindexed".into())
        .commit(messages)
        .await
        .unwrap();

    let mixed = table.copy_with_options(HashMap::from([
        (
            "fields.embedding.distance.metric".into(),
            "inner_product".into(),
        ),
        ("vector-index.search-mode".into(), "full".into()),
    ]));
    // The L2 index recalls 1 and 0. The raw vector 0.5 beats 0 under IP.
    let mut batch = mixed.new_batch_vector_search_builder();
    batch
        .with_vector_column(VECTOR_COLUMN)
        .with_query_vectors(vec![vec![0.75, 0.], vec![0.25, 0.]])
        .with_limit(2);
    for (result, q) in batch.execute().await.unwrap().iter().zip([0.75, 0.25]) {
        let scores: Vec<_> = result
            .positions()
            .unwrap()
            .iter()
            .map(|p| p.score)
            .collect();
        assert_eq!(scores, vec![q, q * 0.5]);
    }
}

#[cfg(not(target_os = "windows"))]
#[tokio::test]
async fn query_options_do_not_override_the_table_metric() {
    let (_tmp, table) = open_java_fixture().await;
    let write_builder = table.new_write_builder();
    let mut writer = write_builder.new_write().unwrap();
    writer.write_arrow_batch(&extra_vector()).await.unwrap();
    write_builder
        .new_commit()
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
    for metric in ["inner_product", "cosine"] {
        for refine in [None, Some("2")] {
            let mut options = HashMap::from([("ivf-flat.metric".into(), metric.into())]);
            if let Some(refine) = refine {
                options.insert("ivf.refine_factor".into(), refine.into());
            }
            let mut builder = table.new_vector_search_builder();
            builder
                .with_vector_column(VECTOR_COLUMN)
                .with_query_vector(vec![0.0, 0.0])
                .with_limit(3)
                .with_options(options.clone());
            let result = builder.execute().await.unwrap();
            let positions = result.positions().unwrap();
            assert_eq!(
                positions.iter().map(|p| p.score).collect::<Vec<_>>(),
                vec![1.0, 0.8, 0.5]
            );
            let batches = result
                .new_read_builder()
                .with_projection(&["id"])
                .read()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(batch_i32(&batches, "id"), vec![0, 100, 1]);

            let mut batch = table.new_batch_vector_search_builder();
            batch
                .with_vector_column(VECTOR_COLUMN)
                .with_query_vectors(vec![vec![0.0, 0.0]; 2])
                .with_limit(3)
                .with_options(options);
            for result in batch.execute().await.unwrap() {
                let positions = result.positions().unwrap();
                assert_eq!(
                    positions.iter().map(|p| p.score).collect::<Vec<_>>(),
                    vec![1.0, 0.8, 0.5]
                );
                let batches = result
                    .new_read_builder()
                    .with_projection(&["id"])
                    .read()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert_eq!(batch_i32(&batches, "id"), vec![0, 100, 1]);
            }
        }
    }
}

#[cfg(not(target_os = "windows"))]
#[tokio::test]
async fn transported_plan_preserves_pruned_source_ann_in_fast_and_detail_modes() {
    let (_tmp, base) = open_java_fixture().await;
    let mut scan_builder = base.new_vector_search_builder();
    scan_builder.with_vector_column(VECTOR_COLUMN);
    let plan = scan_builder.new_scan().unwrap().plan().await.unwrap();
    let snapshot = plan.snapshot().cloned();
    assert_eq!(plan.splits().len(), 1);

    let paimon::table::SearchScanSplit::PrimaryKey {
        data_split,
        payloads,
        uncovered_data_files,
        ..
    } = &plan.splits()[0]
    else {
        panic!("expected primary-key vector search split");
    };
    assert!(uncovered_data_files.is_empty());
    assert_eq!(payloads.len(), 1);
    assert_eq!(data_split.data_files().len(), 1);

    // Append a synthetic pruned sibling file after the real file so the real
    // file's ordinals [0..5) remain intact while the payload becomes a strict
    // superset of the split's active files.
    let mut pruned_payload = payloads[0].clone();
    let gim = pruned_payload.global_index_meta.as_mut().unwrap();
    let existing = paimon::spec::PrimaryKeyIndexSourceMeta::from_global_index_meta(gim).unwrap();
    let mut expanded_sources = existing.source_files().to_vec();
    expanded_sources.push(
        paimon::spec::PrimaryKeyIndexSourceFile::new("zzz-pruned.parquet".to_string(), 3).unwrap(),
    );
    let expanded =
        paimon::spec::PrimaryKeyIndexSourceMeta::new(existing.data_level(), expanded_sources)
            .unwrap();
    gim.source_meta = Some(expanded.serialize().unwrap());

    let transported = paimon::table::VectorScanPlan::new(
        snapshot,
        vec![paimon::table::SearchScanSplit::PrimaryKey {
            data_split: data_split.clone(),
            payloads: vec![pruned_payload],
            uncovered_data_files: Vec::new(),
            row_ranges_by_file: HashMap::from([(
                data_split.data_files()[0].file_name.clone(),
                vec![paimon::table::RowRange::new(3, 3)],
            )]),
        }],
    )
    .unwrap();

    for mode in ["fast", "detail"] {
        let table = base.copy_with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            mode.into(),
        )]));
        let mut builder = table.new_vector_search_builder();
        builder
            .with_vector_column(VECTOR_COLUMN)
            .with_query_vector(vec![0.0, 0.0])
            .with_limit(2);
        let result = builder
            .new_read()
            .unwrap()
            .read(transported.clone())
            .await
            .unwrap();
        let batches = result
            .new_read_builder()
            .with_projection(&["id"])
            .read()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            batch_i32(&batches, "id"),
            vec![3],
            "transported pruned-source plan must keep surviving file in {mode} mode"
        );
    }
}

#[cfg(not(target_os = "windows"))]
#[tokio::test]
async fn distance_range_on_java_index_reads_only_in_band_positions() {
    use paimon::table::VectorDistanceRange;
    let (_tmp, table) = open_java_fixture().await;
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column(VECTOR_COLUMN)
        .with_query_vector(vec![0.0, 0.0])
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "fast".into(),
        )]))
        .with_distance_range(VectorDistanceRange::closed(1.0, 9.0).unwrap());
    let all = search.execute().await.unwrap();
    let rows = all
        .new_read_builder()
        .with_projection(&["id"])
        .read()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batch_i32(&rows, "id"), [1, 2, 3]);
    assert_eq!(
        batch_f32(&rows, "__paimon_search_score"),
        [l2_score(1.0), l2_score(4.0), l2_score(9.0)]
    );

    let top = search.with_limit(2).execute().await.unwrap();
    let hits = top.positions().unwrap();
    assert_eq!(hits.len(), 2);
    assert_eq!((hits[0].row_position, hits[1].row_position), (1, 2));
}
