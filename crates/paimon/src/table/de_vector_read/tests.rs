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
use crate::io::{FileIO, FileIOBuilder};
use crate::spec::{
    BinaryRow, CoreOptions, DataField, DataType, FileKind, GlobalIndexMeta, IndexFileMeta,
    IndexManifestEntry, IntType, ROW_ID_FIELD_NAME,
};
use crate::table::pk_vector_position_read::{PKEY_VECTOR_POSITION_COLUMN, SEARCH_SCORE_COLUMN};
use crate::table::vector_search_common::configured_refine_factor;
use crate::table::vector_search_common::{collect_ranked_rows, reorder_and_strip_position};
use crate::table::vector_search_test_utils::{
    build_vindex_segment_bytes, de_vector_table, id_gt_filter, pk_vector_table,
};
use crate::table::{find_field_id_by_name, RowRange};
use crate::vector_search::{ScoredRowIds, VectorSearch};
use crate::vindex::pkvector::metric::VectorSearchMetric;
use crate::vindex::IVF_FLAT_IDENTIFIER;
use arrow_array::builder::{FixedSizeListBuilder, Float32Builder, ListBuilder};
use arrow_array::{Array, ArrayRef, Float32Array, Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::sync::Arc;

fn l2_score(distance: f32) -> f32 {
    VectorSearchMetric::L2.distance_to_score(distance)
}

fn make_field(id: i32, name: &str) -> DataField {
    DataField::new(id, name.to_string(), DataType::Int(IntType::default()))
}

fn eval_context<'a>(
    file_io: &'a FileIO,
    options: &'a HashMap<String, String>,
    fields: &'a [DataField],
    next_row_id: Option<i64>,
) -> VectorSearchEvaluation<'a> {
    VectorSearchEvaluation {
        table: None,
        file_io,
        table_path: "memory:///test_table",
        table_options: options,
        schema_fields: fields,
        next_row_id,
        filter: None,
        row_range: None,
    }
}

fn make_vector_entry(
    file_name: &str,
    index_type: &str,
    kind: FileKind,
    index_field_id: i32,
) -> IndexManifestEntry {
    IndexManifestEntry {
        kind,
        partition: vec![],
        bucket: 0,
        index_file: IndexFileMeta {
            index_type: index_type.to_string(),
            file_name: file_name.to_string(),
            file_size: 100,
            row_count: 10,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: 9,
                index_field_id,
                extra_field_ids: None,
                source_meta: None,
                index_meta: None,
            }),
        },
        version: 1,
    }
}

// ---- Task B: search-and-read (`GlobalIndexResultReadBuilder::read`) tests ----

/// Build a small materialization batch: user column `id: Int32`, the internal
/// `_PKEY_VECTOR_POSITION: Int64`, and `__paimon_search_score: Float32` (mirroring
/// what `PkVectorIndexedSplitRead` emits for a single file).
fn materialized_batch(rows: &[(i32, i64, f32)]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new(PKEY_VECTOR_POSITION_COLUMN, ArrowDataType::Int64, false),
        ArrowField::new(SEARCH_SCORE_COLUMN, ArrowDataType::Float32, false),
    ]));
    let ids = Int32Array::from(rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>());
    let positions = Int64Array::from(rows.iter().map(|(_, pos, _)| *pos).collect::<Vec<_>>());
    let scores = Float32Array::from(rows.iter().map(|(_, _, s)| *s).collect::<Vec<_>>());
    RecordBatch::try_new(
        schema,
        vec![Arc::new(ids), Arc::new(positions), Arc::new(scores)],
    )
    .unwrap()
}

fn i32_col(batch: &RecordBatch, name: &str) -> Vec<i32> {
    let idx = batch.schema().index_of(name).unwrap();
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .to_vec()
}

fn f32_col(batch: &RecordBatch, name: &str) -> Vec<f32> {
    let idx = batch.schema().index_of(name).unwrap();
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[test]
fn vindex_concurrency_limits_are_independent() {
    let default_options = HashMap::new();
    let default_core = CoreOptions::new(&default_options);
    assert_eq!(
        vindex_concurrency_limits(&default_core, 1, 32).unwrap(),
        (1, 64)
    );
    assert_eq!(
        vindex_concurrency_limits(&default_core, 8, 4).unwrap(),
        (4, 64)
    );

    let options = HashMap::from([(
        "global-index.vindex.read-thread-num".to_string(),
        "48".to_string(),
    )]);
    let core = CoreOptions::new(&options);
    assert_eq!(vindex_concurrency_limits(&core, 1, 32).unwrap(), (1, 48));
    assert_eq!(vindex_concurrency_limits(&core, 8, 4).unwrap(), (4, 48));
}

#[test]
fn test_find_field_id_by_name() {
    let fields = vec![make_field(1, "id"), make_field(2, "embedding")];
    assert_eq!(find_field_id_by_name(&fields, "embedding"), Some(2));
    assert_eq!(find_field_id_by_name(&fields, "nonexistent"), None);
}

#[test]
fn shared_include_filter_is_localized_once_per_index_shard() {
    let include_row_ids = RoaringTreemap::from_iter([101, 205, 999]);
    let localized =
        localize_shared_include_row_ids(&include_row_ids, &[(100, 109), (200, 209), (300, 309)])
            .unwrap();

    assert_eq!(
        localized[0].as_ref().unwrap().iter().collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(
        localized[1].as_ref().unwrap().iter().collect::<Vec<_>>(),
        vec![5]
    );
    assert!(localized[2].is_none(), "an empty shard must be skipped");
}

#[test]
fn shared_batch_include_filter_requires_the_same_arc() {
    let shared = Arc::new(RoaringTreemap::from_iter([1, 2, 3]));
    let mut shared_searches = vec![
        VectorSearch::new(vec![1.0, 0.0], 2, "embedding".to_string()).unwrap(),
        VectorSearch::new(vec![0.0, 1.0], 2, "embedding".to_string()).unwrap(),
    ];
    for search in &mut shared_searches {
        search.set_shared_include_row_ids(Arc::clone(&shared));
    }
    let detected = shared_batch_include_row_ids(&shared_searches).unwrap();
    assert!(Arc::ptr_eq(detected, &shared));

    let mut equal_but_distinct = shared_searches.clone();
    equal_but_distinct[1]
        .set_shared_include_row_ids(Arc::new(RoaringTreemap::from_iter([1, 2, 3])));
    assert!(shared_batch_include_row_ids(&equal_but_distinct).is_none());

    let mut owned = shared_searches;
    owned[1] = owned[1]
        .clone()
        .with_include_row_ids(RoaringTreemap::from_iter([1, 2, 3]));
    assert!(shared_batch_include_row_ids(&owned).is_none());
}

#[test]
fn shared_raw_filter_does_not_expand_row_query_associations() {
    let shared = Arc::new(RoaringTreemap::from_iter(0..1_000));
    let mut searches = (0..128)
        .map(|_| VectorSearch::new(vec![1.0, 0.0], 2, "embedding".to_string()).unwrap())
        .collect::<Vec<_>>();
    for search in &mut searches {
        search.set_shared_include_row_ids(Arc::clone(&shared));
    }

    let plan = RawScoringPlan::new(&searches, RawVectorMetric::L2);
    let expanded_associations = plan
        .candidate_query_indices
        .values()
        .map(Vec::len)
        .sum::<usize>();

    assert_eq!(
        expanded_associations, 0,
        "one shared bitmap must stay O(B + Q), not expand to O(B * Q)"
    );
    assert_eq!(plan.shared_filter_groups.len(), 1);
    assert!(Arc::ptr_eq(
        &plan.shared_filter_groups[0].include_row_ids,
        &shared
    ));
    assert_eq!(plan.shared_filter_groups[0].query_indices.len(), 128);
}

#[test]
fn scheduled_vector_transport_restores_one_shared_raw_filter_per_bitmap() {
    let shared = Arc::new(RoaringTreemap::from_iter(0..100_000));
    let mut searches = (0..128)
        .map(|_| VectorSearch::new(vec![1.0, 0.0], 2, "embedding".into()).unwrap())
        .collect::<Vec<_>>();
    for search in &mut searches {
        search.set_shared_include_row_ids(Arc::clone(&shared));
        search.expected_distance_metric = Some("l2".into());
        search.options = HashMap::from([
            (
                "global-index.diskann.index-columns".into(),
                "embedding".into(),
            ),
            ("opaque.parameter".into(), "unchanged".into()),
        ]);
    }
    let wire = TaskVectorQueries::capture(&searches).unwrap();
    assert_eq!(
        wire.filters.len(),
        1,
        "encode a shared bitmap once per query batch"
    );
    let restored = wire.restore(false).unwrap();
    assert!(wire.restore(true).is_err());
    assert!(restored.iter().all(
        |search| search.options["global-index.diskann.index-columns"] == "embedding"
            && search.options["opaque.parameter"] == "unchanged"
            && search.expected_distance_metric.as_deref() == Some("l2")
    ));
    let restored_shared = shared_batch_include_row_ids(&restored).unwrap();
    assert_eq!(restored_shared.as_ref(), shared.as_ref());
    let scoring = RawScoringPlan::new(&restored, RawVectorMetric::L2);
    assert!(
        scoring.candidate_query_indices.is_empty(),
        "shared filters must not expand row × query associations"
    );
    assert_eq!(scoring.shared_filter_groups.len(), 1);
    assert_eq!(
        scoring.shared_filter_groups[0].query_indices.len(),
        searches.len()
    );
}

#[test]
fn shared_raw_filter_prunes_unindexed_ranges_before_reading() {
    let shared = Arc::new(RoaringTreemap::from_iter([7, 1_000, 1_001, 900_000]));
    let mut searches = (0..128)
        .map(|_| VectorSearch::new(vec![1.0, 0.0], 2, "embedding".to_string()).unwrap())
        .collect::<Vec<_>>();
    for search in &mut searches {
        search.set_shared_include_row_ids(Arc::clone(&shared));
    }

    let raw_ranges = vec![RowRange::new(0, 999_999)];
    assert_eq!(
        prune_raw_ranges_by_include_row_ids(&raw_ranges, &searches).unwrap(),
        vec![
            RowRange::new(7, 7),
            RowRange::new(1_000, 1_001),
            RowRange::new(900_000, 900_000),
        ]
    );
}

#[test]
fn test_raw_vector_score_matches_java_metric_semantics() {
    let l2 = compute_raw_vector_score(&[1.0, 2.0], &[1.0, 4.0], RawVectorMetric::L2);
    assert!((l2 - 0.2).abs() < 1e-6);
    assert_eq!(
        compute_raw_vector_score(&[1.0, 2.0], &[3.0, 4.0], RawVectorMetric::InnerProduct),
        11.0
    );
    let cosine = compute_raw_vector_score(&[1.0, 0.0], &[1.0, 1.0], RawVectorMetric::Cosine);
    assert!((cosine - std::f32::consts::FRAC_1_SQRT_2).abs() < 1e-6);
    assert_eq!(
        compute_raw_vector_score(&[0.0, 0.0], &[1.0, 1.0], RawVectorMetric::Cosine),
        0.0
    );
}

#[test]
fn test_raw_vector_score_matrix_matches_scalar_metrics() {
    let stored = [1.0, 2.0, 3.0, 4.0, 0.0, 0.0];
    let queries = [[1.0, 1.0], [-1.0, 2.0], [0.0, 0.0]];
    let query_indices = vec![0, 1, 2];

    for metric in [
        RawVectorMetric::L2,
        RawVectorMetric::Cosine,
        RawVectorMetric::InnerProduct,
    ] {
        let matrix_scores = if metric == RawVectorMetric::Cosine {
            let stored = stored.map(f64::from);
            let queries = queries.map(|query| query.map(f64::from));
            let stored_norms: Vec<_> = stored
                .as_chunks::<2>()
                .0
                .iter()
                .map(|row| DenseCosineNorm::new(row))
                .collect();
            let query_norms = queries.map(|query| cosine_norm(&query));
            compute_raw_cosine_score_matrix(
                &stored,
                &stored_norms,
                queries.as_flattened(),
                &query_norms,
                &query_indices,
                2,
            )
        } else {
            compute_raw_vector_score_matrix(
                &stored,
                3,
                queries.as_flattened(),
                3,
                2,
                &RawVectorNorms::new(queries.iter().map(<[_; 2]>::as_slice), metric),
                &query_indices,
                metric,
            )
        }
        .unwrap();
        for (row_index, stored_vector) in stored.as_chunks::<2>().0.iter().enumerate() {
            for (query_index, query) in queries.iter().enumerate() {
                let expected = compute_raw_vector_score(query, stored_vector, metric);
                let actual = matrix_scores[query_index * 3 + row_index];
                assert!(
                    (actual - expected).abs() < 1e-5,
                    "metric={metric:?}, row={row_index}, query={query_index}: {actual} != {expected}"
                );
            }
        }
    }

    let non_finite_score = compute_raw_vector_score_matrix(
        &[f32::INFINITY, 0.0],
        1,
        &[1.0, 0.0],
        1,
        2,
        &RawVectorNorms::new(std::iter::once(&[1.0, 0.0][..]), RawVectorMetric::L2),
        &[0],
        RawVectorMetric::L2,
    )
    .unwrap()[0];
    assert_eq!(non_finite_score, 0.0);
}

#[test]
fn test_raw_cosine_matrix_refines_mixed_sign_rounding_bounds() {
    let dimension = 256;
    let epsilon = 2.0_f32.powi(-22);
    let mut query = vec![epsilon; dimension];
    query[..128].fill(1.0);
    query[0] = 2.0;
    let mut other_query = query.clone();
    other_query[0] = 3.0;
    let mut row = vec![epsilon; dimension];
    row[128..192].fill(1.0);
    row[192..].fill(-1.0);
    let mut other_row = row.clone();
    other_row[0] = -epsilon;
    let queries = [&query, &other_query];
    let query_norms = queries.map(|query| cosine_norm(query));
    let norm_product = query_norms[0] * cosine_norm(&row);
    let dot = 129.0 * f64::from(epsilon);
    assert!(CosineOutput::Similarity
        .try_round_from_dot(
            CosineDot::Approximate {
                value: dot,
                absolute_sum_bound: norm_product,
            },
            norm_product,
            dimension,
        )
        .is_err());
    assert_eq!(
        CosineOutput::Similarity.try_round_from_dot(
            CosineDot::Approximate {
                value: dot,
                absolute_sum_bound: 257.0 * f64::from(epsilon),
            },
            norm_product,
            dimension,
        ),
        Ok(cosine_similarity(&query, query_norms[0], &row))
    );

    // Exercise pairwise refinement, batched refinement, and partial blocks
    // in both result dimensions.
    let block_edge = RAW_COSINE_ABSOLUTE_BLOCK_VECTORS + 1;
    for (query_count, row_count) in [(4, 2), (4, 32), (4, block_edge), (block_edge, 32)] {
        let query_indices: Vec<_> = [1, 0].into_iter().cycle().take(query_count).collect();
        let query_matrix: Vec<_> = query_indices
            .iter()
            .flat_map(|&index| queries[index].iter().copied().map(f64::from))
            .collect();
        let rows: Vec<_> = [&row, &other_row]
            .into_iter()
            .cycle()
            .take(row_count)
            .collect();
        let stored: Vec<_> = rows
            .iter()
            .flat_map(|row| row.iter().copied().map(f64::from))
            .collect();
        let stored_norms: Vec<_> = stored
            .chunks_exact(dimension)
            .map(DenseCosineNorm::new)
            .collect();
        let scores = compute_raw_cosine_score_matrix(
            &stored,
            &stored_norms,
            &query_matrix,
            &query_norms,
            &query_indices,
            dimension,
        )
        .unwrap();
        for (&query_index, scores) in query_indices.iter().zip(scores.chunks_exact(row_count)) {
            for (row, &score) in rows.iter().zip(scores) {
                assert_eq!(
                    score,
                    cosine_similarity(queries[query_index], query_norms[query_index], row)
                );
            }
        }
    }
}

#[test]
fn test_raw_cosine_matrix_certifies_orthogonal_integer_dots() {
    let dimension = 256;
    let hadamard = |row: usize| {
        (0..dimension).map(move |column| {
            if (row & column).count_ones().is_multiple_of(2) {
                1.0
            } else {
                -1.0
            }
        })
    };
    for (query_scale, stored_scale) in [
        (1.0, 1.0),
        (1.0 / 16.0, 1.0 / 16.0),
        (1.0 / 16.0, 1.0 / 32.0),
    ] {
        let queries: Vec<_> = (0..4).flat_map(hadamard).map(|v| v * query_scale).collect();
        let stored: Vec<_> = (4..20)
            .flat_map(hadamard)
            .map(|v| v * stored_scale)
            .collect();
        let stored_norms: Vec<_> = stored
            .chunks_exact(dimension)
            .map(DenseCosineNorm::new)
            .collect();
        let query_norms = queries
            .chunks_exact(dimension)
            .map(cosine_norm)
            .collect::<Vec<_>>();
        assert!(integer_dot_is_exact(
            scaled_integer_max(&queries),
            scaled_integer_max(&stored),
            dimension
        ));
        let scores = compute_raw_cosine_score_matrix(
            &stored,
            &stored_norms,
            &queries,
            &query_norms,
            &[0, 1, 2, 3],
            dimension,
        )
        .unwrap();
        assert_eq!(scores, vec![0.0; 4 * 16]);
    }
    let large = 2.0_f64.powi(26);
    assert!(!integer_dot_is_exact(Some(large), Some(large), dimension));
    assert_eq!(scaled_integer_max(&[1.0, 0.25]), Some(4.0));
    assert_eq!(scaled_integer_max(&[-0.375, 0.25, -0.0]), Some(3.0));
    assert_eq!(scaled_integer_max(&[2.0_f64.powi(53), 1.0]), None);
    assert_eq!(scaled_integer_max(&[1.0, f64::INFINITY]), None);
}

#[test]
fn test_raw_vector_score_matrix_l2_preserves_large_finite_distances() {
    let dimension = 128;
    let query = vec![1.0e10_f32; dimension];
    let mut nearby = query.clone();
    nearby[0] += 1024.0;
    let mut stored = query.clone();
    stored.extend_from_slice(&nearby);
    let queries = query.repeat(4);
    let query_indices = vec![0, 1, 2, 3];

    let matrix_scores = compute_raw_vector_score_matrix(
        &stored,
        2,
        &queries,
        4,
        dimension,
        &RawVectorNorms::new(queries.chunks_exact(dimension), RawVectorMetric::L2),
        &query_indices,
        RawVectorMetric::L2,
    )
    .unwrap();
    let exact_score = compute_raw_vector_score(&query, &query, RawVectorMetric::L2);
    let nearby_score = compute_raw_vector_score(&query, &nearby, RawVectorMetric::L2);

    for query_index in 0..4 {
        assert_eq!(matrix_scores[query_index * 2], exact_score);
        assert_eq!(matrix_scores[query_index * 2 + 1], nearby_score);
        assert!(matrix_scores[query_index * 2] > matrix_scores[query_index * 2 + 1]);
    }
}

#[test]
fn test_raw_vector_cosine_avoids_squared_norm_product_overflow() {
    let query = [1.0e15_f32, 0.0];
    let query_norm = cosine_norm(&query);
    let values = Float32Array::from(query.to_vec());
    let scalar_score = compute_raw_vector_score_from_values(
        &query,
        Some(query_norm),
        &values,
        0,
        2,
        RawVectorMetric::Cosine,
    );
    assert!((scalar_score - 1.0).abs() < 1e-6);

    let query = query.map(f64::from);
    let queries = query.repeat(4);
    let matrix_scores = compute_raw_cosine_score_matrix(
        &query,
        &[DenseCosineNorm::new(&query)],
        &queries,
        &[query_norm; 4],
        &[0, 1, 2, 3],
        2,
    )
    .unwrap();
    assert!(matrix_scores
        .iter()
        .all(|score| (*score - 1.0).abs() < 1e-6));
}

#[test]
fn test_raw_cosine_top_k_is_invariant_to_vector_scale() {
    for scale in [1.0e20_f32, 1.0e-23_f32] {
        assert_raw_cosine_top_one(
            &[scale, 0.0],
            &[&[-scale, 0.0], &[scale, 0.0], &[0.0, scale]],
            11,
            1.0,
        );
    }
}

#[test]
fn test_raw_cosine_top_k_orders_near_parallel_with_underflowing_squares() {
    let scale = 2.0_f32.powi(-63);
    let mut query = [0.0; 257];
    query[256] = scale;
    let mut nearly_parallel = [scale * 2.0_f32.powi(-12); 257];
    nearly_parallel[256] = scale;
    assert_raw_cosine_top_one(&query, &[&nearly_parallel, &query], 11, 1.0);
}

#[test]
fn test_raw_cosine_top_k_orders_near_orthogonal_with_underflowing_dot() {
    let similarity = 2.0_f32.powi(-24);
    for scale in [1.0, 2.0_f32.powi(-63)] {
        assert_raw_cosine_top_one(
            &[scale, 0.0],
            &[&[0.0, scale], &[scale * similarity, scale]],
            11,
            similarity,
        );
    }
}

#[test]
fn test_raw_cosine_top_k_orders_mixed_scale_candidates() {
    let query = [3.0, 13.0];
    let exact = [895.0 * query[0], 895.0 * query[1]];
    for scale in [1.0, 2.0_f32.powi(64)] {
        let nearby = [40.0 * scale, 173.0 * scale];
        assert_raw_cosine_top_one(&query, &[&exact, &nearby], 10, 1.0);
    }
}

#[test]
fn test_raw_cosine_top_k_preserves_same_sign_terms_at_rounding_midpoint() {
    let large = 2.0_f32.powi(32);
    let small = 2.0_f32.powi(-12);
    let tiny = 2.0_f32.powi(-27);
    let query = [large, 0.0, 1.0, small, tiny, tiny, tiny, tiny];
    let first = [0.0, large, 1.0, small, 0.0, 0.0, 0.0, 0.0];
    let second = [0.0, large, 1.0, small, tiny, tiny, tiny, tiny];
    let expected_score = 2.0_f32.powi(-64).next_up();
    assert_raw_cosine_top_one(&query, &[&first, &second], 11, expected_score);
}

#[test]
fn test_raw_cosine_top_k_preserves_small_norm_terms_in_either_order() {
    let mut query = [0.0; 66];
    query[0] = 1.0;
    let mut nearby = [2.0_f32.powi(-27); 66];
    nearby[0] = 1.0;
    nearby[1] = 2.0_f32.powi(-12);
    for _ in 0..2 {
        assert_raw_cosine_top_one(&query, &[&nearby, &query], 11, 1.0);
        query.reverse();
        nearby.reverse();
    }
}

#[test]
fn test_raw_cosine_top_k_preserves_residual_after_dot_cancellation() {
    let large = 2.0_f32.powi(64);
    let small = 2.0_f32.powi(37);
    let expected_score = 2.0_f32.powi(-55);
    assert_raw_cosine_top_one(
        &[large, small, large],
        &[&[large, 0.0, -large], &[large, small, -large]],
        11,
        expected_score,
    );
    assert_raw_cosine_top_one(
        &[large, large, small],
        &[&[large, -large, 0.0], &[large, -large, small]],
        11,
        expected_score,
    );
}

#[test]
fn test_raw_cosine_top_k_preserves_residual_across_multiple_scales() {
    let large = 2.0_f32.powi(64);
    let medium = 2.0_f32.powi(37);
    let small = 2.0_f32.powi(8);
    assert_raw_cosine_top_one(
        &[large, medium, small, large, medium],
        &[
            &[large, medium, 0.0, -large, -medium],
            &[large, medium, small, -large, -medium],
        ],
        11,
        2.0_f32.powi(-113),
    );
}

#[test]
fn test_raw_cosine_top_k_handles_many_product_scales() {
    let mut query = (0..50)
        .map(|i| 1.5 * 2.0_f32.powi(i * 17 % 240 - 120))
        .collect::<Vec<_>>();
    let mut nearby = (0..50)
        .map(|i| 1.125 * 2.0_f32.powi(i * 29 % 240 - 120))
        .collect::<Vec<_>>();
    let mut orthogonal = vec![0.0; 50];
    // The disjoint large coordinates make the positive dot product small
    // relative to the norms. Mixed signs also exercise compensation in DGEMM.
    query[0] = -query[0];
    query.extend([f32::MAX, 0.0]);
    nearby.extend([0.0, f32::MAX]);
    orthogonal.extend([0.0, f32::MAX]);
    let dot: f64 = query
        .iter()
        .zip(&nearby)
        .map(|(&q, &s)| f64::from(q) * f64::from(s))
        .sum();
    let expected_score = (dot / (cosine_norm(&query) * cosine_norm(&nearby))) as f32;
    assert_raw_cosine_top_one(&query, &[&orthogonal, &nearby], 11, expected_score);
}

fn assert_raw_cosine_top_one(
    query: &[f32],
    stored: &[&[f32]],
    expected_row_id: u64,
    expected_score: f32,
) {
    let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), query.len() as i32);
    for vector in stored {
        builder.values().append_slice(vector);
        builder.append(true);
    }
    let vectors = builder.finish();
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("embedding", vectors.data_type().clone(), false),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, false),
    ]));
    let row_ids = Int64Array::from_iter_values(10..10 + stored.len() as i64);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(vectors), Arc::new(row_ids)]).unwrap();

    for query_count in [1, RAW_SCORE_MATRIX_MIN_QUERY_COUNT] {
        let searches = (0..query_count)
            .map(|_| VectorSearch::new(query.to_vec(), 1, "embedding".to_string()).unwrap())
            .collect::<Vec<_>>();
        let scoring_plan = RawScoringPlan::new(&searches, RawVectorMetric::Cosine);
        let mut top_k = (0..query_count)
            .map(|_| RawScoreTopK::new(1))
            .collect::<Vec<_>>();
        collect_raw_batch_vector_batch(
            &batch,
            &searches,
            RawVectorMetric::Cosine,
            &scoring_plan,
            &mut top_k,
        )
        .unwrap();
        for result in top_k.into_iter().map(RawScoreTopK::into_search_result) {
            assert_eq!(
                result.row_ids,
                vec![expected_row_id],
                "query count={query_count}"
            );
            assert_eq!(result.scores, vec![expected_score]);
        }
    }
}

fn score_single_embedding_lists(
    rows: &[[f32; 3]],
    queries: &[[f32; 3]],
    mode: ListScoring,
) -> Vec<ScoredRowIds> {
    let mut builder = ListBuilder::new(FixedSizeListBuilder::new(Float32Builder::new(), 3));
    for row in rows {
        builder.values().values().append_slice(row);
        builder.values().append(true);
        builder.append(true);
    }
    let vectors = builder.finish();
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("embedding", vectors.data_type().clone(), false),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, false),
    ]));
    let row_ids = Int64Array::from_iter_values(10..10 + rows.len() as i64);
    let batch = RecordBatch::try_new(schema, vec![Arc::new(vectors), Arc::new(row_ids)]).unwrap();
    let searches = queries
        .iter()
        .map(|query| VectorSearch::new(query.to_vec(), 1, "embedding".to_string()).unwrap())
        .collect::<Vec<_>>();
    let scoring = RawBatchScoring::new(&searches, RawVectorMetric::Cosine, Some(mode)).unwrap();
    let mut top_k = (0..mode.result_count(queries.len()))
        .map(|_| RawScoreTopK::new(1))
        .collect::<Vec<_>>();
    scoring
        .collect(&batch, &searches, RawVectorMetric::Cosine, &mut top_k)
        .unwrap();
    top_k
        .into_iter()
        .map(RawScoreTopK::into_search_result)
        .collect()
}

#[test]
fn test_list_cosine_top_k_matches_single_vectors_after_dot_cancellation() {
    let tiny = 2.0_f32.powi(-27);
    let query = [1.0, tiny, 1.0];
    let rows = [[1.0, 0.0, -1.0], [1.0, tiny, -1.0]];
    let expected_score = 2.0_f32.powi(-55);
    assert_raw_cosine_top_one(&query, &[&rows[0], &rows[1]], 11, expected_score);

    for (mode, count) in [
        (ListScoring::Independent, 1),
        (ListScoring::Independent, RAW_SCORE_MATRIX_MIN_QUERY_COUNT),
        (ListScoring::MaxSim, 1),
    ] {
        let results = score_single_embedding_lists(&rows, &vec![query; count], mode);
        assert_eq!(results.len(), count);
        for result in results {
            assert_eq!(result.row_ids, [11]);
            assert_eq!(result.scores, [expected_score]);
        }
    }
}

#[test]
fn test_list_cosine_top_k_max_sim_preserves_small_terms_between_opposite_scores() {
    let tiny = 2.0_f32.powi(-27);
    let rows = [[1.0, 0.0, -1.0], [1.0, tiny, -1.0]];
    let positive = [1.0, 0.0, -1.0];
    let negative = [-1.0, 0.0, 1.0];
    let orthogonal = [1.0, tiny, 1.0];
    for queries in [
        [positive, orthogonal, negative],
        [negative, orthogonal, positive],
    ] {
        let results = score_single_embedding_lists(&rows, &queries, ListScoring::MaxSim);
        assert_eq!(results[0].row_ids, [11]);
        assert_eq!(results[0].scores, [2.0_f32.powi(-55)]);
    }
}

#[test]
fn test_raw_score_top_k_matches_full_sort_with_linear_partial_selection() {
    let limit = 7;
    let mut top_k = RawScoreTopK::new(limit);
    let mut batched_top_k = RawScoreTopK::new(limit);
    let mut expected = Vec::new();
    for row_id in 0..10_000 {
        let score = ((row_id * 37) % 101) as f32 / 10.0;
        let candidate = RawScoredRow { row_id, score };
        expected.push(candidate);
        top_k.offer(row_id, score);
        batched_top_k.offer_many(std::iter::once(candidate));
        assert!(top_k.candidates.len() < top_k.partition_size());
        assert!(batched_top_k.candidates.len() < batched_top_k.partition_size());
    }
    expected.sort_unstable_by(RawScoredRow::strongest_first);
    expected.truncate(limit);

    let result = top_k.into_search_result();
    let batched_result = batched_top_k.into_search_result();
    assert_eq!(
        result.row_ids,
        expected.iter().map(|row| row.row_id).collect::<Vec<_>>()
    );
    assert_eq!(
        result.scores,
        expected.iter().map(|row| row.score).collect::<Vec<_>>()
    );
    assert_eq!(batched_result.row_ids, result.row_ids);
    assert_eq!(batched_result.scores, result.scores);
}

#[test]
fn test_configured_raw_vector_metric_precedence_and_conflict_default() {
    let mut options = HashMap::new();
    options.insert(
        "fields.embedding.distance.metric".to_string(),
        "inner-product".to_string(),
    );
    options.insert("metric".to_string(), "cosine".to_string());
    assert_eq!(
        configured_raw_vector_metric_override(&options, "embedding").unwrap(),
        Some(RawVectorMetric::InnerProduct)
    );

    options.clear();
    options.insert("foo.metric".to_string(), "cosine".to_string());
    options.insert("bar.distance.metric".to_string(), "l2".to_string());
    assert_eq!(
        configured_raw_vector_metric_override(&options, "embedding").unwrap(),
        None
    );
}

#[test]
fn coordinator_validates_persisted_metric_even_if_worker_ignored_expectation() {
    let search = VectorSearch::new(vec![1.0], 1, "embedding".into())
        .unwrap()
        .with_expected_distance_metric("Inner-Product".into());
    let metrics = VectorMetricCheck {
        state: Default::default(),
        requested: None,
    };
    for (metric, accepted) in [
        (Some(RawVectorMetric::L2), false),
        (None, false),
        (Some(RawVectorMetric::InnerProduct), true),
    ] {
        let reply = VectorTaskScores::capture(vec![ScoredRowIds::new(vec![1], vec![0.5])], metric);
        assert_eq!(
            reply
                .restore_index_scores("index", &metrics, std::slice::from_ref(&search))
                .is_ok(),
            accepted
        );
    }
}

#[tokio::test]
async fn raw_search_rejects_mismatched_expected_metric() {
    let table = de_vector_table().await;
    let search = VectorSearch::new(vec![1.0, 0.0], 3, "embedding".into())
        .unwrap()
        .with_expected_distance_metric("cosine".into());
    let result = read_raw_batch_vector_search_with_executor(
        &crate::table::SnapshotRead::new(table.clone()),
        &[search],
        &[RowRange::new(0, 3)],
        RawVectorMetric::L2,
        None,
        None,
    )
    .await;
    assert!(
        matches!(result, Err(crate::Error::DataInvalid { message, .. })
        if message.contains("metric mismatch"))
    );
}

#[tokio::test]
async fn raw_search_without_files_uses_the_configured_indexer_default() {
    let file_io = FileIOBuilder::new("memory").build().unwrap();
    for (index_type, expected) in [
        (" IVF-FLAT ", RawVectorMetric::InnerProduct),
        ("diskann", RawVectorMetric::InnerProduct),
    ] {
        let options = HashMap::from([
            (
                "pk-vector.index.columns".to_string(),
                "embedding".to_string(),
            ),
            (
                "fields.embedding.pk-vector.index.type".to_string(),
                index_type.to_string(),
            ),
        ]);
        assert_eq!(
            resolve_raw_vector_metric(
                &file_io,
                "memory:///test_table",
                &options,
                &HashMap::new(),
                &[],
                2,
                "embedding",
                None,
            )
            .await
            .unwrap(),
            expected
        );
        let override_options = HashMap::from([("metric".to_string(), "cosine".to_string())]);
        assert_eq!(
            resolve_raw_vector_metric(
                &file_io,
                "memory:///test_table",
                &options,
                &override_options,
                &[],
                2,
                "embedding",
                None,
            )
            .await
            .unwrap(),
            RawVectorMetric::Cosine
        );
    }
    let mut table_options = HashMap::from([
        (
            "pk-vector.index.columns".to_string(),
            "embedding".to_string(),
        ),
        (
            "fields.embedding.pk-vector.index.type".to_string(),
            "ivf-flat".to_string(),
        ),
        ("fields.other.distance.metric".to_string(), "l2".to_string()),
    ]);
    for (family_metric, expected) in [
        (None, RawVectorMetric::InnerProduct),
        (Some("cosine"), RawVectorMetric::Cosine),
    ] {
        if let Some(metric) = family_metric {
            table_options.insert("ivf-flat.distance.metric".to_string(), metric.to_string());
        }
        for query_options in [
            HashMap::new(),
            HashMap::from([("fields.other.metric".to_string(), "l2".to_string())]),
        ] {
            assert_eq!(
                resolve_raw_vector_metric(
                    &file_io,
                    "memory:///test_table",
                    &table_options,
                    &query_options,
                    &[],
                    2,
                    "embedding",
                    None,
                )
                .await
                .unwrap(),
                expected
            );
        }
    }
}

#[test]
fn vector_candidates_keep_all_matching_types() {
    let entries = [
        make_vector_entry("missing-flat", IVF_FLAT_IDENTIFIER, FileKind::Add, 2),
        make_vector_entry("missing-sq", "ivf-sq", FileKind::Add, 2),
    ];
    let mut ignored = entries[1].clone();
    ignored.kind = FileKind::Delete;
    assert_eq!(vector_candidates(&entries, 2).len(), 2);
    assert!(vector_candidates(&[ignored], 2).is_empty());
    assert!(vector_candidates(&entries, 99).is_empty());
}

#[tokio::test]
async fn indexed_vector_metric_ignores_unrelated_column_options() {
    let file_io = FileIOBuilder::new("memory").build().unwrap();
    let index = build_vindex_segment_bytes("inner_product");
    file_io
        .new_output("memory:///test_table/index/test.idx")
        .unwrap()
        .write(bytes::Bytes::from(index.clone()))
        .await
        .unwrap();
    let mut entry = make_vector_entry("test.idx", IVF_FLAT_IDENTIFIER, FileKind::Add, 2);
    entry.index_file.file_size = index.len() as i64;
    let fields = vec![make_field(2, "embedding")];
    let options = HashMap::from([("fields.other.metric".to_string(), "l2".to_string())]);
    let query = VectorSearch::new(vec![1.0, 0.0], 2, "embedding".to_string())
        .unwrap()
        .with_options(options.clone());
    let results = evaluate_batch_vector_search(
        eval_context(&file_io, &HashMap::new(), &fields, Some(10)),
        std::slice::from_ref(&entry),
        &[query],
    )
    .await
    .unwrap();
    assert_eq!(results[0].len(), 2);
    assert_eq!(
        resolve_raw_vector_metric(
            &file_io,
            "memory:///test_table",
            &HashMap::new(),
            &options,
            &[entry],
            2,
            "embedding",
            None,
        )
        .await
        .unwrap(),
        RawVectorMetric::InnerProduct
    );
}

#[tokio::test]
async fn test_resolve_raw_vector_metric_uses_vindex_header_for_range_index() {
    let file_io = FileIOBuilder::new("memory").build().unwrap();
    let index = build_vindex_segment_bytes("inner_product");
    file_io
        .new_output("memory:///test_table/index/test.idx")
        .unwrap()
        .write(bytes::Bytes::from(index.clone()))
        .await
        .unwrap();
    for (file_size, index_meta) in [
        (index.len() as i64, br#"{"metric":"cosine"}"#.to_vec()),
        (0, b"{}".to_vec()),
        (-1, b"{}".to_vec()),
    ] {
        let mut entry = make_vector_entry("test.idx", IVF_FLAT_IDENTIFIER, FileKind::Add, 2);
        entry.index_file.file_size = file_size;
        entry
            .index_file
            .global_index_meta
            .as_mut()
            .unwrap()
            .index_meta = Some(index_meta);

        let metric = resolve_raw_vector_metric(
            &file_io,
            "memory:///test_table",
            &HashMap::new(),
            &HashMap::new(),
            &[entry],
            2,
            "embedding",
            None,
        )
        .await
        .unwrap();

        assert_eq!(metric, RawVectorMetric::InnerProduct);
    }
}

#[test]
fn test_configured_refine_factor_precedence_and_aliases() {
    let table_options = HashMap::from([(
        "fields.embedding.ivf.refine-factor".to_string(),
        "3".to_string(),
    )]);
    let search_options = HashMap::from([(
        "fields.embedding.ivf_flat.rerank_factor".to_string(),
        "2".to_string(),
    )]);
    assert_eq!(
        configured_refine_factor(
            &search_options,
            &table_options,
            "embedding",
            IVF_FLAT_IDENTIFIER,
        )
        .unwrap(),
        2
    );

    assert_eq!(
        configured_refine_factor(
            &HashMap::new(),
            &table_options,
            "embedding",
            IVF_FLAT_IDENTIFIER,
        )
        .unwrap(),
        3
    );

    let global_options = HashMap::from([("rerank-factor".to_string(), "4".to_string())]);
    assert_eq!(
        configured_refine_factor(
            &HashMap::new(),
            &global_options,
            "embedding",
            crate::vindex::DISKANN_IDENTIFIER,
        )
        .unwrap(),
        4
    );
}

#[test]
fn test_configured_refine_factor_rejects_invalid_values() {
    let zero_options = HashMap::from([("refine_factor".to_string(), "0".to_string())]);
    let err = configured_refine_factor(
        &zero_options,
        &HashMap::new(),
        "embedding",
        crate::vindex::DISKANN_IDENTIFIER,
    )
    .unwrap_err();
    assert!(err.to_string().contains("must be positive"));

    let invalid_options = HashMap::from([("refine_factor".to_string(), "abc".to_string())]);
    let err = configured_refine_factor(
        &invalid_options,
        &HashMap::new(),
        "embedding",
        crate::vindex::DISKANN_IDENTIFIER,
    )
    .unwrap_err();
    assert!(err.to_string().contains("Must be an integer"));

    assert!(indexed_search_limit(i32::MAX as usize, 2).is_err());
}

#[test]
fn test_collect_raw_batch_vector_batch_preserves_query_order() {
    let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(element_field);
    for vector in [[1.0, 0.0], [0.0, 1.0], [0.8, 0.2]] {
        builder.values().append_value(vector[0]);
        builder.values().append_value(vector[1]);
        builder.append(true);
    }
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new(
            "embedding",
            ArrowDataType::FixedSizeList(
                Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
                2,
            ),
            true,
        ),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(builder.finish()) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(10), Some(11), Some(12)])) as ArrayRef,
        ],
    )
    .unwrap();
    let searches = vec![
        VectorSearch::new(vec![1.0, 0.0], 1, "embedding".to_string()).unwrap(),
        VectorSearch::new(vec![0.0, 1.0], 1, "embedding".to_string()).unwrap(),
        VectorSearch::new(vec![0.8, 0.2], 1, "embedding".to_string()).unwrap(),
        VectorSearch::new(vec![0.5, 0.5], 1, "embedding".to_string()).unwrap(),
    ];
    let scoring_plan = RawScoringPlan::new(&searches, RawVectorMetric::L2);
    let mut top_k = searches
        .iter()
        .map(|search| RawScoreTopK::new(search.limit))
        .collect::<Vec<_>>();

    collect_raw_batch_vector_batch(
        &batch,
        &searches,
        RawVectorMetric::L2,
        &scoring_plan,
        &mut top_k,
    )
    .unwrap();
    let results = top_k
        .into_iter()
        .map(RawScoreTopK::into_search_result)
        .collect::<Vec<_>>();

    assert_eq!(results[0].row_ids, vec![10]);
    assert_eq!(results[1].row_ids, vec![11]);
    assert_eq!(results[2].row_ids, vec![12]);
    assert_eq!(results[3].row_ids, vec![12]);
}

#[test]
fn test_collect_raw_batch_vector_batch_respects_fixed_size_list_offset() {
    let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(element_field);
    for vector in [[1.0, 0.0], [0.0, 1.0], [0.8, 0.2]] {
        builder.values().append_value(vector[0]);
        builder.values().append_value(vector[1]);
        builder.append(true);
    }
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new(
            "embedding",
            ArrowDataType::FixedSizeList(
                Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
                2,
            ),
            true,
        ),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(builder.finish()) as ArrayRef,
            Arc::new(Int64Array::from(vec![10, 11, 12])) as ArrayRef,
        ],
    )
    .unwrap()
    .slice(1, 2);
    let searches = vec![VectorSearch::new(vec![0.0, 1.0], 1, "embedding".to_string()).unwrap()];
    let scoring_plan = RawScoringPlan::new(&searches, RawVectorMetric::L2);
    let mut top_k = vec![RawScoreTopK::new(1)];

    collect_raw_batch_vector_batch(
        &batch,
        &searches,
        RawVectorMetric::L2,
        &scoring_plan,
        &mut top_k,
    )
    .unwrap();

    assert_eq!(top_k.pop().unwrap().into_search_result().row_ids, vec![11]);
}

fn raw_batch_with_null_vector_element() -> RecordBatch {
    let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(element_field);
    for vector in [
        [None, Some(0.0)],
        [Some(0.0), Some(1.0)],
        [Some(0.8), Some(0.2)],
    ] {
        for coordinate in vector {
            builder.values().append_option(coordinate);
        }
        builder.append(true);
    }
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new(
            "embedding",
            ArrowDataType::FixedSizeList(
                Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
                2,
            ),
            true,
        ),
        ArrowField::new(ROW_ID_FIELD_NAME, ArrowDataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(builder.finish()) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(10), Some(11), Some(12)])) as ArrayRef,
        ],
    )
    .unwrap()
}

#[test]
fn test_collect_raw_batch_vector_batch_scores_only_include_row_ids() {
    let batch = raw_batch_with_null_vector_element();
    let shared_include: Arc<RoaringTreemap> = Arc::new(std::iter::once(12).collect());
    for (included, shared) in [([12, 12], true), ([12, 11], false)] {
        let searches = included
            .iter()
            .map(|&row_id| {
                let mut search =
                    VectorSearch::new(vec![1.0, 0.0], 2, "embedding".to_string()).unwrap();
                if shared {
                    search.set_shared_include_row_ids(Arc::clone(&shared_include));
                    search
                } else {
                    search.with_include_row_ids(std::iter::once(row_id).collect())
                }
            })
            .collect::<Vec<_>>();
        let scoring_plan = RawScoringPlan::new(&searches, RawVectorMetric::L2);
        assert_eq!(scoring_plan.shared_filter_groups.len(), usize::from(shared));
        let mut top_k = searches
            .iter()
            .map(|search| RawScoreTopK::new(search.limit))
            .collect::<Vec<_>>();

        collect_raw_batch_vector_batch(
            &batch,
            &searches,
            RawVectorMetric::L2,
            &scoring_plan,
            &mut top_k,
        )
        .unwrap();

        for (result, row_id) in top_k
            .into_iter()
            .map(RawScoreTopK::into_search_result)
            .zip(included)
        {
            assert_eq!(result.row_ids, vec![row_id]);
            assert_eq!(result.scores.len(), 1);
        }
    }
}

#[test]
fn test_collect_raw_batch_vector_batch_rejects_selected_null_vector_element() {
    let batch = raw_batch_with_null_vector_element();
    let query = VectorSearch::new(vec![1.0, 0.0], 2, "embedding".to_string()).unwrap();
    let valid_row = query
        .clone()
        .with_include_row_ids(std::iter::once(12).collect());
    let null_row = query
        .clone()
        .with_include_row_ids(std::iter::once(10).collect());
    for other_query in [null_row, query] {
        let searches = [valid_row.clone(), other_query];
        let scoring_plan = RawScoringPlan::new(&searches, RawVectorMetric::L2);
        let mut top_k = [RawScoreTopK::new(2), RawScoreTopK::new(2)];
        let error = collect_raw_batch_vector_batch(
            &batch,
            &searches,
            RawVectorMetric::L2,
            &scoring_plan,
            &mut top_k,
        )
        .unwrap_err();
        assert!(
            matches!(&error, crate::Error::DataInvalid { message, .. } if message.contains("null vector element")),
            "{error}"
        );
    }
}

#[tokio::test]
async fn test_batch_evaluate_no_matching_field_returns_empty_per_query() {
    let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
    let fields = vec![make_field(1, "id")];
    let searches = vec![
        VectorSearch::new(vec![1.0], 10, "embedding".to_string()).unwrap(),
        VectorSearch::new(vec![0.0], 10, "embedding".to_string()).unwrap(),
    ];
    let options = HashMap::new();

    let entry = make_vector_entry("test.idx", IVF_FLAT_IDENTIFIER, FileKind::Add, 99);

    let results = evaluate_batch_vector_search(
        eval_context(&file_io, &options, &fields, None),
        &[entry],
        &searches,
    )
    .await
    .unwrap();

    assert_eq!(results.len(), searches.len());
    assert!(results.iter().all(ScoredRowIds::is_empty));
}

#[tokio::test]
async fn test_evaluate_no_matching_entries() {
    let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
    let fields = vec![make_field(1, "id"), make_field(2, "embedding")];
    let vs = VectorSearch::new(vec![1.0, 2.0], 10, "embedding".to_string()).unwrap();
    let options = HashMap::new();

    let entry = IndexManifestEntry {
        kind: FileKind::Add,
        partition: vec![],
        bucket: 0,
        index_file: IndexFileMeta {
            index_type: "btree".to_string(),
            file_name: "test.idx".to_string(),
            file_size: 100,
            row_count: 10,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: None,
        },
        version: 1,
    };

    let result = evaluate_vector_search(
        eval_context(&file_io, &options, &fields, None),
        &[entry],
        &vs,
    )
    .await
    .unwrap();
    assert!(result.is_empty());
}

#[tokio::test]
async fn test_evaluate_ignores_non_vector_index_type() {
    let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
    let fields = vec![make_field(2, "embedding")];
    let vs = VectorSearch::new(vec![1.0], 10, "embedding".to_string()).unwrap();
    let options = HashMap::new();

    let entry = make_vector_entry("test.idx", "btree", FileKind::Add, 2);

    let result = evaluate_vector_search(
        eval_context(&file_io, &options, &fields, None),
        &[entry],
        &vs,
    )
    .await
    .unwrap();
    assert!(result.is_empty());
}

#[tokio::test]
async fn test_evaluate_full_mode_without_vector_entries_uses_raw_path() {
    let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
    let fields = vec![make_field(2, "embedding")];
    let vs = VectorSearch::new(vec![1.0], 10, "embedding".to_string()).unwrap();
    let options = HashMap::from([("vector-index.search-mode".to_string(), "full".to_string())]);

    let err = evaluate_vector_search(
        eval_context(&file_io, &options, &fields, Some(10)),
        &[],
        &vs,
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("Vector raw search requires table context"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_evaluate_no_matching_field() {
    let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
    let fields = vec![make_field(1, "id")];
    let vs = VectorSearch::new(vec![1.0], 10, "embedding".to_string()).unwrap();
    let options = HashMap::new();

    let entry = make_vector_entry("test.idx", IVF_FLAT_IDENTIFIER, FileKind::Add, 99);

    let result = evaluate_vector_search(
        eval_context(&file_io, &options, &fields, None),
        &[entry],
        &vs,
    )
    .await
    .unwrap();
    assert!(result.is_empty());
}

#[tokio::test]
async fn test_evaluate_skips_delete_entries() {
    let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
    let fields = vec![make_field(2, "embedding")];
    let vs = VectorSearch::new(vec![1.0], 10, "embedding".to_string()).unwrap();
    let options = HashMap::new();

    let entry = make_vector_entry("test.idx", IVF_FLAT_IDENTIFIER, FileKind::Delete, 2);

    let result = evaluate_vector_search(
        eval_context(&file_io, &options, &fields, None),
        &[entry],
        &vs,
    )
    .await
    .unwrap();
    assert!(result.is_empty());
}

#[tokio::test]
async fn test_evaluate_accepts_vindex_index_type() {
    let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
    let fields = vec![make_field(2, "embedding")];
    let vs = VectorSearch::new(vec![1.0], 10, "embedding".to_string()).unwrap();
    let options = HashMap::new();

    let entry = make_vector_entry("missing.idx", IVF_FLAT_IDENTIFIER, FileKind::Add, 2);

    let err = evaluate_vector_search(
        eval_context(&file_io, &options, &fields, None),
        &[entry],
        &vs,
    )
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("Failed to read vindex index file 'missing.idx'"),
        "unexpected error: {err}"
    );
    assert!(
        std::error::Error::source(&err).is_some(),
        "wrapped vindex read errors should retain their source: {err:?}"
    );
}

#[test]
fn test_single_vindex_outside_tokio_returns_error() {
    futures::executor::block_on(async {
        let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
        file_io
            .new_output("memory:///test_table/index/test.idx")
            .unwrap()
            .write(bytes::Bytes::from_static(b"index"))
            .await
            .unwrap();
        let fields = vec![make_field(2, "embedding")];
        let vs = VectorSearch::new(vec![1.0], 10, "embedding".to_string()).unwrap();
        let options = HashMap::new();
        let entry = make_vector_entry("test.idx", IVF_FLAT_IDENTIFIER, FileKind::Add, 2);

        let err = evaluate_vector_search(
            eval_context(&file_io, &options, &fields, None),
            &[entry],
            &vs,
        )
        .await
        .expect_err("vindex range reads outside Tokio should fail without panicking");

        assert!(
            matches!(err, crate::Error::UnexpectedError { ref message, .. }
                if message.contains("requires a Tokio runtime")),
            "unexpected error: {err:?}"
        );
    });
}

#[test]
fn test_batch_vindex_outside_tokio_uses_buffered_fallback() {
    futures::executor::block_on(async {
        let file_io = crate::io::FileIOBuilder::new("memory").build().unwrap();
        let index = build_vindex_segment_bytes("l2");
        file_io
            .new_output("memory:///test_table/index/test.idx")
            .unwrap()
            .write(bytes::Bytes::from(index.clone()))
            .await
            .unwrap();
        let fields = vec![make_field(2, "embedding")];
        let searches = vec![
            VectorSearch::new(vec![1.0, 0.0], 2, "embedding".to_string()).unwrap(),
            VectorSearch::new(vec![0.0, 1.0], 2, "embedding".to_string()).unwrap(),
        ];
        let options = HashMap::new();
        let mut entry = make_vector_entry("test.idx", IVF_FLAT_IDENTIFIER, FileKind::Add, 2);
        entry.index_file.file_size = index.len() as i64;
        entry.index_file.row_count = 3;
        entry
            .index_file
            .global_index_meta
            .as_mut()
            .unwrap()
            .row_range_end = 2;

        let results = evaluate_batch_vector_search(
            eval_context(&file_io, &options, &fields, None),
            &[entry],
            &searches,
        )
        .await
        .expect("batch vindex search should fall back to buffered I/O outside Tokio");

        assert_eq!(results.len(), searches.len());
        assert!(results.iter().all(|result| !result.is_empty()));
    });
}

#[tokio::test]
async fn execute_filter_on_empty_de_path_returns_empty() {
    // No PK-vector index and no snapshot: the request follows the
    // data-evolution path. Scalar pre-filter support must not turn an empty
    // table into an error.
    let table = pk_vector_table(&[]);
    let filter = id_gt_filter(&table, 2);
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0])
        .with_limit(5)
        .with_filter(filter)
        .execute()
        .await
        .expect("an empty data-evolution search with a filter should succeed");
    assert!(result.is_empty());
}

#[test]
fn reorder_and_strip_position_recovers_best_first_and_drops_position() {
    // Single file, one bucket. The materialization reader emits rows in
    // ascending physical position [pos0, pos1, pos2] -> ids [40,41,42]. The
    // search candidates ranked them best-first as pos1(rank0), pos2(rank1),
    // pos0(rank2), which is NEITHER position order nor score order-by-batch.
    // The reorder must yield ids [41,42,40] and drop _PKEY_VECTOR_POSITION.
    let batch = materialized_batch(&[
        (40, 0, l2_score(9.0)),
        (41, 1, l2_score(1.0)),
        (42, 2, l2_score(4.0)),
    ]);
    let batches = vec![batch];
    let part = BinaryRow::new(0).to_serialized_bytes();
    let mut rank_of: HashMap<(Vec<u8>, i32, String, i64), usize> = HashMap::new();
    rank_of.insert((part.clone(), 0, "o.mosaic".to_string(), 1), 0);
    rank_of.insert((part.clone(), 0, "o.mosaic".to_string(), 2), 1);
    rank_of.insert((part.clone(), 0, "o.mosaic".to_string(), 0), 2);

    let mut ranked = Vec::new();
    collect_ranked_rows(&batches[0], 0, &part, 0, "o.mosaic", &rank_of, &mut ranked).unwrap();
    let out = reorder_and_strip_position(&batches, ranked).unwrap();
    assert_eq!(out.len(), 1);
    let out = &out[0];

    // Best-first row order, not ascending position order.
    assert_eq!(i32_col(out, "id"), vec![41, 42, 40]);
    // Score column preserved and aligned to the reordered rows.
    assert_eq!(
        f32_col(out, SEARCH_SCORE_COLUMN),
        vec![l2_score(1.0), l2_score(4.0), l2_score(9.0)]
    );
    // Position column dropped; _ROW_ID never present.
    assert!(out.schema().index_of(PKEY_VECTOR_POSITION_COLUMN).is_err());
    assert!(out.schema().index_of("_ROW_ID").is_err());
}

#[test]
fn reorder_and_strip_position_merges_rows_across_files() {
    // Two files (two materialization batches). Best-first interleaves them:
    // file-b pos0 (rank0), file-a pos1 (rank1), file-a pos0 (rank2). The
    // reorder must pull rows from both batches into one best-first output.
    let batch_a = materialized_batch(&[(10, 0, l2_score(9.0)), (11, 1, l2_score(1.0))]);
    let batch_b = materialized_batch(&[(20, 0, l2_score(0.5))]);
    let batches = vec![batch_a, batch_b];
    let part = BinaryRow::new(0).to_serialized_bytes();
    let mut rank_of: HashMap<(Vec<u8>, i32, String, i64), usize> = HashMap::new();
    rank_of.insert((part.clone(), 0, "b".to_string(), 0), 0);
    rank_of.insert((part.clone(), 0, "a".to_string(), 1), 1);
    rank_of.insert((part.clone(), 0, "a".to_string(), 0), 2);

    let mut ranked = Vec::new();
    collect_ranked_rows(&batches[0], 0, &part, 0, "a", &rank_of, &mut ranked).unwrap();
    collect_ranked_rows(&batches[1], 1, &part, 0, "b", &rank_of, &mut ranked).unwrap();
    let out = reorder_and_strip_position(&batches, ranked).unwrap();
    assert_eq!(i32_col(&out[0], "id"), vec![20, 11, 10]);
    assert_eq!(
        f32_col(&out[0], SEARCH_SCORE_COLUMN),
        vec![l2_score(0.5), l2_score(1.0), l2_score(9.0)]
    );
}

#[test]
fn reorder_and_strip_position_empty_yields_no_batches() {
    let out = reorder_and_strip_position(&[], Vec::new()).unwrap();
    assert!(out.is_empty());
}

#[test]
fn collect_ranked_rows_missing_candidate_fails_loud() {
    // A materialized position with no candidate rank must fail loud rather than
    // silently drop the row.
    let batch = materialized_batch(&[(40, 7, l2_score(1.0))]);
    let part = BinaryRow::new(0).to_serialized_bytes();
    let rank_of: HashMap<(Vec<u8>, i32, String, i64), usize> = HashMap::new();
    let mut ranked = Vec::new();
    let err = collect_ranked_rows(&batch, 0, &part, 0, "f", &rank_of, &mut ranked)
        .expect_err("missing candidate must fail loud");
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("no matching search candidate")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn attach_scores_reorders_by_rank_not_score() {
    use arrow_array::{Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    // Two rows materialized in row-id order [10, 20]; ranks say 20 is best (rank 0),
    // 10 is rank 1. Scores tie at 0.5 to prove ordering follows rank, not score.
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(ROW_ID_FIELD_NAME, DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![100, 200])),
            Arc::new(Int64Array::from(vec![10, 20])),
        ],
    )
    .unwrap();
    let mut map = HashMap::new();
    map.insert(20i64, (0usize, 0.5f32));
    map.insert(10i64, (1usize, 0.5f32));

    let out = attach_scores_by_row_id(&[batch], &map, 2).unwrap();
    assert_eq!(out.len(), 1);
    let b = &out[0];
    // _ROW_ID stripped, score appended.
    assert!(b.schema().index_of(ROW_ID_FIELD_NAME).is_err());
    let score_idx = b.schema().index_of("__paimon_search_score").unwrap();
    assert_eq!(
        b.schema().field(score_idx).data_type(),
        &arrow_schema::DataType::Float32
    );
    // Row order is rank order: id 200 (rank 0) first, then id 100 (rank 1).
    let ids = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
    assert_eq!(ids.values(), &[200, 100]);
}

#[test]
fn attach_scores_fails_on_unknown_row_id() {
    use arrow_array::{Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(ROW_ID_FIELD_NAME, DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![99])),
        ],
    )
    .unwrap();
    let map: HashMap<i64, (usize, f32)> = HashMap::new(); // no entry for 99
    let err = attach_scores_by_row_id(&[batch], &map, 1).unwrap_err();
    assert!(matches!(err, crate::Error::DataInvalid { .. }));
}

#[test]
fn attach_scores_fails_on_count_mismatch() {
    use arrow_array::{Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(ROW_ID_FIELD_NAME, DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![10])),
        ],
    )
    .unwrap();
    let mut map = HashMap::new();
    map.insert(10i64, (0usize, 0.5f32));
    // expected_len 2 but only 1 row materialized.
    let err = attach_scores_by_row_id(&[batch], &map, 2).unwrap_err();
    assert!(matches!(err, crate::Error::DataInvalid { .. }));
}

#[test]
fn attach_scores_fails_on_null_row_id() {
    use arrow_array::{Int32Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    // _ROW_ID column has a NULL at row 1; the map contains the non-null id, so
    // the failure is specifically the null (not an unknown id).
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(ROW_ID_FIELD_NAME, DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![Some(10i64), None])),
        ],
    )
    .unwrap();
    let mut map = HashMap::new();
    map.insert(10i64, (0usize, 0.5f32));
    let err = attach_scores_by_row_id(&[batch], &map, 2).unwrap_err();
    assert!(matches!(err, crate::Error::DataInvalid { .. }));
}

#[test]
fn attach_scores_fails_on_wrong_type_row_id() {
    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;
    // _ROW_ID column is Int32, not Int64: the downcast fails loud.
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(ROW_ID_FIELD_NAME, DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![10])),
        ],
    )
    .unwrap();
    let mut map = HashMap::new();
    map.insert(10i64, (0usize, 0.5f32));
    let err = attach_scores_by_row_id(&[batch], &map, 1).unwrap_err();
    assert!(matches!(err, crate::Error::DataInvalid { .. }));
}

#[tokio::test]
async fn de_result_read_materializes_rows_with_score() {
    // A data-evolution vector table with a committed global index: result_read
    // must materialize one row per scored hit and carry the unified score
    // column, in best-first rank order.
    let table = de_vector_table().await;
    let query = vec![1.0, 0.0];

    let scored = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(query.clone())
        .with_limit(3)
        .execute()
        .await
        .unwrap();
    assert!(!scored.is_empty(), "DE search must return hits");

    let mut stream = async {
        table
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(query)
            .with_limit(3)
            .execute()
            .await?
            .new_read_builder()
            .read()
            .await
    }
    .await
    .unwrap();

    let mut rows = 0usize;
    let mut saw_score = false;
    while let Some(batch) = stream.try_next().await.unwrap() {
        rows += batch.num_rows();
        saw_score |= batch.schema().index_of(SEARCH_SCORE_COLUMN).is_ok();
    }
    assert_eq!(
        rows,
        scored.len(),
        "DE read must emit exactly the scored result count"
    );
    assert!(
        saw_score,
        "DE read output must carry the search score column"
    );
}

#[tokio::test]
async fn de_result_read_applies_scalar_filter_before_top_k() {
    // Row id=1 is the closest vector to [1, 0], but the scalar filter excludes
    // it. Filter-before-Top-K must return the best rows among ids > 1 instead
    // of recalling id=1 first and filtering it after the search.
    let table = de_vector_table().await;
    let filter = id_gt_filter(&table, 1);
    let mut stream = async {
        table
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![1.0, 0.0])
            .with_limit(2)
            .with_filter(filter)
            .execute()
            .await?
            .new_read_builder()
            .read()
            .await
    }
    .await
    .expect("DE vector search should support a scalar pre-filter");

    let mut ids = Vec::new();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let id = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        ids.extend((0..id.len()).map(|row| id.value(row)));
    }

    assert_eq!(ids, vec![3, 2]);
}

#[tokio::test]
async fn raw_query_metric_options_precede_table_options() {
    let file_io = FileIOBuilder::new("memory").build().unwrap();
    let table_options = HashMap::from([(
        "fields.embedding.distance.metric".to_string(),
        "invalid".to_string(),
    )]);
    let options = HashMap::from([("ivf-flat.metric".to_string(), "cosine".to_string())]);
    let metric = resolve_raw_vector_metric(
        &file_io,
        "memory:/table",
        &table_options,
        &options,
        &[],
        2,
        "embedding",
        None,
    )
    .await
    .unwrap();
    assert_eq!(metric, RawVectorMetric::Cosine);
    let table_options = HashMap::from([("metric".to_string(), "inner_product".to_string())]);
    let conflicting = HashMap::from([
        ("a.metric".to_string(), "cosine".to_string()),
        ("b.metric".to_string(), "l2".to_string()),
    ]);
    let metric = resolve_raw_vector_metric(
        &file_io,
        "memory:/table",
        &table_options,
        &conflicting,
        &[],
        2,
        "embedding",
        None,
    )
    .await
    .unwrap();
    assert_eq!(metric, RawVectorMetric::InnerProduct);
}

#[tokio::test]
async fn indexed_search_rejects_mixed_metrics_and_conflicting_query_metric() {
    let file_io = FileIOBuilder::new("memory").build().unwrap();
    let mut entries = Vec::new();
    for (ordinal, metric) in ["l2", "cosine"].into_iter().enumerate() {
        let bytes = build_vindex_segment_bytes(metric);
        let name = format!("metric-{ordinal}.idx");
        let mut entry = make_vector_entry(&name, IVF_FLAT_IDENTIFIER, FileKind::Add, 2);
        entry.index_file.file_size = bytes.len() as i64;
        let meta = entry.index_file.global_index_meta.as_mut().unwrap();
        meta.row_range_start = ordinal as i64 * 3;
        meta.row_range_end = meta.row_range_start + 2;
        file_io
            .new_output(&format!("memory:///test_table/index/{name}"))
            .unwrap()
            .write(bytes::Bytes::from(bytes))
            .await
            .unwrap();
        entries.push(entry);
    }
    let fields = vec![make_field(2, "embedding")];
    let options = HashMap::new();
    let query = VectorSearch::new(vec![1.0, 0.0], 10, "embedding".to_string()).unwrap();
    let error = evaluate_batch_vector_search(
        eval_context(&file_io, &options, &fields, None),
        &entries,
        &[query.clone(), query.clone()],
    )
    .await
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Cannot merge vector indexes with different metrics"),
        "{error}"
    );
    let query = query.with_options(HashMap::from([(
        "metric".to_string(),
        "cosine".to_string(),
    )]));
    let error = evaluate_vector_search(
        eval_context(&file_io, &options, &fields, None),
        &entries[..1],
        &query,
    )
    .await
    .unwrap_err();
    assert!(
        error.to_string().contains("does not match index metric"),
        "{error}"
    );
}

#[tokio::test]
async fn row_range_ignores_refinement_for_excluded_index_types() {
    let io = FileIOBuilder::new("memory").build().unwrap();
    let bytes = build_vindex_segment_bytes("l2");
    let mut flat = make_vector_entry("flat.idx", IVF_FLAT_IDENTIFIER, FileKind::Add, 2);
    flat.index_file.file_size = bytes.len() as i64;
    flat.index_file
        .global_index_meta
        .as_mut()
        .unwrap()
        .row_range_end = 2;
    io.new_output("memory:///test_table/index/flat.idx")
        .unwrap()
        .write(bytes.into())
        .await
        .unwrap();
    let mut sq = make_vector_entry("sq.idx", "ivf-sq", FileKind::Add, 2);
    sq.index_file
        .global_index_meta
        .as_mut()
        .unwrap()
        .row_range_start = 3;
    let fields = vec![make_field(2, "embedding")];
    let options = HashMap::from([("fields.embedding.ivf-sq.refine-factor".into(), "4".into())]);
    let range = RowRange::new(0, 2);
    let mut evaluation = eval_context(&io, &options, &fields, None);
    evaluation.row_range = Some(&range);
    let query = VectorSearch::new(vec![1., 0.], 1, "embedding".into()).unwrap();
    let hits = evaluate_vector_search(evaluation, &[flat, sq], &query)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
}

#[tokio::test]
async fn filtered_rerank_rejects_metric_from_a_skipped_shard() {
    use crate::spec::IndexManifest;
    use crate::table::vector_search_test_utils::append_de_vectors;
    let table = de_vector_table().await;
    append_de_vectors(&table, vec![4, 5, 6], &[[1., 0.], [0., 1.], [1., 1.]]).await;
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    let mut entries = IndexManifest::read(
        table.file_io(),
        &manager.manifest_path(snapshot.index_manifest().unwrap()),
    )
    .await
    .unwrap();
    // Simulate a legacy mixed-metric manifest without publishing an invalid index.
    let mut tail = entries
        .iter()
        .find(|e| e.index_file.index_type == IVF_FLAT_IDENTIFIER)
        .unwrap()
        .clone();
    let file = &mut tail.index_file;
    let bytes = build_vindex_segment_bytes("cosine");
    file.file_name = "legacy-cosine.index".into();
    file.file_size = bytes.len() as i64;
    let meta = file.global_index_meta.as_mut().unwrap();
    meta.row_range_start = 3;
    meta.row_range_end = 5;
    meta.index_meta = None;
    table
        .file_io()
        .new_output(&format!("{}/index/{}", table.location(), file.file_name))
        .unwrap()
        .write(bytes.into())
        .await
        .unwrap();
    entries.push(tail);
    let query = VectorSearch::new(vec![1.0, 0.0], 2, "embedding".to_string())
        .unwrap()
        .with_options(HashMap::from([(
            "refine_factor".to_string(),
            "2".to_string(),
        )]))
        .with_include_row_ids((3..6).collect());
    let evaluation = VectorSearchEvaluation {
        table: Some(&crate::table::SnapshotRead::new(table.clone())),
        file_io: table.file_io(),
        table_path: table.location(),
        table_options: table.schema().options(),
        schema_fields: table.schema().fields(),
        next_row_id: snapshot.next_row_id(),
        filter: None,
        row_range: None,
    };
    let error = evaluate_vector_search(evaluation, &entries, &query)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Cannot merge vector indexes with different metrics"),
        "{error}"
    );
}

#[test]
fn array_row_index_does_not_cover_vector_prefilter_column() {
    use crate::spec::{ArrayType, RowType};
    let io = FileIOBuilder::new("memory").build().unwrap();
    let options = HashMap::new();
    let row = DataType::Row(RowType::new(vec![make_field(2, "a"), make_field(3, "b")]));
    let fields = [DataField::new(
        1,
        "items".into(),
        DataType::Array(ArrayType::new(row)),
    )];
    let evaluation = eval_context(&io, &options, &fields, Some(10));
    let entries = [make_vector_entry(
        "items.index",
        "multivalue",
        FileKind::Add,
        1,
    )];
    assert!(scalar_filter_scanner(evaluation, &entries)
        .unwrap()
        .is_none());
    assert_eq!(
        scalar_coverage_gaps(
            evaluation,
            &entries,
            &HashSet::from([1]),
            GlobalIndexSearchMode::Full,
            &[]
        ),
        [RowRange::new(0, 9)]
    );
}

#[test]
fn scalar_coverage_gaps_use_single_field_definitions() {
    let io = FileIOBuilder::new("memory").build().unwrap();
    let options = HashMap::new();
    let fields = vec![make_field(1, "id"), make_field(2, "other")];
    let evaluation = eval_context(&io, &options, &fields, Some(20));
    let mut id = make_vector_entry("id.btree", "btree", FileKind::Add, 1);
    let mut other = make_vector_entry("other.btree", "btree", FileKind::Add, 2);
    other
        .index_file
        .global_index_meta
        .as_mut()
        .unwrap()
        .row_range_end = 4;
    let mut composite = id.clone();
    let meta = composite.index_file.global_index_meta.as_mut().unwrap();
    meta.row_range_end = 19;
    meta.extra_field_ids = Some(vec![2]);
    for field_ids in [HashSet::from([2]), HashSet::from([1, 2])] {
        let entries = vec![id.clone(), other.clone(), composite.clone()];
        assert_eq!(
            scalar_coverage_gaps(
                evaluation,
                &entries,
                &field_ids,
                GlobalIndexSearchMode::Full,
                &[]
            ),
            vec![RowRange::new(5, 19)]
        );
        assert_eq!(
            scalar_coverage_gaps(
                evaluation,
                &entries,
                &field_ids,
                GlobalIndexSearchMode::Detail,
                &[RowRange::new(0, 9), RowRange::new(15, 17)]
            ),
            vec![RowRange::new(5, 9), RowRange::new(15, 17)]
        );
        assert!(scalar_coverage_gaps(
            evaluation,
            &entries,
            &field_ids,
            GlobalIndexSearchMode::Fast,
            &[]
        )
        .is_empty());
        // An index from another family cannot fill scalar coverage.
        id.index_file.index_type = "full-text".to_string();
        assert_eq!(
            scalar_coverage_gaps(
                evaluation,
                &[id.clone(), other.clone()],
                &HashSet::from([1, 2]),
                GlobalIndexSearchMode::Full,
                &[]
            ),
            vec![RowRange::new(0, 19)]
        );
        id.index_file.index_type = "btree".to_string();
    }
}

#[tokio::test]
async fn scalar_unindexed_ranges_validate_only_referenced_indexes_with_data() {
    use crate::btree::BTreeIndexMeta;
    use crate::spec::{Datum, GlobalIndexSearchMode::*, PredicateBuilder};

    let io = FileIOBuilder::new("memory").build().unwrap();
    let fields = [make_field(1, "id"), make_field(2, "other")];
    let builder = PredicateBuilder::new(&fields);
    let id = builder.equal("id", Datum::Int(1)).unwrap();
    let other = builder.equal("other", Datum::Int(1)).unwrap();
    let invalid = HashMap::from([(
        "fields.other.global-index.btree.index-options".into(),
        r#"{"btree-index.fallback-scan-max-size":"invalid"}"#.into(),
    )]);
    let mut valid = make_vector_entry("id.btree", "btree", FileKind::Add, 1);
    let meta = BTreeIndexMeta::new(None, None, true).serialize();
    valid
        .index_file
        .global_index_meta
        .as_mut()
        .unwrap()
        .index_meta = Some(meta.clone());
    for (options, index_meta, expected) in [
        (
            HashMap::new(),
            None,
            "Missing queryable global index metadata",
        ),
        (invalid, Some(meta), "btree-index.fallback-scan-max-size"),
    ] {
        let mut broken = make_vector_entry("other.btree", "btree", FileKind::Add, 2);
        broken
            .index_file
            .global_index_meta
            .as_mut()
            .unwrap()
            .index_meta = index_meta;
        let entries = [valid.clone(), broken];
        for (filter, mode, next_row_id) in [
            (&id, Full, Some(10)),
            (&other, Full, None),
            (&other, Full, Some(0)),
            (&other, Detail, Some(10)),
        ] {
            let evaluation = eval_context(&io, &options, &fields, next_row_id);
            assert!(
                scalar_unindexed_ranges(evaluation, &entries, filter, mode, &[])
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        let evaluation = eval_context(&io, &options, &fields, Some(10));
        let error = scalar_unindexed_ranges(evaluation, &entries, &other, Full, &[])
            .await
            .unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
    }
}

#[tokio::test]
async fn scalar_unindexed_ranges_use_predicate_compatible_shards() {
    use crate::btree::BTreeIndexMeta;
    use crate::spec::{Datum, GlobalIndexSearchMode::*, PredicateBuilder, VarCharType};
    use paimon_ftindex_core::io::PosWriter;
    use paimon_ftindex_core::{FullTextIndexConfig, FullTextIndexWriter};

    let io = FileIOBuilder::new("memory").build().unwrap();
    let options = HashMap::new();
    let fields = [DataField::new(
        1,
        "content".into(),
        DataType::VarChar(VarCharType::string_type()),
    )];
    let evaluation = eval_context(&io, &options, &fields, Some(20));
    let builder = PredicateBuilder::new(&fields);
    let jieba = r#"{"tokenizer":"jieba"}"#;
    let text = builder.text_match("content", "lake", false, jieba).unwrap();
    let eq = builder
        .equal("content", Datum::String("lake".into()))
        .unwrap();

    // Only the second shard needs a payload. The first is either incompatible,
    // fully covered without a lookup, or pruned by its BTree bounds.
    let config = FullTextIndexConfig::from_options(&serde_json::from_str(jieba).unwrap()).unwrap();
    let mut writer = FullTextIndexWriter::new(config).unwrap();
    writer.add_document(0, "lake storage").unwrap();
    let mut bytes = Vec::new();
    writer.write(&mut PosWriter::new(&mut bytes)).unwrap();
    let mut second = make_vector_entry("second.index", "full-text", FileKind::Add, 1);
    second.index_file.file_size = bytes.len() as i64;
    let meta = second.index_file.global_index_meta.as_mut().unwrap();
    meta.row_range_start = 10;
    meta.row_range_end = 19;
    meta.index_meta = Some(jieba.as_bytes().to_vec());
    io.new_output("memory:///test_table/index/second.index")
        .unwrap()
        .write(bytes.into())
        .await
        .unwrap();

    let first = |kind, meta| {
        let mut entry = make_vector_entry("first.index", kind, FileKind::Add, 1);
        entry
            .index_file
            .global_index_meta
            .as_mut()
            .unwrap()
            .index_meta = Some(meta);
        entry
    };
    let raw = first("full-text", br#"{"tokenizer":"raw"}"#.to_vec());
    let compatible = first("full-text", jieba.as_bytes().to_vec());
    let bounds = BTreeIndexMeta::new(Some(b"other".to_vec()), Some(b"other".to_vec()), false);
    let btree = first("btree", bounds.serialize());
    for (first, filter, mode, expected) in [
        (&raw, &text, Full, vec![RowRange::new(0, 9)]),
        (&raw, &text, Detail, vec![RowRange::new(2, 9)]),
        (&raw, &text, Fast, vec![]),
        (&compatible, &text, Full, vec![]),
        (&compatible, &text, Detail, vec![]),
        (&btree, &text, Full, vec![RowRange::new(0, 9)]),
        (&btree, &eq, Full, vec![RowRange::new(10, 19)]),
    ] {
        let entries = [first.clone(), second.clone()];
        let evaluation = VectorSearchEvaluation {
            filter: Some(filter),
            ..evaluation
        };
        let gaps =
            scalar_unindexed_ranges(evaluation, &entries, filter, mode, &[RowRange::new(2, 19)])
                .await
                .unwrap();
        assert_eq!(gaps, expected, "{mode:?}: {filter:?}");
    }
}

struct WireSearchExecutor {
    table: Table,
    kinds: std::sync::Mutex<Vec<String>>,
    fail: bool,
}

#[async_trait::async_trait]
impl crate::table::SearchTaskExecutor for WireSearchExecutor {
    async fn execute(
        &self,
        tasks: Vec<crate::table::SearchTask>,
    ) -> crate::Result<Vec<crate::table::SearchTaskResult>> {
        if self.fail {
            return Err(crate::Error::UnexpectedError {
                message: "scheduler cancelled".into(),
                source: None,
            });
        }
        let (context, frames) = crate::table::SearchTask::serialize_batch(&tasks)?;
        let mut results = Vec::new();
        for (task, frame) in tasks.iter().zip(frames) {
            let value: serde_json::Value = serde_json::from_slice(&task.serialize()?).unwrap();
            if value["kind"] == "vector-index-filtered" {
                // This fixture requests K=1 with refine_factor=2: transport
                // the original result limit, not the enlarged index limit.
                let count = value["payload"]["queries"]["queries"]
                    .as_array()
                    .unwrap()
                    .len();
                assert_eq!(
                    value["payload"]["top_ks"],
                    serde_json::json!(vec![1; count])
                );
            }
            if matches!(
                value["kind"].as_str(),
                Some("vector-index" | "vector-index-filtered")
            ) {
                let resolved: crate::spec::VectorIndexOptions =
                    serde_json::from_value(value["payload"]["resolved"].clone()).unwrap();
                assert_eq!(resolved.index_type.as_deref(), Some("ivf-flat"));
                assert_eq!(
                    resolved.options.get("refine_factor").map(String::as_str),
                    Some("2")
                );
            }
            self.kinds
                .lock()
                .unwrap()
                .push(value["kind"].as_str().unwrap().into());
            results.push(crate::table::SearchTaskResult::deserialize(
                &self.table.execute_search_task(&frame, &context).await?,
            )?);
        }
        // Completion order must never decide index precedence or query order.
        results.reverse();
        Ok(results)
    }
}

#[tokio::test]
async fn scheduled_unevaluable_scalar_filter_keeps_vector_index() {
    use crate::table::de_vector_scan::DeVectorScan;
    use crate::table::vector_scan::Scan;

    let table = de_vector_table().await;
    let filter = id_gt_filter(&table, 1);
    let mut plan = DeVectorScan::new(&table, Some(&filter), None, None)
        .plan()
        .await
        .unwrap();
    plan.index_entries
        .retain(|entry| entry.index_file.index_type == "ivf-flat");
    let reader = DeVectorRead::new(
        "embedding",
        &[&[1.0, 0.0], &[0.0, 1.0]],
        1,
        &HashMap::from([("refine_factor".into(), "2".into())]),
    )
    .unwrap();
    let executor = WireSearchExecutor {
        table,
        kinds: std::sync::Mutex::new(Vec::new()),
        fail: false,
    };
    let results = reader
        .read_with_executor(plan, Some(&executor))
        .await
        .unwrap();
    assert_eq!(results[0].row_ids().unwrap().row_ids, vec![2]);
    assert_eq!(results[1].row_ids().unwrap().row_ids, vec![1]);
    assert!(executor
        .kinds
        .lock()
        .unwrap()
        .iter()
        .any(|kind| kind == "vector-index-filtered"));
}

#[test]
fn proven_or_search_preserves_buffered_reads_without_tokio() {
    use crate::table::de_vector_scan::DeVectorScan;
    use crate::table::vector_scan::Scan;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let table = runtime.block_on(de_vector_table());
    let filter = Predicate::or(vec![
        id_gt_filter(&table, 1),
        crate::spec::PredicateBuilder::new(table.schema().fields())
            .is_null("embedding")
            .unwrap(),
    ]);
    let plan = runtime
        .block_on(DeVectorScan::new(&table, Some(&filter), None, None).plan())
        .unwrap();
    let single = DeVectorRead::new(
        "embedding",
        &[&[1.0, 0.0]],
        1,
        &HashMap::from([("refine_factor".into(), "2".into())]),
    )
    .unwrap();
    let executor = WireSearchExecutor {
        table: table.clone(),
        kinds: std::sync::Mutex::new(Vec::new()),
        fail: false,
    };
    assert!(tokio::runtime::Handle::try_current().is_err());
    for scheduled in [false, true] {
        let results = futures::executor::block_on(single.read_with_executor(
            plan.clone(),
            scheduled.then_some(&executor as &dyn SearchTaskExecutor),
        ))
        .unwrap();
        assert_eq!(results[0].row_ids().unwrap().row_ids, vec![2]);
    }
    // The filtered task reuses its loaded index for any extra exact search.
    let kinds = executor.kinds.lock().unwrap();
    assert!(kinds.iter().any(|kind| kind == "vector-index-filtered"));
    assert!(!kinds.iter().any(|kind| kind == "vector-index"));
}

#[test]
fn filtered_batch_preserves_buffered_search_without_tokio() {
    use crate::table::de_vector_scan::DeVectorScan;
    use crate::table::vector_scan::Scan;

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let table = runtime.block_on(de_vector_table());
    let filter = id_gt_filter(&table, 1);
    let mut plan = runtime
        .block_on(DeVectorScan::new(&table, Some(&filter), None, None).plan())
        .unwrap();
    plan.index_entries
        .retain(|entry| entry.index_file.index_type == IVF_FLAT_IDENTIFIER);
    assert!(tokio::runtime::Handle::try_current().is_err());
    for factor in [1, 10] {
        let reader = DeVectorRead::new(
            "embedding",
            &[&[1.0, 0.0], &[0.0, 1.0]],
            1,
            &HashMap::from([
                (
                    "vector-index.post-filter.candidates-factor".into(),
                    factor.to_string(),
                ),
                ("refine_factor".into(), "2".into()),
            ]),
        )
        .unwrap();
        let executor = WireSearchExecutor {
            table: table.clone(),
            kinds: std::sync::Mutex::new(Vec::new()),
            fail: false,
        };
        for scheduled in [false, true] {
            let results = futures::executor::block_on(reader.read_with_executor(
                plan.clone(),
                scheduled.then_some(&executor as &dyn SearchTaskExecutor),
            ))
            .unwrap_or_else(|error| panic!("factor={factor}, scheduled={scheduled}: {error}"));
            assert_eq!(results[0].row_ids().unwrap().row_ids, vec![2]);
            assert_eq!(results[1].row_ids().unwrap().row_ids, vec![1]);
        }
    }
    let single = DeVectorRead::new("embedding", &[&[1.0, 0.0]], 1, &HashMap::new()).unwrap();
    let results = futures::executor::block_on(single.read(plan)).unwrap();
    assert_eq!(results[0].row_ids().unwrap().row_ids, vec![2]);
}

#[tokio::test]
async fn scheduled_batch_vector_matches_local_filter_refine_and_pinned_plan() {
    let table = de_vector_table().await;
    let mut builder = table.new_batch_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
        .with_limit(2)
        .with_filter(id_gt_filter(&table, 1))
        .with_options(HashMap::from([("refine_factor".into(), "2".into())]));
    let plan = builder.new_scan().unwrap().plan().await.unwrap();
    let reader = builder.new_read().unwrap();
    let expected = reader.read(plan.clone()).await.unwrap();
    let executor = WireSearchExecutor {
        table: table.clone(),
        kinds: std::sync::Mutex::new(Vec::new()),
        fail: false,
    };
    let actual = reader.read_with_executor(plan, &executor).await.unwrap();
    for (expected, actual) in expected.iter().zip(&actual) {
        assert_eq!(
            expected.row_ids().unwrap().row_ids,
            actual.row_ids().unwrap().row_ids
        );
        assert_eq!(
            expected.row_ids().unwrap().scores,
            actual.row_ids().unwrap().scores
        );
    }
    let kinds = executor.kinds.lock().unwrap();
    assert!(kinds.iter().any(|kind| kind == "vector-index"));
    assert!(kinds.iter().any(|kind| kind == "vector-rows"));
}

#[tokio::test]
async fn scheduled_vector_failure_does_not_replay_locally() {
    let table = de_vector_table().await;
    let mut builder = table.new_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(1);
    let plan = builder.new_scan().unwrap().plan().await.unwrap();
    let reader = builder.new_read().unwrap();
    let executor = WireSearchExecutor {
        table,
        kinds: std::sync::Mutex::new(Vec::new()),
        fail: true,
    };
    let error = reader
        .read_with_executor(plan, &executor)
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("scheduler cancelled"), "{error}");
}

struct CandidateSearchExecutor {
    table: Table,
    metric: RawVectorMetric,
    index_ordinal: std::sync::atomic::AtomicUsize,
    index_batch_sizes: std::sync::Mutex<Vec<usize>>,
}

struct MissingNearestExecutor {
    table: Table,
}

#[async_trait::async_trait]
impl crate::table::SearchTaskExecutor for MissingNearestExecutor {
    async fn execute(
        &self,
        tasks: Vec<crate::table::SearchTask>,
    ) -> crate::Result<Vec<crate::table::SearchTaskResult>> {
        let mut results = Vec::new();
        for task in tasks {
            let wire: serde_json::Value = serde_json::from_slice(&task.serialize()?).unwrap();
            if wire["kind"] == "vector-index-filtered" {
                // A valid approximate answer can miss the nearest matching row.
                let payload = serde_json::to_value(VectorTaskScores::capture(
                    vec![ScoredRowIds::new(vec![1], vec![l2_score(2.0)])],
                    Some(RawVectorMetric::L2),
                ))
                .unwrap();
                let result =
                    serde_json::json!({"version": 1, "id": wire["id"], "payload": payload});
                results.push(crate::table::SearchTaskResult::deserialize(
                    &serde_json::to_vec(&result).unwrap(),
                )?);
            } else {
                results.push(task.execute(&self.table).await?);
            }
        }
        Ok(results)
    }
}

#[tokio::test]
async fn explicit_overlapping_raw_source_recovers_an_ann_miss() {
    let table =
        crate::table::vector_search_test_utils::de_vector_table_with_metric(Some("l2")).await;
    let mut builder = table.new_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(1)
        .with_filter(id_gt_filter(&table, 0));
    let plan = builder.new_scan().unwrap().plan().await.unwrap();
    let mut sources = plan.splits().to_vec();
    for source in &mut sources {
        if let crate::table::SearchScanSplit::Index {
            scalar_index_files, ..
        } = source
        {
            scalar_index_files.clear();
        }
    }
    sources.push(crate::table::SearchScanSplit::Raw {
        row_ranges: vec![RowRange::new(0, 0)],
        scalar_index_files: vec![],
        index_type: Some("ivf-flat".into()),
    });
    let plan = crate::table::VectorScanPlan::new(plan.snapshot().cloned(), sources).unwrap();
    let wire = serde_json::to_value(&plan).unwrap();
    let plan = serde_json::from_value(wire).unwrap();
    let result = builder
        .new_read()
        .unwrap()
        .read_with_executor(plan, &MissingNearestExecutor { table })
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, vec![0]);
}

#[async_trait::async_trait]
impl crate::table::SearchTaskExecutor for CandidateSearchExecutor {
    async fn execute(
        &self,
        tasks: Vec<crate::table::SearchTask>,
    ) -> crate::Result<Vec<crate::table::SearchTaskResult>> {
        let mut results = Vec::new();
        let batch_size = tasks.len();
        let mut recorded_batch = false;
        for task in tasks {
            let wire: serde_json::Value = serde_json::from_slice(&task.serialize()?).unwrap();
            if wire["kind"] == "vector-index" {
                if !recorded_batch {
                    assert!(batch_size <= SEARCH_TASK_WINDOW);
                    self.index_batch_sizes.lock().unwrap().push(batch_size);
                    recorded_batch = true;
                }
                let ordinal = self
                    .index_ordinal
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let rows = if ordinal == 0 { vec![0, 2] } else { vec![1] };
                let scores = if ordinal == 0 {
                    vec![10.0_f32, 9.0]
                } else {
                    vec![8.0]
                };
                let payload = serde_json::to_value(VectorTaskScores::capture(
                    vec![ScoredRowIds::new(rows, scores)],
                    Some(self.metric),
                ))
                .unwrap();
                let result =
                    serde_json::json!({"version": 1, "id": wire["id"], "payload": payload});
                results.push(crate::table::SearchTaskResult::deserialize(
                    &serde_json::to_vec(&result).unwrap(),
                )?);
            } else {
                results.push(task.execute(&self.table).await?);
            }
        }
        results.reverse();
        Ok(results)
    }
}

#[tokio::test]
async fn scheduled_vector_selects_global_candidates_before_rerank() {
    let table = de_vector_table().await;
    let mut builder = table.new_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vector(vec![0.0, 1.0])
        .with_limit(1)
        .with_options(HashMap::from([("refine_factor".into(), "2".into())]));
    let plan = builder.new_scan().unwrap().plan().await.unwrap();
    let mut sources = plan.splits().to_vec();
    let duplicate = sources
        .iter()
        .find(|source| {
            matches!(source,
        crate::table::SearchScanSplit::Index { index_files, .. }
        if index_files.iter().any(|file| file.index_type == IVF_FLAT_IDENTIFIER))
        })
        .unwrap()
        .clone();
    for _ in 0..SEARCH_TASK_WINDOW + 1 {
        sources.push(duplicate.clone());
    }
    let entries =
        crate::table::search_scan_split::global_entries_from_splits(&sources, false).unwrap();
    let plan = crate::table::VectorScanPlan::new(plan.snapshot().cloned(), sources).unwrap();
    let metric = resolve_raw_vector_metric(
        table.file_io(),
        table.location(),
        table.schema().options(),
        &HashMap::new(),
        &entries,
        find_field_id_by_name(table.schema().fields(), "embedding").unwrap(),
        "embedding",
        None,
    )
    .await
    .unwrap();
    let executor = CandidateSearchExecutor {
        table: table.clone(),
        metric,
        index_ordinal: std::sync::atomic::AtomicUsize::new(0),
        index_batch_sizes: std::sync::Mutex::new(Vec::new()),
    };
    let reader = builder.new_read().unwrap();
    let result = reader.read_with_executor(plan, &executor).await.unwrap();
    // Global ANN candidates are 0 and 2. Exact nearest row 1 is outside that
    // budget; reranking each shard before merging would incorrectly admit it.
    assert_eq!(result.row_ids().unwrap().row_ids, vec![2]);
    let expected = match metric {
        RawVectorMetric::L2 => 0.5,
        RawVectorMetric::Cosine => 1.0_f32 / 2.0_f32.sqrt(),
        RawVectorMetric::InnerProduct => 1.0,
    };
    assert!((result.row_ids().unwrap().scores[0] - expected).abs() < 1e-6);
    assert_eq!(
        *executor.index_batch_sizes.lock().unwrap(),
        vec![SEARCH_TASK_WINDOW, 2]
    );
}

struct WindowSearchExecutor {
    batch_sizes: std::sync::Mutex<Vec<usize>>,
    ordinal: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl crate::table::SearchTaskExecutor for WindowSearchExecutor {
    async fn execute(
        &self,
        tasks: Vec<crate::table::SearchTask>,
    ) -> crate::Result<Vec<crate::table::SearchTaskResult>> {
        assert!(tasks.len() <= SEARCH_TASK_WINDOW);
        self.batch_sizes.lock().unwrap().push(tasks.len());
        let mut results = Vec::new();
        for task in tasks {
            let ordinal = self
                .ordinal
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let wire: serde_json::Value = serde_json::from_slice(&task.serialize()?).unwrap();
            let payload = VectorTaskScores::capture(
                vec![ScoredRowIds::new(
                    vec![ordinal as u64],
                    vec![ordinal as f32],
                )],
                None,
            );
            results.push(crate::table::SearchTaskResult::deserialize(
                &serde_json::to_vec(&serde_json::json!({
                    "version": 1, "id": wire["id"], "payload": payload
                }))
                .unwrap(),
            )?);
        }
        results.reverse();
        Ok(results)
    }
}

#[tokio::test]
async fn scheduled_raw_vector_merges_bounded_windows_without_losing_late_winners() {
    let table = de_vector_table().await;
    let mut builder = table.new_read_builder();
    builder
        .with_projection(&["embedding", ROW_ID_FIELD_NAME])
        .unwrap();
    let plan = builder.new_scan().plan().await.unwrap();
    let count = SEARCH_TASK_WINDOW * 3 + 1;
    let splits = vec![plan.splits()[0].clone(); count];
    let queries = vec![VectorSearch::new(vec![1.0, 0.0], 3, "embedding".into()).unwrap()];
    let executor = WindowSearchExecutor {
        batch_sizes: std::sync::Mutex::new(Vec::new()),
        ordinal: std::sync::atomic::AtomicUsize::new(0),
    };
    let results = execute_raw_vector_tasks(
        &crate::table::SnapshotRead::new(table.clone()),
        &splits,
        &queries,
        RawVectorMetric::L2,
        &executor,
        None,
    )
    .await
    .unwrap();
    assert_eq!(
        *executor.batch_sizes.lock().unwrap(),
        vec![
            SEARCH_TASK_WINDOW,
            SEARCH_TASK_WINDOW,
            SEARCH_TASK_WINDOW,
            1
        ]
    );
    assert_eq!(
        results[0].row_ids,
        vec![count as u64 - 1, count as u64 - 2, count as u64 - 3]
    );
}

#[tokio::test]
async fn scheduled_raw_vector_matches_filtered_pinned_stream() {
    let table = de_vector_table().await;
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let pinned = crate::table::SnapshotRead::new(table.clone()).with_snapshot(Some(&snapshot));
    let filter = id_gt_filter(&pinned, 1);
    let queries = vec![
        VectorSearch::new(vec![1.0, 0.0], 2, "embedding".into()).unwrap(),
        VectorSearch::new(vec![0.0, 1.0], 2, "embedding".into()).unwrap(),
    ];
    let ranges = vec![RowRange::new(0, 2)];
    let expected = read_raw_batch_vector_search_with_executor(
        &pinned,
        &queries,
        &ranges,
        RawVectorMetric::L2,
        Some(&filter),
        None,
    )
    .await
    .unwrap()
    .0;

    let element = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut values =
        arrow_array::builder::ListBuilder::new(Float32Builder::new()).with_field(element.clone());
    values.values().append_slice(&[1.0, 0.0]);
    values.append(true);
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("embedding", ArrowDataType::List(element), true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![4])),
            Arc::new(values.finish()),
        ],
    )
    .unwrap();
    let mut write = crate::table::TableWrite::new(&table, "scheduled-test".into()).unwrap();
    write.write_arrow_batch(&batch).await.unwrap();
    let messages = write.prepare_commit().await.unwrap();
    crate::table::TableCommit::new(table.clone(), "scheduled-test".into())
        .commit(messages)
        .await
        .unwrap();

    let executor = WireSearchExecutor {
        table,
        kinds: std::sync::Mutex::new(Vec::new()),
        fail: false,
    };
    let actual = read_raw_batch_vector_search_with_executor(
        &pinned,
        &queries,
        &ranges,
        RawVectorMetric::L2,
        Some(&filter),
        Some(&executor),
    )
    .await
    .unwrap()
    .0;
    assert_eq!(expected.len(), actual.len());
    for (expected, actual) in expected.iter().zip(actual) {
        assert_eq!(expected.row_ids, actual.row_ids);
        assert_eq!(expected.scores, actual.scores);
        assert!(actual.row_ids.iter().all(|row| [1, 2].contains(row)));
    }
}
