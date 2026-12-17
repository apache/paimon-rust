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

use crate::table::pk_vector_position_read::PKEY_VECTOR_POSITION_COLUMN;
use crate::table::vector_search_common::resolve_materialize_read_type;
use crate::table::vector_search_test_utils::{
    de_vector_table, pk_vector_table_with_extra_column, vector_test_table,
};
use crate::table::VectorDistanceRange;
use std::collections::HashMap;

#[tokio::test]
async fn test_batch_vector_search_requires_vectors() {
    let table = vector_test_table();
    let err = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(Vec::new())
        .with_limit(1)
        .execute()
        .await
        .unwrap_err();

    assert!(
        err.to_string()
            .contains("Query vectors must be set via with_query_vectors()"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_batch_vector_search_rejects_zero_limit() {
    let table = vector_test_table();
    let err = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0]])
        .with_limit(0)
        .execute()
        .await
        .unwrap_err();

    assert!(
        err.to_string().contains("Limit must be between 1"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn empty_prepared_filter_does_not_mask_an_invalid_query_in_the_batch() {
    use crate::table::vector_search_test_utils::id_gt_filter;

    let table = vector_test_table();
    let prepared = table
        .prepare_vector_search_filter(id_gt_filter(&table, 0))
        .await
        .unwrap();
    assert!(prepared.include_row_ids().is_empty());
    let error = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0], vec![]])
        .with_limit(2)
        .with_prepared_filter(prepared)
        .execute()
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("Search vector cannot be empty"),
        "{error}"
    );
}

#[tokio::test]
async fn single_and_batch_de_readers_preserve_query_option_precedence() {
    let table = de_vector_table().await.copy_with_options(HashMap::from([(
        "fields.embedding.ivf.refine-factor".to_string(),
        "invalid".to_string(),
    )]));
    let options = HashMap::from([("refine_factor".to_string(), "1".to_string())]);
    let mut single = table.new_vector_search_builder();
    single
        .with_vector_column("embedding")
        .with_query_vector(vec![0.0, 1.0])
        .with_limit(1);
    assert!(
        single.execute().await.is_err(),
        "the invalid table option must require an override"
    );
    let result = single
        .with_options(options.clone())
        .execute()
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, vec![1]);

    let results = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
        .with_limit(2)
        .with_options(options)
        .execute()
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    for (result, expected) in results.iter().zip([vec![0, 2], vec![1, 2]]) {
        assert_eq!(result.row_ids().unwrap().row_ids, expected);
    }
}

#[tokio::test]
async fn test_batch_execute_fails_closed_when_query_auth_enabled() {
    // The batch scored entry returns data-derived row ids/scores outside
    // `TableScan`/`TableRead`, so it must fail closed under
    // `query-auth.enabled` exactly like the single-query builder. Its config
    // is otherwise valid, so without the guard the empty-snapshot fast path
    // would return empty results and silently bypass authorization.
    let table = crate::table::query_auth_table();
    let err = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 2.0]])
        .with_limit(5)
        .execute()
        .await
        .unwrap_err();
    assert!(
        matches!(err, crate::Error::Unsupported { ref message } if message.contains("query-auth.enabled")),
        "batch vector search must fail closed for a query-auth table, got: {err:?}"
    );
}

#[test]
fn batch_resolve_materialize_read_type_default_rejects_reserved_user_column() {
    // Same guard on the batch resolver.
    let table = pk_vector_table_with_extra_column(PKEY_VECTOR_POSITION_COLUMN);
    let err = resolve_materialize_read_type(&table, None).unwrap_err();
    assert!(
        matches!(err, crate::Error::DataInvalid { ref message, .. }
            if message.contains("reserved column")),
        "batch default projection must reject reserved user column, got: {err:?}"
    );
}

#[tokio::test]
async fn repeated_filters_are_conjoined_for_single_and_batch_searches() {
    use crate::spec::{Datum, PredicateBuilder};
    let table = de_vector_table().await;
    let predicates = PredicateBuilder::new(table.schema().fields());
    let lower = predicates.greater_than("id", Datum::Int(1)).unwrap();
    let upper = predicates.less_than("id", Datum::Int(3)).unwrap();
    let single = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(3)
        .with_filter(lower.clone())
        .with_filter(upper.clone())
        .execute()
        .await
        .unwrap();
    assert_eq!(single.row_ids().unwrap().row_ids, vec![1]);
    let batch = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
        .with_limit(3)
        .with_filter(lower)
        .with_filter(upper)
        .execute()
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert!(batch
        .iter()
        .all(|result| result.row_ids().unwrap().row_ids == vec![1]));
}

#[tokio::test]
async fn repeated_options_keep_earlier_overrides() {
    let table = de_vector_table().await.copy_with_options(HashMap::from([(
        "fields.embedding.ivf.refine-factor".to_string(),
        "invalid".to_string(),
    )]));
    let override_options = HashMap::from([("refine_factor".to_string(), "1".to_string())]);
    let later = HashMap::from([("nprobe".to_string(), "1".to_string())]);
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0.0, 1.0])
        .with_limit(1)
        .with_options(override_options.clone())
        .with_options(later.clone())
        .execute()
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, vec![1]);
    let results = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![0.0, 1.0]])
        .with_limit(1)
        .with_options(override_options)
        .with_options(later)
        .execute()
        .await
        .unwrap();
    assert_eq!(results[0].row_ids().unwrap().row_ids, vec![1]);
}

#[test]
fn explicit_partition_filters_reject_data_fields() {
    use crate::spec::{Datum, PredicateBuilder};
    let table = vector_test_table();
    let filter = PredicateBuilder::new(table.schema().fields())
        .equal("id", Datum::Int(1))
        .unwrap();
    assert!(table
        .new_vector_search_builder()
        .with_partition_filter(filter.clone())
        .is_err());
    assert!(table
        .new_batch_vector_search_builder()
        .with_partition_filter(filter)
        .is_err());
}

#[tokio::test]
async fn distance_range_de_filters_before_top_k_and_pins_both_sources() {
    use crate::table::vector_search_test_utils::{
        append_de_vectors, de_vector_table_with_metric, id_gt_filter,
    };
    let table = de_vector_table_with_metric(Some("l2")).await;
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_distance_range(VectorDistanceRange::closed(1.0, 2.0).unwrap());
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let read = search.new_read().unwrap();
    append_de_vectors(&table, vec![4, 5, 6], &[[1.0, 0.0], [2.0, 0.0], [3.0, 0.0]]).await;
    let pinned = read.read(plan).await.unwrap();
    assert_eq!(pinned.row_ids().unwrap().row_ids, [2, 1]);
    let all = search.execute().await.unwrap();
    assert_eq!(all.row_ids().unwrap().row_ids, [2, 4, 1]);
    assert_eq!(all.row_ids().unwrap().scores, [0.5, 0.5, 1.0 / 3.0]);
    let top = search.with_limit(1).execute().await.unwrap();
    assert_eq!(top.row_ids().unwrap().row_ids, [2]);
    let filtered = search
        .with_filter(id_gt_filter(&table, 3))
        .execute()
        .await
        .unwrap();
    assert_eq!(filtered.row_ids().unwrap().row_ids, [4]);
    let fast = search
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "fast".into(),
        )]))
        .execute()
        .await
        .unwrap();
    assert!(fast.is_empty());
}

#[tokio::test]
async fn distance_range_de_metrics_batch_order_and_empty_queries() {
    use crate::table::vector_search_test_utils::{append_de_vectors, de_vector_table_with_metric};
    for (metric, distance, expected) in [
        ("l2", 1.0, vec![2, 3]),
        ("cosine", 0.0, vec![0, 3]),
        ("inner_product", -1.0, vec![0, 2, 3]),
    ] {
        let table = de_vector_table_with_metric(Some(metric)).await;
        let raw = if metric == "l2" {
            [1.0, 1.0]
        } else {
            [1.0, 0.0]
        };
        append_de_vectors(&table, vec![4], &[raw]).await;
        let mut queries = vec![vec![1.0, 0.0]; 16];
        queries[1] = vec![-10.0, -10.0];
        let results = table
            .new_batch_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vectors(queries)
            .with_distance_range(VectorDistanceRange::closed(distance, distance).unwrap())
            .execute()
            .await
            .unwrap();
        assert_eq!(results.len(), 16);
        assert!(results[1].is_empty());
        for result in [&results[0], &results[15]] {
            assert_eq!(result.row_ids().unwrap().row_ids, expected, "{metric}");
        }
    }
}

#[tokio::test]
async fn distance_range_de_intersects_ids_and_rejects_invalid_queries() {
    use crate::table::vector_search_test_utils::de_vector_table_with_metric;
    let table = de_vector_table_with_metric(Some("l2")).await;
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_distance_range(VectorDistanceRange::at_least(1.0).unwrap())
        .with_include_row_ids([0, 1].into_iter().collect());
    assert_eq!(
        search.execute().await.unwrap().row_ids().unwrap().row_ids,
        [1]
    );
    assert!(search
        .with_distance_range(VectorDistanceRange::at_most(-0.1).unwrap())
        .execute()
        .await
        .unwrap()
        .is_empty());
    let mut invalid = table.new_batch_vector_search_builder();
    invalid
        .with_vector_column("embedding")
        .with_distance_range(VectorDistanceRange::at_most(1.0).unwrap())
        .with_query_vectors(vec![vec![1.0], vec![0.0, 1.0]]);
    assert!(invalid.new_read().is_err());
    invalid
        .with_query_vectors(vec![vec![1.0, 0.0]])
        .with_vector_column("id");
    assert!(invalid.new_read().is_err());
    assert!(search.with_limit(0).new_read().is_err());
    assert!(search
        .with_limit(1)
        .with_query_vector(vec![f32::NAN, 0.0])
        .new_read()
        .is_err());
    assert!(search
        .with_multi_vector(vec![vec![1.0, 0.0]])
        .new_read()
        .is_err());
}

#[tokio::test]
async fn distance_range_parallel_ivf_matches_serial_across_shards() {
    use crate::table::vector_search_test_utils::{append_de_vectors, de_vector_table_with_metric};
    use crate::table::SearchScanSplit;
    let table = de_vector_table_with_metric(Some("l2")).await;
    let data: Vec<_> = (4..=33).map(|v| [v as f32, 0.0]).collect();
    append_de_vectors(&table, (4..=33).collect(), &data).await;
    table
        .new_global_index_build_builder()
        .with_index_type("ivf-flat")
        .with_index_column("embedding")
        .execute()
        .await
        .unwrap();
    let mut expected = Vec::new();
    for threads in ["1", "4"] {
        let table = table.copy_with_options(HashMap::from([(
            "global-index.thread-num".into(),
            threads.into(),
        )]));
        let mut search = table.new_vector_search_builder();
        search
            .with_vector_column("embedding")
            .with_query_vector(vec![0., 0.])
            .with_distance_range(VectorDistanceRange::at_least(0.).unwrap());
        let plan = search.new_scan().unwrap().plan().await.unwrap();
        let files: usize = plan
            .splits()
            .iter()
            .map(|s| match s {
                SearchScanSplit::Index { index_files, .. } => index_files.len(),
                _ => 0,
            })
            .sum();
        assert!(files > 1);
        let hits = search
            .new_read()
            .unwrap()
            .read(plan)
            .await
            .unwrap()
            .into_row_ids()
            .unwrap();
        assert_eq!(hits.row_ids.len(), 33);
        if threads == "1" {
            expected = hits.row_ids;
        } else {
            assert_eq!(hits.row_ids, expected);
        }
    }
}

#[tokio::test]
async fn distance_range_empty_band_still_checks_index_options() {
    use crate::table::vector_search_test_utils::de_vector_table_with_metric;
    let table = de_vector_table_with_metric(Some("l2")).await;
    for max in [1.0, -1.0] {
        let error = table
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![0., 0.])
            .with_options(HashMap::from([("diskann.l_search".into(), "2".into())]))
            .with_distance_range(VectorDistanceRange::at_most(max).unwrap())
            .execute()
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("diskann.l_search cannot be used for IVF"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn distance_range_de_rejects_top_k_plans_and_reuses_range_plans() {
    use crate::table::vector_search_test_utils::{append_de_vectors, de_vector_table_with_metric};
    use crate::table::VectorScanPlan;
    let table = de_vector_table_with_metric(Some("l2")).await;
    append_de_vectors(&table, vec![4], &[[4., 0.]]).await;
    let mut builder = table.new_vector_search_builder();
    builder.with_vector_column("embedding");
    let top_k_plan = builder.new_scan().unwrap().plan().await.unwrap();
    let restored = serde_json::from_slice(&serde_json::to_vec(&top_k_plan).unwrap()).unwrap();

    // Before range support, Top-K plans could omit raw files without recording why.
    let mut wire = serde_json::to_value(&top_k_plan).unwrap();
    assert_eq!(
        wire.as_object_mut().unwrap().remove("planned_for_range"),
        Some(serde_json::json!(false))
    );
    let legacy: VectorScanPlan = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&legacy).unwrap(), wire);
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1., 0.])
        .with_limit(1)
        .new_read()
        .unwrap()
        .read(legacy.clone())
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [0]);

    builder
        .with_query_vector(vec![0., 0.])
        .with_distance_range(VectorDistanceRange::closed(16., 16.).unwrap());
    let read = builder.new_read().unwrap();
    for incompatible in [restored, legacy.clone()] {
        let error = read.read(incompatible).await.unwrap_err().to_string();
        assert!(
            error.contains("with_distance_range before new_scan"),
            "{error}"
        );
    }

    // The caller can deliberately select just the index, even after transport.
    let explicit =
        VectorScanPlan::new(top_k_plan.snapshot().cloned(), top_k_plan.splits().to_vec()).unwrap();
    let mut explicit = serde_json::to_value(explicit).unwrap();
    let restored = serde_json::from_value(explicit.clone()).unwrap();
    assert!(read.read(restored).await.unwrap().is_empty());
    explicit["planned_for_range"] = serde_json::json!(false);
    assert!(serde_json::from_value::<VectorScanPlan>(explicit).is_err());

    let plan = builder.new_scan().unwrap().plan().await.unwrap();
    let plan: VectorScanPlan = serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    assert_eq!(
        read.read(plan.clone())
            .await
            .unwrap()
            .row_ids()
            .unwrap()
            .row_ids,
        [3]
    );
    let mut batch = table.new_batch_vector_search_builder();
    batch
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![0., 0.]])
        .with_limit(1);
    assert!(batch.new_read().unwrap().read(plan.clone()).await.is_err());
    batch.with_distance_range(VectorDistanceRange::at_least(10.).unwrap());
    assert!(batch.new_read().unwrap().read(legacy).await.is_err());
    assert_eq!(
        batch.new_read().unwrap().read(plan).await.unwrap()[0]
            .row_ids()
            .unwrap()
            .row_ids,
        [3]
    );
}

#[tokio::test]
async fn distance_range_de_cosine_preserves_membership_after_indexing() {
    use crate::table::vector_search_test_utils::{append_de_vectors, de_vector_table_with_metric};
    let table = de_vector_table_with_metric(Some("cosine")).await;
    append_de_vectors(&table, vec![4, 5], &[[1., 0.0001], [4., 3.]]).await;
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1., 0.]);
    for indexed in [false, true] {
        if indexed {
            let built = table
                .new_global_index_build_builder()
                .with_index_type("ivf-flat")
                .with_index_column("embedding")
                .execute()
                .await
                .unwrap();
            assert!(built > 0);
        }
        for (range, expected) in [
            (VectorDistanceRange::closed(0., 0.).unwrap(), [0, 3]),
            (VectorDistanceRange::at_least(0.2).unwrap(), [2, 1]),
        ] {
            let hits = search.with_distance_range(range).execute().await.unwrap();
            assert_eq!(
                hits.row_ids().unwrap().row_ids,
                expected,
                "indexed={indexed}, {range:?}"
            );
        }
    }
}

#[tokio::test]
async fn distance_range_de_raw_and_ivf_flat_agree_at_simd_boundaries() {
    use crate::table::vector_search_test_utils::{
        append_de_vectors, empty_de_vector_table, RANGE_ROUNDING_CASES,
    };
    use paimon_vindex_core::distance::fvec_distance;

    for (metric, query, stored, scalar) in RANGE_ROUNDING_CASES {
        let native = f64::from(fvec_distance(&query, &stored, metric));
        let table = empty_de_vector_table(Some(metric.as_str()), stored.len(), 1).await;
        append_de_vectors(&table, vec![1, 2, 3], &[stored; 3]).await;
        for indexed in [false, true] {
            if indexed {
                let built = table
                    .new_global_index_build_builder()
                    .with_index_type("ivf-flat")
                    .with_index_column("embedding")
                    .execute()
                    .await
                    .unwrap();
                assert!(built > 0);
            }
            for bound in [scalar, native] {
                let hits = table
                    .new_vector_search_builder()
                    .with_vector_column("embedding")
                    .with_query_vector(query.to_vec())
                    .with_distance_range(VectorDistanceRange::closed(bound, bound).unwrap())
                    .execute()
                    .await
                    .unwrap();
                let expected: &[u64] = if bound == native { &[0, 1, 2] } else { &[] };
                assert_eq!(
                    hits.row_ids().unwrap().row_ids,
                    expected,
                    "indexed={indexed}, {metric:?} at {bound}"
                );
            }
        }
    }
}

#[tokio::test]
async fn distance_range_de_diskann_f32_preserves_membership_across_sources() {
    use crate::table::vector_search_test_utils::{append_de_vectors, empty_de_vector_table};
    use paimon_vindex_core::distance::MetricType;

    async fn check<const D: usize>(
        metric: MetricType,
        query: [f32; D],
        stored: [f32; D],
        range: VectorDistanceRange,
    ) {
        let table = empty_de_vector_table(Some(metric.as_str()), D, 1)
            .await
            .copy_with_options(HashMap::from([
                ("global-index.row-count-per-shard".into(), "1024".into()),
                ("diskann.dimension".into(), D.to_string()),
                ("diskann.raw-vector-encoding".into(), "f32".into()),
                ("diskann.metric".into(), metric.as_str().into()),
                ("diskann.pq.bits".into(), "4".into()),
            ]));
        let mut rows = (0..512)
            .map(|i| [2. + i as f32 / 512.; D])
            .collect::<Vec<_>>();
        rows[0] = stored;
        append_de_vectors(&table, (0..512).collect(), &rows).await;

        let mut search = table.new_vector_search_builder();
        search
            .with_vector_column("embedding")
            .with_query_vector(query.to_vec())
            .with_distance_range(range);
        // The raw endpoint can round differently on different CPUs.
        let raw = search.execute().await.unwrap();
        let before = &raw.row_ids().unwrap().row_ids;
        assert!(before.is_empty() || before == &[0]);
        let built = table
            .new_global_index_build_builder()
            .with_index_type("diskann")
            .with_index_column("embedding")
            .execute()
            .await
            .unwrap();
        assert!(built > 0);
        let indexed = search.execute().await.unwrap();
        assert_eq!(&indexed.row_ids().unwrap().row_ids, before, "{metric:?}");

        append_de_vectors(&table, vec![512], &[stored]).await;
        let mixed = search.execute().await.unwrap();
        let expected: &[u64] = if before.is_empty() { &[] } else { &[0, 512] };
        assert_eq!(mixed.row_ids().unwrap().row_ids, expected, "{metric:?}");

        if metric == MetricType::L2 {
            // A squared L2 overflow cannot match a finite upper bound of 1.
            let result = search
                .with_query_vector(vec![1e19; D])
                .execute()
                .await
                .unwrap();
            assert!(result.is_empty());
        }
    }

    let mut row = [0.; 16];
    row[0] = 1.;
    row[4] = 1. / 4096.;
    row[12] = 1. / 4096.;
    check(
        MetricType::L2,
        [0.; 16],
        row,
        VectorDistanceRange::at_most(1.).unwrap(),
    )
    .await;
    check(
        MetricType::InnerProduct,
        [1.; 8],
        [1., -1., 0., 0., 1e-8, 0., 0., 0.],
        VectorDistanceRange::closed(0., 0.).unwrap(),
    )
    .await;
    check(
        MetricType::Cosine,
        [1., 1., 0., 0., 0., 0., 0., 0.],
        [1., 2., 0., 0., 0., 0., 0., 0.],
        VectorDistanceRange::at_most(0.05131665).unwrap(),
    )
    .await;
}
