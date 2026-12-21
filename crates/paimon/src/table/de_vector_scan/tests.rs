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
use crate::spec::CoreOptions;
use crate::table::de_vector_read::DeVectorRead;
use crate::table::vector_read::Read;
use crate::table::vector_search_test_utils::{
    de_vector_table, id_gt_filter, vector_test_table, vector_test_table_at,
};
use crate::table::RowRange;
use crate::table::{TableCommit, TableWrite};
use crate::vector_search::GlobalIndexResult;
use arrow_array::builder::{Float32Builder, ListBuilder};
use arrow_array::{ArrayRef, Float32Array, Int32Array, RecordBatch};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::sync::Arc;

#[tokio::test]
async fn prepared_empty_filter_keeps_its_read_table_empty_after_commit() {
    let table = vector_test_table().copy_with_options(HashMap::from([
        ("row-tracking.enabled".to_string(), "true".to_string()),
        ("data-evolution.enabled".to_string(), "true".to_string()),
        ("vector-index.search-mode".to_string(), "full".to_string()),
    ]));
    let prepared = table
        .prepare_vector_search_filter(id_gt_filter(&table, 0))
        .await
        .unwrap();
    let indexed_prepared = table
        .try_prepare_indexed_vector_search_filter(id_gt_filter(&table, 0))
        .await
        .unwrap()
        .unwrap();
    let field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(field.clone());
    vectors.values().append_value(1.0);
    vectors.values().append_value(0.0);
    vectors.append(true);
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("embedding", ArrowDataType::List(field), true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(vectors.finish()),
        ],
    )
    .unwrap();
    let mut writer = TableWrite::new(&table, "test".to_string()).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    TableCommit::new(table.clone(), "test".to_string())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();

    assert!(table.resolve_read_snapshot().await.unwrap().is_some());
    for prepared in [prepared, indexed_prepared] {
        assert!(prepared
            .table()
            .resolve_read_snapshot()
            .await
            .unwrap()
            .is_none());
        assert!(prepared
            .table()
            .new_read_builder()
            .new_scan()
            .plan()
            .await
            .unwrap()
            .splits()
            .is_empty());
        assert!(prepared
            .table()
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![1.0, 0.0])
            .with_limit(2)
            .execute()
            .await
            .unwrap()
            .is_empty());
    }
    assert!(!table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(2)
        .execute()
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn reader_uses_planned_snapshot_after_snapshot_files_are_removed() {
    let table = de_vector_table().await;
    let options = HashMap::new();
    let scan = DeVectorScan::new(&table, None, None, None);
    let read = DeVectorRead::new("embedding", &[&[1.0, 0.0]], 2, &options).unwrap();
    let plan = scan.plan().await.unwrap();
    let snapshot_id = plan.table.travel_snapshot().unwrap().id();
    let manager = table.snapshot_manager();
    for id in manager.list_all_ids().await.unwrap() {
        table
            .file_io()
            .delete_file(&manager.snapshot_path(id))
            .await
            .unwrap();
    }
    assert!(manager.get_snapshot(snapshot_id).await.is_err());

    // Re-resolving "latest" here would lose the scan's index and row-ID context.
    let result = read.read(plan).await.unwrap();
    let result = result.into_iter().next().unwrap();
    assert_eq!(result.snapshot_id(), Some(snapshot_id));
    let batches: Vec<RecordBatch> = result
        .new_read_builder()
        .read()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    let ids = batches[0]
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let scores = batches[0]
        .column_by_name("__paimon_search_score")
        .unwrap()
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    assert_eq!(ids.values().as_ref(), &[1, 3]);
    assert_eq!(scores.values().as_ref(), &[1.0, 1.0]);
}

#[tokio::test]
async fn reader_reuses_queries_without_leaking_plan_filters() {
    let table = de_vector_table().await;
    let read =
        DeVectorRead::new("embedding", &[&[1.0, 0.0], &[0.0, 1.0]], 2, &HashMap::new()).unwrap();
    let filter = id_gt_filter(&table, 1);
    let empty_filter = id_gt_filter(&table, 99);
    // One reader executes filtered, empty, and unfiltered plans. The plan owns
    // the predicate; neither it nor the empty result can alter later queries.
    for (filter, expected) in [
        (Some(&filter), [vec![2, 1], vec![1, 2]]),
        (Some(&empty_filter), [vec![], vec![]]),
        (None, [vec![0, 2], vec![1, 2]]),
    ] {
        let plan = DeVectorScan::new(&table, filter, None, None)
            .plan()
            .await
            .unwrap();
        let snapshot_id = plan.table.travel_snapshot().unwrap().id();
        let results = read.read(plan).await.unwrap();
        assert_eq!(results.len(), 2, "empty plans must preserve query count");
        for (result, row_ids) in results.iter().zip(expected) {
            assert_eq!(result.snapshot_id(), Some(snapshot_id));
            assert_eq!(result.row_ids().unwrap().row_ids, row_ids);
        }
    }
}

#[tokio::test]
async fn empty_prepared_filter_retains_its_snapshot_without_resolving_latest() {
    let table = de_vector_table().await;
    let prepared = table
        .prepare_vector_search_filter(id_gt_filter(&table, 99))
        .await
        .unwrap();
    let snapshot_id = prepared.table().travel_snapshot().unwrap().id();
    assert!(prepared.include_row_ids().is_empty());
    let manager = table.snapshot_manager();
    for id in manager.list_all_ids().await.unwrap() {
        table
            .file_io()
            .delete_file(&manager.snapshot_path(id))
            .await
            .unwrap();
    }

    let results = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
        .with_limit(2)
        .with_prepared_filter(prepared)
        .execute()
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    for result in results {
        assert!(result.is_empty());
        assert_eq!(result.snapshot_id(), Some(snapshot_id));
        assert!(result
            .new_read_builder()
            .read()
            .await
            .unwrap()
            .try_next()
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn prepared_filter_cannot_bypass_builder_target_query_auth() {
    let source = vector_test_table();
    let prepared = source
        .prepare_vector_search_filter(id_gt_filter(&source, 0))
        .await
        .unwrap();
    let target = source.copy_with_options(HashMap::from([(
        "query-auth.enabled".to_string(),
        "true".to_string(),
    )]));

    let err = target
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0]])
        .with_limit(1)
        .with_prepared_filter(prepared)
        .execute()
        .await
        .expect_err("a stale prepared filter must not bypass current target authorization");

    assert!(
        matches!(err, crate::Error::Unsupported { ref message } if message.contains("query-auth.enabled")),
        "builder target authorization must remain authoritative, got: {err:?}"
    );
}

#[tokio::test]
async fn de_vector_search_uses_time_travel_snapshot() {
    let table = de_vector_table().await;
    let latest = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(3)
        .execute()
        .await
        .unwrap();
    assert!(
        !latest.is_empty(),
        "latest snapshot should contain the committed vector index"
    );

    let traveled = table
        .copy_with_time_travel(HashMap::from([(
            crate::spec::SCAN_VERSION_OPTION.to_string(),
            "1".to_string(),
        )]))
        .await
        .unwrap();
    assert_eq!(
        traveled.travel_snapshot().map(|snapshot| snapshot.id()),
        Some(1)
    );

    let historical = traveled
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(3)
        .execute()
        .await
        .unwrap();
    assert!(
        historical.is_empty(),
        "snapshot 1 predates the vector index and should return no hits"
    );
}

#[tokio::test]
async fn resolved_vector_snapshot_can_be_reused_by_all_read_stages() {
    let table = de_vector_table().await;
    let snapshot = crate::table::time_travel::resolve_snapshot(&table)
        .await
        .unwrap()
        .unwrap();
    let pinned = table.copy_with_resolved_snapshot(&snapshot).await.unwrap();

    assert_eq!(
        pinned.travel_snapshot().map(|snapshot| snapshot.id()),
        Some(snapshot.id())
    );
    let options = CoreOptions::new(pinned.schema().options());
    let selector = options.try_time_travel_selector().unwrap().unwrap();
    assert!(matches!(
        selector,
        crate::spec::TimeTravelSelector::SnapshotId {
            value,
            option_name: crate::spec::SCAN_SNAPSHOT_ID_OPTION,
        } if value == snapshot.id().to_string()
    ));
}

#[tokio::test]
async fn de_scalar_filter_with_no_matching_rows_returns_empty() {
    let table = de_vector_table().await;
    let filter = id_gt_filter(&table, 99);

    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(2)
        .with_filter(filter.clone())
        .execute()
        .await
        .unwrap();
    assert!(result.is_empty());

    let results = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
        .with_limit(2)
        .with_filter(filter)
        .execute()
        .await
        .unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(GlobalIndexResult::is_empty));
}

#[tokio::test]
async fn prepared_de_scalar_filter_can_be_reused_by_batch_search() {
    let table = de_vector_table().await;
    let prepared = table
        .prepare_vector_search_filter(id_gt_filter(&table, 1))
        .await
        .unwrap();
    let results = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
        .with_limit(2)
        .with_prepared_filter(prepared)
        .execute()
        .await
        .unwrap();

    assert_eq!(results.len(), 2);
    assert_eq!(results[0].row_ids().unwrap().row_ids, vec![2, 1]);
    assert_eq!(results[1].row_ids().unwrap().row_ids, vec![1, 2]);
}

#[tokio::test]
async fn prepared_fast_filter_ignores_scalar_scan_range_limit() {
    use crate::spec::{Datum, PredicateBuilder};
    use arrow_array::{types::Float32Type, ListArray};

    for kind in ["btree", "bitmap"] {
        let table = vector_test_table().copy_with_options(HashMap::from([
            ("row-tracking.enabled".into(), "true".into()),
            ("data-evolution.enabled".into(), "true".into()),
            ("scalar-index.prefilter.search-mode".into(), "fast".into()),
            ("ivf-flat.dimension".into(), "2".into()),
            ("ivf-flat.nlist".into(), "1".into()),
            ("ivf-flat.metric".into(), "l2".into()),
        ]));
        // The nearest match (6) is covered only by the vector index.
        for (ids, column, index) in [(0..6, "id", kind), (6..8, "embedding", "ivf-flat")] {
            let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(
                ids.clone().map(|id| Some([Some(id as f32), Some(0.0)])),
            );
            let batch = RecordBatch::try_from_iter([
                (
                    "id",
                    Arc::new(Int32Array::from_iter_values(ids)) as ArrayRef,
                ),
                ("embedding", Arc::new(vectors) as ArrayRef),
            ])
            .unwrap();
            let mut writer = TableWrite::new(&table, "test".into()).unwrap();
            writer.write_arrow_batch(&batch).await.unwrap();
            TableCommit::new(table.clone(), "test".into())
                .commit(writer.prepare_commit().await.unwrap())
                .await
                .unwrap();
            table
                .new_global_index_build_builder()
                .with_index_column(column)
                .with_index_type(index)
                .execute()
                .await
                .unwrap();
        }
        let filter = PredicateBuilder::new(table.schema().fields())
            .is_in("id", [0, 2, 4, 6].map(Datum::Int).to_vec())
            .unwrap();
        for limit in [None, Some("0"), Some("2"), Some("1"), Some("-1")] {
            let table = table.copy_with_options(
                limit
                    .into_iter()
                    .map(|v| (SCALAR_INDEX_MAX_SELECTION_RANGES.into(), v.into()))
                    .collect(),
            );
            let prepared = table
                .prepare_vector_search_filter(filter.clone())
                .await
                .unwrap();
            let snapshot = prepared.table().travel_snapshot().unwrap();
            let pinned = table.copy_with_pinned_snapshot(Some(snapshot));
            assert_eq!(
                prepared.table().schema().options(),
                pinned.schema().options()
            );
            assert_eq!(
                prepared.include_row_ids().iter().collect::<Vec<_>>(),
                [0, 2, 4],
                "{kind} {limit:?}"
            );
            for (k, expected) in [(1, &[4][..]), (4, &[4, 2, 0])] {
                let mut search = table.new_batch_vector_search_builder();
                search
                    .with_vector_column("embedding")
                    .with_query_vectors(vec![vec![6.0, 0.0]])
                    .with_limit(k);
                let direct = search.with_filter(filter.clone()).execute().await.unwrap();
                let actual = search
                    .with_prepared_filter(prepared.clone())
                    .execute()
                    .await
                    .unwrap();
                assert_eq!(direct[0].snapshot_id(), Some(snapshot.id()));
                assert_eq!(actual[0].snapshot_id(), Some(snapshot.id()));
                let direct = direct[0].row_ids().unwrap();
                let actual = actual[0].row_ids().unwrap();
                assert_eq!(direct.row_ids, expected, "{kind} {limit:?} k={k}");
                assert_eq!(actual.row_ids, direct.row_ids, "{kind} {limit:?} k={k}");
                assert_eq!(actual.scores, direct.scores);
            }
        }
    }
}

#[tokio::test]
async fn prepared_filter_from_different_table_is_rejected() {
    let prepared = PreparedVectorSearchFilter {
        table: vector_test_table_at("memory:/prepared_filter_source"),
        include_row_ids: Arc::new(RoaringTreemap::from_iter([1])),
    };
    let target = vector_test_table_at("memory:/prepared_filter_target");

    let error = target
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0]])
        .with_limit(1)
        .with_prepared_filter(prepared)
        .execute()
        .await
        .expect_err("a prepared filter must not retarget the builder to another table");

    assert!(
        error.to_string().contains("different table"),
        "unexpected error: {error}"
    );
}

#[tokio::test]
async fn de_scalar_filter_applies_to_unindexed_raw_fallback() {
    let table = de_vector_table().await;
    let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut vector_builder =
        ListBuilder::new(Float32Builder::new()).with_field(element_field.clone());
    vector_builder.values().append_value(1.0);
    vector_builder.values().append_value(0.0);
    vector_builder.append(true);
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("embedding", ArrowDataType::List(element_field), true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![4])) as ArrayRef,
            Arc::new(vector_builder.finish()) as ArrayRef,
        ],
    )
    .unwrap();
    let mut writer = TableWrite::new(&table, "test-user".to_string()).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    TableCommit::new(table.clone(), "test-user".to_string())
        .commit(messages)
        .await
        .unwrap();

    let table = table.copy_with_options(HashMap::from([
        ("vector-index.search-mode".to_string(), "full".to_string()),
        ("scalar-index.search-mode".to_string(), "full".to_string()),
    ]));
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(1)
        .with_filter(id_gt_filter(&table, 3))
        .execute()
        .await
        .unwrap();

    assert_eq!(result.row_ids().unwrap().row_ids, vec![3]);
}

#[tokio::test]
async fn unevaluable_scalar_filter_preserves_ann_hits_in_every_mode() {
    let table = de_vector_table().await;
    for mode in ["fast", "full", "detail"] {
        let table = table.copy_with_options(HashMap::from([(
            "vector-index.search-mode".to_string(),
            mode.to_string(),
        )]));
        let filter = id_gt_filter(&table, 0);
        let mut plan = DeVectorScan::new(&table, Some(&filter), None, None)
            .plan()
            .await
            .unwrap();
        // Keep the committed IVF shards but remove the scalar index from this
        // plan. With nprobe=1 the ANN may legitimately return fewer than K;
        // post-filtering an all-matching predicate must preserve those hits.
        plan.index_entries
            .retain(|entry| entry.index_file.index_type == "ivf-flat");
        let read = DeVectorRead::new(
            "embedding",
            &[&[1.0, 0.0], &[0.0, 1.0]],
            3,
            &HashMap::from([("ivf.nprobe".to_string(), "1".to_string())]),
        )
        .unwrap();
        let mut unfiltered = plan.clone();
        unfiltered.filter = None;
        let expected = read.read(unfiltered).await.unwrap();
        let results = read.read(plan).await.unwrap();
        for (result, expected) in results.into_iter().zip(expected) {
            let mut ids = result.row_ids().unwrap().row_ids.clone();
            ids.sort_unstable();
            let mut expected = expected.row_ids().unwrap().row_ids.clone();
            expected.sort_unstable();
            assert_eq!(ids, expected, "{mode}");
        }
    }
}

/// Two physical data files, one vector shard, and no scalar index. Keeping the
/// files separate lets a missing unrelated file expose accidental full scans.
async fn post_filter_table(shard_size: usize) -> (Table, Vec<String>) {
    let table =
        vector_test_table_at("memory:/post_vector_filter").copy_with_options(HashMap::from([
            ("row-tracking.enabled".into(), "true".into()),
            ("data-evolution.enabled".into(), "true".into()),
            (
                "global-index.row-count-per-shard".into(),
                shard_size.to_string(),
            ),
            ("ivf-flat.dimension".into(), "2".into()),
            ("ivf-flat.nlist".into(), "1".into()),
            ("ivf-flat.metric".into(), "l2".into()),
        ]));
    let mut tail_files = Vec::new();
    for start in [0, 64] {
        let field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
        let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(field.clone());
        for id in start..start + 64 {
            vectors.values().append_value(id as f32);
            vectors.values().append_value(0.0);
            vectors.append(true);
        }
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("embedding", ArrowDataType::List(field), true),
            ])),
            vec![
                Arc::new(Int32Array::from_iter_values(start..start + 64)),
                Arc::new(vectors.finish()),
            ],
        )
        .unwrap();
        let mut writer = TableWrite::new(&table, "test".into()).unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        if start == 64 {
            tail_files.extend(
                messages
                    .iter()
                    .flat_map(|m| &m.new_files)
                    .map(|file| file.data_file_path(&format!("{}/bucket-0", table.location()))),
            );
        }
        TableCommit::new(table.clone(), "test".into())
            .commit(messages)
            .await
            .unwrap();
    }
    table
        .new_global_index_build_builder()
        .with_index_type("ivf-flat")
        .with_index_column("embedding")
        .execute()
        .await
        .unwrap();
    assert!(!tail_files.is_empty());
    (table, tail_files)
}

#[tokio::test]
async fn post_filter_does_not_scan_unrelated_scalar_data() {
    let (table, tail_files) = post_filter_table(128).await;
    for path in tail_files {
        table.file_io().delete_file(&path).await.unwrap();
    }
    let filter = crate::spec::PredicateBuilder::new(table.schema().fields())
        .less_than("id", crate::spec::Datum::Int(100))
        .unwrap();
    for mode in ["fast", "full", "detail"] {
        let table = table.copy_with_options(HashMap::from([
            ("vector-index.search-mode".into(), mode.into()),
            ("scalar-index.search-mode".into(), "full".into()),
        ]));
        let result = table
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![0.0, 0.0])
            .with_limit(2)
            .with_filter(filter.clone())
            .execute()
            .await
            .unwrap();
        assert_eq!(result.row_ids().unwrap().row_ids, vec![0, 1], "{mode}");
    }
    // The old central pre-filter would have to open the missing second file.
    assert!(table
        .try_prepare_indexed_vector_search_filter(filter.clone())
        .await
        .unwrap()
        .is_none());
    assert!(table.prepare_vector_search_filter(filter).await.is_err());
}

#[tokio::test]
async fn indexed_filter_preparation_uses_only_complete_exact_index_answers() {
    let (table, tail_files) = post_filter_table(128).await;
    table
        .new_global_index_build_builder()
        .with_index_type("btree")
        .with_index_column("id")
        .execute()
        .await
        .unwrap();
    for path in tail_files {
        table.file_io().delete_file(&path).await.unwrap();
    }
    // A full scalar-data read would fail on the missing tail file.
    let filter = id_gt_filter(&table, 90);
    let prepared = table
        .try_prepare_indexed_vector_search_filter(filter.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        prepared.include_row_ids().iter().collect::<Vec<_>>(),
        (91..128).collect::<Vec<_>>()
    );
    let predicates = crate::spec::PredicateBuilder::new(table.schema().fields());
    let partial = Predicate::and(vec![
        filter.clone(),
        predicates.is_not_null("embedding").unwrap(),
    ]);
    assert!(table
        .try_prepare_indexed_vector_search_filter(partial)
        .await
        .unwrap()
        .is_none());
    let table = table.copy_with_options(HashMap::from([(
        "btree-index.fallback-scan-max-size".into(),
        "0".into(),
    )]));
    assert!(table
        .try_prepare_indexed_vector_search_filter(filter)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn post_filter_returns_short_results_without_retry_or_raw_scoring() {
    let (table, _) = post_filter_table(128).await;
    for mode in ["fast", "full", "detail"] {
        for factor in ["2", "64"] {
            let table = table.copy_with_options(HashMap::from([
                ("vector-index.search-mode".into(), mode.into()),
                ("scalar-index.search-mode".into(), "full".into()),
            ]));
            let results = table
                .new_batch_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vectors(vec![vec![0.0, 0.0], vec![127.0, 0.0]])
                .with_limit(2)
                .with_filter(id_gt_filter(&table, 90))
                .with_options(HashMap::from([(
                    "vector-index.post-filter.candidates-factor".into(),
                    factor.into(),
                )]))
                .execute()
                .await
                .unwrap();
            assert_eq!(
                results[0].row_ids().unwrap().row_ids,
                if factor == "2" { vec![] } else { vec![91, 92] },
                "{mode} {factor}"
            );
            assert_eq!(
                results[1].row_ids().unwrap().row_ids,
                vec![127, 126],
                "{mode} {factor}"
            );
        }
    }
}

#[tokio::test]
async fn post_filter_with_an_unindexed_or_arm_avoids_duplicate_raw_scan() {
    let (table, tail_files) = post_filter_table(128).await;
    table
        .new_global_index_build_builder()
        .with_index_type("btree")
        .with_index_column("id")
        .execute()
        .await
        .unwrap();
    for path in tail_files {
        table.file_io().delete_file(&path).await.unwrap();
    }
    let predicates = crate::spec::PredicateBuilder::new(table.schema().fields());
    let filter = crate::spec::Predicate::or(vec![
        predicates
            .less_than("id", crate::spec::Datum::Int(0))
            .unwrap(),
        predicates.is_not_null("embedding").unwrap(),
    ]);
    for scalar_mode in ["full", "detail"] {
        let table = table.copy_with_options(HashMap::from([(
            "scalar-index.search-mode".into(),
            scalar_mode.into(),
        )]));
        let mut builder = table.new_vector_search_builder();
        builder
            .with_vector_column("embedding")
            .with_query_vector(vec![0.0, 0.0])
            .with_limit(2)
            .with_filter(filter.clone());
        let plan = builder.new_scan().unwrap().plan().await.unwrap();
        let wire = serde_json::to_value(&plan).unwrap();
        assert!(
            !plan
                .splits()
                .iter()
                .any(|split| matches!(split, crate::table::SearchScanSplit::Raw { .. })),
            "an unevaluable OR must not create scalar-gap Raw sources"
        );
        let plan = serde_json::from_value(wire).unwrap();
        let result = builder.new_read().unwrap().read(plan).await.unwrap();
        assert_eq!(result.row_ids().unwrap().row_ids, vec![0, 1]);
    }
}

#[tokio::test]
async fn post_filter_large_batch_reuses_the_reader_across_candidate_chunks() {
    let (table, _) = post_filter_table(128).await;
    let queries = (0..8193)
        .map(|i| vec![if i % 2 == 0 { 0.0 } else { 127.0 }, 0.0])
        .collect();
    // C=128 puts 8192 queries in the first candidate chunk and one in the
    // second. Reopening the stream instead of retaining the reader is an error.
    let results = table
        .new_batch_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vectors(queries)
        .with_limit(1)
        .with_filter(id_gt_filter(&table, 90))
        .with_options(HashMap::from([(
            "vector-index.post-filter.candidates-factor".into(),
            "128".into(),
        )]))
        .execute()
        .await
        .unwrap();
    assert_eq!(results.len(), 8193);
    for (i, result) in results.into_iter().enumerate() {
        assert_eq!(
            result.row_ids().unwrap().row_ids,
            vec![if i % 2 == 0 { 91 } else { 127 }]
        );
    }
}

#[tokio::test]
async fn post_filter_preserves_shard_offsets_and_input_allow_lists() {
    let (table, _) = post_filter_table(64).await;
    let filter = id_gt_filter(&table, 105);
    let include = Arc::new(RoaringTreemap::from_iter(99..=110));
    for factor in ["2", "32"] {
        let plan = DeVectorScan::new(&table, Some(&filter), Some(&include), None)
            .plan()
            .await
            .unwrap();
        assert!(plan.index_entries.iter().any(|entry| entry
            .index_file
            .global_index_meta
            .as_ref()
            .is_some_and(|meta| meta.row_range_start == 64)));
        let reader = DeVectorRead::new(
            "embedding",
            &[&[0.0, 0.0], &[127.0, 0.0]],
            2,
            &HashMap::from([(
                "vector-index.post-filter.candidates-factor".into(),
                factor.into(),
            )]),
        )
        .unwrap();
        let results = reader.read(plan).await.unwrap();
        assert_eq!(
            results[0].row_ids().unwrap().row_ids,
            if factor == "2" {
                vec![]
            } else {
                vec![106, 107]
            },
            "{factor}"
        );
        assert_eq!(
            results[1].row_ids().unwrap().row_ids,
            vec![110, 109],
            "{factor}"
        );
    }
}

#[tokio::test]
async fn exact_and_partial_scalar_indexes_obey_refinement_switch() {
    let table = de_vector_table().await;
    let predicate = crate::spec::PredicateBuilder::new(table.schema().fields());
    let exact = id_gt_filter(&table, 1);
    let partial = Predicate::and(vec![
        exact.clone(),
        predicate.is_not_null("embedding").unwrap(),
    ]);
    let contradiction = Predicate::and(vec![exact.clone(), Predicate::negate(exact.clone())]);
    for mode in ["fast", "full", "detail"] {
        for refine in [false, true] {
            let table = table.copy_with_options(HashMap::from([
                ("vector-index.search-mode".to_string(), mode.to_string()),
                (
                    "global-index.filter.refine-from-data".to_string(),
                    refine.to_string(),
                ),
            ]));
            for (filter, expected) in [
                (&exact, 2),
                (&partial, if refine { 2 } else { 0 }),
                (&contradiction, 0),
            ] {
                let results = table
                    .new_batch_vector_search_builder()
                    .with_vector_column("embedding")
                    .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
                    .with_limit(3)
                    .with_options(HashMap::from([("ivf.nprobe".to_string(), "2".to_string())]))
                    .with_filter(filter.clone())
                    .execute()
                    .await
                    .unwrap();
                assert_eq!(results.len(), 2);
                for result in results {
                    assert_eq!(
                        result.row_ids().unwrap().len(),
                        expected,
                        "{mode}, refine={refine}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn scalar_filter_ignores_composite_index_definitions() {
    let table = de_vector_table().await.copy_with_options(HashMap::from([
        ("vector-index.search-mode".to_string(), "fast".to_string()),
        (
            "global-index.filter.refine-from-data".to_string(),
            "false".to_string(),
        ),
    ]));
    let filter = id_gt_filter(&table, 0);
    let mut plan = DeVectorScan::new(&table, Some(&filter), None, None)
        .plan()
        .await
        .unwrap();
    let embedding_id =
        crate::table::find_field_id_by_name(table.schema().fields(), "embedding").unwrap();
    for entry in &mut plan.index_entries {
        if entry.index_file.index_type == "btree" {
            // A multi-field definition cannot supply Java's per-column scalar
            // coverage, regardless of whether its leading field is indexed.
            entry
                .index_file
                .global_index_meta
                .as_mut()
                .unwrap()
                .extra_field_ids = Some(vec![embedding_id]);
        }
    }
    let results = DeVectorRead::new("embedding", &[&[1.0, 0.0]], 3, &HashMap::new())
        .unwrap()
        .read(plan)
        .await
        .unwrap();
    assert_eq!(results[0].row_ids().unwrap().len(), 3);
}

#[tokio::test]
async fn scalar_coverage_gaps_follow_scalar_and_vector_modes() {
    for vector_covers_tail in [false, true] {
        let table = de_vector_table().await;
        let element = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
        let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(element.clone());
        vectors.values().append_slice(&[3.0, 3.0]);
        vectors.append(true);
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("embedding", ArrowDataType::List(element), true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![4])) as ArrayRef,
                Arc::new(vectors.finish()) as ArrayRef,
            ],
        )
        .unwrap();
        let mut writer = TableWrite::new(&table, "coverage-test".to_string()).unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        TableCommit::new(table.clone(), "coverage-test".to_string())
            .commit(writer.prepare_commit().await.unwrap())
            .await
            .unwrap();
        if vector_covers_tail {
            table
                .new_global_index_build_builder()
                .with_index_type(crate::vindex::IVF_FLAT_IDENTIFIER)
                .with_index_column("embedding")
                .with_options(HashMap::from([(
                    "ivf-flat.nlist".to_string(),
                    "1".to_string(),
                )]))
                .execute()
                .await
                .unwrap();
        }
        let predicate = crate::spec::PredicateBuilder::new(table.schema().fields());
        // No covered row matches these predicates. Empty scalar results must
        // still recover the tail, including an AND with an unsupported arm.
        let exact = id_gt_filter(&table, 3);
        assert!(table
            .try_prepare_indexed_vector_search_filter(exact.clone())
            .await
            .unwrap()
            .is_none());
        if vector_covers_tail {
            for (legacy, prefilter, expected) in [
                (None, None, vec![]),
                (Some("full"), Some("fast"), vec![]),
                (Some("fast"), Some("full"), vec![3]),
            ] {
                let options = [
                    ("scalar-index.search-mode", legacy),
                    ("scalar-index.prefilter.search-mode", prefilter),
                ]
                .into_iter()
                .filter_map(|(key, value)| value.map(|value| (key.into(), value.into())))
                .collect();
                let table = table.copy_with_options(options);
                let prepared = table
                    .prepare_vector_search_filter(exact.clone())
                    .await
                    .unwrap();
                let results = table
                    .new_batch_vector_search_builder()
                    .with_vector_column("embedding")
                    .with_query_vectors(vec![vec![0.0, 0.0]])
                    .with_limit(10)
                    .with_prepared_filter(prepared)
                    .execute()
                    .await
                    .unwrap();
                assert_eq!(results[0].row_ids().unwrap().row_ids, expected);
            }
        }
        let filters = [
            exact.clone(),
            Predicate::and(vec![
                exact.clone(),
                predicate.is_not_null("embedding").unwrap(),
            ]),
            Predicate::or(vec![exact, predicate.is_null("embedding").unwrap()]),
        ];
        for (filter_index, filter) in filters.into_iter().enumerate() {
            for scalar_mode in ["fast", "full", "detail"] {
                for vector_mode in ["fast", "full", "detail"] {
                    for builder_options in [false, true] {
                        let modes = HashMap::from([
                            (
                                "vector-index.search-mode".to_string(),
                                vector_mode.to_string(),
                            ),
                            (
                                if builder_options {
                                    "scalar-index.prefilter.search-mode"
                                } else {
                                    "scalar-index.search-mode"
                                }
                                .to_string(),
                                scalar_mode.to_string(),
                            ),
                        ]);
                        let mut table_options = if builder_options {
                            HashMap::from([
                                ("vector-index.search-mode".to_string(), "fast".to_string()),
                                ("scalar-index.search-mode".to_string(), "fast".to_string()),
                            ])
                        } else {
                            modes.clone()
                        };
                        table_options.insert(
                            "global-index.filter.refine-from-data".to_string(),
                            "false".to_string(),
                        );
                        let table = table.copy_with_options(table_options);
                        let mut builder = table.new_batch_vector_search_builder();
                        builder
                            .with_vector_column("embedding")
                            .with_query_vectors(vec![vec![0.0, 0.0], vec![1.0, 0.0]])
                            .with_limit(10)
                            .with_filter(filter.clone());
                        if builder_options {
                            builder.with_options(modes);
                        }
                        let post_filter = filter_index == 2;
                        let expected = if (vector_covers_tail
                            && (post_filter || scalar_mode != "fast"))
                            || (!vector_covers_tail && vector_mode != "fast")
                        {
                            vec![3]
                        } else {
                            vec![]
                        };
                        let plan = builder.new_scan().unwrap().plan().await.unwrap();
                        let raw_ranges: Vec<_> = plan
                            .splits()
                            .iter()
                            .filter_map(|split| {
                                if let crate::table::SearchScanSplit::Raw { row_ranges, .. } = split
                                {
                                    Some(row_ranges.as_slice())
                                } else {
                                    None
                                }
                            })
                            .flatten()
                            .cloned()
                            .collect();
                        let expect_raw = (!vector_covers_tail && vector_mode != "fast")
                            || (vector_covers_tail && !post_filter && scalar_mode != "fast");
                        assert_eq!(raw_ranges, if expect_raw { vec![RowRange::new(3, 3)] } else { vec![] },
                        "scalar={scalar_mode}, vector={vector_mode}, vector_covers_tail={vector_covers_tail}, filter={filter_index}, builder_options={builder_options}");
                        let results = builder.new_read().unwrap().read(plan).await.unwrap();
                        assert_eq!(results.len(), 2);
                        for result in results {
                            assert_eq!(result.row_ids().unwrap().row_ids, expected,
                            "scalar={scalar_mode}, vector={vector_mode}, vector_covers_tail={vector_covers_tail}, filter={filter_index}, builder_options={builder_options}");
                        }
                    }
                }
            }
        }
        if vector_covers_tail {
            // Metadata alone reports a partial BTree. This range lookup is
            // declined by its scan budget, so it must use post-filtering.
            for scalar_mode in ["full", "detail"] {
                let table = table.copy_with_options(HashMap::from([
                    ("scalar-index.search-mode".into(), scalar_mode.into()),
                    ("btree-index.fallback-scan-max-size".into(), "0".into()),
                    (
                        "vector-index.post-filter.candidates-factor".into(),
                        "1".into(),
                    ),
                ]));
                let mut builder = table.new_vector_search_builder();
                builder
                    .with_vector_column("embedding")
                    .with_query_vector(vec![1.0, -2.0])
                    .with_limit(1)
                    .with_filter(id_gt_filter(&table, 1));
                let plan = builder.new_scan().unwrap().plan().await.unwrap();
                assert!(!plan
                    .splits()
                    .iter()
                    .any(|split| matches!(split, crate::table::SearchScanSplit::Raw { .. })));
                let result = builder.new_read().unwrap().read(plan).await.unwrap();
                assert!(result.row_ids().unwrap().row_ids.iter().all(|id| *id > 0));
            }
        }
    }
}

#[tokio::test]
async fn source_plan_round_trip_allows_reader_queries_limits_and_filters() {
    let table = de_vector_table().await;
    let mut builder = table.new_vector_search_builder();
    builder.with_vector_column("embedding");
    let exported = builder.new_scan().unwrap().plan().await.unwrap();
    let constructed =
        crate::table::VectorScanPlan::new(exported.snapshot().cloned(), exported.splits().to_vec())
            .unwrap();
    let wire = serde_json::to_vec(&constructed).unwrap();
    let restored: crate::table::VectorScanPlan = serde_json::from_slice(&wire).unwrap();
    assert_eq!(restored.snapshot(), exported.snapshot());
    assert_eq!(
        serde_json::to_value(restored.splits()).unwrap(),
        serde_json::to_value(exported.splits()).unwrap()
    );

    for query in [vec![1.0, 0.0], vec![0.0, 1.0]] {
        let mut filtered = table.new_vector_search_builder();
        filtered
            .with_vector_column("embedding")
            .with_query_vector(query)
            .with_limit(1)
            .with_filter(id_gt_filter(&table, 1))
            .with_options(HashMap::from([("ivf.nprobe".into(), "2".into())]));
        let expected = filtered.execute().await.unwrap();
        let actual = filtered
            .new_read()
            .unwrap()
            .read(restored.clone())
            .await
            .unwrap();
        assert_eq!(
            actual.row_ids().unwrap().row_ids,
            expected.row_ids().unwrap().row_ids
        );
        assert_eq!(
            actual.row_ids().unwrap().scores,
            expected.row_ids().unwrap().scores
        );
    }
}

#[tokio::test]
async fn explicit_raw_sources_and_empty_sources_never_discover_other_work() {
    let table = de_vector_table().await;
    let snapshot = table.resolve_read_snapshot().await.unwrap().unwrap();
    let source = crate::table::SearchScanSplit::Raw {
        row_ranges: vec![crate::table::RowRange::new(1, 1)],
        scalar_index_files: vec![],
        index_type: Some("ivf-flat".into()),
    };
    let plan = crate::table::VectorScanPlan::new(Some(snapshot.clone()), vec![source]).unwrap();
    // The reader's default FAST mode must not reinterpret an explicit raw source
    // as absent, nor add the index shards present in the snapshot manifest.
    let mut builder = table.new_batch_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
        .with_limit(3);
    let reader = builder.new_read().unwrap();
    for result in reader.read(plan).await.unwrap() {
        assert_eq!(result.row_ids().unwrap().row_ids, vec![1]);
        assert_eq!(result.snapshot_id(), Some(snapshot.id()));
    }
    for snapshot in [Some(snapshot), None] {
        let expected_id = snapshot.as_ref().map(crate::spec::Snapshot::id);
        let plan = crate::table::VectorScanPlan::new(snapshot, vec![]).unwrap();
        let results = reader.read(plan).await.unwrap();
        assert_eq!(results.len(), 2);
        for result in results {
            assert!(result.is_empty());
            assert_eq!(result.snapshot_id(), expected_id);
        }
    }
}

#[tokio::test]
async fn transported_vector_sources_pin_snapshot_and_keep_bound_read_schema() {
    let table = de_vector_table().await;
    // The fixture bypasses a catalog and holds schema zero only in memory.
    // A renamed reader must be able to load the historical data-file schema.
    table
        .file_io()
        .new_output(&table.schema_manager().schema_path(table.schema().id()))
        .unwrap()
        .write(serde_json::to_vec(table.schema()).unwrap().into())
        .await
        .unwrap();
    let mut old_builder = table.new_vector_search_builder();
    old_builder.with_vector_column("embedding");
    let plan = old_builder.new_scan().unwrap().plan().await.unwrap();
    let schema = table
        .schema()
        .apply_changes(vec![crate::spec::SchemaChange::rename_column(
            "embedding".into(),
            "renamed_vector".into(),
        )])
        .unwrap();
    let renamed = table
        .copy_with_resolved_schema(schema, table.branch())
        .unwrap();
    let mut builder = renamed.new_vector_search_builder();
    builder
        .with_vector_column("renamed_vector")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(3)
        .with_options(HashMap::from([
            ("refine_factor".into(), "2".into()),
            ("ivf.nprobe".into(), "2".into()),
        ]));
    let renamed_plan = builder.new_scan().unwrap().plan().await.unwrap();
    assert_eq!(renamed_plan.snapshot_id(), plan.snapshot_id());
    let captured_id = plan.snapshot_id().unwrap();
    let wire = serde_json::to_vec(&plan).unwrap();
    // Snapshot JSON is unnecessary after capture, including on another process.
    let manager = table.snapshot_manager();
    for id in manager.list_all_ids().await.unwrap() {
        table
            .file_io()
            .delete_file(&manager.snapshot_path(id))
            .await
            .unwrap();
    }
    let plan: crate::table::VectorScanPlan = serde_json::from_slice(&wire).unwrap();
    let result = builder.new_read().unwrap().read(plan).await.unwrap();
    assert_eq!(result.snapshot_id(), Some(captured_id));
    assert_eq!(result.row_ids().unwrap().row_ids.len(), 3);
    let batches: Vec<RecordBatch> = result
        .new_read_builder()
        .read()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(batches
        .iter()
        .all(|batch| batch.column_by_name("renamed_vector").is_some()
            && batch.column_by_name("embedding").is_none()));
}

#[test]
fn transported_vector_plan_rejects_missing_snapshot_and_invalid_ranges() {
    let raw = crate::table::SearchScanSplit::Raw {
        row_ranges: vec![crate::table::RowRange::new(0, 0)],
        scalar_index_files: vec![],
        index_type: None,
    };
    assert!(crate::table::VectorScanPlan::new(None, vec![raw.clone()]).is_err());
    let wire =
        serde_json::json!({"snapshot": null, "splits": [serde_json::to_value(raw).unwrap()]});
    assert!(serde_json::from_value::<crate::table::VectorScanPlan>(wire).is_err());
}

#[tokio::test]
async fn transported_vector_sources_apply_snapshot_deletion_vectors() {
    let table = de_vector_table().await.copy_with_options(HashMap::from([(
        "deletion-vectors.enabled".into(),
        "true".into(),
    )]));
    let write = table.new_write_builder();
    let delete = write.new_update().unwrap();
    write
        .new_commit()
        .commit(delete.delete_by_row_id(vec![0]).await.unwrap())
        .await
        .unwrap();
    let mut builder = table.new_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(3)
        .with_options(HashMap::from([("ivf.nprobe".into(), "2".into())]));
    let exported = builder.new_scan().unwrap().plan().await.unwrap();
    let plan = serde_json::from_slice(&serde_json::to_vec(&exported).unwrap()).unwrap();
    let reader = builder.new_read().unwrap();
    let indexed = reader.read(plan).await.unwrap();
    let mut expected = indexed.row_ids().unwrap().row_ids.clone();
    expected.sort_unstable();
    assert_eq!(expected, vec![1, 2]);
    let raw = crate::table::VectorScanPlan::new(
        exported.snapshot().cloned(),
        vec![crate::table::SearchScanSplit::Raw {
            row_ranges: vec![crate::table::RowRange::new(0, 2)],
            scalar_index_files: vec![],
            index_type: Some("ivf-flat".into()),
        }],
    )
    .unwrap();
    let actual = reader.read(raw).await.unwrap();
    let mut actual = actual.row_ids().unwrap().row_ids.clone();
    actual.sort_unstable();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn reader_partition_filter_is_intersected_with_scalar_candidates() {
    use crate::spec::{
        ArrayType, DataType, Datum, FloatType, IntType, PredicateBuilder, Schema, TableSchema,
    };
    let schema = Schema::builder()
        .column("p", DataType::Int(IntType::new()))
        .column("id", DataType::Int(IntType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .partition_keys(["p"])
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("global-index.enabled", "true")
        .option("ivf-flat.dimension", "2")
        .option("ivf-flat.nlist", "1")
        .build()
        .unwrap();
    let table = Table::new(
        crate::io::FileIOBuilder::new("memory").build().unwrap(),
        crate::catalog::Identifier::new("default", "partition_source"),
        "memory:/partition_source".into(),
        TableSchema::new(0, &schema),
        None,
    );
    let element = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(element.clone());
    for vector in [[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]] {
        vectors.values().append_slice(&vector);
        vectors.append(true);
    }
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            ArrowField::new("p", ArrowDataType::Int32, false),
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("embedding", ArrowDataType::List(element), true),
        ])),
        vec![
            Arc::new(Int32Array::from(vec![0, 1, 1])),
            Arc::new(Int32Array::from(vec![3, 2, 3])),
            Arc::new(vectors.finish()),
        ],
    )
    .unwrap();
    let mut writer = TableWrite::new(&table, "partition_source".into()).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    TableCommit::new(table.clone(), "partition_source".into())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
    for (column, kind) in [("embedding", "ivf-flat"), ("id", "btree")] {
        table
            .new_global_index_build_builder()
            .with_index_column(column)
            .with_index_type(kind)
            .execute()
            .await
            .unwrap();
    }
    let mut builder = table.new_vector_search_builder();
    builder.with_vector_column("embedding");
    let exported = builder.new_scan().unwrap().plan().await.unwrap();
    let predicates = PredicateBuilder::new(table.schema().fields());
    builder
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(3)
        .with_filter(crate::spec::Predicate::and(vec![
            predicates.equal("p", Datum::Int(1)).unwrap(),
            predicates.greater_than("id", Datum::Int(1)).unwrap(),
        ]));
    let result = builder.new_read().unwrap().read(exported).await.unwrap();
    let batches: Vec<RecordBatch> = result
        .new_read_builder()
        .read()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut ids = batches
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
        .collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids, vec![2, 3]);
}

#[tokio::test]
async fn prepared_filter_rejects_a_source_plan_from_another_snapshot() {
    let table = de_vector_table().await;
    let prepared = table
        .prepare_vector_search_filter(id_gt_filter(&table, 1))
        .await
        .unwrap();
    let mut builder = table.new_batch_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1.0, 0.0]])
        .with_limit(2)
        .with_prepared_filter(prepared);
    let empty = crate::table::VectorScanPlan::new(None, vec![]).unwrap();
    let error = builder.new_read().unwrap().read(empty).await.err().unwrap();
    assert!(
        error.to_string().contains("same captured snapshot"),
        "{error}"
    );
}

#[tokio::test]
async fn transported_vector_sources_keep_pk_positions_separate_from_global_ids() {
    let table = de_vector_table().await;
    let snapshot = table.resolve_read_snapshot().await.unwrap().unwrap();
    let split = |snapshot_id| crate::table::SearchScanSplit::PrimaryKey {
        data_split: crate::table::DataSplitBuilder::new()
            .with_snapshot(snapshot_id)
            .with_partition(crate::spec::BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("memory:/pk_sources/bucket-0".into())
            .with_data_files(vec![])
            .build()
            .unwrap(),
        payloads: vec![],
        uncovered_data_files: vec![],
        row_ranges_by_file: HashMap::new(),
    };
    assert!(crate::table::VectorScanPlan::new(
        Some(snapshot.clone()),
        vec![split(snapshot.id() + 1)]
    )
    .is_err());
    let plan = crate::table::VectorScanPlan::new(Some(snapshot.clone()), vec![split(0)]).unwrap();
    let plan = serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    let mut builder = table.new_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(1);
    let error = builder.new_read().unwrap().read(plan).await.err().unwrap();
    assert!(
        error.to_string().contains("primary-key physical"),
        "{error}"
    );
    let mixed = crate::table::VectorScanPlan::new(
        Some(snapshot),
        vec![
            split(0),
            crate::table::SearchScanSplit::Raw {
                row_ranges: vec![crate::table::RowRange::new(0, 0)],
                scalar_index_files: vec![],
                index_type: None,
            },
        ],
    );
    assert!(mixed.is_err());
}

/// Writes ids 0..2 with `first_f`, builds a bitmap on `f`, then writes
/// f = [2, 3], builds a BTree on `f` and IVF-flat on `embedding`, and returns
/// the Top-1 ids for `filter` without refinement from data.
async fn top1_after_bitmap_then_btree(
    first_f: Vec<Option<f64>>,
    filter: fn(&crate::spec::PredicateBuilder) -> crate::spec::Predicate,
) -> Vec<i32> {
    use crate::spec::{ArrayType, DataType, DoubleType, FloatType, IntType};
    use arrow_array::types::Float32Type;
    use arrow_array::{Float64Array, ListArray};

    let schema = crate::spec::Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("f", DataType::Double(DoubleType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .options(HashMap::from([
            ("bucket".into(), "-1".into()),
            ("row-tracking.enabled".into(), "true".into()),
            ("data-evolution.enabled".into(), "true".into()),
            ("global-index.enabled".into(), "true".into()),
        ]))
        .build()
        .unwrap();
    let table = Table::new(
        crate::io::FileIOBuilder::new("memory").build().unwrap(),
        crate::catalog::Identifier::new("default", "pruned_bitmap"),
        format!("memory:/pruned-bitmap-{}", uuid::Uuid::new_v4()),
        crate::spec::TableSchema::new(0, &schema),
        None,
    );
    let write = |ids: Vec<i32>, f: Vec<Option<f64>>, embedding: Vec<Vec<f32>>| {
        let table = table.clone();
        async move {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Float64Array::from(f)),
                Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
                    embedding
                        .into_iter()
                        .map(|v| Some(v.into_iter().map(Some).collect::<Vec<_>>())),
                )),
            ];
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, true),
                ArrowField::new("f", ArrowDataType::Float64, true),
                ArrowField::new("embedding", columns[2].data_type().clone(), true),
            ]));
            let mut writer = TableWrite::new(&table, "test".to_string()).unwrap();
            writer
                .write_arrow_batch(&RecordBatch::try_new(arrow_schema, columns).unwrap())
                .await
                .unwrap();
            TableCommit::new(table.clone(), "test".to_string())
                .commit(writer.prepare_commit().await.unwrap())
                .await
                .unwrap();
        }
    };
    write(vec![0, 1], first_f, vec![vec![0.0, 1.0], vec![0.0, 1.0]]).await;
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_type("bitmap").with_index_column("f");
    builder.execute().await.unwrap();
    write(
        vec![2, 3],
        vec![Some(2.0), Some(3.0)],
        vec![vec![1.0, 0.0], vec![0.0, 1.0]],
    )
    .await;
    let legacy = crate::table::global_index_types::legacy_index_writer(&table);
    let mut builder = legacy.new_global_index_build_builder();
    builder.with_index_type("btree").with_index_column("f");
    builder.execute().await.unwrap();
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("ivf-flat")
        .with_index_column("embedding")
        .with_options(HashMap::from([
            ("ivf-flat.dimension".into(), "2".into()),
            ("ivf-flat.nlist".into(), "1".into()),
            ("ivf-flat.distance.metric".into(), "l2".into()),
        ]));
    builder.execute().await.unwrap();

    let table = table.copy_with_options(HashMap::from([(
        "global-index.filter.refine-from-data".to_string(),
        "false".to_string(),
    )]));
    let pb = crate::spec::PredicateBuilder::new(table.schema().fields());
    let batches: Vec<RecordBatch> = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(1)
        .with_filter(filter(&pb))
        .execute()
        .await
        .unwrap()
        .new_read_builder()
        .read()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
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
                .to_vec()
        })
        .collect()
}

/// Writes ids 0/1 with f = [1, 2] once, builds a bitmap and a BTree on `f`
/// over the same rows plus IVF-flat, and returns the Top-1 ids for `f > 1.5`
/// without refinement from data.
async fn top1_with_overlapping_bitmap_and_btree(mode: &str) -> Vec<i32> {
    use crate::spec::{ArrayType, DataType, DoubleType, FloatType, IntType};
    use arrow_array::types::Float32Type;
    use arrow_array::{Float64Array, ListArray};

    let schema = crate::spec::Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("f", DataType::Double(DoubleType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .options(HashMap::from([
            ("bucket".into(), "-1".into()),
            ("row-tracking.enabled".into(), "true".into()),
            ("data-evolution.enabled".into(), "true".into()),
            ("global-index.enabled".into(), "true".into()),
        ]))
        .build()
        .unwrap();
    let table = Table::new(
        crate::io::FileIOBuilder::new("memory").build().unwrap(),
        crate::catalog::Identifier::new("default", "overlapping_bitmap"),
        format!("memory:/overlapping-bitmap-{}", uuid::Uuid::new_v4()),
        crate::spec::TableSchema::new(0, &schema),
        None,
    );
    let write = |ids: Vec<i32>, f: Vec<Option<f64>>, embedding: Vec<Vec<f32>>| {
        let table = table.clone();
        async move {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Float64Array::from(f)),
                Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
                    embedding
                        .into_iter()
                        .map(|v| Some(v.into_iter().map(Some).collect::<Vec<_>>())),
                )),
            ];
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, true),
                ArrowField::new("f", ArrowDataType::Float64, true),
                ArrowField::new("embedding", columns[2].data_type().clone(), true),
            ]));
            let mut writer = TableWrite::new(&table, "test".to_string()).unwrap();
            writer
                .write_arrow_batch(&RecordBatch::try_new(arrow_schema, columns).unwrap())
                .await
                .unwrap();
            TableCommit::new(table.clone(), "test".to_string())
                .commit(writer.prepare_commit().await.unwrap())
                .await
                .unwrap();
        }
    };
    write(
        vec![0, 1],
        vec![Some(1.0), Some(2.0)],
        vec![vec![0.0, 1.0], vec![1.0, 0.0]],
    )
    .await;
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_type("bitmap").with_index_column("f");
    builder.execute().await.unwrap();
    let legacy = crate::table::global_index_types::legacy_index_writer(&table);
    let mut builder = legacy.new_global_index_build_builder();
    builder.with_index_type("btree").with_index_column("f");
    builder.execute().await.unwrap();
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("ivf-flat")
        .with_index_column("embedding")
        .with_options(HashMap::from([
            ("ivf-flat.dimension".into(), "2".into()),
            ("ivf-flat.nlist".into(), "1".into()),
            ("ivf-flat.distance.metric".into(), "l2".into()),
        ]));
    builder.execute().await.unwrap();

    let table = table.copy_with_options(HashMap::from([
        (
            "global-index.filter.refine-from-data".to_string(),
            "false".to_string(),
        ),
        ("scalar-index.search-mode".to_string(), mode.to_string()),
        ("vector-index.search-mode".to_string(), mode.to_string()),
    ]));
    let pb = crate::spec::PredicateBuilder::new(table.schema().fields());
    let batches: Vec<RecordBatch> = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1.0, 0.0])
        .with_limit(1)
        .with_filter(
            pb.greater_than("f", crate::spec::Datum::Double(1.5))
                .unwrap(),
        )
        .execute()
        .await
        .unwrap()
        .new_read_builder()
        .read()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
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
                .to_vec()
        })
        .collect()
}

#[tokio::test]
async fn overlapping_bitmap_keeps_btree_hits_without_refinement() {
    // Bitmap and BTree both cover rows 0/1. For `f > 1.5` the bitmap returns
    // both rows as candidates while the BTree proves row 1, which must stay.
    for mode in ["fast", "full", "detail"] {
        assert_eq!(
            top1_with_overlapping_bitmap_and_btree(mode).await,
            vec![1],
            "{mode}"
        );
    }
}

#[tokio::test]
async fn bitmap_candidates_keep_exact_btree_hits_without_refinement() {
    // Bitmap rows 0/1 are only candidates for `f > 1.5`, BTree row 2 is an
    // exact hit. Without refinement the candidates drop out, row 2 stays.
    let ids = top1_after_bitmap_then_btree(vec![Some(0.0), Some(1.0)], |pb| {
        pb.greater_than("f", crate::spec::Datum::Double(1.5))
            .unwrap()
    })
    .await;
    assert_eq!(ids, vec![2]);
}

#[tokio::test]
async fn or_keeps_exact_hit_when_another_arm_returns_candidates() {
    // `f < 0` makes bitmap rows 0/1 candidates and `f = 1` proves row 1. The
    // proven row must stay without refinement, in either arm order.
    let ids = top1_after_bitmap_then_btree(vec![Some(0.0), Some(1.0)], |pb| {
        crate::spec::Predicate::or(vec![
            pb.less_than("f", crate::spec::Datum::Double(0.0)).unwrap(),
            pb.equal("f", crate::spec::Datum::Double(1.0)).unwrap(),
        ])
    })
    .await;
    assert_eq!(ids, vec![1]);
    let ids = top1_after_bitmap_then_btree(vec![Some(0.0), Some(1.0)], |pb| {
        crate::spec::Predicate::or(vec![
            pb.equal("f", crate::spec::Datum::Double(1.0)).unwrap(),
            pb.less_than("f", crate::spec::Datum::Double(0.0)).unwrap(),
        ])
    })
    .await;
    assert_eq!(ids, vec![1]);
}

#[tokio::test]
async fn pruned_null_bitmap_keeps_btree_answer_exact() {
    // The bitmap shard covers only NULL rows, so `f > 1.5` prunes it and the
    // BTree answer stays exact even without refinement.
    let ids = top1_after_bitmap_then_btree(vec![None, None], |pb| {
        pb.greater_than("f", crate::spec::Datum::Double(1.5))
            .unwrap()
    })
    .await;
    assert_eq!(ids, vec![2]);
}

#[tokio::test]
async fn bitmap_outside_vector_index_keeps_btree_answer_exact() {
    // Partition id=0 has BTree(f) and IVF; partition id=1 has only a bitmap on
    // f. The bitmap's candidate row 1 is outside the rows the vector index
    // ranks, so it must not turn the exact BTree hit on row 0 into a candidate.
    use crate::spec::{ArrayType, DataType, DoubleType, FloatType, IntType};
    use arrow_array::types::Float32Type;
    use arrow_array::{Float64Array, ListArray};

    let schema = crate::spec::Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("f", DataType::Double(DoubleType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .partition_keys(["id"])
        .options(HashMap::from([
            ("bucket".into(), "-1".into()),
            ("row-tracking.enabled".into(), "true".into()),
            ("data-evolution.enabled".into(), "true".into()),
            ("global-index.enabled".into(), "true".into()),
        ]))
        .build()
        .unwrap();
    let table = Table::new(
        crate::io::FileIOBuilder::new("memory").build().unwrap(),
        crate::catalog::Identifier::new("default", "bitmap_outside_vector"),
        format!("memory:/bitmap-outside-vector-{}", uuid::Uuid::new_v4()),
        crate::spec::TableSchema::new(0, &schema),
        None,
    );
    let write = |id: i32, f: f64| {
        let table = table.clone();
        async move {
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int32Array::from(vec![id])),
                Arc::new(Float64Array::from(vec![f])),
                Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
                    Some(vec![Some(1.0f32), Some(0.0)]),
                ])),
            ];
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, true),
                ArrowField::new("f", ArrowDataType::Float64, true),
                ArrowField::new("embedding", columns[2].data_type().clone(), true),
            ]));
            let mut writer = TableWrite::new(&table, "test".to_string()).unwrap();
            writer
                .write_arrow_batch(&RecordBatch::try_new(arrow_schema, columns).unwrap())
                .await
                .unwrap();
            TableCommit::new(table.clone(), "test".to_string())
                .commit(writer.prepare_commit().await.unwrap())
                .await
                .unwrap();
        }
    };
    write(0, 2.0).await;
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_type("btree").with_index_column("f");
    builder.execute().await.unwrap();
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("ivf-flat")
        .with_index_column("embedding")
        .with_options(HashMap::from([
            ("ivf-flat.dimension".into(), "2".into()),
            ("ivf-flat.nlist".into(), "1".into()),
            ("ivf-flat.distance.metric".into(), "l2".into()),
        ]));
    builder.execute().await.unwrap();
    write(1, 0.0).await;
    let pb = crate::spec::PredicateBuilder::new(table.schema().fields());
    let legacy = crate::table::global_index_types::legacy_index_writer(&table);
    let mut builder = legacy.new_global_index_build_builder();
    builder
        .with_index_type("bitmap")
        .with_index_column("f")
        .with_partition_filter(pb.equal("id", crate::spec::Datum::Int(1)).unwrap())
        .unwrap();
    builder.execute().await.unwrap();

    for mode in ["fast", "full", "detail"] {
        for refine in [false, true] {
            let table = table.copy_with_options(HashMap::from([
                ("vector-index.search-mode".to_string(), mode.to_string()),
                (
                    "global-index.filter.refine-from-data".to_string(),
                    refine.to_string(),
                ),
            ]));
            let batches: Vec<RecordBatch> = table
                .new_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vector(vec![1.0, 0.0])
                .with_limit(1)
                .with_filter(
                    pb.greater_than("f", crate::spec::Datum::Double(1.5))
                        .unwrap(),
                )
                .execute()
                .await
                .unwrap()
                .new_read_builder()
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
                        .column_by_name("id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(ids, vec![0], "{mode}, refine={refine}");
        }
    }
}

#[tokio::test]
async fn bitmap_with_empty_posting_keeps_btree_answer_exact() {
    // The bitmap shard holds f = [1, 3], so its metadata cannot prune `f = 2`,
    // but its posting for 2 is empty. Only the BTree answers, exactly.
    let ids = top1_after_bitmap_then_btree(vec![Some(1.0), Some(3.0)], |pb| {
        crate::spec::Predicate::and(vec![
            pb.greater_than("f", crate::spec::Datum::Double(1.5))
                .unwrap(),
            pb.equal("f", crate::spec::Datum::Double(2.0)).unwrap(),
        ])
    })
    .await;
    assert_eq!(ids, vec![2]);
}

#[tokio::test]
async fn bitmap_pruned_by_another_conjunct_keeps_btree_answer_exact() {
    // The bitmap shard holds f = [0, 1]. `f = 2` prunes it by metadata, so
    // only the BTree answers `f > 1.5 AND f = 2`, and it does so exactly.
    let ids = top1_after_bitmap_then_btree(vec![Some(0.0), Some(1.0)], |pb| {
        crate::spec::Predicate::and(vec![
            pb.greater_than("f", crate::spec::Datum::Double(1.5))
                .unwrap(),
            pb.equal("f", crate::spec::Datum::Double(2.0)).unwrap(),
        ])
    })
    .await;
    assert_eq!(ids, vec![2]);
}

#[tokio::test]
async fn floating_bitmap_candidates_are_refined_before_top_k() {
    // A bitmap index answers `!=` and range filters on FLOAT/DOUBLE with all
    // non-null rows. Row 0 is closest to [1, 0] but fails every filter, so
    // ranking those candidates unrefined would return it. A BTree answers the
    // same filters exactly, so its candidates need no refinement.
    use crate::spec::{ArrayType, DataType, Datum, DoubleType, FloatType, IntType};
    use arrow_array::types::Float32Type;
    use arrow_array::{Float64Array, ListArray};

    for (index_type, refine_from_data) in
        [("bitmap", None), ("btree", None), ("btree", Some("false"))]
    {
        let schema = crate::spec::Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("f", DataType::Double(DoubleType::new()))
            .column(
                "embedding",
                DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
            )
            .options(HashMap::from([
                ("bucket".into(), "-1".into()),
                ("row-tracking.enabled".into(), "true".into()),
                ("data-evolution.enabled".into(), "true".into()),
                ("global-index.enabled".into(), "true".into()),
            ]))
            .build()
            .unwrap();
        let table = Table::new(
            crate::io::FileIOBuilder::new("memory").build().unwrap(),
            crate::catalog::Identifier::new("default", "float_bitmap"),
            format!("memory:/float-bitmap-{}", uuid::Uuid::new_v4()),
            crate::spec::TableSchema::new(0, &schema),
            None,
        );
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from(vec![0, 1])),
            Arc::new(Float64Array::from(vec![1.0, 2.0])),
            Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
                Some(vec![Some(1.0), Some(0.0)]),
                Some(vec![Some(0.0), Some(1.0)]),
            ])),
        ];
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
            ArrowField::new("f", ArrowDataType::Float64, true),
            ArrowField::new("embedding", columns[2].data_type().clone(), true),
        ]));
        let mut writer = TableWrite::new(&table, "test".to_string()).unwrap();
        writer
            .write_arrow_batch(&RecordBatch::try_new(arrow_schema, columns).unwrap())
            .await
            .unwrap();
        TableCommit::new(table.clone(), "test".to_string())
            .commit(writer.prepare_commit().await.unwrap())
            .await
            .unwrap();
        let mut builder = table.new_global_index_build_builder();
        builder.with_index_type(index_type).with_index_column("f");
        builder.execute().await.unwrap();
        let mut builder = table.new_global_index_build_builder();
        builder
            .with_index_type("ivf-flat")
            .with_index_column("embedding")
            .with_options(HashMap::from([
                ("ivf-flat.dimension".into(), "2".into()),
                ("ivf-flat.nlist".into(), "1".into()),
                ("ivf-flat.distance.metric".into(), "l2".into()),
            ]));
        builder.execute().await.unwrap();

        let table = match refine_from_data {
            Some(refine) => table.copy_with_options(HashMap::from([(
                "global-index.filter.refine-from-data".to_string(),
                refine.to_string(),
            )])),
            None => table,
        };
        let pb = crate::spec::PredicateBuilder::new(table.schema().fields());
        for filter in [
            Predicate::negate(pb.equal("f", Datum::Double(1.0)).unwrap()),
            pb.not_equal("f", Datum::Double(1.0)).unwrap(),
            pb.greater_than("f", Datum::Double(1.5)).unwrap(),
        ] {
            let batches: Vec<RecordBatch> = table
                .new_vector_search_builder()
                .with_vector_column("embedding")
                .with_query_vector(vec![1.0, 0.0])
                .with_limit(1)
                .with_filter(filter.clone())
                .execute()
                .await
                .unwrap()
                .new_read_builder()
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
                        .column_by_name("id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .to_vec()
                })
                .collect();
            assert_eq!(ids, vec![1], "{index_type} {refine_from_data:?} {filter}");
        }
    }
}
