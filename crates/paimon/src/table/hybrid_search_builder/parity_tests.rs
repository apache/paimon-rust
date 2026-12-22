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

//! Global hybrid execution against real indexes, matching Java route semantics.

use super::*;
use crate::catalog::Identifier;
use crate::io::FileIOBuilder;
use crate::spec::{
    ArrayType, DataType, Datum, FloatType, IntType, PredicateBuilder, Schema, TableSchema,
    VarCharType,
};
use crate::table::{TableCommit, TableWrite};
use arrow_array::types::Float32Type;
use arrow_array::{ArrayRef, Int32Array, ListArray, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema as ArrowSchema};
use std::sync::Arc;

pub(super) fn table() -> Table {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("text", DataType::VarChar(VarCharType::string_type()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .column("label", DataType::VarChar(VarCharType::string_type()))
        .column("pt", DataType::Int(IntType::new()))
        .partition_keys(["pt"])
        .options(HashMap::from([
            ("bucket".into(), "-1".into()),
            ("row-tracking.enabled".into(), "true".into()),
            ("data-evolution.enabled".into(), "true".into()),
            ("global-index.enabled".into(), "true".into()),
            ("scalar-index.search-mode".into(), "full".into()),
            ("vector-index.search-mode".into(), "full".into()),
            ("full-text-index.search-mode".into(), "full".into()),
        ]))
        .build()
        .unwrap();
    Table::new(
        FileIOBuilder::new("memory").build().unwrap(),
        Identifier::new("default", "hybrid"),
        format!("memory:/hybrid-parity-{}", uuid::Uuid::new_v4()),
        TableSchema::new(0, &schema),
        None,
    )
}

pub(super) async fn append(table: &Table, start: i32) {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![
            start,
            start + 1,
            start + 2,
            start + 3,
        ])),
        Arc::new(StringArray::from(vec![
            Some("paimon"),
            Some("paimon paimon paimon"),
            Some("paimon lake"),
            None,
        ])),
        Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
            (start..start + 4).map(|id| Some(vec![Some(id as f32), Some(0.0)])),
        )),
        Arc::new(StringArray::from(vec![
            Some("drop"),
            Some("keep"),
            Some("keep"),
            None,
        ])),
        Arc::new(Int32Array::from(vec![start / 4; 4])),
    ];
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", ArrowType::Int32, true),
        Field::new("text", ArrowType::Utf8, true),
        Field::new("embedding", columns[2].data_type().clone(), true),
        Field::new("label", ArrowType::Utf8, true),
        Field::new("pt", ArrowType::Int32, true),
    ]));
    let mut writer = TableWrite::new(table, "hybrid".into()).unwrap();
    writer
        .write_arrow_batch(&RecordBatch::try_new(schema, columns).unwrap())
        .await
        .unwrap();
    TableCommit::new(table.clone(), "hybrid".into())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

pub(super) async fn index(table: &Table, kind: &str, column: &str) {
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_type(kind).with_index_column(column);
    if kind == "ivf-flat" {
        builder.with_options(HashMap::from([
            ("ivf-flat.dimension".into(), "2".into()),
            ("ivf-flat.nlist".into(), "1".into()),
            ("ivf-flat.distance.metric".into(), "l2".into()),
        ]));
    }
    builder.execute().await.unwrap();
}

#[tokio::test]
async fn full_text_route_uses_java_structured_query() {
    let table = table();
    append(&table, 0).await;
    index(&table, "full-text", "text").await;
    let mut builder = table.new_hybrid_search_builder();
    builder
        .add_full_text_route(
            "text",
            r#"{"match":{"query":"paimon lake","operator":"And"}}"#,
            4,
            1.0,
            HashMap::new(),
        )
        .unwrap();
    builder.with_limit(4);
    assert_eq!(
        builder
            .execute()
            .await
            .unwrap()
            .into_row_ids()
            .unwrap()
            .row_ids,
        vec![2]
    );
}

#[tokio::test]
async fn full_text_route_rejects_plain_text_as_java_does() {
    let table = table();
    append(&table, 0).await;
    index(&table, "full-text", "text").await;
    let mut builder = table.new_hybrid_search_builder();
    builder
        .add_full_text_route("text", "paimon", 4, 1.0, HashMap::new())
        .unwrap();
    builder.with_limit(4);
    assert!(builder.execute().await.is_err());
}

pub(super) fn mixed_query(table: &Table, route_limit: usize) -> HybridSearchBuilder<'_> {
    let mut builder = table.new_hybrid_search_builder();
    builder
        .add_vector_route(
            "embedding",
            vec![0.0, 0.0],
            route_limit,
            1.0,
            HashMap::new(),
        )
        .unwrap()
        .add_full_text_route(
            "text",
            r#"{"match":{"query":"paimon"}}"#,
            route_limit,
            1.0,
            HashMap::new(),
        )
        .unwrap()
        .with_limit(16);
    builder
}

#[tokio::test]
async fn both_routes_filter_before_top_k_and_accumulate_predicates() {
    let table = table();
    append(&table, 0).await;
    append(&table, 4).await;
    index(&table, "ivf-flat", "embedding").await;
    index(&table, "full-text", "text").await;
    let pb = PredicateBuilder::new(table.schema().fields());
    let mut builder = mixed_query(&table, 1);
    builder
        .with_filter(pb.equal("label", Datum::String("keep".into())).unwrap())
        .with_filter(pb.equal("id", Datum::Int(6)).unwrap())
        .with_partition_filter(pb.equal("pt", Datum::Int(1)).unwrap())
        .unwrap();
    let pinned = builder.resolve_pinned_route_table().await.unwrap().unwrap();
    let vector = builder
        .vector_route_builder(&pinned, &builder.routes[0])
        .execute()
        .await
        .unwrap();
    assert_eq!(
        vector.row_ids().unwrap().row_ids,
        vec![6],
        "the vector route must filter before its top-k"
    );
    let text = full_text_route_builder(&pinned, &builder.routes[1], builder.filter.as_ref())
        .execute()
        .await
        .unwrap();
    assert_eq!(
        text.row_ids().unwrap().row_ids,
        vec![6],
        "the text route must filter before its top-k"
    );
    let result = builder.execute().await.unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, vec![6]);
    assert!((result.row_ids().unwrap().scores[0] - 2.0 / 61.0).abs() < 1e-6);
    builder
        .with_partition_filter(pb.equal("pt", Datum::Int(0)).unwrap())
        .unwrap();
    assert!(builder.execute().await.unwrap().is_empty());
}

#[tokio::test]
async fn scalar_coverage_without_an_index_depends_on_the_route() {
    let table = table();
    append(&table, 0).await;
    index(&table, "ivf-flat", "embedding").await;
    index(&table, "full-text", "text").await;
    let pb = PredicateBuilder::new(table.schema().fields());
    let keep = pb.equal("label", Datum::String("keep".into())).unwrap();
    for mode in ["fast", "full", "detail"] {
        let table = table.copy_with_options(HashMap::from([(
            "scalar-index.search-mode".into(),
            mode.into(),
        )]));
        let mut ids = mixed_query(&table, 4)
            .with_filter(keep.clone())
            .execute()
            .await
            .unwrap()
            .into_row_ids()
            .unwrap()
            .row_ids;
        ids.sort_unstable();
        // Vector FAST reads indexed ranges from data when no scalar index can
        // evaluate the filter; full-text FAST excludes those ranges instead.
        assert_eq!(ids, vec![1, 2], "scalar mode {mode}");
        let mut text = table.new_full_text_search_builder();
        text.with_query("text", r#"{"match":{"query":"paimon"}}"#)
            .with_filter(keep.clone())
            .with_limit(4);
        assert_eq!(
            text.execute().await.unwrap().len(),
            if mode == "fast" { 0 } else { 2 }
        );
    }
}

#[tokio::test]
async fn hybrid_contains_keeps_exact_bitmap_hits_but_requires_refinement_for_btree() {
    for kind in ["bitmap", "btree"] {
        let table = table();
        append(&table, 0).await;
        index(&table, "ivf-flat", "embedding").await;
        index(&table, "full-text", "text").await;
        index(&table, kind, "label").await;
        let filter = PredicateBuilder::new(table.schema().fields())
            .contains("label", Datum::String("eep".into()))
            .unwrap();
        for refine in [false, true] {
            let table = table.copy_with_options(HashMap::from([
                (
                    "global-index.filter.refine-from-data".into(),
                    refine.to_string(),
                ),
                ("scalar-index.search-mode".into(), "fast".into()),
            ]));
            // Java FilteredRowIdReader accepts Bitmap contains as exact.
            // A BTree supplies only candidates until checked against the data.
            let expected = if kind == "bitmap" || refine {
                vec![1, 2]
            } else {
                vec![]
            };
            let mut builder = mixed_query(&table, 4);
            builder.with_filter(filter.clone());
            let pinned = builder.resolve_pinned_route_table().await.unwrap().unwrap();
            let vector = builder
                .vector_route_builder(&pinned, &builder.routes[0])
                .execute()
                .await
                .unwrap();
            let text =
                full_text_route_builder(&pinned, &builder.routes[1], builder.filter.as_ref())
                    .execute()
                    .await
                    .unwrap();
            let hybrid = builder.execute().await.unwrap();
            for (route, result) in [("vector", vector), ("text", text), ("hybrid", hybrid)] {
                let mut ids = result.into_row_ids().unwrap().row_ids;
                ids.sort_unstable();
                assert_eq!(ids, expected, "{route} {kind}, refine={refine}");
            }
        }
    }
}

#[tokio::test]
async fn concurrent_routes_preserve_weights_limits_and_java_fusion() {
    let table = table();
    append(&table, 0).await;
    index(&table, "ivf-flat", "embedding").await;
    for (ranker, ids, scores) in [
        (
            "rrf",
            vec![3, 2, 0, 1],
            vec![2.0 / 61.0, 2.0 / 62.0, 1.0 / 61.0, 1.0 / 62.0],
        ),
        ("mrr", vec![3, 0, 2, 1], vec![2.0, 1.0, 1.0, 0.5]),
        ("weighted_score", vec![3, 0, 1, 2], vec![2.0, 1.0, 0.0, 0.0]),
    ] {
        let mut builder = table.new_hybrid_search_builder();
        builder
            .add_vector_route("embedding", vec![0.0, 0.0], 2, 1.0, HashMap::new())
            .unwrap()
            .add_vector_route("embedding", vec![3.0, 0.0], 2, 2.0, HashMap::new())
            .unwrap()
            .with_limit(4)
            .with_ranker(ranker)
            .unwrap();
        let result = builder.execute().await.unwrap();
        assert_eq!(result.row_ids().unwrap().row_ids, ids, "ranker {ranker}");
        for (actual, expected) in result.row_ids().unwrap().scores.iter().zip(scores) {
            assert!(
                (actual - expected).abs() < 1e-6,
                "ranker {ranker}: {actual} != {expected}"
            );
        }
        builder.with_limit(1);
        assert_eq!(
            builder
                .execute()
                .await
                .unwrap()
                .into_row_ids()
                .unwrap()
                .row_ids,
            vec![3]
        );
    }
}

#[tokio::test]
async fn retained_tag_keeps_both_routes_on_the_expired_snapshot() {
    let table = table();
    append(&table, 0).await;
    index(&table, "ivf-flat", "embedding").await;
    index(&table, "full-text", "text").await;
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    table
        .tag_manager()
        .create("hybrid-before", &snapshot)
        .await
        .unwrap();
    append(&table, 4).await;
    table
        .file_io()
        .delete_file(&table.snapshot_manager().snapshot_path(snapshot.id()))
        .await
        .unwrap();
    let tagged = table.copy_with_options(HashMap::from([(
        "scan.tag-name".into(),
        "hybrid-before".into(),
    )]));
    let mut old = mixed_query(&tagged, 16)
        .execute()
        .await
        .unwrap()
        .into_row_ids()
        .unwrap()
        .row_ids;
    old.sort_unstable();
    assert_eq!(old, vec![0, 1, 2, 3]);
    assert_eq!(mixed_query(&table, 16).execute().await.unwrap().len(), 8);
}

#[tokio::test]
async fn caller_pinned_empty_and_snapshot_views_do_not_read_latest() {
    let table = table();
    append(&table, 0).await;
    index(&table, "ivf-flat", "embedding").await;
    index(&table, "full-text", "text").await;
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    append(&table, 4).await;
    assert!(mixed_query(&table, 16)
        .with_snapshot(None)
        .execute()
        .await
        .unwrap()
        .is_empty());
    table
        .file_io()
        .delete_file(&table.snapshot_manager().snapshot_path(snapshot.id()))
        .await
        .unwrap();
    let mut old = mixed_query(&table, 16)
        .with_snapshot(Some(&snapshot))
        .execute()
        .await
        .unwrap()
        .into_row_ids()
        .unwrap()
        .row_ids;
    old.sort_unstable();
    assert_eq!(old, vec![0, 1, 2, 3]);
}

#[tokio::test]
async fn empty_tables_still_validate_route_and_partition_configuration() {
    let table = table();
    assert!(mixed_query(&table, 4).execute().await.unwrap().is_empty());
    let pb = PredicateBuilder::new(table.schema().fields());
    assert!(mixed_query(&table, 4)
        .with_partition_filter(pb.equal("id", Datum::Int(1)).unwrap())
        .is_err());
    let mut invalid = table.new_hybrid_search_builder();
    invalid
        .add_full_text_route("text", "plain text", 4, 1.0, HashMap::new())
        .unwrap()
        .with_limit(4);
    // Java does not parse the DSL until a route actually evaluates a corpus.
    assert!(invalid.execute().await.unwrap().is_empty());
    append(&table, 0).await;
    index(&table, "full-text", "text").await;
    assert!(invalid.execute().await.is_err());
    let mut missing = table.new_hybrid_search_builder();
    missing
        .add_vector_route("missing", vec![0.0, 0.0], 4, 1.0, HashMap::new())
        .unwrap()
        .with_limit(4);
    assert!(missing.execute().await.is_err());
}

struct WireExecutor {
    table: Table,
    kinds: std::sync::Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl crate::table::SearchTaskExecutor for WireExecutor {
    async fn execute(
        &self,
        tasks: Vec<crate::table::SearchTask>,
    ) -> crate::Result<Vec<crate::table::SearchTaskResult>> {
        let mut results = Vec::new();
        let (context, frames) = crate::table::SearchTask::serialize_batch(&tasks)?;
        for (task, frame) in tasks.into_iter().zip(frames) {
            let bytes = task.serialize()?;
            let metadata: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            self.kinds
                .lock()
                .unwrap()
                .push(metadata["kind"].as_str().unwrap().to_string());
            results.push(crate::table::SearchTaskResult::deserialize(
                &self.table.execute_search_task(&frame, &context).await?,
            )?);
        }
        results.reverse();
        Ok(results)
    }
}

#[tokio::test]
async fn scheduled_hybrid_shares_snapshot_and_preserves_all_core_rankers() {
    let table = table();
    append(&table, 0).await;
    append(&table, 4).await;
    index(&table, "ivf-flat", "embedding").await;
    index(&table, "full-text", "text").await;
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let pb = PredicateBuilder::new(table.schema().fields());
    let keep = pb.equal("label", Datum::String("keep".into())).unwrap();
    // The table used by workers has a later commit than the builder's shared
    // view. Every route must keep the captured view through task transport.
    append(&table, 8).await;
    for ranker in [
        HybridSearchRanker::Rrf,
        HybridSearchRanker::WeightedScore,
        HybridSearchRanker::Mrr,
    ] {
        let mut builder = mixed_query(&table, 3);
        builder
            .with_snapshot(Some(&snapshot))
            .with_filter(keep.clone())
            .with_ranker(ranker.as_str())
            .unwrap();
        let expected = builder.execute().await.unwrap();
        let executor = WireExecutor {
            table: table.clone(),
            kinds: Default::default(),
        };
        let actual = builder.execute_with_executor(&executor).await.unwrap();
        assert_eq!(actual.snapshot_id(), Some(snapshot.id()));
        let actual = actual.into_row_ids().unwrap();
        let expected = expected.into_row_ids().unwrap();
        assert_eq!(actual.row_ids, expected.row_ids, "ranker {ranker:?}");
        assert_eq!(actual.scores, expected.scores, "ranker {ranker:?}");
        assert!(!actual.row_ids.is_empty());
        assert!(actual.row_ids.iter().all(|id| [1, 2, 5, 6].contains(id)));
        let kinds = executor.kinds.lock().unwrap();
        assert!(kinds.iter().any(|kind| kind.starts_with("vector-")));
        assert!(kinds.iter().any(|kind| kind == "fulltext-index"));
    }
}

#[tokio::test]
async fn explicit_raw_source_range_with_partition_filter_keeps_global_row_ids() {
    use futures::TryStreamExt;
    let table = table();
    append(&table, 0).await;
    append(&table, 4).await;
    let snapshot = table.resolve_read_snapshot().await.unwrap().unwrap();
    let plan = crate::table::VectorScanPlan::new(
        Some(snapshot),
        vec![crate::table::SearchScanSplit::Raw {
            row_ranges: vec![RowRange::new(4, 7)],
            scalar_index_files: vec![],
            index_type: Some("ivf-flat".into()),
        }],
    )
    .unwrap();
    let predicates = PredicateBuilder::new(table.schema().fields());
    let mut builder = table.new_vector_search_builder();
    builder
        .with_vector_column("embedding")
        .with_query_vector(vec![0.0, 0.0])
        .with_limit(1)
        .with_filter(Predicate::and(vec![
            predicates.equal("pt", Datum::Int(1)).unwrap(),
            predicates.equal("id", Datum::Int(6)).unwrap(),
        ]));
    let result = builder.new_read().unwrap().read(plan).await.unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, vec![6]);
    let batches: Vec<RecordBatch> = result
        .new_read_builder()
        .with_projection(&["id"])
        .read()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let ids = batches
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
    assert_eq!(ids, vec![6]);
}
