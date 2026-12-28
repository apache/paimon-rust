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
use crate::catalog::{Catalog, FileSystemCatalog};
use crate::spec::{ArrayType, FloatType, SchemaChange, VarCharType};
use crate::table::vector_search_common::read_index_vector_semantics;
use crate::Options;
use arrow_array::builder::{Float32Builder, ListBuilder};
use arrow_array::{ArrayRef, StringArray};
use paimon_vindex_core::distance::MetricType;

#[tokio::test]
async fn unified_and_dlf_declarations_share_build_and_raw_search_options() {
    for suffix in ["index-columns", "index-column"] {
        let vector_key = format!("global-index.ivf-flat.{suffix}");
        let text_key = format!("global-index.full-text.{suffix}");
        let (_catalog, table) = search_table(&[
            (&vector_key, "embedding"),
            (&text_key, "text"),
            ("ivf-flat.dimension", "9"),
            ("fields.embedding.dimension", "2"),
            ("fields.embedding.nlist", "1"),
            ("fields.embedding.global-index.row-count-per-shard", "1"),
            ("fields.embedding.distance.metric", "cosine"),
            ("fields.text.index-options", r#"{"lower-case":false}"#),
        ])
        .await;
        TableCommit::new(table.clone(), "unified-config".into())
            .commit(search_messages(&table, &[[1., 0.], [0., 1.]]).await)
            .await
            .unwrap();
        let entries = indexes(&table).await;
        assert_eq!(entries.len(), 3);
        let mut ranges = entries
            .iter()
            .filter(|entry| entry.index_file.index_type == "ivf-flat")
            .map(|entry| {
                let meta = entry.index_file.global_index_meta.as_ref().unwrap();
                (meta.row_range_start, meta.row_range_end)
            })
            .collect::<Vec<_>>();
        ranges.sort_unstable();
        assert_eq!(ranges, vec![(0, 0), (1, 1)]);
        let vector = entries
            .iter()
            .find(|e| e.index_file.index_type == "ivf-flat")
            .unwrap();
        let native = read_index_vector_semantics(table.file_io(), table.location(), vector)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(native.dimension, 2);
        assert_eq!(native.metric, MetricType::Cosine);
        let indexed = vector_scores(&table, "fast").await;
        let bad_read_options = table.copy_with_options(HashMap::from([(
            "fields.embedding.index-options".into(),
            r#"{"nprobe":"invalid"}"#.into(),
        )]));
        let error = bad_read_options
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![1., 0.])
            .with_limit(2)
            .with_options(HashMap::from([(
                "vector-index.search-mode".into(),
                "fast".into(),
            )]))
            .execute()
            .await
            .expect_err("shared read parameters must reach the native reader");
        assert!(error.to_string().contains("ivf.nprobe"), "{error}");
        bad_read_options
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![1., 0.])
            .with_limit(2)
            .with_options(HashMap::from([
                ("vector-index.search-mode".into(), "fast".into()),
                ("ivf.nprobe".into(), "1".into()),
            ]))
            .execute()
            .await
            .unwrap();
        for kind in ["ivf-flat", "full-text"] {
            let column = if kind == "full-text" {
                "text"
            } else {
                "embedding"
            };
            table
                .new_global_index_drop_builder()
                .with_index_type(kind)
                .with_index_column(column)
                .execute()
                .await
                .unwrap();
        }
        for mode in ["full", "detail"] {
            let raw = vector_scores(&table, mode).await;
            assert_eq!(raw.row_ids, indexed.row_ids);
            assert_eq!(raw.scores, indexed.scores);
            let hits = table
                .copy_with_options(HashMap::from([(
                    "global-index.search-mode".into(),
                    mode.into(),
                )]))
                .new_full_text_search_builder()
                .with_text_column("text")
                .with_query_text("FOO")
                .with_limit(4)
                .execute()
                .await
                .unwrap();
            assert_eq!(hits.row_ids().unwrap().row_ids, vec![0]);
        }
    }
}

#[tokio::test]
async fn filtered_build_views_preserve_snapshot_and_unrelated_index_coverage() {
    use crate::table::global_index_build_common::{
        indexed_row_ranges, validate_existing_index_overlap, GlobalIndexBuildView,
    };

    let (_catalog, table) = search_table(&[
        ("global-index.btree.index-columns", "id"),
        ("sorted-index.records-per-range", "2"),
        ("global-index.full-text.index-columns", "text"),
        ("global-index.vector.index-columns", "embedding"),
        (
            "fields.embedding.global-index.vector.index-type",
            "ivf-flat",
        ),
        (
            "fields.embedding.global-index.vector.index-options",
            r#"{"dimension":2,"nlist":1}"#,
        ),
    ])
    .await;
    let commit = TableCommit::new(table.clone(), "writer".into());
    commit
        .commit(search_messages(&table, &[[1., 0.], [2., 0.], [3., 0.], [4., 0.]]).await)
        .await
        .unwrap();
    let captured = latest(&table).await;
    let source = GlobalIndexBuildView::capture(&table, Some(captured.clone()))
        .await
        .unwrap();
    assert_eq!(source.index_entries().len(), 6);

    commit
        .commit(search_messages(&table, &[[5., 0.], [6., 0.]]).await)
        .await
        .unwrap();
    let current = indexes(&table).await;
    let current_snapshot = latest(&table).await.id();
    assert_eq!(current.len(), 9);

    for (column, kind) in [
        ("id", "btree"),
        ("text", "full-text"),
        ("embedding", "ivf-flat"),
    ] {
        let field_id = table
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == column)
            .unwrap()
            .id();
        let retired = source
            .index_entries()
            .iter()
            .find(|entry| {
                entry.index_file.index_type == kind
                    && entry
                        .index_file
                        .global_index_meta
                        .as_ref()
                        .is_some_and(|meta| {
                            meta.index_field_id == field_id && meta.row_range_start == 0
                        })
            })
            .unwrap();
        let filtered = source
            .filter_indexes(|entry| entry.index_file.file_name != retired.index_file.file_name);
        assert_eq!(
            source.index_entries().len(),
            6,
            "filtering must not alter the source view"
        );
        assert_eq!(filtered.index_entries().len(), 5);
        assert_eq!(filtered.snapshot().unwrap().id(), captured.id());
        assert_eq!(
            indexed_row_ranges(filtered.index_entries(), kind, field_id, None),
            vec![crate::table::RowRange::new(2, 3)],
        );

        let replacement = [crate::table::RowRange::new(0, 1)];
        assert!(validate_existing_index_overlap(
            source.index_entries(),
            kind,
            field_id,
            None,
            &replacement
        )
        .is_err());
        validate_existing_index_overlap(
            filtered.index_entries(),
            kind,
            field_id,
            None,
            &replacement,
        )
        .unwrap();
        assert!(
            validate_existing_index_overlap(
                filtered.index_entries(),
                kind,
                field_id,
                None,
                &[crate::table::RowRange::new(2, 3)],
            )
            .is_err(),
            "retained coverage must still reject overlap"
        );

        let mut builder = table.new_global_index_build_builder();
        builder.with_index_column(column).with_index_type(kind);
        assert!(builder
            .build_with_view(source.clone())
            .await
            .unwrap()
            .is_empty());
        let built = builder.build_with_view(filtered.clone()).await.unwrap();
        assert_eq!(
            built.len(),
            1,
            "{kind}: rebuild only the gap in the captured view"
        );
        assert!(
            built[0].deleted_index_files.is_empty(),
            "builders do not decide which old references to retire"
        );
        let meta = built[0].new_index_files[0]
            .global_index_meta
            .as_ref()
            .unwrap();
        assert_eq!((meta.row_range_start, meta.row_range_end), (0, 1), "{kind}");
        assert_eq!(
            crate::spec::DataEvolutionIndexSourceMeta::deserialize(
                meta.source_meta.as_deref().unwrap()
            )
            .unwrap()
            .scan_snapshot_id(),
            captured.id(),
        );

        let (other_column, other_type) = if kind == "btree" {
            ("text", "full-text")
        } else {
            ("id", "btree")
        };
        assert!(
            table
                .new_global_index_build_builder()
                .with_index_column(other_column)
                .with_index_type(other_type)
                .build_with_view(filtered)
                .await
                .unwrap()
                .is_empty(),
            "unrelated index definitions must keep their coverage"
        );
        assert_eq!(latest(&table).await.id(), current_snapshot);
        assert_eq!(
            indexes(&table).await,
            current,
            "a build view must not change published references"
        );
        assert!(table
            .file_io()
            .exists(&format!(
                "{}/index/{}",
                table.location(),
                retired.index_file.file_name
            ))
            .await
            .unwrap());
        commit.abort(&built).await.unwrap();
    }
}

#[tokio::test]
async fn manual_builds_and_planned_shards_share_declarations_and_preserve_explicit_overrides() {
    for override_metric in [None, Some("l2")] {
        let (_catalog, table) = search_table(&[
            ("write-only", "true"),
            ("global-index.vector.index-columns", "embedding"),
            (
                "fields.embedding.global-index.vector.index-type",
                "ivf-flat",
            ),
            (
                "fields.embedding.global-index.vector.distance-metric",
                "cosine",
            ),
            (
                "fields.embedding.global-index.vector.index-options",
                r#"{"dimension":2,"nlist":1}"#,
            ),
            ("fields.embedding.distance.metric", "l2"),
            ("global-index.full-text.index-columns", "text"),
            (
                "fields.text.global-index.full-text.index-options",
                r#"{"lower-case":false}"#,
            ),
        ])
        .await;
        let commit = TableCommit::new(table.clone(), "writer".into());
        commit
            .commit(search_messages(&table, &[[100., 1.], [1., 1.]]).await)
            .await
            .unwrap();
        assert!(indexes(&table).await.is_empty());
        let before = vector_scores(&table, "full").await;
        let mut vector = table.new_global_index_build_builder();
        vector
            .with_index_column("embedding")
            .with_index_type("ivf-flat");
        if let Some(metric) = override_metric {
            // Native aliases in explicit builder options override qualified declarations.
            vector.with_options(HashMap::from([("metric".into(), metric.into())]));
            assert_eq!(vector.execute().await.unwrap(), 1);
        } else {
            let plan = vector.plan().await.unwrap();
            let mut prepared = Vec::new();
            for shard in plan.shards() {
                prepared.extend(vector.build_shard(&shard).await.unwrap());
            }
            assert_eq!(prepared.len(), 1);
            commit.commit(prepared).await.unwrap();
        }
        let mut text = table.new_global_index_build_builder();
        text.with_index_column("text").with_index_type("full-text");
        if override_metric.is_some() {
            text.with_options(HashMap::from([(
                "full-text.lower-case".into(),
                "true".into(),
            )]));
        }
        assert_eq!(text.execute().await.unwrap(), 1);
        for mode in ["full", "detail"] {
            let after = vector_scores(&table, mode).await;
            if override_metric.is_none() {
                assert_eq!(after.row_ids, before.row_ids);
                for (raw, indexed) in before.scores.iter().zip(&after.scores) {
                    assert!((raw - indexed).abs() < 1e-5);
                }
            } else {
                assert_eq!(after.row_ids, vec![1, 0]);
                assert!((after.scores[0] - 0.5).abs() < 1e-5);
            }
            let view = table.copy_with_options(HashMap::from([(
                "full-text-index.search-mode".into(),
                mode.into(),
            )]));
            let result = view
                .new_full_text_search_builder()
                .with_text_column("text")
                .with_query_text("foo")
                .with_limit(10)
                .execute()
                .await
                .unwrap();
            let actual = result
                .row_ids()
                .unwrap()
                .row_ids
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>();
            let expected = if override_metric.is_some() {
                vec![0, 1]
            } else {
                vec![1]
            };
            assert_eq!(actual, expected.into_iter().collect());
        }
    }
}

fn search_schema(options: &[(&str, &str)]) -> TableSchemaBuilder {
    let mut schema = TableSchemaBuilder::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("text", DataType::VarChar(VarCharType::string_type()))
        .column("folded_text", DataType::VarChar(VarCharType::string_type()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("global-index.enabled", "true")
        .option("global-index.row-count-per-shard", "2")
        .option("compaction.min.file-num", "1000")
        .option("commit.min-retry-wait", "0 ms")
        .option("commit.max-retry-wait", "0 ms");
    for (key, value) in options {
        schema = schema.option(*key, *value);
    }
    schema.build().unwrap()
}

async fn search_table(options: &[(&str, &str)]) -> (FileSystemCatalog, Table) {
    let catalog = FileSystemCatalog::new(Options::from_map(HashMap::from([(
        "warehouse".into(),
        format!("memory:/auto-index-search/{}", uuid::Uuid::new_v4()),
    )])))
    .unwrap();
    catalog
        .create_database("default", false, HashMap::new())
        .await
        .unwrap();
    let id = Identifier::new("default", "search");
    catalog
        .create_table(&id, search_schema(options), false)
        .await
        .unwrap();
    let table = catalog.get_table(&id).await.unwrap();
    (catalog, table)
}

async fn search_messages<const DIM: usize>(
    table: &Table,
    vectors: &[[f32; DIM]],
) -> Vec<CommitMessage> {
    let mut builder = ListBuilder::new(Float32Builder::new());
    for vector in vectors {
        builder.values().append_slice(vector);
        builder.append(true);
    }
    let texts = (0..vectors.len())
        .map(|i| if i % 2 == 0 { "FOO" } else { "foo" })
        .collect::<Vec<_>>();
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int32Array::from(
                (0..vectors.len() as i32).collect::<Vec<_>>(),
            )) as ArrayRef,
        ),
        (
            "text",
            Arc::new(StringArray::from(texts.clone())) as ArrayRef,
        ),
        (
            "folded_text",
            Arc::new(StringArray::from(texts)) as ArrayRef,
        ),
        ("embedding", Arc::new(builder.finish()) as ArrayRef),
    ])
    .unwrap();
    let builder = table.new_write_builder();
    let mut writer = builder.new_write().unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    writer.prepare_commit().await.unwrap()
}

#[tokio::test]
async fn auto_maintenance_reuses_ivf_sq_shard_with_large_quantizer() {
    let (_catalog, table) = search_table(&[
        ("global-index.ivf-sq.index-columns", "embedding"),
        ("ivf-sq.dimension", "128"),
        ("ivf-sq.nlist", "1"),
    ])
    .await;
    TableCommit::new(table.clone(), "first-sq-shard".into())
        .commit(search_messages(&table, &[[0.; 128], [1.; 128]]).await)
        .await
        .unwrap();
    let original = indexes(&table).await;
    assert_eq!(original.len(), 1);
    assert!(original[0].index_file.file_size > 256);

    TableCommit::new(table.clone(), "second-sq-shard".into())
        .commit(search_messages(&table, &[[2.; 128], [3.; 128]]).await)
        .await
        .unwrap();
    let current = indexes(&table).await;
    assert_eq!(current.len(), 2);
    assert!(current.contains(&original[0]));
}

#[tokio::test]
async fn auto_maintenance_rebuilds_missing_or_truncated_vector_shards() {
    for truncate in [false, true] {
        let (_catalog, table) = search_table(&[
            ("global-index.ivf-flat.index-columns", "embedding"),
            ("ivf-flat.dimension", "128"),
            ("ivf-flat.nlist", "1"),
            ("ivf-flat.metric", "l2"),
        ])
        .await;
        TableCommit::new(table.clone(), "first-vector-shard".into())
            .commit(search_messages(&table, &[[0.; 128], [1.; 128]]).await)
            .await
            .unwrap();
        let original = indexes(&table).await.pop().unwrap();
        let path = format!(
            "{}/index/{}",
            table.location(),
            original.index_file.file_name
        );
        if truncate {
            let payload = table
                .file_io()
                .new_input(&path)
                .unwrap()
                .read()
                .await
                .unwrap();
            assert!(payload.len() > 256);
            table
                .file_io()
                .new_output(&path)
                .unwrap()
                .write(payload.slice(..256))
                .await
                .unwrap();
        } else {
            table.file_io().delete_file(&path).await.unwrap();
        }

        TableCommit::new(table.clone(), "second-vector-shard".into())
            .commit(search_messages(&table, &[[2.; 128], [3.; 128]]).await)
            .await
            .unwrap();
        let active = indexes(&table).await;
        assert!(!active.contains(&original));
        let rebuilt = active
            .iter()
            .find(|entry| {
                entry
                    .index_file
                    .global_index_meta
                    .as_ref()
                    .is_some_and(|meta| meta.row_range_start == 0 && meta.row_range_end == 1)
            })
            .unwrap();
        assert_eq!(
            rebuilt
                .index_file
                .global_index_meta
                .as_ref()
                .unwrap()
                .index_meta
                .as_deref(),
            Some(br#"{"metric":"l2"}"#.as_slice())
        );
        let result = table
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![0.; 128])
            .with_limit(4)
            .execute()
            .await
            .unwrap();
        assert_eq!(result.row_ids().unwrap().row_ids, [0, 1, 2, 3]);
    }
}

#[tokio::test]
async fn detail_search_reuses_the_ann_metric_for_refinement_and_raw_rows() {
    use crate::table::SearchScanSplit;

    let schema = search_schema(&[("write-only", "true"), ("ivf-flat.metric", "l2")]);
    let (table, reads) =
        crate::table::maintenance_test_utils::table(TableSchema::new(0, &schema)).await;
    TableCommit::new(table.clone(), "indexed-vectors".into())
        .commit(search_messages(&table, &[[1., 0.], [2., 0.]]).await)
        .await
        .unwrap();
    let count = table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(HashMap::from([
            ("ivf-flat.dimension".into(), "2".into()),
            ("ivf-flat.nlist".into(), "1".into()),
            ("ivf-flat.metric".into(), "inner_product".into()),
        ]))
        .execute()
        .await
        .unwrap();
    assert_eq!(count, 1);
    let file_name = &indexes(&table).await[0].index_file.file_name;
    let index_path = format!("{}/index/{file_name}", table.location());
    TableCommit::new(table.clone(), "raw-vectors".into())
        .commit(search_messages(&table, &[[4., 0.]]).await)
        .await
        .unwrap();

    let mut query = table.new_vector_search_builder();
    query
        .with_vector_column("embedding")
        .with_query_vector(vec![1., 0.])
        .with_limit(2)
        .with_options(HashMap::from([
            ("vector-index.search-mode".into(), "detail".into()),
            ("fields.embedding.ivf.refine-factor".into(), "2".into()),
        ]));
    let plan = query.new_scan().unwrap().plan().await.unwrap();
    assert!(plan
        .splits()
        .iter()
        .any(|split| matches!(split, SearchScanSplit::Raw { .. })));
    reads.watch(vec![index_path.clone()]);
    let results = query.new_read().unwrap().read(plan).await.unwrap();
    let rows = results.row_ids().unwrap();
    assert_eq!(rows.row_ids, [2, 1]);
    assert_eq!(rows.scores, [4., 2.]);
    assert_eq!(reads.counts()[&index_path], 1);
}

#[tokio::test]
async fn filtered_rerank_checks_unsearched_shards_with_bounded_concurrency() {
    use crate::spec::{Datum, PredicateBuilder};
    use std::time::Duration;

    let schema = search_schema(&[
        ("global-index.btree.index-columns", "id"),
        ("global-index.ivf-flat.index-columns", "embedding"),
        ("global-index.row-count-per-shard", "1"),
        ("ivf-flat.dimension", "2"),
        ("ivf-flat.nlist", "1"),
        ("ivf-flat.metric", "l2"),
    ]);
    let (table, reads) =
        crate::table::maintenance_test_utils::table(TableSchema::new(0, &schema)).await;
    TableCommit::new(table.clone(), "vector-and-scalar-indexes".into())
        .commit(search_messages(&table, &[[0., 0.], [1., 0.], [2., 0.], [3., 0.]]).await)
        .await
        .unwrap();
    let skipped_paths: Vec<_> = indexes(&table)
        .await
        .into_iter()
        .filter(|entry| {
            entry.index_file.index_type == "ivf-flat"
                && entry
                    .index_file
                    .global_index_meta
                    .as_ref()
                    .unwrap()
                    .row_range_start
                    > 0
        })
        .map(|entry| format!("{}/index/{}", table.location(), entry.index_file.file_name))
        .collect();
    assert_eq!(skipped_paths.len(), 3);

    for (tasks, ranges) in [("2", "3"), ("3", "2")] {
        let table = table.copy_with_options(HashMap::from([
            ("global-index.thread-num".into(), tasks.into()),
            ("global-index.vindex.read-thread-num".into(), ranges.into()),
        ]));
        let filter = PredicateBuilder::new(table.schema().fields())
            .equal("id", Datum::Int(0))
            .unwrap();
        let mut query = table.new_vector_search_builder();
        query
            .with_vector_column("embedding")
            .with_query_vector(vec![0., 0.])
            .with_limit(1)
            .with_filter(filter)
            .with_options(HashMap::from([("refine_factor".into(), "2".into())]));
        let plan = query.new_scan().unwrap().plan().await.unwrap();
        let read = query.new_read().unwrap();
        reads.watch(skipped_paths.clone());
        let gate = reads.pause_watched_reads();
        let check_limit = async {
            gate.started.acquire_many(2).await.unwrap().forget();
            let exceeded = tokio::time::timeout(Duration::from_millis(200), gate.started.acquire())
                .await
                .is_ok();
            gate.release.add_permits(3);
            assert!(!exceeded, "the third shard must wait for a query slot");
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(read.read(plan), check_limit)
        })
        .await
        .expect("two unsearched shard headers must be checked concurrently");
        assert_eq!(result.unwrap().row_ids().unwrap().row_ids, [0]);
        assert!(reads.counts().values().all(|&count| count == 1));
    }
}

async fn vector_scores(table: &Table, mode: &str) -> crate::vector_search::ScoredRowIds {
    table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![1., 0.])
        .with_limit(4)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            mode.into(),
        )]))
        .execute()
        .await
        .unwrap()
        .row_ids()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn full_and_detail_vector_fallback_share_declared_metrics_with_indexes() {
    for metric in [None, Some("cosine"), Some("l2")] {
        let mut options = vec![
            ("global-index.vector.index-columns", "embedding"),
            (
                "fields.embedding.global-index.vector.index-type",
                "ivf-flat",
            ),
            (
                "fields.embedding.global-index.vector.index-options",
                r#"{"dimension":2,"nlist":1}"#,
            ),
            // A declared metric (including its default) has the same build-over-table
            // precedence as explicit native builder options.
            ("fields.embedding.distance.metric", "l2"),
            ("ivf-flat.metric", "l2"),
            ("fields.embedding.index-type", "diskann"),
        ];
        if let Some(metric) = metric {
            options.push((
                "fields.embedding.global-index.vector.distance-metric",
                metric,
            ));
        }
        let (_catalog, table) = search_table(&options).await;
        TableCommit::new(table.clone(), "writer".into())
            .commit(search_messages(&table, &[[100., 1.], [1., 1.]]).await)
            .await
            .unwrap();
        let data = table.snapshot_manager().get_snapshot(1).await.unwrap();
        let raw = table
            .copy_with_time_travel_strict(
                [("scan.snapshot-id".into(), data.id().to_string())].into(),
            )
            .await
            .unwrap();
        for mode in ["full", "detail"] {
            let before = vector_scores(&raw, mode).await;
            let after = vector_scores(&table, mode).await;
            let expected = if metric == Some("l2") {
                vec![1, 0]
            } else {
                vec![0, 1]
            };
            assert_eq!(before.row_ids, expected, "{metric:?} {mode}: raw ranking");
            assert_eq!(
                after.row_ids, expected,
                "{metric:?} {mode}: indexed ranking"
            );
            for (raw, indexed) in before.scores.iter().zip(&after.scores) {
                assert!(
                    (raw - indexed).abs() < 1e-5,
                    "{metric:?} {mode}: {raw} != {indexed}"
                );
            }
            let expected_score = match metric {
                None => 100.,
                Some("cosine") => 100. / 10001_f32.sqrt(),
                Some("l2") => 0.5,
                _ => unreachable!(),
            };
            assert!((before.scores[0] - expected_score).abs() < 1e-5);
        }
        // Explicit query metrics retain precedence over the table declaration.
        let overridden = raw
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![1., 0.])
            .with_limit(1)
            .with_options(HashMap::from([
                ("vector-index.search-mode".into(), "full".into()),
                ("metric".into(), "l2".into()),
            ]))
            .execute()
            .await
            .unwrap();
        assert_eq!(overridden.row_ids().unwrap().row_ids, vec![1]);
    }
}

#[tokio::test]
async fn full_and_detail_full_text_fallback_share_per_column_options_in_mixed_coverage() {
    let (_catalog, table) = search_table(&[
        ("global-index.full-text.index-columns", "text,folded_text"),
        (
            "fields.text.global-index.full-text.index-options",
            r#"{"lower-case":false}"#,
        ),
        (
            "fields.folded_text.global-index.full-text.index-options",
            r#"{"lower-case":true}"#,
        ),
    ])
    .await;
    let commit = TableCommit::new(table.clone(), "writer".into());
    for _ in 0..2 {
        commit
            .commit(search_messages(&table, &[[1., 0.], [1., 0.]]).await)
            .await
            .unwrap();
    }
    for snapshot_id in 1..=4 {
        let snapshot = table
            .snapshot_manager()
            .get_snapshot(snapshot_id)
            .await
            .unwrap();
        let view = table
            .copy_with_time_travel_strict(
                [("scan.snapshot-id".into(), snapshot.id().to_string())].into(),
            )
            .await
            .unwrap();
        let count = if snapshot_id <= 2 { 2 } else { 4 };
        for mode in ["full", "detail"] {
            let view = view.copy_with_options(HashMap::from([(
                "full-text-index.search-mode".into(),
                mode.into(),
            )]));
            for column in ["text", "folded_text"] {
                let result = view
                    .new_full_text_search_builder()
                    .with_text_column(column)
                    .with_query_text("foo")
                    .with_limit(10)
                    .execute()
                    .await
                    .unwrap();
                let actual = result
                    .row_ids()
                    .unwrap()
                    .row_ids
                    .iter()
                    .copied()
                    .collect::<std::collections::BTreeSet<_>>();
                let expected = (0..count)
                    .filter(|id| column == "folded_text" || id % 2 == 1)
                    .collect::<std::collections::BTreeSet<_>>();
                assert_eq!(
                    actual, expected,
                    "snapshot={snapshot_id} mode={mode} column={column}"
                );
            }
        }
    }
}

#[tokio::test]
async fn vector_algorithm_and_metric_changes_atomically_replace_incompatible_payloads() {
    for (key, value, expected_type, expected_metric) in [
        (
            "fields.embedding.global-index.vector.index-type",
            "ivf-sq",
            "ivf-sq",
            MetricType::InnerProduct,
        ),
        (
            "fields.embedding.global-index.vector.distance-metric",
            "cosine",
            "ivf-flat",
            MetricType::Cosine,
        ),
    ] {
        let (catalog, table) = search_table(&[
            ("global-index.vector.index-columns", "embedding"),
            (
                "fields.embedding.global-index.vector.index-type",
                "ivf-flat",
            ),
            (
                "fields.embedding.global-index.vector.index-options",
                r#"{"dimension":2,"nlist":1}"#,
            ),
        ])
        .await;
        TableCommit::new(table.clone(), "seed".into())
            .commit(search_messages(&table, &[[100., 1.], [1., 1.]]).await)
            .await
            .unwrap();
        let historical = indexes(&table).await;
        let snapshot = latest(&table).await;
        catalog
            .alter_table(
                table.identifier(),
                vec![SchemaChange::set_option(key.into(), value.into())],
                false,
            )
            .await
            .unwrap();
        let changed = catalog.get_table(table.identifier()).await.unwrap();
        let input = search_messages(&changed, &[[2., 0.], [0., 1.]]).await;
        let commit = TableCommit::new(changed.clone(), "writer".into());
        let mut interrupted = TableCommit::new(
            changed.copy_with_options(HashMap::from([("commit.max-retries".into(), "0".into())])),
            "writer".into(),
        );
        interrupted.snapshot_commit = Arc::new(InjectIndexPublication {
            table: changed.clone(),
            mode: Publication::FailBeforePublish,
            fired: AtomicBool::new(false),
        });
        assert!(interrupted
            .commit_with_identifier(input.clone(), 7)
            .await
            .is_err());
        assert_eq!(latest(&changed).await.id(), 3);
        assert_eq!(
            indexes(&changed).await,
            historical,
            "failed replacement must retain all previous references"
        );
        commit
            .filter_and_commit_with_identifier(input.clone(), 7)
            .await
            .unwrap();
        assert_eq!(
            latest(&changed).await.id(),
            4,
            "replace every incompatible shard in one publication"
        );
        let current = indexes(&changed).await;
        assert_eq!(current.len(), 2);
        for entry in &current {
            assert_eq!(entry.index_file.index_type, expected_type);
            assert!(
                !historical.contains(entry),
                "every incompatible full shard must be replaced"
            );
            let native = read_index_vector_semantics(changed.file_io(), changed.location(), entry)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(native.metric, expected_metric);
        }
        for mode in ["full", "detail"] {
            let scores = vector_scores(&changed, mode).await;
            assert_eq!(scores.row_ids.len(), 4);
            if expected_metric == MetricType::Cosine {
                assert_eq!(scores.row_ids, vec![2, 0, 1, 3]);
                assert!((scores.scores[0] - 1.).abs() < 1e-5);
            }
            assert_eq!(
                vector_scores(
                    &table
                        .copy_with_time_travel_strict(
                            [("scan.snapshot-id".into(), snapshot.id().to_string())].into()
                        )
                        .await
                        .unwrap(),
                    mode
                )
                .await
                .row_ids
                .len(),
                2
            );
        }
        // The data snapshot retains the previous definition until the one replacement commit.
        let pending = changed.snapshot_manager().get_snapshot(3).await.unwrap();
        let pending = changed
            .copy_with_time_travel_strict(
                [("scan.snapshot-id".into(), pending.id().to_string())].into(),
            )
            .await
            .unwrap();
        let pending_snapshot = pending.travel_snapshot().unwrap();
        let entries = IndexManifest::read(
            changed.file_io(),
            &changed
                .snapshot_manager()
                .manifest_path(pending_snapshot.index_manifest().unwrap()),
        )
        .await
        .unwrap();
        assert_eq!(entries, historical);
        for entry in historical {
            assert!(changed
                .file_io()
                .exists(&format!(
                    "{}/index/{}",
                    changed.location(),
                    entry.index_file.file_name
                ))
                .await
                .unwrap());
        }
        let completed = latest(&changed).await.id();
        commit
            .filter_and_commit_with_identifier(input, 7)
            .await
            .unwrap();
        assert_eq!(
            latest(&changed).await.id(),
            completed,
            "recovery must not publish another replacement"
        );
    }
}

#[tokio::test]
async fn raw_native_build_maps_share_field_json_and_full_text_collections() {
    let (_catalog, table) = search_table(&[
        ("write-only", "true"),
        ("global-index.btree.index-columns", "id"),
        ("btree-index.block-size", "invalid overridden default"),
        ("fields.id.index-options", r#"{"block-size":128}"#),
        ("global-index.full-text.index-columns", "text,folded_text"),
        ("full-text.tokenizer", "invalid overridden tokenizer"),
        ("full-text.stop-words", r#"["foo"]"#),
        (
            "fields.text.index-options",
            r#"{"tokenizer":"raw","lower-case":false}"#,
        ),
        (
            "fields.folded_text.index-options",
            r#"{"tokenizer":"simple","lower-case":true}"#,
        ),
        ("full-text-index.search-mode", "full"),
        ("opaque.future.parameter", "preserved"),
    ])
    .await;
    TableCommit::new(table.clone(), "raw-native-map".into())
        .commit(search_messages(&table, &[[1., 0.], [0., 1.]]).await)
        .await
        .unwrap();
    let snapshot = latest(&table).await;
    let raw = table
        .copy_with_time_travel_strict(
            [("scan.snapshot-id".into(), snapshot.id().to_string())].into(),
        )
        .await
        .unwrap();
    let ids = |table: Table, field: &'static str| async move {
        table
            .new_full_text_search_builder()
            .with_query(field, r#"{"match":{"query":"FOO"}}"#)
            .with_limit(10)
            .execute()
            .await
            .unwrap()
            .row_ids()
            .unwrap()
            .row_ids
            .clone()
    };
    assert_eq!(ids(raw.clone(), "text").await, vec![0]);
    assert_eq!(ids(raw.clone(), "folded_text").await, Vec::<u64>::new());
    for (kind, field) in [("btree", "id"), ("full-text", "text")] {
        assert!(table
            .new_global_index_build_builder()
            .with_index_column(field)
            .with_index_type(kind)
            .with_options(table.schema().options().clone())
            .build_with_view(Default::default())
            .await
            .unwrap()
            .is_empty());
    }
    for (kind, field) in [
        ("btree", "id"),
        ("full-text", "text"),
        ("full-text", "folded_text"),
    ] {
        assert_eq!(
            table
                .new_global_index_build_builder()
                .with_index_column(field)
                .with_index_type(kind)
                .with_options(table.schema().options().clone())
                .execute()
                .await
                .unwrap(),
            1
        );
    }
    assert_eq!(ids(table.clone(), "text").await, vec![0]);
    assert_eq!(ids(table.clone(), "folded_text").await, Vec::<u64>::new());
}

#[tokio::test]
async fn procedure_flat_parameters_override_legacy_json_without_source_conflicts() {
    let (_catalog, table) = search_table(&[
        ("write-only", "true"),
        ("fields.id.pk-btree.index.options", r#"{"block-size":128}"#),
        (
            "fields.embedding.pk-vector.index.options",
            r#"{"dimension":2,"nlist":1}"#,
        ),
    ])
    .await;
    TableCommit::new(table.clone(), "procedure-overrides".into())
        .commit(search_messages(&table, &[[1., 0.], [0., 1.]]).await)
        .await
        .unwrap();
    let plan = table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(HashMap::from([("ivf-flat.nlist".into(), "2".into())]))
        .plan()
        .await
        .unwrap();
    assert_eq!(plan.snapshot_id(), Some(1));
    assert_eq!(plan.shards().len(), 1);
    assert_eq!(
        table
            .new_global_index_build_builder()
            .with_index_column("id")
            .with_index_type("btree")
            .with_options(HashMap::from([(
                "btree-index.block-size".into(),
                "256".into()
            )]))
            .execute()
            .await
            .unwrap(),
        1
    );
}
