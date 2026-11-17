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
use crate::spec::{Datum, Predicate, PredicateBuilder};
use crate::table::centroid_index::{self, Descriptor, Role};
use crate::table::vindex_index_build_builder::VindexIndexBuildBuilder;
use crate::table::{SearchTask, SearchTaskExecutor, SearchTaskResult};
use paimon_vindex_core::distance::MetricType;
use std::fs;

#[path = "../../../testdata/centroid/mod.rs"]
mod java_fixture;

struct Worker<'a>(&'a Table);

#[async_trait::async_trait]
impl SearchTaskExecutor for Worker<'_> {
    async fn execute(&self, tasks: Vec<SearchTask>) -> Result<Vec<SearchTaskResult>> {
        let (context, frames) = SearchTask::serialize_batch(&tasks)?;
        let mut results = Vec::with_capacity(frames.len());
        for frame in frames {
            let bytes = self.0.execute_search_task(&frame, &context).await?;
            results.push(SearchTaskResult::deserialize(&bytes)?);
        }
        Ok(results)
    }
}

async fn active_entries(table: &Table) -> Vec<crate::spec::IndexManifestEntry> {
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    IndexManifest::read(
        table.file_io(),
        &manager.manifest_path(snapshot.index_manifest().unwrap()),
    )
    .await
    .unwrap()
}

fn centroid_options() -> HashMap<String, String> {
    HashMap::from([
        ("ivf-flat.sharding".into(), "centroid".into()),
        ("ivf-flat.centroid.nlist".into(), "2".into()),
        ("ivf-flat.nlist".into(), "1".into()),
        ("ivf-flat.metric".into(), "l2".into()),
    ])
}

async fn text_table(path: &str) -> Table {
    let schema = vindex_schema_builder(vindex_e2e_options("8"))
        .column(
            "content",
            DataType::VarChar(crate::spec::VarCharType::string_type()),
        )
        .column(
            "note",
            DataType::VarChar(crate::spec::VarCharType::string_type()),
        )
        .option("vector-index.post-filter.candidates-factor", "1")
        .option("fields.note.index-options", r#"{"tokenizer":"raw"}"#)
        .build()
        .unwrap();
    let table = test_table_with_io(FileIOBuilder::new("memory").build().unwrap(), path, schema);
    setup_dirs(table.file_io(), path).await;
    table
}

type TextRow<'a> = (i32, Option<f32>, Option<&'a str>, Option<&'a str>);

async fn write_text_rows(table: &Table, rows: &[TextRow<'_>]) {
    let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(Arc::new(
        ArrowField::new("element", ArrowDataType::Float32, true),
    ));
    for (_, value, ..) in rows {
        if let Some(value) = value {
            vectors.values().append_slice(&[*value, 0.]);
        }
        vectors.append(value.is_some());
    }
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|row| row.0))) as ArrayRef,
        ),
        ("embedding", Arc::new(vectors.finish()) as ArrayRef),
        (
            "content",
            Arc::new(arrow_array::StringArray::from_iter(
                rows.iter().map(|row| row.2),
            )) as ArrayRef,
        ),
        (
            "note",
            Arc::new(arrow_array::StringArray::from_iter(
                rows.iter().map(|row| row.3),
            )) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer = TableWrite::new(table, "text".into()).unwrap();
    writer.write_arrow_batch(&batch).await.unwrap();
    TableCommit::new(table.clone(), "text".into())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn centroid_full_text_prefilters_mixed_predicates_across_batches() {
    let table = text_table("memory:/centroid_match").await;
    write_text_rows(
        &table,
        &[
            (0, Some(0.), Some("apple"), None),
            (1, None, Some("apple orchard"), None),
            (2, Some(100.), Some("apple orchard"), None),
            (3, Some(101.), None, None),
        ],
    )
    .await;
    let mut options = centroid_options();
    options.insert(
        "extra_fields".into(),
        r#"{"id":"bitmap","content":"full-text"}"#.into(),
    );
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    assert_eq!(build.with_options(options).execute().await.unwrap(), 5);
    let entries = active_entries(&table).await;
    let groups = centroid_index::group(entries.iter().rev()).unwrap();
    let group = &groups[0];
    assert_eq!(
        group
            .router
            .index_file
            .global_index_meta
            .as_ref()
            .unwrap()
            .extra_field_ids
            .as_deref(),
        Some([0, 2].as_slice())
    );
    assert_eq!(group.descriptor.payload, Some(b"l2".as_slice()));
    let file = &group.batches.first_key_value().unwrap().1.scalars[&2].index_file;
    assert_eq!(file.row_count, 3);
    let bytes = file
        .global_index_meta
        .as_ref()
        .unwrap()
        .index_meta
        .as_deref()
        .unwrap();
    assert_eq!(&bytes[..14], b"PAIMCENT\x01T\0\0\0\x02");
    assert_eq!(&bytes[30..], b"{}");
    write_text_rows(
        &table,
        &[
            (4, Some(1.), Some("pear"), None),
            (5, Some(2.), Some("orchard apple"), None),
        ],
    )
    .await;
    build
        .with_options(HashMap::new())
        .append_shards()
        .await
        .unwrap();
    let mut corrupt = active_entries(&table).await;
    let text = corrupt
        .iter_mut()
        .find_map(|entry| {
            let bytes = entry
                .index_file
                .global_index_meta
                .as_mut()?
                .index_meta
                .as_mut()?;
            (bytes[9] == b'T').then_some(bytes)
        })
        .unwrap();
    text[9] = b'B';
    assert!(centroid_index::group(&corrupt).is_err());

    let p = PredicateBuilder::new(table.schema().fields());
    let filter = Predicate::or(vec![
        Predicate::and(vec![
            p.match_all("content", "apple orchard").unwrap(),
            p.not_equal("id", Datum::Int(5)).unwrap(),
        ]),
        p.match_any("content", "lime plum").unwrap(),
    ]);
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_filter(filter)
        .with_options(HashMap::from([("centroid.nprobe".into(), "2".into())]));
    assert_eq!(
        search.execute().await.unwrap().row_ids().unwrap().row_ids,
        [2]
    );
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let plan = serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    let result = search
        .new_read()
        .unwrap()
        .read_with_executor(plan, &Worker(&table))
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [2]);
    let mut batch = table.new_batch_vector_search_builder();
    batch
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![0., 0.], vec![99., 0.]])
        .with_limit(1)
        .with_filter(p.match_any("content", "pear orchard").unwrap());
    let results = batch.execute().await.unwrap();
    assert_eq!(results[0].row_ids().unwrap().row_ids, [4]);
    assert_eq!(results[1].row_ids().unwrap().row_ids, [2]);
}

#[tokio::test]
async fn centroid_text_filter_uses_standalone_index_for_unbound_field() {
    let table = text_table("memory:/centroid_standalone").await;
    write_text_rows(
        &table,
        &[
            (0, Some(0.), Some("closer"), None),
            (1, Some(1.), Some("lake storage"), None),
        ],
    )
    .await;
    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    options.insert("extra_fields".into(), r#"{"content":"bitmap"}"#.into());
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options)
        .execute()
        .await
        .unwrap();
    table
        .new_global_index_build_builder()
        .with_index_column("content")
        .with_index_type("full-text")
        .execute()
        .await
        .unwrap();
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_filter(
            PredicateBuilder::new(table.schema().fields())
                .match_any("content", "lake")
                .unwrap(),
        );
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let plan = serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    let result = search
        .new_read()
        .unwrap()
        .read_with_executor(plan, &Worker(&table))
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [1]);
}

#[tokio::test]
async fn centroid_rejects_invalid_scalar_definitions() {
    let table = text_table("memory:/centroid_invalid_fields").await;
    write_text_rows(&table, &[(0, Some(0.), Some("lake"), None)]).await;
    for (fields, message) in [
        (r#"{"id":"full-text"}"#, "character string"),
        (r#"{"content":"full-text","content":"bitmap"}"#, "duplicate"),
        (r#"{"content":"FULL-TEXT"}"#, "Unsupported centroid"),
        (r#"{"content":"other"}"#, "Unsupported centroid"),
    ] {
        let mut options = centroid_options();
        options.insert("extra_fields".into(), fields.into());
        let err = table
            .new_global_index_build_builder()
            .with_index_column("embedding")
            .with_index_type("ivf-flat")
            .with_options(options)
            .execute()
            .await
            .unwrap_err();
        assert!(err.to_string().contains(message), "{err}");
    }
}

#[tokio::test]
async fn centroid_field_changes_reuse_files_and_preserve_null_text_positions() {
    let table = text_table("memory:/centroid_fields").await;
    write_text_rows(
        &table,
        &[
            (0, Some(0.), Some("fruit"), Some("lake storage")),
            (1, Some(100.), None, Some("lake")),
            (2, None, Some("fruit"), Some("lake")),
        ],
    )
    .await;
    let fields = |json: &str| HashMap::from([("extra_fields".to_owned(), json.to_owned())]);
    let mut options = centroid_options();
    options.extend(fields(r#"{"content":"full-text"}"#));
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options);
    build.execute().await.unwrap();
    write_text_rows(
        &table,
        &[
            (3, Some(1.), Some("fruit"), Some("other")),
            (4, Some(2.), None, Some("lake")),
        ],
    )
    .await;
    build.append_shards().await.unwrap();
    let original = active_entries(&table).await;
    build.with_options(fields(r#"{"id":"bitmap","content":"full-text"}"#));
    assert_eq!(build.add_fields().await.unwrap(), 2);
    assert_eq!(build.add_fields().await.unwrap(), 0);
    let p = PredicateBuilder::new(table.schema().fields());
    let hits = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(2)
        .with_filter(
            p.is_in("id", vec![Datum::Int(1), Datum::Int(2), Datum::Int(4)])
                .unwrap(),
        )
        .execute()
        .await
        .unwrap()
        .into_row_ids()
        .unwrap();
    assert_eq!(hits.row_ids, [4, 1]);
    // With an existing Bitmap even an inaccessible router must not be read.
    let groups = centroid_index::group(&original).unwrap();
    let router = &groups[0].router.index_file;
    let path = format!("{}/index/{}", table.location(), router.file_name);
    let bytes = table
        .file_io()
        .new_input(&path)
        .unwrap()
        .read()
        .await
        .unwrap();
    table.file_io().delete_file(&path).await.unwrap();
    build.with_options(fields(r#"{"note":"full-text"}"#));
    assert_eq!(build.add_fields().await.unwrap(), 2);
    table
        .file_io()
        .new_output(&path)
        .unwrap()
        .write(bytes)
        .await
        .unwrap();
    let updated = active_entries(&table).await;
    assert_eq!(updated.len(), original.len() + 4);
    for old in &original {
        let retained = updated
            .iter()
            .find(|e| e.index_file.file_name == old.index_file.file_name)
            .unwrap();
        assert_eq!(
            retained
                .index_file
                .global_index_meta
                .as_ref()
                .unwrap()
                .index_meta,
            old.index_file
                .global_index_meta
                .as_ref()
                .unwrap()
                .index_meta
        );
    }
    let groups = centroid_index::group(&updated).unwrap();
    for batch in groups[0].batches.values() {
        let desc = Descriptor::parse(&batch.scalars[&3].index_file)
            .unwrap()
            .unwrap();
        assert_eq!(desc.payload.unwrap(), br#"{"tokenizer":"raw"}"#);
    }
    let analyzer = table
        .schema()
        .core_options()
        .full_text_match_options("note")
        .unwrap();
    for (predicate, expected) in [
        (
            p.text_match("note", "lake", false, &analyzer).unwrap(),
            vec![4, 1],
        ),
        (p.match_any("note", "lake").unwrap(), vec![0, 4, 1]),
    ] {
        let mut search = table.new_vector_search_builder();
        search
            .with_vector_column("embedding")
            .with_query_vector(vec![0., 0.])
            .with_distance_range(
                crate::vector_search::VectorDistanceRange::at_most(10000.).unwrap(),
            )
            .with_filter(predicate);
        let plan = search.new_scan().unwrap().plan().await.unwrap();
        let read = search.new_read().unwrap();
        for hits in [
            read.read(plan.clone()).await.unwrap(),
            read.read_with_executor(plan, &Worker(&table))
                .await
                .unwrap(),
        ] {
            assert_eq!(hits.row_ids().unwrap().row_ids, expected);
        }
    }
    build.with_options(fields(r#"{"note":"bitmap"}"#));
    assert!(build
        .add_fields()
        .await
        .unwrap_err()
        .to_string()
        .contains("Rebuild"));
    assert!(build
        .drop_fields()
        .await
        .unwrap_err()
        .to_string()
        .contains("Rebuild"));
    build.with_options(fields(r#"{"note":"full-text","id":"bitmap"}"#));
    assert_eq!(build.drop_fields().await.unwrap(), 4);
    assert_eq!(build.drop_fields().await.unwrap(), 0);
    assert_eq!(active_entries(&table).await.len(), original.len());
    let error = build
        .with_options(fields(r#"{"content":"full-text"}"#))
        .drop_fields()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("At least one scalar field"));
}

#[tokio::test]
async fn dropping_centroid_fields_advances_snapshot_but_preserves_build_schema() {
    let table = text_table("memory:/centroid_drop_expired").await;
    write_text_rows(&table, &[(0, Some(0.), Some("lake"), None)]).await;
    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    options.insert(
        "extra_fields".into(),
        r#"{"content":"full-text","id":"bitmap"}"#.into(),
    );
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options);
    build.execute().await.unwrap();
    let files = active_entries(&table).await;
    write_text_rows(&table, &[(1, Some(1.), None, None)]).await;
    let manager = table.snapshot_manager();
    for id in 1..=2 {
        manager.delete_snapshot(id).await.unwrap();
    }
    manager.write_earliest_hint(3).await.unwrap();

    let schema = table
        .schema()
        .apply_changes(vec![crate::spec::SchemaChange::rename_column(
            "id".into(),
            "key".into(),
        )])
        .unwrap();
    let table = table
        .copy_with_resolved_schema(schema, table.branch())
        .unwrap();
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    build.with_options(HashMap::from([(
        "extra_fields".into(),
        r#"{"content":"full-text"}"#.into(),
    )]));
    assert_eq!(build.drop_fields().await.unwrap(), 1);
    for entry in active_entries(&table).await {
        let file = &entry.index_file;
        let old = &files
            .iter()
            .find(|e| e.index_file.file_name == file.file_name)
            .unwrap()
            .index_file;
        let meta = file.global_index_meta.as_ref().unwrap();
        let original =
            centroid_index::source_meta(old.global_index_meta.as_ref().unwrap()).unwrap();
        let source = centroid_index::source_meta(meta).unwrap();
        assert_ne!(original.source_schema_id(), table.schema().id());
        assert_eq!(source.scan_snapshot_id(), 3);
        assert_eq!(source.source_schema_id(), original.source_schema_id());
        assert_eq!(meta.extra_field_ids.as_deref(), Some([0].as_slice()));
    }
}

#[tokio::test]
async fn centroid_scalar_fields_require_vectors_but_accept_null_text() {
    let table = text_table("memory:/centroid_null_text").await;
    write_text_rows(&table, &[(0, None, Some("apple"), None)]).await;
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    for kind in ["bitmap", "full-text"] {
        options.insert("extra_fields".into(), format!(r#"{{"content":"{kind}"}}"#));
        let err = build
            .with_options(options.clone())
            .execute()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("at least one non-null vector"),
            "{err}"
        );
    }
    write_text_rows(&table, &[(1, Some(1.), None, None)]).await;
    assert_eq!(build.execute().await.unwrap(), 3);
    write_text_rows(&table, &[(2, None, Some("apple"), None)]).await;
    assert_eq!(build.append_shards().await.unwrap(), 0);
    let entries = active_entries(&table).await;
    assert!(entries.iter().all(|e| e
        .index_file
        .global_index_meta
        .as_ref()
        .unwrap()
        .row_range_end
        == 2));
    let groups = centroid_index::group(&entries).unwrap();
    let shard = groups[0].batches.first_key_value().unwrap().1.shards[&0];
    // An empty text match must skip the ANN file.
    table
        .file_io()
        .delete_file(&format!(
            "{}/index/{}",
            table.location(),
            shard.index_file.file_name
        ))
        .await
        .unwrap();
    let p = PredicateBuilder::new(table.schema().fields());
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_filter(p.match_any("content", "apple").unwrap())
        .execute()
        .await
        .unwrap();
    assert!(result.row_ids().unwrap().row_ids.is_empty());
}

#[tokio::test]
async fn centroid_append_uses_the_latest_snapshot_from_a_pinned_table() {
    let path = "memory:/centroid_append_pinned_table";
    let table = vindex_e2e_table(path, "8");
    setup_dirs(table.file_io(), path).await;
    write_vectors(&table, vec![10, 11], vec![vec![10., 0.], vec![11., 0.]]).await;
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(centroid_options())
        .execute()
        .await
        .unwrap();
    let indexed = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let pinned = table
        .copy_with_time_travel_strict(
            [("scan.snapshot-id".into(), indexed.id().to_string())].into(),
        )
        .await
        .unwrap();
    write_vectors(&table, vec![12], vec![vec![0., 0.]]).await;

    let mut append = pinned.new_global_index_build_builder();
    append
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    assert_eq!(append.append_shards().await.unwrap(), 1);
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_options(HashMap::from([(
            "vector-index.search-mode".into(),
            "fast".into(),
        )]))
        .execute()
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [2]);
}

#[tokio::test]
async fn centroid_append_preparation_failure_keeps_reused_index_files() {
    let path = "memory:/centroid_append_prepare_failure";
    let schema = vindex_schema_builder(vindex_e2e_options("8"))
        .column("p", DataType::Int(IntType::new()))
        .partition_keys(["p"])
        .build()
        .unwrap();
    let table = test_table_with_io(FileIOBuilder::new("memory").build().unwrap(), path, schema);
    setup_dirs(table.file_io(), path).await;
    let write_row = |id, vector, partition: i32| {
        let batch = build_vector_batch(vec![id], vec![vector]);
        let batch = RecordBatch::try_from_iter([
            ("id", batch.column(0).clone()),
            ("embedding", batch.column(1).clone()),
            ("p", Arc::new(Int32Array::from(vec![partition])) as ArrayRef),
        ])
        .unwrap();
        let table = &table;
        async move {
            let write = table.new_write_builder();
            let mut writer = write.new_write().unwrap();
            writer.write_arrow_batch(&batch).await.unwrap();
            let messages = writer.prepare_commit().await.unwrap();
            write.new_commit().commit(messages).await.unwrap();
        }
    };
    write_row(10, vec![10., 0.], 2).await;
    write_row(11, vec![11., 0.], 1).await;
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(centroid_options())
        .execute()
        .await
        .unwrap();
    // The first partition builds an adjacent batch before the second one fails.
    write_row(12, vec![12., 0.], 1).await;
    write_row(13, vec![13.], 2).await;
    let index_paths = || async {
        table
            .file_io()
            .list_status(&format!("{path}/{INDEX_DIR}/"))
            .await
            .unwrap()
            .into_iter()
            .map(|file| file.path)
            .collect::<std::collections::HashSet<_>>()
    };
    let before = index_paths().await;
    assert_eq!(before.len(), 4);
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot_id().await.unwrap();
    let error = build
        .with_options(HashMap::from([(
            "global-index.build.parallelism".into(),
            "1".into(),
        )]))
        .append_shards()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("dimension mismatch"), "{error}");
    assert_eq!(index_paths().await, before);
    assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), snapshot);
}

#[tokio::test]
async fn centroid_range_refresh_respects_the_build_call_update_policy() {
    let path = "memory:/centroid_range_refresh_call_policy";
    let table = vindex_e2e_table(path, "8").copy_with_options(HashMap::from([(
        "global-index.column-update-action".into(),
        "IGNORE".into(),
    )]));
    setup_dirs(table.file_io(), path).await;
    write_vectors(&table, vec![10, 11], vec![vec![10., 0.], vec![11., 0.]]).await;
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(centroid_options());
    build.execute().await.unwrap();
    let original = active_entries(&table).await;

    let updated_vectors = build_vector_batch(vec![10], vec![vec![0., 0.]]);
    let update = RecordBatch::try_from_iter([
        (
            crate::spec::ROW_ID_FIELD_NAME,
            Arc::new(arrow_array::Int64Array::from(vec![0])) as ArrayRef,
        ),
        ("embedding", updated_vectors.column(1).clone()),
    ])
    .unwrap();
    let write = table
        .new_write_builder()
        .with_commit_user("centroid-refresh-call-policy")
        .unwrap();
    let messages = write
        .new_update()
        .unwrap()
        .update_by_arrow_with_row_id(vec![update])
        .await
        .unwrap();
    write.new_commit().commit(messages).await.unwrap();

    build.with_options(HashMap::from([(
        "global-index.column-update-action".into(),
        "THROW_ERROR".into(),
    )]));
    assert_eq!(build.execute().await.unwrap(), 0);
    assert_eq!(active_entries(&table).await, original);

    let strict = table.copy_with_options(HashMap::from([(
        "global-index.column-update-action".into(),
        "THROW_ERROR".into(),
    )]));
    assert_eq!(
        strict
            .new_global_index_build_builder()
            .with_index_column("embedding")
            .with_index_type("ivf-flat")
            .with_options(HashMap::from([(
                "global-index.column-update-action".into(),
                "IGNORE".into(),
            )]))
            .execute()
            .await
            .unwrap(),
        1
    );
    assert!(active_entries(&table)
        .await
        .iter()
        .all(|entry| !Descriptor::is_wrapped(&entry.index_file)));
}

#[tokio::test]
async fn centroid_range_refresh_keeps_bitmap_coverage() {
    let path = "memory:/centroid_bitmap_range_refresh";
    let table = vindex_e2e_table(path, "8");
    setup_dirs(table.file_io(), path).await;
    write_vectors(&table, vec![10, 11], vec![vec![0., 0.], vec![1., 0.]]).await;
    let mut options = centroid_options();
    options.insert("extra_fields".into(), r#"{"id":"bitmap"}"#.into());
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options);
    build.execute().await.unwrap();

    let sample = build_vector_batch(vec![12], vec![vec![0., 0.]]);
    let null = RecordBatch::try_new(
        sample.schema(),
        vec![
            sample.column(0).clone(),
            arrow_array::new_null_array(sample.column(1).data_type(), 1),
        ],
    )
    .unwrap();
    let write = table
        .new_write_builder()
        .with_commit_user("centroid-bitmap-range-refresh")
        .unwrap();
    let mut writer = write.new_write().unwrap();
    writer.write_arrow_batch(&null).await.unwrap();
    let messages = writer.prepare_commit().await.unwrap();
    write.new_commit().commit(messages).await.unwrap();

    build.with_options(HashMap::new());
    assert_eq!(build.append_shards().await.unwrap(), 0);
    let extended = active_entries(&table).await;
    assert!(extended.iter().any(|entry| {
        let meta = entry.index_file.global_index_meta.as_ref().unwrap();
        meta.row_range_end == 2 && meta.extra_field_ids.as_deref() == Some(&[0])
    }));

    build.with_options(HashMap::from([(
        "global-index.column-update-action".into(),
        "IGNORE".into(),
    )]));
    assert_eq!(build.execute().await.unwrap(), 0);
    assert_eq!(active_entries(&table).await, extended);
}

#[tokio::test]
async fn centroid_append_checks_history_after_its_scan_snapshot_expires() {
    let path = "memory:/centroid_append_expired_scan_snapshot";
    let table = vindex_e2e_table(path, "8").copy_with_options(HashMap::from([(
        "compaction.min.file-num".into(),
        "2".into(),
    )]));
    setup_dirs(table.file_io(), path).await;
    table
        .file_io()
        .new_output(&table.schema_manager().schema_path(table.schema().id()))
        .unwrap()
        .write(serde_json::to_vec(table.schema()).unwrap().into())
        .await
        .unwrap();
    write_vectors(&table, vec![10], vec![vec![10., 0.]]).await;
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(centroid_options())
        .execute()
        .await
        .unwrap();
    write_vectors(&table, vec![11], vec![vec![11., 0.]]).await;
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    let staged = VindexIndexBuildBuilder::new(&table, "ivf-flat")
        .prepare_centroid_append(&table.schema().fields()[1], Some(snapshot.clone()))
        .await
        .unwrap()
        .0;
    write_vectors(&table, vec![12], vec![vec![12., 0.]]).await;
    for id in 1..=snapshot.id() {
        manager.delete_snapshot(id).await.unwrap();
    }
    manager
        .write_earliest_hint(snapshot.id() + 1)
        .await
        .unwrap();
    TableCommit::new(table.clone(), "centroid-expired-source".into())
        .commit(staged)
        .await
        .unwrap();

    let entries = active_entries(&table).await;
    let groups = centroid_index::group(&entries).unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].vector_count, 2);

    let staged = VindexIndexBuildBuilder::new(&table, "ivf-flat")
        .prepare_centroid_append(
            &table.schema().fields()[1],
            manager.get_latest_snapshot().await.unwrap(),
        )
        .await
        .unwrap()
        .0;
    let compact = table.new_compact_builder();
    let plan = compact.new_planner().unwrap().plan().await.unwrap();
    assert_eq!(plan.tasks().len(), 1);
    let result = compact
        .new_executor()
        .unwrap()
        .execute(&plan.tasks()[0])
        .await
        .unwrap();
    compact
        .new_commit()
        .unwrap()
        .commit_compact(vec![result])
        .await
        .unwrap();

    let commit = TableCommit::new(table.clone(), "centroid-compacted-source".into());
    let error = commit.commit(staged).await.unwrap_err();
    assert!(
        error.to_string().contains("indexed values changed"),
        "{error}"
    );
    assert_eq!(active_entries(&table).await, entries);
}

#[tokio::test]
async fn centroid_append_reuses_files_and_searches_each_batch_with_local_filters() {
    let path = "memory:/centroid_append";
    let table = vindex_e2e_table(path, "8");
    setup_dirs(table.file_io(), path).await;
    write_vectors(&table, vec![10, 11], vec![vec![10., 0.], vec![11., 0.]]).await;
    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    options.insert("extra_fields".into(), r#"{"id":"bitmap"}"#.into());
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    assert_eq!(build.with_options(options).execute().await.unwrap(), 3);
    let original = active_entries(&table).await;

    write_vectors(
        &table,
        vec![12, 13, 14],
        vec![vec![0., 0.], vec![1., 0.], vec![2., 0.]],
    )
    .await;
    let manager = table.snapshot_manager();
    let scan_snapshot = manager.get_latest_snapshot_id().await.unwrap().unwrap();
    build.with_options(HashMap::from([
        ("ivf-flat.dimension".into(), "3".into()),
        ("ivf-flat.metric".into(), "cosine".into()),
    ]));
    assert_eq!(build.append_shards().await.unwrap(), 2);
    let entries = active_entries(&table).await;
    let groups = centroid_index::group(&entries).unwrap();
    let [group] = groups.as_slice() else {
        panic!("expected one extended group")
    };
    assert_eq!(group.vector_count, 5);
    assert_eq!(
        group
            .batches
            .keys()
            .map(|range| (range.offset, range.size))
            .collect::<Vec<_>>(),
        [(0, 2), (2, 3)]
    );
    for entry in &entries {
        let file = &entry.index_file;
        let meta = file.global_index_meta.as_ref().unwrap();
        assert_eq!((meta.row_range_start, meta.row_range_end), (0, 4));
        if let Some(old) = original
            .iter()
            .find(|old| old.index_file.file_name == file.file_name)
        {
            let mut expected = old.index_file.clone();
            expected.global_index_meta.as_mut().unwrap().row_range_end = 4;
            assert_eq!(*file, expected);
        } else {
            assert_eq!(
                centroid_index::source_meta(meta)
                    .unwrap()
                    .scan_snapshot_id(),
                scan_snapshot
            );
            let bytes = meta.index_meta.as_deref().unwrap();
            assert_eq!(&bytes[14..22], &2i64.to_be_bytes());
            assert_eq!(&bytes[22..30], &3i64.to_be_bytes());
        }
    }
    assert!(original.iter().all(|old| entries
        .iter()
        .any(|entry| entry.index_file.file_name == old.index_file.file_name)));

    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(5)
        .with_include_row_ids([0, 3, 4].into_iter().collect())
        .with_options(HashMap::from([("centroid.nprobe".into(), "1".into())]));
    let result = search.execute().await.unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [3, 4, 0]);

    let predicate = PredicateBuilder::new(table.schema().fields())
        .equal("id", Datum::Int(13))
        .unwrap();
    search.with_filter(predicate);
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let plan = serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    let result = search
        .new_read()
        .unwrap()
        .read_with_executor(plan, &Worker(&table))
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [3]);

    let snapshot = manager.get_latest_snapshot_id().await.unwrap();
    assert_eq!(build.append_shards().await.unwrap(), 0);
    let error = build
        .with_options(HashMap::from([(
            "global-index.row-count-per-shard".into(),
            "0".into(),
        )]))
        .append_shards()
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("global-index.row-count-per-shard"));
    assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), snapshot);
}

#[tokio::test]
async fn centroid_append_handles_null_coverage_and_refreshes_only_stale_groups() {
    let path = "memory:/centroid_append_refresh";
    let table = vindex_e2e_table(path, "8").copy_with_options(HashMap::from([(
        "global-index.column-update-action".into(),
        "IGNORE".into(),
    )]));
    setup_dirs(table.file_io(), path).await;
    let sample = build_vector_batch(vec![10], vec![vec![0., 0.]]);
    let null = RecordBatch::try_new(
        sample.schema(),
        vec![
            sample.column(0).clone(),
            arrow_array::new_null_array(sample.column(1).data_type(), 1),
        ],
    )
    .unwrap();
    let append_null = |batch: RecordBatch| {
        let table = &table;
        async move {
            let mut writer = TableWrite::new(table, "centroid-null".into()).unwrap();
            writer.write_arrow_batch(&batch).await.unwrap();
            let messages = writer.prepare_commit().await.unwrap();
            TableCommit::new(table.clone(), "centroid-null".into())
                .commit(messages)
                .await
                .unwrap();
        }
    };
    append_null(null.clone()).await;
    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    assert_eq!(build.with_options(options).execute().await.unwrap(), 1);
    let original = active_entries(&table).await;
    let original_router = &original[0].index_file;
    assert_eq!(original_router.file_size, 0);

    write_vectors(&table, vec![11, 12], vec![vec![10., 0.], vec![20., 0.]]).await;
    build.with_options(HashMap::new());
    assert_eq!(build.append_shards().await.unwrap(), 2);
    let entries = active_entries(&table).await;
    let groups = centroid_index::group(&entries).unwrap();
    let router = &groups[0].router.index_file;
    assert_ne!(router.file_name, original_router.file_name);
    assert_eq!(
        router.global_index_meta.as_ref().unwrap().source_meta,
        original_router
            .global_index_meta
            .as_ref()
            .unwrap()
            .source_meta
    );
    assert_eq!(groups[0].batches.first_key_value().unwrap().0.offset, 1);
    assert_eq!(build.execute().await.unwrap(), 0, "fresh appended coverage");

    let update_vector = |row| {
        let table = &table;
        let update = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new(crate::spec::ROW_ID_FIELD_NAME, ArrowDataType::Int64, false),
                sample.schema().field(1).clone(),
            ])),
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![row])),
                sample.column(1).clone(),
            ],
        )
        .unwrap();
        async move {
            let user = "centroid-refresh";
            let messages = crate::table::TableUpdate::new(table, user.into())
                .update_by_arrow_with_row_id(vec![update])
                .await
                .unwrap();
            TableCommit::new(table.clone(), user.into())
                .commit(messages)
                .await
                .unwrap();
        }
    };

    // The router's original scan is the baseline for row 0, which had no shard.
    update_vector(0).await;
    let refresh = build.plan().await.unwrap();
    assert_eq!(
        refresh.replacement_messages()[0].deleted_index_files.len(),
        entries.len()
    );

    append_null(null).await;
    let manager = table.snapshot_manager();
    let before = manager.get_latest_snapshot_id().await.unwrap().unwrap();
    assert_eq!(build.append_shards().await.unwrap(), 0);
    assert!(manager.get_latest_snapshot_id().await.unwrap().unwrap() > before);
    let extended = active_entries(&table).await;
    assert!(extended.iter().all(|entry| {
        entry
            .index_file
            .global_index_meta
            .as_ref()
            .unwrap()
            .row_range_end
            == 3
    }));

    write_vectors(&table, vec![14], vec![vec![40., 0.]]).await;
    let staged = VindexIndexBuildBuilder::new(&table, "ivf-flat")
        .prepare_centroid_append(
            &table.schema().fields()[1],
            manager.get_latest_snapshot().await.unwrap(),
        )
        .await
        .unwrap()
        .0;
    update_vector(4).await;
    let commit = TableCommit::new(table.clone(), "stale-centroid-append".into());
    let error = commit.commit(staged).await.unwrap_err();
    assert!(
        error.to_string().contains("indexed values changed"),
        "{error}"
    );
    assert_eq!(active_entries(&table).await, extended);
    for entry in &extended {
        assert!(table
            .file_io()
            .exists_file(&format!("{path}/index/{}", entry.index_file.file_name))
            .await
            .unwrap());
    }
    assert_eq!(build.append_shards().await.unwrap(), 1);
    assert_eq!(build.execute().await.unwrap(), 1);
    let refreshed = active_entries(&table).await;
    assert!(!refreshed
        .iter()
        .any(|entry| Descriptor::is_wrapped(&entry.index_file)));
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .execute()
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [0]);
}

#[tokio::test]
async fn centroid_build_replaces_selected_range_files_and_is_queryable() {
    let path = "memory:/centroid_replace";
    let table = vindex_e2e_table(path, "4");
    setup_dirs(table.file_io(), path).await;
    write_vectors(
        &table,
        (0..8).collect(),
        vec![
            vec![0., 0.],
            vec![1., 0.],
            vec![2., 0.],
            vec![3., 0.],
            vec![100., 0.],
            vec![101., 0.],
            vec![102., 0.],
            vec![103., 0.],
        ],
    )
    .await;
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(HashMap::from([("ivf-flat.metric".into(), "l2".into())]));
    assert_eq!(builder.execute().await.unwrap(), 2);
    let initial = active_entries(&table).await;

    let mut options = centroid_options();
    options.insert("ivf-flat.nlist".into(), "8".into());
    options.insert("ivf-flat.train.sample-ratio".into(), "0.5".into());
    builder.with_options(options);
    let plan = builder.plan().await.unwrap();
    assert_eq!(plan.shards().len(), 1);
    assert_eq!(plan.shards()[0].row_range(), RowRange::new(0, 7));
    assert_eq!(plan.replacement_messages()[0].deleted_index_files.len(), 2);
    // The transported plan retains its replacement set and worker settings.
    let plan: crate::table::GlobalIndexBuildPlan =
        serde_json::from_slice(&serde_json::to_vec(&plan).unwrap()).unwrap();
    let mut messages = plan.replacement_messages();
    for shard in plan.shards() {
        messages.extend(builder.build_shard(&shard).await.unwrap());
    }
    TableCommit::new(table.clone(), "centroid-generation".into())
        .commit_if_latest_snapshot(messages, plan.snapshot_id().unwrap())
        .await
        .unwrap();

    let indexed = active_entries(&table).await;
    let groups = centroid_index::group(&indexed).unwrap();
    assert_eq!(groups.len(), 1);
    let router_meta = groups[0]
        .router
        .index_file
        .global_index_meta
        .as_ref()
        .unwrap();
    assert_eq!(
        router_meta.index_meta.as_deref().unwrap(),
        [b"PAIMCENT\x01R\0\0\0\x02".as_slice(), &[0; 16], b"l2"].concat()
    );
    let batches = &groups[0].batches;
    assert!(groups
        .iter()
        .all(|group| group.batches.len() == 1 && group.vector_count == 8));
    assert_eq!(batches.first_key_value().unwrap().1.shards.len(), 2);
    for shard in batches.first_key_value().unwrap().1.shards.values() {
        let descriptor = Descriptor::parse(&shard.index_file).unwrap().unwrap();
        assert_eq!(descriptor.local_nlist().unwrap(), 2);
    }
    assert!(initial.iter().all(|old| !indexed.contains(old)));

    let mut search = table.new_batch_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vectors(vec![vec![1., 0.], vec![103., 0.]])
        .with_limit(1)
        .with_options(HashMap::from([("centroid.nprobe".into(), "1".into())]));
    let results = search.execute().await.unwrap();
    assert_eq!(results[0].row_ids().unwrap().row_ids, [1]);
    assert_eq!(results[1].row_ids().unwrap().row_ids, [7]);
    assert_eq!(results[1].row_ids().unwrap().scores, [1.0]);

    // A second build atomically replaces the preceding centroid generation.
    assert_eq!(builder.execute().await.unwrap(), 3);
    let replaced = active_entries(&table).await;
    assert_eq!(replaced.len(), indexed.len());
    assert!(replaced.iter().all(|entry| !indexed.contains(entry)));
}

async fn partitioned_centroid_table(path: &str) -> Table {
    let schema = vindex_schema_builder(vindex_e2e_options("8"))
        .column("pt", DataType::Int(IntType::new()))
        .partition_keys(["pt"])
        .build()
        .unwrap();
    let table = test_table_with_io(FileIOBuilder::new("memory").build().unwrap(), path, schema);
    setup_dirs(table.file_io(), path).await;
    for (start, pt) in [(0, 1), (2, 0), (4, 1)] {
        append_centroid_partition(&table, start, pt, true).await;
    }
    table
}

async fn append_centroid_partition(table: &Table, start: i32, pt: i32, with_embedding: bool) {
    let vectors = build_vector_batch(vec![start, start + 1], vec![vec![1., 0.]; 2]);
    let batch = RecordBatch::try_from_iter([
        ("id", vectors.column(0).clone()),
        ("embedding", vectors.column(1).clone()),
        ("pt", Arc::new(Int32Array::from(vec![pt; 2])) as ArrayRef),
    ])
    .unwrap();
    let mut writer = TableWrite::new(table, "centroid-partitions".into()).unwrap();
    if !with_embedding {
        writer
            .with_write_type(vec!["id".into(), "pt".into()])
            .unwrap();
    }
    writer.write_arrow_batch(&batch).await.unwrap();
    TableCommit::new(table.clone(), "centroid-partitions".into())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
}

async fn prepare_partition_delete(table: &Table, pt: i32) -> Vec<CommitMessage> {
    let filter = PredicateBuilder::new(table.schema().fields())
        .equal("pt", Datum::Int(pt))
        .unwrap();
    crate::table::TableUpdate::new(table, "centroid-partition-delete".into())
        .delete_by_predicate(Some(filter))
        .await
        .unwrap()
}

async fn build_partition_centroids(table: &Table, options: HashMap<String, String>) {
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options)
        .execute()
        .await
        .unwrap();
}

async fn assert_partition_delete_requires_replan(
    table: &Table,
    pt: i32,
    staged: Vec<CommitMessage>,
) {
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot_id().await.unwrap();
    let before = active_entries(table).await;
    let commit = TableCommit::new(table.clone(), "centroid-partition-delete".into());
    let error = commit.commit(staged).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Delete affects an active centroid index"),
        "{error}"
    );
    assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), snapshot);
    assert_eq!(active_entries(table).await, before);

    commit
        .commit(prepare_partition_delete(table, pt).await)
        .await
        .unwrap();
    assert!(prepare_partition_delete(table, pt).await.is_empty());
    let untouched = before
        .into_iter()
        .filter(|entry| {
            BinaryRow::from_serialized_bytes(&entry.partition)
                .unwrap()
                .get_int(0)
                .unwrap()
                != pt
        })
        .collect::<Vec<_>>();
    assert!(!untouched.is_empty());
    assert_eq!(active_entries(table).await, untouched);
}

#[tokio::test]
async fn partition_delete_must_retire_a_concurrent_centroid_group() {
    let table = partitioned_centroid_table("memory:/centroid_partition_delete").await;
    let staged = prepare_partition_delete(&table, 0).await;
    build_partition_centroids(&table, centroid_options()).await;
    assert_partition_delete_requires_replan(&table, 0, staged).await;
}

#[tokio::test]
async fn partition_delete_checks_centroid_coverage_when_embedding_was_omitted() {
    for append_vectors in [false, true] {
        let table = partitioned_centroid_table("memory:/centroid_omitted_embedding").await;
        append_centroid_partition(&table, 6, 2, false).await;
        let staged = prepare_partition_delete(&table, 2).await;
        assert_eq!(
            staged[0].deleted_files[0].write_cols.as_deref().unwrap(),
            ["id", "pt"]
        );
        // Both an empty router and a populated router can cover the omitted column.
        if append_vectors {
            append_centroid_partition(&table, 8, 2, true).await;
        }
        build_partition_centroids(&table, centroid_options()).await;
        assert_partition_delete_requires_replan(&table, 2, staged).await;
    }
}

async fn backfill_partition_vectors(table: &Table) {
    let vectors = build_vector_batch(vec![6, 7], vec![vec![2., 3.]; 2]);
    let update = RecordBatch::try_from_iter([
        (
            ROW_ID_FIELD_NAME,
            Arc::new(Int64Array::from(vec![6, 7])) as ArrayRef,
        ),
        ("embedding", vectors.column(1).clone()),
    ])
    .unwrap();
    let write = table.new_write_builder();
    let messages = write
        .new_update()
        .unwrap()
        .update_by_arrow_with_row_id(vec![update])
        .await
        .unwrap();
    assert_eq!(messages[0].new_files[0].row_id_range(), Some((6, 7)));
    write.new_commit().commit(messages).await.unwrap();
}

#[tokio::test]
async fn partition_delete_rejects_centroid_coverage_from_a_concurrent_vector_backfill() {
    let table = partitioned_centroid_table("memory:/centroid_partition_backfill").await;
    append_centroid_partition(&table, 6, 2, false).await;
    let staged = prepare_partition_delete(&table, 2).await;
    assert_eq!(staged[0].deleted_files.len(), 1);
    assert_eq!(staged[0].deleted_files[0].row_id_range(), Some((6, 7)));

    // Removing the original file would leave both rows visible with NULL ids.
    backfill_partition_vectors(&table).await;
    build_partition_centroids(&table, centroid_options()).await;
    assert_partition_delete_requires_replan(&table, 2, staged).await;
}

async fn rewind_to_snapshot(table: &Table, id: i64) {
    table
        .file_io()
        .new_output(&table.schema_manager().schema_path(0))
        .unwrap()
        .write(serde_json::to_vec(table.schema()).unwrap().into())
        .await
        .unwrap();
    let base = table.snapshot_manager().get_snapshot(id).await.unwrap();
    table.tag_manager().create("base", &base).await.unwrap();
    crate::table::BranchManager::new(table.file_io().clone(), table.location().into())
        .create_branch_from_tag("dev", "base")
        .await
        .unwrap();
    table.fast_forward_from_filesystem("dev").await.unwrap();
}

#[tokio::test]
async fn partition_delete_rejects_vector_backfill_reusing_the_planned_snapshot_id() {
    let table = partitioned_centroid_table("memory:/centroid_backfill_reused_id").await;
    let manager = table.snapshot_manager();
    append_centroid_partition(&table, 6, 2, false).await;
    append_centroid_partition(&table, 8, 1, true).await;
    let staged = prepare_partition_delete(&table, 2).await;
    assert_eq!(staged.len(), 1);
    let message = CommitMessage::deserialize(
        crate::table::COMMIT_MESSAGE_SERIALIZER_VERSION,
        &staged[0].serialize().unwrap(),
    )
    .unwrap();

    // Replace the unrelated append with the backfill at the same snapshot ID.
    rewind_to_snapshot(&table, 4).await;
    backfill_partition_vectors(&table).await;
    let latest = manager.get_latest_snapshot_id().await.unwrap();
    assert_eq!(latest, message.check_from_snapshot);
    build_partition_centroids(&table, centroid_options()).await;
    assert_partition_delete_requires_replan(&table, 2, vec![message]).await;
}

#[tokio::test]
async fn partition_delete_rechecks_centroids_after_snapshot_id_reuse() {
    let table = partitioned_centroid_table("memory:/centroid_snapshot_id_reuse").await;
    let manager = table.snapshot_manager();
    let staged = prepare_partition_delete(&table, 0).await;
    assert_eq!(staged[0].check_from_snapshot, Some(3));

    // Snapshot 2 already contains pt=0. Replace snapshot 3's unrelated append
    // with an index build without changing any of the files staged for deletion.
    rewind_to_snapshot(&table, 2).await;
    build_partition_centroids(&table, centroid_options()).await;
    assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), Some(3));
    assert_partition_delete_requires_replan(&table, 0, staged).await;
}

#[tokio::test]
async fn partial_file_delete_checks_centroid_fields_when_rows_remain_covered() {
    let table = partitioned_centroid_table("memory:/centroid_partial_delete").await;
    let update = RecordBatch::try_from_iter([
        (
            ROW_ID_FIELD_NAME,
            Arc::new(Int64Array::from(vec![2])) as ArrayRef,
        ),
        ("id", Arc::new(Int32Array::from(vec![42])) as ArrayRef),
    ])
    .unwrap();
    let write = table.new_write_builder();
    let messages = write
        .new_update()
        .unwrap()
        .update_by_arrow_with_row_id(vec![update])
        .await
        .unwrap();
    write.new_commit().commit(messages).await.unwrap();

    // Remove just the id update. The original file still covers both rows.
    let mut staged = prepare_partition_delete(&table, 0).await;
    staged[0]
        .deleted_files
        .retain(|file| file.write_cols.is_some());
    assert_eq!(staged[0].deleted_files.len(), 1);
    let commit = TableCommit::new(table.clone(), "centroid-partition-delete".into());
    let mut options = centroid_options();
    options.insert("extra_fields".into(), r#"{"id":"bitmap"}"#.into());
    build_partition_centroids(&table, options).await;
    let error = commit.commit(staged.clone()).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("Delete affects an active centroid index"),
        "{error}"
    );

    // Rebuild without the bitmap. The id update no longer affects the index.
    build_partition_centroids(&table, centroid_options()).await;
    let before = active_entries(&table).await;
    commit.commit(staged).await.unwrap();
    assert_eq!(active_entries(&table).await, before);
}

#[tokio::test]
async fn centroid_partition_replacement_requires_valid_matching_partitions() {
    let table = partitioned_centroid_table("memory:/centroid_partition_replace").await;
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    assert_eq!(builder.execute().await.unwrap(), 3);
    let initial = active_entries(&table).await;
    let untouched = initial
        .iter()
        .find(|entry| {
            BinaryRow::from_serialized_bytes(&entry.partition)
                .unwrap()
                .get_int(0)
                .unwrap()
                == 0
        })
        .unwrap();
    let filter = PredicateBuilder::new(table.schema().fields())
        .greater_than("pt", Datum::Int(0))
        .unwrap();
    builder
        .with_options(centroid_options())
        .with_partition_filter(filter)
        .unwrap();
    let plan = builder.plan().await.unwrap();
    let ranges: Vec<_> = plan
        .shards()
        .iter()
        .map(|shard| shard.row_range())
        .collect();
    assert_eq!(ranges, [RowRange::new(0, 1), RowRange::new(4, 5)]);
    let replacements = plan.replacement_messages();
    assert_eq!(replacements.len(), 1);
    assert_eq!(replacements[0].deleted_index_files.len(), 2);
    assert_ne!(replacements[0].partition, untouched.partition);
    assert_eq!(builder.execute().await.unwrap(), 4);
    let mut indexed = active_entries(&table).await;
    assert!(indexed.contains(untouched));
    let groups = centroid_index::group(&indexed).unwrap();
    assert_eq!(groups.len(), 2);
    assert!(groups
        .iter()
        .all(|group| group.descriptor.role == Role::Router(2)
            && group.batches.first_key_value().unwrap().1.shards.len() == 1
            && group.vector_count == 2));

    // An undecodable partition cannot be scheduled for a filtered deletion.
    indexed
        .iter_mut()
        .find(|entry| entry.index_file.file_name == untouched.index_file.file_name)
        .unwrap()
        .partition = vec![0xff, 0x00];
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    IndexManifest::write(
        table.file_io(),
        &manager.manifest_path(snapshot.index_manifest().unwrap()),
        &indexed,
    )
    .await
    .unwrap();
    let error = builder.plan().await.unwrap_err();
    assert!(error
        .to_string()
        .contains("Invalid index partition for filtered removal"));
}

#[tokio::test]
async fn centroid_empty_router_does_not_define_raw_scoring() {
    use crate::table::SearchScanSplit;

    let path = "memory:/centroid_empty_metric";
    let mut options = vindex_e2e_options("8");
    options.insert("vector-index.search-mode".into(), "detail".into());
    let table = test_table_with_io(
        FileIOBuilder::new("memory").build().unwrap(),
        path,
        vindex_schema_builder(options).build().unwrap(),
    );
    setup_dirs(table.file_io(), path).await;
    let vectors = build_vector_batch(vec![0], vec![vec![0., 0.]]);
    let null_embedding = arrow_array::new_null_array(vectors.column(1).data_type(), 1);
    let nulls = RecordBatch::try_new(
        vectors.schema(),
        vec![vectors.column(0).clone(), null_embedding],
    )
    .unwrap();
    let mut writer = TableWrite::new(&table, "centroid-empty".into()).unwrap();
    writer.write_arrow_batch(&nulls).await.unwrap();
    TableCommit::new(table.clone(), "centroid-empty".into())
        .commit(writer.prepare_commit().await.unwrap())
        .await
        .unwrap();
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("diskann")
        .with_options(HashMap::from([
            ("diskann.sharding".into(), "centroid".into()),
            ("diskann.dimension".into(), "2".into()),
            ("diskann.metric".into(), "cosine".into()),
        ]))
        .execute()
        .await
        .unwrap();
    let entries = active_entries(&table).await;
    let groups = centroid_index::group(&entries).unwrap();
    let [empty] = groups.as_slice() else {
        panic!("expected one empty centroid group");
    };
    assert_eq!(empty.descriptor.role, Role::Router(0));
    assert_eq!(empty.router.index_file.file_size, 0);
    assert!(table
        .file_io()
        .exists(&format!(
            "{path}/index/{}",
            empty.router.index_file.file_name
        ))
        .await
        .unwrap());
    write_vectors(&table, vec![1, 2], vec![vec![1., 0.], vec![100., 0.]]).await;

    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![1., 0.])
        .with_limit(1)
        .with_options(HashMap::from([("metric".into(), "l2".into())]));
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let raw = plan.splits().iter().find_map(|split| match split {
        SearchScanSplit::Raw {
            index_type,
            row_ranges,
            ..
        } => Some((index_type, row_ranges)),
        _ => None,
    });
    let (index_type, ranges) = raw.expect("the appended rows require raw scoring");
    assert_eq!(index_type, &None);
    assert_eq!(ranges.as_slice(), [RowRange::new(1, 2)]);
    let result = search.new_read().unwrap().read(plan).await.unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [1]);
}

#[tokio::test]
async fn centroid_search_uses_live_rows_before_capping_candidates() {
    let path = "memory:/centroid_rerank_deleted";
    let mut options = vindex_e2e_options("8");
    options.insert("deletion-vectors.enabled".into(), "true".into());
    let table = test_table_with_io(
        FileIOBuilder::new("memory").build().unwrap(),
        path,
        vindex_schema_builder(options).build().unwrap(),
    );
    setup_dirs(table.file_io(), path).await;
    write_vectors(
        &table,
        vec![0, 1, 2],
        vec![vec![0., 0.], vec![1., 0.], vec![2., 0.]],
    )
    .await;
    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options)
        .execute()
        .await
        .unwrap();
    let writer = table.new_write_builder();
    let update = writer.new_update().unwrap();
    writer
        .new_commit()
        .commit(update.delete_by_row_id(vec![0]).await.unwrap())
        .await
        .unwrap();

    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_options(HashMap::from([("refine_factor".into(), "1".into())]));
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let reader = search.new_read().unwrap();
    let local = reader.read(plan.clone()).await.unwrap();
    let scheduled = reader
        .read_with_executor(plan, &Worker(&table))
        .await
        .unwrap();
    for result in [local, scheduled] {
        assert_eq!(result.row_ids().unwrap().row_ids, [1]);
    }

    search
        .with_filter(
            PredicateBuilder::new(table.schema().fields())
                .equal("id", Datum::Int(2))
                .unwrap(),
        )
        .with_options(HashMap::from([(
            "vector-index.post-filter.candidates-factor".into(),
            "2".into(),
        )]));
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let reader = search.new_read().unwrap();
    let local = reader.read(plan.clone()).await.unwrap();
    let scheduled = reader
        .read_with_executor(plan, &Worker(&table))
        .await
        .unwrap();
    for result in [local, scheduled] {
        assert_eq!(result.row_ids().unwrap().row_ids, [2]);
    }
}

#[tokio::test]
async fn centroid_query_reads_java_model_and_native_shards_with_rebased_labels() {
    use paimon_vindex_core::index::{VectorIndexConfig, VectorIndexTrainer, VectorIndexWriter};
    use paimon_vindex_core::io::PosWriter;

    let path = "memory:/centroid_java_fixture";
    let table = vindex_e2e_table(path, "8");
    setup_dirs(table.file_io(), path).await;
    let fixture = java_fixture::unpack();
    let source_meta = fs::read(fixture.path().join("source.meta")).unwrap();
    write_vectors(
        &table,
        (0..6).collect(),
        vec![
            vec![-5., 0.],
            vec![-2., 0.],
            vec![0., 0.],
            vec![1., 0.],
            vec![100., 0.],
            vec![101., 0.],
        ],
    )
    .await;
    let mut message = CommitMessage::new(BinaryRow::new(0).to_serialized_bytes(), 0, vec![]);
    for (stem, row_count) in [("router", 0), ("shard-0", 2), ("shard-1", 2)] {
        let name = format!("{stem}.index");
        let bytes = fs::read(fixture.path().join(&name)).unwrap();
        let file_size = bytes.len() as i64;
        let meta = fs::read(fixture.path().join(format!("{stem}.meta"))).unwrap();
        table
            .file_io()
            .new_output(&format!("{path}/index/{name}"))
            .unwrap()
            .write(bytes.into())
            .await
            .unwrap();
        message.new_index_files.push(IndexFileMeta {
            index_type: "ivf-flat".into(),
            file_name: name,
            file_size,
            row_count,
            external_path: None,
            deletion_vectors_ranges: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 2,
                row_range_end: 5,
                index_field_id: find_index_field(&table, "embedding").unwrap().id(),
                extra_field_ids: None,
                index_meta: Some(meta),
                source_meta: Some(source_meta.clone()),
            }),
        });
    }
    let mut without_router = message.clone();
    without_router.new_index_files.remove(0);
    let error = TableCommit::new(table.clone(), "centroid-without-router".into())
        .commit(vec![without_router])
        .await
        .unwrap_err();
    assert!(error
        .to_string()
        .contains("Centroid generation has no routing model"));
    TableCommit::new(table.clone(), "java-centroid-generation".into())
        .commit(vec![message])
        .await
        .unwrap();
    let indexed = active_entries(&table).await;
    let groups = centroid_index::group(&indexed).unwrap();
    let group = &groups[0];
    assert_eq!(group.descriptor.role, Role::Router(2));
    assert_eq!(group.descriptor.router_metric().unwrap(), MetricType::L2);
    let batch = group.batches.first_key_value().unwrap().1;
    assert_eq!(batch.local_nlists, [(0, 1), (1, 1)].into());
    assert_eq!(
        Descriptor::parse(&batch.shards[&0].index_file)
            .unwrap()
            .unwrap()
            .role,
        Role::Shard(0)
    );

    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![100., 0.])
        .with_limit(4)
        .with_options(HashMap::from([("centroid.nprobe".into(), "1".into())]));
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let result = search
        .new_read()
        .unwrap()
        .read_with_executor(plan, &Worker(&table))
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [4, 5]);

    // Automatic routing searches both slots for this Top-K.
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![100., 0.])
        .with_limit(4)
        .execute()
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [4, 5, 3, 2]);

    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![100., 0.])
        .with_limit(1)
        .with_filter(
            PredicateBuilder::new(table.schema().fields())
                .equal("id", Datum::Int(3))
                .unwrap(),
        )
        .with_options(HashMap::from([
            ("centroid.nprobe".into(), "2".into()),
            (
                "vector-index.post-filter.candidates-factor".into(),
                "1".into(),
            ),
        ]));
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let reader = search.new_read().unwrap();
    let local = reader.read(plan.clone()).await.unwrap();
    let scheduled = reader
        .read_with_executor(plan, &Worker(&table))
        .await
        .unwrap();
    for result in [local, scheduled] {
        assert!(result.row_ids().unwrap().is_empty());
    }

    let batch_table = table.clone();
    std::thread::spawn(move || {
        futures::executor::block_on(async {
            let mut search = batch_table.new_batch_vector_search_builder();
            search
                .with_vector_column("embedding")
                .with_query_vectors(vec![vec![0., 0.], vec![100., 0.]])
                .with_limit(1)
                .with_options(HashMap::from([("centroid.nprobe".into(), "1".into())]));
            let plan = search.new_scan().unwrap().plan().await.unwrap();
            let reader = search.new_read().unwrap();
            let local = reader.read(plan.clone()).await.unwrap();
            let scheduled = reader
                .read_with_executor(plan, &Worker(&batch_table))
                .await
                .unwrap();
            for results in [local, scheduled] {
                assert_eq!(results[0].row_ids().unwrap().row_ids, [2]);
                assert_eq!(results[1].row_ids().unwrap().row_ids, [4]);
            }
        });
    })
    .join()
    .unwrap();

    // A native label of 4 would escape the routed range [2, 5] after rebasing.
    let config = VectorIndexConfig::from_options(&HashMap::from([
        ("index.type".into(), "ivf_flat".into()),
        ("dimension".into(), "2".into()),
        ("metric".into(), "l2".into()),
        ("nlist".into(), "1".into()),
    ]))
    .unwrap();
    let vectors = [100., 0., 101., 0.];
    let mut writer =
        VectorIndexWriter::new(VectorIndexTrainer::train(config, &vectors, 2).unwrap());
    writer.add_vectors(&[4, 3], &vectors, 2).unwrap();
    let mut bytes = Vec::new();
    writer.write(&mut PosWriter::new(&mut bytes)).unwrap();
    assert_eq!(bytes.len(), batch.shards[&1].index_file.file_size as usize);
    table
        .file_io()
        .new_output(&format!("{path}/index/shard-1.index"))
        .unwrap()
        .write(bytes.into())
        .await
        .unwrap();
    let error = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![100., 0.])
        .with_limit(1)
        .with_options(HashMap::from([("centroid.nprobe".into(), "1".into())]))
        .execute()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("outside its centroid shard"));
}

#[tokio::test]
async fn centroid_bitmaps_prefilter_or_before_ranking_and_drop_with_the_vector_column() {
    use crate::spec::{Datum, Predicate, PredicateBuilder};
    let path = "memory:/centroid_bitmap_prefilter";
    let schema = vindex_schema_builder(vindex_e2e_options("8"))
        .column("status", DataType::Int(IntType::new()))
        .build()
        .unwrap();
    let io = FileIOBuilder::new("memory").build().unwrap();
    let table = test_table_with_io(io, path, schema);
    setup_dirs(table.file_io(), path).await;
    let mut batch = build_vector_batch(
        (0..5).collect(),
        vec![
            vec![0., 0.],
            vec![0.1, 0.],
            vec![2., 0.],
            vec![100., 0.],
            vec![101., 0.],
        ],
    );
    let (schema, mut columns, rows) = batch.into_parts();
    columns.push(Arc::new(Int32Array::from(vec![
        Some(0),
        None,
        Some(9),
        Some(0),
        Some(0),
    ])));
    let mut fields = schema.fields().to_vec();
    fields.push(Arc::new(ArrowField::new(
        "status",
        ArrowDataType::Int32,
        true,
    )));
    batch = RecordBatch::try_new_with_options(
        Arc::new(ArrowSchema::new(fields)),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .unwrap();
    let mut write = TableWrite::new(&table, "centroid-bitmaps-data".into()).unwrap();
    write.write_arrow_batch(&batch).await.unwrap();
    TableCommit::new(table.clone(), "centroid-bitmaps-data".into())
        .commit(write.prepare_commit().await.unwrap())
        .await
        .unwrap();

    let mut options = centroid_options();
    options.insert(
        "extra_fields".into(),
        r#"{"id":"bitmap","status":"bitmap"}"#.into(),
    );
    let mut build = table.new_global_index_build_builder();
    build
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options.clone());
    assert_eq!(build.execute().await.unwrap(), 5);
    let entries = active_entries(&table).await;
    let groups = centroid_index::group(&entries).unwrap();
    let group = &groups[0];
    let (range, batch) = group.batches.first_key_value().unwrap();
    assert_eq!(batch.scalars.keys().copied().collect::<Vec<_>>(), [0, 2]);
    assert!(batch
        .scalars
        .values()
        .all(|entry| entry.index_file.row_count == 5));
    let router_id = group
        .router
        .index_file
        .file_name
        .strip_prefix("vector-ivf-flat-global-index-training-model-")
        .and_then(|name| name.strip_suffix(".index"))
        .unwrap();
    assert!(uuid::Uuid::parse_str(router_id).is_ok());
    for entry in batch.scalars.values() {
        let id = entry
            .index_file
            .file_name
            .strip_prefix("bitmap-global-index-")
            .and_then(|name| name.strip_suffix(".index"))
            .unwrap();
        assert!(uuid::Uuid::parse_str(id).is_ok());
    }

    // A shard with no bitmap match must not open the ANN payload at all.
    let field = table
        .schema()
        .fields()
        .iter()
        .find(|field| field.name() == "id")
        .unwrap();
    let all_ids = crate::table::centroid_scalar::ScalarPredicate::Leaf(
        field.id(),
        field.data_type().clone(),
        crate::spec::PredicateOperator::IsNotNull,
        vec![],
    );
    let matches = all_ids
        .matching(&table, batch, range.size as u64)
        .await
        .unwrap();
    let mut skipped = false;
    for &centroid in batch.shards.keys() {
        let matched =
            crate::table::centroid_scalar::rows_for_centroid(&matches, range.size as u64, centroid);
        if matched.contains(3) {
            table
                .file_io()
                .delete_file(&format!(
                    "{path}/index/{}",
                    batch.shards[&centroid].index_file.file_name
                ))
                .await
                .unwrap();
            skipped = true;
        }
    }
    assert!(skipped);

    let predicate = PredicateBuilder::new(table.schema().fields());
    let filter = Predicate::or(vec![
        predicate.equal("id", Datum::Int(2)).unwrap(),
        predicate.is_null("status").unwrap(),
    ]);
    let mut search = table.new_vector_search_builder();
    search
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(2)
        .with_filter(filter)
        .with_options(HashMap::from([
            ("centroid.nprobe".into(), "2".into()),
            (
                "vector-index.post-filter.candidates-factor".into(),
                "1".into(),
            ),
        ]));
    let plan = search.new_scan().unwrap().plan().await.unwrap();
    let read = search.new_read().unwrap();
    let result = read
        .read_with_executor(plan.clone(), &Worker(&table))
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [1, 2]);
    let buffered = std::thread::scope(|scope| {
        scope
            .spawn(|| futures::executor::block_on(read.read(plan.clone())))
            .join()
            .unwrap()
    })
    .unwrap();
    assert_eq!(buffered.row_ids().unwrap().row_ids, [1, 2]);

    let mut sources = plan.splits().to_vec();
    sources.push(crate::table::SearchScanSplit::Raw {
        row_ranges: vec![RowRange::new(3, 3)],
        scalar_index_files: vec![],
        index_type: Some("ivf-flat".into()),
    });
    let explicit = crate::table::VectorScanPlan::new(plan.snapshot().cloned(), sources).unwrap();
    let explicit: crate::table::VectorScanPlan =
        serde_json::from_value(serde_json::to_value(explicit).unwrap()).unwrap();
    let read = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_filter(predicate.equal("id", Datum::Int(3)).unwrap())
        .with_options(HashMap::from([("centroid.nprobe".into(), "1".into())]))
        .new_read()
        .unwrap();
    for result in [
        read.read(explicit.clone()).await.unwrap(),
        read.read_with_executor(explicit, &Worker(&table))
            .await
            .unwrap(),
    ] {
        assert_eq!(result.row_ids().unwrap().row_ids, [3]);
    }

    options.insert("extra_fields".into(), r#"{"status":"bitmap"}"#.into());
    build.with_options(options);
    assert_eq!(build.execute().await.unwrap(), 4);
    let rebuilt = active_entries(&table).await;
    let rebuilt_groups = centroid_index::group(&rebuilt).unwrap();
    assert_eq!(
        rebuilt_groups[0]
            .batches
            .first_key_value()
            .unwrap()
            .1
            .scalars
            .len(),
        1
    );
    assert_eq!(
        rebuilt_groups[0]
            .router
            .index_file
            .global_index_meta
            .as_ref()
            .unwrap()
            .extra_field_ids
            .as_ref()
            .unwrap()
            .len(),
        1
    );
    assert!(rebuilt.iter().all(|entry| !entries.contains(entry)));
    let mut drop_index = table.new_global_index_drop_builder();
    drop_index
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    assert_eq!(drop_index.execute().await.unwrap(), 4);
}

#[tokio::test]
async fn centroid_ltz_bitmap_matches_plain_scan_before_ranking() {
    for alter in [false, true] {
        check_centroid_ltz_bitmap(alter).await;
    }
}

async fn centroid_ltz_fixture(alter: bool, scalar_index: Option<&str>) -> (Table, i64, i64) {
    use crate::spec::{BigIntType, LocalZonedTimestampType};
    use crate::table::legacy_orc_tests::{alter_ts, catalog_table, commit_orc_file};
    use arrow_array::{Array, TimestampNanosecondArray};

    let schema = vindex_schema_builder(vindex_e2e_options("8"))
        .column(
            "ts",
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
        )
        .option("file.format", "parquet")
        .build()
        .unwrap();
    let (catalog, table) = catalog_table(schema).await;
    let vectors = build_vector_batch(
        (0..5).collect(),
        vec![
            vec![0., 0.],
            vec![0.1, 0.],
            vec![2., 0.],
            vec![100., 0.],
            vec![101., 0.],
        ],
    );
    let mut fields = vectors.schema().fields().to_vec();
    let mut columns = vectors.columns().to_vec();
    let initial = TimestampNanosecondArray::from(vec![0; 5]).with_timezone("UTC");
    fields.push(Arc::new(ArrowField::new(
        "ts",
        initial.data_type().clone(),
        true,
    )));
    columns.push(Arc::new(initial));
    let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
    let mut write = TableWrite::new(&table, "ltz-base".into()).unwrap();
    write.write_arrow_batch(&batch).await.unwrap();
    TableCommit::new(table.clone(), "ltz-base".into())
        .commit(write.prepare_commit().await.unwrap())
        .await
        .unwrap();

    // An aligned ORC update supplies only ts. The vector files remain Parquet.
    let stored = 1_730_613_600_000;
    let visible = stored - 5 * 3_600_000;
    let ts = TimestampNanosecondArray::from(vec![stored * 1_000_000; 5]).with_timezone("UTC");
    let update = RecordBatch::try_from_iter([("ts", Arc::new(ts) as ArrayRef)]).unwrap();
    commit_orc_file(&table, &update, 0, Some(0)).await;
    let table = if alter {
        alter_ts(&catalog, &table, DataType::BigInt(BigIntType::new())).await
    } else {
        table
    };
    let mut options = centroid_options();
    if scalar_index.is_none() {
        options.insert("extra_fields".into(), r#"{"ts":"bitmap"}"#.into());
    }
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options)
        .execute()
        .await
        .unwrap();
    if let Some(kind) = scalar_index {
        table
            .new_global_index_build_builder()
            .with_index_column("ts")
            .with_index_type(kind)
            .execute()
            .await
            .unwrap();
    } else {
        let entries = active_entries(&table).await;
        let groups = centroid_index::group(&entries).unwrap();
        assert!(groups[0]
            .batches
            .values()
            .any(|b| b.scalars.contains_key(&2)));
    }
    let snapshot = table
        .snapshot_manager()
        .get_latest_snapshot()
        .await
        .unwrap()
        .unwrap();
    let view = table.copy_with_options(HashMap::from([
        (
            "orc.timestamp-ltz.legacy.time-zone".into(),
            "America/New_York".into(),
        ),
        ("scan.snapshot-id".into(), snapshot.id().to_string()),
    ]));
    (view, visible, stored)
}

#[tokio::test]
async fn ltz_vector_prefilter_respects_partial_scalar_coverage() {
    use crate::spec::LocalZonedTimestampType;
    use arrow_array::TimestampNanosecondArray;

    let schema = vindex_schema_builder(vindex_e2e_options("8"))
        .column(
            "ts",
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
        )
        .option("file.format", "parquet")
        .option("ivf-flat.nlist", "1")
        .option("ivf-flat.metric", "l2")
        .build()
        .unwrap();
    let (_, table) = crate::table::legacy_orc_tests::catalog_table(schema).await;
    for id in [0, 1] {
        let vectors = build_vector_batch(vec![id], vec![vec![id as f32, 1.]]);
        let mut columns = vectors.columns().to_vec();
        columns.push(Arc::new(
            TimestampNanosecondArray::from(vec![i64::from(id) * 1_000_000_000])
                .with_timezone("UTC"),
        ));
        let batch = RecordBatch::try_new(
            crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
            columns,
        )
        .unwrap();
        let mut writer = TableWrite::new(&table, "coverage".into()).unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        TableCommit::new(table.clone(), "coverage".into())
            .commit(writer.prepare_commit().await.unwrap())
            .await
            .unwrap();
        // Only the first row is covered by the scalar index.
        let (field, kind) = if id == 0 {
            ("ts", "btree")
        } else {
            ("embedding", "ivf-flat")
        };
        table
            .new_global_index_build_builder()
            .with_index_column(field)
            .with_index_type(kind)
            .execute()
            .await
            .unwrap();
    }
    for (mode, millis, expected) in [
        ("fast", 0, vec![0]),
        ("fast", 1000, vec![]),
        ("full", 1000, vec![1]),
    ] {
        let view = table.copy_with_options(HashMap::from([(
            "scalar-index.prefilter.search-mode".into(),
            mode.into(),
        )]));
        let filter = PredicateBuilder::new(view.schema().fields())
            .equal("ts", Datum::LocalZonedTimestamp { millis, nanos: 0 })
            .unwrap();
        for prepared in [false, true] {
            let mut search = view.new_batch_vector_search_builder();
            search
                .with_vector_column("embedding")
                .with_query_vectors(vec![vec![1., 1.]])
                .with_limit(1);
            if prepared {
                search.with_prepared_filter(
                    view.prepare_vector_search_filter(filter.clone())
                        .await
                        .unwrap(),
                );
            } else {
                search.with_filter(filter.clone());
            }
            let result = search.execute().await.unwrap();
            assert_eq!(
                result[0].row_ids().unwrap().row_ids,
                expected,
                "{mode} at {millis}, prepared={prepared}"
            );
        }
    }
}

#[tokio::test]
async fn lateral_filter_after_ltz_alter_keeps_the_predicate_for_each_batch() {
    use crate::table::legacy_orc_tests::read_orc_ids;

    for kind in ["btree", "bitmap"] {
        let (view, visible, stored) = centroid_ltz_fixture(true, Some(kind)).await;
        let plain = view.copy_with_options(HashMap::from([(
            "global-index.enabled".into(),
            "false".into(),
        )]));
        let pb = PredicateBuilder::new(view.schema().fields());
        for (millis, expected) in [(visible, vec![0, 1, 2, 3, 4]), (stored, vec![])] {
            let filter = pb.equal("ts", Datum::Long(millis / 1000)).unwrap();
            let mut scanned = read_orc_ids(&plain, filter.clone()).await;
            scanned.sort_unstable();
            assert_eq!(scanned, expected);
            let prepared = view
                .try_prepare_indexed_vector_search_filter(filter.clone())
                .await
                .unwrap();
            // Mirror lateral execution: only an exact allow-list may discard the filter.
            for prepare in [false, true] {
                let mut batch = view.new_batch_vector_search_builder();
                batch
                    .with_vector_column("embedding")
                    .with_query_vectors(vec![vec![0., 0.]])
                    .with_limit(5)
                    .with_options(HashMap::from([("centroid.nprobe".into(), "2".into())]));
                if let Some(exact) = prepared.as_ref().filter(|_| prepare) {
                    batch.with_prepared_filter(exact.clone());
                } else {
                    batch.with_filter(filter.clone());
                }
                let result = batch.execute().await.unwrap();
                let mut ids = result[0].row_ids().unwrap().row_ids.clone();
                ids.sort_unstable();
                assert_eq!(
                    ids,
                    scanned.iter().map(|&id| id as u64).collect::<Vec<_>>(),
                    "{kind} at {millis}, prepare={prepare}"
                );
            }
            assert!(prepared.is_none(), "{kind} at {millis}");
        }
    }
}

async fn check_centroid_ltz_bitmap(alter: bool) {
    use crate::table::legacy_orc_tests::read_orc_ids;

    let (view, visible, stored) = centroid_ltz_fixture(alter, None).await;
    let plain = view.copy_with_options(HashMap::from([(
        "global-index.enabled".into(),
        "false".into(),
    )]));
    let pb = PredicateBuilder::new(view.schema().fields());
    let at = |millis| {
        let value = if alter {
            Datum::Long(millis / 1000)
        } else {
            Datum::LocalZonedTimestamp { millis, nanos: 0 }
        };
        pb.equal("ts", value).unwrap()
    };
    for (filter, expected, limit) in [
        (at(visible), vec![0, 1, 2, 3, 4], 5),
        (at(stored), vec![], 5),
        (
            crate::spec::Predicate::and(vec![at(visible), pb.equal("id", Datum::Int(4)).unwrap()]),
            vec![4],
            1,
        ),
    ] {
        let mut scanned = read_orc_ids(&plain, filter.clone()).await;
        scanned.sort_unstable();
        assert_eq!(scanned, expected);
        let result = view
            .new_vector_search_builder()
            .with_vector_column("embedding")
            .with_query_vector(vec![0., 0.])
            .with_limit(limit)
            .with_filter(filter)
            .with_options(HashMap::from([
                ("centroid.nprobe".into(), "2".into()),
                (
                    "vector-index.post-filter.candidates-factor".into(),
                    "1".into(),
                ),
            ]))
            .execute()
            .await
            .unwrap();
        let mut hits = result.into_row_ids().unwrap().row_ids;
        hits.sort_unstable();
        assert_eq!(
            hits,
            scanned.into_iter().map(|id| id as u64).collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn centroid_bitmaps_compare_numeric_literals_by_value() {
    use crate::spec::{DecimalType, FloatType, TimestampType};
    use arrow_array::{Decimal128Array, Float32Array, TimestampMillisecondArray};

    let path = "memory:/centroid_bitmap_numeric_keys";
    let schema = vindex_schema_builder(vindex_e2e_options("8"))
        .column("ratio", DataType::Float(FloatType::new()))
        .column("amount", DataType::Decimal(DecimalType::new(4, 1).unwrap()))
        .column(
            "event_time",
            DataType::Timestamp(TimestampType::new(3).unwrap()),
        )
        .build()
        .unwrap();
    let table = test_table_with_io(FileIOBuilder::new("memory").build().unwrap(), path, schema);
    setup_dirs(table.file_io(), path).await;
    let vectors = build_vector_batch(vec![0, 1], vec![vec![0., 0.], vec![1., 0.]]);
    let mut fields = vectors.schema().fields().to_vec();
    let mut columns = vectors.columns().to_vec();
    for (name, column) in [
        (
            "ratio",
            Arc::new(Float32Array::from(vec![-0.0, 0.0])) as ArrayRef,
        ),
        (
            "amount",
            Arc::new(
                Decimal128Array::from(vec![100, 10])
                    .with_precision_and_scale(4, 1)
                    .unwrap(),
            ),
        ),
        (
            "event_time",
            Arc::new(TimestampMillisecondArray::from(vec![1000, 2000])),
        ),
    ] {
        fields.push(Arc::new(ArrowField::new(
            name,
            column.data_type().clone(),
            true,
        )));
        columns.push(column);
    }
    let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
    let mut write = TableWrite::new(&table, "centroid-numeric-data".into()).unwrap();
    write.write_arrow_batch(&batch).await.unwrap();
    TableCommit::new(table.clone(), "centroid-numeric-data".into())
        .commit(write.prepare_commit().await.unwrap())
        .await
        .unwrap();

    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    options.insert(
        "extra_fields".into(),
        r#"{"ratio":"bitmap","amount":"bitmap","event_time":"bitmap"}"#.into(),
    );
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options)
        .execute()
        .await
        .unwrap();

    let predicate = PredicateBuilder::new(table.schema().fields());
    let (index, ratio) = table
        .schema()
        .fields()
        .iter()
        .enumerate()
        .find(|(_, field)| field.name() == "ratio")
        .unwrap();
    for (predicate, expected) in [
        (
            predicate.equal("ratio", Datum::Float(0.0)).unwrap(),
            &[1][..],
        ),
        (
            crate::spec::Predicate::Leaf {
                column: "ratio".into(),
                index,
                data_type: ratio.data_type().clone(),
                op: crate::spec::PredicateOperator::Eq,
                literals: vec![Datum::Double(0.0)],
            },
            &[1][..],
        ),
        (
            predicate
                .equal(
                    "amount",
                    Datum::Decimal {
                        unscaled: 100,
                        precision: 4,
                        scale: 2,
                    },
                )
                .unwrap(),
            &[1][..],
        ),
        (
            predicate
                .equal(
                    "event_time",
                    Datum::Timestamp {
                        millis: 1000,
                        nanos: 500_000,
                    },
                )
                .unwrap(),
            &[][..],
        ),
    ] {
        let mut search = table.new_vector_search_builder();
        search
            .with_vector_column("embedding")
            .with_query_vector(vec![0., 0.])
            .with_limit(1)
            .with_filter(predicate.clone());
        let plan = search.new_scan().unwrap().plan().await.unwrap();
        let result = search
            .new_read()
            .unwrap()
            .read_with_executor(plan, &Worker(&table))
            .await
            .unwrap();
        assert_eq!(result.row_ids().unwrap().row_ids, expected, "{predicate:?}");
    }
}

#[tokio::test]
async fn centroid_bitmaps_allow_reusing_a_plan_with_a_different_filter() {
    let path = "memory:/centroid_bitmap_reused_plan";
    let mut options = vindex_e2e_options("8");
    options.insert("vector-index.search-mode".into(), "fast".into());
    options.insert("scalar-index.prefilter.search-mode".into(), "full".into());
    let schema = vindex_schema_builder(options)
        .column("pt", DataType::Int(IntType::new()))
        .partition_keys(["pt"])
        .build()
        .unwrap();
    let table = test_table_with_io(FileIOBuilder::new("memory").build().unwrap(), path, schema);
    setup_dirs(table.file_io(), path).await;
    for (pt, id, coordinate) in [(0, 10, 0.0), (1, 20, 100.0)] {
        let vectors = build_vector_batch(
            vec![id, id + 1],
            vec![vec![coordinate, 0.], vec![coordinate + 1., 0.]],
        );
        let mut fields = vectors.schema().fields().to_vec();
        fields.push(Arc::new(ArrowField::new("pt", ArrowDataType::Int32, true)));
        let mut columns = vectors.columns().to_vec();
        columns.push(Arc::new(Int32Array::from(vec![pt; 2])));
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let mut write = TableWrite::new(&table, "centroid-bitmap-partitions".into()).unwrap();
        write.write_arrow_batch(&batch).await.unwrap();
        TableCommit::new(table.clone(), "centroid-bitmap-partitions".into())
            .commit(write.prepare_commit().await.unwrap())
            .await
            .unwrap();
    }
    let predicate = PredicateBuilder::new(table.schema().fields());
    let mut options = centroid_options();
    options.insert("extra_fields".into(), r#"{"id":"bitmap"}"#.into());
    for (column, kind, pt, options) in [
        ("embedding", "ivf-flat", 0, options),
        (
            "embedding",
            "ivf-flat",
            1,
            HashMap::from([("ivf-flat.metric".into(), "l2".into())]),
        ),
        ("id", "btree", 1, HashMap::new()),
    ] {
        table
            .new_global_index_build_builder()
            .with_index_column(column)
            .with_index_type(kind)
            .with_options(options)
            .with_partition_filter(predicate.equal("pt", Datum::Int(pt)).unwrap())
            .unwrap()
            .execute()
            .await
            .unwrap();
    }

    let plan = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_filter(predicate.equal("id", Datum::Int(10)).unwrap())
        .new_scan()
        .unwrap()
        .plan()
        .await
        .unwrap();
    let result = table
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_filter(predicate.greater_than("id", Datum::Int(9)).unwrap())
        .new_read()
        .unwrap()
        .read(plan)
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [0]);
}

#[tokio::test]
async fn centroid_bitmaps_check_referenced_fields_after_schema_changes() {
    use crate::spec::{BigIntType, SchemaChange};

    let path = "memory:/centroid_bitmap_schema_id";
    let table = vindex_e2e_table(path, "4");
    setup_dirs(table.file_io(), path).await;
    write_vectors(&table, vec![10, 11], vec![vec![0., 0.], vec![1., 0.]]).await;
    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    options.insert("extra_fields".into(), r#"{"id":"bitmap"}"#.into());
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options)
        .execute()
        .await
        .unwrap();

    let entries = active_entries(&table).await;
    let groups = centroid_index::group(&entries).unwrap();
    let batch = groups[0].batches.first_key_value().unwrap().1;
    assert_eq!(batch.scalar_schema_id, Some(table.schema().id()));
    table
        .file_io()
        .new_output(&table.schema_manager().schema_path(table.schema().id()))
        .unwrap()
        .write(serde_json::to_vec(table.schema()).unwrap().into())
        .await
        .unwrap();
    let compatible_schema = table
        .schema()
        .apply_changes(vec![SchemaChange::rename_column("id".into(), "key".into())])
        .unwrap();
    let compatible = table
        .copy_with_resolved_schema(compatible_schema, table.branch())
        .unwrap();
    let filter = PredicateBuilder::new(compatible.schema().fields())
        .equal("key", Datum::Int(11))
        .unwrap();
    let result = compatible
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_options(HashMap::from([(
            "vector-index.post-filter.candidates-factor".into(),
            "1".into(),
        )]))
        .with_filter(filter)
        .execute()
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [1]);

    let changed_schema = compatible
        .schema()
        .apply_changes(vec![SchemaChange::update_column_type(
            "key".into(),
            DataType::BigInt(BigIntType::new()),
        )])
        .unwrap();
    let changed = table
        .copy_with_resolved_schema(changed_schema, table.branch())
        .unwrap();
    // The type change uses row filtering without opening the old Bitmap files.
    for entry in batch.scalars.values() {
        table
            .file_io()
            .delete_file(&format!("{path}/index/{}", entry.index_file.file_name))
            .await
            .unwrap();
    }
    let filter = PredicateBuilder::new(changed.schema().fields())
        .equal("key", Datum::Long(11))
        .unwrap();
    let result = changed
        .new_vector_search_builder()
        .with_vector_column("embedding")
        .with_query_vector(vec![0., 0.])
        .with_limit(1)
        .with_filter(filter)
        .execute()
        .await
        .unwrap();
    assert_eq!(result.row_ids().unwrap().row_ids, [1]);
}

#[tokio::test]
async fn centroid_bitmap_update_under_ignore_requires_dropping_the_generation() {
    let path = "memory:/centroid_bitmap_update";
    let table = vindex_e2e_table(path, "8");
    setup_dirs(table.file_io(), path).await;
    write_vectors(&table, vec![7, 8], vec![vec![0., 0.], vec![10., 0.]]).await;
    let mut options = centroid_options();
    options.insert("extra_fields".into(), r#"{"id":"bitmap"}"#.into());
    let ignoring = table.copy_with_options(HashMap::from([(
        "global-index.column-update-action".into(),
        "IGNORE".into(),
    )]));
    let error = ignoring
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options.clone())
        .execute()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("Centroid scalar fields require"));

    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options)
        .execute()
        .await
        .unwrap();
    table
        .new_global_index_build_builder()
        .with_index_column("id")
        .with_index_type("btree")
        .execute()
        .await
        .unwrap();
    let before = active_entries(&table).await;
    assert_eq!(centroid_index::group(&before).unwrap().len(), 1);

    let update = RecordBatch::try_from_iter([
        (
            crate::spec::ROW_ID_FIELD_NAME,
            Arc::new(arrow_array::Int64Array::from(vec![0])) as ArrayRef,
        ),
        ("id", Arc::new(Int32Array::from(vec![42])) as ArrayRef),
    ])
    .unwrap();
    let commit_user = "centroid-bitmap-update";
    let mut messages = crate::table::TableUpdate::new(&ignoring, commit_user.into())
        .update_by_arrow_with_row_id(vec![update])
        .await
        .unwrap();
    let commit = TableCommit::new(ignoring.clone(), commit_user.into());
    let error = commit.commit(messages.clone()).await.unwrap_err();
    assert!(error
        .to_string()
        .contains("active centroid index with scalar"));
    assert_eq!(active_entries(&table).await, before);

    let router = centroid_index::group(&before).unwrap()[0]
        .router
        .index_file
        .clone();
    let mut partial_drop = messages.clone();
    partial_drop[0].deleted_index_files.push(router);
    let error = commit.commit(partial_drop).await.unwrap_err();
    assert!(error
        .to_string()
        .contains("active centroid index with scalar"));
    assert_eq!(active_entries(&table).await, before);

    let mut drop_index = ignoring.new_global_index_drop_builder();
    drop_index
        .with_index_column("embedding")
        .with_index_type("ivf-flat");
    messages.extend(drop_index.build().await.unwrap());
    commit.commit(messages).await.unwrap();
    let remaining = active_entries(&table).await;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].index_file.index_type, "btree");
}

#[tokio::test]
async fn centroid_bitmap_spill_preserves_sparse_source_labels() {
    use crate::spec::PredicateOperator;
    use crate::table::bitmap_global_index_reader::BitmapGlobalIndexReader;

    let path = "memory:/centroid_bitmap_spill";
    let table = vindex_e2e_table(path, "8");
    setup_dirs(table.file_io(), path).await;
    for (batch_no, (ids, present)) in [
        ([7, 90, 8], [true, false, true]),
        ([93, 94, 95], [false; 3]),
        ([91, 7, 92], [false, true, false]),
    ]
    .into_iter()
    .enumerate()
    {
        let template = build_vector_batch(ids.to_vec(), vec![vec![0., 0.]; 3]);
        let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(Arc::new(
            ArrowField::new("element", ArrowDataType::Float32, true),
        ));
        for (row, present) in present.into_iter().enumerate() {
            if present {
                vectors.values().append_value(row as f32);
                vectors.values().append_value(batch_no as f32);
            }
            vectors.append(present);
        }
        let batch = RecordBatch::try_new(
            template.schema(),
            vec![template.column(0).clone(), Arc::new(vectors.finish())],
        )
        .unwrap();
        let commit_user = format!("centroid-bitmap-spill-{batch_no}");
        let mut write = TableWrite::new(&table, commit_user.clone()).unwrap();
        write.write_arrow_batch(&batch).await.unwrap();
        TableCommit::new(table.clone(), commit_user)
            .commit(write.prepare_commit().await.unwrap())
            .await
            .unwrap();
    }

    let mut options = centroid_options();
    options.insert("ivf-flat.centroid.nlist".into(), "1".into());
    options.insert("extra_fields".into(), r#"{"id":"bitmap"}"#.into());
    options.insert("write-buffer-size".into(), "80b".into());
    options.insert("bitmap-index.dictionary-block-size".into(), "9b".into());
    table
        .new_global_index_build_builder()
        .with_index_column("embedding")
        .with_index_type("ivf-flat")
        .with_options(options)
        .execute()
        .await
        .unwrap();
    let entries = active_entries(&table).await;
    let groups = centroid_index::group(&entries).unwrap();
    assert_eq!(groups.len(), 1);
    let bitmap = &groups[0].batches.first_key_value().unwrap().1.scalars[&0].index_file;
    assert_eq!(bitmap.row_count, 3);
    let input = table
        .file_io()
        .new_input(&format!("{path}/index/{}", bitmap.file_name))
        .unwrap()
        .reader()
        .await
        .unwrap();
    let reader = BitmapGlobalIndexReader::open(Box::new(input), bitmap.file_size as u64)
        .await
        .unwrap();
    let field = &table.schema().fields()[0];
    for (op, literals, expected) in [
        (PredicateOperator::Eq, vec![Datum::Int(7)], vec![0, 7]),
        (PredicateOperator::Eq, vec![Datum::Int(8)], vec![2]),
        (PredicateOperator::IsNotNull, vec![], vec![0, 2, 7]),
    ] {
        let matches = reader
            .query(op, &literals, field.data_type())
            .await
            .unwrap();
        assert_eq!(matches.into_iter().collect::<Vec<_>>(), expected);
    }
}
