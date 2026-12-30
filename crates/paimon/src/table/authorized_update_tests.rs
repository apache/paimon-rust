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

//! Mutation readers require an unrestricted, live whole-table REST grant.

use super::*;
use arrow_array::{ArrayRef, Int64Array};

const EVOLUTION_OPTIONS: &[(&str, &str)] = &[
    ("row-tracking.enabled", "true"),
    ("data-evolution.enabled", "true"),
    ("deletion-vectors.enabled", "true"),
];

#[tokio::test]
async fn transported_shard_plans_refresh_authorization_even_for_empty_workers() {
    for empty in [false, true] {
        for response in [None, Some(serde_json::json!({}))]
            .into_iter()
            .chain(restricted_responses().into_iter().map(Some))
        {
            let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
            fixture.append("seed", &[(1, "a", 10)], false).await;
            fixture.state.deny_query.store(false, Ordering::SeqCst);
            let plan = fixture
                .table
                .new_read_builder()
                .new_scan()
                .plan_all()
                .await
                .unwrap();
            let plan = if empty {
                plan.map_splits(|_| Ok(vec![])).unwrap()
            } else {
                plan
            };
            let requests = fixture.state.query_requests.load(Ordering::SeqCst);
            let allowed = response
                .as_ref()
                .is_some_and(|response| response == &serde_json::json!({}));
            if let Some(response) = response {
                *fixture.state.query_response.lock().await = response;
            } else {
                fixture.state.deny_query.store(true, Ordering::SeqCst);
            }
            let before = fixture
                .table
                .file_io()
                .list_status_recursive(fixture.table.location())
                .await
                .unwrap()
                .len();
            let mut update = fixture.table.new_write_builder().new_update().unwrap();
            update.with_plan(plan).unwrap();
            let result = update.new_shard_updater(0, 1, None).await;
            assert_eq!(result.is_ok(), allowed, "empty={empty}");
            assert!(fixture.state.query_requests.load(Ordering::SeqCst) > requests);
            assert_eq!(
                fixture
                    .table
                    .file_io()
                    .list_status_recursive(fixture.table.location())
                    .await
                    .unwrap()
                    .len(),
                before
            );
            if let Ok(mut shard) = result {
                let batches: Vec<RecordBatch> =
                    shard.arrow_reader().unwrap().try_collect().await.unwrap();
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    usize::from(!empty)
                );
                shard.close();
            }
        }
    }
}

#[tokio::test]
async fn predicate_delete_captures_the_rest_snapshot_once() {
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed", &[(1, "a", 10)], false).await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    fixture.state.snapshot_requests.store(0, Ordering::SeqCst);
    let messages = mutate(&fixture.table, "delete-predicate", Arc::default())
        .await
        .unwrap();
    assert_eq!(messages[0].check_from_snapshot, Some(1));
    assert_eq!(fixture.state.snapshot_requests.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn transported_row_id_plans_keep_the_rest_snapshot_after_concurrent_append() {
    for delete in [false, true] {
        let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
        fixture.append("seed", &[(1, "a", 10)], false).await;
        fixture.state.deny_query.store(false, Ordering::SeqCst);
        let plan = fixture
            .table
            .new_read_builder()
            .new_scan()
            .plan_all()
            .await
            .unwrap();
        assert_eq!(plan.snapshot_id(), Some(1));
        fixture.append("concurrent", &[(2, "a", 20)], false).await;
        let requests = fixture.state.query_requests.load(Ordering::SeqCst);
        let mut update = fixture.table.new_write_builder().new_update().unwrap();
        update.with_plan(plan).unwrap();
        let messages = if delete {
            update.delete_by_row_id(vec![0]).await.unwrap()
        } else {
            update
                .update_by_arrow_with_row_id(vec![row_update(0, 99)])
                .await
                .unwrap()
        };
        assert_eq!(messages[0].check_from_snapshot, Some(1));
        assert!(fixture.state.query_requests.load(Ordering::SeqCst) > requests);
        fixture
            .table
            .new_write_builder()
            .new_commit()
            .commit(messages)
            .await
            .unwrap();
        assert_eq!(
            fixture.stored_rows().await,
            if delete {
                vec![(2, "a".into(), 20)]
            } else {
                vec![(1, "a".into(), 99), (2, "a".into(), 20)]
            }
        );
        fixture
            .table
            .snapshot_manager()
            .delete_snapshot(1)
            .await
            .unwrap();
        let error = if delete {
            update.delete_by_row_id(vec![0]).await.unwrap_err()
        } else {
            update
                .update_by_arrow_with_row_id(vec![row_update(0, 100)])
                .await
                .unwrap_err()
        };
        assert!(matches!(
            error,
            crate::Error::SnapshotNotExist { snapshot_id: 1 }
        ));
    }
}

#[tokio::test]
async fn transported_row_id_plans_refresh_whole_table_authorization_without_snapshot_files() {
    for delete in [false, true] {
        for response in [None]
            .into_iter()
            .chain(restricted_responses().into_iter().map(Some))
        {
            let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
            fixture.append("seed", &[(1, "a", 10)], false).await;
            fixture.state.deny_query.store(false, Ordering::SeqCst);
            let plan = fixture
                .table
                .new_read_builder()
                .new_scan()
                .plan_all()
                .await
                .unwrap();
            let requests = fixture.state.query_requests.load(Ordering::SeqCst);
            if let Some(response) = response {
                *fixture.state.query_response.lock().await = response;
            } else {
                fixture.state.deny_query.store(true, Ordering::SeqCst);
            }
            let before = fixture
                .table
                .file_io()
                .list_status_recursive(fixture.table.location())
                .await
                .unwrap()
                .len();
            let mut update = fixture.table.new_write_builder().new_update().unwrap();
            update.with_plan(plan).unwrap();
            let result = if delete {
                update.delete_by_row_id(vec![0]).await
            } else {
                update
                    .update_by_arrow_with_row_id(vec![row_update(0, 99)])
                    .await
            };
            assert!(
                result.is_err(),
                "captured grant must not survive a policy change"
            );
            assert!(fixture.state.query_requests.load(Ordering::SeqCst) > requests);
            assert_eq!(
                fixture
                    .table
                    .file_io()
                    .list_status_recursive(fixture.table.location())
                    .await
                    .unwrap()
                    .len(),
                before
            );
        }
    }
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed", &[(1, "a", 10)], false).await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    let plan = fixture
        .table
        .new_read_builder()
        .new_scan()
        .plan_all()
        .await
        .unwrap();
    fixture
        .table
        .file_io()
        .delete_dir(&format!("{}/snapshot", fixture.table.location()))
        .await
        .unwrap();
    assert!(fixture
        .table
        .snapshot_manager()
        .get_snapshot(1)
        .await
        .is_err());
    let mut update = fixture.table.new_write_builder().new_update().unwrap();
    update.with_plan(plan).unwrap();
    let messages = update
        .update_by_arrow_with_row_id(vec![row_update(0, 99)])
        .await
        .unwrap();
    assert_eq!(messages[0].check_from_snapshot, Some(1));
    assert_eq!(
        update.delete_by_row_id(vec![0]).await.unwrap()[0].check_from_snapshot,
        Some(1)
    );
}

#[tokio::test]
async fn restricted_read_plans_cannot_be_repurposed_as_mutation_plans_after_policy_relaxes() {
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed", &[(1, "a", 10)], false).await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    *fixture.state.query_response.lock().await = restricted_responses().remove(0);
    let plan = fixture
        .table
        .new_read_builder()
        .new_scan()
        .plan()
        .await
        .unwrap();
    *fixture.state.query_response.lock().await = serde_json::json!({});
    let mut update = fixture.table.new_write_builder().new_update().unwrap();
    update.with_plan(plan).unwrap();
    let error = update
        .update_by_arrow_with_row_id(vec![row_update(0, 99)])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("filtered or masked read plan"));
    assert!(update
        .delete_by_row_id(vec![0])
        .await
        .unwrap_err()
        .to_string()
        .contains("filtered or masked read plan"));
}

fn row_update(row_id: i64, value: i32) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "_ROW_ID",
            Arc::new(Int64Array::from(vec![row_id])) as ArrayRef,
        ),
        ("value", Arc::new(Int32Array::from(vec![value])) as ArrayRef),
    ])
    .unwrap()
}

fn callback(calls: Arc<AtomicUsize>) -> UpdateAssignment {
    UpdateAssignment::Function(Arc::new(move |batches| {
        calls.fetch_add(1, Ordering::SeqCst);
        Ok(batches
            .iter()
            .map(|batch| Arc::new(Int32Array::from(vec![99; batch.num_rows()])) as ArrayRef)
            .collect())
    }))
}

async fn mutate(
    table: &Table,
    operation: &str,
    calls: Arc<AtomicUsize>,
) -> Result<Vec<CommitMessage>> {
    let mut update = table.new_write_builder().new_update()?;
    match operation {
        "direct" => {
            let mut writer = DataEvolutionWriter::new(table, vec!["value".into()])?;
            writer.add_matched_batch(row_update(0, 99))?;
            writer.prepare_commit().await
        }
        "row-id" => {
            update
                .update_by_arrow_with_row_id(vec![row_update(0, 99)])
                .await
        }
        "grouped" => {
            update
                .update_by_arrow_batches_with_row_id([
                    Ok(vec![row_update(0, 99)]),
                    Ok(vec![row_update(1, 98)]),
                ])
                .await
        }
        "incremental" => {
            let mut writer = update.new_update_by_row_id().await?;
            writer
                .update_columns(vec![row_update(0, 99)], vec!["value".into()])
                .await?;
            writer
                .update_columns(vec![row_update(1, 98)], vec!["value".into()])
                .await
        }
        "predicate" => {
            update
                .update_by_predicate(
                    None,
                    vec![("value".into(), callback(calls))],
                    vec!["value".into()],
                )
                .await
        }
        "upsert" => {
            update
                .upsert_by_arrow_with_key(
                    vec![batch(table, &[(1, "a", 99), (3, "a", 30)])],
                    vec!["id".into()],
                )
                .await
        }
        "delete" => update.delete_by_row_id(vec![0]).await,
        "delete-predicate" => {
            update
                .delete_by_predicate(Some(
                    crate::spec::PredicateBuilder::new(table.schema().fields())
                        .equal("id", Datum::Int(1))?,
                ))
                .await
        }
        "delete-partition" => {
            update
                .delete_by_predicate(Some(
                    crate::spec::PredicateBuilder::new(table.schema().fields())
                        .equal("p", Datum::String("a".into()))?,
                ))
                .await
        }
        "shard" => {
            update.with_update_type(vec!["value".into()])?;
            let fields = vec![table.schema().fields()[2].clone()];
            let mut shard = update.new_shard_updater(0, 1, Some(fields)).await?;
            let mut reader = shard.arrow_reader()?;
            while let Some(input) = reader.try_next().await? {
                let values = RecordBatch::try_from_iter([(
                    "value",
                    Arc::new(Int32Array::from(vec![99; input.num_rows()])) as ArrayRef,
                )])
                .unwrap();
                shard.update_by_arrow_batch(values).await?;
            }
            shard.prepare_commit().await
        }
        "merge" => {
            update
                .merge_into(
                    MergeSource::Batches(vec![batch(table, &[(1, "a", 99)])]),
                    vec![("id".into(), "id".into())],
                    vec![WhenMatched {
                        condition: None,
                        delete: false,
                        assignments: vec![(
                            "value".into(),
                            MergeAssignment::Value(callback(calls)),
                        )],
                    }],
                    vec![],
                )
                .await
        }
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn unrestricted_rest_grants_support_existing_mutation_apis() {
    for operation in [
        "direct",
        "row-id",
        "grouped",
        "incremental",
        "predicate",
        "upsert",
        "delete",
        "delete-predicate",
        "delete-partition",
        "shard",
        "merge",
    ] {
        let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
        // Two file groups ensure callbacks and original-row rewrites preserve
        // the grant when a plan is split into smaller physical read groups.
        fixture.append("seed-one", &[(1, "a", 10)], false).await;
        fixture.append("seed-two", &[(2, "a", 20)], false).await;
        fixture.state.deny_query.store(false, Ordering::SeqCst);
        let calls = Arc::new(AtomicUsize::new(0));
        let messages = mutate(&fixture.table, operation, calls.clone())
            .await
            .unwrap_or_else(|error| panic!("{operation}: {error}"));
        TableCommit::new(fixture.table.clone(), operation.into())
            .commit(messages)
            .await
            .unwrap();
        let mut expected = match operation {
            "delete" | "delete-predicate" => vec![(2, "a".into(), 20)],
            "delete-partition" => vec![],
            "grouped" | "incremental" => vec![(1, "a".into(), 99), (2, "a".into(), 98)],
            "predicate" | "shard" => vec![(1, "a".into(), 99), (2, "a".into(), 99)],
            _ => vec![(1, "a".into(), 99), (2, "a".into(), 20)],
        };
        if operation == "upsert" {
            expected.push((3, "a".into(), 30));
        }
        assert_eq!(fixture.stored_rows().await, expected, "{operation}");
        assert!(
            fixture.state.query_requests.load(Ordering::SeqCst) > 0,
            "{operation}"
        );
        if operation == "predicate" {
            assert_eq!(calls.load(Ordering::SeqCst), 2);
        }
        if operation == "merge" {
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }
}

#[tokio::test]
async fn local_index_builds_authorize_once_before_reading_any_shard() {
    for (kind, field) in [("btree", "id"), ("bitmap", "value"), ("full-text", "p")] {
        let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
        fixture.append("seed-one", &[(1, "a", 10)], false).await;
        fixture.append("seed-two", &[(2, "b", 20)], false).await;
        let mut builder = fixture.table.new_global_index_build_builder();
        builder.with_index_type(kind).with_index_column(field);
        builder.with_options(std::collections::HashMap::from([(
            "global-index.build.parallelism".into(),
            "2".into(),
        )]));
        let state = &fixture.state;
        let files = || {
            fixture
                .table
                .file_io()
                .list_status_recursive(fixture.table.location())
        };
        let before = files().await.unwrap().len();
        assert!(builder.build().await.is_err());
        state.deny_query.store(false, Ordering::SeqCst);
        for response in restricted_responses() {
            *state.query_response.lock().await = response;
            assert!(matches!(
                builder.build().await,
                Err(crate::Error::Unsupported { .. })
            ));
        }
        assert_eq!(files().await.unwrap().len(), before);
        *state.query_response.lock().await = serde_json::json!({});
        let requests = state.query_requests.load(Ordering::SeqCst);
        let messages = builder.build().await.unwrap();
        assert_eq!(state.query_requests.load(Ordering::SeqCst), requests + 1);
        assert_eq!(messages.len(), 2, "{kind}");
        assert!(messages.iter().all(|m| !m.new_index_files.is_empty()));
    }
}

#[tokio::test]
async fn full_text_plans_and_transported_shards_require_fresh_whole_table_grants() {
    assert_build_grants("full-text", "p").await;
}

#[tokio::test]
async fn scalar_plans_and_transported_shards_require_fresh_whole_table_grants() {
    assert_build_grants("bitmap", "value").await;
}

async fn assert_build_grants(kind: &str, column: &str) {
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed-one", &[(1, "a", 10)], false).await;
    fixture.append("seed-two", &[(2, "b", 20)], false).await;
    let table = &fixture.table;
    let state = &fixture.state;
    let mut builder = table.new_global_index_build_builder();
    builder.with_index_type(kind).with_index_column(column);
    let files = || table.file_io().list_status_recursive(table.location());
    let before = files().await.unwrap().len();
    assert!(builder.plan().await.is_err());
    state.deny_query.store(false, Ordering::SeqCst);
    let plan = builder.plan().await.unwrap();
    let shards: Vec<crate::table::GlobalIndexBuildShard> =
        serde_json::from_slice(&serde_json::to_vec(&plan.shards()).unwrap()).unwrap();
    assert_eq!(shards.len(), 2);

    state.deny_query.store(true, Ordering::SeqCst);
    let denied = builder.build_shard(&shards[0]).await.unwrap_err();
    let mut json = serde_json::to_value(&shards[0]).unwrap();
    json["context"]["index_type"] = "unknown".into();
    let unknown = serde_json::from_value(json).unwrap();
    let requests = state.query_requests.load(Ordering::SeqCst);
    let error = builder.build_shard(&unknown).await.unwrap_err();
    assert_eq!(state.query_requests.load(Ordering::SeqCst), requests + 1);
    assert_eq!(error.to_string(), denied.to_string());

    state.deny_query.store(false, Ordering::SeqCst);
    for response in restricted_responses() {
        *state.query_response.lock().await = response;
        assert!(matches!(
            builder.plan().await,
            Err(crate::Error::Unsupported { .. })
        ));
        assert!(matches!(
            builder.build_shard(&shards[0]).await,
            Err(crate::Error::Unsupported { .. })
        ));
    }
    *state.query_response.lock().await = serde_json::json!({});
    let mut json = serde_json::to_value(&shards[0]).unwrap();
    json["shard"]["bucket_path"] = "memory:/unrelated".into();
    let changed = serde_json::from_value(json).unwrap();
    let error = builder.build_shard(&changed).await.unwrap_err();
    assert!(
        error.to_string().contains("does not match its snapshot"),
        "{error}"
    );
    assert_eq!(files().await.unwrap().len(), before);

    for shard in &shards {
        let requests = state.query_requests.load(Ordering::SeqCst);
        let messages = builder.build_shard(shard).await.unwrap();
        assert_eq!(state.query_requests.load(Ordering::SeqCst), requests + 1);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_index_files[0].index_type, kind);
    }
}

#[tokio::test]
async fn transported_scalar_shards_verify_the_clipped_range_and_column_sidecars() {
    use crate::spec::BlobType;
    use arrow_array::LargeBinaryArray;

    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("payload", DataType::Blob(BlobType::new()))
        .option("query-auth.enabled", "true")
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .build()
        .unwrap();
    let fixture = RestTable::from_schema(schema).await;
    let table = &fixture.table;
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from_iter_values(0..4)) as ArrayRef,
        ),
        (
            "payload",
            Arc::new(LargeBinaryArray::from(vec![Some(b"data".as_slice()); 4])) as ArrayRef,
        ),
    ])
    .unwrap();
    let mut messages = fixture.prepare_batch("seed", batch).await;
    // Put the sidecar first in the manifest. Scalar shards order the normal file first.
    let files = &mut messages[0].new_files;
    for file in files.iter_mut() {
        file.first_row_id = Some(0);
    }
    files.sort_by_key(|file| !file.file_name.ends_with(".blob"));
    table
        .new_write_builder()
        .with_commit_user("seed")
        .unwrap()
        .try_new_commit()
        .unwrap()
        .commit(messages)
        .await
        .unwrap();
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    let plan = table
        .new_global_index_build_builder()
        .with_index_column("id")
        .with_options(std::collections::HashMap::from([(
            "fields.id.index-options".into(),
            r#"{"sorted-index.records-per-file":2}"#.into(),
        )]))
        .plan()
        .await
        .unwrap();
    let shards = plan.shards();
    assert_eq!(shards.len(), 2);
    assert_eq!(shards[1].row_range(), RowRange::new(2, 3));
    let json = serde_json::to_value(&shards[1]).unwrap();
    let files = json["shard"]["files"].as_array().unwrap();
    assert_eq!(files.len(), 2);
    assert!(files[1]["_FILE_NAME"].as_str().unwrap().ends_with(".blob"));

    let worker = table.new_global_index_build_builder();
    let outputs = || table.file_io().list_status_recursive(table.location());
    let before = outputs().await.unwrap().len();
    let mut reordered = json.clone();
    reordered["shard"]["files"]
        .as_array_mut()
        .unwrap()
        .reverse();
    let mut missing = json.clone();
    missing["shard"]["files"].as_array_mut().unwrap().pop();
    let mut extended = json.clone();
    extended["shard"]["row_range_end"] = 4.into();
    for invalid in [reordered, missing, extended] {
        let shard = serde_json::from_value(invalid).unwrap();
        let error = worker.build_shard(&shard).await.unwrap_err();
        assert!(
            error.to_string().contains("does not match its snapshot"),
            "{error}"
        );
    }
    assert_eq!(outputs().await.unwrap().len(), before);
    let valid = serde_json::from_value(json).unwrap();
    let built = worker.build_shard(&valid).await.unwrap();
    assert_eq!(built[0].new_index_files[0].row_count, 2);
}

#[tokio::test]
async fn vector_index_builds_authorize_local_reads_and_each_transported_shard() {
    use crate::spec::{ArrayType, FloatType};
    use arrow_array::builder::{Float32Builder, ListBuilder};

    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("p", DataType::VarChar(VarCharType::string_type()))
        .column("value", DataType::Int(IntType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .partition_keys(vec!["p"])
        .option("query-auth.enabled", "true")
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("global-index.enabled", "true")
        .option("global-index.row-count-per-shard", "2")
        .option("ivf-flat.dimension", "2")
        .option("ivf-flat.nlist", "1")
        .build()
        .unwrap();
    let fixture = RestTable::from_schema(schema).await;
    let table = &fixture.table;
    let state = &fixture.state;
    let mut builder = table.new_global_index_build_builder();
    builder
        .with_index_type("ivf-flat")
        .with_index_column("embedding");
    assert!(builder.plan().await.is_err());
    assert!(builder.build().await.is_err());

    let fields = crate::arrow::build_target_arrow_schema(table.schema().fields()).unwrap();
    let arrow_schema::DataType::List(element) = fields.field(3).data_type() else {
        unreachable!()
    };
    let mut vectors = ListBuilder::new(Float32Builder::new()).with_field(element.clone());
    for i in 0..4 {
        vectors.values().append_slice(&[i as f32, 1.0]);
        vectors.append(true);
    }
    let batch = RecordBatch::try_new(
        fields,
        vec![
            Arc::new(Int32Array::from_iter_values(0..4)),
            Arc::new(StringArray::from(vec!["a"; 4])),
            Arc::new(Int32Array::from_iter_values(10..14)),
            Arc::new(vectors.finish()),
        ],
    )
    .unwrap();
    let messages = fixture.prepare_batch("seed", batch).await;
    table
        .new_write_builder()
        .with_commit_user("seed")
        .unwrap()
        .try_new_commit()
        .unwrap()
        .commit(messages)
        .await
        .unwrap();
    state.deny_query.store(false, Ordering::SeqCst);
    let plan = builder.plan().await.unwrap();
    let shards = plan.shards();
    assert_eq!(shards.len(), 2);
    let mut json = serde_json::to_value(&shards[0]).unwrap();
    let shard = serde_json::from_value(json.clone()).unwrap();
    let files = || table.file_io().list_status_recursive(table.location());
    let before = files().await.unwrap().len();
    state.deny_query.store(true, Ordering::SeqCst);
    assert!(builder.build_shard(&shard).await.is_err());
    state.deny_query.store(false, Ordering::SeqCst);
    for response in restricted_responses() {
        *state.query_response.lock().await = response;
        assert!(builder.plan().await.is_err());
        assert!(builder.build().await.is_err());
        assert!(builder.build_shard(&shard).await.is_err());
    }
    *state.query_response.lock().await = serde_json::json!({});
    json["shard"]["bucket_path"] = serde_json::json!("memory:/unrelated");
    let changed = serde_json::from_value(json).unwrap();
    assert!(builder
        .build_shard(&changed)
        .await
        .unwrap_err()
        .to_string()
        .contains("does not match its snapshot"));
    assert_eq!(files().await.unwrap().len(), before);
    let requests = state.query_requests.load(Ordering::SeqCst);
    assert_eq!(builder.build_shard(&shard).await.unwrap().len(), 1);
    assert_eq!(builder.build_shard(&shards[1]).await.unwrap().len(), 1);
    assert_eq!(builder.build().await.unwrap().len(), 2);
    assert_eq!(state.query_requests.load(Ordering::SeqCst), requests + 3);
    builder.with_options(std::collections::HashMap::from([
        ("ivf-flat.sharding".into(), "centroid".into()),
        ("ivf-flat.centroid.nlist".into(), "1".into()),
        ("ivf-flat.metric".into(), "l2".into()),
    ]));
    assert_eq!(builder.build().await.unwrap().len(), 1);
}

fn restricted_responses() -> Vec<serde_json::Value> {
    vec![
        serde_json::json!({"filter": [serde_json::json!({
            "kind": "LEAF", "transform": {"name": "FIELD_REF", "fieldRef": {
                "index": 0, "name": "id", "type": "INT"
            }}, "function": "EQUAL", "literals": [1]
        }).to_string()]}),
        // Even an identity mask is a server restriction; accepting it here
        // would allow a future nonidentity mask to corrupt unmatched rows.
        serde_json::json!({"columnMasking": {"value": serde_json::json!({
            "name": "FIELD_REF", "fieldRef": {"index": 2, "name": "value", "type": "INT"}
        }).to_string()}}),
        // Ordinary reads ignore masks on hidden system fields. A mutation
        // requires the original whole-table response to be unrestricted too.
        serde_json::json!({"columnMasking": {"_ROW_ID": serde_json::json!({
            "name": "FIELD_REF", "fieldRef": {"index": 2, "name": "value", "type": "INT"}
        }).to_string()}}),
    ]
}

#[tokio::test]
async fn restricted_or_denied_mutations_never_evaluate_callbacks_or_stage_files() {
    for operation in [
        "direct",
        "row-id",
        "grouped",
        "incremental",
        "predicate",
        "upsert",
        "delete",
        "delete-predicate",
        "delete-partition",
        "shard",
        "merge",
    ] {
        for response in [None]
            .into_iter()
            .chain(restricted_responses().into_iter().map(Some))
        {
            let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
            fixture.append("seed", &[(1, "a", 10)], false).await;
            if let Some(response) = response {
                fixture.state.deny_query.store(false, Ordering::SeqCst);
                *fixture.state.query_response.lock().await = response;
            }
            let before = fixture
                .table
                .file_io()
                .list_status_recursive(fixture.table.location())
                .await
                .unwrap()
                .len();
            let calls = Arc::new(AtomicUsize::new(0));
            assert!(
                mutate(&fixture.table, operation, calls.clone())
                    .await
                    .is_err(),
                "{operation}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 0, "{operation}");
            assert_eq!(
                fixture
                    .table
                    .file_io()
                    .list_status_recursive(fixture.table.location())
                    .await
                    .unwrap()
                    .len(),
                before,
                "{operation}"
            );
            assert_eq!(fixture.stored_rows().await, vec![(1, "a".into(), 10)]);
            assert!(
                fixture.state.query_requests.load(Ordering::SeqCst) > 0,
                "{operation}"
            );
        }
    }
}

#[tokio::test]
async fn empty_target_does_not_bypass_mutation_authorization() {
    for operation in [
        "direct",
        "row-id",
        "predicate",
        "upsert",
        "delete",
        "delete-predicate",
        "delete-partition",
        "shard",
        "merge",
    ] {
        let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
        let calls = Arc::new(AtomicUsize::new(0));
        assert!(
            mutate(&fixture.table, operation, calls.clone())
                .await
                .is_err(),
            "{operation}"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(
            fixture.state.query_requests.load(Ordering::SeqCst) > 0,
            "{operation}"
        );
        assert_eq!(fixture.state.commit_requests.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn assembled_handles_cannot_mutate_or_replay_a_live_grant() {
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed", &[(1, "a", 10)], false).await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    let forged = Table::new(
        fixture.table.file_io().clone(),
        fixture.table.identifier().clone(),
        fixture.table.location().into(),
        fixture.table.schema().clone(),
        None,
    );
    let calls = Arc::new(AtomicUsize::new(0));
    for operation in [
        "direct",
        "row-id",
        "predicate",
        "upsert",
        "delete",
        "shard",
        "merge",
    ] {
        assert!(
            mutate(&forged, operation, calls.clone()).await.is_err(),
            "{operation}"
        );
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        fixture.state.query_requests.load(Ordering::SeqCst),
        0,
        "an assembled handle must be refused before contacting the catalog"
    );
    assert_eq!(fixture.stored_rows().await, vec![(1, "a".into(), 10)]);

    let plan = fixture
        .table
        .new_read_builder()
        .new_scan()
        .plan_all()
        .await
        .unwrap();
    let mut builder = fixture.table.new_read_builder();
    builder.with_projection(&["_ROW_ID"]).unwrap();
    assert!(
        builder.new_read().unwrap().to_arrow(plan.splits()).is_err(),
        "whole-table grants do not expose system fields through public readers"
    );
    assert!(
        TableRead::new(&forged, vec![crate::spec::row_id_data_field()], vec![])
            .for_update()
            .to_arrow(plan.splits())
            .is_err(),
        "internal mutation readers cannot replay a live grant on a forged handle"
    );
}

#[tokio::test]
async fn only_unrestricted_live_grants_allow_internal_row_id_reads() {
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed", &[(1, "a", 10)], false).await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    let mut builder = fixture.table.new_read_builder();
    builder.with_projection(&["_ROW_ID"]).unwrap();
    let read = builder.new_read().unwrap().for_update();
    for response in restricted_responses() {
        *fixture.state.query_response.lock().await = response;
        // Ordinary reads may plan restricted splits, but their grant cannot
        // be repurposed to authorize a physical-row mutation read.
        let plan = fixture
            .table
            .new_read_builder()
            .new_scan()
            .plan()
            .await
            .unwrap();
        assert!(read.to_arrow(plan.splits()).is_err());

        // A MERGE source can project only user columns. It still cannot
        // consume an ordinary restricted plan, even after policy relaxation.
        let source = fixture
            .table
            .new_read_builder()
            .new_read()
            .unwrap()
            .for_update();
        assert!(source.authorize_splits(plan.splits()).await.is_err());
        assert!(source.to_arrow(plan.splits()).is_err());
        let replay: Vec<DataSplit> =
            serde_json::from_slice(&serde_json::to_vec(plan.splits()).unwrap()).unwrap();
        *fixture.state.query_response.lock().await = serde_json::json!({});
        assert!(source.authorize_splits(&replay).await.is_err());
    }
    *fixture.state.query_response.lock().await = serde_json::json!({});
    let plan = fixture
        .table
        .new_read_builder()
        .new_scan()
        .plan_all()
        .await
        .unwrap();
    let serialized = serde_json::to_vec(plan.splits()).unwrap();
    let replay: Vec<DataSplit> = serde_json::from_slice(&serialized).unwrap();
    assert!(
        read.to_arrow(&replay).is_err(),
        "serialized metadata drops the live grant"
    );
}

#[tokio::test]
async fn merge_workers_refresh_whole_table_authorization_before_reading_row_ids() {
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed", &[(1, "a", 10)], false).await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    let mut builder = fixture.table.new_read_builder();
    builder.with_projection(&["_ROW_ID", "id"]).unwrap();
    builder.for_update();
    assert!(builder.new_stream_scan().is_err());
    let changes = builder.new_incremental_scan(crate::table::IncrementalScanMode::Delta, 0, 1);
    assert!(changes.plan().await.is_err());
    assert!(changes.plan_combined().await.is_err());
    let plan = builder.new_scan().plan().await.unwrap();
    assert_eq!(
        builder.new_scan().plan_all().await.unwrap().snapshot_id(),
        plan.snapshot_id()
    );
    let serialized = serde_json::to_vec(plan.splits()).unwrap();
    let replay: Vec<DataSplit> = serde_json::from_slice(&serialized).unwrap();
    let read = builder.new_read().unwrap();
    let restored = read.authorize_splits(&replay).await.unwrap();
    let batches: Vec<_> = read
        .to_arrow(&restored)
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches[0].num_rows(), 1);
    assert_eq!(batches[0].schema().field(0).name(), "_ROW_ID");
    let mut ordinary = fixture.table.new_read_builder();
    ordinary.with_projection(&["_ROW_ID", "id"]).unwrap();
    assert!(ordinary.new_read().unwrap().to_arrow(&restored).is_err());

    for response in restricted_responses() {
        *fixture.state.query_response.lock().await = response;
        assert!(read.authorize_splits(&replay).await.is_err());
        assert!(builder.new_scan().plan().await.is_err());
    }
    fixture.state.deny_query.store(true, Ordering::SeqCst);
    assert!(read.authorize_splits(&replay).await.is_err());
    assert!(read.authorize_splits(&[]).await.is_err());
}

#[tokio::test]
async fn authorized_rewrites_preserve_physical_rows_hidden_by_deletion_vectors() {
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture
        .append("seed", &[(1, "a", 10), (2, "a", 20)], false)
        .await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    let update = fixture.table.new_write_builder().new_update().unwrap();
    let deleted = update.delete_by_row_id(vec![0]).await.unwrap();
    TableCommit::new(fixture.table.clone(), "delete".into())
        .commit(deleted)
        .await
        .unwrap();
    let changed = update
        .update_by_arrow_with_row_id(vec![row_update(1, 99)])
        .await
        .unwrap();
    TableCommit::new(fixture.table.clone(), "update".into())
        .commit(changed)
        .await
        .unwrap();
    assert_eq!(fixture.stored_rows().await, vec![(2, "a".into(), 99)]);
}

#[tokio::test]
async fn authorized_empty_targets_allow_insert_only_upsert_and_merge() {
    for operation in ["upsert", "merge"] {
        let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
        fixture.state.deny_query.store(false, Ordering::SeqCst);
        let update = fixture.table.new_write_builder().new_update().unwrap();
        let source = vec![batch(&fixture.table, &[(1, "a", 10)])];
        let messages = if operation == "upsert" {
            update
                .upsert_by_arrow_with_key(source, vec!["id".into()])
                .await
                .unwrap()
        } else {
            update
                .merge_into(
                    MergeSource::Batches(source),
                    vec![("id".into(), "id".into())],
                    vec![],
                    vec![WhenNotMatched {
                        condition: None,
                        assignments: ["id", "p", "value"]
                            .into_iter()
                            .map(|name| (name.into(), MergeAssignment::SourceColumn(name.into())))
                            .collect(),
                    }],
                )
                .await
                .unwrap()
        };
        TableCommit::new(fixture.table.clone(), operation.into())
            .commit(messages)
            .await
            .unwrap();
        assert_eq!(fixture.stored_rows().await, vec![(1, "a".into(), 10)]);
        assert!(fixture.state.query_requests.load(Ordering::SeqCst) > 0);
    }
}

#[tokio::test]
async fn mutation_metadata_predicates_match_unguarded_and_authorized_rows() {
    for guarded in [false, true] {
        for column in ["_ROW_ID", "_SEQUENCE_NUMBER"] {
            for delete in [false, true] {
                let mut options = EVOLUTION_OPTIONS.to_vec();
                options.push(("query-auth.enabled", if guarded { "true" } else { "false" }));
                let fixture = RestTable::new(false, &options).await;
                fixture
                    .append("seed-one", &[(1, "a", 10), (2, "a", 20)], false)
                    .await;
                fixture.append("seed-two", &[(3, "a", 30)], false).await;
                fixture.state.deny_query.store(false, Ordering::SeqCst);
                if column == "_SEQUENCE_NUMBER" {
                    // A partial-column rewrite changes the logical group's
                    // sequence metadata, including its unchanged rows.
                    let messages = fixture
                        .table
                        .new_write_builder()
                        .new_update()
                        .unwrap()
                        .update_by_arrow_with_row_id(vec![row_update(0, 88)])
                        .await
                        .unwrap();
                    TableCommit::new(fixture.table.clone(), "seed-partial".into())
                        .commit(messages)
                        .await
                        .unwrap();
                }
                let plan = fixture
                    .table
                    .new_read_builder()
                    .new_scan()
                    .plan_all()
                    .await
                    .unwrap();
                let first = plan
                    .splits()
                    .iter()
                    .flat_map(DataSplit::data_files)
                    .filter(|file| file.first_row_id == Some(0))
                    .max_by_key(|file| file.max_sequence_number)
                    .unwrap();
                let literal = if column == "_ROW_ID" {
                    0
                } else {
                    first.max_sequence_number
                };
                let fields = fixture.table.schema().fields_with_read_metadata();
                let predicate = crate::spec::PredicateBuilder::new(&fields)
                    .equal(column, Datum::Long(literal))
                    .unwrap();
                let calls = Arc::new(AtomicUsize::new(0));
                let update = fixture.table.new_write_builder().new_update().unwrap();
                let messages = if delete {
                    update.delete_by_predicate(Some(predicate)).await
                } else {
                    update
                        .update_by_predicate(
                            Some(predicate),
                            vec![("value".into(), callback(calls.clone()))],
                            vec!["value".into()],
                        )
                        .await
                }
                .unwrap_or_else(|error| {
                    panic!("guarded={guarded}, column={column}, delete={delete}: {error}")
                });
                TableCommit::new(fixture.table.clone(), "metadata-predicate".into())
                    .commit(messages)
                    .await
                    .unwrap();
                let expected = match (delete, column) {
                    (true, "_SEQUENCE_NUMBER") => vec![(3, "a".into(), 30)],
                    (false, "_SEQUENCE_NUMBER") => vec![
                        (1, "a".into(), 99),
                        (2, "a".into(), 99),
                        (3, "a".into(), 30),
                    ],
                    (true, _) => vec![(2, "a".into(), 20), (3, "a".into(), 30)],
                    (false, _) => vec![
                        (1, "a".into(), 99),
                        (2, "a".into(), 20),
                        (3, "a".into(), 30),
                    ],
                };
                assert_eq!(fixture.stored_rows().await, expected);
                assert_eq!(calls.load(Ordering::SeqCst), usize::from(!delete));
            }
        }
    }
}

#[tokio::test]
async fn mutation_metadata_predicates_preserve_restricted_and_public_read_guards() {
    for column in ["_ROW_ID", "_SEQUENCE_NUMBER"] {
        for response in [None]
            .into_iter()
            .chain(restricted_responses().into_iter().map(Some))
        {
            let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
            fixture.append("seed", &[(1, "a", 10)], false).await;
            if let Some(response) = response {
                fixture.state.deny_query.store(false, Ordering::SeqCst);
                *fixture.state.query_response.lock().await = response;
            }
            let predicate = crate::spec::PredicateBuilder::new(
                &fixture.table.schema().fields_with_read_metadata(),
            )
            .equal(column, Datum::Long(0))
            .unwrap();
            let before = fixture
                .table
                .file_io()
                .list_status_recursive(fixture.table.location())
                .await
                .unwrap()
                .len();
            let calls = Arc::new(AtomicUsize::new(0));
            let update = fixture.table.new_write_builder().new_update().unwrap();
            assert!(update
                .update_by_predicate(
                    Some(predicate.clone()),
                    vec![("value".into(), callback(calls.clone()))],
                    vec!["value".into()]
                )
                .await
                .is_err());
            assert!(update.delete_by_predicate(Some(predicate)).await.is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                fixture
                    .table
                    .file_io()
                    .list_status_recursive(fixture.table.location())
                    .await
                    .unwrap()
                    .len(),
                before
            );
            assert!(fixture.state.query_requests.load(Ordering::SeqCst) > 0);
        }
    }
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed", &[(1, "a", 10)], false).await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    for column in ["_ROW_ID", "_SEQUENCE_NUMBER"] {
        let mut builder = fixture.table.new_read_builder();
        builder.with_filter(
            crate::spec::PredicateBuilder::new(&fixture.table.schema().fields_with_read_metadata())
                .equal(column, Datum::Long(0))
                .unwrap(),
        );
        assert!(builder.new_scan().plan().await.is_err());
        assert!(builder.new_scan().plan_all().await.is_err());
    }
    assert!(fixture
        .table
        .new_read_builder()
        .new_scan()
        .with_row_ranges(vec![super::super::RowRange::new(0, 0)])
        .plan_all()
        .await
        .is_err());
    assert_eq!(fixture.state.query_requests.load(Ordering::SeqCst), 0);
    let plan = fixture
        .table
        .new_read_builder()
        .new_scan()
        .plan_all()
        .await
        .unwrap();
    // The internal marker allows canonical _ROW_ID output only. A forged
    // field identity or other metadata output cannot reuse the grant.
    for field in [
        crate::spec::row_id_data_field(),
        crate::spec::sequence_number_data_field(),
        crate::spec::DataField::new(
            0,
            "_ROW_ID".into(),
            crate::spec::row_id_data_field().data_type().clone(),
        ),
    ] {
        let read = super::super::TableRead::new(&fixture.table, vec![field.clone()], Vec::new());
        assert!(read.clone().to_arrow(plan.splits()).is_err());
        if field != crate::spec::row_id_data_field() {
            assert!(read.for_update().to_arrow(plan.splits()).is_err());
        }
    }
}

#[tokio::test]
async fn mutation_metadata_predicates_reject_forged_field_indices_and_types() {
    let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
    fixture.append("seed", &[(1, "a", 10)], false).await;
    fixture.state.deny_query.store(false, Ordering::SeqCst);
    let fields = fixture.table.schema().fields_with_read_metadata();
    let before = fixture
        .table
        .file_io()
        .list_status_recursive(fixture.table.location())
        .await
        .unwrap()
        .len();
    for column in ["_ROW_ID", "_SEQUENCE_NUMBER"] {
        for invalid_type in [false, true] {
            let mut predicate = crate::spec::PredicateBuilder::new(&fields)
                .equal(column, Datum::Long(0))
                .unwrap();
            if let crate::spec::Predicate::Leaf {
                index, data_type, ..
            } = &mut predicate
            {
                if invalid_type {
                    *data_type = DataType::Int(IntType::new());
                } else {
                    *index = 0;
                }
            } else {
                unreachable!()
            }
            let calls = Arc::new(AtomicUsize::new(0));
            let update = fixture.table.new_write_builder().new_update().unwrap();
            assert!(update
                .update_by_predicate(
                    Some(predicate.clone()),
                    vec![("value".into(), callback(calls.clone()))],
                    vec!["value".into()]
                )
                .await
                .is_err());
            assert!(update.delete_by_predicate(Some(predicate)).await.is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        }
    }
    assert_eq!(
        fixture
            .table
            .file_io()
            .list_status_recursive(fixture.table.location())
            .await
            .unwrap()
            .len(),
        before
    );
}

#[tokio::test]
async fn mutation_metadata_predicates_preserve_mixed_row_id_residuals() {
    for delete in [false, true] {
        let fixture = RestTable::new(false, EVOLUTION_OPTIONS).await;
        fixture
            .append("seed", &[(1, "a", 10), (2, "a", 20)], false)
            .await;
        fixture.state.deny_query.store(false, Ordering::SeqCst);
        let fields = fixture.table.schema().fields_with_read_metadata();
        let pb = crate::spec::PredicateBuilder::new(&fields);
        // This OR cannot become a row-range-only selection. The metadata
        // operand must survive whole-table authorization and exact filtering.
        let predicate = crate::spec::Predicate::or(vec![
            pb.equal("_ROW_ID", Datum::Long(0)).unwrap(),
            pb.equal("id", Datum::Int(999)).unwrap(),
        ]);
        let calls = Arc::new(AtomicUsize::new(0));
        let update = fixture.table.new_write_builder().new_update().unwrap();
        let messages = if delete {
            update.delete_by_predicate(Some(predicate)).await
        } else {
            update
                .update_by_predicate(
                    Some(predicate),
                    vec![("value".into(), callback(calls.clone()))],
                    vec!["value".into()],
                )
                .await
        }
        .unwrap();
        TableCommit::new(fixture.table.clone(), "mixed-metadata-predicate".into())
            .commit(messages)
            .await
            .unwrap();
        assert_eq!(
            fixture.stored_rows().await,
            if delete {
                vec![(2, "a".into(), 20)]
            } else {
                vec![(1, "a".into(), 99), (2, "a".into(), 20)]
            }
        );
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(!delete));
    }
}
