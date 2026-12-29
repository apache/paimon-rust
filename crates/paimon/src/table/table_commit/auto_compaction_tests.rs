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

use super::auto_index_tests::latest;
use super::*;
use crate::spec::{IntType, Schema as TableSchemaBuilder, TableSchema};
use crate::table::maintenance_test_utils::{table as counted_table, MetadataIo};
use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use std::sync::Mutex;

async fn pk_table(retries: &str, dv: bool) -> (Table, Arc<MetadataIo>) {
    let schema = TableSchemaBuilder::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .primary_key(["id"])
        .option("bucket", "2")
        .option("changelog-producer", "lookup")
        .option("deletion-vectors.enabled", dv.to_string())
        .option("commit.min-retry-wait", "0 ms")
        .option("commit.max-retry-wait", "0 ms")
        .option("commit.max-retries", retries)
        .build()
        .unwrap();
    counted_table(TableSchema::new(0, &schema)).await
}

async fn stage(table: &Table, bucket: i32, id: i32, overwrite: bool) -> Vec<CommitMessage> {
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(vec![id])) as ArrayRef),
        (
            "value",
            Arc::new(Int32Array::from(vec![id * 10])) as ArrayRef,
        ),
    ])
    .unwrap();
    let builder = table.new_write_builder();
    let builder = if overwrite {
        builder.with_overwrite()
    } else {
        builder
    };
    let mut write = builder.new_write().unwrap();
    write.write_arrow(&[batch], Some(bucket)).await.unwrap();
    write.prepare_commit().await.unwrap()
}

async fn append_only(table: &Table, bucket: i32, id: i32) {
    let other = table.copy_with_options(HashMap::from([("write-only".into(), "true".into())]));
    TableCommit::new(other.clone(), "append-only".into())
        .commit(stage(&other, bucket, id, false).await)
        .await
        .unwrap();
}

#[tokio::test]
async fn unrelated_append_during_execution_does_not_require_a_retry() {
    let (table, counter) = pk_table("0", true).await;
    let commit = TableCommit::new(table.clone(), "writer".into());
    let input = stage(&table, 0, 1, false).await;
    let path =
        input[0].new_files[0].data_file_path(&commit.bucket_path(&input[0].partition, 0).unwrap());
    counter.watch(vec![path]);
    let paused = counter.pause_watched_reads();
    let (outcome, _) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(commit.commit_with_identifier(input, 7), async {
            paused.started.acquire().await.unwrap().forget();
            assert_eq!(latest(&table).await.id(), 1);
            counter.watch(vec![]);
            append_only(&table, 1, 1001).await;
            paused.release.add_permits(1);
        })
    })
    .await
    .unwrap();
    outcome.unwrap();
    let compact = latest(&table).await;
    assert_eq!(compact.id(), 3);
    assert_eq!(compact.commit_kind(), &CommitKind::COMPACT);
    assert_eq!(compact.total_record_count(), Some(2));
    assert_eq!(compact.changelog_record_count(), Some(1));
}

enum Race {
    Overwrite,
    IndexOnlyOverwrite,
    CompactSameBucket,
    CompactOtherBucket,
    CompactThenAppend,
    ErrorAfterOtherAppend,
    RejectThenError,
    LostResponse,
}

struct Publisher {
    table: Table,
    race: Race,
    outputs: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl SnapshotCommit for Publisher {
    async fn commit(
        &self,
        _: Option<&str>,
        snapshot: &Snapshot,
        _: &str,
        _: &[PartitionStatistics],
    ) -> Result<bool> {
        if snapshot.commit_kind() == &CommitKind::COMPACT {
            let other = TableCommit::new(self.table.clone(), "other".into());
            let delta = other.read_delta_entries(None, snapshot).await?;
            let added = delta.iter().find(|e| *e.kind() == FileKind::Add).unwrap();
            let path = added
                .file()
                .data_file_path(&other.bucket_path(added.partition(), added.bucket())?);
            let attempt = {
                let mut outputs = self.outputs.lock().unwrap();
                outputs.push(path);
                outputs.len()
            };
            let error = || crate::Error::UnexpectedError {
                message: "injected publication error".into(),
                source: None,
            };
            match (&self.race, attempt) {
                (Race::Overwrite, 1) => {
                    // Leave the overwrite's L0 file pending while the append retries.
                    let raw = self
                        .table
                        .copy_with_options(HashMap::from([("write-only".into(), "true".into())]));
                    TableCommit::new(raw.clone(), "overwrite".into())
                        .overwrite_with_identifier(stage(&raw, 0, 2, true).await, None, 17)
                        .await?;
                    return Ok(false);
                }
                (Race::IndexOnlyOverwrite, 1) => {
                    let input = delta
                        .iter()
                        .find(|e| *e.kind() == FileKind::Delete)
                        .unwrap();
                    let mut message = CommitMessage::new(input.partition().to_vec(), 0, vec![]);
                    message.new_index_files.push(
                        crate::table::deletion_vector_index::write_bucket(
                            &self.table,
                            input.partition(),
                            0,
                            [(input.file().file_name.clone(), [0].into_iter().collect())]
                                .into_iter()
                                .collect(),
                        )
                        .await?,
                    );
                    other.commit(vec![message]).await?;
                    return Ok(false);
                }
                (
                    Race::CompactSameBucket | Race::CompactOtherBucket | Race::CompactThenAppend,
                    1,
                ) => {
                    let bucket = i32::from(matches!(self.race, Race::CompactOtherBucket));
                    let messages = stage(&self.table, bucket, 2, false).await;
                    // Run the competing writer on its own task so two complete
                    // compaction pipelines do not share one nested call stack.
                    // Wait for publication before reporting the conflict.
                    tokio::spawn(async move { other.commit(messages).await })
                        .await
                        .unwrap()?;
                    if matches!(self.race, Race::CompactThenAppend) {
                        append_only(&self.table, 0, 3).await;
                    }
                    return Ok(false);
                }
                (Race::ErrorAfterOtherAppend, 1) => {
                    append_only(&self.table, 1, 1001).await;
                    return Err(error());
                }
                (Race::RejectThenError, 1) => {
                    append_only(&self.table, 1, 1001).await;
                    return Ok(false);
                }
                (Race::RejectThenError, 2) => return Err(error()),
                (Race::LostResponse, 1) => {
                    assert!(
                        self.table
                            .snapshot_manager()
                            .commit_snapshot(snapshot)
                            .await?
                    );
                    return Err(error());
                }
                _ => {}
            }
        }
        self.table
            .snapshot_manager()
            .commit_snapshot(snapshot)
            .await
    }
}

async fn race(table: &Table, race: Race) -> (Result<()>, Vec<String>) {
    let publisher = Arc::new(Publisher {
        table: table.clone(),
        race,
        outputs: Mutex::new(vec![]),
    });
    let mut commit = TableCommit::new(table.clone(), "writer".into());
    commit.snapshot_commit = publisher.clone();
    let result = commit
        .commit_with_identifier(stage(table, 0, 1, false).await, 7)
        .await;
    let outputs = publisher.outputs.lock().unwrap().clone();
    (result, outputs)
}

#[tokio::test]
async fn append_must_not_emit_lookup_changes_for_a_competing_overwrite() {
    let (table, _) = pk_table("1", false).await;
    let (result, outputs) = race(&table, Race::Overwrite).await;
    assert!(result.unwrap_err().to_string().contains("OVERWRITE"));
    assert_eq!(outputs.len(), 1);
    let last = latest(&table).await;
    assert_eq!(last.commit_kind(), &CommitKind::OVERWRITE);
    assert_eq!(last.changelog_record_count(), None);
    assert!(!table.file_io().exists(&outputs[0]).await.unwrap());
    TableCommit::new(table.clone(), "writer".into())
        .recover_maintenance_after_write(7, &CommitKind::APPEND)
        .await
        .unwrap();
    assert_eq!(latest(&table).await, last);
}

#[tokio::test]
async fn retry_reuses_prepared_files_after_unrelated_changes() {
    for race_kind in [Race::ErrorAfterOtherAppend, Race::CompactOtherBucket] {
        let (table, _) = pk_table("1", true).await;
        let (result, outputs) = race(&table, race_kind).await;
        result.unwrap();
        assert_eq!(outputs.len(), 2);
        assert_eq!(outputs[0], outputs[1]);
        assert!(table.file_io().exists(&outputs[0]).await.unwrap());
        let compact = latest(&table).await;
        assert_eq!(compact.commit_identifier(), 1);
        assert_eq!(compact.total_record_count(), Some(2));
        assert_eq!(compact.changelog_record_count(), Some(1));
    }
}

#[tokio::test]
async fn rejected_and_uncertain_publications_share_one_retry_budget() {
    let (table, _) = pk_table("1", true).await;
    let (result, outputs) = race(&table, Race::RejectThenError).await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("injected publication error"));
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[0], outputs[1]);
    assert!(table.file_io().exists(&outputs[1]).await.unwrap());
    assert_eq!(latest(&table).await.id(), 2);
}

#[tokio::test]
async fn lost_automatic_compaction_response_preserves_published_files() {
    let (table, _) = pk_table("1", true).await;
    let (result, outputs) = race(&table, Race::LostResponse).await;
    result.unwrap();
    assert_eq!(outputs.len(), 1);
    assert!(table.file_io().exists(&outputs[0]).await.unwrap());
    assert_eq!(latest(&table).await.id(), 2);
}

#[tokio::test]
async fn concurrent_compaction_of_the_same_inputs_retires_only_private_outputs() {
    let (table, _) = pk_table("1", false).await;
    let (result, outputs) = race(&table, Race::CompactSameBucket).await;
    result.unwrap();
    assert_eq!(outputs.len(), 1);
    assert!(!table.file_io().exists(&outputs[0]).await.unwrap());
    let last = latest(&table).await;
    assert_eq!(last.total_record_count(), Some(2));
    assert_eq!(last.changelog_record_count(), Some(2));
    assert!(last.commit_user().starts_with("other-auto-compact-"));
}

#[tokio::test]
async fn replaced_inputs_replan_remaining_work_with_the_original_identity() {
    let (table, _) = pk_table("1", false).await;
    let (result, outputs) = race(&table, Race::CompactThenAppend).await;
    result.unwrap();
    assert_eq!(outputs.len(), 2);
    assert_ne!(outputs[0], outputs[1]);
    assert!(!table.file_io().exists(&outputs[0]).await.unwrap());
    assert!(table.file_io().exists(&outputs[1]).await.unwrap());
    let last = latest(&table).await;
    assert!(last.commit_user().starts_with("writer-auto-compact-"));
    assert_eq!(last.commit_identifier(), 1);
    assert_eq!(last.total_record_count(), Some(3));
    assert_eq!(last.changelog_record_count(), Some(1));
}

#[tokio::test]
async fn pk_dv_retry_detects_index_only_overwrite_of_its_bucket() {
    let (table, _) = pk_table("1", true).await;
    let (result, outputs) = race(&table, Race::IndexOnlyOverwrite).await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("Concurrent compaction conflict"));
    assert_eq!(outputs.len(), 1);
    let last = latest(&table).await;
    assert_eq!(last.commit_kind(), &CommitKind::OVERWRITE);
    assert!(last.index_manifest().is_some());
}

#[tokio::test]
async fn pk_dv_retry_preserves_the_same_bucket_conflict_check() {
    let (table, _) = pk_table("1", true).await;
    let (result, outputs) = race(&table, Race::CompactSameBucket).await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("Concurrent compaction conflict"));
    assert_eq!(outputs.len(), 1);
    assert!(!table.file_io().exists(&outputs[0]).await.unwrap());
    assert_eq!(latest(&table).await.total_record_count(), Some(2));
}
