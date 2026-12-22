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

#[test]
fn row_id_delete_must_match_the_current_file_layout() {
    let commit = setup_data_evolution_commit(&test_file_io(), "memory:/row_id_delete_layout");
    let mut file = test_data_file("data-reassigned.parquet", 10);
    file.first_row_id = Some(10);
    let current = ManifestEntry::new(FileKind::Add, vec![], 0, -1, file.clone(), 2);
    file.first_row_id = Some(0);
    let stale_delete = ManifestEntry::new(FileKind::Delete, vec![], 0, -1, file, 2);
    let error = commit
        .check_row_id_existence(&[current], &[stale_delete], Some(20), &CommitKind::APPEND)
        .expect_err("a DELETE must not cancel the current file after row-ID reassignment");
    assert!(error.to_string().contains("Row ID existence conflict"));
    assert!(matches!(
        error,
        crate::Error::RowIdExistenceConflict {
            first_row_id: Some(0),
            row_count: 10,
            bucket: 0,
            current_first_row_id: Some(10),
            current_row_count: Some(10),
            ..
        }
    ));
}

#[test]
fn row_id_existence_preserves_missing_range_details() {
    let commit = setup_data_evolution_commit(&test_file_io(), "memory:/missing_row_id_range");
    let mut file = test_data_file("opaque '(4): file.parquet", 4);
    file.first_row_id = Some(7);
    let entry = ManifestEntry::new(FileKind::Add, vec![], 3, -1, file, 2);
    let error = commit
        .check_row_id_existence(&[], &[entry], Some(20), &CommitKind::APPEND)
        .unwrap_err();
    assert!(matches!(error, crate::Error::RowIdExistenceConflict {
        ref file_name, first_row_id: Some(7), row_count: 4, bucket: 3,
        current_first_row_id: None, current_row_count: None
    } if file_name == "opaque '(4): file.parquet"));
}

#[test]
fn compact_row_id_existence_requires_contiguous_normal_coverage() {
    let commit = setup_data_evolution_commit(&test_file_io(), "memory:/compact_range_existence");
    let entry = |name: &str, first: i64, count: i64| {
        let mut file = test_data_file(name, count);
        file.first_row_id = Some(first);
        ManifestEntry::new(FileKind::Add, vec![], 0, -1, file, 2)
    };
    let output = entry("compact.parquet", 0, 10);
    let contiguous = [entry("a.parquet", 0, 5), entry("b.parquet", 5, 5)];
    commit.check_row_id_existence(&contiguous, std::slice::from_ref(&output), Some(10), &CommitKind::COMPACT).unwrap();
    assert!(commit.check_row_id_existence(&contiguous, std::slice::from_ref(&output), Some(10), &CommitKind::APPEND).is_err(), "DML must still match an exact source range");
    let gap = [entry("a.parquet", 0, 4), entry("b.parquet", 5, 5), entry("stale.blob", 0, 10)];
    assert!(commit.check_row_id_existence(&gap, &[output], Some(10), &CommitKind::COMPACT).is_err(), "neither a gap nor a dedicated file can supply normal row slots");
}

#[test]
fn row_id_delete_metadata_check_does_not_require_next_row_id() {
    let commit = setup_data_evolution_commit(&test_file_io(), "memory:/delete_without_counter");
    for (current_id, current_count) in [(None, 10), (Some(0), 11)] {
        let mut file = test_data_file("same.parquet", current_count);
        file.first_row_id = current_id;
        let current = ManifestEntry::new(FileKind::Add, vec![], 0, -1, file, 2);
        let mut old = test_data_file("same.parquet", 10);
        old.first_row_id = Some(0);
        let old = ManifestEntry::new(FileKind::Delete, vec![], 0, -1, old, 2);
        assert!(
            matches!(commit.check_row_id_existence(&[current], &[old], None, &CommitKind::APPEND),
            Err(crate::Error::RowIdExistenceConflict { current_first_row_id, current_row_count: Some(count), .. })
            if current_first_row_id == current_id && count == current_count)
        );
    }
    let file = test_data_file("ordinary.parquet", 10);
    let current = ManifestEntry::new(FileKind::Add, vec![], 0, -1, file.clone(), 2);
    let delete = ManifestEntry::new(FileKind::Delete, vec![], 0, -1, file, 2);
    commit
        .check_row_id_existence(&[current], &[delete], None, &CommitKind::APPEND)
        .unwrap();
    commit.check_row_id_existence(&[], &[], None, &CommitKind::APPEND).unwrap();
}

fn row_id_check_message(name: &str, column: &str) -> CommitMessage {
    let mut file = test_data_file(name, 10);
    file.first_row_id = Some(0);
    file.file_source = Some(0);
    file.write_cols = Some(vec![column.into()]);
    let mut message = CommitMessage::new(EMPTY_SERIALIZED_ROW.clone(), 0, vec![file]);
    message.check_from_snapshot = Some(1);
    message
}

struct ConcurrentManifestReplacement {
    manager: SnapshotManager,
    replacement: Snapshot,
}

#[async_trait::async_trait]
impl SnapshotCommit for ConcurrentManifestReplacement {
    async fn commit(
        &self,
        _: Option<&str>,
        snapshot: &Snapshot,
        _: &str,
        _: &[PartitionStatistics],
    ) -> Result<bool> {
        if snapshot.id() == self.replacement.id() {
            assert!(self.manager.commit_snapshot(&self.replacement).await?);
            return Ok(false);
        }
        self.manager.commit_snapshot(snapshot).await
    }
}

#[tokio::test]
async fn row_id_update_retry_reloads_base_after_overwrite() {
    let io = test_file_io();
    let path = "memory:/row-id-reassignment-during-commit";
    setup_dirs(&io, path).await;
    let mut commit = setup_data_evolution_commit(&io, path);
    let mut base = append_message("base.parquet");
    base.partition = EMPTY_SERIALIZED_ROW.clone();
    base.new_files[0].file_source = Some(0);
    commit.commit_with_identifier(vec![base], 1).await.unwrap();

    let initial = latest_snapshot(&io, path).await.unwrap();
    let mut reassigned = active_entries(&io, path, &initial).await;
    assert_eq!(reassigned[0].file().first_row_id, Some(0));
    reassigned[0].file.first_row_id = Some(10);

    // Java row-ID reassignment replaces the base manifest and publishes an empty delta.
    let manifest_dir = commit.snapshot_manager.manifest_dir();
    let base_metas = commit
        .write_manifest_files(
            &io,
            &manifest_dir,
            "reassigned",
            &reassigned,
            &mut Vec::new(),
        )
        .await
        .unwrap();
    let base_list = "manifest-list-reassigned-base";
    let delta_list = "manifest-list-reassigned-delta";
    ManifestList::write(&io, &format!("{manifest_dir}/{base_list}"), &base_metas)
        .await
        .unwrap();
    ManifestList::write(&io, &format!("{manifest_dir}/{delta_list}"), &[])
        .await
        .unwrap();
    let replacement = Snapshot::builder()
        .version(3)
        .id(2)
        .schema_id(initial.schema_id())
        .base_manifest_list(base_list.to_string())
        .delta_manifest_list(delta_list.to_string())
        .commit_user("row-id-reassignment".to_string())
        .commit_identifier(BATCH_COMMIT_IDENTIFIER)
        .commit_kind(CommitKind::OVERWRITE)
        .time_millis(current_time_millis())
        .total_record_count(initial.total_record_count())
        .delta_record_count(Some(0))
        .next_row_id(Some(20))
        .build();
    commit.snapshot_commit = Arc::new(ConcurrentManifestReplacement {
        manager: commit.snapshot_manager.clone(),
        replacement,
    });
    commit.commit_min_retry_wait_ms = 0;
    commit.commit_max_retry_wait_ms = 0;

    let error = commit
        .commit_with_identifier(vec![row_id_check_message("staged.parquet", "name")], 2)
        .await
        .expect_err("the old range no longer exists after the concurrent overwrite");
    assert!(matches!(
        error,
        crate::Error::RowIdExistenceConflict {
            first_row_id: Some(0),
            ..
        }
    ));
    let latest = latest_snapshot(&io, path).await.unwrap();
    assert_eq!(latest.id(), 2);
    assert_eq!(active_entries(&io, path, &latest).await, reassigned);

    let table = test_data_evolution_table(&io, path);
    let error = table
        .new_read_builder()
        .new_incremental_scan(crate::table::IncrementalScanMode::Diff, 1, 2)
        .plan_combined()
        .await
        .expect_err("a reassigned file must not be reported as newly inserted rows");
    assert!(error.to_string().contains("row ID reassignment"), "{error}");
}

async fn append_rewrite_row(table: &Table, id: i32) -> Result<()> {
    use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};

    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(vec![id])) as ArrayRef),
        ("name", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
    ])
    .unwrap();
    let builder = table.new_write_builder();
    let mut writer = builder.new_write()?;
    writer.write_arrow_batch(&batch).await?;
    builder
        .new_commit()
        .commit(writer.prepare_commit().await?)
        .await
}

async fn compacted_row_id_update(io: &FileIO, path: &str) -> Result<(TableCommit, Vec<CommitMessage>)> {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};

    setup_dirs(io, path).await;
    let table = test_data_evolution_table(io, path).copy_with_options(HashMap::from([(
        "compaction.min.file-num".into(),
        "2".into(),
    )]));
    io.new_output(&format!("{path}/schema/schema-0"))?
        .write(serde_json::to_vec(table.schema()).unwrap().into())
        .await?;
    append_rewrite_row(&table, 0).await?;
    append_rewrite_row(&table, 1).await?;
    let write = table.new_write_builder();
    let update = RecordBatch::try_from_iter([
        ("_ROW_ID", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ("name", Arc::new(StringArray::from(vec!["b"])) as ArrayRef),
    ])
    .unwrap();
    let messages = write
        .new_update()?
        .with_update_type(vec!["name".into()])?
        .update_by_arrow_with_row_id(vec![update])
        .await?;
    let compact = table.new_compact_builder();
    let plan = compact.new_planner()?.plan().await?;
    let result = compact.new_executor()?.execute(&plan.tasks()[0]).await?;
    compact.new_commit()?.commit_compact(vec![result]).await?;
    Ok((write.new_commit().with_row_id_conflict_rewrite()?, messages))
}

#[tokio::test]
async fn recovery_rechecks_checkpoint_after_row_id_rewrite() -> Result<()> {
    for same_user in [true, false] {
        let io = test_file_io();
        let path = "memory:/row-id-rewrite-recovery";
        let (commit, messages) = compacted_row_id_update(&io, path).await?;
        let bucket = commit.bucket_path(&messages[0].partition, messages[0].bucket)?;
        let before = io.list_status(&bucket).await?.len();
        let mut recovery = Box::pin(commit.filter_and_commit_with_identifier(messages.clone(), 7));

        // Stop polling recovery once it has written its replacement. Publish
        // the original checkpoint before letting recovery retry against it.
        tokio::select! {
            result = &mut recovery => panic!("recovery finished before the rewrite: {result:?}"),
            _ = async {
                while io.list_status(&bucket).await.unwrap().len() == before {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        let mut publisher = commit.clone();
        if !same_user {
            publisher.commit_user = "other-writer".into();
        }
        publisher.commit_with_identifier(messages, 7).await?;
        if same_user {
            recovery.await?;
        } else {
            assert!(recovery.await.unwrap_err().to_string().contains("MERGE INTO"));
        }
        assert_eq!(latest_snapshot(&io, path).await.unwrap().id(), 4);
    }
    Ok(())
}

#[tokio::test]
async fn row_id_rewrite_shares_retries_with_publication() -> Result<()> {
    struct AppendBeforePublish(Table);

    #[async_trait::async_trait]
    impl SnapshotCommit for AppendBeforePublish {
        async fn commit(
            &self,
            _: Option<&str>,
            snapshot: &Snapshot,
            _: &str,
            _: &[PartitionStatistics],
        ) -> Result<bool> {
            if snapshot.id() == 4 {
                append_rewrite_row(&self.0, 2).await?;
                return Ok(false);
            }
            self.0.snapshot_manager().commit_snapshot(snapshot).await
        }
    }

    for (retries, lost_response) in [(1, false), (2, false), (2, true)] {
        let io = test_file_io();
        let path = "memory:/row-id-rewrite-retry";
        let (mut commit, messages) = compacted_row_id_update(&io, path).await?;
        commit.commit_max_retries = retries;
        commit.commit_min_retry_wait_ms = 0;
        commit.commit_max_retry_wait_ms = 0;
        commit.snapshot_commit = if lost_response {
            Arc::new(LostResponseCommit {
                manager: commit.snapshot_manager.clone(),
                calls: AtomicUsize::new(0),
                publish_first: false,
            })
        } else {
            Arc::new(AppendBeforePublish(commit.table.clone()))
        };
        let result = commit.commit(messages).await;
        let latest = latest_snapshot(&io, path).await.unwrap();
        // One retry for the rewrite, one for the failed publication. The
        // second publication must reuse the prepared files in both cases.
        if retries == 1 {
            assert!(result.unwrap_err().to_string().contains("with 1 retries"));
            assert_eq!(latest.id(), 4);
        } else {
            result?;
            assert_eq!(latest.id(), if lost_response { 4 } else { 5 });
            let delta = commit.read_delta_entries(None, &latest).await?;
            assert_eq!(delta.len(), 1);
            assert_eq!(delta[0].file().row_id_range(), Some((0, 1)));
        }
    }
    Ok(())
}

async fn row_id_check_history(path: &str) -> TableCommit {
    let io = test_file_io();
    setup_dirs(&io, path).await;
    let commit = setup_data_evolution_commit(&io, path);
    let mut file = test_data_file("base.parquet", 10);
    file.file_source = Some(0);
    commit
        .commit_with_identifier(
            vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.clone(),
                0,
                vec![file],
            )],
            1,
        )
        .await
        .unwrap();
    commit
        .commit_with_identifier(vec![row_id_check_message("concurrent.parquet", "name")], 2)
        .await
        .unwrap();
    commit
}

#[tokio::test]
async fn recovery_filters_committed_identifiers_before_checking_row_id_baselines() {
    let path = "memory:/recover-mixed-row-id-baselines";
    let commit = row_id_check_history(path).await;
    let io = commit.table.file_io();
    let append = |name: &str| {
        let mut file = test_data_file(name, 2);
        file.file_source = Some(0);
        CommitMessage::new(EMPTY_SERIALIZED_ROW.clone(), 0, vec![file])
    };
    let mut first = append("first.parquet");
    let mut second = append("second.parquet");
    commit
        .commit_with_identifier(vec![first.clone(), second.clone()], 3)
        .await
        .unwrap();

    // Simulate a checkpoint published when writers could mix baselines.
    first.check_from_snapshot = Some(1);
    second.check_from_snapshot = Some(2);
    let messages = vec![first, second];
    assert_eq!(
        commit
            .filter_and_commit(vec![(3, messages.clone())])
            .await
            .unwrap(),
        0
    );
    commit
        .filter_and_commit_with_identifier(messages.clone(), 3)
        .await
        .unwrap();

    let error = commit
        .filter_and_commit_with_identifier(messages, 4)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("different row-id check snapshots"),
        "{error}"
    );
    assert_eq!(latest_snapshot(io, path).await.unwrap().id(), 3);
}

#[tokio::test]
async fn mixed_row_id_baselines_cannot_hide_a_concurrent_update() {
    let io = test_file_io();
    let path = "memory:/mixed-row-id-baselines";
    setup_dirs(&io, path).await;
    let commit = setup_data_evolution_commit(&io, path);
    for name in ["first.parquet", "second.parquet"] {
        let mut file = test_data_file(name, 10);
        file.file_source = Some(0);
        commit
            .commit(vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.clone(),
                0,
                vec![file],
            )])
            .await
            .unwrap();
    }
    // Rows [10, 20) first appear in snapshot 2. Checking both messages from
    // snapshot 1 would skip the write to those rows in snapshot 3.
    let second = |name| {
        let mut message = row_id_check_message(name, "name");
        message.new_files[0].first_row_id = Some(10);
        message.check_from_snapshot = Some(2);
        message
    };
    commit
        .commit(vec![second("concurrent.parquet")])
        .await
        .unwrap();
    let first = row_id_check_message("first-update.parquet", "name");
    let stale = second("stale.parquet");
    let mut same = first.clone();
    same.check_from_snapshot = Some(2);
    let error = commit.commit(vec![same, stale.clone()]).await.unwrap_err();
    assert!(
        error.to_string().contains("multiple 'MERGE INTO'"),
        "{error}"
    );

    for messages in [vec![first.clone(), stale.clone()], vec![stale, first]] {
        let check = commit.check_row_id_conflicts(&messages, 3, 1).await;
        let publish = commit.commit(messages).await;
        for result in [check, publish] {
            let error = result.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("different row-id check snapshots"),
                "{error}"
            );
        }
    }
    assert_eq!(latest_snapshot(&io, path).await.unwrap().id(), 3);
}

#[tokio::test]
async fn standalone_row_id_check_rejects_logical_changes_without_deleting_staged_files() {
    let commit = row_id_check_history("memory:/standalone_row_id_check").await;
    let io = commit.table.file_io();
    let path = "memory:/standalone_row_id_check/bucket-0/staged.parquet";
    io.new_output(path)
        .unwrap()
        .write(bytes::Bytes::from_static(b"prepared"))
        .await
        .unwrap();
    let error = commit
        .check_row_id_conflicts(&[row_id_check_message("staged.parquet", "name")], 2, 1)
        .await
        .unwrap_err();
    assert!(matches!(error, crate::Error::CommitConflict { .. }));
    assert!(error.to_string().contains("multiple 'MERGE INTO'"));
    assert!(
        io.exists(path).await.unwrap(),
        "a failed check must retain prepared files"
    );
    assert_eq!(
        commit
            .snapshot_manager
            .get_latest_snapshot_id()
            .await
            .unwrap(),
        Some(2)
    );
    commit
        .check_row_id_conflicts(&[row_id_check_message("id-only.parquet", "id")], 2, 1)
        .await
        .unwrap();
}

#[tokio::test]
async fn standalone_row_id_check_skips_compaction_history() {
    let commit = row_id_check_history("memory:/standalone_compact_history").await;
    // Replace only the fixture's commit kind. The same overlapping delta must
    // be ignored when it describes physical compaction rather than a DML write.
    let snapshot = commit.snapshot_manager.get_snapshot(2).await.unwrap();
    let mut json = serde_json::to_value(snapshot).unwrap();
    json["commitKind"] = "COMPACT".into();
    let path = format!("{}/snapshot-2", commit.snapshot_manager.snapshot_dir());
    commit
        .table
        .file_io()
        .new_output(&path)
        .unwrap()
        .write(serde_json::to_vec(&json).unwrap().into())
        .await
        .unwrap();
    commit
        .check_row_id_conflicts(&[row_id_check_message("staged.parquet", "name")], 2, 1)
        .await
        .unwrap();
}

#[tokio::test]
async fn standalone_row_id_check_validates_baselines_and_accepts_compatible_schema() {
    let commit = row_id_check_history("memory:/standalone_check_validation").await;
    let message = row_id_check_message("staged.parquet", "name");
    for (latest, baseline) in [(2, 0), (1, 2), (0, 1), (2, -1), (2, 2)] {
        assert!(matches!(
            commit
                .check_row_id_conflicts(std::slice::from_ref(&message), latest, baseline)
                .await,
            Err(crate::Error::DataInvalid { .. })
        ));
    }
    assert!(matches!(
        commit.check_row_id_conflicts(&[], 2, 1).await,
        Err(crate::Error::DataInvalid { .. })
    ));
    assert!(commit
        .check_row_id_conflicts(std::slice::from_ref(&message), 3, 1)
        .await
        .is_err());
    save_schema(
        commit.table.file_io(),
        "memory:/standalone_check_validation",
        1,
    )
    .await;
    let error = commit
        .check_row_id_conflicts(&[message], 2, 1)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("multiple 'MERGE INTO'"));
    commit
        .check_row_id_conflicts(&[row_id_check_message("id-only.parquet", "id")], 2, 1)
        .await
        .unwrap();
}

#[tokio::test]
async fn standalone_row_id_check_requires_every_intermediate_snapshot() {
    let commit = row_id_check_history("memory:/standalone_missing_intermediate").await;
    commit
        .commit_with_identifier(vec![row_id_check_message("other.parquet", "id")], 3)
        .await
        .unwrap();
    commit.snapshot_manager.delete_snapshot(2).await.unwrap();
    let error = commit
        .check_row_id_conflicts(&[row_id_check_message("staged.parquet", "name")], 3, 1)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        crate::Error::SnapshotNotExist { snapshot_id: 2 }
    ));
}

#[tokio::test]
async fn standalone_row_id_check_fails_closed_for_missing_baseline_and_assembled_authorization() {
    let commit = row_id_check_history("memory:/standalone_missing_baseline").await;
    commit.snapshot_manager.delete_snapshot(1).await.unwrap();
    assert!(commit
        .check_row_id_conflicts(&[row_id_check_message("staged.parquet", "name")], 2, 1)
        .await
        .is_err());
    let guarded = TableCommit::new(crate::table::query_auth_table(), "guarded".into());
    let error = guarded
        .check_row_id_conflicts(&[row_id_check_message("staged.parquet", "name")], 2, 1)
        .await
        .unwrap_err();
    assert!(matches!(error, crate::Error::Unsupported { .. }));
    assert!(error.to_string().contains("query-auth.enabled"));
}
