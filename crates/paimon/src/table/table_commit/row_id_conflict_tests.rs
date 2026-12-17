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
}

#[tokio::test]
async fn row_id_rewrite_retry_reloads_replaced_snapshot() -> Result<()> {
    use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};

    struct FastForwardOnPublish(Table);

    #[async_trait::async_trait]
    impl SnapshotCommit for FastForwardOnPublish {
        async fn commit(
            &self,
            _: Option<&str>,
            snapshot: &Snapshot,
            _: &str,
            _: &[PartitionStatistics],
        ) -> Result<bool> {
            if snapshot.id() == 4 {
                // Replace compacted snapshot 3 and publish 4 before the CAS.
                self.0.fast_forward_from_filesystem("dev").await?;
                return Ok(false);
            }
            self.0.snapshot_manager().commit_snapshot(snapshot).await
        }
    }

    async fn append(table: &Table, id: i32) -> Result<()> {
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

    async fn compact(table: &Table) -> Result<()> {
        let builder = table.new_compact_builder();
        let plan = builder.new_planner()?.plan().await?;
        let result = builder.new_executor()?.execute(&plan.tasks()[0]).await?;
        builder.new_commit()?.commit_compact(vec![result]).await?;
        Ok(())
    }

    enum Race {
        UndoCompaction,
        ReplaceWithCompaction,
        ReplaceSource,
    }
    for race in [
        Race::UndoCompaction,
        Race::ReplaceWithCompaction,
        Race::ReplaceSource,
    ] {
        let io = test_file_io();
        let path = "memory:/row-id-rewrite-fast-forward";
        setup_dirs(&io, path).await;
        let table = test_data_evolution_table(&io, path).copy_with_options(HashMap::from([(
            "compaction.min.file-num".into(),
            "2".into(),
        )]));
        io.new_output(&format!("{path}/schema/schema-0"))?
            .write(serde_json::to_vec(table.schema()).unwrap().into())
            .await?;
        append(&table, 0).await?;
        append(&table, 1).await?;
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

        // Compact on main, then choose whether the branch retains that
        // snapshot, the original pair of files, or just the first file.
        compact(&table).await?;
        let fork = match race {
            Race::UndoCompaction => 2,
            Race::ReplaceWithCompaction => 3,
            Race::ReplaceSource => 1,
        };
        let base = table.snapshot_manager().get_snapshot(fork).await?;
        table.tag_manager().create("base", &base).await?;
        table.create_branch("dev", Some("base")).await?;
        let branch = table.copy_with_branch("dev").await?;
        if matches!(race, Race::ReplaceSource) {
            // The same row ID now identifies a different logical row.
            append(&branch, 100).await?;
        }

        let mut commit = write.new_commit();
        if matches!(race, Race::ReplaceWithCompaction) {
            // Roll main back to the original pair. The retry must reject
            // the compacted layout even with rewriting disabled.
            table.snapshot_manager().delete_snapshot(3).await?;
            table.snapshot_manager().write_latest_hint(2).await?;
            append(&table, 2).await?;
        } else {
            append(&branch, 2).await?;
            commit = commit.with_row_id_conflict_rewrite()?;
        }
        append(&branch, 3).await?;
        commit.snapshot_commit = Arc::new(FastForwardOnPublish(table.clone()));
        commit.commit_min_retry_wait_ms = 0;
        commit.commit_max_retry_wait_ms = 0;
        let result = commit.commit(messages.clone()).await;
        let latest = latest_snapshot(&io, path).await.unwrap();
        match race {
            Race::UndoCompaction => {
                result?;
                // Applying just snapshot 4's delta to the old base would
                // incorrectly publish a two-row replacement.
                assert_eq!(latest.id(), 5);
                let delta = commit.read_delta_entries(None, &latest).await?;
                assert_eq!(
                    delta[0].file().file_name,
                    messages[0].new_files[0].file_name
                );
                assert_eq!(delta[0].file().row_id_range(), Some((1, 1)));
            }
            Race::ReplaceWithCompaction => {
                assert!(matches!(
                    result,
                    Err(crate::Error::RowIdExistenceConflict { .. })
                ));
                assert_eq!(latest.id(), 4);
            }
            Race::ReplaceSource => {
                assert!(result.unwrap_err().to_string().contains("source snapshot"));
                assert_eq!(latest.id(), 4);
            }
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
    assert!(matches!(error, crate::Error::DataInvalid { .. }));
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
