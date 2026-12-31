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

use super::manifest_merger::{
    try_reuse_manifest_merge_result, ManifestMergeResult, PartialManifestEntryMerger,
};
use super::*;
use crate::spec::{
    BinaryRowBuilder, BinaryTableStats, DataType, Datum, FileKind, IntType, ManifestEntry,
    ManifestFileMeta, ManifestList, Schema, TableSchema,
};
use crate::table::commit_message::CommitMessage;
use crate::table::snapshot_commit::SnapshotCommit;
use async_trait::async_trait;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

fn test_data_file(name: &str, row_count: i64) -> DataFileMeta {
    let stats = BinaryTableStats::empty();
    DataFileMeta {
        file_name: name.to_string(),
        file_size: 100,
        row_count,
        min_key: vec![],
        max_key: vec![],
        key_stats: stats.clone(),
        value_stats: stats,
        min_sequence_number: 0,
        max_sequence_number: 0,
        schema_id: 0,
        level: 0,
        extra_files: vec![],
        creation_time: None,
        delete_row_count: None,
        embedded_index: None,
        file_source: None,
        value_stats_cols: None,
        external_path: None,
        first_row_id: None,
        write_cols: None,
        column_max_sequence_numbers: None,
    }
}

fn int_partition_bytes(value: i32) -> Vec<u8> {
    let mut builder = BinaryRowBuilder::new(1);
    builder.write_datum(0, &Datum::Int(value), &DataType::Int(IntType::new()));
    builder.build().to_serialized_bytes()
}

fn partitioned_table(file_io: &FileIO, path: &str, mut options: HashMap<String, String>) -> Table {
    // Keep `write-only = false` so automatic manifest compaction runs during commits,
    // while keeping `target-file-size` below synthetic `DataFileMeta.file_size` (100B)
    // so append data-file compaction finds no small files to rewrite.
    options
        .entry("target-file-size".into())
        .or_insert_with(|| "10 b".into());
    let mut builder = Schema::builder()
        .column("pt", DataType::Int(IntType::new()))
        .column("id", DataType::Int(IntType::new()))
        .partition_keys(["pt"]);
    for (k, v) in options {
        builder = builder.option(k, v);
    }
    let schema = TableSchema::new(0, &builder.build().unwrap());
    Table::new(
        file_io.clone(),
        crate::catalog::Identifier::new("default", "t"),
        path.to_string(),
        schema,
        None,
    )
}

fn unpartitioned_table(
    file_io: &FileIO,
    path: &str,
    mut options: HashMap<String, String>,
) -> Table {
    // Keep `write-only = false` so automatic manifest compaction runs during commits,
    // while keeping `target-file-size` below synthetic `DataFileMeta.file_size` (100B)
    // so append data-file compaction finds no small files to rewrite.
    options
        .entry("target-file-size".into())
        .or_insert_with(|| "10 b".into());
    let mut builder = Schema::builder().column("id", DataType::Int(IntType::new()));
    for (k, v) in options {
        builder = builder.option(k, v);
    }
    let schema = TableSchema::new(0, &builder.build().unwrap());
    Table::new(
        file_io.clone(),
        crate::catalog::Identifier::new("default", "t"),
        path.to_string(),
        schema,
        None,
    )
}

async fn setup_table_dirs(file_io: &FileIO, path: &str, table: &Table) {
    file_io.mkdirs(&format!("{path}/snapshot/")).await.unwrap();
    file_io.mkdirs(&format!("{path}/manifest/")).await.unwrap();
    file_io.mkdirs(&format!("{path}/schema/")).await.unwrap();
    let schema_bytes = serde_json::to_vec(table.schema()).unwrap();
    file_io
        .new_output(&format!("{path}/schema/schema-0"))
        .unwrap()
        .write(schema_bytes.into())
        .await
        .unwrap();
}

async fn read_base_manifests(
    file_io: &FileIO,
    path: &str,
    snapshot: &Snapshot,
) -> Vec<ManifestFileMeta> {
    ManifestList::read(
        file_io,
        &format!("{path}/manifest/{}", snapshot.base_manifest_list()),
    )
    .await
    .unwrap()
}

async fn read_delta_manifests(
    file_io: &FileIO,
    path: &str,
    snapshot: &Snapshot,
) -> Vec<ManifestFileMeta> {
    ManifestList::read(
        file_io,
        &format!("{path}/manifest/{}", snapshot.delta_manifest_list()),
    )
    .await
    .unwrap()
}

async fn read_active_file_names(
    file_io: &FileIO,
    path: &str,
    snapshot: &Snapshot,
) -> HashSet<String> {
    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let metas = sm.read_data_manifests(snapshot).await.unwrap();
    let mut entries = Vec::new();
    for meta in metas {
        entries.extend(
            Manifest::read(file_io, &format!("{path}/manifest/{}", meta.file_name()))
                .await
                .unwrap(),
        );
    }
    merge_active_entries(entries)
        .into_iter()
        .map(|e| e.file().file_name.clone())
        .collect()
}

fn dummy_meta(name: &str) -> ManifestFileMeta {
    ManifestFileMeta::new(name.to_string(), 100, 1, 0, BinaryTableStats::empty(), 0)
}

#[test]
fn partial_merger_preserves_unmatched_delete_and_cancels_matched_add() {
    let make = |kind: FileKind, name: &str| {
        ManifestEntry::new(kind, vec![], 0, 1, test_data_file(name, 10), 2)
    };
    let mut merger = PartialManifestEntryMerger::default();
    merger
        .merge(vec![
            make(FileKind::Delete, "from-earlier-manifest.parquet"),
            make(FileKind::Add, "ephemeral.parquet"),
            make(FileKind::Add, "kept-1.parquet"),
            make(FileKind::Delete, "ephemeral.parquet"),
            make(FileKind::Add, "kept-2.parquet"),
        ])
        .unwrap();

    let result = merger.into_entries();
    let summary: Vec<(&FileKind, &str)> = result
        .iter()
        .map(|e| (e.kind(), e.file().file_name.as_str()))
        .collect();
    assert_eq!(
        summary,
        vec![
            (&FileKind::Delete, "from-earlier-manifest.parquet"),
            (&FileKind::Add, "kept-1.parquet"),
            (&FileKind::Add, "kept-2.parquet"),
        ]
    );
}

#[test]
fn partial_merger_rejects_duplicate_add_and_duplicate_delete() {
    let make = |kind: FileKind, name: &str| {
        ManifestEntry::new(kind, vec![], 0, 1, test_data_file(name, 10), 2)
    };

    let mut dup_add = PartialManifestEntryMerger::default();
    let err = dup_add
        .merge(vec![
            make(FileKind::Add, "a.parquet"),
            make(FileKind::Add, "a.parquet"),
        ])
        .unwrap_err();
    assert!(err
        .to_string()
        .contains("already in the manifest merge map"));

    let mut dup_del = PartialManifestEntryMerger::default();
    let err = dup_del
        .merge(vec![
            make(FileKind::Delete, "b.parquet"),
            make(FileKind::Delete, "b.parquet"),
        ])
        .unwrap_err();
    assert!(err.to_string().contains("Duplicate DELETE"));

    // Duplicate ADD or DELETE after ADD -> DELETE cancellation must still be rejected.
    let mut dup_after_cancel_add = PartialManifestEntryMerger::default();
    let err = dup_after_cancel_add
        .merge(vec![
            make(FileKind::Add, "c.parquet"),
            make(FileKind::Delete, "c.parquet"),
            make(FileKind::Add, "c.parquet"),
        ])
        .unwrap_err();
    assert!(err
        .to_string()
        .contains("already in the manifest merge map"));

    let mut dup_after_cancel_del = PartialManifestEntryMerger::default();
    let err = dup_after_cancel_del
        .merge(vec![
            make(FileKind::Add, "d.parquet"),
            make(FileKind::Delete, "d.parquet"),
            make(FileKind::Delete, "d.parquet"),
        ])
        .unwrap_err();
    assert!(err.to_string().contains("Duplicate DELETE"));
}

#[test]
fn retry_reuse_replaces_contiguous_prefix_and_rejects_rewritten_base() {
    let m1 = dummy_meta("m1");
    let m2 = dummy_meta("m2");
    let m3 = dummy_meta("m3");
    let m4 = dummy_meta("m4");
    let merged = dummy_meta("merged");
    let other = dummy_meta("other");

    let previous = ManifestMergeResult {
        merge_before: vec![m1.clone(), m2.clone()],
        merge_after: vec![merged.clone()],
    };

    // Concurrent commit only appended m3, m4 -> reuse merged prefix.
    let reused = try_reuse_manifest_merge_result(
        Some(&previous),
        &[m1.clone(), m2.clone(), m3.clone(), m4.clone()],
    )
    .unwrap();
    assert_eq!(reused, vec![merged.clone(), m3.clone(), m4.clone()]);

    // Concurrent commit already compacted m1, m2 -> cannot reuse.
    assert!(try_reuse_manifest_merge_result(Some(&previous), &[other, m3]).is_none());

    // Empty previous merge_before only matches empty current list.
    let empty_prev = ManifestMergeResult {
        merge_before: vec![],
        merge_after: vec![],
    };
    assert_eq!(
        try_reuse_manifest_merge_result(Some(&empty_prev), &[]),
        Some(vec![])
    );
    assert!(try_reuse_manifest_merge_result(Some(&empty_prev), &[m1]).is_none());
}

#[tokio::test]
async fn minor_compaction_preserves_delete_outside_retained_manifest_when_merged() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/minor-merge-preserves-delete";
    let table = unpartitioned_table(
        &file_io,
        path,
        HashMap::from([
            (
                "manifest.full-compaction-threshold-size".into(),
                "1 gb".into(),
            ),
            ("manifest.merge-min-count".into(), "100".into()),
        ]),
    );
    setup_table_dirs(&file_io, path, &table).await;
    let mut commit = TableCommit::new(table, "test-user".into());

    // Commit 1: large retained manifest with old.parquet + 128 unique-UUID filler files.
    let old_file = test_data_file("old.parquet", 10);
    let mut initial = vec![old_file.clone()];
    initial.extend(
        (0..128).map(|_| test_data_file(&format!("filler-{}.parquet", uuid::Uuid::new_v4()), 1)),
    );
    commit
        .commit(vec![CommitMessage::new(
            EMPTY_SERIALIZED_ROW.to_vec(),
            0,
            initial,
        )])
        .await
        .unwrap();

    // Commit 2: delete old.parquet.
    let mut del_msg = CommitMessage::new(EMPTY_SERIALIZED_ROW.to_vec(), 0, vec![]);
    del_msg.deleted_files.push(old_file);
    commit.commit(vec![del_msg]).await.unwrap();

    // Commit 3: add replacement.parquet (small delta).
    commit
        .commit(vec![CommitMessage::new(
            EMPTY_SERIALIZED_ROW.to_vec(),
            0,
            vec![test_data_file("replacement.parquet", 5)],
        )])
        .await
        .unwrap();

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap3 = sm.get_latest_snapshot().await.unwrap().unwrap();
    let base3 = read_base_manifests(&file_io, path, &snap3).await;
    let delta3 = read_delta_manifests(&file_io, path, &snap3).await;
    assert_eq!(base3.len(), 2);
    let retained = base3
        .iter()
        .find(|m| m.num_added_files() > 1)
        .unwrap()
        .clone();
    let deletion = base3
        .iter()
        .find(|m| m.num_deleted_files() == 1)
        .unwrap()
        .clone();

    // Set target_size so retained >= target_size (kept alone), while
    // deletion + delta3[0] >= target_size (ACTUALLY MERGED by minor compaction!).
    let target_size = deletion.file_size() + delta3[0].file_size();
    assert!(retained.file_size() >= target_size);
    commit.manifest_target_size = target_size;

    // Commit 4: triggers minor compaction of [deletion, delta3[0]] while keeping `retained`.
    commit
        .commit(vec![CommitMessage::new(
            EMPTY_SERIALIZED_ROW.to_vec(),
            0,
            vec![test_data_file("unrelated.parquet", 1)],
        )])
        .await
        .unwrap();

    let snap4 = sm.get_latest_snapshot().await.unwrap().unwrap();
    let base4 = read_base_manifests(&file_io, path, &snap4).await;
    assert_eq!(
        base4.len(),
        2,
        "retained manifest should remain intact and the 2 small manifests should merge into 1"
    );
    assert_eq!(base4[0].file_name(), retained.file_name());
    assert_eq!(base4[1].num_added_files(), 1);
    assert_eq!(
        base4[1].num_deleted_files(),
        1,
        "unmatched DELETE must be preserved in merged minor manifest"
    );

    let active = read_active_file_names(&file_io, path, &snap4).await;
    assert_eq!(active.len(), 130);
    assert!(!active.contains("old.parquet"));
    assert!(active.contains("replacement.parquet"));
    assert!(active.contains("unrelated.parquet"));
}

#[tokio::test]
async fn full_compaction_prunes_unaffected_partitions_and_purges_deletes() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/full-compaction-partition-pruning";
    let table = partitioned_table(
        &file_io,
        path,
        HashMap::from([
            ("manifest.target-file-size".into(), "8 mb".into()),
            ("manifest.merge-min-count".into(), "100".into()),
            (
                "manifest.full-compaction-threshold-size".into(),
                "1 gb".into(),
            ),
        ]),
    );
    setup_table_dirs(&file_io, path, &table).await;
    let mut commit = TableCommit::new(table, "test-user".into());

    // Create 3 large manifests, one per partition (pt = 0, 1, 2).
    let target_deleted = test_data_file("p1-delete-me.parquet", 10);
    for pt in [0, 1, 2] {
        let mut files: Vec<DataFileMeta> = (0..80)
            .map(|i| test_data_file(&format!("p{pt}-file-{i}.parquet"), 1))
            .collect();
        if pt == 1 {
            files.push(target_deleted.clone());
        }
        commit
            .commit(vec![CommitMessage::new(int_partition_bytes(pt), 0, files)])
            .await
            .unwrap();
    }

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap3 = sm.get_latest_snapshot().await.unwrap().unwrap();
    let initial_manifests = sm.read_data_manifests(&snap3).await.unwrap();
    assert_eq!(initial_manifests.len(), 3);
    let min_large_size = initial_manifests
        .iter()
        .map(ManifestFileMeta::file_size)
        .min()
        .unwrap();

    // Commit 4: delete p1-delete-me.parquet and add p1-replacement.parquet in partition 1.
    let mut compact_msg = CommitMessage::new(
        int_partition_bytes(1),
        0,
        vec![test_data_file("p1-replacement.parquet", 20)],
    );
    compact_msg.deleted_files.push(target_deleted);
    commit.commit(vec![compact_msg]).await.unwrap();

    // Configure target_size <= min_large_size so pt=0,1,2 base manifests are NOT small,
    // and threshold_size = 1 so the delete manifest triggers full compaction on next commit.
    commit.manifest_target_size = min_large_size;
    commit.manifest_full_compaction_threshold_size = 1;

    // Commit 5: add a file in partition 2 -> triggers full compaction of snap4 manifests.
    commit
        .commit(vec![CommitMessage::new(
            int_partition_bytes(2),
            0,
            vec![test_data_file("p2-extra.parquet", 1)],
        )])
        .await
        .unwrap();

    let snap5 = sm.get_latest_snapshot().await.unwrap().unwrap();
    let base5 = read_base_manifests(&file_io, path, &snap5).await;

    // Partition 0 and Partition 2 manifests must be preserved untouched (same file names).
    let base5_names: HashSet<&str> = base5.iter().map(ManifestFileMeta::file_name).collect();
    assert!(
        base5_names.contains(initial_manifests[0].file_name()),
        "partition 0 manifest should be pruned and kept untouched"
    );
    assert!(
        base5_names.contains(initial_manifests[2].file_name()),
        "partition 2 manifest should be pruned and kept untouched"
    );
    assert!(
        !base5_names.contains(initial_manifests[1].file_name()),
        "partition 1 manifest contained the deleted file and must be rewritten"
    );
    assert!(
        base5.iter().all(|m| m.num_deleted_files() == 0),
        "full compaction must eliminate all DELETE entries"
    );

    let active = read_active_file_names(&file_io, path, &snap5).await;
    assert!(!active.contains("p1-delete-me.parquet"));
    assert!(active.contains("p1-replacement.parquet"));
    assert!(active.contains("p2-extra.parquet"));
    assert_eq!(active.len(), 80 * 3 + 2);
}

#[tokio::test]
async fn full_compaction_preserves_manifest_in_matching_partition_without_deleted_entries() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/full-compaction-neutralized-delta";
    let table = partitioned_table(
        &file_io,
        path,
        HashMap::from([
            ("manifest.target-file-size".into(), "8 mb".into()),
            ("manifest.merge-min-count".into(), "100".into()),
            (
                "manifest.full-compaction-threshold-size".into(),
                "1 gb".into(),
            ),
        ]),
    );
    setup_table_dirs(&file_io, path, &table).await;
    let mut commit = TableCommit::new(table, "test-user".into());

    // Commit 1: large manifest in partition 1.
    let base_files: Vec<DataFileMeta> = (0..80)
        .map(|i| test_data_file(&format!("p1-base-{i}.parquet"), 1))
        .collect();
    commit
        .commit(vec![CommitMessage::new(
            int_partition_bytes(1),
            0,
            base_files,
        )])
        .await
        .unwrap();

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap1 = sm.get_latest_snapshot().await.unwrap().unwrap();
    let base1 = sm.read_data_manifests(&snap1).await.unwrap();
    assert_eq!(base1.len(), 1);
    let large_base_meta = base1[0].clone();

    // Commit 2 & 3: add then delete a separate file in partition 1 (base1 is unaffected!).
    let ephemeral = test_data_file("p1-ephemeral.parquet", 5);
    commit
        .commit(vec![CommitMessage::new(
            int_partition_bytes(1),
            0,
            vec![ephemeral.clone()],
        )])
        .await
        .unwrap();
    let mut del = CommitMessage::new(int_partition_bytes(1), 0, vec![]);
    del.deleted_files.push(ephemeral);
    commit.commit(vec![del]).await.unwrap();

    // Run explicit full compaction with target_size = large_base_meta.file_size().
    // large_base_meta matches partition 1 stats, is read, has NO deleted entry -> kept untouched!
    commit.manifest_target_size = large_base_meta.file_size();
    commit.compact_manifest().await.unwrap();

    let snap4 = sm.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(snap4.commit_kind(), &CommitKind::COMPACT);
    let base4 = read_base_manifests(&file_io, path, &snap4).await;
    assert_eq!(base4.len(), 1);
    assert_eq!(
        base4[0].file_name(),
        large_base_meta.file_name(),
        "untouched large manifest in matching partition must not be rewritten"
    );

    // Second compact_manifest is a no-op (does not publish a new snapshot).
    commit.compact_manifest().await.unwrap();
    let snap_after = sm.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(snap_after.id(), snap4.id());
}

#[tokio::test]
async fn full_compaction_rolls_output_across_multiple_manifest_files() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/full-compaction-rolling";
    let table = unpartitioned_table(
        &file_io,
        path,
        HashMap::from([
            ("manifest.target-file-size".into(), "8 mb".into()),
            ("manifest.merge-min-count".into(), "100".into()),
            (
                "manifest.full-compaction-threshold-size".into(),
                "1 gb".into(),
            ),
        ]),
    );
    setup_table_dirs(&file_io, path, &table).await;
    let mut commit = TableCommit::new(table, "test-user".into());

    // Write 2,500 files with extra_files across 2 commits so Avro flushes
    // multiple blocks and exceeds CHECK_ROLLING_RECORD_COUNT (1000).
    let mut to_delete = Vec::new();
    for batch in 0..2 {
        let files: Vec<DataFileMeta> = (0..1250)
            .map(|i| {
                let mut f = test_data_file(&format!("batch-{batch}-file-{i:04}.parquet"), 1);
                f.extra_files = (0..8)
                    .map(|j| format!("batch-{batch}-file-{i:04}-{j}.idx"))
                    .collect();
                f
            })
            .collect();
        to_delete.push(files[0].clone());
        commit
            .commit(vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.to_vec(),
                0,
                files,
            )])
            .await
            .unwrap();
    }

    // Delete 1 file from each batch so full compaction must rewrite both manifests
    // into a single rolling stream.
    let mut del_msg = CommitMessage::new(EMPTY_SERIALIZED_ROW.to_vec(), 0, vec![]);
    del_msg.deleted_files = to_delete;
    commit.commit(vec![del_msg]).await.unwrap();

    // Force full compaction with a small target size so rolling splits the output.
    commit.manifest_target_size = 1024;
    commit.compact_manifest().await.unwrap();

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap = sm.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(snap.commit_kind(), &CommitKind::COMPACT);
    let base = read_base_manifests(&file_io, path, &snap).await;
    assert!(
        base.len() >= 2,
        "expected full compaction output to roll into multiple manifests, got {}",
        base.len()
    );
    assert!(base.iter().all(|m| m.num_deleted_files() == 0));
    let active = read_active_file_names(&file_io, path, &snap).await;
    assert_eq!(active.len(), 2498);
}

struct ConflictOnceSnapshotCommit {
    inner: Arc<dyn SnapshotCommit>,
    concurrent_commit: TableCommit,
    conflicts_remaining: AtomicUsize,
}

#[async_trait]
impl SnapshotCommit for ConflictOnceSnapshotCommit {
    async fn commit(
        &self,
        base_snapshot_uuid: Option<&str>,
        snapshot: &Snapshot,
        branch: &str,
        statistics: &[PartitionStatistics],
    ) -> Result<bool> {
        let mut remaining = self.conflicts_remaining.load(Ordering::SeqCst);
        while remaining > 0 {
            match self.conflicts_remaining.compare_exchange(
                remaining,
                remaining - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    // Simulate a concurrent writer appending a delta manifest while our first attempt ran.
                    self.concurrent_commit
                        .commit(vec![CommitMessage::new(
                            EMPTY_SERIALIZED_ROW.to_vec(),
                            0,
                            vec![test_data_file("concurrent.parquet", 1)],
                        )])
                        .await?;
                    return Ok(false);
                }
                Err(actual) => remaining = actual,
            }
        }
        self.inner
            .commit(base_snapshot_uuid, snapshot, branch, statistics)
            .await
    }
}

#[tokio::test]
async fn commit_retry_reuses_manifest_merge_result_on_concurrent_append() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/manifest-merge-retry-reuse";
    let table = unpartitioned_table(
        &file_io,
        path,
        HashMap::from([
            ("manifest.target-file-size".into(), "8 mb".into()),
            ("manifest.merge-min-count".into(), "3".into()),
            (
                "manifest.full-compaction-threshold-size".into(),
                "1 gb".into(),
            ),
        ]),
    );
    setup_table_dirs(&file_io, path, &table).await;
    let base_commit = TableCommit::new(table.clone(), "writer-a".into());

    // Create 3 small commits so the 4th commit triggers minor compaction of [m1, m2, m3].
    for i in 0..3 {
        base_commit
            .commit(vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.to_vec(),
                0,
                vec![test_data_file(&format!("init-{i}.parquet"), 1)],
            )])
            .await
            .unwrap();
    }

    // Build a concurrent writer with high merge-min-count so it only appends its delta
    // without rewriting [m1, m2, m3].
    let mut concurrent_writer = TableCommit::new(table.clone(), "writer-b".into());
    concurrent_writer.manifest_merge_min_count = 100;

    let mut retrying_commit = TableCommit::new(table, "writer-a".into());
    retrying_commit.snapshot_commit = Arc::new(ConflictOnceSnapshotCommit {
        inner: retrying_commit.snapshot_commit.clone(),
        concurrent_commit: concurrent_writer,
        conflicts_remaining: AtomicUsize::new(1),
    });

    retrying_commit
        .commit(vec![CommitMessage::new(
            EMPTY_SERIALIZED_ROW.to_vec(),
            0,
            vec![test_data_file("retried.parquet", 1)],
        )])
        .await
        .unwrap();

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap = sm.get_latest_snapshot().await.unwrap().unwrap();
    let base = read_base_manifests(&file_io, path, &snap).await;

    // Attempt 1 merged [m1, m2, m3] -> [merged_3].
    // Concurrent writer appended [m_concurrent] -> [m1, m2, m3, m_concurrent].
    // Attempt 2 reused [merged_3] in place of [m1, m2, m3] -> [merged_3, m_concurrent]!
    assert_eq!(base.len(), 2);
    assert_eq!(base[0].num_added_files(), 3);
    assert_eq!(base[1].num_added_files(), 1);

    let active = read_active_file_names(&file_io, path, &snap).await;
    assert_eq!(active.len(), 5);
    assert!(active.contains("concurrent.parquet"));
    assert!(active.contains("retried.parquet"));
}

#[test]
fn core_options_validate_manifest_compaction_options() {
    let default_opts = HashMap::new();
    let core = CoreOptions::new(&default_opts);
    assert_eq!(core.manifest_merge_min_count(), 30);
    assert_eq!(
        core.manifest_full_compaction_threshold_size(),
        16 * 1024 * 1024
    );
    assert!(!core.write_only().unwrap());
    core.validate_commit_options().unwrap();

    let valid_opts = HashMap::from([
        ("manifest.merge-min-count".into(), "0".into()),
        (
            "manifest.full-compaction-threshold-size".into(),
            "4 mb".into(),
        ),
        ("write-only".into(), "true".into()),
        ("scan.manifest.parallelism".into(), "2".into()),
    ]);
    let valid_core = CoreOptions::new(&valid_opts);
    assert_eq!(valid_core.manifest_merge_min_count(), 0);
    assert_eq!(
        valid_core.manifest_full_compaction_threshold_size(),
        4 * 1024 * 1024
    );
    assert!(valid_core.write_only().unwrap());
    valid_core.validate_commit_options().unwrap();

    for (k, v) in [
        ("manifest.merge-min-count", "-1"),
        ("manifest.merge-min-count", "abc"),
        ("manifest.full-compaction-threshold-size", "0b"),
        ("manifest.full-compaction-threshold-size", "not-a-size"),
        ("write-only", "maybe"),
        ("scan.manifest.parallelism", "0"),
        ("scan.manifest.parallelism", "bad"),
    ] {
        let bad = HashMap::from([(k.to_string(), v.to_string())]);
        assert!(
            CoreOptions::new(&bad).validate_commit_options().is_err(),
            "expected ConfigInvalid for {k}={v}"
        );
    }
}

/// Regression (C1): When an Avro manifest schema places `_FILE` before
/// `_TOTAL_BUCKETS`, `from_manifest_bytes_filtered_shared` cannot skip `_FILE`
/// early and returns every entry. Full compaction must still filter by
/// `entry.kind()` explicitly so ADD entries are never misclassified as DELETEs.
#[tokio::test]
async fn full_compaction_preserves_adds_in_reordered_avro_schema_manifest() {
    const REORDERED_MANIFEST_SCHEMA: &str = r#"["null", {
        "type": "record",
        "name": "record",
        "namespace": "org.apache.paimon.avro.generated",
        "fields": [
            {"name": "_VERSION", "type": "int"},
            {"name": "_KIND", "type": "int"},
            {"name": "_PARTITION", "type": "bytes"},
            {"name": "_BUCKET", "type": "int"},
            {"name": "_FILE", "type": {
                "type": "record",
                "name": "record__FILE",
                "fields": [
                    {"name": "_FILE_NAME", "type": "string"},
                    {"name": "_FILE_SIZE", "type": "long"},
                    {"name": "_ROW_COUNT", "type": "long"},
                    {"name": "_MIN_KEY", "type": "bytes"},
                    {"name": "_MAX_KEY", "type": "bytes"},
                    {"name": "_KEY_STATS", "type": ["null", {
                        "type": "record",
                        "name": "record__FILE__KEY_STATS",
                        "fields": [
                            {"name": "_MIN_VALUES", "type": "bytes"},
                            {"name": "_MAX_VALUES", "type": "bytes"},
                            {"name": "_NULL_COUNTS", "type": ["null", {"type": "array", "items": ["null", "long"]}], "default": null}
                        ]
                    }], "default": null},
                    {"name": "_VALUE_STATS", "type": ["null", {
                        "type": "record",
                        "name": "record__FILE__VALUE_STATS",
                        "fields": [
                            {"name": "_MIN_VALUES", "type": "bytes"},
                            {"name": "_MAX_VALUES", "type": "bytes"},
                            {"name": "_NULL_COUNTS", "type": ["null", {"type": "array", "items": ["null", "long"]}], "default": null}
                        ]
                    }], "default": null},
                    {"name": "_MIN_SEQUENCE_NUMBER", "type": "long"},
                    {"name": "_MAX_SEQUENCE_NUMBER", "type": "long"},
                    {"name": "_SCHEMA_ID", "type": "long"},
                    {"name": "_LEVEL", "type": "int"},
                    {"name": "_EXTRA_FILES", "type": {"type": "array", "items": "string"}},
                    {"name": "_CREATION_TIME", "type": ["null", "long"], "default": null},
                    {"name": "_DELETE_ROW_COUNT", "type": ["null", "long"], "default": null},
                    {"name": "_EMBEDDED_FILE_INDEX", "type": ["null", "bytes"], "default": null},
                    {"name": "_FILE_SOURCE", "type": ["null", "int"], "default": null},
                    {"name": "_VALUE_STATS_COLS", "type": ["null", {"type": "array", "items": "string"}], "default": null},
                    {"name": "_EXTERNAL_PATH", "type": ["null", "string"], "default": null},
                    {"name": "_FIRST_ROW_ID", "type": ["null", "long"], "default": null},
                    {"name": "_WRITE_COLS", "type": ["null", {"type": "array", "items": "string"}], "default": null}
                ]
            }},
            {"name": "_TOTAL_BUCKETS", "type": "int"}
        ]
    }]"#;

    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/full-compaction-reordered-avro";
    let table = unpartitioned_table(
        &file_io,
        path,
        HashMap::from([
            ("manifest.target-file-size".into(), "8 mb".into()),
            ("manifest.merge-min-count".into(), "100".into()),
            (
                "manifest.full-compaction-threshold-size".into(),
                "1 gb".into(),
            ),
        ]),
    );
    setup_table_dirs(&file_io, path, &table).await;
    let commit = TableCommit::new(table, "test-user".into());

    // Commit 1: ADD a.parquet (normal Avro schema).
    let file_a = test_data_file("a.parquet", 10);
    commit
        .commit(vec![CommitMessage::new(
            EMPTY_SERIALIZED_ROW.to_vec(),
            0,
            vec![file_a.clone()],
        )])
        .await
        .unwrap();

    // Commit 2: DELETE a.parquet + ADD b.parquet, then rewrite delta manifest with
    // `_FILE` placed BEFORE `_TOTAL_BUCKETS` so early filter cannot fire.
    let file_b = test_data_file("b.parquet", 20);
    let mut msg2 = CommitMessage::new(EMPTY_SERIALIZED_ROW.to_vec(), 0, vec![file_b.clone()]);
    msg2.deleted_files.push(file_a.clone());
    commit.commit(vec![msg2]).await.unwrap();

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap2 = sm.get_latest_snapshot().await.unwrap().unwrap();
    let delta2 = read_delta_manifests(&file_io, path, &snap2).await;
    assert_eq!(delta2.len(), 1);
    let reordered_entries = vec![
        ManifestEntry::new(FileKind::Delete, vec![], 0, -1, file_a, 2),
        ManifestEntry::new(FileKind::Add, vec![], 0, -1, file_b, 2),
    ];
    let reordered_bytes = crate::spec::to_avro_bytes_with_compression(
        REORDERED_MANIFEST_SCHEMA,
        &reordered_entries,
        "zstd",
    )
    .unwrap();
    let reordered_len = reordered_bytes.len() as i64;
    let reordered_name = format!("manifest-{}-0", uuid::Uuid::new_v4());
    let delta2_path = format!("{path}/manifest/{reordered_name}");
    file_io
        .new_output(&delta2_path)
        .unwrap()
        .write(reordered_bytes.into())
        .await
        .unwrap();
    // Point snapshot-2 at the reordered manifest via a fresh manifest list so
    // immutable manifest caching and sized reads both see the reordered bytes.
    let updated_meta = ManifestFileMeta::new(
        reordered_name,
        reordered_len,
        delta2[0].num_added_files(),
        delta2[0].num_deleted_files(),
        delta2[0].partition_stats().clone(),
        delta2[0].schema_id(),
    );
    let new_delta_list_name = format!("manifest-list-{}-1", uuid::Uuid::new_v4());
    let delta_list_path = format!("{path}/manifest/{new_delta_list_name}");
    let snap2_list_size =
        ManifestList::write_with_size(&file_io, &delta_list_path, &[updated_meta], "zstd")
            .await
            .unwrap();
    let updated_snap2 = Snapshot::builder()
        .version(snap2.version())
        .uuid(snap2.uuid().map(ToString::to_string))
        .id(snap2.id())
        .schema_id(snap2.schema_id())
        .base_manifest_list(snap2.base_manifest_list().to_string())
        .base_manifest_list_size(snap2.base_manifest_list_size())
        .delta_manifest_list(new_delta_list_name)
        .delta_manifest_list_size(Some(snap2_list_size))
        .commit_user(snap2.commit_user().to_string())
        .commit_identifier(snap2.commit_identifier())
        .commit_kind(snap2.commit_kind().clone())
        .time_millis(snap2.time_millis())
        .total_record_count(snap2.total_record_count())
        .delta_record_count(snap2.delta_record_count())
        .build();
    file_io
        .new_output(&sm.snapshot_path(snap2.id()))
        .unwrap()
        .write(serde_json::to_vec(&updated_snap2).unwrap().into())
        .await
        .unwrap();

    // Force full compaction: `a.parquet` must be purged, `b.parquet` MUST survive!
    commit.compact_manifest().await.unwrap();
    let snap3 = sm.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(snap3.commit_kind(), &CommitKind::COMPACT);
    let active = read_active_file_names(&file_io, path, &snap3).await;
    assert_eq!(active, HashSet::from(["b.parquet".to_string()]));
    let base3 = read_base_manifests(&file_io, path, &snap3).await;
    assert!(base3.iter().all(|m| m.num_deleted_files() == 0));
}

/// Regression (H1): `compact_manifest()` must not pollute the caller's
/// `commit_user` checkpoint recovery watermark with `i64::MAX`.
#[tokio::test]
async fn compact_manifest_does_not_block_subsequent_checkpoint_recovery() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/compact-manifest-checkpoint-recovery";
    let table = unpartitioned_table(&file_io, path, HashMap::new());
    setup_table_dirs(&file_io, path, &table).await;
    let commit = TableCommit::new(table, "stream-user".into());

    commit
        .commit_with_identifier(
            vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.to_vec(),
                0,
                vec![test_data_file("cp-7.parquet", 10)],
            )],
            7,
        )
        .await
        .unwrap();
    commit
        .commit_with_identifier(
            vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.to_vec(),
                0,
                vec![test_data_file("cp-8.parquet", 10)],
            )],
            8,
        )
        .await
        .unwrap();

    // Explicit manifest compaction runs between checkpoints 8 and 9.
    commit.compact_manifest().await.unwrap();

    // Checkpoint 9 through `filter_and_commit_with_identifier` must NOT be filtered!
    // Create the backing dummy file path so recovery file-existence check passes.
    file_io
        .new_output(&format!("{path}/bucket-0/cp-9.parquet"))
        .unwrap()
        .write(bytes::Bytes::from_static(b"ok"))
        .await
        .unwrap();
    commit
        .filter_and_commit_with_identifier(
            vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.to_vec(),
                0,
                vec![test_data_file("cp-9.parquet", 10)],
            )],
            9,
        )
        .await
        .unwrap();

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap = sm.get_latest_snapshot().await.unwrap().unwrap();
    let active = read_active_file_names(&file_io, path, &snap).await;
    assert_eq!(
        active,
        HashSet::from([
            "cp-7.parquet".to_string(),
            "cp-8.parquet".to_string(),
            "cp-9.parquet".to_string(),
        ])
    );
}

/// Regression (H2): `compact_manifest()` must reject historical / time-traveled views.
#[tokio::test]
async fn compact_manifest_rejects_historical_table_view() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/compact-manifest-reject-historical";
    let table = unpartitioned_table(&file_io, path, HashMap::new());
    setup_table_dirs(&file_io, path, &table).await;
    let commit = TableCommit::new(table.clone(), "test-user".into());
    commit
        .commit(vec![CommitMessage::new(
            EMPTY_SERIALIZED_ROW.to_vec(),
            0,
            vec![test_data_file("f1.parquet", 1)],
        )])
        .await
        .unwrap();

    let historical = table
        .copy_with_time_travel(HashMap::from([("scan.snapshot-id".into(), "1".into())]))
        .await
        .unwrap();
    let err = TableCommit::new(historical, "test-user".into())
        .compact_manifest()
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("historical table"),
        "expected historical table rejection, got {err}"
    );
}

struct FailingOnceSnapshotCommit {
    attempts: Arc<AtomicUsize>,
}

#[async_trait]
impl SnapshotCommit for FailingOnceSnapshotCommit {
    async fn commit(
        &self,
        _base_snapshot_uuid: Option<&str>,
        _snapshot: &Snapshot,
        _branch: &str,
        _statistics: &[PartitionStatistics],
    ) -> Result<bool> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        Err(crate::Error::UnexpectedError {
            message: "simulated network timeout".into(),
            source: None,
        })
    }
}

/// Regression (M1): `compact_manifest()` must propagate uncertain publication
/// errors immediately without blindly retrying a second COMPACT snapshot.
#[tokio::test]
async fn compact_manifest_does_not_blindly_retry_on_uncertain_publication_error() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/compact-manifest-uncertain-error";
    let table = unpartitioned_table(&file_io, path, HashMap::new());
    setup_table_dirs(&file_io, path, &table).await;
    let commit = TableCommit::new(table.clone(), "test-user".into());
    for i in 0..2 {
        commit
            .commit(vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.to_vec(),
                0,
                vec![test_data_file(&format!("f{i}.parquet"), 1)],
            )])
            .await
            .unwrap();
    }

    let attempts = Arc::new(AtomicUsize::new(0));
    let mut failing = TableCommit::new(table, "test-user".into());
    failing.snapshot_commit = Arc::new(FailingOnceSnapshotCommit {
        attempts: attempts.clone(),
    });
    let err = failing.compact_manifest().await.unwrap_err();
    assert!(
        err.to_string().contains("outcome may be unknown"),
        "unexpected error: {err}"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

/// Regression (L2): Compacted manifest metadata records the max schema_id of
/// its entries rather than inflating to a newer evolved table schema.
#[tokio::test]
async fn compact_manifest_uses_entry_schema_id_after_schema_evolution() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/compact-manifest-schema-id";
    let table_v0 = unpartitioned_table(&file_io, path, HashMap::new());
    setup_table_dirs(&file_io, path, &table_v0).await;
    let commit_v0 = TableCommit::new(table_v0, "test-user".into());
    for i in 0..2 {
        commit_v0
            .commit(vec![CommitMessage::new(
                EMPTY_SERIALIZED_ROW.to_vec(),
                0,
                vec![test_data_file(&format!("old-s0-{i}.parquet"), 5)],
            )])
            .await
            .unwrap();
    }

    // Evolve table schema to id=1, then run compact_manifest via the v1 table.
    let v1_schema = TableSchema::new(
        1,
        &Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("extra", DataType::Int(IntType::new()))
            .option("write-only", "true")
            .build()
            .unwrap(),
    );
    file_io
        .new_output(&format!("{path}/schema/schema-1"))
        .unwrap()
        .write(serde_json::to_vec(&v1_schema).unwrap().into())
        .await
        .unwrap();
    let table_v1 = Table::new(
        file_io.clone(),
        crate::catalog::Identifier::new("default", "t"),
        path.to_string(),
        v1_schema,
        None,
    );
    TableCommit::new(table_v1, "test-user".into())
        .compact_manifest()
        .await
        .unwrap();

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap = sm.get_latest_snapshot().await.unwrap().unwrap();
    assert_eq!(snap.schema_id(), 0);
    let base = read_base_manifests(&file_io, path, &snap).await;
    assert_eq!(base.len(), 1);
    assert_eq!(base[0].schema_id(), 0);
}

/// Verify multi-column partition pruning including NULL partition values during
/// full compaction.
#[tokio::test]
async fn full_compaction_prunes_multi_column_and_null_partitions() {
    let file_io = FileIO::from_url("memory://").unwrap().build().unwrap();
    let path = "memory:/full-compaction-multi-col-null-part";
    let schema = TableSchema::new(
        0,
        &Schema::builder()
            .column("p1", DataType::Int(IntType::new()))
            .column("p2", DataType::Int(IntType::new()))
            .column("id", DataType::Int(IntType::new()))
            .partition_keys(["p1", "p2"])
            .option("write-only", "true")
            .option("manifest.target-file-size", "8 mb")
            .option("manifest.merge-min-count", "100")
            .option("manifest.full-compaction-threshold-size", "1 gb")
            .build()
            .unwrap(),
    );
    let table = Table::new(
        file_io.clone(),
        crate::catalog::Identifier::new("default", "t"),
        path.to_string(),
        schema,
        None,
    );
    setup_table_dirs(&file_io, path, &table).await;
    let mut commit = TableCommit::new(table, "test-user".into());

    let make_part = |p1: Option<i32>, p2: Option<i32>| {
        let mut b = BinaryRowBuilder::new(2);
        match p1 {
            Some(v) => b.write_datum(0, &Datum::Int(v), &DataType::Int(IntType::new())),
            None => b.write_null(0, &DataType::Int(IntType::new())),
        }
        match p2 {
            Some(v) => b.write_datum(1, &Datum::Int(v), &DataType::Int(IntType::new())),
            None => b.write_null(1, &DataType::Int(IntType::new())),
        }
        b.build().to_serialized_bytes()
    };

    let part_null = make_part(None, Some(10));
    let part_other = make_part(Some(5), Some(20));

    let deleted_null_file = test_data_file("null-del.parquet", 1);
    let mut null_files: Vec<DataFileMeta> = (0..80)
        .map(|_| test_data_file(&format!("null-{}.parquet", uuid::Uuid::new_v4()), 1))
        .collect();
    null_files.push(deleted_null_file.clone());
    commit
        .commit(vec![CommitMessage::new(part_null.clone(), 0, null_files)])
        .await
        .unwrap();

    let other_files: Vec<DataFileMeta> = (0..80)
        .map(|_| test_data_file(&format!("other-{}.parquet", uuid::Uuid::new_v4()), 1))
        .collect();
    commit
        .commit(vec![CommitMessage::new(part_other.clone(), 0, other_files)])
        .await
        .unwrap();

    let sm = SnapshotManager::new(file_io.clone(), path.to_string());
    let snap2 = sm.get_latest_snapshot().await.unwrap().unwrap();
    let initial = sm.read_data_manifests(&snap2).await.unwrap();
    assert_eq!(initial.len(), 2);
    let min_large = initial
        .iter()
        .map(ManifestFileMeta::file_size)
        .min()
        .unwrap();

    // Delete file in (NULL, 10) partition.
    let mut del_msg = CommitMessage::new(part_null.clone(), 0, vec![]);
    del_msg.deleted_files.push(deleted_null_file);
    commit.commit(vec![del_msg]).await.unwrap();

    // Trigger full compaction with target_size = min_large.
    commit.manifest_target_size = min_large;
    commit.compact_manifest().await.unwrap();

    let snap4 = sm.get_latest_snapshot().await.unwrap().unwrap();
    let base4 = read_base_manifests(&file_io, path, &snap4).await;
    let names: HashSet<&str> = base4.iter().map(ManifestFileMeta::file_name).collect();
    // (5, 20) manifest must be pruned and preserved untouched; (NULL, 10) must be rewritten.
    assert!(names.contains(initial[1].file_name()));
    assert!(!names.contains(initial[0].file_name()));
    assert!(base4.iter().all(|m| m.num_deleted_files() == 0));

    let active = read_active_file_names(&file_io, path, &snap4).await;
    assert!(!active.contains("null-del.parquet"));
    assert_eq!(active.len(), 160);
}
