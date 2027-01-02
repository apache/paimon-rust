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

//! Table commit logic for Paimon write operations.
//!
//! Reference: [org.apache.paimon.operation.FileStoreCommitImpl](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/operation/FileStoreCommitImpl.java)
//! and [pypaimon table_commit.py / file_store_commit.py](https://github.com/apache/paimon/blob/master/paimon-python/pypaimon/write/)

use crate::io::FileIO;
use crate::spec::stats::BinaryTableStats;
use crate::spec::FileKind;
use crate::spec::{
    extract_datum, java_cmp, merge_active_entries, BinaryRow, BinaryRowBuilder, CommitKind,
    CoreOptions, DataFileMeta, DataType, Datum, GlobalIndexColumnUpdateAction, IndexManifest,
    IndexManifestEntry, Manifest, ManifestEntry, ManifestFileMeta, ManifestList, PartitionComputer,
    PartitionStatistics, Predicate, Snapshot, EMPTY_SERIALIZED_ROW, MANIFEST_ENTRY_SCHEMA,
    POSTPONE_BUCKET,
};
use crate::table::commit_callback::{CommitCallback, CommitCallbackContext};
use crate::table::commit_message::CommitMessage;
use crate::table::format_table_commit::FormatTableCommit;
use crate::table::global_index_build_common::same_extra_field_ids;
use crate::table::global_index_scanner::RowRangeIndex;
use crate::table::index_file_path::committed_index_file_path;
use crate::table::partition_filter::PartitionFilter;
use crate::table::snapshot_commit::SnapshotCommit;
use crate::table::source::{is_data_evolution_normal_file, is_empty_partition, partition_key};
use crate::table::{RowRange, SnapshotManager, Table, TableScan};
use crate::Result;
use apache_avro::{to_value, Schema};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Batch commit identifier (i64::MAX), same as Python's BATCH_COMMIT_IDENTIFIER.
const BATCH_COMMIT_IDENTIFIER: i64 = i64::MAX;
/// Java RollingFileWriter.CHECK_ROLLING_RECORD_CNT.
const CHECK_ROLLING_RECORD_COUNT: usize = 1000;

#[cfg(test)]
mod auto_compaction_tests;
mod auto_index;
#[cfg(test)]
mod auto_index_tests;
mod auto_maintenance;
mod global_index_source_check;
mod index_commit;
mod manifest_merger;
#[cfg(test)]
mod manifest_merger_tests;
mod rest_lease;
mod row_id_fields;
mod row_id_rewrite;
pub use row_id_rewrite::{RowIdRewriteGroup, RowIdRewritePlan};

use index_commit::IndexChanges;
use rest_lease::{CommitLock, Lease};
mod row_tracking;

const DELETION_VECTORS_INDEX_TYPE: &str = "DELETION_VECTORS";

type PartitionBucketKey = (Vec<u8>, i32);
type RowIdRange = (i64, i64);
type ExistingRowIdRanges = HashMap<PartitionBucketKey, Vec<RowIdRange>>;

fn commit_file_identifier(entry: &ManifestEntry) -> crate::spec::Identifier {
    let mut identifier = entry.identifier();
    if is_empty_partition(&identifier.partition) {
        identifier.partition.clear();
    }
    identifier
}

fn validate_file_entries<'a>(entries: impl IntoIterator<Item = &'a ManifestEntry>) -> Result<()> {
    // Mirror Java FileEntry.mergeEntries while also rejecting repeated entries
    // of the same kind instead of letting two DELETEs cancel each other.
    #[derive(Default)]
    struct State {
        added: bool,
        deleted: bool,
        present: bool,
    }

    let mut files = HashMap::new();
    for entry in entries {
        let state = files
            .entry(commit_file_identifier(entry))
            .or_insert_with(State::default);
        let duplicate = match entry.kind() {
            FileKind::Add => {
                if state.present && !state.added {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "File conflict: trying to add file '{}' in bucket {} which is already present.",
                            entry.file().file_name,
                            entry.bucket(),
                        ),
                        source: None,
                    });
                }
                let duplicate = state.added;
                state.added = true;
                state.present = true;
                duplicate
            }
            FileKind::Delete => {
                let duplicate = state.deleted;
                state.deleted = true;
                state.present = !state.present;
                duplicate
            }
        };
        if duplicate {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Duplicate {} entry for file '{}' in bucket {}.",
                    match entry.kind() {
                        FileKind::Add => "ADD",
                        FileKind::Delete => "DELETE",
                    },
                    entry.file().file_name,
                    entry.bucket(),
                ),
                source: None,
            });
        }
    }
    Ok(())
}

fn validate_bucket_ownership(messages: &[CommitMessage]) -> Result<()> {
    let mut owners = HashSet::new();
    for message in messages {
        let Some(total_buckets) = message.total_buckets else {
            continue;
        };
        if total_buckets <= 0 || message.bucket < 0 || message.bucket >= total_buckets {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Invalid fixed bucket {} for total_buckets={total_buckets}; expected a bucket in [0, {total_buckets})",
                    message.bucket
                ),
                source: None,
            });
        }
        if message.new_files.is_empty() {
            continue;
        }
        if !owners.insert((message.partition.as_slice(), message.bucket)) {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Postpone fixed-bucket writer ownership conflict for bucket {}: route all rows for one partition and bucket to a single writer",
                    message.bucket
                ),
                source: None,
            });
        }
    }
    Ok(())
}

fn validate_fixed_bucket_commit_mode(messages: &[CommitMessage], overwrite: bool) -> Result<()> {
    if messages.iter().any(|message| {
        message.total_buckets.is_some() && message.is_fixed_bucket_overwrite() != overwrite
    }) {
        return Err(crate::Error::DataInvalid {
            message: format!(
                "Commit messages were prepared for {} but submitted as {}",
                if overwrite { "append" } else { "overwrite" },
                if overwrite { "overwrite" } else { "append" },
            ),
            source: None,
        });
    }
    Ok(())
}

fn reject_compact_increment(messages: &[CommitMessage]) -> Result<()> {
    // Java writes this increment in a separate COMPACT snapshot.
    if messages.iter().any(|message| {
        !message.compact_before.is_empty()
            || !message.compact_after.is_empty()
            || !message.compact_changelog_files.is_empty()
            || !message.compact_new_index_files.is_empty()
            || !message.compact_deleted_index_files.is_empty()
    }) {
        return Err(crate::Error::Unsupported {
            message: "Committing a compact increment requires a separate COMPACT snapshot.".into(),
        });
    }
    Ok(())
}

/// Table commit logic for Paimon write operations.
///
/// Provides atomic commit functionality including append, overwrite and truncate
#[derive(Clone)]
pub struct TableCommit {
    table: Table,
    snapshot_manager: SnapshotManager,
    snapshot_commit: Arc<dyn SnapshotCommit>,
    commit_user: String,
    ignore_empty_commit: bool,
    total_buckets: i32,
    // commit config
    discard_duplicate_files: bool,
    commit_max_retries: u32,
    commit_timeout_ms: u64,
    commit_min_retry_wait_ms: u64,
    commit_max_retry_wait_ms: u64,
    manifest_compression: String,
    manifest_target_size: i64,
    manifest_merge_min_count: usize,
    manifest_full_compaction_threshold_size: i64,
    manifest_merge_skip_on_write_only: bool,
    write_only: bool,
    manifest_read_parallelism: usize,
    manifest_sidecar_enabled: bool,
    row_tracking_enabled: bool,
    data_evolution_enabled: bool,
    deletion_vectors_enabled: bool,
    row_id_rewrite_limit: i64,
    partition_default_name: String,
    snapshot_properties: Option<HashMap<String, String>>,
    commit_callbacks: Vec<Arc<dyn CommitCallback>>,
}

impl TableCommit {
    pub fn new(table: Table, commit_user: String) -> Self {
        let snapshot_manager = table.snapshot_manager();
        let snapshot_commit = table.new_snapshot_commit(&snapshot_manager);
        let core_options = CoreOptions::new(table.schema().options());
        let ignore_empty_commit = core_options.snapshot_ignore_empty_commit();
        let total_buckets = core_options.bucket();
        let discard_duplicate_files = core_options.commit_discard_duplicate_files();
        let commit_max_retries = core_options.commit_max_retries();
        let commit_timeout_ms = core_options.commit_timeout_ms();
        let commit_min_retry_wait_ms = core_options.commit_min_retry_wait_ms();
        let commit_max_retry_wait_ms = core_options.commit_max_retry_wait_ms();
        let manifest_compression = core_options.manifest_compression().to_string();
        let manifest_target_size = core_options.manifest_target_size();
        let manifest_merge_min_count = core_options.manifest_merge_min_count();
        let manifest_full_compaction_threshold_size =
            core_options.manifest_full_compaction_threshold_size();
        let manifest_merge_skip_on_write_only = core_options.manifest_merge_skip_on_write_only();
        let write_only = core_options.write_only().unwrap_or(false);
        let manifest_read_parallelism =
            core_options
                .scan_manifest_parallelism()
                .unwrap_or_else(|_| {
                    std::thread::available_parallelism()
                        .map(|value| value.get())
                        .unwrap_or(1)
                });
        let manifest_sidecar_enabled = core_options.manifest_sidecar_enabled();
        let row_tracking_enabled = core_options.row_tracking_enabled();
        let data_evolution_enabled = core_options.data_evolution_enabled();
        let deletion_vectors_enabled = core_options.deletion_vectors_enabled();
        let partition_default_name = core_options.partition_default_name().to_string();
        Self {
            table,
            snapshot_manager,
            snapshot_commit,
            commit_user,
            ignore_empty_commit,
            total_buckets,
            discard_duplicate_files,
            commit_max_retries,
            commit_timeout_ms,
            commit_min_retry_wait_ms,
            commit_max_retry_wait_ms,
            manifest_compression,
            manifest_target_size,
            manifest_merge_min_count,
            manifest_full_compaction_threshold_size,
            manifest_merge_skip_on_write_only,
            write_only,
            manifest_read_parallelism,
            manifest_sidecar_enabled,
            row_tracking_enabled,
            data_evolution_enabled,
            deletion_vectors_enabled,
            row_id_rewrite_limit: 0,
            partition_default_name,
            snapshot_properties: None,
            commit_callbacks: Vec::new(),
        }
    }

    /// Register an idempotent notification for confirmed Paimon snapshots.
    pub fn add_commit_callback(&mut self, callback: Arc<dyn CommitCallback>) -> Result<()> {
        if self.table.is_format_table() {
            return Err(crate::Error::Unsupported {
                message: "Commit callbacks require a Paimon table snapshot".into(),
            });
        }
        self.commit_callbacks.push(callback);
        Ok(())
    }

    async fn notify_commit_callbacks(
        &self,
        snapshot: Snapshot,
        commit_entries: Vec<ManifestEntry>,
    ) -> Result<()> {
        if self.commit_callbacks.is_empty() {
            return Ok(());
        }
        let context = Arc::new(CommitCallbackContext {
            identifier: snapshot.commit_identifier(),
            snapshot,
            commit_entries,
        });
        for callback in &self.commit_callbacks {
            callback.call_shared(&context).await?;
        }
        Ok(())
    }

    /// Control empty APPEND snapshots. Java stream commits set this to false.
    pub fn with_ignore_empty_commit(mut self, ignore_empty_commit: bool) -> Self {
        self.ignore_empty_commit = ignore_empty_commit;
        self
    }

    /// Check logical row-ID/column conflicts before rebasing staged updates.
    ///
    /// Both snapshot IDs are resolved through this table's snapshot manager.
    /// Files retain their historical field identities across compatible schema
    /// changes. Updated fields must still exist in the current schema, even
    /// when DDL has not published a new data snapshot.
    /// Like Java's `checkRowIdFromSnapshot(..., false)`, COMPACT snapshots are
    /// excluded: the caller may rewrite physical layouts only after this check
    /// has rejected concurrent logical writes. This method publishes nothing
    /// and never deletes prepared files, including on an uncertain outcome.
    pub async fn check_row_id_conflicts(
        &self,
        messages: &[CommitMessage],
        latest_snapshot_id: i64,
        check_from_snapshot: i64,
    ) -> Result<()> {
        if check_from_snapshot <= 0 || check_from_snapshot > latest_snapshot_id {
            return Err(crate::Error::DataInvalid {
                message:
                    "Row-ID conflict checks require 0 < check-from snapshot <= latest snapshot"
                        .into(),
                source: None,
            });
        }
        if self.check_from_snapshot(messages)? != Some(check_from_snapshot) {
            return Err(crate::Error::DataInvalid {
                message: "Row-ID conflict check baseline must match the commit messages".into(),
                source: None,
            });
        }
        super::write_builder::ensure_table_write_authorized(&self.table)?;
        if !self.data_evolution_enabled {
            return Err(crate::Error::Unsupported {
                message: "Row-ID conflict checks require a data-evolution table".into(),
            });
        }
        reject_compact_increment(messages)?;
        let latest = self
            .snapshot_manager
            .get_snapshot(latest_snapshot_id)
            .await?;
        if check_from_snapshot != latest_snapshot_id {
            self.snapshot_manager
                .get_snapshot(check_from_snapshot)
                .await?;
        }
        let files = messages
            .iter()
            .flat_map(|message| &message.new_files)
            .filter(|file| Self::references_existing_rows(file, latest.next_row_id()))
            .cloned()
            .collect::<Vec<_>>();
        if !files.is_empty() {
            let schema = self.latest_row_id_schema().await?;
            self.validate_row_id_update_fields(&schema, &files).await?;
        }
        self.check_row_id_from_snapshot(
            Some(&latest),
            &self.messages_to_entries(messages),
            Some(check_from_snapshot),
        )
        .await
    }

    /// Attach caller properties to snapshots published by this committer.
    ///
    /// Like Java's ManifestCommittable properties, these describe the current
    /// commit and are not inherited from the previous snapshot. Empty maps are
    /// omitted. Clone the committer to configure metadata for a single call
    /// while retaining its publication environment and retry configuration.
    pub fn with_snapshot_properties(mut self, properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = (!properties.is_empty()).then_some(properties);
        self
    }

    /// Java StreamTableCommit.filterAndCommit: sort identifiers and return the
    /// number of groups remaining after filtering against committed snapshots.
    pub async fn filter_and_commit(
        &self,
        mut commits: Vec<(i64, Vec<CommitMessage>)>,
    ) -> Result<usize> {
        if self.table.is_format_table() {
            return Err(crate::Error::Unsupported {
                message: "Format Table commits have no checkpoint identifiers".into(),
            });
        }
        super::write_builder::ensure_table_write_authorized(&self.table)?;
        commits.sort_by_key(|(id, _)| *id);
        for pair in commits.windows(2) {
            if pair[0].0 == pair[1].0 {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Duplicate commit identifier {} in recovery batch",
                        pair[0].0
                    ),
                    source: None,
                });
            }
        }
        let latest = self.snapshot_manager.get_latest_snapshot().await?;
        let mut pending = Vec::new();
        let mut recovered = Vec::new();
        for (id, messages) in commits {
            if !self.is_committed_identifier(&latest, id).await? {
                pending.push((id, messages));
            } else if self
                .auto_compaction_enabled(messages.iter().any(|m| !m.new_files.is_empty()))?
                || self
                    .auto_index_enabled(messages.iter().any(|m| !m.new_files.is_empty()))
                    .await?
            {
                let kind = direct_commit_kind(
                    &self.messages_to_entries(&messages),
                    &self.messages_to_index_entries(&messages),
                );
                recovered.push((id, kind));
            }
        }
        // Java checks every pending checkpoint before publishing any snapshot.
        // Filtered checkpoints may reference files already expired by retention.
        // A lone checkpoint checks its files in try_commit if no maintenance
        // can publish a snapshot before it.
        if pending.len() > 1 || !recovered.is_empty() {
            for (_, messages) in &pending {
                self.check_recovery_files(messages).await?;
            }
        }
        let count = pending.len();
        for (id, kind) in recovered {
            self.recover_maintenance_after_write(id, &kind).await?;
        }
        for (id, messages) in pending {
            self.commit_with_identifier_impl(messages, id, true).await?;
        }
        Ok(count)
    }

    async fn check_recovery_files(&self, messages: &[CommitMessage]) -> Result<()> {
        reject_compact_increment(messages)?;
        self.check_recovery_entries(
            &self.messages_to_entries(messages),
            &self.messages_to_changelog_entries(messages),
            &self.messages_to_index_entries(messages),
        )
        .await
    }

    /// Commit new files in APPEND mode.
    pub async fn commit(&self, commit_messages: Vec<CommitMessage>) -> Result<()> {
        self.commit_with_identifier(commit_messages, BATCH_COMMIT_IDENTIFIER)
            .await
    }

    /// Publish prepared compaction results in one COMPACT snapshot.
    /// Results must belong to one plan; independent subsets may be submitted separately.
    /// Retrying the same tasks with this commit user is idempotent, regardless of order.
    /// Never abort prepared files merely because publication returned an error.
    pub async fn commit_compact(
        &self,
        results: Vec<super::CompactResult>,
    ) -> Result<super::CompactMetrics> {
        super::compact::ensure_supported(&self.table)?;
        if results.is_empty() {
            return Ok(super::CompactMetrics::default());
        }
        let prepared = super::compact::prepare_results(&self.table, &results)?;
        let maintain_indexes = self.auto_index_enabled(true).await?;
        let planned_snapshot_id = prepared.snapshot_id;
        let mut commit = self.clone();
        // One stable identity per plan and task subset, allowing repeated plans
        // and idempotent retry without consuming the caller's checkpoint sequence.
        commit.commit_user = format!("{}-compact-{}", self.commit_user, prepared.commit_suffix);
        let outcome = commit
            .try_commit(
                CommitEntriesPlan::Compact {
                    entries: prepared.entries,
                    changelog_entries: prepared.changelog_entries,
                    deletion_vector_updates: prepared.deletion_vector_updates,
                    index_entries: prepared.index_entries,
                    schema_id: prepared.schema_id,
                    read_snapshot: prepared.read_snapshot,
                    planned_snapshot_id: prepared.snapshot_id,
                    automatic: None,
                },
                BATCH_COMMIT_IDENTIFIER,
                true,
            )
            .await?;
        if maintain_indexes {
            let written = match outcome {
                CommitOutcome::Published(snapshot) => Some(*snapshot),
                CommitOutcome::Filtered => {
                    let latest = commit.snapshot_manager.get_latest_snapshot().await?;
                    commit
                        .find_duplicate_commit(
                            planned_snapshot_id.saturating_add(1),
                            &latest,
                            BATCH_COMMIT_IDENTIFIER,
                            &CommitKind::COMPACT,
                        )
                        .await?
                }
                CommitOutcome::Empty => None,
            };
            if let Some(snapshot) = written {
                commit.index_after_write(&snapshot).await?;
            }
        }
        Ok(prepared.metrics)
    }

    /// Delete files prepared by compaction results that were never submitted.
    /// Every file is attempted; the error names each file left behind.
    /// Never call it after `commit_compact` starts: an uncertain commit may
    /// already reference them.
    pub async fn abort_compact(&self, results: &[super::CompactResult]) -> Result<()> {
        let messages: Vec<_> = results
            .iter()
            .map(super::CompactResult::abort_message)
            .collect();
        let failed = self.delete_new_files(&messages).await?;
        if failed.is_empty() {
            return Ok(());
        }
        Err(crate::Error::UnexpectedError {
            message: format!(
                "Failed to delete files of unsubmitted compaction results: {}",
                failed.join(", ")
            ),
            source: None,
        })
    }

    /// Commit new files with a caller-provided commit identifier.
    ///
    /// Identifiers must increase monotonically for a given `commit_user`.
    /// All messages for one identifier must be submitted in a single call.
    /// This method does not filter previously committed identifiers. Use
    /// [`Self::filter_and_commit_with_identifier`] when retrying an uncertain
    /// commit result.
    pub async fn commit_with_identifier(
        &self,
        commit_messages: Vec<CommitMessage>,
        commit_identifier: i64,
    ) -> Result<()> {
        if self.table.is_format_table() {
            return FormatTableCommit::new(&self.table)
                .append(&commit_messages)
                .await;
        }
        self.commit_with_identifier_impl(commit_messages, commit_identifier, false)
            .await
    }

    /// Filter a previously committed identifier, then commit if it is new.
    ///
    /// Identifiers must increase monotonically for a given `commit_user`. This
    /// method is intended for retrying the same uncertain result; regular
    /// commits should use [`Self::commit_with_identifier`].
    pub async fn filter_and_commit_with_identifier(
        &self,
        commit_messages: Vec<CommitMessage>,
        commit_identifier: i64,
    ) -> Result<()> {
        // Filter before inspecting row-id baselines. Older checkpoints may
        // already have been published with different snapshots per writer.
        self.filter_and_commit(vec![(commit_identifier, commit_messages)])
            .await
            .map(|_| ())
    }

    async fn commit_with_identifier_impl(
        &self,
        commit_messages: Vec<CommitMessage>,
        commit_identifier: i64,
        filter_committed: bool,
    ) -> Result<()> {
        // A commit validates against the existing snapshot.
        // A refusal here must not clean up: a retry with an identifier that
        // already committed names files a snapshot references.
        super::write_builder::ensure_table_write_authorized(&self.table)?;
        reject_compact_increment(&commit_messages)?;
        validate_fixed_bucket_commit_mode(&commit_messages, false)?;
        validate_bucket_ownership(&commit_messages)?;

        if commit_messages.is_empty() && self.ignore_empty_commit {
            return Ok(());
        }

        let entries = self.messages_to_entries(&commit_messages);
        let changelog_entries = self.messages_to_changelog_entries(&commit_messages);
        let new_index_entries = self.messages_to_index_entries(&commit_messages);
        let check_from_snapshot = self.check_from_snapshot(&commit_messages)?;
        // Never delete CommitMessage files on failure. A previous attempt may
        // have published them even when the caller received an exception.
        self.commit_with_maintenance(
            CommitEntriesPlan::Direct {
                entries,
                changelog_entries,
                new_index_entries,
                check_from_snapshot,
            },
            commit_identifier,
            filter_committed,
        )
        .await
    }

    /// Overwrite partitions with new data.
    ///
    /// When `static_partitions` is `None`, extracts the set of partitions
    /// touched by `commit_messages` and overwrites only those (dynamic partition overwrite).
    /// When `static_partitions` is `Some`, uses the caller-provided partition spec
    /// to determine which partitions to replace (static partition overwrite).
    /// A partial spec (not all partition keys specified) uses predicate-based filtering
    /// so that all matching partitions are overwritten.
    /// For unpartitioned tables this is a full table overwrite.
    ///
    /// When `static_partitions` is `Some` but `commit_messages` is empty,
    /// the specified partitions are truncated (all existing data removed, nothing written).
    pub async fn overwrite(
        &self,
        commit_messages: Vec<CommitMessage>,
        static_partitions: Option<HashMap<String, Option<Datum>>>,
    ) -> Result<()> {
        if self.table.is_format_table() {
            return FormatTableCommit::new(&self.table)
                .overwrite(&commit_messages, static_partitions.as_ref())
                .await;
        }
        self.overwrite_impl(
            commit_messages,
            static_partitions,
            BATCH_COMMIT_IDENTIFIER,
            false,
        )
        .await
    }

    /// Overwrite partitions with a caller-provided commit identifier.
    ///
    /// A previously committed identifier is filtered so retrying an uncertain
    /// result cannot re-execute the destructive operation.
    pub async fn overwrite_with_identifier(
        &self,
        commit_messages: Vec<CommitMessage>,
        static_partitions: Option<HashMap<String, Option<Datum>>>,
        commit_identifier: i64,
    ) -> Result<()> {
        if self.table.is_format_table() {
            return Err(crate::Error::Unsupported {
                message: "Format Table overwrites have no checkpoint identifiers".into(),
            });
        }
        self.overwrite_impl(commit_messages, static_partitions, commit_identifier, true)
            .await
    }

    async fn overwrite_impl(
        &self,
        commit_messages: Vec<CommitMessage>,
        static_partitions: Option<HashMap<String, Option<Datum>>>,
        commit_identifier: i64,
        filter_committed: bool,
    ) -> Result<()> {
        // A commit validates against the existing snapshot.
        super::write_builder::ensure_table_write_authorized(&self.table)?;
        reject_compact_increment(&commit_messages)?;
        validate_fixed_bucket_commit_mode(&commit_messages, true)?;
        validate_bucket_ownership(&commit_messages)?;

        if commit_messages.is_empty()
            && static_partitions.is_none()
            && !self.table.schema().partition_fields().is_empty()
        {
            return Ok(());
        }

        let new_entries = self.messages_to_entries(&commit_messages);
        let new_index_entries = self.messages_to_index_entries(&commit_messages);
        let has_new_data_entries = new_entries
            .iter()
            .any(|entry| *entry.kind() == FileKind::Add);
        let has_static_partitions = static_partitions.is_some();

        let partition_filter = if let Some(sp) = static_partitions {
            self.validate_partition_spec_keys(&sp)?;
            let partition_fields = self.table.schema().partition_fields();
            Some(self.build_static_partition_predicate(&sp, &partition_fields)?)
        } else if !self.table.schema().partition_fields().is_empty() && !has_new_data_entries {
            return Ok(());
        } else {
            self.build_dynamic_partition_filter(&new_entries)?
        };

        if has_static_partitions {
            if let Some(filter) = partition_filter.as_ref() {
                self.validate_static_overwrite_entries(filter, &new_entries)?;
            }
        }

        let check_from_snapshot = self.check_from_snapshot(&commit_messages)?;

        self.commit_with_maintenance(
            CommitEntriesPlan::Overwrite {
                partition_filter,
                new_entries,
                new_index_entries,
                check_from_snapshot,
                cached_snapshot: None,
                cached_entries: Vec::new(),
                full_scan_count: 0,
                delta_probe_count: 0,
            },
            commit_identifier,
            filter_committed,
        )
        .await
    }

    /// Build a predicate-based partition filter from a partial static partition spec.
    fn build_static_partition_predicate(
        &self,
        static_partitions: &HashMap<String, Option<Datum>>,
        partition_fields: &[crate::spec::DataField],
    ) -> Result<PartitionFilter> {
        use crate::spec::PredicateBuilder;
        if static_partitions.is_empty() {
            return Ok(PartitionFilter::from_predicate(
                Predicate::AlwaysTrue,
                partition_fields,
            ));
        }
        let pb = PredicateBuilder::new(partition_fields);
        let combined = self.partition_spec_predicate(&pb, static_partitions)?;
        Ok(PartitionFilter::from_predicate(combined, partition_fields))
    }

    /// Build a dynamic partition filter from the partitions present in new data entries.
    ///
    /// Returns `None` for unpartitioned tables (full table overwrite).
    /// Uses `PartitionSet` for O(1) byte-level matching.
    fn build_dynamic_partition_filter(
        &self,
        entries: &[ManifestEntry],
    ) -> Result<Option<PartitionFilter>> {
        let partition_fields = self.table.schema().partition_fields();
        if partition_fields.is_empty() {
            return Ok(None);
        }

        let mut partition_bytes_set: HashSet<Vec<u8>> = HashSet::new();
        for entry in entries {
            if *entry.kind() == FileKind::Add {
                partition_bytes_set.insert(entry.partition().to_vec());
            }
        }

        Ok(Some(PartitionFilter::from_partition_set(
            partition_bytes_set,
            &partition_fields,
        )?))
    }

    /// Build a partition filter from manifest entries for scan pushdown.
    ///
    /// Returns `None` for unpartitioned tables (scan everything).
    /// Uses `PartitionSet` for O(1) byte-level matching.
    fn build_entries_partition_filter(
        &self,
        entries: &[&ManifestEntry],
    ) -> Result<Option<PartitionFilter>> {
        let partition_fields = self.table.schema().partition_fields();
        if partition_fields.is_empty() {
            return Ok(None);
        }

        let mut partition_bytes_set: HashSet<Vec<u8>> = HashSet::new();
        for entry in entries {
            partition_bytes_set.insert(entry.partition().to_vec());
        }

        Ok(Some(PartitionFilter::from_partition_set(
            partition_bytes_set,
            &partition_fields,
        )?))
    }

    fn build_partition_filter_from_specs(
        &self,
        partitions: &[HashMap<String, Option<Datum>>],
    ) -> Result<PartitionFilter> {
        let partition_fields = self.table.schema().partition_fields();
        if partition_fields.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "Cannot drop partitions from an unpartitioned table.".to_string(),
                source: None,
            });
        }

        use crate::spec::PredicateBuilder;
        let pb = PredicateBuilder::new(&partition_fields);
        let mut predicates = Vec::new();
        for partition in partitions {
            self.validate_partition_spec_keys(partition)?;
            if !partition.is_empty() {
                predicates.push(self.partition_spec_predicate(&pb, partition)?);
            }
        }

        if predicates.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "Failed to build partition filter for drop_partitions.".to_string(),
                source: None,
            });
        }

        Ok(PartitionFilter::from_predicate(
            Predicate::or(predicates),
            &partition_fields,
        ))
    }

    fn partition_spec_predicate(
        &self,
        pb: &crate::spec::PredicateBuilder,
        partition: &HashMap<String, Option<Datum>>,
    ) -> Result<Predicate> {
        let predicates = partition
            .iter()
            .map(|(key, value)| self.partition_value_predicate(pb, key, value))
            .collect::<Result<Vec<_>>>()?;
        Ok(Predicate::and(predicates))
    }

    fn partition_value_predicate(
        &self,
        pb: &crate::spec::PredicateBuilder,
        key: &str,
        value: &Option<Datum>,
    ) -> Result<Predicate> {
        match value {
            None => pb.is_null(key),
            Some(Datum::String(value)) if value == &self.partition_default_name => pb.is_null(key),
            Some(datum) => pb.equal(key, datum.clone()),
        }
    }

    fn validate_partition_spec_keys(
        &self,
        partition: &HashMap<String, Option<Datum>>,
    ) -> Result<()> {
        let partition_keys: HashSet<&str> = self
            .table
            .schema()
            .partition_keys()
            .iter()
            .map(String::as_str)
            .collect();
        for key in partition.keys() {
            if !partition_keys.contains(key.as_str()) {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Partition spec key '{key}' is not a partition column. Partition keys are: {:?}.",
                        self.table.schema().partition_keys()
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }

    fn validate_static_overwrite_entries(
        &self,
        partition_filter: &PartitionFilter,
        new_entries: &[ManifestEntry],
    ) -> Result<()> {
        for entry in new_entries {
            if *entry.kind() == FileKind::Add
                && !partition_filter.matches_entry(entry.partition())?
            {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Trying to overwrite static partition, but file '{}' in bucket {} does not belong to this partition.",
                        entry.file().file_name,
                        entry.bucket(),
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }

    /// Drop specific partitions (OVERWRITE with only deletes).
    pub async fn truncate_partitions(
        &self,
        partitions: Vec<HashMap<String, Option<Datum>>>,
    ) -> Result<()> {
        self.truncate_partitions_impl(partitions, BATCH_COMMIT_IDENTIFIER, false)
            .await
    }

    /// Drop specific partitions with a caller-provided commit identifier.
    ///
    /// A previously committed identifier is filtered so retrying an uncertain
    /// result cannot delete data committed in between.
    pub async fn truncate_partitions_with_identifier(
        &self,
        partitions: Vec<HashMap<String, Option<Datum>>>,
        commit_identifier: i64,
    ) -> Result<()> {
        self.truncate_partitions_impl(partitions, commit_identifier, true)
            .await
    }

    async fn truncate_partitions_impl(
        &self,
        partitions: Vec<HashMap<String, Option<Datum>>>,
        commit_identifier: i64,
        filter_committed: bool,
    ) -> Result<()> {
        // A commit validates against the existing snapshot.
        self.ensure_not_format_table()?;
        super::write_builder::ensure_table_write_authorized(&self.table)?;

        if partitions.is_empty() {
            return Ok(());
        }

        let partition_filter = self.build_partition_filter_from_specs(&partitions)?;

        self.try_commit(
            CommitEntriesPlan::Overwrite {
                partition_filter: Some(partition_filter),
                new_entries: vec![],
                new_index_entries: vec![],
                check_from_snapshot: None,
                cached_snapshot: None,
                cached_entries: Vec::new(),
                full_scan_count: 0,
                delta_probe_count: 0,
            },
            commit_identifier,
            filter_committed,
        )
        .await
        .map(|_| ())
    }

    /// Python-compatible alias for dropping partitions.
    pub async fn drop_partitions(
        &self,
        partitions: Vec<HashMap<String, Option<Datum>>>,
    ) -> Result<()> {
        if partitions.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "Partitions list cannot be empty.".to_string(),
                source: None,
            });
        }
        self.truncate_partitions(partitions).await
    }

    /// Python-compatible alias for dropping partitions with a caller-provided
    /// commit identifier. Unlike `truncate_partitions`, an empty partition list
    /// is rejected just like `FileStoreCommit.drop_partitions`.
    pub async fn drop_partitions_with_identifier(
        &self,
        partitions: Vec<HashMap<String, Option<Datum>>>,
        commit_identifier: i64,
    ) -> Result<()> {
        super::write_builder::ensure_table_write_authorized(&self.table)?;

        if partitions.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "Partitions list cannot be empty.".to_string(),
                source: None,
            });
        }
        self.truncate_partitions_with_identifier(partitions, commit_identifier)
            .await
    }

    /// Truncate the entire table (OVERWRITE with no filter, only deletes).
    pub async fn truncate_table(&self) -> Result<()> {
        self.truncate_table_impl(BATCH_COMMIT_IDENTIFIER, false)
            .await
    }

    /// Truncate the entire table with a caller-provided commit identifier.
    ///
    /// A previously committed identifier is filtered so retrying an uncertain
    /// result cannot delete data committed in between.
    pub async fn truncate_table_with_identifier(&self, commit_identifier: i64) -> Result<()> {
        self.truncate_table_impl(commit_identifier, true).await
    }

    async fn truncate_table_impl(
        &self,
        commit_identifier: i64,
        filter_committed: bool,
    ) -> Result<()> {
        // A commit validates against the existing snapshot.
        self.ensure_not_format_table()?;
        super::write_builder::ensure_table_write_authorized(&self.table)?;

        self.try_commit(
            CommitEntriesPlan::Overwrite {
                partition_filter: None,
                new_entries: vec![],
                new_index_entries: vec![],
                check_from_snapshot: None,
                cached_snapshot: None,
                cached_entries: Vec::new(),
                full_scan_count: 0,
                delta_probe_count: 0,
            },
            commit_identifier,
            filter_committed,
        )
        .await
        .map(|_| ())
    }

    /// A Format Table has no snapshots, so an overwrite commit would find nothing to delete and
    /// report success; see [`crate::table::FormatTableTruncator`].
    fn ensure_not_format_table(&self) -> Result<()> {
        if CoreOptions::new(self.table.schema().options()).is_format_table() {
            return Err(crate::Error::Unsupported {
                message: format!(
                    "Format Table {} cannot be truncated through a snapshot commit; use \
                     FormatTableTruncator or TRUNCATE TABLE in SQL",
                    self.table.identifier().full_name()
                ),
            });
        }
        Ok(())
    }

    /// Explicitly compact the table's manifest files using Java Paimon's forced
    /// full-compaction strategy (`manifest.merge-min-count = 1`,
    /// `manifest.full-compaction-threshold-size = 1B`).
    ///
    /// Commits a `COMPACT` snapshot with an empty delta manifest list if any
    /// manifests were compacted; returns `Ok(())` without committing when the
    /// table has no snapshot or no compaction is needed.
    ///
    /// Explicit manifest compaction is not affected by `write-only` or
    /// `manifest.merge.skip-on-write-only`.
    pub async fn compact_manifest(&self) -> Result<()> {
        if self.table.is_format_table() {
            return Err(crate::Error::Unsupported {
                message: "Manifest compaction requires a Paimon table".into(),
            });
        }
        super::write_builder::ensure_table_write_authorized(&self.table)?;
        if self.table.is_time_traveled()
            || self
                .table
                .schema()
                .core_options()
                .has_time_travel_selector()
        {
            return Err(crate::Error::DataInvalid {
                message: "Cannot compact manifests through a historical table".into(),
                source: None,
            });
        }
        if let Some(env) = self.table.rest_env() {
            if env.identifier().parsed_object_name()?.branch_or_default() != self.table.branch() {
                return Err(crate::Error::DataInvalid {
                    message: "Manifest compaction requires the REST identity of the target branch"
                        .into(),
                    source: None,
                });
            }
        }

        // Use a dedicated maintenance identity so `BATCH_COMMIT_IDENTIFIER`
        // (`i64::MAX`) never advances the caller's checkpoint recovery watermarks.
        let maintenance_user = format!(
            "{}-manifest-compact-{}",
            self.commit_user,
            uuid::Uuid::new_v4()
        );
        let mut retries = CommitRetries {
            started_ms: current_time_millis(),
            count: 0,
            first_publication: None,
            last_error: None,
        };
        let lock = CommitLock::new(self, &maintenance_user)?;
        let mut lease: Option<Lease> = None;
        let forced_options = manifest_merger::ManifestMergeOptions {
            target_size: self.manifest_target_size,
            merge_min_count: 1,
            full_compaction_threshold_size: 1,
            read_parallelism: self.manifest_read_parallelism,
        };

        let result = async {
            loop {
                let Some(latest_snapshot) = self.snapshot_manager.get_latest_snapshot().await?
                else {
                    return Ok(());
                };
                let new_snapshot_id = latest_snapshot.id() + 1;

                let mut created_files = Vec::new();
                let prepared: Result<Option<Snapshot>> = async {
                    let merge_before = self
                        .snapshot_manager
                        .read_data_manifests(&latest_snapshot)
                        .await?;
                    if merge_before.is_empty() {
                        return Ok(None);
                    }
                    let merge_after = manifest_merger::merge(
                        self,
                        merge_before.clone(),
                        forced_options,
                        &mut created_files,
                    )
                    .await?;

                    let before_names: HashSet<&str> = merge_before
                        .iter()
                        .map(ManifestFileMeta::file_name)
                        .collect();
                    let after_names: HashSet<&str> = merge_after
                        .iter()
                        .map(ManifestFileMeta::file_name)
                        .collect();
                    if before_names == after_names {
                        return Ok(None);
                    }

                    let file_io = self.snapshot_manager.file_io();
                    let manifest_dir = self.snapshot_manager.manifest_dir();
                    let unique_id = uuid::Uuid::new_v4();
                    let base_manifest_list_name = format!("manifest-list-{unique_id}-0");
                    let delta_manifest_list_name = format!("manifest-list-{unique_id}-1");
                    let base_manifest_list_path =
                        format!("{manifest_dir}/{base_manifest_list_name}");
                    let delta_manifest_list_path =
                        format!("{manifest_dir}/{delta_manifest_list_name}");

                    created_files.push(base_manifest_list_path.clone());
                    let base_manifest_list_size = ManifestList::write_with_size(
                        file_io,
                        &base_manifest_list_path,
                        &merge_after,
                        &self.manifest_compression,
                    )
                    .await?;

                    created_files.push(delta_manifest_list_path.clone());
                    let delta_manifest_list_size = ManifestList::write_with_size(
                        file_io,
                        &delta_manifest_list_path,
                        &[],
                        &self.manifest_compression,
                    )
                    .await?;

                    let snapshot = Snapshot::builder()
                        .version(3)
                        .uuid(Some(uuid::Uuid::new_v4().to_string()))
                        .id(new_snapshot_id)
                        .schema_id(latest_snapshot.schema_id())
                        .base_manifest_list(base_manifest_list_name)
                        .base_manifest_list_size(Some(base_manifest_list_size))
                        .delta_manifest_list(delta_manifest_list_name)
                        .delta_manifest_list_size(Some(delta_manifest_list_size))
                        .commit_user(maintenance_user.clone())
                        .commit_identifier(BATCH_COMMIT_IDENTIFIER)
                        .commit_kind(CommitKind::COMPACT)
                        .time_millis(current_time_millis())
                        .total_record_count(latest_snapshot.total_record_count())
                        .delta_record_count(Some(0))
                        .watermark(latest_snapshot.watermark())
                        .statistics(latest_snapshot.statistics().map(ToString::to_string))
                        .next_row_id(latest_snapshot.next_row_id())
                        .index_manifest(latest_snapshot.index_manifest().map(ToString::to_string))
                        .properties(latest_snapshot.properties().cloned())
                        .refresh_state(latest_snapshot.refresh_state().cloned())
                        .build();

                    Ok(Some(snapshot))
                }
                .await;

                let snapshot = match prepared {
                    Ok(Some(snapshot)) => snapshot,
                    Ok(None) => {
                        self.clean_unpublished_files(created_files).await;
                        return Ok(());
                    }
                    Err(error) => {
                        self.clean_unpublished_files(created_files).await;
                        return Err(error);
                    }
                };

                if let Some(held) = lease.as_ref() {
                    if let Err(error) = held.check() {
                        Lease::close(&mut lease).await;
                        self.clean_unpublished_files(created_files).await;
                        retries.last_error.get_or_insert(error);
                        self.check_retry_budget(&mut retries, new_snapshot_id)?;
                        let retry_lock = lock
                            .as_ref()
                            .filter(|_| retries.first_publication.is_some());
                        lease = self
                            .wait_for_commit_retry(retry_lock, &mut retries.count)
                            .await?;
                        continue;
                    }
                }

                let published = self
                    .snapshot_commit
                    .commit(latest_snapshot.uuid(), &snapshot, self.table.branch(), &[])
                    .await;
                Lease::close(&mut lease).await;
                match published {
                    Ok(true) => return Ok(()),
                    Ok(false) => {
                        retries.first_publication.get_or_insert(new_snapshot_id);
                    }
                    Err(error) => {
                        // Publication outcome is unknown; retain prepared files and
                        // surface the error without blindly publishing a second COMPACT,
                        // matching Java `FileStoreCommitImpl.commitSnapshotImpl`.
                        return Err(crate::Error::UnexpectedError {
                            message:
                                "Manifest compaction outcome may be unknown; retain prepared files"
                                    .into(),
                            source: Some(Box::new(error)),
                        });
                    }
                }

                self.check_retry_budget(&mut retries, new_snapshot_id)?;
                let retry_lock = lock
                    .as_ref()
                    .filter(|_| retries.first_publication.is_some());
                lease = self
                    .wait_for_commit_retry(retry_lock, &mut retries.count)
                    .await?;
            }
        }
        .await;
        Lease::close(&mut lease).await;
        result
    }

    /// Delete new files for an explicitly abandoned, known-uncommitted write.
    ///
    /// Mirrors Java `FileStoreCommitImpl.abort`; removed inputs are preserved.
    /// Call only when these messages will never be submitted. Never call after
    /// a commit whose outcome is unknown: publication may have succeeded before
    /// its response failed. File deletion is best-effort.
    ///
    /// Format Tables follow Java two-phase cleanup instead: discard staging,
    /// roll back unregistered append targets and preserve overwrite replacements
    /// or successfully registered append files.
    pub async fn abort(&self, commit_messages: &[CommitMessage]) -> Result<()> {
        if self.table.is_format_table() {
            return FormatTableCommit::new(&self.table)
                .abort(commit_messages)
                .await;
        }
        self.delete_new_files(commit_messages).await?;
        Ok(())
    }

    /// Delete new files of known-uncommitted messages, continuing past failures.
    /// Returns each path that could not be deleted with its error.
    async fn delete_new_files(&self, commit_messages: &[CommitMessage]) -> Result<Vec<String>> {
        CoreOptions::new(self.table.schema().options())
            .ensure_type_paimon_served(&self.table.identifier().full_name())?;
        super::write_builder::ensure_table_write_allowed(&self.table)?;

        let table_path = self.table.location().trim_end_matches('/');
        let index_file_in_data_file_dir =
            CoreOptions::new(self.table.schema().options()).index_file_in_data_file_dir();

        let mut failed = Vec::new();
        for message in commit_messages {
            let bucket_path = self.bucket_path(&message.partition, message.bucket)?;
            for file in message
                .new_files
                .iter()
                .chain(message.new_changelog_files.iter())
                .chain(message.compact_after.iter())
                .chain(message.compact_changelog_files.iter())
            {
                for path in file.collect_files(&bucket_path) {
                    if let Err(error) = self.table.file_io().delete_file(&path).await {
                        failed.push(format!("{path}: {error}"));
                    }
                }
            }
            // An index file must be deleted where it was written: at its external
            // path when it has one, under the table `index/` directory when it is a
            // global index file, and beside this bucket's data files when the table
            // keeps bucket-local index files there. Which of the last two applies
            // is a property of the file, not of the message — a data-evolution
            // index build is global while a deletion vector from the same table is
            // bucket-local — so each file is classified rather than all of them
            // assumed bucket-local, as Java `FileStoreCommitImpl.abort` does
            // through `indexFileFactory(partition, bucket)`. Deleting is
            // best-effort, so a wrong path leaks the file silently instead of
            // failing.
            for file in message
                .new_index_files
                .iter()
                .chain(&message.compact_new_index_files)
            {
                let path = committed_index_file_path(
                    table_path,
                    &bucket_path,
                    index_file_in_data_file_dir,
                    file,
                );
                if let Err(error) = self.table.file_io().delete_file(&path).await {
                    failed.push(format!("{path}: {error}"));
                }
            }
        }
        Ok(failed)
    }

    fn bucket_path(&self, partition: &[u8], bucket: i32) -> Result<String> {
        self.table.data_file_bucket_path(partition, bucket)
    }

    /// Try to commit with retries.
    async fn try_commit(
        &self,
        mut plan: CommitEntriesPlan,
        commit_identifier: i64,
        filter_committed: bool,
    ) -> Result<CommitOutcome> {
        let mut retries = CommitRetries {
            started_ms: current_time_millis(),
            count: 0,
            first_publication: None,
            last_error: None,
        };
        let mut retry_state: Option<Box<RetryState>> = None;
        // Java records static overwrite/truncate operations even when no files
        // match. Dynamic empty overwrite exits before constructing this plan.
        let commit_empty_overwrite = plan.commit_kind_hint() == CommitKind::OVERWRITE;
        // Java checks for an empty append before filtering active files on each attempt.
        // A replay can therefore publish a snapshot with an empty delta.
        let commit_empty_append = matches!(
            &plan,
            CommitEntriesPlan::Direct { entries, .. }
                if !self.ignore_empty_commit || (self.discard_duplicate_files && !entries.is_empty())
        );
        let mut check_recovery = filter_committed;

        let mut publication_uncertain = false;
        let lock = CommitLock::new(self, &self.commit_user)?;
        let mut lease: Option<Lease> = None;
        let result = async {
            let outcome = loop {
                let latest_snapshot = self.snapshot_manager.get_latest_snapshot().await?;
                if check_recovery {
                    let recovery_start = match &plan {
                        CommitEntriesPlan::Compact {
                            planned_snapshot_id,
                            ..
                        } => Some(planned_snapshot_id.saturating_add(1)),
                        _ => None,
                    };
                    if self
                        .is_committed_identifier_since(
                            &latest_snapshot,
                            commit_identifier,
                            recovery_start,
                        )
                        .await?
                    {
                        break CommitOutcome::Filtered;
                    }
                    self.check_recovered_files_exist(&plan).await?;
                    check_recovery = false;
                }
                if let Some(start_snapshot_id) = retries.first_publication {
                    if let Some(snapshot) = self
                        .find_duplicate_commit(
                            start_snapshot_id,
                            &latest_snapshot,
                            commit_identifier,
                            &plan.commit_kind_hint(),
                        )
                        .await?
                    {
                        Lease::close(&mut lease).await;
                        if !self.commit_callbacks.is_empty() {
                            let entries = self.read_delta_entries(None, &snapshot).await?;
                            self.notify_commit_callbacks(snapshot.clone(), entries)
                                .await?;
                        }
                        break CommitOutcome::Published(Box::new(snapshot));
                    }
                }
                // Resolve duplicates before checking inputs that a successful
                // publication may itself have removed. A replacement plan uses
                // this attempt's head and the same CAS retry budget.
                if let (
                    CommitEntriesPlan::Compact {
                        automatic: Some(automatic),
                        entries,
                        ..
                    },
                    Some(latest),
                ) = (&mut plan, &latest_snapshot)
                {
                    if let Some(buckets) = automatic
                        .check_inputs(self, entries, latest, publication_uncertain)
                        .await?
                    {
                        let Some(replanned) =
                            self.prepare_auto_compaction(latest, buckets, None).await?
                        else {
                            break CommitOutcome::Empty;
                        };
                        plan = replanned;
                        retry_state = None;
                    }
                }
                let next_snapshot_id = latest_snapshot.as_ref().map_or(1, |s| s.id() + 1);
                match self
                    .resolve_commit(
                        &mut plan,
                        &latest_snapshot,
                        retry_state.as_deref(),
                        filter_committed,
                        (!publication_uncertain).then_some(&mut retries),
                    )
                    .await?
                {
                    CommitResolution::Rewritten(entries) => {
                        // The original ranges passed the history check. Like PyPaimon,
                        // reuse the replacement on retries and check any newer changes
                        // to the expanded ranges from the snapshot we just read.
                        plan = CommitEntriesPlan::Direct {
                            entries,
                            changelog_entries: vec![],
                            new_index_entries: vec![],
                            check_from_snapshot: latest_snapshot.as_ref().map(Snapshot::id),
                        };
                        // The original writer may publish this checkpoint
                        // during the rewrite, before our first CAS attempt.
                        check_recovery = filter_committed;
                        retry_state = None;
                        Lease::close(&mut lease).await;
                    }
                    CommitResolution::Ready(resolved) => {
                        if resolved.entries.is_empty()
                            && resolved.changelog_entries.is_empty()
                            && !resolved.index_manifest_changed
                            && !commit_empty_overwrite
                            && !commit_empty_append
                        {
                            break CommitOutcome::Empty;
                        }

                        let result = self
                            .try_commit_once(
                                resolved,
                                &latest_snapshot,
                                retry_state.as_deref(),
                                commit_identifier,
                                &mut lease,
                            )
                            .await?;

                        match result {
                            CommitAttemptResult::Success(snapshot) => {
                                break CommitOutcome::Published(snapshot)
                            }
                            CommitAttemptResult::LeaseLost(error) => {
                                // Nothing was published. Retain the previous conflict
                                // scan and any uncertain publication for duplicate checks.
                                retries.last_error.get_or_insert(error);
                            }
                            CommitAttemptResult::Retry(mut state) => {
                                if let Some(error) = state.publication_error.take() {
                                    publication_uncertain = true;
                                    retries.last_error = Some(error);
                                }
                                retries.first_publication.get_or_insert(next_snapshot_id);
                                retry_state = Some(state);
                            }
                        }
                    }
                }

                self.check_retry_budget(&mut retries, next_snapshot_id)?;

                // Only a failed publication requires the REST commit lease.
                let retry_lock = lock
                    .as_ref()
                    .filter(|_| retries.first_publication.is_some());
                lease = self
                    .wait_for_commit_retry(retry_lock, &mut retries.count)
                    .await?;
            };

            Ok(outcome)
        }
        .await;
        Lease::close(&mut lease).await;
        match result {
            Err(error) if publication_uncertain => Err(crate::Error::UnexpectedError {
                message: "Commit outcome may be unknown; retain prepared files and retry with the same commit identifier".into(),
                source: Some(Box::new(error)),
            }),
            result => result,
        }
    }

    fn check_retry_budget(&self, retries: &mut CommitRetries, next_snapshot_id: i64) -> Result<()> {
        let elapsed_ms = current_time_millis() - retries.started_ms;
        if elapsed_ms > self.commit_timeout_ms || retries.count >= self.commit_max_retries {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Commit failed for snapshot {} after {elapsed_ms} millis with {} retries, \
                     there may exist commit conflicts between multiple jobs.",
                    retries.first_publication.unwrap_or(next_snapshot_id),
                    retries.count
                ),
                source: retries.last_error.take().map(|error| Box::new(error) as _),
            });
        }
        Ok(())
    }

    /// Validate files before replaying a commit whose identity is no longer visible.
    async fn check_recovered_files_exist(&self, plan: &CommitEntriesPlan) -> Result<()> {
        let (entries, changelog_entries, index_entries) = match plan {
            CommitEntriesPlan::Direct {
                entries,
                changelog_entries,
                new_index_entries,
                ..
            } => (
                entries.as_slice(),
                changelog_entries.as_slice(),
                new_index_entries,
            ),
            CommitEntriesPlan::Overwrite {
                new_entries,
                new_index_entries,
                ..
            } => (new_entries.as_slice(), &[][..], new_index_entries),
            CommitEntriesPlan::Compact {
                entries,
                changelog_entries,
                index_entries,
                ..
            } => {
                return self
                    .check_recovery_entries(
                        entries,
                        changelog_entries,
                        index_entries.as_deref().unwrap_or_default(),
                    )
                    .await;
            }
        };
        self.check_recovery_entries(entries, changelog_entries, index_entries)
            .await
    }

    async fn check_recovery_entries(
        &self,
        entries: &[ManifestEntry],
        changelog_entries: &[ManifestEntry],
        index_entries: &[IndexManifestEntry],
    ) -> Result<()> {
        let mut paths = HashSet::new();
        for entry in entries
            .iter()
            .chain(changelog_entries)
            .filter(|e| *e.kind() == FileKind::Add)
        {
            paths.extend(
                entry
                    .file()
                    .collect_files(&self.bucket_path(entry.partition(), entry.bucket())?),
            );
        }
        let index_in_data_dir =
            CoreOptions::new(self.table.schema().options()).index_file_in_data_file_dir();
        for entry in index_entries.iter().filter(|e| e.kind == FileKind::Add) {
            paths.insert(committed_index_file_path(
                self.table.location().trim_end_matches('/'),
                &self.bucket_path(&entry.partition, entry.bucket)?,
                index_in_data_dir,
                &entry.index_file,
            ));
        }
        for path in paths {
            if !self.table.file_io().exists(&path).await? {
                return Err(crate::Error::DataInvalid {
                    message: format!("Cannot recover commit: file '{path}' does not exist"),
                    source: None,
                });
            }
        }
        Ok(())
    }

    async fn clean_unpublished_files(&self, created_files: Vec<String>) {
        for path in created_files {
            let _ = self.snapshot_manager.file_io().delete_file(&path).await;
        }
    }

    /// Single commit attempt.
    async fn try_commit_once(
        &self,
        mut resolved: ResolvedCommit,
        latest_snapshot: &Option<Snapshot>,
        retry_state: Option<&RetryState>,
        commit_identifier: i64,
        lease: &mut Option<Lease>,
    ) -> Result<CommitAttemptResult> {
        let mut created_files = Vec::new();
        let prepared = self
            .prepare_snapshot(
                &mut resolved,
                latest_snapshot,
                retry_state,
                commit_identifier,
                &mut created_files,
            )
            .await;
        let (snapshot, statistics, manifest_merge_result) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                self.clean_unpublished_files(created_files).await;
                return Err(error);
            }
        };
        if let Some(held) = lease.as_ref() {
            if let Err(error) = held.check() {
                Lease::close(lease).await;
                self.clean_unpublished_files(created_files).await;
                return Ok(CommitAttemptResult::LeaseLost(error));
            }
        }
        // Once publication starts its outcome may be unknown. These files must
        // remain available even if the response is lost or a later retry fails.
        let base_snapshot_uuid = latest_snapshot.as_ref().and_then(Snapshot::uuid);
        let published = self
            .snapshot_commit
            .commit(
                base_snapshot_uuid,
                &snapshot,
                self.table.branch(),
                &statistics,
            )
            .await;
        Lease::close(lease).await;
        let publication_error = match published {
            Ok(true) => {
                if !self.commit_callbacks.is_empty() {
                    self.notify_commit_callbacks(snapshot.clone(), resolved.entries)
                        .await?;
                }
                return Ok(CommitAttemptResult::Success(Box::new(snapshot)));
            }
            Ok(false) => {
                if self.deletion_vectors_enabled && resolved.kind == CommitKind::COMPACT {
                    // Only this attempt's generated DV files are definitely
                    // unpublished. Prepared data/changelogs and old shared
                    // containers still belong to the caller or prior snapshots.
                    let created = created_files
                        .iter()
                        .map(String::as_str)
                        .collect::<HashSet<_>>();
                    for entry in resolved
                        .new_index_manifest_entries
                        .iter()
                        .flatten()
                        .filter(|entry| entry.index_file.index_type == DELETION_VECTORS_INDEX_TYPE)
                    {
                        let Ok(bucket) = self.bucket_path(&entry.partition, entry.bucket) else {
                            continue;
                        };
                        let path = committed_index_file_path(
                            self.table.location(),
                            &bucket,
                            self.table
                                .schema()
                                .core_options()
                                .index_file_in_data_file_dir(),
                            &entry.index_file,
                        );
                        if created.contains(path.as_str()) {
                            let _ = self.table.file_io().delete_file(&path).await;
                        }
                    }
                }
                None
            }
            Err(error) => Some(error),
        };
        Ok(CommitAttemptResult::Retry(Box::new(RetryState {
            latest_snapshot: latest_snapshot.clone(),
            base_data_files: resolved.base_data_files.take(),
            manifest_merge_result: if publication_error.is_none() {
                manifest_merge_result
            } else {
                None
            },
            publication_error,
        })))
    }

    async fn prepare_snapshot(
        &self,
        resolved: &mut ResolvedCommit,
        latest_snapshot: &Option<Snapshot>,
        retry_state: Option<&RetryState>,
        commit_identifier: i64,
        created_files: &mut Vec<String>,
    ) -> Result<(
        Snapshot,
        Vec<PartitionStatistics>,
        Option<manifest_merger::ManifestMergeResult>,
    )> {
        let new_snapshot_id = latest_snapshot.as_ref().map(|s| s.id() + 1).unwrap_or(1);
        let previous_next_row_id = latest_snapshot.as_ref().and_then(Snapshot::next_row_id);

        if self.deletion_vectors_enabled && resolved.kind == CommitKind::COMPACT {
            if let Some(snapshot) = latest_snapshot {
                if let Some(mut indexes) = super::compact::deletion_vectors::rewrite_indexes(
                    &self.table,
                    snapshot,
                    &resolved.entries,
                    &resolved.deletion_vector_updates,
                    created_files,
                )
                .await?
                {
                    if let Some(prepared) = &resolved.new_index_manifest_entries {
                        let is_pk = super::pk_index_maintenance::is_source_index;
                        indexes.retain(|e| !is_pk(e));
                        indexes.extend(prepared.iter().filter(|e| is_pk(e)).cloned());
                    }
                    resolved.index_manifest_changed = true;
                    resolved.new_index_manifest_entries = Some(indexes);
                }
            }
        }

        // Row tracking
        let mut next_row_id: Option<i64> = None;
        if self.row_tracking_enabled {
            let first_row_id_start = previous_next_row_id.unwrap_or(0);
            if resolved.entries.is_empty() {
                next_row_id = Some(first_row_id_start);
            } else {
                let mut entries = std::mem::take(&mut resolved.entries);
                if CoreOptions::new(self.table.schema().options())
                    .row_tracking_partition_group_on_commit()
                {
                    entries = row_tracking::group_by_partition(entries);
                }
                let (assigned, nrid) = row_tracking::assign_row_tracking(
                    new_snapshot_id,
                    first_row_id_start,
                    entries,
                )?;
                resolved.entries = assigned;
                next_row_id = Some(nrid);
            }
        }

        let file_io = self.snapshot_manager.file_io();
        let manifest_dir = self.snapshot_manager.manifest_dir();

        let unique_id = uuid::Uuid::new_v4();
        let base_manifest_list_name = format!("manifest-list-{unique_id}-0");
        let delta_manifest_list_name = format!("manifest-list-{unique_id}-1");
        let changelog_manifest_list_name = format!("manifest-list-{unique_id}-2");
        let new_manifest_prefix = format!("manifest-{}", uuid::Uuid::new_v4());
        let changelog_manifest_prefix = format!("manifest-{}-changelog", uuid::Uuid::new_v4());

        let base_manifest_list_path = format!("{manifest_dir}/{base_manifest_list_name}");
        let delta_manifest_list_path = format!("{manifest_dir}/{delta_manifest_list_name}");
        let changelog_manifest_list_path = format!("{manifest_dir}/{changelog_manifest_list_name}");

        // Write delta manifest files, rolling by target size.
        let new_manifest_file_metas = self
            .write_manifest_files(
                file_io,
                &manifest_dir,
                &new_manifest_prefix,
                &resolved.entries,
                created_files,
            )
            .await?;

        // Write delta manifest list
        created_files.push(delta_manifest_list_path.clone());
        let write_delta = ManifestList::write_with_size(
            file_io,
            &delta_manifest_list_path,
            &new_manifest_file_metas,
            &self.manifest_compression,
        );
        let mut pending_indexes = resolved.new_index_manifest_entries.as_deref();
        let index_only = resolved.kind == CommitKind::APPEND
            && resolved.entries.is_empty()
            && resolved.changelog_entries.is_empty();
        let (delta_manifest_list_size, previous_manifests) =
            match (latest_snapshot, pending_indexes) {
                (Some(snapshot), Some(entries)) if index_only && !entries.is_empty() => {
                    // The empty delta list, parent lists and resolved index manifest
                    // are independent. Drain both writes even on failure so cleanup
                    // cannot race an unfinished private file.
                    let (delta, previous, index) = futures::join!(
                        write_delta,
                        self.snapshot_manager.read_data_manifests(snapshot),
                        self.write_index_manifest(file_io, &manifest_dir, entries, created_files),
                    );
                    let delta = delta?;
                    let previous = previous?;
                    resolved.index_manifest_name = index?;
                    pending_indexes = None;
                    (delta, Some(previous))
                }
                _ => (write_delta.await?, None),
            };

        let (changelog_record_count, changelog_manifest_list_size) =
            if resolved.changelog_entries.is_empty() {
                (None, None)
            } else {
                let changelog_manifest_file_metas = self
                    .write_manifest_files(
                        file_io,
                        &manifest_dir,
                        &changelog_manifest_prefix,
                        &resolved.changelog_entries,
                        created_files,
                    )
                    .await?;
                created_files.push(changelog_manifest_list_path.clone());
                let size = ManifestList::write_with_size(
                    file_io,
                    &changelog_manifest_list_path,
                    &changelog_manifest_file_metas,
                    &self.manifest_compression,
                )
                .await?;
                (
                    Some(
                        resolved
                            .changelog_entries
                            .iter()
                            .map(|entry| entry.file().row_count)
                            .sum(),
                    ),
                    Some(size),
                )
            };

        // Read existing manifests (base + delta from previous snapshot), apply
        // Java-aligned minor/full manifest compaction (or retry reuse), and
        // write the base manifest list.
        let mut total_record_count: i64 = 0;
        let merge_before_manifests = if let Some(snap) = latest_snapshot {
            if let Some(prev) = snap.total_record_count() {
                total_record_count += prev;
            }
            match previous_manifests {
                Some(manifests) => manifests,
                None => self.snapshot_manager.read_data_manifests(snap).await?,
            }
        } else {
            vec![]
        };

        let skip_for_write_only = self.write_only && self.manifest_merge_skip_on_write_only;
        let reused = if skip_for_write_only {
            None
        } else {
            manifest_merger::try_reuse_manifest_merge_result(
                retry_state.and_then(|state| state.manifest_merge_result.as_ref()),
                &merge_before_manifests,
            )
        };
        let skip_manifest_merge =
            skip_for_write_only || (reused.is_none() && retry_state.is_some());

        created_files.push(base_manifest_list_path.clone());
        let (base_manifest_list_size, manifest_merge_result) = if skip_manifest_merge {
            // Borrow directly without cloning `merge_before_manifests` on the skip path.
            let size = ManifestList::write_with_size(
                file_io,
                &base_manifest_list_path,
                &merge_before_manifests,
                &self.manifest_compression,
            )
            .await?;
            (size, None)
        } else {
            let merge_after_manifests = if let Some(reused_manifests) = reused {
                reused_manifests
            } else {
                manifest_merger::merge(
                    self,
                    merge_before_manifests.clone(),
                    manifest_merger::ManifestMergeOptions {
                        target_size: self.manifest_target_size,
                        merge_min_count: self.manifest_merge_min_count,
                        full_compaction_threshold_size: self
                            .manifest_full_compaction_threshold_size,
                        read_parallelism: self.manifest_read_parallelism,
                    },
                    created_files,
                )
                .await?
            };
            let size = ManifestList::write_with_size(
                file_io,
                &base_manifest_list_path,
                &merge_after_manifests,
                &self.manifest_compression,
            )
            .await?;
            (
                size,
                Some(manifest_merger::ManifestMergeResult {
                    merge_before: merge_before_manifests,
                    merge_after: merge_after_manifests,
                }),
            )
        };

        // Calculate delta record count
        let mut delta_record_count: i64 = 0;
        for entry in &resolved.entries {
            match entry.kind() {
                FileKind::Add => delta_record_count += entry.file().row_count,
                FileKind::Delete => delta_record_count -= entry.file().row_count,
            }
        }
        total_record_count += delta_record_count;

        if let Some(entries) = pending_indexes {
            resolved.index_manifest_name = self
                .write_index_manifest(file_io, &manifest_dir, entries, created_files)
                .await?;
        }
        let schema_id = if resolved.update_files.is_empty() {
            self.latest_schema_id().await?
        } else {
            // Every CAS retry resolves the schema again. Validate against the
            // same schema recorded by this attempt, including catalog-only DDL.
            let schema = self.latest_row_id_schema().await?;
            self.validate_row_id_update_fields(&schema, &resolved.update_files)
                .await?;
            schema.id()
        };
        let statistics_file = self
            .inherited_statistics(latest_snapshot.as_ref(), schema_id)
            .await?;
        let snapshot = Snapshot::builder()
            .version(3)
            .uuid(Some(uuid::Uuid::new_v4().to_string()))
            .id(new_snapshot_id)
            .schema_id(schema_id)
            .base_manifest_list(base_manifest_list_name)
            .base_manifest_list_size(Some(base_manifest_list_size))
            .delta_manifest_list(delta_manifest_list_name)
            .delta_manifest_list_size(Some(delta_manifest_list_size))
            .commit_user(self.commit_user.clone())
            .commit_identifier(commit_identifier)
            .commit_kind(resolved.kind.clone())
            .time_millis(current_time_millis())
            .total_record_count(Some(total_record_count))
            .delta_record_count(Some(delta_record_count))
            .changelog_manifest_list(changelog_record_count.map(|_| changelog_manifest_list_name))
            .changelog_manifest_list_size(changelog_manifest_list_size)
            .changelog_record_count(changelog_record_count)
            .watermark(latest_snapshot.as_ref().and_then(Snapshot::watermark))
            .statistics(statistics_file)
            .next_row_id(next_row_id)
            .index_manifest(resolved.index_manifest_name.clone())
            .properties(self.snapshot_properties.clone())
            .build();

        let statistics = self.generate_partition_statistics(&resolved.entries)?;

        Ok((snapshot, statistics, manifest_merge_result))
    }

    async fn latest_schema_id(&self) -> Result<i64> {
        if let Some(env) = &self.table.rest_env {
            return env
                .api()
                .get_table(&env.identifier().with_branch(self.table.branch())?)
                .await?
                .schema_id
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: "REST table response is missing schemaId".into(),
                    source: None,
                });
        }
        self.table.latest_filesystem_schema_id().await
    }

    async fn inherited_statistics(
        &self,
        snapshot: Option<&Snapshot>,
        schema_id: i64,
    ) -> Result<Option<String>> {
        let Some(name) = snapshot.and_then(Snapshot::statistics) else {
            return Ok(None);
        };
        // Read the statistics' own schema ID: the snapshot's schema is not a
        // substitute when older writers have carried incompatible statistics.
        #[derive(serde::Deserialize)]
        struct StatisticsSchema {
            #[serde(rename = "schemaId")]
            schema_id: i64,
        }
        let path = format!(
            "{}/statistics/{name}",
            self.table.location().trim_end_matches('/')
        );
        let bytes = self.table.file_io().new_input(&path)?.read().await?;
        let statistics: StatisticsSchema =
            serde_json::from_slice(&bytes).map_err(|error| crate::Error::DataInvalid {
                message: format!("Invalid statistics metadata: {path}"),
                source: Some(Box::new(error)),
            })?;
        Ok((statistics.schema_id == schema_id).then(|| name.to_string()))
    }

    /// Write an index manifest file from already-merged entries.
    ///
    /// Returns `None` if `merged_index_entries` is empty.
    async fn write_index_manifest(
        &self,
        file_io: &FileIO,
        manifest_dir: &str,
        merged_index_entries: &[IndexManifestEntry],
        created_files: &mut Vec<String>,
    ) -> Result<Option<String>> {
        if merged_index_entries.is_empty() {
            return Ok(None);
        }
        let name = format!("index-manifest-{}-0", uuid::Uuid::new_v4());
        let path = format!("{manifest_dir}/{name}");
        created_files.push(path.clone());
        IndexManifest::write_with_compression(
            file_io,
            &path,
            merged_index_entries,
            &self.manifest_compression,
        )
        .await?;
        Ok(Some(name))
    }

    /// Write manifest files, rolling by configured target size, and return their metadata.
    async fn write_manifest_files(
        &self,
        file_io: &FileIO,
        manifest_dir: &str,
        name_prefix: &str,
        entries: &[ManifestEntry],
        created_files: &mut Vec<String>,
    ) -> Result<Vec<ManifestFileMeta>> {
        if entries.is_empty() {
            return Ok(vec![]);
        }

        let target_size = self.manifest_target_size.max(1) as usize;
        let mut result = Vec::new();
        let mut chunk_start = 0usize;
        let schema = Schema::parse_str(MANIFEST_ENTRY_SCHEMA)?;
        let mut writer = crate::spec::new_avro_writer(
            &schema,
            &self.manifest_compression,
            crate::spec::DEFAULT_AVRO_BLOCK_SIZE,
        )?;

        for (idx, entry) in entries.iter().enumerate() {
            let value = to_value(entry).and_then(|value| value.resolve(&schema))?;
            writer.append(value)?;
            let record_count = idx + 1;
            if record_count % CHECK_ROLLING_RECORD_COUNT == 0
                && writer.get_ref().len() >= target_size
            {
                let chunk_end = idx + 1;
                let file_name = format!("{name_prefix}-{}", result.len());
                let path = format!("{manifest_dir}/{file_name}");
                let bytes = writer.into_inner()?;
                let meta = self
                    .write_manifest_file_bytes(
                        file_io,
                        &path,
                        &file_name,
                        &entries[chunk_start..chunk_end],
                        bytes,
                        created_files,
                    )
                    .await?;
                result.push(meta);
                chunk_start = chunk_end;
                writer = crate::spec::new_avro_writer(
                    &schema,
                    &self.manifest_compression,
                    crate::spec::DEFAULT_AVRO_BLOCK_SIZE,
                )?;
            }
        }

        if chunk_start < entries.len() {
            let file_name = format!("{name_prefix}-{}", result.len());
            let path = format!("{manifest_dir}/{file_name}");
            let bytes = writer.into_inner()?;
            let meta = self
                .write_manifest_file_bytes(
                    file_io,
                    &path,
                    &file_name,
                    &entries[chunk_start..],
                    bytes,
                    created_files,
                )
                .await?;
            result.push(meta);
        }

        Ok(result)
    }

    /// Write already-encoded manifest bytes and return metadata for the corresponding entries.
    async fn write_manifest_file_bytes(
        &self,
        file_io: &FileIO,
        path: &str,
        file_name: &str,
        entries: &[ManifestEntry],
        bytes: Vec<u8>,
        created_files: &mut Vec<String>,
    ) -> Result<ManifestFileMeta> {
        let file_size = bytes.len() as i64;
        let sidecar = if self.manifest_sidecar_enabled {
            Some(crate::spec::ManifestSidecar::build(
                &bytes,
                entries,
                self.data_evolution_enabled,
                self.total_buckets != -1,
            )?)
        } else {
            None
        };
        created_files.push(path.to_string());
        let output = file_io.new_output(path)?;
        output.write(bytes::Bytes::from(bytes)).await?;
        let sidecar_name = sidecar
            .as_ref()
            .map(|_| format!("{}{}", file_name, crate::spec::MANIFEST_SIDECAR_SUFFIX));
        if let (Some(sidecar), Some(_)) = (sidecar, sidecar_name.as_ref()) {
            let sidecar_path = crate::spec::ManifestSidecar::path(path);
            created_files.push(sidecar_path.clone());
            let write_result = async {
                let output = file_io.new_output(&sidecar_path)?;
                output.write(bytes::Bytes::from(sidecar)).await
            }
            .await;
            if let Err(error) = write_result {
                let _ = file_io.delete_file(path).await;
                let _ = file_io.delete_file(&sidecar_path).await;
                return Err(error);
            }
        }

        let mut added_file_count: i64 = 0;
        let mut deleted_file_count: i64 = 0;
        // Bucket / level pruning stats; left as None when entries is empty so back-compat
        // readers (Java < apache/paimon#5345 or older Rust writers) see the same shape
        // they would for a pre-feature manifest.
        let mut min_bucket: Option<i32> = None;
        let mut max_bucket: Option<i32> = None;
        let mut min_level: Option<i32> = None;
        let mut max_level: Option<i32> = None;
        let mut min_row_id: Option<i64> = None;
        let mut max_row_id: Option<i64> = None;
        let mut all_entries_have_row_id = !entries.is_empty();
        let mut total_buckets: Option<i32> = None;
        let mut total_buckets_known = true;
        let mut schema_id: Option<i64> = None;
        for entry in entries {
            match entry.kind() {
                FileKind::Add => added_file_count += 1,
                FileKind::Delete => deleted_file_count += 1,
            }
            schema_id = Some(schema_id.map_or(entry.file().schema_id, |cur| {
                cur.max(entry.file().schema_id)
            }));
            let b = entry.bucket();
            let candidate = entry.total_buckets();
            if candidate <= 0 || total_buckets.is_some_and(|value| value != candidate) {
                total_buckets_known = false;
            } else {
                total_buckets = Some(candidate);
            }
            min_bucket = Some(min_bucket.map_or(b, |cur| cur.min(b)));
            max_bucket = Some(max_bucket.map_or(b, |cur| cur.max(b)));
            let l = entry.file().level;
            min_level = Some(min_level.map_or(l, |cur| cur.min(l)));
            max_level = Some(max_level.map_or(l, |cur| cur.max(l)));
            if let Some((start, end)) = entry.file().row_id_range() {
                min_row_id = Some(min_row_id.map_or(start, |cur| cur.min(start)));
                max_row_id = Some(max_row_id.map_or(end, |cur| cur.max(end)));
            } else {
                all_entries_have_row_id = false;
            }
        }
        if !all_entries_have_row_id {
            min_row_id = None;
            max_row_id = None;
        }

        let partition_stats = self.compute_partition_stats(entries)?;
        let schema_id = schema_id.unwrap_or_else(|| self.table.schema().id());

        Ok(ManifestFileMeta::new(
            file_name.to_string(),
            file_size,
            added_file_count,
            deleted_file_count,
            partition_stats,
            schema_id,
        )
        .with_bucket_level_stats(min_bucket, max_bucket, min_level, max_level)
        .with_total_buckets(if total_buckets_known {
            total_buckets
        } else {
            None
        })
        .with_row_id_stats(min_row_id, max_row_id)
        .with_extra_files(sidecar_name.map(|name| vec![name])))
    }

    /// Check if this commit was already completed (idempotency).
    async fn is_committed_identifier(
        &self,
        latest_snapshot: &Option<Snapshot>,
        commit_identifier: i64,
    ) -> Result<bool> {
        self.is_committed_identifier_since(latest_snapshot, commit_identifier, None)
            .await
    }

    async fn is_committed_identifier_since(
        &self,
        latest_snapshot: &Option<Snapshot>,
        commit_identifier: i64,
        start: Option<i64>,
    ) -> Result<bool> {
        let Some(latest) = latest_snapshot else {
            return Ok(false);
        };
        if start.is_some_and(|start| start > latest.id()) {
            return Ok(false);
        }
        if latest.commit_user() == self.commit_user {
            return Ok(commit_identifier <= latest.commit_identifier());
        }
        let earliest_snapshot_id = self
            .snapshot_manager
            .earliest_snapshot_id()
            .await?
            .unwrap_or(latest.id())
            .max(start.unwrap_or(i64::MIN));
        for snapshot_id in (earliest_snapshot_id..=latest.id()).rev() {
            let snapshot = if snapshot_id == latest.id() {
                latest.clone()
            } else {
                self.snapshot_manager.get_snapshot(snapshot_id).await?
            };
            if snapshot.commit_user() == self.commit_user {
                return Ok(commit_identifier <= snapshot.commit_identifier());
            }
        }
        Ok(false)
    }

    /// Check if this commit was already completed during an in-process retry.
    async fn find_duplicate_commit(
        &self,
        start_snapshot_id: i64,
        latest_snapshot: &Option<Snapshot>,
        commit_identifier: i64,
        commit_kind: &CommitKind,
    ) -> Result<Option<Snapshot>> {
        if let Some(latest) = latest_snapshot {
            for snapshot_id in (start_snapshot_id..=latest.id()).rev() {
                let snap = if snapshot_id == latest.id() {
                    latest.clone()
                } else {
                    self.snapshot_manager.get_snapshot(snapshot_id).await?
                };
                if snap.commit_user() == self.commit_user
                    && snap.commit_identifier() == commit_identifier
                    && snap.commit_kind() == commit_kind
                {
                    return Ok(Some(snap));
                }
            }
        }
        Ok(None)
    }

    /// Resolve commit entries and merge index entries based on the plan type.
    async fn resolve_commit(
        &self,
        plan: &mut CommitEntriesPlan,
        latest_snapshot: &Option<Snapshot>,
        retry_state: Option<&RetryState>,
        check_append_files: bool,
        rewrite_retries: Option<&mut CommitRetries>,
    ) -> Result<CommitResolution> {
        match plan {
            CommitEntriesPlan::Compact {
                entries,
                changelog_entries,
                deletion_vector_updates,
                index_entries,
                schema_id,
                read_snapshot,
                planned_snapshot_id,
                ..
            } => {
                if latest_snapshot
                    .as_ref()
                    .is_none_or(|latest| latest.id() < *planned_snapshot_id)
                {
                    return Err(crate::Error::DataInvalid {
                        message: "Table rolled back after compaction was planned".into(),
                        source: None,
                    });
                }
                if self.latest_schema_id().await? != *schema_id {
                    return Err(crate::Error::DataInvalid {
                        message: "Table schema changed after compaction was planned".into(),
                        source: None,
                    });
                }
                // Duplicate recovery runs before resolve_commit. An already
                // published legacy result can omit this field, but a first
                // publication must retain every historical row deletion.
                let deletion_vector_updates = match deletion_vector_updates.as_deref() {
                    Some(updates) => updates,
                    None if !self.data_evolution_enabled && self.deletion_vectors_enabled => {
                        return Err(crate::Error::DataInvalid {
                            message: "Deletion-vector compaction results are missing row deletions; execute the plan again".into(),
                            source: None,
                        });
                    }
                    None => &[],
                };
                // Concurrent writes may replace HASH indexes, deletion vectors
                // or global indexes. Rebase on the latest manifest every retry.
                if let Some(snapshot) = latest_snapshot {
                    super::compact::validate_snapshot_indexes(&self.table, snapshot).await?;
                }
                validate_file_entries(entries.iter())?;
                validate_file_entries(changelog_entries.iter())?;
                // This runs after duplicate-commit filtering: an uncertain commit
                // can be retried even after the captured read snapshot expires.
                if let Some(captured) = read_snapshot {
                    let snapshot = self.snapshot_manager.get_snapshot(captured.id()).await?;
                    if !captured.has_same_read_metadata(&snapshot) {
                        return Err(crate::Error::DataInvalid {
                            message: "Compaction snapshot was replaced".into(),
                            source: None,
                        });
                    }
                    let captured_files = super::snapshot_manifest::read_snapshot_entries(
                        &self.snapshot_manager,
                        &snapshot,
                        None,
                    )
                    .await?;
                    let deletes = entries
                        .iter()
                        .filter(|e| *e.kind() == FileKind::Delete)
                        .collect::<Vec<_>>();
                    let buckets = deletes
                        .iter()
                        .map(|e| (e.partition(), e.bucket()))
                        .collect::<HashSet<_>>();
                    if !self.table.schema().primary_keys().is_empty() {
                        super::compact::validate_primary_key_changes(
                            self.table.schema(),
                            entries,
                            changelog_entries,
                            &captured_files,
                        )?;
                    }
                    let deleted_ids = deletes
                        .iter()
                        .map(|entry| commit_file_identifier(entry))
                        .collect::<HashSet<_>>();
                    if self.data_evolution_enabled {
                        super::compact::data_evolution::validate_replacement_inputs(
                            &self.table,
                            entries,
                            &captured_files,
                        )
                        .await?;
                        super::compact::data_evolution::validate_storage_layout(
                            &self.table,
                            &deletes
                                .iter()
                                .map(|entry| entry.file().clone())
                                .collect::<Vec<_>>(),
                        )
                        .await?;
                    }
                    let captured_files = captured_files
                        .iter()
                        .filter(|e| {
                            buckets.contains(&(e.partition(), e.bucket()))
                                && deleted_ids.contains(&commit_file_identifier(e))
                        })
                        .map(|entry| (commit_file_identifier(entry), entry))
                        .collect::<HashMap<_, _>>();
                    if captured_files.len() != deletes.len()
                        || deletes.iter().any(|deleted| {
                            !captured_files
                                .get(&commit_file_identifier(deleted))
                                .is_some_and(|file| {
                                    file.file() == deleted.file()
                                        && file.total_buckets() == deleted.total_buckets()
                                })
                        })
                    {
                        return Err(crate::Error::DataInvalid {
                            message: if self.data_evolution_enabled {
                                "Data-evolution compaction inputs must match the captured row-ID groups"
                            } else {
                                "PK compaction must match its captured incremental inputs"
                            }.into(),
                            source: None,
                        });
                    }
                }
                let base_data_files = self
                    .detect_commit_conflicts(
                        latest_snapshot,
                        retry_state,
                        entries,
                        &CommitKind::COMPACT,
                        None,
                    )
                    .await?;
                // File identity alone does not detect metadata-only changes.
                let active_files = base_data_files
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .map(|entry| (commit_file_identifier(entry), entry))
                    .collect::<HashMap<_, _>>();
                for deleted in entries.iter().filter(|e| *e.kind() == FileKind::Delete) {
                    if !active_files
                        .get(&commit_file_identifier(deleted))
                        .is_some_and(|entry| {
                            entry.file() == deleted.file()
                                && entry.total_buckets() == deleted.total_buckets()
                        })
                    {
                        return Err(crate::Error::DataInvalid {
                            message: format!(
                                "Compaction input '{}' metadata changed",
                                deleted.file().file_name
                            ),
                            source: None,
                        });
                    }
                }
                if self.data_evolution_enabled {
                    super::compact::data_evolution::validate_replacement_inputs(
                        &self.table,
                        entries,
                        base_data_files.as_deref().unwrap_or_default(),
                    )
                    .await?;
                }
                self.check_compact_lsm_conflicts(
                    base_data_files.as_deref().unwrap_or_default(),
                    entries,
                )?;
                if !self.data_evolution_enabled && self.deletion_vectors_enabled {
                    let captured =
                        read_snapshot
                            .as_deref()
                            .ok_or_else(|| crate::Error::DataInvalid {
                                message:
                                    "PK deletion-vector compaction requires its captured snapshot"
                                        .into(),
                                source: None,
                            })?;
                    super::compact::primary_key::deletion_vectors::validate_dependencies(
                        &self.table,
                        captured,
                        latest_snapshot.as_ref().expect("validated latest snapshot"),
                        entries,
                        deletion_vector_updates,
                    )
                    .await?;
                }
                let indexes = self
                    .resolve_indexes(
                        latest_snapshot,
                        entries,
                        IndexChanges::Compact {
                            captured: read_snapshot.as_deref(),
                            active: base_data_files.as_deref().unwrap_or_default(),
                            prepared: index_entries.as_deref(),
                        },
                    )
                    .await?;
                Ok(CommitResolution::Ready(ResolvedCommit {
                    entries: entries.clone(),
                    update_files: vec![],
                    changelog_entries: changelog_entries.clone(),
                    deletion_vector_updates: deletion_vector_updates.to_vec(),
                    kind: CommitKind::COMPACT,
                    index_manifest_name: indexes.manifest_name,
                    index_manifest_changed: indexes.entries.is_some(),
                    new_index_manifest_entries: indexes.entries,
                    base_data_files,
                }))
            }
            CommitEntriesPlan::Direct {
                entries,
                changelog_entries,
                new_index_entries,
                check_from_snapshot,
            } => {
                validate_file_entries(entries.iter())?;

                let kind = direct_commit_kind(entries, new_index_entries);
                let has_partition_bucket_counts = entries
                    .iter()
                    .any(|entry| entry.total_buckets() != self.total_buckets);
                let has_postpone_entries = self.total_buckets == POSTPONE_BUCKET
                    && entries.iter().any(|entry| {
                        *entry.kind() == FileKind::Add && entry.bucket() == POSTPONE_BUCKET
                    });
                // Java also checks appended files when publishing a global index.
                // Index-only commits validate their source partitions in resolve_indexes.
                let adds_global_index = new_index_entries.iter().any(|entry| {
                    entry.kind == FileKind::Add && entry.index_file.global_index_meta.is_some()
                });
                let detect_conflicts = check_append_files
                    || kind == CommitKind::OVERWRITE
                    || (!entries.is_empty()
                        && (check_from_snapshot.is_some() || adds_global_index))
                    || has_partition_bucket_counts
                    || has_postpone_entries;
                let discard_duplicates = self.discard_duplicate_files
                    && kind == CommitKind::APPEND
                    && latest_snapshot.is_some()
                    && !entries.is_empty();
                // Filter only this attempt. A retry must reconsider the original
                // files against the new snapshot, including concurrent removals.
                let mut entries = entries.clone();
                let base_data_files = if detect_conflicts || discard_duplicates {
                    // A fast-forward can replace an earlier snapshot in the retry
                    // history. Check retained index coverage against the same
                    // snapshot as the index manifest, even after a lost commit.
                    let retry_state = retry_state.filter(|_| {
                        latest_snapshot
                            .as_ref()
                            .and_then(Snapshot::index_manifest)
                            .is_none()
                            || !entries.iter().any(deletes_tracked_rows)
                    });
                    let base = self
                        .resolve_conflict_base_entries(latest_snapshot, retry_state, &entries)
                        .await?;
                    if discard_duplicates {
                        let active = base
                            .iter()
                            .map(commit_file_identifier)
                            .collect::<HashSet<_>>();
                        entries.retain(|entry| !active.contains(&commit_file_identifier(entry)));
                    }
                    if let Err(error) = self
                        .check_commit_conflicts(
                            latest_snapshot.as_ref(),
                            &base,
                            &entries,
                            &kind,
                            *check_from_snapshot,
                        )
                        .await
                    {
                        let Some(retries) = rewrite_retries else {
                            return Err(error);
                        };
                        if !matches!(error, crate::Error::RowIdExistenceConflict { .. })
                            || kind != CommitKind::APPEND
                            || !changelog_entries.is_empty()
                            || !new_index_entries.is_empty()
                        {
                            return Err(error);
                        }
                        // Keep the reader and writer futures off the stack of
                        // ordinary commits, including nested compaction commits.
                        let Some(replacement) = Box::pin(self.rewrite_row_id_conflict(
                            latest_snapshot.as_ref(),
                            &base,
                            &entries,
                            *check_from_snapshot,
                            retries,
                        ))
                        .await?
                        else {
                            return Err(error);
                        };
                        return Ok(CommitResolution::Rewritten(replacement));
                    }
                    Some(base)
                } else {
                    None
                };

                let next_row_id = latest_snapshot.as_ref().and_then(Snapshot::next_row_id);
                let mut updates = self.row_id_update_candidates(&entries, next_row_id);
                if !detect_conflicts {
                    if self.row_tracking_enabled {
                        self.validate_row_id_alignment(&mut updates, latest_snapshot)
                            .await?;
                    }
                    self.validate_deleted_files(&entries, latest_snapshot)
                        .await?;
                }

                let indexes = self
                    .resolve_indexes(
                        latest_snapshot,
                        &entries,
                        IndexChanges::Direct {
                            base: base_data_files.as_deref().unwrap_or_default(),
                            entries: new_index_entries,
                            row_id_updates: &updates,
                            check_from_snapshot: *check_from_snapshot,
                        },
                    )
                    .await?;

                Ok(CommitResolution::Ready(ResolvedCommit {
                    update_files: self.row_id_update_files(&updates, next_row_id),
                    entries,
                    changelog_entries: changelog_entries.clone(),
                    deletion_vector_updates: vec![],
                    kind,
                    index_manifest_name: indexes.manifest_name,
                    index_manifest_changed: indexes.entries.is_some(),
                    new_index_manifest_entries: indexes.entries,
                    base_data_files,
                }))
            }
            CommitEntriesPlan::Overwrite { .. } => {
                let entries = self
                    .provide_overwrite_entries(plan, latest_snapshot)
                    .await?;
                validate_file_entries(entries.iter())?;

                let (partition_filter, new_index_entries, check_from_snapshot) = match plan {
                    CommitEntriesPlan::Overwrite {
                        partition_filter,
                        new_index_entries,
                        check_from_snapshot,
                        ..
                    } => (
                        partition_filter.clone(),
                        new_index_entries.clone(),
                        *check_from_snapshot,
                    ),
                    CommitEntriesPlan::Direct { .. } | CommitEntriesPlan::Compact { .. } => {
                        unreachable!()
                    }
                };
                let base_data_files = self
                    .detect_commit_conflicts(
                        latest_snapshot,
                        retry_state,
                        &entries,
                        &CommitKind::OVERWRITE,
                        check_from_snapshot,
                    )
                    .await?;

                let indexes = self
                    .resolve_indexes(
                        latest_snapshot,
                        &entries,
                        IndexChanges::Overwrite {
                            entries: &new_index_entries,
                            partition_filter: partition_filter.as_ref(),
                            check_from_snapshot,
                        },
                    )
                    .await?;

                let next_row_id = latest_snapshot.as_ref().and_then(Snapshot::next_row_id);
                let updates = self.row_id_update_candidates(&entries, next_row_id);
                Ok(CommitResolution::Ready(ResolvedCommit {
                    update_files: self.row_id_update_files(&updates, next_row_id),
                    entries,
                    changelog_entries: vec![],
                    deletion_vector_updates: vec![],
                    kind: CommitKind::OVERWRITE,
                    index_manifest_name: indexes.manifest_name,
                    index_manifest_changed: indexes.entries.is_some(),
                    new_index_manifest_entries: indexes.entries,
                    base_data_files,
                }))
            }
        }
    }

    async fn global_index_update_entries(
        &self,
        previous_entries: &[IndexManifestEntry],
        updates: &[&ManifestEntry],
        new_index_entries: &[IndexManifestEntry],
    ) -> Result<Vec<IndexManifestEntry>> {
        if !previous_entries
            .iter()
            .any(|entry| entry.index_file.global_index_meta.is_some())
        {
            return Ok(vec![]);
        }
        let action =
            CoreOptions::new(self.table.schema().options()).global_index_column_update_action()?;
        let ignore = action == GlobalIndexColumnUpdateAction::Ignore;
        // An explicit retirement must match the same sorted files here and
        // when merging the manifest, including mixed-case writer identifiers.
        let domain = self.direct_index_domain();
        let explicitly_deleted = |entry: &IndexManifestEntry| {
            new_index_entries.iter().any(|deleted| {
                deleted.kind == FileKind::Delete
                    && entry.index_file.file_name == deleted.index_file.file_name
                    && entry.bucket == deleted.bucket
                    && same_index_partition(&entry.partition, &deleted.partition)
                    && domain.index_type(entry) == domain.index_type(deleted)
            })
        };
        let retained_scalars = if ignore {
            previous_entries
                .iter()
                .filter(|entry| {
                    entry.kind == FileKind::Add
                        && super::centroid_index::Descriptor::has_scalar_fields(&entry.index_file)
                        && !explicitly_deleted(entry)
                })
                .collect::<Vec<_>>()
        } else {
            vec![]
        };
        if ignore && retained_scalars.is_empty() {
            return Ok(vec![]);
        }
        let mut updated_cols = HashSet::new();
        let mut updated_fields_by_partition: Vec<(Vec<u8>, HashSet<i32>)> = Vec::new();
        for entry in updates {
            let file = entry.file();
            let overlapping_scalars = if ignore {
                // Unlike the partition-wide drop policy, IGNORE protects only
                // retained centroid generations covering the updated row IDs.
                let Some((start, end)) = file.row_id_range() else {
                    continue;
                };
                let overlapping = retained_scalars
                    .iter()
                    .filter_map(|index| {
                        let meta = index.index_file.global_index_meta.as_ref()?;
                        (index.bucket == entry.bucket()
                            && same_index_partition(&index.partition, entry.partition())
                            && ranges_overlap(start, end, meta.row_range_start, meta.row_range_end))
                        .then_some(meta)
                    })
                    .collect::<Vec<_>>();
                if overlapping.is_empty() {
                    continue;
                }
                overlapping
            } else {
                vec![]
            };
            // Partial files retain their writer's schema, including historical
            // names. Index metadata identifies fields by ID; comparing against
            // today's names would miss renames and confuse dropped/readded names.
            let historical_schema = if file.schema_id == self.table.schema().id() {
                None
            } else {
                Some(self.table.schema_manager().schema(file.schema_id).await?)
            };
            let schema = historical_schema
                .as_deref()
                .unwrap_or_else(|| self.table.schema());
            let fields = match &file.write_cols {
                Some(columns) => super::data_evolution_fields::project_by_paths(
                    schema.fields(),
                    &columns
                        .iter()
                        .filter(|name| !is_system_field(name))
                        .cloned()
                        .collect::<Vec<_>>(),
                )?,
                // A complete-row update can omit write_cols, as can a compact
                // normal file which excludes dedicated Blob/vector columns.
                None => schema.data_file_fields(None),
            };
            if ignore {
                if overlapping_scalars.iter().any(|meta| {
                    std::iter::once(&meta.index_field_id)
                        .chain(meta.extra_field_ids.iter().flatten())
                        .any(|id| fields.iter().any(|field| field.id() == *id))
                }) {
                    return Err(crate::Error::DataInvalid {
                        message: "Update affects an active centroid index with scalar fields. Drop the index or use DROP_PARTITION_INDEX before updating.".into(),
                        source: None,
                    });
                }
                continue;
            }
            if fields.is_empty() {
                continue;
            }
            // A single commit can update different columns in each partition.
            let partition = updated_fields_by_partition
                .iter()
                .position(|(partition, _)| same_index_partition(partition, entry.partition()))
                .unwrap_or_else(|| {
                    updated_fields_by_partition.push((entry.partition().to_vec(), HashSet::new()));
                    updated_fields_by_partition.len() - 1
                });
            let updated_field_ids = &mut updated_fields_by_partition[partition].1;
            for field in fields {
                updated_field_ids.insert(field.id());
                updated_cols.insert(field.name().to_string());
            }
        }
        if updated_fields_by_partition.is_empty() {
            return Ok(vec![]);
        }

        let field_by_id = self
            .table
            .schema()
            .fields()
            .iter()
            .map(|field| (field.id(), field.name().to_string()))
            .collect::<HashMap<_, _>>();

        let mut affected = Vec::new();
        let mut conflicted_cols = HashSet::new();
        for entry in previous_entries {
            if entry.kind != FileKind::Add || explicitly_deleted(entry) {
                continue;
            }
            let Some(global_meta) = entry.index_file.global_index_meta.as_ref() else {
                continue;
            };
            let Some((_, updated_field_ids)) = updated_fields_by_partition
                .iter()
                .find(|(partition, _)| same_index_partition(partition, &entry.partition))
            else {
                continue;
            };
            let mut indexed_field_ids = vec![global_meta.index_field_id];
            if let Some(extra_field_ids) = global_meta.extra_field_ids.as_ref() {
                indexed_field_ids.extend(extra_field_ids.iter().copied());
            }
            let matched = indexed_field_ids
                .iter()
                .filter(|field_id| updated_field_ids.contains(field_id))
                .filter_map(|field_id| field_by_id.get(field_id))
                .cloned()
                .collect::<Vec<_>>();
            if !matched.is_empty() {
                conflicted_cols.extend(matched);
                affected.push(entry.clone());
            }
        }
        if affected.is_empty() {
            return Ok(vec![]);
        }

        match action {
            GlobalIndexColumnUpdateAction::Ignore => Ok(vec![]),
            GlobalIndexColumnUpdateAction::DropPartitionIndex => Ok(affected
                .into_iter()
                .map(|entry| IndexManifestEntry {
                    kind: FileKind::Delete,
                    partition: entry.partition,
                    bucket: entry.bucket,
                    index_file: entry.index_file,
                    version: entry.version,
                })
                .collect()),
            GlobalIndexColumnUpdateAction::ThrowError => {
                let mut updated = updated_cols.into_iter().collect::<Vec<_>>();
                updated.sort();
                let mut conflicted = conflicted_cols.into_iter().collect::<Vec<_>>();
                conflicted.sort();
                Err(crate::Error::DataInvalid {
                    message: format!(
                        "Update columns contain globally indexed columns, not supported now. Updated columns: {:?}. Conflicted columns: {:?}.",
                        updated, conflicted
                    ),
                    source: None,
                })
            }
        }
    }

    /// Stateful overwrite provider mirroring Python `OverwriteChangesProvider`.
    async fn provide_overwrite_entries(
        &self,
        plan: &mut CommitEntriesPlan,
        latest_snapshot: &Option<Snapshot>,
    ) -> Result<Vec<ManifestEntry>> {
        let CommitEntriesPlan::Overwrite {
            partition_filter,
            new_entries,
            cached_snapshot,
            cached_entries,
            full_scan_count,
            delta_probe_count,
            ..
        } = plan
        else {
            unreachable!("provide_overwrite_entries only accepts overwrite plans");
        };

        let Some(latest) = latest_snapshot else {
            return Ok(Self::build_overwrite_result(&[], new_entries));
        };

        let rebuild_cache = match cached_snapshot.as_ref() {
            None => true,
            Some(cached) if cached.id() > latest.id() => {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Cached snapshot id {} is greater than latest snapshot id {}.",
                        cached.id(),
                        latest.id()
                    ),
                    source: None,
                });
            }
            Some(cached) if cached.id() < latest.id() => {
                !self
                    .can_use_overwrite_cache(
                        cached,
                        latest,
                        partition_filter.as_ref(),
                        delta_probe_count,
                    )
                    .await?
            }
            Some(_) => false,
        };

        if rebuild_cache {
            *cached_entries = self
                .scan_snapshot_entries(latest_snapshot, partition_filter.as_ref())
                .await?;
            *full_scan_count += 1;
        }
        *cached_snapshot = Some(Box::new(latest.clone()));

        Ok(Self::build_overwrite_result(cached_entries, new_entries))
    }

    async fn can_use_overwrite_cache(
        &self,
        cached_snapshot: &Snapshot,
        latest_snapshot: &Snapshot,
        partition_filter: Option<&PartitionFilter>,
        delta_probe_count: &mut usize,
    ) -> Result<bool> {
        let Some(partition_filter) = partition_filter else {
            return Ok(false);
        };

        for snapshot_id in cached_snapshot.id() + 1..=latest_snapshot.id() {
            *delta_probe_count += 1;
            let snapshot = match self.snapshot_manager.get_snapshot(snapshot_id).await {
                Ok(snapshot) => snapshot,
                Err(_) => return Ok(false),
            };
            if snapshot.commit_kind() != &CommitKind::APPEND {
                return Ok(false);
            }
            let delta_entries = self
                .read_delta_entries(Some(partition_filter), &snapshot)
                .await?;
            if !delta_entries.is_empty() {
                return Ok(false);
            }
        }

        Ok(true)
    }

    fn build_overwrite_result(
        existing_entries: &[ManifestEntry],
        new_entries: &[ManifestEntry],
    ) -> Vec<ManifestEntry> {
        let mut entries = existing_entries
            .iter()
            .cloned()
            .map(|entry| entry.with_kind(FileKind::Delete))
            .collect::<Vec<_>>();
        entries.extend(new_entries.iter().cloned());
        entries
    }

    async fn scan_snapshot_entries(
        &self,
        snapshot: &Option<Snapshot>,
        partition_filter: Option<&PartitionFilter>,
    ) -> Result<Vec<ManifestEntry>> {
        let Some(snap) = snapshot else {
            return Ok(vec![]);
        };
        super::snapshot_manifest::read_snapshot_entries(
            &self.snapshot_manager,
            snap,
            partition_filter,
        )
        .await
    }

    async fn scan_changed_partition_entries(
        &self,
        snapshot: &Option<Snapshot>,
        commit_entries: &[ManifestEntry],
    ) -> Result<Vec<ManifestEntry>> {
        let entry_refs = commit_entries.iter().collect::<Vec<_>>();
        let partition_filter = self.build_entries_partition_filter(&entry_refs)?;
        self.scan_snapshot_entries(snapshot, partition_filter.as_ref())
            .await
    }

    async fn read_delta_entries(
        &self,
        partition_filter: Option<&PartitionFilter>,
        snapshot: &Snapshot,
    ) -> Result<Vec<ManifestEntry>> {
        let file_io = self.snapshot_manager.file_io();
        let manifest_dir = self.snapshot_manager.manifest_dir();
        let delta_path = format!("{manifest_dir}/{}", snapshot.delta_manifest_list());
        let manifest_files =
            ManifestList::read_with_size(file_io, &delta_path, snapshot.delta_manifest_list_size())
                .await?;
        let mut entries = Vec::new();
        for manifest in manifest_files {
            let path = format!("{manifest_dir}/{}", manifest.file_name());
            for entry in
                Manifest::read_with_size(file_io, &path, Some(manifest.file_size())).await?
            {
                if let Some(filter) = partition_filter {
                    if !filter.matches_entry(entry.partition())? {
                        continue;
                    }
                }
                entries.push(entry);
            }
        }
        Ok(entries)
    }

    async fn read_incremental_changes(
        &self,
        from_snapshot: &Snapshot,
        to_snapshot: &Snapshot,
        commit_entries: &[ManifestEntry],
    ) -> Result<Option<Vec<ManifestEntry>>> {
        let entry_refs = commit_entries.iter().collect::<Vec<_>>();
        let partition_filter = self.build_entries_partition_filter(&entry_refs)?;
        let mut entries = Vec::new();
        for snapshot_id in from_snapshot.id() + 1..=to_snapshot.id() {
            let snapshot = match self.snapshot_manager.get_snapshot(snapshot_id).await {
                Ok(snapshot) => snapshot,
                Err(_) => return Ok(None),
            };
            // A metadata-only overwrite can replace the base manifests with an empty delta.
            if snapshot.commit_kind() == &CommitKind::OVERWRITE {
                return Ok(None);
            }
            entries.extend(
                self.read_delta_entries(partition_filter.as_ref(), &snapshot)
                    .await?,
            );
        }
        Ok(Some(entries))
    }

    async fn detect_commit_conflicts(
        &self,
        latest_snapshot: &Option<Snapshot>,
        retry_state: Option<&RetryState>,
        commit_entries: &[ManifestEntry],
        commit_kind: &CommitKind,
        check_from_snapshot: Option<i64>,
    ) -> Result<Option<Vec<ManifestEntry>>> {
        let base_data_files = self
            .resolve_conflict_base_entries(latest_snapshot, retry_state, commit_entries)
            .await?;
        self.check_commit_conflicts(
            latest_snapshot.as_ref(),
            &base_data_files,
            commit_entries,
            commit_kind,
            check_from_snapshot,
        )
        .await?;
        Ok(Some(base_data_files))
    }

    /// Java PrimaryKeyConflictDetection: each positive level is a sorted run
    /// with strictly disjoint primary-key ranges. Concurrent L0 appends remain
    /// valid, but a concurrent rewrite into our output level may conflict.
    fn check_compact_lsm_conflicts(
        &self,
        base: &[ManifestEntry],
        delta: &[ManifestEntry],
    ) -> Result<()> {
        if self.table.schema().primary_keys().is_empty() {
            return Ok(());
        }
        let comparator = super::merge_tree_split_generator::KeyComparator::from_table_schema(
            self.table.schema(),
        );
        let active = merge_active_entries(base.iter().chain(delta).cloned().collect());
        let mut levels = HashMap::<_, Vec<DataFileMeta>>::new();
        for entry in active {
            if entry.file().level > 0 {
                levels
                    .entry((
                        entry.partition().to_vec(),
                        entry.bucket(),
                        entry.file().level,
                    ))
                    .or_default()
                    .push(entry.file().clone());
            }
        }
        for files in levels.into_values().filter(|files| files.len() > 1) {
            let overlaps = match &comparator {
                Some(comparator) => {
                    super::merge_tree_split_generator::interval_partition(files, comparator)
                        .iter()
                        .any(|section| section.len() > 1)
                }
                // Empty trimmed keys identify one key in this partition.
                None => true,
            };
            if overlaps {
                return Err(crate::Error::DataInvalid {
                    message: "LSM conflicts detected: overlapping or unverifiable key ranges in a positive level".into(),
                    source: None,
                });
            }
        }
        Ok(())
    }

    async fn resolve_conflict_base_entries(
        &self,
        latest_snapshot: &Option<Snapshot>,
        retry_state: Option<&RetryState>,
        commit_entries: &[ManifestEntry],
    ) -> Result<Vec<ManifestEntry>> {
        let Some(latest) = latest_snapshot else {
            return Ok(vec![]);
        };

        if let Some(RetryState {
            latest_snapshot: Some(previous_snapshot),
            base_data_files: Some(previous_base),
            ..
        }) = retry_state
        {
            if let Some(incremental) = self
                .read_incremental_changes(previous_snapshot, latest, commit_entries)
                .await?
            {
                let mut base = previous_base.clone();
                base.extend(incremental);
                return Ok(merge_active_entries(base));
            }
        }

        self.scan_changed_partition_entries(latest_snapshot, commit_entries)
            .await
    }

    async fn check_commit_conflicts(
        &self,
        latest_snapshot: Option<&Snapshot>,
        base_entries: &[ManifestEntry],
        delta_entries: &[ManifestEntry],
        commit_kind: &CommitKind,
        check_from_snapshot: Option<i64>,
    ) -> Result<()> {
        self.check_delete_entries_against_base(base_entries, delta_entries)?;
        validate_file_entries(base_entries.iter().chain(delta_entries))?;

        // Validate delta entries before duplicate files are merged.
        self.check_total_bucket_conflicts(delta_entries)?;
        // Check the final layout so overwrite migration and rescaling remain valid.
        let mut all_entries = base_entries.to_vec();
        all_entries.extend(delta_entries.iter().cloned());
        let merged_entries = merge_active_entries(all_entries);
        self.check_total_bucket_conflicts(&merged_entries)?;
        self.check_fixed_bucket_ownership_conflicts(
            latest_snapshot,
            delta_entries,
            commit_kind,
            check_from_snapshot,
        )
        .await?;

        if !self.data_evolution_enabled {
            return Ok(());
        }

        let next_row_id = latest_snapshot.and_then(Snapshot::next_row_id);
        self.check_row_id_existence(base_entries, delta_entries, next_row_id, commit_kind)?;

        self.check_row_id_range_conflicts(commit_kind, check_from_snapshot, &merged_entries)?;
        self.check_row_id_from_snapshot(latest_snapshot, delta_entries, check_from_snapshot)
            .await
    }

    async fn check_fixed_bucket_ownership_conflicts(
        &self,
        latest_snapshot: Option<&Snapshot>,
        entries: &[ManifestEntry],
        commit_kind: &CommitKind,
        check_from_snapshot: Option<i64>,
    ) -> Result<()> {
        let Some(check_from_snapshot) = check_from_snapshot else {
            return Ok(());
        };
        let Some(latest_snapshot) = latest_snapshot else {
            return Ok(());
        };
        if latest_snapshot.id() <= check_from_snapshot {
            return Ok(());
        }

        let fixed_entries = entries
            .iter()
            .filter(|entry| {
                *entry.kind() == FileKind::Add
                    && entry.total_buckets() != self.total_buckets
                    && entry.total_buckets() > 0
            })
            .collect::<Vec<_>>();
        if fixed_entries.is_empty() {
            return Ok(());
        }
        let owned_buckets = fixed_entries
            .iter()
            .map(|entry| (entry.partition(), entry.bucket()))
            .collect::<HashSet<_>>();
        let owned_partitions = fixed_entries
            .iter()
            .map(|entry| entry.partition())
            .collect::<HashSet<_>>();
        let partition_filter = self.build_entries_partition_filter(&fixed_entries)?;

        for snapshot_id in check_from_snapshot.max(0) + 1..=latest_snapshot.id() {
            let snapshot = self.snapshot_manager.get_snapshot(snapshot_id).await?;
            let concurrent_entries = self
                .read_delta_entries(partition_filter.as_ref(), &snapshot)
                .await?;
            for entry in concurrent_entries {
                if commit_kind == &CommitKind::OVERWRITE
                    && owned_partitions.contains(entry.partition())
                {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Postpone fixed-bucket overwrite conflict: another commit wrote the same partition after snapshot {check_from_snapshot}"
                        ),
                        source: None,
                    });
                }
                if *entry.kind() != FileKind::Add {
                    continue;
                }
                if owned_buckets.contains(&(entry.partition(), entry.bucket())) {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Postpone fixed-bucket writer ownership conflict for bucket {}: another commit wrote the same partition and bucket after snapshot {check_from_snapshot}",
                            entry.bucket()
                        ),
                        source: None,
                    });
                }
            }
        }
        Ok(())
    }

    fn check_total_bucket_conflicts(&self, entries: &[ManifestEntry]) -> Result<()> {
        let mut bucket_counts: HashMap<Vec<u8>, i32> = HashMap::new();
        for entry in entries {
            if *entry.kind() != FileKind::Add || entry.bucket() < 0 || entry.total_buckets() <= 0 {
                continue;
            }
            let partition = entry.partition().to_vec();
            if let Some(previous) = bucket_counts.insert(partition, entry.total_buckets()) {
                if previous != entry.total_buckets() {
                    return Err(crate::Error::CommitConflict {
                        message: format!(
                            "Total buckets of partition {} changed from {previous} to {} without overwrite. Give up committing.",
                            self.partition_to_string(entry.partition()), entry.total_buckets()
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    /// Validate DV references against the state this attempt will publish. Index
    /// merging separately verifies replacement identities and one DV per file.
    async fn check_deletion_vector_references(
        &self,
        latest_snapshot: &Option<Snapshot>,
        data_entries: &[ManifestEntry],
        index_entries: &[IndexManifestEntry],
        merged_indexes: &[IndexManifestEntry],
    ) -> Result<()> {
        let file_key = |partition: &[u8], bucket: i32, name: &str| {
            (
                if is_empty_partition(partition) {
                    vec![]
                } else {
                    partition.to_vec()
                },
                bucket,
                name.to_string(),
            )
        };
        let deleted_files = data_entries
            .iter()
            .filter(|entry| *entry.kind() == FileKind::Delete)
            .map(|entry| file_key(entry.partition(), entry.bucket(), &entry.file().file_name))
            .collect::<HashSet<_>>();
        let added_dvs = index_entries
            .iter()
            .filter(|entry| {
                entry.kind == FileKind::Add
                    && entry.index_file.index_type == DELETION_VECTORS_INDEX_TYPE
            })
            .map(|entry| file_key(&entry.partition, entry.bucket, &entry.index_file.file_name))
            .collect::<HashSet<_>>();
        let mut referenced_files = HashSet::new();
        for entry in merged_indexes
            .iter()
            .filter(|entry| entry.index_file.index_type == DELETION_VECTORS_INDEX_TYPE)
        {
            let is_added = added_dvs.contains(&file_key(
                &entry.partition,
                entry.bucket,
                &entry.index_file.file_name,
            ));
            if let Some(ranges) = &entry.index_file.deletion_vectors_ranges {
                for name in ranges.keys() {
                    let key = file_key(&entry.partition, entry.bucket, name);
                    // Also forbid retaining a DV after deleting its data file.
                    if is_added || deleted_files.contains(&key) {
                        referenced_files.insert(key);
                    }
                }
            }
        }
        if referenced_files.is_empty() {
            return Ok(());
        }
        // DV partitions need not be the partitions of the data entries in a
        // mixed commit. Do not reuse the data conflict scan's narrower cache.
        let fields = self.table.schema().partition_fields();
        let filter = if fields.is_empty() {
            None
        } else {
            Some(PartitionFilter::from_partition_set(
                referenced_files
                    .iter()
                    .map(|(partition, _, _)| partition.clone())
                    .collect(),
                &fields,
            )?)
        };
        let base = self
            .scan_snapshot_entries(latest_snapshot, filter.as_ref())
            .await?;
        let mut active_files = base
            .iter()
            .map(|entry| file_key(entry.partition(), entry.bucket(), &entry.file().file_name))
            .collect::<HashSet<_>>();
        for entry in data_entries {
            let key = file_key(entry.partition(), entry.bucket(), &entry.file().file_name);
            match entry.kind() {
                FileKind::Add => {
                    active_files.insert(key);
                }
                FileKind::Delete => {
                    active_files.remove(&key);
                }
            }
        }
        for key in referenced_files {
            if !active_files.contains(&key) {
                return Err(crate::Error::CommitConflict {
                    message: format!("Deletion vector index conflict: Deletion vector references missing data file '{}' in bucket {}; prepare the DELETE again from the latest snapshot", key.2, key.1),
                });
            }
        }
        Ok(())
    }

    /// Format conflict diagnostics without letting partition decoding hide the conflict.
    fn partition_to_string(&self, partition: &[u8]) -> String {
        let schema = self.table.schema();
        if schema.partition_keys().is_empty() {
            return "<non-partitioned>".to_string();
        }

        let format_partition = || -> Result<String> {
            let options = schema.core_options();
            let computer = PartitionComputer::new(
                schema.partition_keys(),
                schema.fields(),
                options.partition_default_name(),
                options.legacy_partition_name(),
            )?;
            let row = BinaryRow::from_serialized_bytes(partition)?;
            if !options.legacy_partition_name() {
                // Keep out-of-range DATE diagnostics out of the shared formatter,
                // which can panic or silently substitute 1970-01-01.
                for (pos, field) in schema.partition_fields().iter().enumerate() {
                    if matches!(field.data_type(), DataType::Date(_)) && !row.is_null_at(pos) {
                        let days = row.get_int(pos)?;
                        days.checked_add(719_163)
                            .and_then(chrono::NaiveDate::from_num_days_from_ce_opt)
                            .ok_or_else(|| crate::Error::DataInvalid {
                                message: format!(
                                    "Date partition value {days} is outside the supported range"
                                ),
                                source: None,
                            })?;
                    }
                }
            }
            let path = computer.generate_partition_path(&row)?;
            Ok(path.trim_end_matches('/').to_string())
        };
        format_partition().unwrap_or_else(|_| format!("{partition:?}"))
    }

    fn check_delete_entries_against_base(
        &self,
        base_entries: &[ManifestEntry],
        delta_entries: &[ManifestEntry],
    ) -> Result<()> {
        let mut active_identifiers = base_entries
            .iter()
            .map(commit_file_identifier)
            .collect::<HashSet<_>>();
        for entry in delta_entries {
            let identifier = commit_file_identifier(entry);
            match entry.kind() {
                FileKind::Add => {
                    active_identifiers.insert(identifier);
                }
                FileKind::Delete if !active_identifiers.remove(&identifier) => {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Delete conflict: file '{}' (partition={}, bucket={}) does not exist in the current snapshot.",
                            entry.file().file_name,
                            self.partition_to_string(entry.partition()),
                            entry.bucket(),
                        ),
                        source: None,
                    });
                }
                FileKind::Delete => {}
            }
        }
        Ok(())
    }

    /// Only IDs below the previous snapshot's nextRowId can refer to existing rows.
    fn references_existing_rows(file: &DataFileMeta, next_row_id: Option<i64>) -> bool {
        file.first_row_id
            .zip(next_row_id)
            .is_some_and(|(first, next)| first < next)
    }

    fn check_row_id_existence(
        &self,
        base_entries: &[ManifestEntry],
        delta_entries: &[ManifestEntry],
        next_row_id: Option<i64>,
        commit_kind: &CommitKind,
    ) -> Result<()> {
        // File identity deliberately excludes row IDs. Check DELETE metadata
        // before identifier-based merging can cancel a reassigned current ADD.
        let deleted = delta_entries
            .iter()
            .filter(|entry| *entry.kind() == FileKind::Delete)
            .map(|entry| (commit_file_identifier(entry), entry))
            .collect::<HashMap<_, _>>();
        for current in base_entries
            .iter()
            .filter(|entry| *entry.kind() == FileKind::Add)
        {
            if let Some(deleted) = deleted.get(&commit_file_identifier(current)) {
                if current.file().first_row_id != deleted.file().first_row_id
                    || current.file().row_count != deleted.file().row_count
                {
                    return Err(crate::Error::RowIdExistenceConflict {
                        file_name: deleted.file().file_name.clone(),
                        first_row_id: deleted.file().first_row_id,
                        row_count: deleted.file().row_count,
                        bucket: deleted.bucket(),
                        current_first_row_id: current.file().first_row_id,
                        current_row_count: Some(current.file().row_count),
                    });
                }
            }
        }
        let files_to_check = delta_entries
            .iter()
            .filter(|entry| {
                *entry.kind() == FileKind::Add
                    && Self::references_existing_rows(entry.file(), next_row_id)
            })
            .collect::<Vec<_>>();
        if files_to_check.is_empty() {
            return Ok(());
        }

        let mut existing_index: HashSet<(Vec<u8>, i32, i64, i64)> = HashSet::new();
        let mut existing_ranges: ExistingRowIdRanges = HashMap::new();
        for base in base_entries
            .iter()
            .filter(|entry| is_data_evolution_normal_file(entry.file()))
        {
            if let Some(first_row_id) = base.file().first_row_id {
                existing_index.insert((
                    base.partition().to_vec(),
                    base.bucket(),
                    first_row_id,
                    base.file().row_count,
                ));
                existing_ranges
                    .entry((base.partition().to_vec(), base.bucket()))
                    .or_default()
                    .push((first_row_id, first_row_id + base.file().row_count - 1));
            }
        }

        for entry in files_to_check {
            let first_row_id = entry.file().first_row_id.unwrap();
            if !is_data_evolution_normal_file(entry.file()) || commit_kind == &CommitKind::COMPACT {
                if let Some((start, end)) = entry.file().row_id_range() {
                    let covered_by_existing = existing_ranges
                        .get(&(entry.partition().to_vec(), entry.bucket()))
                        .is_some_and(|ranges| {
                            if commit_kind == &CommitKind::COMPACT {
                                let mut ranges = ranges.clone();
                                ranges.sort_unstable();
                                let mut cursor = start;
                                for (base_start, base_end) in ranges {
                                    if base_start > cursor {
                                        break;
                                    }
                                    if base_end >= end {
                                        return true;
                                    }
                                    cursor = cursor.max(base_end.saturating_add(1));
                                }
                                false
                            } else {
                                ranges.iter().any(|&(base_start, base_end)| {
                                    base_start <= start && end <= base_end
                                })
                            }
                        });
                    if covered_by_existing {
                        continue;
                    }
                }
            }

            let key = (
                entry.partition().to_vec(),
                entry.bucket(),
                first_row_id,
                entry.file().row_count,
            );
            if !existing_index.contains(&key) {
                return Err(crate::Error::RowIdExistenceConflict {
                    file_name: entry.file().file_name.clone(),
                    first_row_id: Some(first_row_id),
                    row_count: entry.file().row_count,
                    bucket: entry.bucket(),
                    current_first_row_id: None,
                    current_row_count: None,
                });
            }
        }
        Ok(())
    }

    fn check_row_id_range_conflicts(
        &self,
        commit_kind: &CommitKind,
        check_from_snapshot: Option<i64>,
        commit_entries: &[ManifestEntry],
    ) -> Result<()> {
        if check_from_snapshot.is_none() && commit_kind != &CommitKind::COMPACT {
            return Ok(());
        }

        let entries = commit_entries
            .iter()
            .filter(|entry| {
                entry.file().first_row_id.is_some() && is_data_evolution_normal_file(entry.file())
            })
            .collect::<Vec<_>>();
        for (idx, left) in entries.iter().enumerate() {
            let Some((left_start, left_end)) = left.file().row_id_range() else {
                continue;
            };
            for right in entries.iter().skip(idx + 1) {
                let Some((right_start, right_end)) = right.file().row_id_range() else {
                    continue;
                };
                if ranges_overlap(left_start, left_end, right_start, right_end)
                    && (left_start, left_end) != (right_start, right_end)
                {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "For Data Evolution table, multiple operations have row-id range conflicts: {} [{}, {}] and {} [{}, {}].",
                            left.file().file_name,
                            left_start,
                            left_end,
                            right.file().file_name,
                            right_start,
                            right_end,
                        ),
                        source: None,
                    });
                }
            }
        }
        Self::check_dedicated_row_id_ranges(&entries, commit_entries)
    }

    /// Dedicated files can roll independently, but each must fit in one normal
    /// file range. Adjacent ranges must not be merged: the DE reader joins one
    /// normal group at a time, matching Java's RowRangeIndex with mergeAdjacent=false.
    fn check_dedicated_row_id_ranges(
        normal_entries: &[&ManifestEntry],
        entries: &[ManifestEntry],
    ) -> Result<()> {
        for entry in entries
            .iter()
            .filter(|entry| !is_data_evolution_normal_file(entry.file()))
        {
            let Some((start, end)) = entry.file().row_id_range() else {
                continue;
            };
            let covered = normal_entries.iter().any(|normal| {
                normal.partition() == entry.partition()
                    && normal.bucket() == entry.bucket()
                    && normal
                        .file()
                        .row_id_range()
                        .is_some_and(|(base_start, base_end)| {
                            base_start <= start && end <= base_end
                        })
            });
            if !covered {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "For Data Evolution table, dedicated file '{}' [{start}, {end}] is not covered by one data file range.",
                        entry.file().file_name,
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }

    async fn check_row_id_from_snapshot(
        &self,
        latest_snapshot: Option<&Snapshot>,
        delta_entries: &[ManifestEntry],
        check_from_snapshot: Option<i64>,
    ) -> Result<()> {
        let Some(check_from_snapshot) = check_from_snapshot else {
            return Ok(());
        };
        let Some(latest_snapshot) = latest_snapshot else {
            return Ok(());
        };

        let write_ranges = self.build_row_id_write_ranges(delta_entries).await?;
        if write_ranges.is_empty() {
            return Ok(());
        }
        let source_snapshot = if check_from_snapshot == latest_snapshot.id() {
            latest_snapshot.clone()
        } else {
            self.snapshot_manager
                .get_snapshot(check_from_snapshot)
                .await?
        };
        let check_next_row_id =
            source_snapshot
                .next_row_id()
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: format!(
                        "Next row id cannot be null for snapshot {check_from_snapshot}."
                    ),
                    source: None,
                })?;

        let delta_entry_refs = delta_entries.iter().collect::<Vec<_>>();
        let partition_filter = self.build_entries_partition_filter(&delta_entry_refs)?;
        for snapshot_id in check_from_snapshot + 1..=latest_snapshot.id() {
            let snapshot = if snapshot_id == latest_snapshot.id() {
                latest_snapshot.clone()
            } else {
                self.snapshot_manager.get_snapshot(snapshot_id).await?
            };
            if snapshot.commit_kind() == &CommitKind::COMPACT {
                continue;
            }
            for entry in self
                .read_delta_entries(partition_filter.as_ref(), &snapshot)
                .await?
            {
                // Java's DML checker treats deleted column ranges as writes too.
                let Some((start, end)) = entry.file().row_id_range() else {
                    continue;
                };
                if start >= check_next_row_id {
                    continue;
                }
                let committed_field_ids = self.write_field_ids(entry.file()).await?;
                if write_ranges.iter().any(|range| {
                    ranges_overlap(range.start, range.end, start, end)
                        && range
                            .field_ids
                            .iter()
                            .any(|field_id| committed_field_ids.contains(field_id))
                }) {
                    return Err(crate::Error::CommitConflict {
                        message: "For Data Evolution table, multiple 'MERGE INTO' operations have encountered conflicts, updating the same file, which can render some updates ineffective.".to_string(),
                    });
                }
            }
        }
        Ok(())
    }

    async fn build_row_id_write_ranges(
        &self,
        delta_entries: &[ManifestEntry],
    ) -> Result<Vec<RowIdWriteRange>> {
        let mut ranges = Vec::new();
        for entry in delta_entries {
            let Some((start, end)) = entry.file().row_id_range() else {
                continue;
            };
            let field_ids = self.write_field_ids(entry.file()).await?;
            if !field_ids.is_empty() {
                ranges.push(RowIdWriteRange {
                    start,
                    end,
                    field_ids,
                });
            }
        }
        Ok(ranges)
    }

    async fn write_field_ids(&self, file: &DataFileMeta) -> Result<HashSet<i32>> {
        let schema = self.row_id_file_schema(file).await?;
        let fields = if file.write_cols.is_none() {
            schema.data_file_fields(None)
        } else {
            schema.fields().to_vec()
        };
        let data_fields = fields
            .into_iter()
            .filter(|field| !is_system_field(field.name()))
            .collect::<Vec<_>>();
        let write_cols = file.write_cols.as_ref().map(|cols| {
            cols.iter()
                .filter(|col| !is_system_field(col))
                .cloned()
                .collect::<Vec<_>>()
        });
        if self
            .table
            .schema()
            .core_options()
            .data_evolution_nested_field_enabled()
        {
            return super::data_evolution_fields::write_leaf_ids(
                &data_fields,
                write_cols.as_deref(),
            );
        }
        let mut ids = HashSet::new();
        if let Some(write_cols) = write_cols {
            for col in write_cols {
                let field = data_fields
                    .iter()
                    .find(|field| field.name() == col)
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: format!(
                            "Cannot find write column '{}' in schema {}.",
                            col, file.schema_id
                        ),
                        source: None,
                    })?;
                ids.insert(field.id());
            }
        } else {
            ids.extend(data_fields.iter().map(|field| field.id()));
        }
        Ok(ids)
    }

    fn row_id_update_candidates<'a>(
        &self,
        entries: &'a [ManifestEntry],
        next_row_id: Option<i64>,
    ) -> Vec<&'a ManifestEntry> {
        entries
            .iter()
            .filter(|entry| *entry.kind() == FileKind::Add)
            .filter(|entry| {
                let file = entry.file();
                // Files carrying explicit _ROW_ID values, and tables without
                // an allocator, also need the existing index checks.
                Self::references_existing_rows(file, next_row_id)
                    || (!self.row_tracking_enabled && file.first_row_id.is_some())
                    || file.write_cols.as_ref().is_some_and(|columns| {
                        columns
                            .iter()
                            .any(|col| col == crate::spec::ROW_ID_FIELD_NAME)
                    })
            })
            .collect()
    }

    fn row_id_update_files(
        &self,
        updates: &[&ManifestEntry],
        next_row_id: Option<i64>,
    ) -> Vec<DataFileMeta> {
        if !self.data_evolution_enabled {
            return vec![];
        }
        updates
            .iter()
            .filter(|e| Self::references_existing_rows(e.file(), next_row_id))
            .map(|e| e.file().clone())
            .collect()
    }

    /// Direct appends can import disjoint ranges in any order. Keep the
    /// alignment checks for writes overlapping an existing normal file.
    async fn validate_row_id_alignment(
        &self,
        updates: &mut Vec<&ManifestEntry>,
        latest_snapshot: &Option<Snapshot>,
    ) -> Result<()> {
        let Some(snap) = latest_snapshot else {
            return Ok(());
        };
        if updates.is_empty() {
            return Ok(());
        }

        // Read current files from the latest snapshot, filtered by partitions.
        let partition_filter = self.build_entries_partition_filter(updates)?;
        let scan = TableScan::new(&self.table, partition_filter, vec![], None, None, None)
            .with_scan_all_files();
        let existing_entries = scan.plan_manifest_entries(snap).await?;

        // Build index: (partition, bucket, first_row_id, row_count)
        let existing_index: HashSet<(&[u8], i32, i64, i64)> = existing_entries
            .iter()
            // Dedicated column files may cover only a prefix of an anchor.
            // They must never serve as anchors for another partial update.
            .filter(|entry| {
                !self.data_evolution_enabled || is_data_evolution_normal_file(entry.file())
            })
            .filter_map(|e| {
                e.file()
                    .row_id_range()
                    .map(|(fid, _)| (e.partition(), e.bucket(), fid, e.file().row_count))
            })
            .collect();

        // Build the range index lazily. Exact updates need only the hash
        // lookup, even when a commit contains many thousands of files.
        let mut occupied = None;
        for entry in updates.iter() {
            if !Self::references_existing_rows(entry.file(), snap.next_row_id()) {
                continue;
            }
            let fid = entry.file().first_row_id.unwrap();
            let key = (
                entry.partition(),
                entry.bucket(),
                fid,
                entry.file().row_count,
            );
            let covered_dedicated = self.data_evolution_enabled
                && !is_data_evolution_normal_file(entry.file())
                && entry.file().row_id_range().is_some_and(|(first, last)| {
                    existing_index
                        .iter()
                        .any(|&(partition, bucket, start, count)| {
                            partition == entry.partition()
                                && bucket == entry.bucket()
                                && start <= first
                                && start.checked_add(count - 1).is_some_and(|end| last <= end)
                        })
                });
            if !existing_index.contains(&key) && !covered_dedicated {
                let ranges = occupied.get_or_insert_with(|| {
                    RowRangeIndex::create(
                        existing_entries
                            .iter()
                            .filter_map(|e| e.file().row_id_range())
                            .map(|(start, end)| RowRange::new(start, end))
                            .collect(),
                    )
                });
                if entry
                    .file()
                    .row_id_range()
                    .is_some_and(|(start, end)| !ranges.intersects(start, end))
                {
                    continue;
                }
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Row ID conflict: file '{}' references first_row_id={}, row_count={} \
                         in partition/bucket ({}, {}), but no matching file exists in the \
                         current snapshot. The referenced file may have been rewritten by a \
                         concurrent compaction.",
                        entry.file().file_name,
                        fid,
                        entry.file().row_count,
                        self.partition_to_string(entry.partition()),
                        entry.bucket(),
                    ),
                    source: None,
                });
            }
        }

        if let Some(ranges) = occupied {
            updates.retain(|e| {
                !Self::references_existing_rows(e.file(), snap.next_row_id())
                    || e.file()
                        .row_id_range()
                        .is_none_or(|(start, end)| ranges.intersects(start, end))
            });
        }
        Ok(())
    }

    /// Validate that files marked for deletion actually exist in the current snapshot.
    ///
    /// For CoW UPDATE/DELETE, the commit contains `FileKind::Delete` entries for
    /// files being replaced. If a concurrent commit has already removed or rewritten
    /// those files, the delete entries become stale and the commit must be rejected.
    async fn validate_deleted_files(
        &self,
        commit_entries: &[ManifestEntry],
        latest_snapshot: &Option<Snapshot>,
    ) -> Result<()> {
        let delete_entries: Vec<_> = commit_entries
            .iter()
            .filter(|e| *e.kind() == FileKind::Delete)
            .collect();

        if delete_entries.is_empty() {
            return Ok(());
        }

        let snap = match latest_snapshot {
            Some(s) => s,
            None => {
                let entry = &delete_entries[0];
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Delete conflict: file '{}' is marked for deletion but no snapshot exists.",
                        entry.file().file_name,
                    ),
                    source: None,
                });
            }
        };

        let partition_filter = self.build_entries_partition_filter(&delete_entries)?;
        let scan = TableScan::new(&self.table, partition_filter, vec![], None, None, None)
            .with_scan_all_files();
        let existing_entries = scan.plan_manifest_entries(snap).await?;

        let existing_files: HashSet<(&[u8], i32, &str)> = existing_entries
            .iter()
            .map(|e| (e.partition(), e.bucket(), e.file().file_name.as_str()))
            .collect();

        for entry in &delete_entries {
            let key = (
                entry.partition(),
                entry.bucket(),
                entry.file().file_name.as_str(),
            );
            if !existing_files.contains(&key) {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Delete conflict: file '{}' in partition/bucket ({}) \
                         does not exist in the current snapshot. \
                         It may have been removed by a concurrent operation.",
                        entry.file().file_name,
                        entry.bucket(),
                    ),
                    source: None,
                });
            }
        }

        Ok(())
    }

    /// Exponential backoff with jitter.
    async fn commit_retry_wait(&self, retry_count: u32) {
        let base_wait = self
            .commit_min_retry_wait_ms
            .saturating_mul(2u64.saturating_pow(retry_count));
        let wait = base_wait.min(self.commit_max_retry_wait_ms);
        // Simple jitter: add up to 20% of wait time
        let jitter = (wait as f64 * 0.2 * rand_f64()) as u64;
        let total_wait = wait + jitter;
        tokio::time::sleep(std::time::Duration::from_millis(total_wait)).await;
    }

    /// Compute partition stats (min/max/null_counts) across all entries.
    fn compute_partition_stats(&self, entries: &[ManifestEntry]) -> Result<BinaryTableStats> {
        let partition_fields = self.table.schema().partition_fields();
        let num_fields = partition_fields.len();

        if num_fields == 0 || entries.is_empty() {
            return Ok(BinaryTableStats::empty());
        }

        let data_types: Vec<_> = partition_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let mut mins: Vec<Option<Datum>> = vec![None; num_fields];
        let mut maxs: Vec<Option<Datum>> = vec![None; num_fields];
        let mut null_counts: Vec<i64> = vec![0; num_fields];

        for entry in entries {
            let partition_bytes = entry.partition();
            if partition_bytes.is_empty() {
                continue;
            }
            let row = BinaryRow::from_serialized_bytes(partition_bytes)?;
            for i in 0..num_fields {
                match extract_datum(&row, i, &data_types[i])? {
                    // Java order keeps NaN and -0.0 from making these depend on
                    // the entry order.
                    Some(datum) => {
                        mins[i] = Some(match mins[i].take() {
                            Some(cur) if java_cmp(&cur, &datum).is_some_and(|o| o.is_le()) => cur,
                            Some(_) => datum.clone(),
                            None => datum.clone(),
                        });
                        maxs[i] = Some(match maxs[i].take() {
                            Some(cur) if java_cmp(&cur, &datum).is_some_and(|o| o.is_ge()) => cur,
                            Some(_) => datum,
                            None => datum,
                        });
                    }
                    None => {
                        null_counts[i] += 1;
                    }
                }
            }
        }

        let min_bytes = build_partition_stats_row(&mins, &data_types);
        let max_bytes = build_partition_stats_row(&maxs, &data_types);
        let null_counts = null_counts.into_iter().map(Some).collect();

        Ok(BinaryTableStats::new(min_bytes, max_bytes, null_counts))
    }

    /// Generate per-partition statistics from commit entries.
    ///
    /// Java PartitionEntry.toPartitionStatistics uses the same computer as paths.
    fn generate_partition_statistics(
        &self,
        entries: &[ManifestEntry],
    ) -> Result<Vec<PartitionStatistics>> {
        let options = self.table.schema().core_options();
        let computer = PartitionComputer::new(
            self.table.schema().partition_keys(),
            self.table.schema().fields(),
            options.partition_default_name(),
            options.legacy_partition_name(),
        )?;

        let mut stats_map: HashMap<Vec<u8>, PartitionStatistics> = HashMap::new();

        for entry in entries {
            let partition_bytes = entry.partition().to_vec();
            let is_add = *entry.kind() == FileKind::Add;
            let sign: i64 = if is_add { 1 } else { -1 };

            let file = entry.file();
            let file_creation_time = file
                .creation_time_epoch_millis()?
                .unwrap_or_else(|| current_time_millis() as i64);

            let stats = match stats_map.entry(partition_bytes) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(vacant) => {
                    let spec = if self.table.schema().partition_keys().is_empty() {
                        HashMap::new()
                    } else {
                        computer
                            .generate_part_values(&BinaryRow::from_serialized_bytes(vacant.key())?)?
                            .into_iter()
                            .collect()
                    };
                    vacant.insert(PartitionStatistics {
                        spec,
                        record_count: 0,
                        file_size_in_bytes: 0,
                        file_count: 0,
                        // Java starts with the first PartitionEntry, so
                        // pre-epoch creation times must remain negative.
                        last_file_creation_time: file_creation_time,
                        total_buckets: entry.total_buckets(),
                    })
                }
            };

            stats.record_count += sign * file.row_count;
            stats.file_size_in_bytes += sign * file.file_size;
            stats.file_count += sign;
            stats.last_file_creation_time = stats.last_file_creation_time.max(file_creation_time);
            // Overwrite entries place replacement ADDs last.
            stats.total_buckets = entry.total_buckets();
        }

        Ok(stats_map.into_values().collect())
    }

    /// Java's configureRowIdCheckFromMessages requires one Data Evolution
    /// baseline. An earlier snapshot's nextRowId would hide concurrent writes
    /// to rows first seen by a later writer.
    fn check_from_snapshot(&self, messages: &[CommitMessage]) -> Result<Option<i64>> {
        let mut check_from_snapshot: Option<i64> = None;
        for message in messages {
            let Some(snapshot) = message.check_from_snapshot else {
                continue;
            };
            if snapshot < 0 {
                return Err(crate::Error::DataInvalid {
                    message: format!("Invalid row-id check snapshot: {snapshot}"),
                    source: None,
                });
            }
            if let Some(previous) = check_from_snapshot {
                if self.data_evolution_enabled && previous != snapshot {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Commit messages have different row-id check snapshots: {previous} and {snapshot}"
                        ),
                        source: None,
                    });
                }
                check_from_snapshot = Some(previous.min(snapshot));
            } else {
                check_from_snapshot = Some(snapshot);
            }
        }
        if self.data_evolution_enabled && check_from_snapshot.is_some() {
            for message in messages {
                if message.check_from_snapshot.is_some() {
                    continue;
                }
                // An unrelated tagged message cannot establish when a
                // source-less legacy index was built.
                if message
                    .new_index_files
                    .iter()
                    .any(index_commit::legacy_sorted_file)
                {
                    return Err(crate::Error::DataInvalid {
                        message: "A legacy sorted index is missing its check-from snapshot in a mixed commit.".into(),
                        source: None,
                    });
                }
                if message
                    .new_files
                    .iter()
                    .chain(&message.deleted_files)
                    .any(|file| file.first_row_id.is_some())
                {
                    return Err(crate::Error::DataInvalid {
                        message: "A row-id commit message is missing its check-from snapshot."
                            .into(),
                        source: None,
                    });
                }
            }
        }
        Ok(check_from_snapshot)
    }

    /// Convert commit messages to manifest entries (ADD/DELETE kind).
    fn messages_to_entries(&self, messages: &[CommitMessage]) -> Vec<ManifestEntry> {
        messages
            .iter()
            .flat_map(|msg| {
                let adds = msg.new_files.iter().map(|file| {
                    ManifestEntry::new(
                        FileKind::Add,
                        msg.partition.clone(),
                        msg.bucket,
                        msg.total_buckets.unwrap_or(self.total_buckets),
                        file.clone(),
                        2,
                    )
                });
                let deletes = msg.deleted_files.iter().map(|file| {
                    ManifestEntry::new(
                        FileKind::Delete,
                        msg.partition.clone(),
                        msg.bucket,
                        msg.total_buckets.unwrap_or(self.total_buckets),
                        file.clone(),
                        2,
                    )
                });
                adds.chain(deletes)
            })
            .collect()
    }

    /// Convert commit messages to changelog manifest entries (ADD kind only).
    fn messages_to_changelog_entries(&self, messages: &[CommitMessage]) -> Vec<ManifestEntry> {
        messages
            .iter()
            .flat_map(|msg| {
                msg.new_changelog_files.iter().map(|file| {
                    ManifestEntry::new(
                        FileKind::Add,
                        msg.partition.clone(),
                        msg.bucket,
                        msg.total_buckets.unwrap_or(self.total_buckets),
                        file.clone(),
                        2,
                    )
                })
            })
            .collect()
    }

    /// Convert commit messages to index manifest entries (ADD kind).
    fn messages_to_index_entries(&self, messages: &[CommitMessage]) -> Vec<IndexManifestEntry> {
        messages
            .iter()
            .flat_map(|msg| {
                let adds = msg
                    .new_index_files
                    .iter()
                    .map(move |index_file| IndexManifestEntry {
                        kind: FileKind::Add,
                        partition: msg.partition.clone(),
                        bucket: msg.bucket,
                        index_file: index_file.clone(),
                        version: 1,
                    });
                let deletes =
                    msg.deleted_index_files
                        .iter()
                        .map(move |index_file| IndexManifestEntry {
                            kind: FileKind::Delete,
                            partition: msg.partition.clone(),
                            bucket: msg.bucket,
                            index_file: index_file.clone(),
                            version: 1,
                        });
                adds.chain(deletes)
            })
            .collect()
    }
}

/// Serialized BinaryRow for partition stats; unlike `datums_to_binary_row`, returns a
/// valid arity-N row even when every datum is `None` (the all-null case must still
/// decode on the Java side).
fn build_partition_stats_row(datums: &[Option<Datum>], data_types: &[DataType]) -> Vec<u8> {
    let mut builder = BinaryRowBuilder::new(datums.len() as i32);
    for (pos, (datum_opt, data_type)) in datums.iter().zip(data_types.iter()).enumerate() {
        match datum_opt {
            Some(d) => builder.write_datum(pos, d, data_type),
            None => builder.set_null_at(pos),
        }
    }
    builder.build_serialized()
}

/// Plan for resolving commit entries.
enum CommitEntriesPlan {
    /// Replace unchanged data files and atomically publish generated changelogs.
    Compact {
        entries: Vec<ManifestEntry>,
        changelog_entries: Vec<ManifestEntry>,
        deletion_vector_updates:
            Option<Vec<super::compact::deletion_vectors::DeletionVectorUpdate>>,
        index_entries: Option<Vec<IndexManifestEntry>>,
        schema_id: i64,
        read_snapshot: Option<Box<Snapshot>>,
        planned_snapshot_id: i64,
        automatic: Option<auto_maintenance::AutomaticCompaction>,
    },
    /// Caller-provided entries. May contain `FileKind::Delete` entries from CoW
    /// rewrites, in which case `resolve_commit` auto-promotes to `CommitKind::OVERWRITE`.
    Direct {
        entries: Vec<ManifestEntry>,
        changelog_entries: Vec<ManifestEntry>,
        new_index_entries: Vec<IndexManifestEntry>,
        check_from_snapshot: Option<i64>,
    },
    /// Overwrite with optional partition filter.
    Overwrite {
        partition_filter: Option<PartitionFilter>,
        new_entries: Vec<ManifestEntry>,
        new_index_entries: Vec<IndexManifestEntry>,
        check_from_snapshot: Option<i64>,
        cached_snapshot: Option<Box<Snapshot>>,
        cached_entries: Vec<ManifestEntry>,
        full_scan_count: usize,
        delta_probe_count: usize,
    },
}

impl CommitEntriesPlan {
    fn commit_kind_hint(&self) -> CommitKind {
        match self {
            CommitEntriesPlan::Compact { .. } => CommitKind::COMPACT,
            CommitEntriesPlan::Direct {
                entries,
                new_index_entries,
                ..
            } => direct_commit_kind(entries, new_index_entries),
            CommitEntriesPlan::Overwrite { .. } => CommitKind::OVERWRITE,
        }
    }
}

fn deletes_tracked_rows(entry: &ManifestEntry) -> bool {
    *entry.kind() == FileKind::Delete && entry.file().first_row_id.is_some()
}

fn direct_commit_kind(
    entries: &[ManifestEntry],
    index_entries: &[IndexManifestEntry],
) -> CommitKind {
    if entries
        .iter()
        .any(|entry| *entry.kind() == FileKind::Delete)
        || index_entries
            .iter()
            .any(|entry| entry.index_file.index_type == DELETION_VECTORS_INDEX_TYPE)
    {
        CommitKind::OVERWRITE
    } else {
        CommitKind::APPEND
    }
}

enum CommitResolution {
    Ready(ResolvedCommit),
    /// Retry with the same timeout, backoff and retry count as a failed CAS.
    Rewritten(Vec<ManifestEntry>),
}

/// Fully resolved commit ready for writing.
struct ResolvedCommit {
    entries: Vec<ManifestEntry>,
    // Existing-row writes identified before automatic row ID assignment.
    update_files: Vec<DataFileMeta>,
    changelog_entries: Vec<ManifestEntry>,
    deletion_vector_updates: Vec<super::compact::deletion_vectors::DeletionVectorUpdate>,
    kind: CommitKind,
    index_manifest_name: Option<String>,
    index_manifest_changed: bool,
    new_index_manifest_entries: Option<Vec<IndexManifestEntry>>,
    base_data_files: Option<Vec<ManifestEntry>>,
}

enum CommitOutcome {
    Published(Box<Snapshot>),
    Filtered,
    Empty,
}

enum CommitAttemptResult {
    Success(Box<Snapshot>),
    Retry(Box<RetryState>),
    LeaseLost(crate::Error),
}

/// Shared across all rewrite and publication attempts for one commit.
struct CommitRetries {
    started_ms: u64,
    count: u32,
    first_publication: Option<i64>,
    last_error: Option<crate::Error>,
}

struct RetryState {
    latest_snapshot: Option<Snapshot>,
    base_data_files: Option<Vec<ManifestEntry>>,
    manifest_merge_result: Option<manifest_merger::ManifestMergeResult>,
    publication_error: Option<crate::Error>,
}

struct RowIdWriteRange {
    start: i64,
    end: i64,
    field_ids: HashSet<i32>,
}

fn ranges_overlap(left_start: i64, left_end: i64, right_start: i64, right_end: i64) -> bool {
    left_start <= right_end && right_start <= left_end
}

fn is_system_field(name: &str) -> bool {
    matches!(
        name,
        crate::spec::ROW_ID_FIELD_NAME
            | crate::spec::SEQUENCE_NUMBER_FIELD_NAME
            | crate::spec::VALUE_KIND_FIELD_NAME
    )
}

fn global_index_overlap_error(
    retained: &IndexManifestEntry,
    retained_meta: &crate::spec::GlobalIndexMeta,
    added: &IndexManifestEntry,
    added_meta: &crate::spec::GlobalIndexMeta,
) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!(
            "Trying to add global index file {} of type {} for index field {} with row range \
             [{}, {}], but previous file {} still exists with overlapping row range [{}, {}]. \
             Remove the previous file first.",
            added.index_file.file_name,
            added.index_file.index_type,
            added_meta.index_field_id,
            added_meta.row_range_start,
            added_meta.row_range_end,
            retained.index_file.file_name,
            retained_meta.row_range_start,
            retained_meta.row_range_end,
        ),
        source: None,
    }
}

fn normalize_index_entries(entries: Vec<IndexManifestEntry>) -> Vec<IndexManifestEntry> {
    let mut active = Vec::new();
    for entry in entries {
        match entry.kind {
            FileKind::Add => {
                active.retain(|current| !same_index_file_entry(current, &entry));
                active.push(entry);
            }
            FileKind::Delete => {
                active.retain(|current| !same_index_file_entry(current, &entry));
            }
        }
    }
    active
}

fn same_index_file_entry(left: &IndexManifestEntry, right: &IndexManifestEntry) -> bool {
    same_index_partition(&left.partition, &right.partition)
        && left.bucket == right.bucket
        && left.index_file.index_type == right.index_file.index_type
        && left.index_file.file_name == right.index_file.file_name
}

fn same_index_partition(left: &[u8], right: &[u8]) -> bool {
    partition_key(left) == partition_key(right)
}

fn current_time_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Random f64 in [0, 1) using RandomState for per-process entropy.
fn rand_f64() -> f64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64,
    );
    (hasher.finish() as f64) / (u64::MAX as f64)
}

#[cfg(test)]
mod tests {
    use super::index_commit::IndexDomain;
    use super::*;

    mod parity {
        use super::*;
        include!("table_commit/parity_tests.rs");
        include!("table_commit/pk_dv_retry_tests.rs");
        include!("table_commit/recovery_tests.rs");
        include!("table_commit/row_tracking_tests.rs");
        include!("table_commit/abort_tests.rs");
        include!("table_commit/property_tests.rs");
        include!("table_commit/callback_tests.rs");
        include!("table_commit/index_delete_tests.rs");
        include!("table_commit/row_id_conflict_tests.rs");
        include!("table_commit/row_id_schema_tests.rs");
    }

    #[tokio::test]
    async fn abort_is_allowed_for_a_query_auth_table() {
        let table = crate::table::query_auth_table();
        let commit = crate::table::WriteBuilder::new(&table).new_commit();
        commit.abort(&[]).await.unwrap();
    }
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::stats::BinaryTableStats;
    use crate::spec::{
        BinaryRowBuilder, DataFileMeta, DeletionVectorMeta, GlobalIndexMeta, IndexFileMeta,
        ManifestList, TableSchema, POSTPONE_BUCKET,
    };
    use apache_avro::types::Value;
    use chrono::{DateTime, Utc};

    #[test]
    fn check_from_snapshot_uses_minimum_baseline_without_data_evolution() {
        let commit = setup_row_tracking_commit(&test_file_io(), "memory:/minimum-baseline");
        let mut tagged = CommitMessage::new(Vec::new(), 0, Vec::new());
        tagged.check_from_snapshot = Some(7);
        assert_eq!(
            commit.check_from_snapshot(&[tagged.clone()]).unwrap(),
            Some(7)
        );
        assert_eq!(commit.check_from_snapshot(&[]).unwrap(), None);

        let mut different = tagged.clone();
        different.check_from_snapshot = Some(8);
        let mut copied = test_data_file("copied.parquet", 2);
        copied.first_row_id = Some(10);
        let untagged = CommitMessage::new(Vec::new(), 0, vec![copied]);
        for messages in [
            vec![tagged.clone(), different.clone(), untagged.clone()],
            vec![different, untagged.clone(), tagged.clone()],
        ] {
            assert_eq!(commit.check_from_snapshot(&messages).unwrap(), Some(7));
        }
        assert_eq!(commit.check_from_snapshot(&[untagged]).unwrap(), None);
    }

    #[test]
    fn check_from_snapshot_rejects_invalid_or_missing_baselines() {
        let commit = setup_data_evolution_commit(&test_file_io(), "memory:/row-id-baseline");
        let mut tagged = CommitMessage::new(Vec::new(), 0, Vec::new());
        tagged.check_from_snapshot = Some(7);
        let mut negative = tagged.clone();
        negative.check_from_snapshot = Some(-1);
        assert!(commit.check_from_snapshot(&[negative]).is_err());
        let append = CommitMessage::new(Vec::new(), 0, vec![test_data_file("append", 1)]);
        assert_eq!(
            commit
                .check_from_snapshot(&[tagged.clone(), append])
                .unwrap(),
            Some(7)
        );
        let mut missing = CommitMessage::new(Vec::new(), 0, vec![test_data_file("x", 1)]);
        missing.new_files[0].first_row_id = Some(1);
        assert!(commit.check_from_snapshot(&[tagged, missing]).is_err());
    }

    #[test]
    fn compact_increment_requires_separate_snapshot() {
        let mut message = CommitMessage::new(Vec::new(), 0, Vec::new());
        message.compact_before.push(test_data_file("before", 1));
        message.compact_after.push(test_data_file("after", 1));
        message
            .compact_changelog_files
            .push(test_data_file("changelog", 1));
        assert!(reject_compact_increment(&[message]).is_err());
        assert!(reject_compact_increment(&[CommitMessage::new(Vec::new(), 0, Vec::new())]).is_ok());
    }

    #[tokio::test]
    async fn test_query_auth_table_refuses_commit_paths() {
        let table = crate::table::query_auth_table();
        let commit = TableCommit::new(table.clone(), "test-user".to_string());

        let refused = |err: crate::Error, what: &str| {
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("query-auth.enabled")),
                "{what} on a query-auth.enabled table must fail closed, got {err:?}"
            );
        };

        refused(commit.commit(Vec::new()).await.unwrap_err(), "committing");
        refused(
            commit.overwrite(Vec::new(), None).await.unwrap_err(),
            "overwriting",
        );
        refused(
            commit.truncate_partitions(Vec::new()).await.unwrap_err(),
            "truncating partitions",
        );
        refused(
            commit.truncate_table().await.unwrap_err(),
            "truncating the table",
        );

        refused(
            crate::table::TableWrite::new(&table, "test-user".to_string())
                .err()
                .expect("opening a write must fail closed"),
            "opening a write",
        );
    }

    fn test_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    fn test_schema() -> TableSchema {
        use crate::spec::{DataType, IntType, Schema, VarCharType};
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("write-only", "true")
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    #[tokio::test]
    async fn nested_row_id_conflicts_follow_java_leaf_identity() {
        use crate::spec::{IntType, RowType, Schema};

        let profile = DataType::Row(RowType::new(vec![
            crate::spec::DataField::new(0, "name".into(), DataType::Int(IntType::new())),
            crate::spec::DataField::new(0, "age".into(), DataType::Int(IntType::new())),
        ]));
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("profile", profile)
            .option("bucket", "-1")
            .option("data-evolution.enabled", "true")
            .option("data-evolution.nested-field.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "nested_conflict"),
            "memory:/nested_conflict".into(),
            TableSchema::new(0, &schema),
            None,
        );
        let commit = table.new_write_builder().new_commit();
        let ids_for = |path: Option<&str>| {
            let mut file = test_data_file("f.parquet", 10);
            file.write_cols = path.map(|path| vec![path.to_string()]);
            file
        };
        let name = commit
            .write_field_ids(&ids_for(Some("profile.name")))
            .await
            .unwrap();
        let age = commit
            .write_field_ids(&ids_for(Some("profile.age")))
            .await
            .unwrap();
        let whole = commit
            .write_field_ids(&ids_for(Some("profile")))
            .await
            .unwrap();
        let full = commit.write_field_ids(&ids_for(None)).await.unwrap();
        assert!(name.is_disjoint(&age));
        assert!(!name.is_disjoint(&whole));
        assert!(!age.is_disjoint(&whole));
        assert!(whole.is_subset(&full));
    }

    #[tokio::test]
    async fn disabled_nested_mode_rejects_dotted_row_id_write_path() {
        use crate::spec::{IntType, RowType, Schema};

        let schema = Schema::builder()
            .column(
                "profile",
                DataType::Row(RowType::new(vec![crate::spec::DataField::new(
                    0,
                    "age".into(),
                    DataType::Int(IntType::new()),
                )])),
            )
            .option("bucket", "-1")
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "nested_disabled"),
            "memory:/nested_disabled".into(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut file = test_data_file("f.parquet", 10);
        file.write_cols = Some(vec!["profile.age".into()]);
        let err = table
            .new_write_builder()
            .new_commit()
            .write_field_ids(&file)
            .await
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("Cannot find write column 'profile.age'"));
    }

    fn test_partitioned_schema() -> TableSchema {
        use crate::spec::{DataType, IntType, Schema, VarCharType};
        let schema = Schema::builder()
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .option("write-only", "true")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            test_schema(),
            None,
        )
    }

    fn test_partitioned_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            test_partitioned_schema(),
            None,
        )
    }

    /// A table whose schema *stores* `options`, as a catalog-loaded one would.
    ///
    /// Not `copy_with_options`: that applies dynamic overrides, and options fixed
    /// at creation — `index-file-in-data-file-dir` among them — are pinned to the
    /// stored value there, so a test configuring one has to persist it.
    fn test_table_with_options(
        file_io: &FileIO,
        table_path: &str,
        mut options: HashMap<String, String>,
    ) -> Table {
        use crate::spec::{DataType, IntType, Schema, VarCharType};
        options
            .entry("write-only".into())
            .or_insert_with(|| "true".into());
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .options(options)
            .build()
            .unwrap();
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    fn test_data_file(name: &str, row_count: i64) -> DataFileMeta {
        DataFileMeta {
            file_name: name.to_string(),
            file_size: 1024,
            row_count,
            min_key: vec![],
            max_key: vec![],
            key_stats: BinaryTableStats::empty(),
            value_stats: BinaryTableStats::empty(),
            min_sequence_number: 0,
            max_sequence_number: 0,
            schema_id: 0,
            level: 0,
            extra_files: vec![],
            creation_time: Some(
                "2024-09-06T07:45:55.039+00:00"
                    .parse::<DateTime<Utc>>()
                    .unwrap(),
            ),
            delete_row_count: Some(0),
            embedded_index: None,
            first_row_id: None,
            write_cols: None,
            external_path: None,
            file_source: None,
            value_stats_cols: None,
            column_max_sequence_numbers: None,
        }
    }

    fn test_global_index_file(
        name: &str,
        index_field_id: i32,
        row_range_start: i64,
        row_range_end: i64,
    ) -> IndexFileMeta {
        IndexFileMeta {
            index_type: "diskann".to_string(),
            file_name: name.to_string(),
            file_size: 128,
            row_count: (row_range_end - row_range_start + 1),
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start,
                row_range_end,
                index_field_id,
                extra_field_ids: None,
                source_meta: None,
                index_meta: None,
            }),
        }
    }

    fn test_global_index_file_with_extra_fields(
        name: &str,
        index_field_id: i32,
        extra_field_ids: Vec<i32>,
        row_range_start: i64,
        row_range_end: i64,
    ) -> IndexFileMeta {
        let mut file = test_global_index_file(name, index_field_id, row_range_start, row_range_end);
        file.global_index_meta
            .as_mut()
            .expect("global index meta")
            .extra_field_ids = Some(extra_field_ids);
        file
    }

    fn test_deletion_vector_index_file(name: &str, data_file_name: &str) -> IndexFileMeta {
        IndexFileMeta {
            index_type: DELETION_VECTORS_INDEX_TYPE.to_string(),
            file_name: name.to_string(),
            file_size: 128,
            row_count: 1,
            deletion_vectors_ranges: Some(indexmap::IndexMap::from([(
                data_file_name.to_string(),
                DeletionVectorMeta {
                    offset: 1,
                    length: 16,
                    cardinality: Some(1),
                },
            )])),
            external_path: None,
            global_index_meta: None,
        }
    }

    fn setup_commit(file_io: &FileIO, table_path: &str) -> TableCommit {
        let table = test_table(file_io, table_path);
        TableCommit::new(table, "test-user".to_string())
    }

    fn setup_partitioned_commit(file_io: &FileIO, table_path: &str) -> TableCommit {
        let table = test_partitioned_table(file_io, table_path);
        TableCommit::new(table, "test-user".to_string())
    }

    #[test]
    fn partition_creation_time_uses_java_local_zone_and_keeps_millis() {
        const CHILD: &str = "PAIMON_CREATION_TIME_ZONE_CHILD";
        if let Ok(zone) = std::env::var(CHILD) {
            let commit = TableCommit::new(
                test_table(&test_file_io(), "memory:/creation-time"),
                "user".into(),
            );
            let cases: &[(&str, &str)] = match zone.as_str() {
                "UTC" => &[
                    ("2024-01-02T12:34:56.789Z", "2024-01-02T12:34:56.789Z"),
                    ("1970-01-01T00:00:00.000Z", "1970-01-01T00:00:00.000Z"),
                    ("1969-12-31T23:59:59.999Z", "1969-12-31T23:59:59.999Z"),
                ],
                "Asia/Shanghai" => &[
                    ("2024-01-02T12:34:56.789Z", "2024-01-02T04:34:56.789Z"),
                    ("1970-01-01T07:59:59.999Z", "1969-12-31T23:59:59.999Z"),
                ],
                "America/New_York" => &[
                    ("2024-01-02T12:34:56.789Z", "2024-01-02T17:34:56.789Z"),
                    ("2024-03-10T02:30:00.123Z", "2024-03-10T07:30:00.123Z"),
                    ("2024-11-03T01:30:00.456Z", "2024-11-03T05:30:00.456Z"),
                ],
                _ => unreachable!(),
            };
            for (wall, expected) in cases {
                let mut file = test_data_file("data.parquet", 1);
                file.creation_time = Some(wall.parse::<DateTime<Utc>>().unwrap());
                let mut earlier = file.clone();
                earlier.file_name = "earlier.parquet".into();
                earlier.creation_time = file
                    .creation_time
                    .map(|wall| wall - chrono::Duration::milliseconds(1));
                let mut entries = [
                    ManifestEntry::new(FileKind::Add, vec![], 0, 1, file, 2),
                    ManifestEntry::new(FileKind::Add, vec![], 0, 1, earlier, 2),
                ];
                for _ in 0..2 {
                    let stats = commit.generate_partition_statistics(&entries).unwrap();
                    assert_eq!(stats[0].file_count, 2);
                    assert_eq!(stats[0].record_count, 2);
                    assert_eq!(
                        stats[0].last_file_creation_time,
                        expected
                            .parse::<DateTime<Utc>>()
                            .unwrap()
                            .timestamp_millis(),
                        "{zone} {wall}"
                    );
                    entries.reverse();
                }
            }
            return;
        }
        for zone in ["UTC", "Asia/Shanghai", "America/New_York"] {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "table::table_commit::tests::partition_creation_time_uses_java_local_zone_and_keeps_millis", "--nocapture"])
                .env(CHILD, zone).env("TZ", zone).output().unwrap();
            assert!(
                output.status.success(),
                "{zone}: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }

    #[test]
    fn partition_statistics_use_java_partition_values() {
        use crate::spec::{DateType, DecimalType, Schema, VarBinaryType, VarCharType};

        for legacy in [false, true] {
            let schema = Schema::builder()
                .column("text", DataType::VarChar(VarCharType::string_type()))
                .column("day", DataType::Date(DateType::new()))
                .column("amount", DataType::Decimal(DecimalType::new(8, 2).unwrap()))
                .partition_keys(["text", "day", "amount"])
                .option("partition.legacy-name", legacy.to_string())
                .build()
                .unwrap();
            let table = Table::new(
                test_file_io(),
                Identifier::new("default", "stats"),
                "memory:/partition-stat-values".into(),
                TableSchema::new(0, &schema),
                None,
            );
            let commit = TableCommit::new(table, "user".into());
            let mut row = BinaryRowBuilder::new(3);
            row.write_string(0, "a/b");
            row.write_int(1, 1);
            row.write_long(2, 1234);
            let entries = vec![ManifestEntry::new(
                FileKind::Add,
                row.build().to_serialized_bytes(),
                0,
                1,
                test_data_file("data.parquet", 5),
                2,
            )];
            let stats = commit.generate_partition_statistics(&entries).unwrap();
            assert_eq!(
                stats[0].spec,
                HashMap::from([
                    ("text".into(), "a/b".into()),
                    ("day".into(), if legacy { "1" } else { "1970-01-02" }.into()),
                    ("amount".into(), "12.34".into()),
                ])
            );
            assert_eq!(stats[0].record_count, 5);
        }

        let schema = Schema::builder()
            .column(
                "bytes",
                DataType::VarBinary(VarBinaryType::new(20).unwrap()),
            )
            .partition_keys(["bytes"])
            .option("partition.legacy-name", "false")
            .build()
            .unwrap();
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "binary"),
            "memory:/binary-partition-stats".into(),
            TableSchema::new(0, &schema),
            None,
        );
        let commit = TableCommit::new(table, "user".into());
        for (value, expected) in [
            (Some(b"a/b".as_slice()), "a/b"),
            (Some(b" \t".as_slice()), "__DEFAULT_PARTITION__"),
            (None, "__DEFAULT_PARTITION__"),
        ] {
            let mut row = BinaryRowBuilder::new(1);
            if let Some(value) = value {
                row.write_binary(0, value);
            } else {
                row.set_null_at(0);
            }
            let entries = vec![ManifestEntry::new(
                FileKind::Add,
                row.build().to_serialized_bytes(),
                0,
                1,
                test_data_file("data.parquet", 5),
                2,
            )];
            assert_eq!(
                commit.generate_partition_statistics(&entries).unwrap()[0].spec["bytes"],
                expected
            );
        }
    }

    fn partition_filter_for(commit: &TableCommit, partitions: Vec<Vec<u8>>) -> PartitionFilter {
        PartitionFilter::from_partition_set(
            partitions.into_iter().collect(),
            &commit.table.schema().partition_fields(),
        )
        .unwrap()
    }

    fn overwrite_plan_counts(plan: &CommitEntriesPlan) -> (usize, usize) {
        match plan {
            CommitEntriesPlan::Overwrite {
                full_scan_count,
                delta_probe_count,
                ..
            } => (*full_scan_count, *delta_probe_count),
            CommitEntriesPlan::Direct { .. } | CommitEntriesPlan::Compact { .. } => unreachable!(),
        }
    }

    fn overwrite_plan(
        partition_filter: Option<PartitionFilter>,
        new_entries: Vec<ManifestEntry>,
    ) -> CommitEntriesPlan {
        CommitEntriesPlan::Overwrite {
            partition_filter,
            new_entries,
            new_index_entries: vec![],
            check_from_snapshot: None,
            cached_snapshot: None,
            cached_entries: Vec::new(),
            full_scan_count: 0,
            delta_probe_count: 0,
        }
    }

    async fn latest_snapshot(file_io: &FileIO, table_path: &str) -> Option<Snapshot> {
        SnapshotManager::new(file_io.clone(), table_path.to_string())
            .get_latest_snapshot()
            .await
            .unwrap()
    }

    async fn active_entries(
        file_io: &FileIO,
        table_path: &str,
        snapshot: &Snapshot,
    ) -> Vec<ManifestEntry> {
        let manifest_dir = format!("{table_path}/manifest");
        let mut entries = Vec::new();
        for list in [
            snapshot.base_manifest_list(),
            snapshot.delta_manifest_list(),
        ] {
            let list_path = format!("{manifest_dir}/{list}");
            for meta in ManifestList::read(file_io, &list_path).await.unwrap() {
                entries.extend(
                    Manifest::read(file_io, &format!("{manifest_dir}/{}", meta.file_name()))
                        .await
                        .unwrap(),
                );
            }
        }
        merge_active_entries(entries)
    }

    fn partition_bytes(pt: &str) -> Vec<u8> {
        let mut builder = BinaryRowBuilder::new(1);
        if pt.len() <= 7 {
            builder.write_string_inline(0, pt);
        } else {
            builder.write_string(0, pt);
        }
        builder.build_serialized()
    }

    async fn setup_dirs(file_io: &FileIO, table_path: &str) {
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_append_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_append_commit";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);

        let messages = vec![CommitMessage::new(
            vec![],
            0,
            vec![test_data_file("data-0.parquet", 100)],
        )];

        commit.commit(messages).await.unwrap();

        // Verify snapshot was created
        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
        assert_eq!(snapshot.commit_identifier(), BATCH_COMMIT_IDENTIFIER);
        assert_eq!(snapshot.total_record_count(), Some(100));
        assert_eq!(snapshot.delta_record_count(), Some(100));

        // Verify manifest list was written
        let manifest_dir = format!("{table_path}/manifest");
        let delta_path = format!("{manifest_dir}/{}", snapshot.delta_manifest_list());
        let delta_metas = ManifestList::read(&file_io, &delta_path).await.unwrap();
        assert_eq!(delta_metas.len(), 1);
        assert_eq!(delta_metas[0].num_added_files(), 1);

        // Verify manifest entries
        let manifest_path = format!("{manifest_dir}/{}", delta_metas[0].file_name());
        let entries = Manifest::read(&file_io, &manifest_path).await.unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(*entries[0].kind(), FileKind::Add);
        assert_eq!(entries[0].file().file_name, "data-0.parquet");
    }

    #[tokio::test]
    async fn test_commit_rejects_conflicting_data_file_entries() {
        let file_io = test_file_io();
        let table_path = "memory:/test_duplicate_data_file_entries";
        setup_dirs(&file_io, table_path).await;
        let commit = setup_commit(&file_io, table_path);
        let partition = EMPTY_SERIALIZED_ROW.clone();
        let file = test_data_file("data-0.parquet", 100);

        let transient = test_data_file("transient.parquet", 1);
        let mut net_zero = CommitMessage::new(partition.clone(), 0, vec![transient.clone()]);
        net_zero.deleted_files = vec![transient];
        commit
            .commit(vec![net_zero])
            .await
            .expect("ADD followed by DELETE should cancel out");

        commit
            .commit(vec![CommitMessage::new(
                partition.clone(),
                0,
                vec![file.clone()],
            )])
            .await
            .unwrap();

        let mut duplicate_delete = CommitMessage::new(partition.clone(), 0, vec![]);
        duplicate_delete.deleted_files = vec![file.clone(), file.clone()];
        let error = commit
            .commit(vec![duplicate_delete])
            .await
            .expect_err("duplicate DELETE entries must be rejected");
        assert!(
            error.to_string().contains("Duplicate DELETE"),
            "unexpected error: {error}"
        );

        let duplicate_add = test_data_file("data-1.parquet", 200);
        let error = commit
            .commit(vec![CommitMessage::new(
                partition.clone(),
                0,
                vec![duplicate_add.clone(), duplicate_add],
            )])
            .await
            .expect_err("duplicate ADD entries must be rejected");
        assert!(
            error.to_string().contains("Duplicate ADD"),
            "unexpected error: {error}"
        );

        let mut add_then_delete = CommitMessage::new(partition.clone(), 0, vec![file.clone()]);
        add_then_delete.deleted_files = vec![file.clone()];
        let error = commit
            .commit(vec![add_then_delete])
            .await
            .expect_err("a commit must reject adding an existing file before deleting it");
        assert!(matches!(error, crate::Error::DataInvalid { .. }));

        let error = commit
            .overwrite(vec![CommitMessage::new(partition, 0, vec![file])], None)
            .await
            .expect_err("overwrite must reject deleting and adding the same file");
        assert!(matches!(error, crate::Error::DataInvalid { .. }));

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.total_record_count(), Some(100));
    }

    #[tokio::test]
    async fn test_commit_writes_and_publishes_manifest_sidecar() {
        let file_io = test_file_io();
        let table_path = "memory:/test_manifest_sidecar_commit";
        setup_dirs(&file_io, table_path).await;
        let table = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([("manifest.sidecar.enabled".to_string(), "true".to_string())]),
        );
        let commit = TableCommit::new(table, "test-user".to_string());
        commit
            .commit(vec![CommitMessage::new(
                vec![],
                0,
                vec![test_data_file("data-0.parquet", 100)],
            )])
            .await
            .unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        let manifest_dir = format!("{table_path}/manifest");
        let metas = ManifestList::read(
            &file_io,
            &format!("{manifest_dir}/{}", snapshot.delta_manifest_list()),
        )
        .await
        .unwrap();
        let manifest = &metas[0];
        let sidecar_name = format!(
            "{}{}",
            manifest.file_name(),
            crate::spec::MANIFEST_SIDECAR_SUFFIX
        );
        assert_eq!(
            manifest.extra_files(),
            Some([sidecar_name.clone()].as_slice())
        );

        let manifest_path = format!("{manifest_dir}/{}", manifest.file_name());
        let selection =
            crate::spec::ManifestSidecar::read(&file_io, &manifest_path, manifest, None)
                .await
                .expect("published sidecar should be readable");
        assert_eq!(selection.blocks().len(), 1);
        assert!(file_io
            .exists(&format!("{manifest_dir}/{sidecar_name}"))
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn test_commit_rejects_writer_mode_mismatch() {
        let file_io = test_file_io();
        let table_path = "memory:/test_commit_writer_mode_mismatch";
        setup_dirs(&file_io, table_path).await;
        let commit = setup_commit(&file_io, table_path);

        let mut append = CommitMessage::new(vec![], 0, vec![test_data_file("append.parquet", 1)]);
        append.total_buckets = Some(1);
        let error = commit.overwrite(vec![append], None).await.unwrap_err();
        assert!(error.to_string().contains("submitted as overwrite"));

        let mut overwrite =
            CommitMessage::new(vec![], 0, vec![test_data_file("overwrite.parquet", 1)]);
        overwrite.total_buckets = Some(1);
        overwrite.mark_fixed_bucket_overwrite();
        let error = commit.commit(vec![overwrite]).await.unwrap_err();
        assert!(error.to_string().contains("submitted as append"));

        assert!(latest_snapshot(&file_io, table_path).await.is_none());
    }

    #[test]
    fn test_fixed_bucket_commit_mode_preserves_non_fixed_messages() {
        let append = CommitMessage::new(vec![], 0, vec![]);
        assert!(validate_fixed_bucket_commit_mode(&[append], true).is_ok());

        let mut overwrite = CommitMessage::new(vec![], 0, vec![]);
        overwrite.mark_fixed_bucket_overwrite();
        assert!(validate_fixed_bucket_commit_mode(&[overwrite], false).is_ok());
    }

    #[tokio::test]
    async fn test_commit_with_identifier_writes_snapshot_identifier() {
        let file_io = test_file_io();
        let table_path = "memory:/test_commit_with_identifier";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        commit
            .commit_with_identifier(
                vec![CommitMessage::new(
                    vec![],
                    0,
                    vec![test_data_file("data-0.parquet", 100)],
                )],
                42,
            )
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.commit_identifier(), 42);
    }

    #[tokio::test]
    async fn test_duplicate_commit_requires_same_identifier() {
        let file_io = test_file_io();
        let table_path = "memory:/test_duplicate_commit_identifier";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        commit
            .commit_with_identifier(
                vec![CommitMessage::new(
                    vec![],
                    0,
                    vec![test_data_file("data-0.parquet", 100)],
                )],
                7,
            )
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let latest = snap_manager.get_latest_snapshot().await.unwrap();
        assert!(commit
            .find_duplicate_commit(1, &latest, 7, &CommitKind::APPEND)
            .await
            .unwrap()
            .is_some());
        assert!(commit
            .find_duplicate_commit(1, &latest, 8, &CommitKind::APPEND)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn test_filter_and_commit_with_same_identity_is_idempotent() {
        let file_io = test_file_io();
        let table_path = "memory:/test_repeated_commit_with_same_identity";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let message = CommitMessage::new(vec![], 0, vec![test_data_file("data-0.parquet", 100)]);

        commit
            .commit_with_identifier(vec![message.clone()], 7)
            .await
            .unwrap();
        commit
            .filter_and_commit_with_identifier(vec![message], 7)
            .await
            .unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        assert_eq!(
            snapshot.id(),
            1,
            "retrying the same commit identity must not create another snapshot"
        );
    }

    #[tokio::test]
    async fn test_filter_and_commit_rejects_expired_older_identifier() {
        let file_io = test_file_io();
        let table_path = "memory:/test_filter_expired_identifier";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let first = CommitMessage::new(vec![], 0, vec![test_data_file("data-0.parquet", 100)]);
        let second = CommitMessage::new(vec![], 0, vec![test_data_file("data-1.parquet", 100)]);
        commit
            .commit_with_identifier(vec![first.clone()], 1)
            .await
            .unwrap();
        commit
            .commit_with_identifier(vec![second], 2)
            .await
            .unwrap();

        let snapshot_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        snapshot_manager.delete_snapshot(1).await.unwrap();
        commit
            .filter_and_commit_with_identifier(vec![first], 1)
            .await
            .unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        assert_eq!(
            snapshot.id(),
            2,
            "an expired older identifier is still a retry"
        );
    }

    #[tokio::test]
    async fn test_overwrite_retry_preserves_intervening_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_overwrite_retry_preserves_intervening_commit";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let other_commit = TableCommit::new(test_table(&file_io, table_path), "other-user".into());
        commit
            .commit_with_identifier(
                vec![CommitMessage::new(
                    vec![],
                    0,
                    vec![test_data_file("initial.parquet", 100)],
                )],
                1,
            )
            .await
            .unwrap();

        let overwrite =
            CommitMessage::new(vec![], 0, vec![test_data_file("overwrite.parquet", 100)]);
        file_io
            .new_output(&format!("{table_path}/bucket-0/overwrite.parquet"))
            .unwrap()
            .write(bytes::Bytes::from_static(b"prepared data"))
            .await
            .unwrap();
        commit
            .overwrite_with_identifier(vec![overwrite.clone()], None, 2)
            .await
            .unwrap();
        other_commit
            .commit_with_identifier(
                vec![CommitMessage::new(
                    vec![],
                    0,
                    vec![test_data_file("intervening.parquet", 100)],
                )],
                1,
            )
            .await
            .unwrap();

        commit
            .overwrite_with_identifier(vec![overwrite], None, 2)
            .await
            .unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        assert_eq!(snapshot.id(), 3, "the retry must not create a snapshot");
        let mut file_names = active_entries(&file_io, table_path, &snapshot)
            .await
            .into_iter()
            .map(|entry| entry.file().file_name.clone())
            .collect::<Vec<_>>();
        file_names.sort();
        assert_eq!(
            file_names,
            vec!["intervening.parquet", "overwrite.parquet"],
            "the retry must not remove data committed in between"
        );
    }

    #[tokio::test]
    async fn test_truncate_retry_preserves_intervening_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_truncate_retry_preserves_intervening_commit";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let other_commit = TableCommit::new(test_table(&file_io, table_path), "other-user".into());
        commit
            .commit_with_identifier(
                vec![CommitMessage::new(
                    vec![],
                    0,
                    vec![test_data_file("initial.parquet", 100)],
                )],
                1,
            )
            .await
            .unwrap();
        commit.truncate_table_with_identifier(2).await.unwrap();
        other_commit
            .commit_with_identifier(
                vec![CommitMessage::new(
                    vec![],
                    0,
                    vec![test_data_file("intervening.parquet", 100)],
                )],
                1,
            )
            .await
            .unwrap();

        commit.truncate_table_with_identifier(2).await.unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        assert_eq!(snapshot.id(), 3, "the retry must not create a snapshot");
        let entries = active_entries(&file_io, table_path, &snapshot).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].file().file_name, "intervening.parquet");
    }

    #[tokio::test]
    async fn test_empty_truncate_retry_preserves_intervening_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_empty_truncate_retry_preserves_intervening_commit";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let other_commit = TableCommit::new(test_table(&file_io, table_path), "other-user".into());

        commit.truncate_table_with_identifier(1).await.unwrap();
        let marker = latest_snapshot(&file_io, table_path)
            .await
            .expect("identified no-op truncate must record a snapshot");
        assert_eq!(marker.commit_user(), "test-user");
        assert_eq!(marker.commit_identifier(), 1);
        assert_eq!(marker.commit_kind(), &CommitKind::OVERWRITE);
        other_commit
            .commit_with_identifier(
                vec![CommitMessage::new(
                    vec![],
                    0,
                    vec![test_data_file("intervening.parquet", 100)],
                )],
                1,
            )
            .await
            .unwrap();

        commit.truncate_table_with_identifier(1).await.unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        let entries = active_entries(&file_io, table_path, &snapshot).await;
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries[0].file().file_name,
            "intervening.parquet",
            "retrying a no-op truncate must not delete data committed in between"
        );
    }

    #[tokio::test]
    async fn test_identifier_filter_propagates_snapshot_read_error() {
        let file_io = test_file_io();
        let table_path = "memory:/test_identifier_filter_snapshot_read_error";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        for identifier in 1..=2 {
            commit
                .commit_with_identifier(
                    vec![CommitMessage::new(
                        vec![],
                        0,
                        vec![test_data_file(&format!("data-{identifier}.parquet"), 100)],
                    )],
                    identifier,
                )
                .await
                .unwrap();
        }
        let other_commit = TableCommit::new(test_table(&file_io, table_path), "other-user".into());
        other_commit
            .commit_with_identifier(
                vec![CommitMessage::new(
                    vec![],
                    0,
                    vec![test_data_file("other.parquet", 100)],
                )],
                1,
            )
            .await
            .unwrap();

        let snapshot_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        file_io
            .new_output(&snapshot_manager.snapshot_path(2))
            .unwrap()
            .write(bytes::Bytes::from_static(b"not-json"))
            .await
            .unwrap();
        let latest = snapshot_manager.get_latest_snapshot().await.unwrap();

        let error = commit
            .is_committed_identifier(&latest, 2)
            .await
            .expect_err("an unreadable active snapshot must fail identifier filtering");
        assert!(error.to_string().contains("snapshot JSON invalid"));
    }

    #[tokio::test]
    async fn test_multiple_appends() {
        let file_io = test_file_io();
        let table_path = "memory:/test_multiple_appends";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);

        // First commit
        commit
            .commit(vec![CommitMessage::new(
                vec![],
                0,
                vec![test_data_file("data-0.parquet", 100)],
            )])
            .await
            .unwrap();

        // Second commit
        commit
            .commit(vec![CommitMessage::new(
                vec![],
                0,
                vec![test_data_file("data-1.parquet", 200)],
            )])
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.total_record_count(), Some(300));
        assert_eq!(snapshot.delta_record_count(), Some(200));
    }

    #[tokio::test]
    async fn test_empty_commit_is_noop() {
        let file_io = test_file_io();
        let table_path = "memory:/test_empty_commit";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        commit.commit(vec![]).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap();
        assert!(snapshot.is_none());
    }

    #[tokio::test]
    async fn test_empty_append_honors_snapshot_option() {
        let file_io = test_file_io();
        let table_path = "memory:/test_empty_append_snapshot_option";
        setup_dirs(&file_io, table_path).await;
        let table = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([
                ("partition".into(), "name".into()),
                ("snapshot.ignore-empty-commit".into(), "false".into()),
            ]),
        );
        let commit = table.new_write_builder().new_commit();
        let snapshots = table.snapshot_manager();

        commit
            .clone()
            .with_ignore_empty_commit(true)
            .commit(vec![])
            .await
            .unwrap();
        commit.overwrite(vec![], None).await.unwrap();
        assert!(snapshots.get_latest_snapshot().await.unwrap().is_none());

        commit.commit(vec![]).await.unwrap();
        let snapshot = snapshots
            .get_latest_snapshot()
            .await
            .unwrap()
            .expect("the table option allows empty append snapshots");
        assert_eq!(snapshot.id(), 1);
        assert_eq!(*snapshot.commit_kind(), CommitKind::APPEND);
        assert_eq!(snapshot.total_record_count(), Some(0));
    }

    #[tokio::test]
    async fn test_index_only_commit_creates_snapshot() {
        let file_io = test_file_io();
        let table_path = "memory:/test_index_only_commit";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_row_tracking_commit(&file_io, table_path);
        let mut data_file = test_data_file("data-0.parquet", 10);
        data_file.file_source = Some(0);
        commit
            .commit(vec![CommitMessage::new(vec![], 0, vec![data_file])])
            .await
            .unwrap();

        let mut message = CommitMessage::new(vec![], 0, vec![]);
        message.new_index_files = vec![test_global_index_file("diskann-0.index", 0, 0, 9)];
        commit.commit(vec![message]).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.total_record_count(), Some(10));
        assert_eq!(snapshot.delta_record_count(), Some(0));
        assert_eq!(snapshot.next_row_id(), Some(10));

        let index_manifest = snapshot.index_manifest().expect("index manifest");
        let manifest_dir = format!("{table_path}/manifest");
        let index_entries =
            IndexManifest::read(&file_io, &format!("{manifest_dir}/{index_manifest}"))
                .await
                .unwrap();
        assert_eq!(index_entries.len(), 1);
        assert_eq!(index_entries[0].index_file.file_name, "diskann-0.index");
    }

    #[tokio::test]
    async fn index_commit_rechecks_coverage_after_append_and_overwrite() {
        let io = test_file_io();
        let path = "memory:/index-source-recheck";
        setup_dirs(&io, path).await;
        let commit = setup_data_evolution_commit(&io, path);
        let append = |name: &str| {
            let mut file = test_data_file(name, 10);
            file.file_source = Some(0);
            CommitMessage::new(vec![], 0, vec![file])
        };
        commit.commit(vec![append("first.parquet")]).await.unwrap();
        let mut prepared = CommitMessage::new(vec![], 0, vec![]);
        prepared.new_index_files = vec![test_global_index_file("diskann-0.index", 0, 0, 9)];
        commit.commit(vec![append("tail.parquet")]).await.unwrap();
        commit.commit(vec![prepared]).await.unwrap();

        let mut stale = CommitMessage::new(vec![], 0, vec![]);
        stale.new_index_files = vec![test_global_index_file("diskann-1.index", 0, 10, 19)];
        commit.overwrite(vec![], None).await.unwrap();
        let before = latest_snapshot(&io, path).await.unwrap();
        let error = commit.commit(vec![stale]).await.unwrap_err();
        assert!(
            error.to_string().contains("row ID existence conflict"),
            "{error}"
        );
        assert_eq!(latest_snapshot(&io, path).await.unwrap().id(), before.id());
    }

    #[tokio::test]
    async fn test_deletion_vector_index_only_commit_rejects_stale_snapshot() {
        let file_io = test_file_io();
        let table_path = "memory:/test_dv_index_only_stale_snapshot";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_data_evolution_commit(&file_io, table_path);
        let partition = EMPTY_SERIALIZED_ROW.clone();
        let mut data_file = test_data_file("data-0.parquet", 10);
        data_file.file_source = Some(0);
        commit
            .commit(vec![CommitMessage::new(
                partition.clone(),
                0,
                vec![data_file],
            )])
            .await
            .unwrap();

        let mut first_delete = CommitMessage::new(partition.clone(), 0, vec![]);
        first_delete.check_from_snapshot = Some(1);
        first_delete.new_index_files = vec![test_deletion_vector_index_file(
            "dv-0.index",
            "data-0.parquet",
        )];
        commit.commit(vec![first_delete]).await.unwrap();

        let mut stale_delete = CommitMessage::new(partition, 0, vec![]);
        stale_delete.check_from_snapshot = Some(1);
        stale_delete.new_index_files = vec![test_deletion_vector_index_file(
            "dv-1.index",
            "data-0.parquet",
        )];
        let result = commit.commit(vec![stale_delete]).await;

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Conflicting deletion vectors"),
            "expected conflicting vectors for stale DV commit, got: {err_msg}"
        );

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        assert_eq!(snapshot.id(), 2);
    }

    #[tokio::test]
    async fn test_global_index_overlap_rejected_on_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_global_index_overlap";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![test_global_index_file("diskann-0.index", 0, 0, 9)];
        commit.commit(vec![first]).await.unwrap();

        let mut second = CommitMessage::new(vec![], 0, vec![]);
        second.new_index_files = vec![test_global_index_file("diskann-1.index", 0, 5, 14)];

        let result = commit.commit(vec![second]).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("overlapping row range"),
            "expected overlap error, got: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_global_index_overlap_rejected_within_same_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_global_index_overlap_same_commit";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut message = CommitMessage::new(vec![], 0, vec![]);
        message.new_index_files = vec![
            test_global_index_file("diskann-0.index", 0, 0, 9),
            test_global_index_file("diskann-1.index", 0, 5, 14),
        ];

        let result = commit.commit(vec![message]).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("overlapping row range"),
            "expected overlap error, got: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_global_index_non_overlap_allowed_on_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_global_index_non_overlap";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![test_global_index_file("diskann-0.index", 0, 0, 9)];
        commit.commit(vec![first]).await.unwrap();

        let mut second = CommitMessage::new(vec![], 0, vec![]);
        second.new_index_files = vec![test_global_index_file("diskann-1.index", 0, 10, 19)];
        commit.commit(vec![second]).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        let index_manifest = snapshot.index_manifest().expect("index manifest");
        let index_entries =
            IndexManifest::read(&file_io, &format!("{table_path}/manifest/{index_manifest}"))
                .await
                .unwrap();
        assert_eq!(index_entries.len(), 2);
    }

    fn add_index_entry(file: IndexFileMeta) -> IndexManifestEntry {
        IndexManifestEntry {
            kind: FileKind::Add,
            partition: vec![],
            bucket: 0,
            index_file: file,
            version: 1,
        }
    }

    #[test]
    fn test_global_index_overlap_allows_different_index_type() {
        // Same field id (0) and overlapping row ranges, but the retained entry is
        // a `diskann` index and the added one is `btree`: distinct identities that
        // must coexist rather than trip the overlap guard.
        let diskann = test_global_index_file("diskann-0.index", 0, 0, 9);
        let mut btree = test_global_index_file("btree-0.index", 0, 5, 14);
        btree.index_type = "btree".to_string();
        let retained = vec![add_index_entry(diskann)];
        let added = vec![add_index_entry(btree)];
        IndexDomain::GlobalRowIds
            .validate_global_index_overlap(&retained, &added)
            .expect("different index types on the same field must coexist");
    }

    #[test]
    fn test_global_index_overlap_allows_different_extra_field_ids() {
        // Same index type and field id, overlapping ranges, but different
        // `extra_field_ids` -> distinct identities, must coexist.
        let retained = vec![add_index_entry(test_global_index_file_with_extra_fields(
            "diskann-0.index",
            0,
            vec![1],
            0,
            9,
        ))];
        let added = vec![add_index_entry(test_global_index_file_with_extra_fields(
            "diskann-1.index",
            0,
            vec![2],
            5,
            14,
        ))];
        IndexDomain::GlobalRowIds
            .validate_global_index_overlap(&retained, &added)
            .expect("same field but different extra_field_ids must coexist");
    }

    #[test]
    fn test_global_index_overlap_rejects_same_identity() {
        // Identical identity (same type + field + extra) with overlapping ranges
        // must still be rejected.
        let retained = vec![add_index_entry(test_global_index_file(
            "diskann-0.index",
            0,
            0,
            9,
        ))];
        let added = vec![add_index_entry(test_global_index_file(
            "diskann-1.index",
            0,
            5,
            14,
        ))];
        let result = IndexDomain::GlobalRowIds.validate_global_index_overlap(&retained, &added);
        let err_msg = result.expect_err("same-identity overlap must be rejected");
        let err_msg = err_msg.to_string();
        assert!(
            err_msg.contains("overlapping row range"),
            "expected overlap error, got: {err_msg}"
        );
    }

    #[test]
    fn test_sorted_index_run_can_span_multiple_files_in_one_commit() {
        use crate::btree::BTreeIndexMeta;
        use crate::spec::DataEvolutionIndexSourceMeta;

        for index_type in ["btree", "bitmap"] {
            let mut left = test_global_index_file("part-0.index", 0, 0, 9);
            left.index_type = index_type.to_string();
            left.row_count = 5;
            let left_meta = left.global_index_meta.as_mut().unwrap();
            left_meta.source_meta = Some(
                DataEvolutionIndexSourceMeta::new_with_schema_id(1, 0)
                    .unwrap()
                    .serialize(),
            );
            // Java may rotate in the middle of a repeated key.
            left_meta.index_meta =
                Some(BTreeIndexMeta::new(Some(vec![1]), Some(vec![1]), false).serialize());
            let mut right = left.clone();
            right.file_name = "part-1.index".into();
            right.global_index_meta.as_mut().unwrap().extra_field_ids = Some(vec![]);
            let left = add_index_entry(left);
            let mut right = add_index_entry(right);
            right.partition = EMPTY_SERIALIZED_ROW.to_vec();
            let additions = [left, right];
            IndexDomain::GlobalRowIds
                .validate_added_global_index_overlap(&additions)
                .unwrap();
            assert!(IndexDomain::GlobalRowIds
                .validate_global_index_overlap(&additions[..1], &additions[1..])
                .is_err());
            fn meta(entry: &mut IndexManifestEntry) -> &mut GlobalIndexMeta {
                entry.index_file.global_index_meta.as_mut().unwrap()
            }

            let mut single = additions[0].clone();
            single.index_file.row_count = 10;
            meta(&mut single).index_meta = None;
            assert!(IndexDomain::GlobalRowIds
                .validate_added_global_index_overlap(&[single])
                .is_err());

            let mut nulls = additions.clone();
            for entry in &mut nulls {
                meta(entry).index_meta = Some(BTreeIndexMeta::new(None, None, true).serialize());
            }
            IndexDomain::GlobalRowIds
                .validate_added_global_index_overlap(&nulls)
                .unwrap();

            let reject = |change: fn(&mut IndexManifestEntry, &mut IndexManifestEntry)| {
                let [mut left, mut right] = additions.clone();
                change(&mut left, &mut right);
                IndexDomain::GlobalRowIds
                    .validate_added_global_index_overlap(&[left, right])
                    .unwrap_err();
            };
            reject(|a, b| b.index_file.file_name.clone_from(&a.index_file.file_name));
            reject(|_, b| meta(b).row_range_start = 5);
            reject(|_, b| b.partition = partition_bytes("other"));
            reject(|_, b| b.bucket = 1);
            reject(|_, b| b.index_file.row_count = i64::MAX);
            reject(|a, b| {
                a.index_file.row_count = 10;
                b.index_file.row_count = 0;
            });
            reject(|_, b| meta(b).index_meta = None);
            reject(|_, b| meta(b).index_meta = Some(vec![1]));
            reject(|_, b| {
                meta(b).source_meta =
                    Some(DataEvolutionIndexSourceMeta::new(2).unwrap().serialize())
            });
            reject(|a, b| {
                meta(a).source_meta = Some(vec![1]);
                meta(b).source_meta = Some(vec![1]);
            });
        }
    }

    #[test]
    fn test_added_global_index_overlap_allows_different_index_type() {
        // Two entries added within the same commit: same field id (0) and
        // overlapping row ranges, but distinct index types (`diskann` vs `btree`).
        // These are distinct global-index identities that must coexist.
        let diskann = test_global_index_file("diskann-0.index", 0, 0, 9);
        let mut btree = test_global_index_file("btree-0.index", 0, 5, 14);
        btree.index_type = "btree".to_string();
        let meta = btree.global_index_meta.as_mut().unwrap();
        meta.source_meta = Some(
            crate::spec::DataEvolutionIndexSourceMeta::new(1)
                .unwrap()
                .serialize(),
        );
        meta.index_meta = Some(crate::btree::BTreeIndexMeta::new(None, None, true).serialize());
        let added = vec![add_index_entry(diskann), add_index_entry(btree)];
        IndexDomain::GlobalRowIds
            .validate_added_global_index_overlap(&added)
            .expect("different index types on the same field must coexist within a commit");
    }

    #[test]
    fn test_added_global_index_overlap_allows_different_extra_field_ids() {
        // Two entries added within the same commit: same index type and field id,
        // overlapping ranges, but different `extra_field_ids` -> distinct
        // identities, must coexist.
        let added = vec![
            add_index_entry(test_global_index_file_with_extra_fields(
                "diskann-0.index",
                0,
                vec![1],
                0,
                9,
            )),
            add_index_entry(test_global_index_file_with_extra_fields(
                "diskann-1.index",
                0,
                vec![2],
                5,
                14,
            )),
        ];
        IndexDomain::GlobalRowIds
            .validate_added_global_index_overlap(&added)
            .expect("same field but different extra_field_ids must coexist within a commit");
    }

    #[test]
    fn test_added_global_index_overlap_rejects_same_identity() {
        // Two entries added within the same commit with identical identity
        // (same type + field + extra) and overlapping ranges must be rejected.
        let added = vec![
            add_index_entry(test_global_index_file("diskann-0.index", 0, 0, 9)),
            add_index_entry(test_global_index_file("diskann-1.index", 0, 5, 14)),
        ];
        let result = IndexDomain::GlobalRowIds.validate_added_global_index_overlap(&added);
        let err_msg = result.expect_err("same-identity overlap must be rejected");
        let err_msg = err_msg.to_string();
        assert!(
            err_msg.contains("overlapping row range"),
            "expected overlap error, got: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_index_delete_removes_previous_index_manifest_entry() {
        let file_io = test_file_io();
        let table_path = "memory:/test_index_delete";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let index_file = test_global_index_file("diskann-0.index", 0, 0, 9);
        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![index_file.clone()];
        commit.commit(vec![first]).await.unwrap();

        let mut second = CommitMessage::new(vec![], 0, vec![]);
        second.deleted_index_files = vec![index_file];
        commit
            .commit_with_identifier(vec![second], 2)
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert!(snapshot.index_manifest().is_none());
    }

    #[tokio::test]
    async fn test_append_data_preserves_previous_global_index() {
        let file_io = test_file_io();
        let table_path = "memory:/test_append_data_preserves_previous_global_index";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![test_global_index_file("diskann-0.index", 0, 0, 9)];
        commit.commit(vec![first]).await.unwrap();

        commit
            .commit(vec![CommitMessage::new(
                vec![],
                0,
                vec![test_data_file("data-0.parquet", 10)],
            )])
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert!(snapshot.index_manifest().is_some());
        let index_manifest = snapshot.index_manifest().expect("index manifest");
        let index_entries =
            IndexManifest::read(&file_io, &format!("{table_path}/manifest/{index_manifest}"))
                .await
                .unwrap();
        assert_eq!(index_entries.len(), 1);
        assert_eq!(index_entries[0].index_file.file_name, "diskann-0.index");
    }

    #[tokio::test]
    async fn test_index_update_policy_uses_file_schema_identity() {
        for mode in ["rename", "drop_readd", "complete_row"] {
            for action in ["THROW_ERROR", "DROP_PARTITION_INDEX", "IGNORE"] {
                for extra_field in [false, true] {
                    let file_io = test_file_io();
                    let path = format!("memory:/index_identity_{mode}_{action}_{extra_field}");
                    setup_dirs(&file_io, &path).await;
                    let old = test_schema();
                    let mut encoded = serde_json::to_value(&old).unwrap();
                    encoded["id"] = serde_json::json!(1);
                    if mode == "rename" {
                        encoded["fields"][0]["name"] = serde_json::json!("renamed_id");
                    } else if mode == "drop_readd" {
                        encoded["fields"][0]["id"] = serde_json::json!(2);
                        encoded["highestFieldId"] = serde_json::json!(2);
                    }
                    let current: TableSchema = serde_json::from_value(encoded).unwrap();
                    let current = current.copy_with_options(HashMap::from([(
                        "global-index.column-update-action".into(),
                        action.into(),
                    )]));
                    let index_id = current.fields()[0].id();
                    let table = Table::new(
                        file_io.clone(),
                        Identifier::new("default", "t"),
                        path.clone(),
                        current,
                        None,
                    );
                    file_io.mkdirs(&format!("{path}/schema/")).await.unwrap();
                    file_io
                        .new_output(&format!("{path}/schema/schema-0"))
                        .unwrap()
                        .write(serde_json::to_vec(&old).unwrap().into())
                        .await
                        .unwrap();
                    let commit = TableCommit::new(table, "test-user".into());
                    let index_file = if extra_field {
                        test_global_index_file_with_extra_fields(
                            "id.index",
                            1,
                            vec![index_id],
                            0,
                            9,
                        )
                    } else {
                        test_global_index_file("id.index", index_id, 0, 9)
                    };
                    let previous = vec![IndexManifestEntry {
                        kind: FileKind::Add,
                        partition: vec![],
                        bucket: 0,
                        index_file,
                        version: 1,
                    }];
                    let mut file = test_data_file("update.parquet", 10);
                    file.first_row_id = Some(0);
                    if mode == "complete_row" {
                        file.schema_id = 1;
                        file.write_cols = None;
                    } else {
                        file.write_cols = Some(vec!["id".into()]);
                    }
                    let entries =
                        commit.messages_to_entries(&[CommitMessage::new(vec![], 0, vec![file])]);
                    let result = commit
                        .global_index_update_entries(&previous, &[&entries[0]], &[])
                        .await;
                    if mode == "drop_readd" || action == "IGNORE" {
                        assert!(result.unwrap().is_empty(), "{mode}/{action}/{extra_field}");
                    } else if action == "THROW_ERROR" {
                        let error = result.unwrap_err().to_string();
                        assert!(error.contains("globally indexed columns"), "{error}");
                        if mode == "rename" {
                            assert!(error.contains("renamed_id"), "{error}");
                        }
                    } else {
                        let deleted = result.unwrap();
                        assert_eq!(deleted.len(), 1, "{mode}/{action}/{extra_field}");
                        assert_eq!(deleted[0].kind, FileKind::Delete);
                        assert_eq!(deleted[0].index_file, previous[0].index_file);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_explicit_index_deletes_only_exempt_the_deleted_indexes() {
        for action in ["THROW_ERROR", "DROP_PARTITION_INDEX", "IGNORE"] {
            for deleted in ["affected", "other", "both"] {
                let file_io = test_file_io();
                let path = format!("memory:/explicit_index_delete_{action}_{deleted}");
                let table = test_table_with_options(
                    &file_io,
                    &path,
                    HashMap::from([("global-index.column-update-action".into(), action.into())]),
                );
                let commit = TableCommit::new(table, "test-user".into());
                let previous: Vec<_> = [("affected.index", 0), ("other.index", 1)]
                    .into_iter()
                    .map(|(name, id)| IndexManifestEntry {
                        kind: FileKind::Add,
                        partition: vec![],
                        bucket: 0,
                        index_file: test_global_index_file(name, id, 0, 9),
                        version: 1,
                    })
                    .collect();
                let deletions: Vec<_> = previous
                    .iter()
                    .filter(|entry| {
                        deleted == "both"
                            || entry.index_file.file_name == format!("{deleted}.index")
                    })
                    .cloned()
                    .map(|mut entry| {
                        entry.kind = FileKind::Delete;
                        entry
                    })
                    .collect();
                let mut update = test_data_file("update.parquet", 10);
                update.first_row_id = Some(0);
                update.write_cols = Some(vec!["id".into()]);
                let entries =
                    commit.messages_to_entries(&[CommitMessage::new(vec![], 0, vec![update])]);
                let result = commit
                    .global_index_update_entries(&previous, &[&entries[0]], &deletions)
                    .await;
                if action == "THROW_ERROR" && deleted == "other" {
                    assert!(
                        result
                            .unwrap_err()
                            .to_string()
                            .contains("globally indexed columns"),
                        "{action}/{deleted}"
                    );
                } else {
                    let automatic = result.unwrap();
                    if action == "DROP_PARTITION_INDEX" && deleted == "other" {
                        assert_eq!(automatic.len(), 1);
                        assert_eq!(automatic[0].kind, FileKind::Delete);
                        assert_eq!(automatic[0].index_file, previous[0].index_file);
                    } else {
                        assert!(automatic.is_empty(), "{action}/{deleted}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_partial_update_indexed_column_rejects_by_default() {
        let file_io = test_file_io();
        let table_path = "memory:/test_partial_update_indexed_column_rejects";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![test_global_index_file("diskann-0.index", 0, 0, 9)];
        commit.commit(vec![first]).await.unwrap();

        let mut data_file = test_data_file("data-update-id.parquet", 10);
        data_file.first_row_id = Some(0);
        data_file.write_cols = Some(vec!["id".to_string()]);
        let result = commit
            .commit(vec![CommitMessage::new(vec![], 0, vec![data_file])])
            .await;

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("globally indexed columns"),
            "expected global index update error, got: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_partial_update_indexed_column_drops_partition_index_when_configured() {
        let file_io = test_file_io();
        let table_path = "memory:/test_partial_update_indexed_column_drops_index";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            test_schema().copy_with_options(HashMap::from([(
                "global-index.column-update-action".to_string(),
                "DROP_PARTITION_INDEX".to_string(),
            )])),
            None,
        );
        let commit = TableCommit::new(table, "test-user".to_string());

        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![test_global_index_file("diskann-0.index", 0, 0, 9)];
        commit.commit(vec![first]).await.unwrap();

        let mut data_file = test_data_file("data-update-id.parquet", 10);
        data_file.first_row_id = Some(0);
        data_file.write_cols = Some(vec!["id".to_string()]);
        commit
            .commit(vec![CommitMessage::new(vec![], 0, vec![data_file])])
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert!(snapshot.index_manifest().is_none());
    }

    #[tokio::test]
    async fn test_partial_update_extra_indexed_column_rejects_by_default() {
        let file_io = test_file_io();
        let table_path = "memory:/test_partial_update_extra_indexed_column_rejects";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![test_global_index_file_with_extra_fields(
            "diskann-id-name.index",
            0,
            vec![1],
            0,
            9,
        )];
        commit.commit(vec![first]).await.unwrap();

        let mut data_file = test_data_file("data-update-name.parquet", 10);
        data_file.first_row_id = Some(0);
        data_file.write_cols = Some(vec!["name".to_string()]);
        let result = commit
            .commit(vec![CommitMessage::new(vec![], 0, vec![data_file])])
            .await;

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Conflicted columns")
                && err_msg.contains("name")
                && err_msg.contains("globally indexed columns"),
            "expected extra-field global index update error, got: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_partial_update_extra_indexed_column_drops_partition_index_when_configured() {
        let file_io = test_file_io();
        let table_path = "memory:/test_partial_update_extra_indexed_column_drops_index";
        setup_dirs(&file_io, table_path).await;

        let table = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([(
                "global-index.column-update-action".to_string(),
                "DROP_PARTITION_INDEX".to_string(),
            )]),
        );
        let commit = TableCommit::new(table, "test-user".to_string());

        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![test_global_index_file_with_extra_fields(
            "diskann-id-name.index",
            0,
            vec![1],
            0,
            9,
        )];
        commit.commit(vec![first]).await.unwrap();

        let mut data_file = test_data_file("data-update-name.parquet", 10);
        data_file.first_row_id = Some(0);
        data_file.write_cols = Some(vec!["name".to_string()]);
        commit
            .commit(vec![CommitMessage::new(vec![], 0, vec![data_file])])
            .await
            .unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        assert_eq!(snapshot.id(), 2);
        assert!(snapshot.index_manifest().is_none());
    }

    #[tokio::test]
    async fn test_partial_update_non_indexed_column_preserves_global_index() {
        let file_io = test_file_io();
        let table_path = "memory:/test_partial_update_non_indexed_column_preserves_index";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut first = CommitMessage::new(vec![], 0, vec![]);
        first.new_index_files = vec![test_global_index_file("diskann-0.index", 0, 0, 9)];
        commit.commit(vec![first]).await.unwrap();

        let mut data_file = test_data_file("data-update-name.parquet", 10);
        data_file.first_row_id = Some(0);
        data_file.write_cols = Some(vec!["name".to_string()]);
        commit
            .commit(vec![CommitMessage::new(vec![], 0, vec![data_file])])
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert!(snapshot.index_manifest().is_some());
    }

    #[tokio::test]
    async fn test_truncate_table() {
        let file_io = test_file_io();
        let table_path = "memory:/test_truncate";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);

        // Append some data first
        commit
            .commit(vec![CommitMessage::new(
                vec![],
                0,
                vec![test_data_file("data-0.parquet", 100)],
            )])
            .await
            .unwrap();

        // Truncate
        commit.truncate_table().await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);
        assert_eq!(snapshot.total_record_count(), Some(0));
        assert_eq!(snapshot.delta_record_count(), Some(-100));
    }

    #[tokio::test]
    async fn test_overwrite_partition() {
        let file_io = test_file_io();
        let table_path = "memory:/test_overwrite_partition";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);

        // Append data for partition "a" and "b"
        commit
            .commit(vec![
                CommitMessage::new(
                    partition_bytes("a"),
                    0,
                    vec![test_data_file("data-a.parquet", 100)],
                ),
                CommitMessage::new(
                    partition_bytes("b"),
                    0,
                    vec![test_data_file("data-b.parquet", 200)],
                ),
            ])
            .await
            .unwrap();

        // Overwrite partition "a" with new data (dynamic partition overwrite)
        commit
            .overwrite(
                vec![CommitMessage::new(
                    partition_bytes("a"),
                    0,
                    vec![test_data_file("data-a2.parquet", 50)],
                )],
                None,
            )
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);
        // 300 - 100 (delete a) + 50 (add a2) = 250
        assert_eq!(snapshot.total_record_count(), Some(250));

        let partition = partition_bytes("a");
        for (old_buckets, new_buckets) in [(-2, 4), (4, 8)] {
            let entries = vec![
                ManifestEntry::new(
                    FileKind::Delete,
                    partition.clone(),
                    if old_buckets == POSTPONE_BUCKET {
                        POSTPONE_BUCKET
                    } else {
                        0
                    },
                    old_buckets,
                    test_data_file("old.parquet", 100),
                    2,
                ),
                ManifestEntry::new(
                    FileKind::Add,
                    partition.clone(),
                    0,
                    new_buckets,
                    test_data_file("new.parquet", 50),
                    2,
                ),
            ];

            let statistics = commit.generate_partition_statistics(&entries).unwrap();
            assert_eq!(statistics.len(), 1);
            assert_eq!(statistics[0].total_buckets, new_buckets);
        }
    }

    #[tokio::test]
    async fn test_overwrite_cache_reuses_when_append_misses_target_partition() {
        let file_io = test_file_io();
        let table_path = "memory:/test_overwrite_cache_reuse";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        commit
            .commit(vec![
                CommitMessage::new(
                    partition_bytes("a"),
                    0,
                    vec![test_data_file("data-a.parquet", 100)],
                ),
                CommitMessage::new(
                    partition_bytes("b"),
                    0,
                    vec![test_data_file("data-b.parquet", 200)],
                ),
            ])
            .await
            .unwrap();

        let new_entries = commit.messages_to_entries(&[CommitMessage::new(
            partition_bytes("a"),
            0,
            vec![test_data_file("data-a2.parquet", 50)],
        )]);
        let mut plan = overwrite_plan(
            Some(partition_filter_for(&commit, vec![partition_bytes("a")])),
            new_entries,
        );

        let snapshot1 = latest_snapshot(&file_io, table_path).await;
        let first = commit
            .provide_overwrite_entries(&mut plan, &snapshot1)
            .await
            .unwrap();
        assert_eq!(overwrite_plan_counts(&plan), (1, 0));
        assert!(first.iter().any(|entry| {
            *entry.kind() == FileKind::Delete && entry.file().file_name == "data-a.parquet"
        }));

        commit
            .commit(vec![CommitMessage::new(
                partition_bytes("z"),
                0,
                vec![test_data_file("data-z.parquet", 10)],
            )])
            .await
            .unwrap();

        let snapshot2 = latest_snapshot(&file_io, table_path).await;
        let second = commit
            .provide_overwrite_entries(&mut plan, &snapshot2)
            .await
            .unwrap();
        assert_eq!(
            overwrite_plan_counts(&plan),
            (1, 1),
            "unrelated APPEND should reuse the cached target-partition scan"
        );
        assert!(second.iter().any(|entry| {
            *entry.kind() == FileKind::Delete && entry.file().file_name == "data-a.parquet"
        }));
        assert!(!second
            .iter()
            .any(|entry| entry.file().file_name == "data-z.parquet"));
    }

    #[tokio::test]
    async fn test_overwrite_cache_rebuilds_when_append_hits_target_partition() {
        let file_io = test_file_io();
        let table_path = "memory:/test_overwrite_cache_rebuild_target_append";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        commit
            .commit(vec![CommitMessage::new(
                partition_bytes("a"),
                0,
                vec![test_data_file("data-a.parquet", 100)],
            )])
            .await
            .unwrap();

        let new_entries = commit.messages_to_entries(&[CommitMessage::new(
            partition_bytes("a"),
            0,
            vec![test_data_file("data-a2.parquet", 50)],
        )]);
        let mut plan = overwrite_plan(
            Some(partition_filter_for(&commit, vec![partition_bytes("a")])),
            new_entries,
        );

        let snapshot1 = latest_snapshot(&file_io, table_path).await;
        commit
            .provide_overwrite_entries(&mut plan, &snapshot1)
            .await
            .unwrap();

        commit
            .commit(vec![CommitMessage::new(
                partition_bytes("a"),
                0,
                vec![test_data_file("data-a3.parquet", 10)],
            )])
            .await
            .unwrap();

        let snapshot2 = latest_snapshot(&file_io, table_path).await;
        let second = commit
            .provide_overwrite_entries(&mut plan, &snapshot2)
            .await
            .unwrap();
        assert_eq!(
            overwrite_plan_counts(&plan),
            (2, 1),
            "target-partition APPEND must force a full scan rebuild"
        );
        let deleted = second
            .iter()
            .filter(|entry| *entry.kind() == FileKind::Delete)
            .map(|entry| entry.file().file_name.as_str())
            .collect::<HashSet<_>>();
        assert!(deleted.contains("data-a.parquet"));
        assert!(
            deleted.contains("data-a3.parquet"),
            "rebuilt overwrite scan must delete the concurrent target append too"
        );
    }

    #[tokio::test]
    async fn test_overwrite_cache_rebuilds_on_non_append_snapshot() {
        let file_io = test_file_io();
        let table_path = "memory:/test_overwrite_cache_rebuild_non_append";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        commit
            .commit(vec![CommitMessage::new(
                partition_bytes("a"),
                0,
                vec![test_data_file("data-a.parquet", 100)],
            )])
            .await
            .unwrap();

        let new_entries = commit.messages_to_entries(&[CommitMessage::new(
            partition_bytes("a"),
            0,
            vec![test_data_file("data-a2.parquet", 50)],
        )]);
        let mut plan = overwrite_plan(
            Some(partition_filter_for(&commit, vec![partition_bytes("a")])),
            new_entries,
        );

        let snapshot1 = latest_snapshot(&file_io, table_path).await;
        commit
            .provide_overwrite_entries(&mut plan, &snapshot1)
            .await
            .unwrap();

        commit
            .overwrite(
                vec![CommitMessage::new(
                    partition_bytes("z"),
                    0,
                    vec![test_data_file("data-z.parquet", 10)],
                )],
                None,
            )
            .await
            .unwrap();

        let snapshot2 = latest_snapshot(&file_io, table_path).await;
        commit
            .provide_overwrite_entries(&mut plan, &snapshot2)
            .await
            .unwrap();
        assert_eq!(
            overwrite_plan_counts(&plan),
            (2, 1),
            "non-APPEND snapshots between retries cannot reuse overwrite cache"
        );
    }

    #[tokio::test]
    async fn test_whole_table_overwrite_never_uses_delta_probe_cache() {
        let file_io = test_file_io();
        let table_path = "memory:/test_whole_table_overwrite_cache";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        commit
            .commit(vec![
                CommitMessage::new(
                    partition_bytes("a"),
                    0,
                    vec![test_data_file("data-a.parquet", 100)],
                ),
                CommitMessage::new(
                    partition_bytes("b"),
                    0,
                    vec![test_data_file("data-b.parquet", 200)],
                ),
            ])
            .await
            .unwrap();

        let new_entries = commit.messages_to_entries(&[CommitMessage::new(
            partition_bytes("a"),
            0,
            vec![test_data_file("data-a2.parquet", 50)],
        )]);
        let mut plan = overwrite_plan(None, new_entries);

        let snapshot1 = latest_snapshot(&file_io, table_path).await;
        commit
            .provide_overwrite_entries(&mut plan, &snapshot1)
            .await
            .unwrap();

        commit
            .commit(vec![CommitMessage::new(
                partition_bytes("z"),
                0,
                vec![test_data_file("data-z.parquet", 10)],
            )])
            .await
            .unwrap();

        let snapshot2 = latest_snapshot(&file_io, table_path).await;
        let second = commit
            .provide_overwrite_entries(&mut plan, &snapshot2)
            .await
            .unwrap();
        assert_eq!(
            overwrite_plan_counts(&plan),
            (2, 0),
            "whole-table overwrite has no target predicate, so it must full-scan each retry"
        );
        assert!(second.iter().any(|entry| {
            *entry.kind() == FileKind::Delete && entry.file().file_name == "data-z.parquet"
        }));
    }

    #[tokio::test]
    async fn test_dynamic_overwrite_ignores_changelog_only_message() {
        let file_io = test_file_io();
        let table_path = "memory:/test_dynamic_overwrite_changelog_only";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        commit
            .commit(vec![CommitMessage::new(
                partition_bytes("a"),
                0,
                vec![test_data_file("data-a.parquet", 100)],
            )])
            .await
            .unwrap();

        let mut message = CommitMessage::new(partition_bytes("a"), 0, vec![]);
        message.new_changelog_files = vec![test_data_file("changelog-a.parquet", 1)];

        commit.overwrite(vec![message], None).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io, table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
        assert_eq!(snapshot.commit_kind(), &CommitKind::APPEND);
        assert_eq!(snapshot.total_record_count(), Some(100));
        assert_eq!(snapshot.changelog_manifest_list(), None);
    }

    #[tokio::test]
    async fn test_drop_partitions() {
        let file_io = test_file_io();
        let table_path = "memory:/test_drop_partitions";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);

        // Append data for partitions "a", "b", "c"
        commit
            .commit(vec![
                CommitMessage::new(
                    partition_bytes("a"),
                    0,
                    vec![test_data_file("data-a.parquet", 100)],
                ),
                CommitMessage::new(
                    partition_bytes("b"),
                    0,
                    vec![test_data_file("data-b.parquet", 200)],
                ),
                CommitMessage::new(
                    partition_bytes("c"),
                    0,
                    vec![test_data_file("data-c.parquet", 300)],
                ),
            ])
            .await
            .unwrap();

        // Drop partitions "a" and "c"
        let partitions = vec![
            HashMap::from([("pt".to_string(), Some(Datum::String("a".to_string())))]),
            HashMap::from([("pt".to_string(), Some(Datum::String("c".to_string())))]),
        ];
        commit.truncate_partitions(partitions).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);
        // 600 - 100 (a) - 300 (c) = 200
        assert_eq!(snapshot.total_record_count(), Some(200));
    }

    #[tokio::test]
    async fn test_drop_partitions_empty_list_rejected() {
        let file_io = test_file_io();
        let table_path = "memory:/test_drop_partitions_empty";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        let result = commit.drop_partitions(vec![]).await;
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Partitions list cannot be empty"));
    }

    #[tokio::test]
    async fn test_truncate_missing_partition_records_java_overwrite_snapshot() {
        let file_io = test_file_io();
        let table_path = "memory:/test_truncate_missing_partition";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        commit
            .commit(vec![CommitMessage::new(
                partition_bytes("a"),
                0,
                vec![test_data_file("data-a.parquet", 100)],
            )])
            .await
            .unwrap();

        commit
            .truncate_partitions(vec![HashMap::from([(
                "pt".to_string(),
                Some(Datum::String("missing".to_string())),
            )])])
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);
        assert_eq!(snapshot.delta_record_count(), Some(0));
        assert_eq!(snapshot.total_record_count(), Some(100));
    }

    fn null_partition_bytes() -> Vec<u8> {
        let mut builder = BinaryRowBuilder::new(1);
        builder.set_null_at(0);
        builder.build_serialized()
    }

    fn test_row_tracking_schema() -> TableSchema {
        use crate::spec::{DataType, IntType, Schema, VarCharType};
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_data_evolution_schema() -> TableSchema {
        use crate::spec::{DataType, IntType, Schema, VarCharType};
        let schema = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", "true")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_row_tracking_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            test_row_tracking_schema(),
            None,
        )
    }

    fn test_data_evolution_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            test_data_evolution_schema(),
            None,
        )
    }

    fn setup_row_tracking_commit(file_io: &FileIO, table_path: &str) -> TableCommit {
        let table = test_row_tracking_table(file_io, table_path);
        TableCommit::new(table, "test-user".to_string())
    }

    fn setup_data_evolution_commit(file_io: &FileIO, table_path: &str) -> TableCommit {
        let table = test_data_evolution_table(file_io, table_path);
        TableCommit::new(table, "test-user".to_string())
    }

    #[tokio::test]
    async fn test_row_tracking_rejects_missing_file_source() {
        let file_io = test_file_io();
        let table_path = "memory:/test_row_tracking_missing_file_source";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_row_tracking_commit(&file_io, table_path);
        let file = test_data_file("data-0.parquet", 10);

        let result = commit
            .commit(vec![CommitMessage::new(vec![], 0, vec![file])])
            .await;

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("file_source must be present"),
            "expected file_source error, got: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_row_tracking_assigns_vector_store_files_from_current_data_start() {
        let file_io = test_file_io();
        let table_path = "memory:/test_row_tracking_vector_store";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_row_tracking_commit(&file_io, table_path);
        let mut data_file = test_data_file("data-0.parquet", 10);
        data_file.file_source = Some(0);
        let mut vector_file = test_data_file("data-0.vector.vortex", 10);
        vector_file.file_source = Some(0);
        vector_file.write_cols = Some(vec!["name".to_string()]);

        commit
            .commit(vec![CommitMessage::new(
                vec![],
                0,
                vec![data_file, vector_file],
            )])
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.next_row_id(), Some(10));

        let delta_metas = ManifestList::read(
            &file_io,
            &format!("{table_path}/manifest/{}", snapshot.delta_manifest_list()),
        )
        .await
        .unwrap();
        assert_eq!(delta_metas[0].min_row_id(), Some(0));
        assert_eq!(delta_metas[0].max_row_id(), Some(9));
        let entries = Manifest::read(
            &file_io,
            &format!("{table_path}/manifest/{}", delta_metas[0].file_name()),
        )
        .await
        .unwrap();
        let data = entries
            .iter()
            .find(|entry| entry.file().file_name == "data-0.parquet")
            .unwrap();
        let vector = entries
            .iter()
            .find(|entry| entry.file().file_name == "data-0.vector.vortex")
            .unwrap();
        assert_eq!(data.file().first_row_id, Some(0));
        assert_eq!(vector.file().first_row_id, Some(0));
    }

    #[tokio::test]
    async fn test_row_id_conflict_rejects_stale_partial_file() {
        // Simulate: initial commit creates a file with row IDs 0-99,
        // then a "partial-column" commit references row IDs 0-49 (wrong range)
        // which should be rejected.
        let file_io = test_file_io();
        let table_path = "memory:/test_row_id_conflict";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_row_tracking_commit(&file_io, table_path);

        // Step 1: Commit an initial file (row_count=100, first_row_id will be assigned as 0)
        let mut initial_file = test_data_file("data-0.parquet", 100);
        initial_file.file_source = Some(0); // APPEND
        commit
            .commit(vec![CommitMessage::new(
                vec![0, 0, 0, 0],
                0,
                vec![initial_file],
            )])
            .await
            .unwrap();

        // Verify snapshot has next_row_id = 100
        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.next_row_id(), Some(100));

        // Step 2: Try to commit a partial-column file referencing row IDs 0-49
        // (wrong row_count — original file has 100 rows, not 50)
        let mut partial_file = test_data_file("partial-0.parquet", 50);
        partial_file.first_row_id = Some(0);
        partial_file.file_source = Some(0);
        partial_file.write_cols = Some(vec!["name".to_string()]);

        let result = commit
            .commit(vec![CommitMessage::new(
                vec![0, 0, 0, 0],
                0,
                vec![partial_file],
            )])
            .await;

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Row ID conflict"),
            "Expected 'Row ID conflict' error, got: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_row_id_conflict_accepts_matching_partial_file() {
        // Partial-column file with matching (first_row_id, row_count) should succeed.
        let file_io = test_file_io();
        let table_path = "memory:/test_row_id_match";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_row_tracking_commit(&file_io, table_path);

        // Step 1: Commit initial file (100 rows, will get first_row_id=0)
        let mut initial_file = test_data_file("data-0.parquet", 100);
        initial_file.file_source = Some(0);
        commit
            .commit(vec![CommitMessage::new(
                vec![0, 0, 0, 0],
                0,
                vec![initial_file],
            )])
            .await
            .unwrap();

        // Step 2: Commit a partial-column file with matching range (0, 100)
        let mut partial_file = test_data_file("partial-0.parquet", 100);
        partial_file.first_row_id = Some(0);
        partial_file.file_source = Some(0);
        partial_file.write_cols = Some(vec!["name".to_string()]);

        commit
            .commit(vec![CommitMessage::new(
                vec![0, 0, 0, 0],
                0,
                vec![partial_file],
            )])
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
    }

    #[tokio::test]
    async fn test_check_from_snapshot_rejects_concurrent_same_column_update() {
        let file_io = test_file_io();
        let table_path = "memory:/test_check_from_snapshot_same_column";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_data_evolution_commit(&file_io, table_path);
        let partition = EMPTY_SERIALIZED_ROW.clone();
        let mut initial_file = test_data_file("data-0.parquet", 100);
        initial_file.file_source = Some(0);
        commit
            .commit(vec![CommitMessage::new(
                partition.clone(),
                0,
                vec![initial_file],
            )])
            .await
            .unwrap();
        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        let entries = active_entries(&file_io, table_path, &snapshot).await;
        assert_eq!(entries[0].file().first_row_id, Some(0));

        let mut first_partial = test_data_file("partial-name-a.parquet", 100);
        first_partial.first_row_id = Some(0);
        first_partial.file_source = Some(0);
        first_partial.write_cols = Some(vec!["name".to_string()]);
        let mut first_message = CommitMessage::new(partition.clone(), 0, vec![first_partial]);
        first_message.check_from_snapshot = Some(1);
        commit.commit(vec![first_message]).await.unwrap();

        let mut second_partial = test_data_file("partial-name-b.parquet", 100);
        second_partial.first_row_id = Some(0);
        second_partial.file_source = Some(0);
        second_partial.write_cols = Some(vec!["name".to_string()]);
        let mut second_message = CommitMessage::new(partition.clone(), 0, vec![second_partial]);
        second_message.check_from_snapshot = Some(1);
        // Even a plain append must agree with the update if it supplies a baseline.
        let mut fresh_message =
            CommitMessage::new(partition, 0, vec![test_data_file("fresh.parquet", 1)]);
        fresh_message.check_from_snapshot = Some(2);
        fresh_message.new_files[0].file_source = Some(0);
        let error = commit
            .commit(vec![fresh_message.clone(), second_message.clone()])
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("different row-id check snapshots"),
            "{error}"
        );
        // An untagged append must not hide the stale same-column update.
        fresh_message.check_from_snapshot = None;
        let result = commit.commit(vec![fresh_message, second_message]).await;

        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("multiple 'MERGE INTO' operations have encountered conflicts"),
            "expected row-id/column conflict, got: {err_msg}"
        );
        assert_eq!(latest_snapshot(&file_io, table_path).await.unwrap().id(), 2);
    }

    #[tokio::test]
    async fn test_check_from_snapshot_allows_concurrent_different_column_update() {
        let file_io = test_file_io();
        let table_path = "memory:/test_check_from_snapshot_different_column";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_data_evolution_commit(&file_io, table_path);
        let partition = EMPTY_SERIALIZED_ROW.clone();
        let mut initial_file = test_data_file("data-0.parquet", 100);
        initial_file.file_source = Some(0);
        commit
            .commit(vec![CommitMessage::new(
                partition.clone(),
                0,
                vec![initial_file],
            )])
            .await
            .unwrap();
        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        let entries = active_entries(&file_io, table_path, &snapshot).await;
        assert_eq!(entries[0].file().first_row_id, Some(0));

        let mut name_partial = test_data_file("partial-name.parquet", 100);
        name_partial.first_row_id = Some(0);
        name_partial.file_source = Some(0);
        name_partial.write_cols = Some(vec!["name".to_string()]);
        let mut name_message = CommitMessage::new(partition.clone(), 0, vec![name_partial]);
        name_message.check_from_snapshot = Some(1);
        commit.commit(vec![name_message]).await.unwrap();

        let mut id_partial = test_data_file("partial-id.parquet", 100);
        id_partial.first_row_id = Some(0);
        id_partial.file_source = Some(0);
        id_partial.write_cols = Some(vec!["id".to_string()]);
        let mut id_message = CommitMessage::new(partition.clone(), 0, vec![id_partial]);
        id_message.check_from_snapshot = Some(1);
        let mut fresh_message =
            CommitMessage::new(partition, 0, vec![test_data_file("fresh.parquet", 1)]);
        fresh_message.check_from_snapshot = Some(1);
        fresh_message.new_files[0].file_source = Some(0);

        commit
            .commit(vec![id_message, fresh_message])
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 3);
        // Snapshot counts include the two partial-column files.
        assert_eq!(snapshot.total_record_count(), Some(301));
    }

    #[tokio::test]
    async fn test_row_tracking_reserves_preassigned_ids_without_data_evolution() {
        // Java also reserves copied files on tables without Data Evolution.
        let io = test_file_io();
        let path = "memory:/row-tracking-copied-files";
        setup_dirs(&io, path).await;
        let commit = setup_row_tracking_commit(&io, path);
        for (first, write_cols) in [(0, None), (5, Some(vec!["name".to_string()]))] {
            let mut auto = test_data_file(&format!("auto-{first}.parquet"), 1);
            auto.file_source = Some(0);
            let mut copied = test_data_file(&format!("copied-{first}.parquet"), 2);
            copied.file_source = Some(0);
            copied.first_row_id = Some(first);
            copied.write_cols = write_cols;
            commit
                .commit(vec![CommitMessage::new(
                    EMPTY_SERIALIZED_ROW.clone(),
                    0,
                    vec![auto, copied],
                )])
                .await
                .unwrap();

            let snapshot = latest_snapshot(&io, path).await.unwrap();
            assert_eq!(snapshot.next_row_id(), Some(first + 3));
            let entries = commit.read_delta_entries(None, &snapshot).await.unwrap();
            assert_eq!(entries[0].file().first_row_id, Some(first + 2));
            assert_eq!(entries[1].file().first_row_id, Some(first));
        }
    }

    #[tokio::test]
    async fn test_overwrite_null_partition() {
        let file_io = test_file_io();
        let table_path = "memory:/test_overwrite_null_partition";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);

        // Append data for partition "a", "b", and NULL
        commit
            .commit(vec![
                CommitMessage::new(
                    partition_bytes("a"),
                    0,
                    vec![test_data_file("data-a.parquet", 100)],
                ),
                CommitMessage::new(
                    partition_bytes("b"),
                    0,
                    vec![test_data_file("data-b.parquet", 200)],
                ),
                CommitMessage::new(
                    null_partition_bytes(),
                    0,
                    vec![test_data_file("data-null.parquet", 300)],
                ),
            ])
            .await
            .unwrap();

        // Overwrite NULL partition only — should NOT affect "a" or "b"
        commit
            .overwrite(
                vec![CommitMessage::new(
                    null_partition_bytes(),
                    0,
                    vec![test_data_file("data-null2.parquet", 50)],
                )],
                None,
            )
            .await
            .unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);
        // 600 - 300 (delete null) + 50 (add null2) = 350
        assert_eq!(snapshot.total_record_count(), Some(350));
    }

    #[tokio::test]
    async fn test_static_overwrite_default_partition_name_treated_as_null() {
        let file_io = test_file_io();
        let table_path = "memory:/test_static_overwrite_default_partition";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        commit
            .commit(vec![
                CommitMessage::new(
                    partition_bytes("a"),
                    0,
                    vec![test_data_file("data-a.parquet", 100)],
                ),
                CommitMessage::new(
                    null_partition_bytes(),
                    0,
                    vec![test_data_file("data-null.parquet", 300)],
                ),
            ])
            .await
            .unwrap();

        commit
            .overwrite(
                vec![CommitMessage::new(
                    null_partition_bytes(),
                    0,
                    vec![test_data_file("data-null2.parquet", 50)],
                )],
                Some(HashMap::from([(
                    "pt".to_string(),
                    Some(Datum::String("__DEFAULT_PARTITION__".to_string())),
                )])),
            )
            .await
            .unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.total_record_count(), Some(150));
        let active_file_names = active_entries(&file_io, table_path, &snapshot)
            .await
            .into_iter()
            .map(|entry| entry.file().file_name.clone())
            .collect::<HashSet<_>>();
        assert_eq!(
            active_file_names,
            HashSet::from([
                "data-a.parquet".to_string(),
                "data-null2.parquet".to_string()
            ])
        );
    }

    #[tokio::test]
    async fn test_static_overwrite_rejects_mismatched_message_partition() {
        let file_io = test_file_io();
        let table_path = "memory:/test_static_overwrite_mismatch";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_partitioned_commit(&file_io, table_path);
        let result = commit
            .overwrite(
                vec![CommitMessage::new(
                    partition_bytes("b"),
                    0,
                    vec![test_data_file("data-b.parquet", 100)],
                )],
                Some(HashMap::from([(
                    "pt".to_string(),
                    Some(Datum::String("a".to_string())),
                )])),
            )
            .await;

        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("does not belong to this partition"));
    }

    #[tokio::test]
    async fn test_overwrite_ignores_changelog_files() {
        let file_io = test_file_io();
        let table_path = "memory:/test_overwrite_changelog_files";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut message = CommitMessage::new(vec![], 0, vec![test_data_file("data.parquet", 1)]);
        message.new_changelog_files = vec![test_data_file("changelog.parquet", 1)];

        commit.overwrite(vec![message], None).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io, table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);
        assert_eq!(snapshot.total_record_count(), Some(1));
        assert_eq!(snapshot.changelog_record_count(), None);
        assert_eq!(snapshot.changelog_manifest_list(), None);
    }

    #[tokio::test]
    async fn test_commit_records_encoded_manifest_list_sizes() {
        let file_io = test_file_io();
        let table_path = "memory:/test_changelog_manifest_list_size";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let mut message = CommitMessage::new(vec![], 0, vec![test_data_file("data.parquet", 10)]);
        message.new_changelog_files = vec![test_data_file("changelog.parquet", 3)];
        commit.commit(vec![message]).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.changelog_record_count(), Some(3));
        assert!(snapshot.changelog_manifest_list().is_some());
        for (list, size) in [
            (
                snapshot.base_manifest_list(),
                snapshot.base_manifest_list_size(),
            ),
            (
                snapshot.delta_manifest_list(),
                snapshot.delta_manifest_list_size(),
            ),
            (
                snapshot.changelog_manifest_list().unwrap(),
                snapshot.changelog_manifest_list_size(),
            ),
        ] {
            let length = file_io
                .get_status(&snap_manager.manifest_path(list))
                .await
                .unwrap()
                .size;
            assert!(length > 0);
            assert_eq!(size, Some(length as i64));
        }

        let manifest_dir = format!("{table_path}/manifest");
        let changelog_manifest_list = snapshot.changelog_manifest_list().unwrap();
        let changelog_metas = ManifestList::read(
            &file_io,
            &format!("{manifest_dir}/{changelog_manifest_list}"),
        )
        .await
        .unwrap();
        assert_eq!(changelog_metas.len(), 1);

        let manifest_bytes = file_io
            .new_input(&format!(
                "{manifest_dir}/{}",
                changelog_metas[0].file_name()
            ))
            .unwrap()
            .read()
            .await
            .unwrap();
        let values = apache_avro::Reader::new(manifest_bytes.as_ref())
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(values.len(), 1);

        let value = match &values[0] {
            Value::Union(_, value) => value.as_ref(),
            value => value,
        };
        let Value::Record(fields) = value else {
            panic!("manifest entry must be an Avro record");
        };
        let version = fields
            .iter()
            .find(|(name, _)| name == "_VERSION")
            .map(|(_, value)| value)
            .expect("manifest entry format identifier");
        assert_eq!(version, &Value::Int(2));
    }

    #[tokio::test]
    async fn test_abort_deletes_new_data_and_changelog_files() {
        let file_io = test_file_io();
        let table_path = "memory:/test_abort_cleanup";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let bucket_dir = format!("{table_path}/bucket-0");
        file_io.mkdirs(&format!("{bucket_dir}/")).await.unwrap();

        let mut data_file = test_data_file("data.parquet", 10);
        data_file.extra_files = vec!["data.parquet.index".to_string()];
        let changelog_file = test_data_file("changelog.parquet", 3);
        for name in ["data.parquet", "data.parquet.index", "changelog.parquet"] {
            file_io
                .new_output(&format!("{bucket_dir}/{name}"))
                .unwrap()
                .write(bytes::Bytes::from_static(b"x"))
                .await
                .unwrap();
        }

        let mut message = CommitMessage::new(vec![], 0, vec![data_file]);
        message.new_changelog_files = vec![changelog_file];
        commit.abort(&[message]).await.unwrap();

        assert!(!file_io
            .exists(&format!("{bucket_dir}/data.parquet"))
            .await
            .unwrap());
        assert!(!file_io
            .exists(&format!("{bucket_dir}/data.parquet.index"))
            .await
            .unwrap());
        assert!(!file_io
            .exists(&format!("{bucket_dir}/changelog.parquet"))
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn test_abort_deletes_new_index_files() {
        let file_io = test_file_io();
        let table_path = "memory:/test_abort_index_cleanup";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);
        let index_dir = format!("{table_path}/index");
        let index_path = format!("{index_dir}/bucket-index");
        file_io.mkdirs(&format!("{index_dir}/")).await.unwrap();
        file_io
            .new_output(&index_path)
            .unwrap()
            .write(bytes::Bytes::from_static(b"index"))
            .await
            .unwrap();

        let mut message = CommitMessage::new(vec![], 0, vec![]);
        message.new_index_files = vec![IndexFileMeta {
            index_type: "HASH".to_string(),
            file_name: "bucket-index".to_string(),
            file_size: 5,
            row_count: 1,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: None,
        }];
        commit.abort(&[message]).await.unwrap();

        assert!(
            !file_io.exists(&index_path).await.unwrap(),
            "abort must remove newly written index files"
        );
    }

    #[tokio::test]
    async fn test_a_refused_retry_keeps_the_files_its_identifier_committed() {
        let file_io = test_file_io();
        let table_path = "memory:/test_refused_retry_keeps_committed_files";
        setup_dirs(&file_io, table_path).await;
        let index_path = format!("{table_path}/index/bucket-index");
        file_io
            .mkdirs(&format!("{table_path}/index/"))
            .await
            .unwrap();
        file_io
            .new_output(&index_path)
            .unwrap()
            .write(bytes::Bytes::from_static(b"index"))
            .await
            .unwrap();
        let mut message = CommitMessage::new(vec![], 0, vec![]);
        message.new_index_files = vec![IndexFileMeta {
            index_type: "HASH".to_string(),
            file_name: "bucket-index".to_string(),
            file_size: 5,
            row_count: 1,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: None,
        }];
        setup_commit(&file_io, table_path)
            .commit_with_identifier(vec![message.clone()], 7)
            .await
            .unwrap();

        // The option arrives between the commit and its retry.
        let guarded = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([("query-auth.enabled".to_string(), "true".to_string())]),
        );
        let retry = TableCommit::new(guarded, "test-user".to_string());
        assert!(retry
            .filter_and_commit_with_identifier(vec![message], 7)
            .await
            .is_err());
        assert!(
            file_io.exists(&index_path).await.unwrap(),
            "a refused retry must not delete files the first commit's snapshot references"
        );
    }

    #[tokio::test]
    async fn test_abort_deletes_index_files_from_the_data_file_directory() {
        // With `index-file-in-data-file-dir`, a new index file is written beside the
        // bucket's data files, so abort must delete it there. Deleting is best-effort
        // (`let _ =`), so a wrong path leaks the file silently.
        let file_io = test_file_io();
        let table_path = "memory:/test_abort_index_in_bucket_dir";
        setup_dirs(&file_io, table_path).await;

        let table = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([(
                "index-file-in-data-file-dir".to_string(),
                "true".to_string(),
            )]),
        );
        let commit = TableCommit::new(table, "test-user".to_string());

        let bucket_dir = format!("{table_path}/bucket-0");
        let index_path = format!("{bucket_dir}/index-in-bucket");
        file_io.mkdirs(&format!("{bucket_dir}/")).await.unwrap();
        file_io
            .new_output(&index_path)
            .unwrap()
            .write(bytes::Bytes::from_static(b"index"))
            .await
            .unwrap();

        // A same-named file in the other layout belongs to someone else. Abort
        // resolves one path, so this one must survive.
        let index_dir = format!("{table_path}/index");
        let sentinel = format!("{index_dir}/index-in-bucket");
        file_io.mkdirs(&format!("{index_dir}/")).await.unwrap();
        file_io
            .new_output(&sentinel)
            .unwrap()
            .write(bytes::Bytes::from_static(b"other"))
            .await
            .unwrap();

        let mut message = CommitMessage::new(vec![], 0, vec![]);
        message.new_index_files = vec![IndexFileMeta {
            index_type: "HASH".to_string(),
            file_name: "index-in-bucket".to_string(),
            file_size: 5,
            row_count: 1,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: None,
        }];
        commit.abort(&[message]).await.unwrap();

        assert!(
            !file_io.exists(&index_path).await.unwrap(),
            "abort must remove an index file written into the bucket data-file directory"
        );
        assert!(
            file_io.exists(&sentinel).await.unwrap(),
            "abort must not touch a same-named file in the table index directory"
        );
    }

    #[tokio::test]
    async fn test_abort_deletes_a_global_index_file_when_index_files_live_in_the_bucket_dir() {
        // A data-evolution index build writes a global index file under
        // `<table>/index` even when `index-file-in-data-file-dir` is set, so
        // resolving it as bucket-local leaves it behind — deleting is best-effort
        // (`let _ =`), so the wrong path fails silently.
        let file_io = test_file_io();
        let table_path = "memory:/test_abort_global_index_with_bucket_dir_option";
        setup_dirs(&file_io, table_path).await;

        let table = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([(
                "index-file-in-data-file-dir".to_string(),
                "true".to_string(),
            )]),
        );
        let commit = TableCommit::new(table, "test-user".to_string());

        let index_dir = format!("{table_path}/index");
        let index_path = format!("{index_dir}/index-global-0");
        file_io.mkdirs(&format!("{index_dir}/")).await.unwrap();
        file_io
            .new_output(&index_path)
            .unwrap()
            .write(bytes::Bytes::from_static(b"index"))
            .await
            .unwrap();

        // A same-named file in the other layout belongs to someone else. Abort
        // resolves one path, so this one must survive.
        let bucket_dir = format!("{table_path}/bucket-0");
        let sentinel = format!("{bucket_dir}/index-global-0");
        file_io.mkdirs(&format!("{bucket_dir}/")).await.unwrap();
        file_io
            .new_output(&sentinel)
            .unwrap()
            .write(bytes::Bytes::from_static(b"other"))
            .await
            .unwrap();

        let mut message = CommitMessage::new(vec![], 0, vec![]);
        message.new_index_files = vec![test_global_index_file("index-global-0", 0, 0, 4)];
        commit.abort(&[message]).await.unwrap();

        assert!(
            !file_io.exists(&index_path).await.unwrap(),
            "abort must remove a global index file from the table index directory"
        );
        assert!(
            file_io.exists(&sentinel).await.unwrap(),
            "abort must not touch a same-named file in the bucket data-file directory"
        );
    }

    #[tokio::test]
    async fn test_abort_deletes_index_files_at_their_external_path() {
        let file_io = test_file_io();
        let table_path = "memory:/test_abort_index_external";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);

        let external_dir = "memory:/elsewhere/index";
        let external_path = format!("{external_dir}/index-external");
        file_io.mkdirs(&format!("{external_dir}/")).await.unwrap();
        file_io
            .new_output(&external_path)
            .unwrap()
            .write(bytes::Bytes::from_static(b"index"))
            .await
            .unwrap();

        let mut message = CommitMessage::new(vec![], 0, vec![]);
        message.new_index_files = vec![IndexFileMeta {
            index_type: "HASH".to_string(),
            file_name: "index-external".to_string(),
            file_size: 5,
            row_count: 1,
            deletion_vectors_ranges: None,
            external_path: Some(external_path.clone()),
            global_index_meta: None,
        }];
        commit.abort(&[message]).await.unwrap();

        assert!(
            !file_io.exists(&external_path).await.unwrap(),
            "abort must remove an index file recorded at an external path"
        );
    }

    #[tokio::test]
    async fn test_delete_conflict_rejects_missing_file() {
        let file_io = test_file_io();
        let table_path = "memory:/test_delete_conflict_missing";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);

        commit
            .commit(vec![CommitMessage::new(
                vec![],
                0,
                vec![test_data_file("data-0.parquet", 100)],
            )])
            .await
            .unwrap();

        let mut msg = CommitMessage::new(
            vec![0, 0, 0, 0],
            0,
            vec![test_data_file("data-new.parquet", 80)],
        );
        msg.deleted_files = vec![test_data_file("nonexistent.parquet", 100)];

        let result = commit.commit(vec![msg]).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Delete conflict"),
            "Expected 'Delete conflict' error, got: {err_msg}"
        );
    }

    #[tokio::test]
    async fn test_repeated_file_delete_reports_partition_and_bucket() {
        let file_io = test_file_io();
        let table_path = "memory:/test_delete_conflict_partition";
        setup_dirs(&file_io, table_path).await;
        let commit = setup_partitioned_commit(&file_io, table_path);
        let partition = partition_bytes("2026-11-09");
        let file = test_data_file("data-0.parquet", 1);
        commit
            .commit(vec![CommitMessage::new(
                partition.clone(),
                0,
                vec![file.clone()],
            )])
            .await
            .unwrap();

        let mut deletion = CommitMessage::new(partition, 0, vec![]);
        deletion.deleted_files = vec![file];
        let first = TableCommit::new(commit.table.clone(), "delete-a".into());
        let second = TableCommit::new(commit.table.clone(), "delete-b".into());
        first.commit(vec![deletion.clone()]).await.unwrap();
        let error = second.commit(vec![deletion]).await.unwrap_err();
        assert!(matches!(&error, crate::Error::DataInvalid { .. }));
        assert!(
            error.to_string().contains(
                "Delete conflict: file 'data-0.parquet' (partition=pt=2026-11-09, bucket=0)"
            ),
            "{error}"
        );
    }

    mod file_deletion_conflict_diagnostics {
        use super::*;
        use crate::spec::{DateType, IntType, Schema, VarCharType};

        fn missing_file_conflict(
            fields: &[(&str, &DataType, Option<Datum>)],
            legacy: bool,
        ) -> crate::Error {
            let mut schema = Schema::builder()
                .partition_keys(fields.iter().map(|(name, _, _)| *name))
                .option("partition.default-name", "MISSING")
                .option("partition.legacy-name", legacy.to_string());
            for (name, data_type, _) in fields {
                schema = schema.column(*name, (*data_type).clone());
            }
            let datums = fields
                .iter()
                .map(|(_, data_type, value)| (value.as_ref(), *data_type))
                .collect::<Vec<_>>();
            let partition = BinaryRow::from_datums(&datums).to_serialized_bytes();
            let table = Table::new(
                test_file_io(),
                Identifier::new("default", "test"),
                "memory:/test_delete_conflict_diagnostics".into(),
                TableSchema::new(0, &schema.build().unwrap()),
                None,
            );
            let entry = ManifestEntry::new(
                FileKind::Delete,
                partition,
                3,
                1,
                test_data_file("missing.parquet", 1),
                2,
            );
            TableCommit::new(table, "test-user".into())
                .check_delete_entries_against_base(&[], &[entry])
                .unwrap_err()
        }

        #[test]
        fn test_missing_file_reports_partition_and_bucket() {
            let string_type = DataType::VarChar(VarCharType::string_type());
            let int_type = DataType::Int(IntType::new());
            let date_type = DataType::Date(DateType::new());
            let dt = ("dt", &string_type, Some(Datum::String("2026-10-26".into())));
            // Match Python TestFileDeletionConflictDiagnostics's eight cases.
            for (case, fields, legacy, expected) in [
                ("string", vec![dt.clone()], false, "dt=2026-10-26"),
                (
                    "multiple",
                    vec![dt, ("hr", &int_type, Some(Datum::Int(12)))],
                    false,
                    "dt=2026-10-26/hr=12",
                ),
                (
                    "escaped",
                    vec![
                        ("a/b", &string_type, Some(Datum::String("x/y=z".into()))),
                        ("hr", &string_type, None),
                    ],
                    false,
                    "a%2Fb=x%2Fy%3Dz/hr=MISSING",
                ),
                (
                    "null",
                    vec![("dt", &string_type, None)],
                    false,
                    "dt=MISSING",
                ),
                (
                    "empty",
                    vec![("dt", &string_type, Some(Datum::String(String::new())))],
                    false,
                    "dt=MISSING",
                ),
                (
                    "date",
                    vec![("dt", &date_type, Some(Datum::Date(20_752)))],
                    false,
                    "dt=2026-10-26",
                ),
                (
                    "legacy_date",
                    vec![("dt", &date_type, Some(Datum::Date(1)))],
                    true,
                    "dt=1",
                ),
                ("non_partitioned", vec![], false, "<non-partitioned>"),
            ] {
                let error = missing_file_conflict(&fields, legacy);
                assert!(matches!(&error, crate::Error::DataInvalid { .. }));
                assert!(
                    error.to_string().contains(&format!(
                        "Delete conflict: file 'missing.parquet' (partition={expected}, bucket=3)"
                    )),
                    "{case}: {error}"
                );
            }
        }

        #[test]
        fn test_partition_formatting_failure_preserves_conflict() {
            let date_type = DataType::Date(DateType::new());
            // Python injects a formatting error; use a real failing value in Rust.
            let value = Some(Datum::Date(i32::MAX));
            let partition =
                BinaryRow::from_datums(&[(value.as_ref(), &date_type)]).to_serialized_bytes();
            let error = missing_file_conflict(&[("dt", &date_type, value)], false);
            assert!(matches!(&error, crate::Error::DataInvalid { .. }));
            let message = error.to_string();
            assert!(
                message.contains(&format!(
                    "Delete conflict: file 'missing.parquet' (partition={partition:?}, bucket=3)"
                )),
                "{message}"
            );
            assert!(
                !message.contains("outside the supported range"),
                "{message}"
            );
        }
    }

    #[tokio::test]
    async fn test_delete_conflict_accepts_existing_file() {
        let file_io = test_file_io();
        let table_path = "memory:/test_delete_conflict_ok";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);

        commit
            .commit(vec![CommitMessage::new(
                vec![],
                0,
                vec![test_data_file("data-0.parquet", 100)],
            )])
            .await
            .unwrap();

        let mut msg = CommitMessage::new(
            vec![0, 0, 0, 0],
            0,
            vec![test_data_file("data-new.parquet", 80)],
        );
        msg.deleted_files = vec![test_data_file("data-0.parquet", 100)];

        commit.commit(vec![msg]).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 2);
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);
        // 100 - 100 (delete) + 80 (add) = 80
        assert_eq!(snapshot.total_record_count(), Some(80));
    }

    #[tokio::test]
    async fn test_delete_conflict_no_snapshot_rejects() {
        let file_io = test_file_io();
        let table_path = "memory:/test_delete_conflict_no_snap";
        setup_dirs(&file_io, table_path).await;

        let commit = setup_commit(&file_io, table_path);

        let mut msg = CommitMessage::new(vec![0, 0, 0, 0], 0, vec![]);
        msg.deleted_files = vec![test_data_file("data-0.parquet", 100)];

        let result = commit.commit(vec![msg]).await;
        assert!(result.is_err());
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("Delete conflict"),
            "Expected 'Delete conflict' error, got: {err_msg}"
        );
    }

    /// Regression: a non-partitioned table (e.g. `CREATE TABLE test_pk (... PRIMARY KEY ...)`)
    /// must still emit `_PARTITION_STATS._MIN_VALUES`/`_MAX_VALUES` carrying the 4-byte BE
    /// arity prefix; otherwise Java readers like Spark/Flink hit
    /// `BufferUnderflowException` inside `SerializationUtils.deserializeBinaryRow`.
    #[test]
    fn compute_partition_stats_no_partition_fields_returns_decodable_empty() {
        let file_io = test_file_io();
        let commit = setup_commit(&file_io, "memory:/test_no_partition_stats");

        let entry = ManifestEntry::new(
            FileKind::Add,
            vec![],
            0,
            1,
            test_data_file("data-0.parquet", 1),
            2,
        );

        let stats = commit.compute_partition_stats(&[entry]).unwrap();
        BinaryRow::from_serialized_bytes(stats.min_values())
            .expect("min_values must decode via the same protocol as Java's deserializeBinaryRow");
        BinaryRow::from_serialized_bytes(stats.max_values())
            .expect("max_values must decode via the same protocol as Java's deserializeBinaryRow");
        assert!(stats.null_counts().is_empty());
    }

    /// Regression: when there are no entries at all, the empty stats we return must also
    /// satisfy the protocol — same Java reader path runs on it.
    #[test]
    fn compute_partition_stats_empty_entries_returns_decodable_empty() {
        let file_io = test_file_io();
        let commit = setup_partitioned_commit(&file_io, "memory:/test_no_entries_stats");

        let stats = commit.compute_partition_stats(&[]).unwrap();
        BinaryRow::from_serialized_bytes(stats.min_values()).unwrap();
        BinaryRow::from_serialized_bytes(stats.max_values()).unwrap();
        assert!(stats.null_counts().is_empty());
    }

    /// Regression: partitioned table with an all-null partition row must still emit
    /// decodable min/max bytes (otherwise Java hits `BufferUnderflowException`).
    #[test]
    fn compute_partition_stats_all_null_partition_values_returns_decodable_bytes() {
        let file_io = test_file_io();
        let commit = setup_partitioned_commit(&file_io, "memory:/test_all_null_partition_stats");

        let mut builder = BinaryRowBuilder::new(1);
        builder.set_null_at(0);
        let null_partition = builder.build_serialized();

        let entry = ManifestEntry::new(
            FileKind::Add,
            null_partition,
            0,
            1,
            test_data_file("data-null-pt.parquet", 1),
            2,
        );

        let stats = commit.compute_partition_stats(&[entry]).unwrap();
        let min_row = BinaryRow::from_serialized_bytes(stats.min_values()).unwrap();
        let max_row = BinaryRow::from_serialized_bytes(stats.max_values()).unwrap();
        assert_eq!(min_row.arity(), 1);
        assert_eq!(max_row.arity(), 1);
        assert!(min_row.is_null_at(0));
        assert!(max_row.is_null_at(0));
        assert_eq!(stats.null_counts(), &vec![Some(1)]);
    }

    /// Java's `Double.compare` orders `-0.0` below `0.0` and NaN above all, so
    /// the bounds must not depend on the order of the entries.
    #[test]
    fn compute_partition_stats_orders_floats_like_java() {
        use crate::spec::{DataType, DoubleType, IntType, Schema};
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("p", DataType::Double(DoubleType::new()))
            .partition_keys(["p"])
            .build()
            .unwrap();
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "test_table"),
            "memory:/test_float_partition_stats".to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let commit = TableCommit::new(table, "test-user".to_string());
        let partition_type = DataType::Double(DoubleType::new());
        let entry = |value: f64| {
            let mut builder = BinaryRowBuilder::new(1);
            builder.write_datum(0, &Datum::Double(value), &partition_type);
            ManifestEntry::new(
                FileKind::Add,
                builder.build_serialized(),
                0,
                1,
                test_data_file("data.parquet", 1),
                2,
            )
        };
        let bounds = |values: &[f64]| {
            let entries: Vec<_> = values.iter().map(|value| entry(*value)).collect();
            let stats = commit.compute_partition_stats(&entries).unwrap();
            let min = BinaryRow::from_serialized_bytes(stats.min_values()).unwrap();
            let max = BinaryRow::from_serialized_bytes(stats.max_values()).unwrap();
            (
                min.get_double(0).unwrap().to_bits(),
                max.get_double(0).unwrap().to_bits(),
            )
        };
        let expected = ((-0.0f64).to_bits(), f64::NAN.to_bits());
        for values in [
            [0.0, -0.0, f64::NAN, 1.0],
            [1.0, f64::NAN, 0.0, -0.0],
            [f64::NAN, 1.0, -0.0, 0.0],
            [-0.0, 0.0, 1.0, f64::NAN],
        ] {
            assert_eq!(bounds(&values), expected, "{values:?}");
        }
    }

    #[tokio::test]
    async fn test_manifest_files_roll_by_target_size_and_preserve_entries() {
        let file_io = test_file_io();
        let table_path = "memory:/test_manifest_rolling";
        setup_dirs(&file_io, table_path).await;

        let table = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([("manifest.target-file-size".to_string(), "1 kb".to_string())]),
        );
        let commit = TableCommit::new(table, "test-user".to_string());

        let messages = (0..2500)
            .map(|i| {
                let mut file = test_data_file(&format!("data-{i:04}.parquet"), 1);
                file.extra_files = (0..8).map(|j| format!("data-{i:04}-{j}.idx")).collect();
                CommitMessage::new(vec![], 0, vec![file])
            })
            .collect::<Vec<_>>();
        commit.commit(messages).await.unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        let manifest_dir = format!("{table_path}/manifest");
        let delta_manifest_list_path = format!("{manifest_dir}/{}", snapshot.delta_manifest_list());
        let delta_manifest_list_bytes = file_io
            .new_input(&delta_manifest_list_path)
            .unwrap()
            .read()
            .await
            .unwrap();
        assert!(
            contains_bytes(&delta_manifest_list_bytes, b"zstandard"),
            "manifest lists should use the default zstd Avro codec"
        );
        let delta_metas = ManifestList::read(&file_io, &delta_manifest_list_path)
            .await
            .unwrap();
        assert!(
            delta_metas.len() > 1,
            "small manifest target should roll into multiple manifest files"
        );
        assert_eq!(
            delta_metas
                .iter()
                .map(|meta| meta.num_added_files() + meta.num_deleted_files())
                .sum::<i64>(),
            2500
        );
        for meta in &delta_metas[..delta_metas.len() - 1] {
            assert!(
                meta.file_size() >= 1024,
                "rolled manifest files should not be smaller than target"
            );
        }

        let mut file_names = HashSet::new();
        for meta in &delta_metas {
            let manifest_path = format!("{manifest_dir}/{}", meta.file_name());
            let manifest_bytes = file_io
                .new_input(&manifest_path)
                .unwrap()
                .read()
                .await
                .unwrap();
            assert!(
                contains_bytes(&manifest_bytes, b"zstandard"),
                "manifest files should use the default zstd Avro codec"
            );
            assert_eq!(
                file_io.get_status(&manifest_path).await.unwrap().size as i64,
                meta.file_size()
            );
            let entries = Manifest::read(&file_io, &manifest_path).await.unwrap();
            assert_eq!(
                entries.len() as i64,
                meta.num_added_files() + meta.num_deleted_files()
            );
            for entry in entries {
                file_names.insert(entry.file().file_name.clone());
            }
        }
        assert_eq!(file_names.len(), 2500);
        assert!(file_names.contains("data-0000.parquet"));
        assert!(file_names.contains("data-2499.parquet"));
    }

    #[tokio::test]
    async fn test_manifest_rolling_waits_for_java_check_cadence() {
        let file_io = test_file_io();
        let table_path = "memory:/test_manifest_rolling_cadence";
        setup_dirs(&file_io, table_path).await;

        let table = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([("manifest.target-file-size".to_string(), "1 kb".to_string())]),
        );
        let commit = TableCommit::new(table, "test-user".to_string());

        let messages = (0..80)
            .map(|i| {
                let mut file = test_data_file(&format!("data-{i:03}.parquet"), 1);
                file.extra_files = (0..8).map(|j| format!("data-{i:03}-{j}.idx")).collect();
                CommitMessage::new(vec![], 0, vec![file])
            })
            .collect::<Vec<_>>();
        commit.commit(messages).await.unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        let manifest_dir = format!("{table_path}/manifest");
        let delta_metas = ManifestList::read(
            &file_io,
            &format!("{manifest_dir}/{}", snapshot.delta_manifest_list()),
        )
        .await
        .unwrap();
        assert_eq!(
            delta_metas.len(),
            1,
            "manifest rolling should not check before Java's 1000-record cadence"
        );
    }

    fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
        haystack
            .windows(needle.len())
            .any(|window| window == needle)
    }

    #[tokio::test]
    async fn test_commit_preserves_delete_outside_retained_manifest() {
        let file_io = test_file_io();
        let table_path = "memory:/test_commit_preserves_delete";
        setup_dirs(&file_io, table_path).await;

        let mut commit = setup_commit(&file_io, table_path);
        let partition = vec![0, 0, 0, 0];
        let old_file = test_data_file("old.parquet", 1);
        let mut initial_files = vec![old_file.clone()];
        initial_files.extend(
            (0..128)
                .map(|_| test_data_file(&format!("filler-{}.parquet", uuid::Uuid::new_v4()), 1)),
        );

        commit
            .commit(vec![CommitMessage::new(
                partition.clone(),
                0,
                initial_files,
            )])
            .await
            .unwrap();

        let mut deletion = CommitMessage::new(partition.clone(), 0, vec![]);
        deletion.deleted_files.push(old_file);
        commit.commit(vec![deletion]).await.unwrap();

        commit
            .commit(vec![CommitMessage::new(
                partition.clone(),
                0,
                vec![test_data_file("replacement.parquet", 1)],
            )])
            .await
            .unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        let manifest_dir = format!("{table_path}/manifest");
        let base_metas = ManifestList::read(
            &file_io,
            &format!("{manifest_dir}/{}", snapshot.base_manifest_list()),
        )
        .await
        .unwrap();
        assert_eq!(base_metas.len(), 2);
        let delta_metas = ManifestList::read(
            &file_io,
            &format!("{manifest_dir}/{}", snapshot.delta_manifest_list()),
        )
        .await
        .unwrap();
        let retained = base_metas
            .iter()
            .find(|meta| meta.num_added_files() > 1)
            .unwrap();
        let deletion = base_metas
            .iter()
            .find(|meta| meta.num_deleted_files() == 1)
            .unwrap();
        let merge_target = deletion.file_size() + delta_metas[0].file_size() + 1;
        assert!(retained.file_size() >= merge_target);

        commit.manifest_target_size = merge_target;
        commit
            .commit(vec![CommitMessage::new(
                partition,
                0,
                vec![test_data_file("unrelated.parquet", 1)],
            )])
            .await
            .unwrap();

        let snapshot = latest_snapshot(&file_io, table_path).await.unwrap();
        let base_metas = ManifestList::read(
            &file_io,
            &format!("{manifest_dir}/{}", snapshot.base_manifest_list()),
        )
        .await
        .unwrap();
        assert_eq!(base_metas.len(), 3);
        assert!(base_metas.iter().any(|meta| meta.num_deleted_files() == 1));
        let active_file_names = active_entries(&file_io, table_path, &snapshot)
            .await
            .into_iter()
            .map(|entry| entry.file().file_name.clone())
            .collect::<HashSet<_>>();
        assert_eq!(active_file_names.len(), 130);
        assert!(!active_file_names.contains("old.parquet"));
        assert!(active_file_names.contains("replacement.parquet"));
        assert!(active_file_names.contains("unrelated.parquet"));
    }

    /// `write_manifest_file` must aggregate min/max bucket and level across entries so the
    /// Java reader can prune manifests by bucket / level (see apache/paimon#5345). This
    /// drives a real commit so all the call-site plumbing is exercised end to end.
    #[tokio::test]
    async fn test_commit_writes_bucket_and_level_stats_into_manifest_list() {
        let file_io = test_file_io();
        let table_path = "memory:/test_commit_bucket_level_stats";
        setup_dirs(&file_io, table_path).await;

        let table = test_table_with_options(
            &file_io,
            table_path,
            HashMap::from([("bucket".to_string(), "8".to_string())]),
        );
        let commit = TableCommit::new(table, "test-user".to_string());

        fn data_file_at_level(name: &str, level: i32) -> DataFileMeta {
            let mut f = test_data_file(name, 1);
            f.level = level;
            f
        }

        // Two commit messages on different buckets, each carrying a file at a different
        // level. Expected aggregate: bucket [0, 3], level [0, 2].
        let messages = vec![
            CommitMessage::new(vec![], 0, vec![data_file_at_level("data-b0.parquet", 0)]),
            CommitMessage::new(vec![], 3, vec![data_file_at_level("data-b3.parquet", 2)]),
        ];
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        let delta_path = format!("{table_path}/manifest/{}", snapshot.delta_manifest_list());
        let metas = ManifestList::read(&file_io, &delta_path).await.unwrap();
        assert_eq!(
            metas.len(),
            1,
            "expected a single manifest covering both entries"
        );
        assert_eq!(metas[0].min_bucket(), Some(0));
        assert_eq!(metas[0].max_bucket(), Some(3));
        assert_eq!(metas[0].total_buckets(), Some(commit.total_buckets));
        assert_eq!(metas[0].min_level(), Some(0));
        assert_eq!(metas[0].max_level(), Some(2));
    }
}
