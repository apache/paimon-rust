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

//! Manifest file minor and full compaction aligned with Java Paimon's
//! `ManifestFileLegacyMerger` (without manifest sort rewrite).

use std::collections::{HashMap, HashSet};

use apache_avro::{to_value, Schema, Writer};
use futures::{stream, StreamExt, TryStreamExt};

use super::{commit_file_identifier, TableCommit, CHECK_ROLLING_RECORD_COUNT};
use crate::spec::avro::{from_manifest_bytes_filtered_shared, SharedSchemaCache};
use crate::spec::{
    DataField, FileKind, Identifier, Manifest, ManifestEntry, ManifestFileMeta,
    MANIFEST_ENTRY_SCHEMA,
};
use crate::table::partition_filter::PartitionFilter;
use crate::Result;

/// Saved manifest merge result from a prior CAS attempt so a retry can reuse the
/// merged manifests when another concurrent writer only appended new deltas.
#[derive(Debug, Clone)]
pub(super) struct ManifestMergeResult {
    pub(super) merge_before: Vec<ManifestFileMeta>,
    pub(super) merge_after: Vec<ManifestFileMeta>,
}

/// Strategy knobs controlling manifest minor and full compaction.
#[derive(Debug, Clone, Copy)]
pub(super) struct ManifestMergeOptions {
    pub(super) target_size: i64,
    pub(super) merge_min_count: usize,
    pub(super) full_compaction_threshold_size: i64,
    pub(super) read_parallelism: usize,
}

/// Reuse a previous attempt's manifest merge output when its `merge_before`
/// sequence still appears contiguously inside `current` (e.g. a concurrent
/// commit only appended new delta manifests at the end).
///
/// Matches Java Paimon's `FileStoreCommitImpl.tryReuseManifestMergeResult` and
/// `ListUtils.tryReplace`.
pub(super) fn try_reuse_manifest_merge_result(
    previous: Option<&ManifestMergeResult>,
    current: &[ManifestFileMeta],
) -> Option<Vec<ManifestFileMeta>> {
    let previous = previous?;
    if previous.merge_before.is_empty() {
        return current.is_empty().then(|| previous.merge_after.clone());
    }
    try_replace_subsequence(current, &previous.merge_before, &previous.merge_after)
}

fn try_replace_subsequence<T: PartialEq + Clone>(
    list: &[T],
    replaced: &[T],
    replacement: &[T],
) -> Option<Vec<T>> {
    if replaced.is_empty() || replaced.len() > list.len() {
        return None;
    }
    let start = list
        .windows(replaced.len())
        .position(|window| window == replaced)?;
    let mut result = Vec::with_capacity(list.len() - replaced.len() + replacement.len());
    result.extend_from_slice(&list[..start]);
    result.extend_from_slice(replacement);
    result.extend_from_slice(&list[start + replaced.len()..]);
    Some(result)
}

/// Merge manifest files using Java Paimon's legacy minor + full compaction
/// strategy (no manifest sort compaction).
///
/// Tries full compaction first; if its size trigger is not met (or at most one
/// manifest would be merged), falls back to minor compaction.
pub(super) async fn merge(
    commit: &TableCommit,
    input: Vec<ManifestFileMeta>,
    options: ManifestMergeOptions,
    created_files: &mut Vec<String>,
) -> Result<Vec<ManifestFileMeta>> {
    if input.is_empty() {
        return Ok(vec![]);
    }

    let suggested_meta_size = options.target_size.max(1);
    let schema_cache = SharedSchemaCache::new();

    if let Some(full_compacted) = try_full_compaction(
        commit,
        &input,
        suggested_meta_size,
        options.full_compaction_threshold_size,
        options.read_parallelism.max(1),
        &schema_cache,
        created_files,
    )
    .await?
    {
        return Ok(full_compacted);
    }

    compact_minor(
        commit,
        input,
        suggested_meta_size,
        options.merge_min_count,
        options.read_parallelism.max(1),
        &schema_cache,
        created_files,
    )
    .await
}

fn must_change(file: &ManifestFileMeta, suggested_meta_size: i64) -> bool {
    file.num_deleted_files() > 0 || file.file_size() < suggested_meta_size
}

enum FullCompactionPartitionFilter {
    AlwaysFalse,
    AlwaysTrue,
    Filter(PartitionFilter),
}

impl FullCompactionPartitionFilter {
    fn from_deleted_entries(
        delete_entries: &HashSet<Identifier>,
        partition_fields: &[DataField],
    ) -> Self {
        if delete_entries.is_empty() {
            return Self::AlwaysFalse;
        }
        if partition_fields.is_empty() {
            return Self::AlwaysTrue;
        }
        let delete_partitions: HashSet<Vec<u8>> = delete_entries
            .iter()
            .map(|id| id.partition.clone())
            .collect();
        match PartitionFilter::from_partition_set(delete_partitions, partition_fields) {
            Ok(filter) => Self::Filter(filter),
            // Conservative fallback: never prune a manifest if bounds cannot be built.
            Err(_) => Self::AlwaysTrue,
        }
    }

    fn may_match(&self, meta: &ManifestFileMeta, partition_fields: &[DataField]) -> bool {
        match self {
            Self::AlwaysFalse => false,
            Self::AlwaysTrue => true,
            Self::Filter(filter) => filter.matches_manifest(meta, partition_fields),
        }
    }
}

struct FullCompactionReadResult {
    file: ManifestFileMeta,
    require_change: bool,
    entries: Vec<ManifestEntry>,
}

/// Full manifest compaction matching Java `ManifestFileLegacyMerger.tryFullCompaction`.
///
/// Triggered when the cumulative size of manifests with `num_deleted_files > 0`
/// or `file_size < suggested_meta_size` reaches `size_trigger`.
///
/// Untouched large manifests whose partition stats cannot overlap any deleted
/// entry are skipped without reading; manifests read as candidates that turn
/// out not to contain any deleted file are also preserved untouched.
async fn try_full_compaction(
    commit: &TableCommit,
    inputs: &[ManifestFileMeta],
    suggested_meta_size: i64,
    size_trigger: i64,
    read_parallelism: usize,
    schema_cache: &SharedSchemaCache,
    created_files: &mut Vec<String>,
) -> Result<Option<Vec<ManifestFileMeta>>> {
    if size_trigger <= 0 {
        return Err(crate::Error::ConfigInvalid {
            message: "Manifest full compaction size trigger must be greater than zero.".into(),
        });
    }

    let mut total_delta_file_size: i64 = 0;
    for file in inputs {
        if must_change(file, suggested_meta_size) {
            total_delta_file_size = total_delta_file_size.saturating_add(file.file_size());
        }
    }

    if total_delta_file_size < size_trigger {
        return Ok(None);
    }

    let file_io = commit.snapshot_manager.file_io();
    let manifest_dir = commit.snapshot_manager.manifest_dir();

    // Collect all DELETE entry identifiers across manifests that record deletes.
    let delete_manifests: Vec<(String, i64)> = inputs
        .iter()
        .filter(|file| file.num_deleted_files() > 0)
        .map(|file| {
            (
                format!("{manifest_dir}/{}", file.file_name()),
                file.file_size(),
            )
        })
        .collect();

    let mut delete_entries: HashSet<Identifier> = HashSet::new();
    let mut delete_stream = stream::iter(delete_manifests)
        .map(|(path, size)| {
            let file_io = file_io.clone();
            let schema_cache = schema_cache.clone();
            async move {
                let bytes = Manifest::read_bytes(&file_io, &path, Some(size)).await?;
                let entries = from_manifest_bytes_filtered_shared(
                    &bytes,
                    &schema_cache,
                    &mut |kind, _, _, _| kind == FileKind::Delete,
                )?;
                // `from_manifest_bytes_filtered_shared` only skips `_FILE` when the
                // Avro schema places lightweight fields before `_FILE`; always
                // enforce the kind filter explicitly after decoding.
                Ok::<Vec<Identifier>, crate::Error>(
                    entries
                        .into_iter()
                        .filter(|entry| *entry.kind() == FileKind::Delete)
                        .map(|entry| commit_file_identifier(&entry))
                        .collect(),
                )
            }
        })
        .buffer_unordered(read_parallelism);

    while let Some(ids) = delete_stream.try_next().await? {
        delete_entries.extend(ids);
    }

    let partition_fields = commit.table.schema().partition_fields();
    let partition_filter =
        FullCompactionPartitionFilter::from_deleted_entries(&delete_entries, &partition_fields);

    let mut result = Vec::new();
    let mut to_be_merged = Vec::new();
    for file in inputs {
        if must_change(file, suggested_meta_size)
            || partition_filter.may_match(file, &partition_fields)
        {
            to_be_merged.push(file.clone());
        } else {
            result.push(file.clone());
        }
    }

    if to_be_merged.len() <= 1 {
        return Ok(None);
    }

    let delete_entries_ref = &delete_entries;
    let mut read_stream = stream::iter(to_be_merged)
        .map(|file| {
            let file_io = file_io.clone();
            let manifest_dir = manifest_dir.clone();
            let schema_cache = schema_cache.clone();
            async move {
                let path = format!("{manifest_dir}/{}", file.file_name());
                let bytes = Manifest::read_bytes(&file_io, &path, Some(file.file_size())).await?;
                let entries = from_manifest_bytes_filtered_shared(
                    &bytes,
                    &schema_cache,
                    &mut |kind, _, _, _| kind == FileKind::Add,
                )?;
                let mut require_change = must_change(&file, suggested_meta_size);
                let mut kept = Vec::with_capacity(entries.len());
                // Enforce `FileKind::Add` explicitly in case the Avro writer
                // schema reordered `_FILE` before the lightweight filter fields.
                for entry in entries {
                    if *entry.kind() != FileKind::Add {
                        continue;
                    }
                    if delete_entries_ref.contains(&commit_file_identifier(&entry)) {
                        require_change = true;
                    } else {
                        kept.push(entry);
                    }
                }
                Ok::<FullCompactionReadResult, crate::Error>(FullCompactionReadResult {
                    file,
                    require_change,
                    entries: kept,
                })
            }
        })
        .buffered(read_parallelism);

    let mut rolling_writer =
        ManifestRollingWriter::new(commit, &manifest_dir, suggested_meta_size, created_files)?;
    while let Some(read_result) = read_stream.try_next().await? {
        if read_result.require_change {
            rolling_writer.write_entries(read_result.entries).await?;
        } else {
            result.push(read_result.file);
        }
    }
    let merged = rolling_writer.finish().await?;
    result.extend(merged);
    Ok(Some(result))
}

/// Minor manifest compaction matching Java `ManifestFileLegacyMerger.compactMinor`.
///
/// Accumulates contiguous manifests until their combined size reaches
/// `suggested_meta_size` (preserving single large manifests untouched), and
/// merges any trailing small batch only when its count is at least
/// `suggested_min_meta_count`.
async fn compact_minor(
    commit: &TableCommit,
    input: Vec<ManifestFileMeta>,
    suggested_meta_size: i64,
    suggested_min_meta_count: usize,
    read_parallelism: usize,
    schema_cache: &SharedSchemaCache,
    created_files: &mut Vec<String>,
) -> Result<Vec<ManifestFileMeta>> {
    let mut result = Vec::new();
    let mut candidates = Vec::new();
    let mut total_size: i64 = 0;

    for manifest in input {
        total_size = total_size.saturating_add(manifest.file_size());
        candidates.push(manifest);
        if total_size >= suggested_meta_size {
            merge_candidates(
                commit,
                &mut candidates,
                &mut result,
                suggested_meta_size,
                read_parallelism,
                schema_cache,
                created_files,
            )
            .await?;
            candidates.clear();
            total_size = 0;
        }
    }

    if candidates.len() >= suggested_min_meta_count {
        merge_candidates(
            commit,
            &mut candidates,
            &mut result,
            suggested_meta_size,
            read_parallelism,
            schema_cache,
            created_files,
        )
        .await?;
    } else {
        result.extend(candidates);
    }

    Ok(result)
}

async fn merge_candidates(
    commit: &TableCommit,
    candidates: &mut Vec<ManifestFileMeta>,
    result: &mut Vec<ManifestFileMeta>,
    suggested_meta_size: i64,
    read_parallelism: usize,
    schema_cache: &SharedSchemaCache,
    created_files: &mut Vec<String>,
) -> Result<()> {
    if candidates.is_empty() {
        return Ok(());
    }
    if candidates.len() == 1 {
        result.push(candidates.pop().unwrap());
        return Ok(());
    }

    let file_io = commit.snapshot_manager.file_io();
    let manifest_dir = commit.snapshot_manager.manifest_dir();

    let mut read_stream = stream::iter(std::mem::take(candidates))
        .map(|file| {
            let file_io = file_io.clone();
            let manifest_dir = manifest_dir.clone();
            let schema_cache = schema_cache.clone();
            async move {
                let path = format!("{manifest_dir}/{}", file.file_name());
                let bytes = Manifest::read_bytes(&file_io, &path, Some(file.file_size())).await?;
                from_manifest_bytes_filtered_shared(&bytes, &schema_cache, &mut |_, _, _, _| true)
            }
        })
        .buffered(read_parallelism);

    let mut merger = PartialManifestEntryMerger::default();
    while let Some(entries) = read_stream.try_next().await? {
        merger.merge(entries)?;
    }

    let merged_entries = merger.into_entries();
    if merged_entries.is_empty() {
        return Ok(());
    }

    let mut rolling_writer =
        ManifestRollingWriter::new(commit, &manifest_dir, suggested_meta_size, created_files)?;
    rolling_writer.write_entries(merged_entries).await?;
    let merged = rolling_writer.finish().await?;
    result.extend(merged);
    Ok(())
}

/// Merge a contiguous subset of manifest entries in O(1) amortized time per
/// entry while preserving insertion order, matching Java `FileEntry.mergeEntries`
/// and enforcing strict duplicate detection even after `ADD` + `DELETE`
/// cancellation.
///
/// Crucially, when a `DELETE` does not match an `ADD` inside this candidate
/// batch, the `DELETE` is **retained** because its matching `ADD` resides in an
/// earlier manifest outside this batch.
#[derive(Default)]
struct EntrySeenState {
    added: bool,
    deleted: bool,
    slot: Option<usize>,
}

#[derive(Default)]
pub(super) struct PartialManifestEntryMerger {
    seen_by_id: HashMap<Identifier, EntrySeenState>,
    slots: Vec<Option<ManifestEntry>>,
}

impl PartialManifestEntryMerger {
    pub(super) fn merge(&mut self, entries: Vec<ManifestEntry>) -> Result<()> {
        for entry in entries {
            let id = commit_file_identifier(&entry);
            let state = self.seen_by_id.entry(id).or_default();
            match entry.kind() {
                FileKind::Add => {
                    if state.added || state.slot.is_some() {
                        return Err(crate::Error::DataInvalid {
                            message: format!(
                                "Trying to add file '{}' in bucket {} which is already in the manifest merge map",
                                entry.file().file_name,
                                entry.bucket(),
                            ),
                            source: None,
                        });
                    }
                    let idx = self.slots.len();
                    self.slots.push(Some(entry));
                    state.added = true;
                    state.slot = Some(idx);
                }
                FileKind::Delete => {
                    if state.deleted {
                        return Err(crate::Error::DataInvalid {
                            message: format!(
                                "Duplicate DELETE entry for file '{}' in bucket {} during manifest merge",
                                entry.file().file_name,
                                entry.bucket(),
                            ),
                            source: None,
                        });
                    }
                    state.deleted = true;
                    if let Some(idx) = state.slot.take() {
                        // ADD followed by DELETE within the same batch cancel out.
                        self.slots[idx] = None;
                    } else {
                        // Keep unmatched DELETE because its ADD lives in an earlier retained manifest.
                        let idx = self.slots.len();
                        self.slots.push(Some(entry));
                        state.slot = Some(idx);
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn into_entries(self) -> Vec<ManifestEntry> {
        self.slots.into_iter().flatten().collect()
    }
}

/// Rolling manifest writer that flushes newly encoded manifest files whenever
/// the in-memory Avro buffer reaches `target_size`, mirroring Java
/// `ManifestAvroWriter` / `RollingFileWriterImpl`.
struct ManifestRollingWriter<'a> {
    commit: &'a TableCommit,
    manifest_dir: &'a str,
    name_prefix: String,
    target_size: usize,
    schema: &'static Schema,
    writer: Option<Writer<'static, Vec<u8>>>,
    buffered_entries: Vec<ManifestEntry>,
    record_count: usize,
    results: Vec<ManifestFileMeta>,
    created_files: &'a mut Vec<String>,
}

impl<'a> ManifestRollingWriter<'a> {
    fn new(
        commit: &'a TableCommit,
        manifest_dir: &'a str,
        target_size: i64,
        created_files: &'a mut Vec<String>,
    ) -> Result<Self> {
        Ok(Self {
            commit,
            manifest_dir,
            name_prefix: format!("manifest-{}", uuid::Uuid::new_v4()),
            target_size: target_size.max(1) as usize,
            schema: manifest_entry_avro_schema()?,
            writer: None,
            buffered_entries: Vec::new(),
            record_count: 0,
            results: Vec::new(),
            created_files,
        })
    }

    async fn write_entries(&mut self, entries: Vec<ManifestEntry>) -> Result<()> {
        for entry in entries {
            self.append_entry(entry).await?;
        }
        Ok(())
    }

    async fn append_entry(&mut self, entry: ManifestEntry) -> Result<()> {
        let value = to_value(&entry).and_then(|value| value.resolve(self.schema))?;
        if self.writer.is_none() {
            self.writer = Some(crate::spec::new_avro_writer(
                self.schema,
                &self.commit.manifest_compression,
                crate::spec::DEFAULT_AVRO_BLOCK_SIZE,
            )?);
        }
        let writer = self.writer.as_mut().expect("writer initialized");
        writer.append(value)?;
        self.buffered_entries.push(entry);
        self.record_count += 1;

        if self.record_count.is_multiple_of(CHECK_ROLLING_RECORD_COUNT)
            && writer.get_ref().len() >= self.target_size
        {
            self.roll().await?;
        }
        Ok(())
    }

    async fn roll(&mut self) -> Result<()> {
        let Some(writer) = self.writer.take() else {
            return Ok(());
        };
        let entries = std::mem::take(&mut self.buffered_entries);
        if entries.is_empty() {
            return Ok(());
        }
        let file_name = format!("{}-{}", self.name_prefix, self.results.len());
        let path = format!("{}/{}", self.manifest_dir, file_name);
        let bytes = writer.into_inner()?;
        let meta = self
            .commit
            .write_manifest_file_bytes(
                self.commit.snapshot_manager.file_io(),
                &path,
                &file_name,
                &entries,
                bytes,
                self.created_files,
            )
            .await?;
        self.results.push(meta);
        Ok(())
    }

    async fn finish(mut self) -> Result<Vec<ManifestFileMeta>> {
        self.roll().await?;
        Ok(self.results)
    }
}

fn manifest_entry_avro_schema() -> Result<&'static Schema> {
    static SCHEMA: std::sync::OnceLock<Schema> = std::sync::OnceLock::new();
    if let Some(schema) = SCHEMA.get() {
        return Ok(schema);
    }
    let parsed = Schema::parse_str(MANIFEST_ENTRY_SCHEMA)?;
    Ok(SCHEMA.get_or_init(|| parsed))
}
