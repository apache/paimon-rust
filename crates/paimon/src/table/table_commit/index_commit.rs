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

//! Resolve index deltas for compaction, ordinary writes and overwrites.
//!
//! Source validation belongs to each layout. Every validated delta uses the
//! same manifest merge and the caller's snapshot publication/recovery protocol.

use super::*;
use crate::spec::{DataEvolutionIndexSourceMeta, GlobalIndexMeta, IndexFileMeta};
use crate::table::centroid_index::{self, Descriptor};
use crate::table::global_index_types::{
    builtin_global_index_type, builtin_vector_index_type, global_index_identity_type,
    sorted_run_key, sorted_run_type,
};
use std::borrow::Cow;

mod sorted;
use sorted::SortedRun;

// Legacy Java wrote two zero lengths and a null flag for both all-null
// files and empty keys. Without a build schema, nonempty keys cannot be
// safely reinterpreted after type evolution.
pub(super) fn legacy_sorted_file(file: &IndexFileMeta) -> bool {
    let Some(meta) = &file.global_index_meta else {
        return false;
    };
    sorted_run_type(&file.index_type).is_some()
        && meta.source_meta.is_none()
        && matches!(
            meta.index_meta.as_deref(),
            Some([0, 0, 0, 0, 0, 0, 0, 0, 0 | 1])
        )
        && file.row_count > 0
        && meta.row_range_end.checked_sub(meta.row_range_start) == Some(file.row_count - 1)
}

#[derive(Clone, Copy)]
pub(super) enum IndexChanges<'a> {
    Compact {
        captured: Option<&'a Snapshot>,
        active: &'a [ManifestEntry],
        prepared: Option<&'a [IndexManifestEntry]>,
    },
    Direct {
        base: &'a [ManifestEntry],
        entries: &'a [IndexManifestEntry],
        row_id_updates: &'a [&'a ManifestEntry],
        check_from_snapshot: Option<i64>,
    },
    Overwrite {
        entries: &'a [IndexManifestEntry],
        partition_filter: Option<&'a PartitionFilter>,
        check_from_snapshot: Option<i64>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum IndexDomain {
    /// One global row range may be split across several sorted index files.
    GlobalRowIds,
    /// Direct writes without global row IDs keep the original overlap check.
    DisjointRanges,
    /// PK compaction validates its level-local sources separately.
    PrimaryKeyLevel,
}

impl IndexDomain {
    pub(super) fn index_type(self, entry: &IndexManifestEntry) -> &str {
        let kind = &entry.index_file.index_type;
        match self {
            Self::GlobalRowIds => global_index_identity_type(kind),
            Self::DisjointRanges | Self::PrimaryKeyLevel => kind,
        }
    }

    // Java looks up factories by their lowercase identifiers. Also accept
    // older mixed-case entries when comparing a retirement with the manifest.
    fn canonical_file(self, entry: &IndexManifestEntry) -> Cow<'_, IndexFileMeta> {
        let file = &entry.index_file;
        let mut result = Cow::Borrowed(file);
        if self.index_type(entry) != file.index_type {
            result.to_mut().index_type.make_ascii_lowercase();
        }
        result
    }
}

pub(super) struct ResolvedIndexes {
    pub(super) manifest_name: Option<String>,
    pub(super) entries: Option<Vec<IndexManifestEntry>>,
}

impl TableCommit {
    // Once flattened, files from two competing builds look like siblings.
    pub(super) async fn validate_shard_owners(&self, messages: &[CommitMessage]) -> Result<()> {
        if self.direct_index_domain() != IndexDomain::GlobalRowIds {
            return Ok(());
        }
        if self.table.schema().core_options().data_evolution_enabled() {
            validate_vector_metrics(&self.table, messages).await?;
        }
        let mut owners = HashMap::new();
        for (owner, message) in messages.iter().enumerate() {
            for file in &message.new_index_files {
                let Some(range) = shard_range(file) else {
                    continue;
                };
                let (previous, files) = owners.entry(range).or_insert_with(|| (owner, Vec::new()));
                if *previous != owner {
                    return Err(crate::Error::DataInvalid {
                        message: "Multiple tasks produced the same index shard".into(),
                        source: None,
                    });
                }
                files.push(file);
            }
        }
        for ((kind, id, ..), (_, files)) in owners {
            if files.len() > 1 {
                // A DE source alone does not imply a vector index.
                let field = crate::vector_index::index_field(self.table.schema().fields(), id)?;
                crate::table::global_index_build_common::vector::validate_vector_field(
                    field, kind,
                )?;
            }
            if is_vector_column(&self.table, id) {
                crate::vector_index::validate_shard_files(&files)?;
            }
        }
        Ok(())
    }

    pub(super) fn direct_index_domain(&self) -> IndexDomain {
        if self.row_tracking_enabled && self.table.schema().primary_keys().is_empty() {
            IndexDomain::GlobalRowIds
        } else {
            IndexDomain::DisjointRanges
        }
    }

    pub(super) async fn resolve_indexes(
        &self,
        latest_snapshot: &Option<Snapshot>,
        data_entries: &[ManifestEntry],
        changes: IndexChanges<'_>,
    ) -> Result<ResolvedIndexes> {
        let manifest_name = latest_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.index_manifest().map(str::to_owned));
        // DE compaction preserves global row IDs. Its index maintenance runs
        // through Direct after data publication; compaction retains the manifest.
        if matches!(changes, IndexChanges::Compact { .. })
            && self.table.schema().primary_keys().is_empty()
        {
            return Ok(ResolvedIndexes {
                manifest_name,
                entries: None,
            });
        }
        let file_io = self.snapshot_manager.file_io();
        let manifest_dir = self.snapshot_manager.manifest_dir();
        let previous = if matches!(changes, IndexChanges::Compact { .. }) {
            Self::read_index_entries(file_io, &manifest_dir, latest_snapshot).await?
        } else {
            Self::read_prev_index_entries(file_io, &manifest_dir, latest_snapshot).await?
        };
        if let IndexChanges::Compact {
            captured,
            active,
            prepared,
        } = changes
        {
            super::super::pk_index_maintenance::validate(
                &self.table,
                captured,
                &previous,
                active,
                data_entries,
                prepared,
            )
            .await?;
            let prepared = prepared.unwrap_or_default();
            let entries = if prepared.is_empty() {
                None
            } else {
                Some(Self::merge_index_entries(
                    previous,
                    prepared,
                    IndexDomain::PrimaryKeyLevel,
                )?)
            };
            return Ok(ResolvedIndexes {
                manifest_name,
                entries,
            });
        }
        let (explicit, overwrite, partition_filter, check_from_snapshot) = match changes {
            IndexChanges::Direct {
                entries,
                check_from_snapshot,
                ..
            } => (entries, false, None, check_from_snapshot),
            IndexChanges::Overwrite {
                entries,
                partition_filter,
                check_from_snapshot,
            } => (entries, true, partition_filter, check_from_snapshot),
            IndexChanges::Compact { .. } => unreachable!("compaction handled above"),
        };
        let mut updates = Cow::Borrowed(explicit);
        if let IndexChanges::Direct { row_id_updates, .. } = changes {
            let invalidated = self
                .global_index_update_entries(&previous, row_id_updates, explicit)
                .await?;
            if !invalidated.is_empty() {
                updates.to_mut().extend(invalidated);
            }
        }
        let mut retained = previous.clone();
        if overwrite {
            match partition_filter {
                None => retained.clear(),
                Some(filter) => {
                    let mut matching = Vec::new();
                    for entry in retained {
                        if !filter.matches_entry(&entry.partition)? {
                            matching.push(entry);
                        }
                    }
                    retained = matching;
                }
            }
        }
        let domain = self.direct_index_domain();
        let sorted_runs = domain.validate_added_global_index_overlap(&updates)?;
        let retained = Self::retire_index_entries(retained, &updates, domain)?;
        self.check_global_index_sources(
            latest_snapshot,
            data_entries,
            explicit,
            &retained,
            check_from_snapshot,
        )
        .await?;
        let mut merged = Self::add_index_entries(retained, &updates, domain)?;
        if domain == IndexDomain::GlobalRowIds {
            self.check_sorted_index_coverage(
                sorted_runs,
                latest_snapshot,
                data_entries,
                &updates,
                &previous,
                &mut merged,
            )
            .await?;
        }
        // Direct deletes capture index removals at planning time. A fast-forward
        // can replace the index manifest without advancing the snapshot ID.
        if let IndexChanges::Direct { base, .. } = changes {
            self.check_retained_centroid_deletes(base, data_entries, &merged)
                .await?;
        }
        self.check_deletion_vector_references(latest_snapshot, data_entries, &updates, &merged)
            .await?;
        Ok(ResolvedIndexes {
            manifest_name,
            entries: (merged != previous).then_some(merged),
        })
    }

    async fn read_index_entries(
        file_io: &FileIO,
        manifest_dir: &str,
        snapshot: &Option<Snapshot>,
    ) -> Result<Vec<IndexManifestEntry>> {
        if let Some(name) = snapshot.as_ref().and_then(Snapshot::index_manifest) {
            return IndexManifest::read(file_io, &format!("{manifest_dir}/{name}")).await;
        }
        Ok(vec![])
    }

    /// Global index commits consume active entries; PK validation also needs
    /// the original manifest membership before applying any changes.
    pub(super) async fn read_prev_index_entries(
        file_io: &FileIO,
        manifest_dir: &str,
        snapshot: &Option<Snapshot>,
    ) -> Result<Vec<IndexManifestEntry>> {
        Ok(normalize_index_entries(
            Self::read_index_entries(file_io, manifest_dir, snapshot).await?,
        ))
    }

    /// Apply a validated index delta. PK ordinals belong to a source level;
    /// global row IDs share a table-wide coordinate space.
    pub(super) fn merge_index_entries(
        all: Vec<IndexManifestEntry>,
        new_index_entries: &[IndexManifestEntry],
        domain: IndexDomain,
    ) -> Result<Vec<IndexManifestEntry>> {
        let retained = Self::retire_index_entries(all, new_index_entries, domain)?;
        Self::add_index_entries(retained, new_index_entries, domain)
    }

    fn retire_index_entries(
        mut all: Vec<IndexManifestEntry>,
        new_index_entries: &[IndexManifestEntry],
        domain: IndexDomain,
    ) -> Result<Vec<IndexManifestEntry>> {
        let deletions = new_index_entries
            .iter()
            .filter(|entry| entry.kind == FileKind::Delete)
            .collect::<Vec<_>>();
        let mut retired_centroids = Vec::new();
        let mut retired_runs = HashSet::new();
        let mut retired_shards = HashSet::new();
        for deletion in deletions {
            let global_index = !matches!(
                deletion.index_file.index_type.as_str(),
                "HASH" | DELETION_VECTORS_INDEX_TYPE
            );
            // Java combines global indexes by type and file name, then checks
            // the complete current metadata before removing an entry. A stale
            // removal must not discard metadata-only row-id reassignment.
            let position = all.iter().position(|entry| {
                if global_index {
                    entry.index_file.file_name == deletion.index_file.file_name
                        && domain.index_type(entry) == domain.index_type(deletion)
                } else {
                    same_index_file_entry(entry, deletion)
                }
            });
            if let Some(position) = position {
                let previous = &all[position];
                if global_index
                    && (!same_index_partition(&previous.partition, &deletion.partition)
                        || previous.bucket != deletion.bucket
                        || domain.canonical_file(previous) != domain.canonical_file(deletion))
                {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Index file {} metadata does not match the current entry.",
                            deletion.index_file.file_name
                        ),
                        source: None,
                    });
                }
                let retired = all.remove(position);
                if domain != IndexDomain::PrimaryKeyLevel
                    && Descriptor::is_wrapped(&retired.index_file)
                {
                    retired_centroids.push(retired);
                } else if domain == IndexDomain::GlobalRowIds {
                    if let Some(key) = sorted_run_key(deletion) {
                        retired_runs.insert(key);
                    } else if let Some(key) = shard_range(&deletion.index_file) {
                        retired_shards.insert(key);
                    }
                }
            } else if global_index {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Trying to delete global index file {} which does not exist.",
                        deletion.index_file.file_name
                    ),
                    source: None,
                });
            } else if deletion.index_file.index_type == DELETION_VECTORS_INDEX_TYPE {
                return Err(crate::Error::CommitConflict {
                    message: format!("Deletion vector index conflict: Cannot replace missing deletion vector index '{}'; prepare the DELETE again from the latest snapshot", deletion.index_file.file_name),
                });
            }
        }

        // A missing shard can represent an unpopulated centroid. Check which entries were retired.
        if !retired_centroids.is_empty() {
            centroid_index::check_complete_retirement(&retired_centroids, &all)?;
        }
        // Every rotated file advertises the whole row range. Leaving one
        // behind would hide the missing rows from both scans and rebuilds.
        if !retired_runs.is_empty() || !retired_shards.is_empty() {
            for entry in &all {
                if sorted_run_key(entry).is_some_and(|key| retired_runs.contains(&key))
                    || shard_range(&entry.index_file)
                        .is_some_and(|key| retired_shards.contains(&key))
                {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Cannot partially delete an index shard. File '{}' would remain.",
                            entry.index_file.file_name
                        ),
                        source: None,
                    });
                }
            }
        }

        Ok(all)
    }

    fn add_index_entries(
        mut all: Vec<IndexManifestEntry>,
        new_index_entries: &[IndexManifestEntry],
        domain: IndexDomain,
    ) -> Result<Vec<IndexManifestEntry>> {
        let additions = new_index_entries
            .iter()
            .filter(|entry| entry.kind == FileKind::Add)
            .map(|entry| IndexManifestEntry {
                index_file: domain.canonical_file(entry).into_owned(),
                partition: entry.partition.clone(),
                ..*entry
            })
            .collect::<Vec<_>>();
        let new_hash_keys: HashSet<(Vec<u8>, i32)> = additions
            .iter()
            .filter(|e| e.index_file.index_type == "HASH")
            .map(|e| (e.partition.clone(), e.bucket))
            .collect();
        all.retain(|e| {
            if e.index_file.index_type == "HASH" {
                !new_hash_keys.contains(&(e.partition.clone(), e.bucket))
            } else {
                true
            }
        });
        if domain != IndexDomain::PrimaryKeyLevel {
            domain.validate_global_index_overlap(&all, &additions)?;
            centroid_index::check_scalar_fields(&additions, &all)?;
        }
        let mut dv_files = HashSet::new();
        let mut dv_names = HashSet::new();
        for entry in all
            .iter()
            .chain(&additions)
            .filter(|entry| entry.index_file.index_type == DELETION_VECTORS_INDEX_TYPE)
        {
            let partition = partition_key(&entry.partition);
            if !dv_names.insert((partition, entry.bucket, entry.index_file.file_name.as_str())) {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Duplicate deletion vector index '{}'",
                        entry.index_file.file_name
                    ),
                    source: None,
                });
            }
            if let Some(ranges) = &entry.index_file.deletion_vectors_ranges {
                for file in ranges.keys() {
                    if !dv_files.insert((partition, entry.bucket, file.as_str())) {
                        return Err(crate::Error::CommitConflict {
                            message: format!("Deletion vector index conflict: Conflicting deletion vectors for data file '{file}'; prepare the DELETE again from the latest snapshot"),
                        });
                    }
                }
            }
        }
        all.extend(additions);
        Ok(all)
    }
}

impl IndexDomain {
    pub(super) fn validate_global_index_overlap(
        self,
        retained_entries: &[IndexManifestEntry],
        added_entries: &[IndexManifestEntry],
    ) -> Result<()> {
        // Java identifies a file by type and basename even across external
        // directories. Only new sorted files can introduce a new conflict.
        let mut names = HashSet::new();
        if self == Self::GlobalRowIds {
            for entry in added_entries {
                let file = &entry.index_file;
                let Some(kind) = sorted_run_type(&file.index_type) else {
                    continue;
                };
                if !names.insert((kind, file.file_name.as_str())) {
                    return Err(duplicate_sorted_file(file));
                }
            }
        }
        for retained in retained_entries {
            if retained.kind == FileKind::Delete {
                continue;
            }
            let Some(retained_meta) = retained.index_file.global_index_meta.as_ref() else {
                continue;
            };
            if names.contains(&(
                self.index_type(retained),
                retained.index_file.file_name.as_str(),
            )) {
                return Err(duplicate_sorted_file(&retained.index_file));
            }
            for added in added_entries {
                if added.kind == FileKind::Delete {
                    continue;
                }
                let Some(added_meta) = added.index_file.global_index_meta.as_ref() else {
                    continue;
                };
                if retained_meta.index_field_id == added_meta.index_field_id
                    && self.index_type(retained) == self.index_type(added)
                    && same_extra_field_ids(
                        crate::table::centroid_index::index_identity_extra_fields(
                            &retained.index_file,
                        ),
                        crate::table::centroid_index::index_identity_extra_fields(
                            &added.index_file,
                        ),
                    )
                    && ranges_overlap(
                        retained_meta.row_range_start,
                        retained_meta.row_range_end,
                        added_meta.row_range_start,
                        added_meta.row_range_end,
                    )
                {
                    return Err(global_index_overlap_error(
                        retained,
                        retained_meta,
                        added,
                        added_meta,
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) fn validate_added_global_index_overlap(
        self,
        added_entries: &[IndexManifestEntry],
    ) -> Result<Vec<SortedRun<'_>>> {
        let mut added_entries = added_entries
            .iter()
            .filter(|entry| entry.kind == FileKind::Add)
            .collect::<Vec<_>>();
        for entry in &added_entries {
            if entry.index_file.index_type == "rtree" {
                crate::table::rtree_manifest::file_metadata(&entry.index_file)?;
            }
        }
        let routers = centroid_index::group(added_entries.iter().copied())?
            .into_iter()
            .map(|generation| generation.router)
            .collect::<Vec<_>>();
        added_entries.retain(|entry| !Descriptor::is_wrapped(&entry.index_file));
        added_entries.extend(routers);
        let mut by_index = HashMap::new();
        for entry in added_entries {
            let file = &entry.index_file;
            let Some(meta) = &file.global_index_meta else {
                if self == Self::GlobalRowIds && sorted_run_type(&file.index_type).is_some() {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Missing global index metadata for sorted index file '{}'",
                            file.file_name
                        ),
                        source: None,
                    });
                }
                continue;
            };
            let identity = (
                self.index_type(entry),
                meta.index_field_id,
                centroid_index::index_identity_extra_fields(file).unwrap_or_default(),
            );
            by_index
                .entry(identity)
                .or_insert_with(Vec::new)
                .push((entry, meta));
        }

        let mut sorted_runs = Vec::new();
        for mut files in by_index.into_values() {
            files.sort_unstable_by_key(|(_, meta)| (meta.row_range_start, meta.row_range_end));
            let mut previous: Option<(&IndexManifestEntry, &GlobalIndexMeta)> = None;
            for run in files.chunk_by(|(_, a), (_, b)| {
                a.row_range_start == b.row_range_start && a.row_range_end == b.row_range_end
            }) {
                let (first, meta) = run[0];
                if let Some((left, left_meta)) = previous {
                    if left_meta.row_range_end >= meta.row_range_start {
                        return Err(global_index_overlap_error(left, left_meta, first, meta));
                    }
                }
                if self == Self::GlobalRowIds
                    && sorted_run_type(&first.index_file.index_type).is_some()
                {
                    sorted_runs.push(SortedRun::prepare(run)?);
                } else if let Some(&(other, other_meta)) = run.get(1) {
                    if self != Self::GlobalRowIds || shard_range(&first.index_file).is_none() {
                        return Err(global_index_overlap_error(first, meta, other, other_meta));
                    }
                    // Siblings belong to one message, so partition and bucket already match.
                    let mut names = HashSet::new();
                    for (entry, part) in run {
                        if part.source_meta != meta.source_meta
                            || !names.insert(&entry.index_file.file_name)
                        {
                            return Err(global_index_overlap_error(first, meta, entry, part));
                        }
                    }
                }
                previous = Some((first, meta));
            }
        }
        Ok(sorted_runs)
    }
}

pub(super) fn is_vector_column(table: &Table, id: i32) -> bool {
    table
        .schema()
        .fields()
        .iter()
        .find(|field| field.id() == id)
        .is_some_and(|field| {
            crate::table::global_index_build_common::vector::is_vector_field(field)
                || crate::vindex::multi_vector::embedding_type(field.data_type()).is_some()
        })
}

pub(super) async fn vector_metric(
    table: &Table,
    file: &IndexFileMeta,
) -> Result<Option<crate::vindex::pkvector::metric::VectorSearchMetric>> {
    use crate::vindex::pkvector::metric::VectorSearchMetric;
    if Descriptor::is_router(file) {
        return Ok(Some(VectorSearchMetric::from_vindex(
            Descriptor::parse(file)?.unwrap().router_metric()?,
        )));
    }
    // Older Rust v14 range shards stored an empty JSON object. The native
    // header still distinguishes independently planned builds on the same snapshot.
    if builtin_vector_index_type(&file.index_type).is_some()
        && file.global_index_meta.as_ref().is_some_and(|meta| {
            meta.index_meta.as_deref() == Some(b"{}")
                && DataEvolutionIndexSourceMeta::is_data_evolution_meta(meta.source_meta.as_deref())
        })
    {
        let location = crate::table::index_file_path::IndexFileLocation::Global {
            table_path: table.location().trim_end_matches('/'),
        };
        let path = location.resolve(&file.file_name, file.external_path.as_deref());
        let header = crate::table::vector_search_common::read_vector_index_header(
            table.file_io(),
            &path,
            file.file_size.max(0) as u64,
        )
        .await?;
        return Ok(Some(VectorSearchMetric::from_vindex(header.metric)));
    }
    crate::vector_index::RangeMeta::read(file)
        .map(|m| m.scoring_metric())
        .transpose()
}

// Independently planned builds cannot see each other's scoring metric.
async fn validate_vector_metrics(table: &Table, messages: &[CommitMessage]) -> Result<()> {
    let mut metrics = HashMap::new();
    for message in messages {
        for file in &message.new_index_files {
            let Some(meta) = &file.global_index_meta else {
                continue;
            };
            let kind = builtin_global_index_type(&file.index_type).unwrap_or(&file.index_type);
            if !CoreOptions::is_vector_index_type(kind)
                || !is_vector_column(table, meta.index_field_id)
                || (Descriptor::is_wrapped(file) && !Descriptor::is_router(file))
            {
                continue;
            }
            let id = meta.index_field_id;
            let current = vector_metric(table, file).await?;
            let Some((prior, metric)) = metrics.insert(id, (file, current)) else {
                continue;
            };
            let previous = &prior.index_type;
            let reason = match (metric, current) {
                (Some(a), Some(b)) if a != b => "different metrics",
                (Some(_), Some(_)) => continue,
                // Legacy metadata can only identify siblings of the same shard.
                (None, None)
                    if crate::vector_index::shard_range(prior)
                        == crate::vector_index::shard_range(file) =>
                {
                    continue
                }
                _ => "unknown metrics",
            };
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Cannot combine {previous} and {kind} with {reason} on field {id}"
                ),
                source: None,
            });
        }
    }
    Ok(())
}

// Built-in layouts have their own rules. Only DE files identify their build snapshot.
fn shard_range(file: &IndexFileMeta) -> Option<(&str, i32, i64, i64)> {
    let meta = file.global_index_meta.as_ref()?;
    if builtin_global_index_type(&file.index_type).is_some()
        || !DataEvolutionIndexSourceMeta::is_data_evolution_meta(meta.source_meta.as_deref())
    {
        return None;
    }
    crate::vector_index::shard_range(file)
}

fn duplicate_sorted_file(file: &IndexFileMeta) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!(
            "Duplicate global index file '{}' of type '{}'",
            file.file_name, file.index_type
        ),
        source: None,
    }
}

#[cfg(test)]
mod tests;
