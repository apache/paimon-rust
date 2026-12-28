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

//! Validate new and retained global indexes against their source data on every commit attempt.

use super::*;
use crate::spec::DataEvolutionIndexSourceMeta;
use crate::table::centroid_index::Descriptor;
use crate::table::source::{data_evolution_anchor_key, is_data_evolution_normal_file};
use crate::table::{merge_row_ranges, RowRange};

impl TableCommit {
    pub(super) async fn check_global_index_sources(
        &self,
        latest_snapshot: &Option<Snapshot>,
        data_entries: &[ManifestEntry],
        index_entries: &[IndexManifestEntry],
        retained: &[IndexManifestEntry],
        check_from_snapshot: Option<i64>,
    ) -> Result<()> {
        if !self.data_evolution_enabled {
            return Ok(());
        }
        let additions = index_entries
            .iter()
            .filter(|entry| {
                entry.kind == FileKind::Add && entry.index_file.global_index_meta.is_some()
            })
            .collect::<Vec<_>>();
        if additions.is_empty() {
            return Ok(());
        }
        let partition_fields = self.table.schema().partition_fields();
        let filter = if partition_fields.is_empty() {
            None
        } else {
            Some(PartitionFilter::from_partition_set(
                additions
                    .iter()
                    .map(|entry| entry.partition.clone())
                    .collect(),
                &partition_fields,
            )?)
        };
        // Java checks new indexes against the previous snapshot. Only the
        // first snapshot can use the files being appended for coverage.
        let current = if latest_snapshot.is_some() {
            self.scan_snapshot_entries(latest_snapshot, filter.as_ref())
                .await?
        } else {
            merge_active_entries(data_entries.to_vec())
        };
        let ranges = IndexSourceRanges::from_active(current);
        let mut sources = Vec::new();
        let removed_routers: HashMap<_, _> = if check_from_snapshot.is_some() {
            index_entries
                .iter()
                .filter(|entry| {
                    entry.kind == FileKind::Delete && Descriptor::is_router(&entry.index_file)
                })
                .map(|entry| {
                    let meta = entry.index_file.global_index_meta.as_ref().unwrap();
                    (router_key(entry, meta), meta.row_range_end)
                })
                .collect()
        } else {
            HashMap::new()
        };
        let mut checked = HashSet::new();
        for &entry in &additions {
            let meta = entry.index_file.global_index_meta.as_ref().unwrap();
            if !ranges.covers(entry) {
                return Err(index_conflict(format!(
                    "Global index row ID existence conflict: index file '{}' is not fully covered by current data files.",
                    entry.index_file.file_name
                )));
            }
            let router = Descriptor::is_router(&entry.index_file);
            if Descriptor::is_wrapped(&entry.index_file) && !router {
                // A complete centroid group is checked by its router.
                continue;
            }
            let legacy = index_commit::legacy_sorted_file(&entry.index_file);
            let baseline = if legacy
                || DataEvolutionIndexSourceMeta::is_data_evolution_meta(meta.source_meta.as_deref())
            {
                // Legacy Java did not record a build snapshot. Use the
                // writer's baseline or check the full retained history,
                // never infer a fresh build from the latest snapshot.
                let source = if legacy {
                    DataEvolutionIndexSourceMeta::new(check_from_snapshot.unwrap_or(1))?
                } else {
                    DataEvolutionIndexSourceMeta::deserialize(meta.source_meta.as_deref().unwrap())?
                };
                let latest = latest_snapshot.as_ref().ok_or_else(|| {
                    index_conflict("Global index source conflict: no snapshot exists.")
                })?;
                if source.scan_snapshot_id() > latest.id() {
                    return Err(index_conflict("Global index source conflict: source snapshot is newer than the latest snapshot."));
                }
                let source_id = match check_from_snapshot {
                    Some(baseline)
                        if router
                            && removed_routers
                                .get(&router_key(entry, meta))
                                .is_some_and(|end| *end < meta.row_range_end) =>
                    {
                        baseline
                    }
                    _ => source.scan_snapshot_id(),
                };
                if source_id <= 0 || source_id > latest.id() {
                    return Err(index_conflict(
                        "Global index source conflict: invalid check-from snapshot.",
                    ));
                }
                sources.push((source_id, entry));
                Some(source_id)
            } else {
                None
            };
            let kind = entry.index_file.index_type.as_str();
            if let Some(latest) = latest_snapshot {
                if checked.insert((baseline, meta.index_field_id, kind, router)) {
                    self.check_index_build_snapshot(
                        baseline,
                        latest,
                        retained,
                        meta.index_field_id,
                        &entry.index_file,
                        router,
                    )
                    .await?;
                }
            }
        }
        if sources.is_empty() {
            return Ok(());
        }
        self.check_index_column_changes(&sources, data_entries, None, None)
            .await?;
        let centroid_sources = sources
            .iter()
            .copied()
            .filter(|(_, entry)| Descriptor::is_router(&entry.index_file))
            .collect::<Vec<_>>();
        let earliest = sources.iter().map(|(id, _)| *id).min().unwrap();
        let latest = latest_snapshot.as_ref().unwrap();
        // For an untagged legacy index we inspect history from snapshot 1.
        // Newly allocated rows in a later append are their initial values,
        // not a modification of previously indexed values.
        let untagged_legacy = check_from_snapshot.is_none()
            && sources
                .iter()
                .any(|(_, entry)| index_commit::legacy_sorted_file(&entry.index_file));
        let mut next_id = if untagged_legacy && earliest < latest.id() {
            self.snapshot_manager
                .get_snapshot(earliest)
                .await?
                .next_row_id()
        } else {
            None
        };
        for id in earliest + 1..=latest.id() {
            let snapshot = if id == latest.id() {
                latest.clone()
            } else {
                self.snapshot_manager.get_snapshot(id).await?
            };
            let first_new_id = if untagged_legacy && snapshot.commit_kind() == &CommitKind::APPEND {
                next_id
            } else {
                None
            };
            next_id = snapshot.next_row_id();
            // Java checks compaction deltas for centroid routes as well as writes.
            let active = if snapshot.commit_kind() == &CommitKind::COMPACT {
                &centroid_sources
            } else {
                &sources
            };
            if !active.iter().any(|(baseline, _)| *baseline < id) {
                continue;
            }
            let changes = self.read_delta_entries(filter.as_ref(), &snapshot).await?;
            self.check_index_column_changes(active, &changes, Some(id), first_new_id)
                .await?;
        }
        Ok(())
    }

    async fn check_index_build_snapshot(
        &self,
        baseline: Option<i64>,
        latest: &Snapshot,
        retained: &[IndexManifestEntry],
        field_id: i32,
        incoming: &crate::spec::IndexFileMeta,
        router: bool,
    ) -> Result<()> {
        let mut peers = HashSet::new();
        if crate::vindex::is_vindex_index_type(&incoming.index_type)
            && index_commit::is_vector_column(&self.table, field_id)
        {
            let metric = index_commit::vector_metric(&self.table, incoming).await?;
            for entry in retained {
                let file = &entry.index_file;
                if crate::vindex::is_vindex_index_type(&file.index_type)
                    && (!Descriptor::is_wrapped(file) || Descriptor::is_router(file))
                    && file
                        .global_index_meta
                        .as_ref()
                        .is_some_and(|m| m.index_field_id == field_id)
                {
                    match (
                        metric,
                        index_commit::vector_metric(&self.table, file).await?,
                    ) {
                        (Some(a), Some(b)) if a != b => {
                            return Err(index_conflict(format!(
                            "Cannot merge vector indexes with different metrics on field {field_id}"
                        )))
                        }
                        (Some(_), Some(_)) => {}
                        _ => {
                            peers.insert((&file.index_type, &file.file_name));
                        }
                    }
                }
            }
        }
        let Some(source_id) = baseline else {
            return Ok(());
        };
        // Centroid delta checks alone do not require a retained baseline snapshot.
        if source_id == latest.id() || (router && peers.is_empty()) {
            return Ok(());
        }
        let source = self.snapshot_manager.get_snapshot(source_id).await?;
        if peers.is_empty() || source.index_manifest() == latest.index_manifest() {
            return Ok(());
        }
        // Legacy files without a metric must have been checked at planning time.
        let planned = Self::read_prev_index_entries(
            self.snapshot_manager.file_io(),
            &self.snapshot_manager.manifest_dir(),
            &Some(source),
        )
        .await?;
        for entry in &planned {
            let file = &entry.index_file;
            peers.remove(&(&file.index_type, &file.file_name));
        }
        if !peers.is_empty() {
            return Err(index_conflict(format!(
                "A new vector index was committed on field {field_id} after snapshot {source_id}. Replan the index build."
            )));
        }
        Ok(())
    }

    async fn check_index_column_changes(
        &self,
        sources: &[(i64, &IndexManifestEntry)],
        changes: &[ManifestEntry],
        snapshot_id: Option<i64>,
        first_new_id: Option<i64>,
    ) -> Result<()> {
        for change in changes {
            let allocated = *change.kind() == FileKind::Add
                && first_new_id
                    .zip(change.file().first_row_id)
                    .is_some_and(|(first, start)| start >= first);
            let active = sources.iter().filter_map(|(source_id, index)| {
                if allocated && index_commit::legacy_sorted_file(&index.index_file) {
                    return None;
                }
                snapshot_id
                    .is_none_or(|id| id > *source_id)
                    .then_some(*index)
            });
            let overlapping = overlapping_indexes(change, active);
            if let Some(index) = self.changed_index(change, overlapping).await? {
                return Err(index_conflict(format!(
                    "Global index source conflict: indexed values changed after building index file '{}'.",
                    index.index_file.file_name
                )));
            }
        }
        Ok(())
    }

    pub(super) async fn check_retained_centroid_deletes(
        &self,
        base: &[ManifestEntry],
        changes: &[ManifestEntry],
        retained: &[IndexManifestEntry],
    ) -> Result<()> {
        if !changes.iter().any(deletes_tracked_rows) {
            return Ok(());
        }
        let mut routers = HashMap::<PartitionBucketKey, Vec<_>>::new();
        for entry in retained {
            if Descriptor::is_router(&entry.index_file) {
                routers
                    .entry((partition_key(&entry.partition), entry.bucket))
                    .or_default()
                    .push(entry);
            }
        }
        if routers.is_empty() {
            return Ok(());
        }
        let mut coverage = None;
        for change in changes {
            if !deletes_tracked_rows(change) {
                continue;
            }
            let Some(candidates) =
                routers.get(&(partition_key(change.partition()), change.bucket()))
            else {
                continue;
            };
            let overlapping = overlapping_indexes(change, candidates.iter().copied());
            if overlapping.is_empty() {
                continue;
            }
            // Deleting a non-anchor column file can still expose an older indexed value.
            let ranges = coverage
                .get_or_insert_with(|| IndexSourceRanges::for_retained_centroids(base, changes));
            if overlapping.iter().any(|index| !ranges.covers(index))
                || self.changed_index(change, overlapping).await?.is_some()
            {
                return Err(index_conflict(
                    "Delete affects an active centroid index. Prepare the delete again or drop the index.",
                ));
            }
        }
        Ok(())
    }

    async fn changed_index<'a>(
        &self,
        change: &ManifestEntry,
        overlapping: Vec<&'a IndexManifestEntry>,
    ) -> Result<Option<&'a IndexManifestEntry>> {
        if overlapping.is_empty() {
            return Ok(None);
        }
        let written_fields = self.write_field_ids(change.file()).await?;
        Ok(overlapping.into_iter().find(|index| {
            let meta = index.index_file.global_index_meta.as_ref().unwrap();
            std::iter::once(&meta.index_field_id)
                .chain(meta.extra_field_ids.iter().flatten())
                .any(|id| written_fields.contains(id))
        }))
    }
}

struct IndexSourceRanges(HashMap<PartitionBucketKey, Vec<RowRange>>);

impl IndexSourceRanges {
    fn for_retained_centroids(base: &[ManifestEntry], changes: &[ManifestEntry]) -> Self {
        // Select each row group's anchor before applying the delete. A concurrent
        // column update shares the same row IDs but cannot replace a deleted anchor,
        // even when the anchor omitted the vector column.
        let mut anchors = HashMap::new();
        for entry in base {
            let Some(range) = entry.file().row_id_range() else {
                continue;
            };
            if !is_data_evolution_normal_file(entry.file()) {
                continue;
            }
            let key = (partition_key(entry.partition()), entry.bucket(), range);
            let anchor = anchors.entry(key).or_insert(entry);
            if data_evolution_anchor_key(entry.file()) < data_evolution_anchor_key(anchor.file()) {
                *anchor = entry;
            }
        }
        let entries = anchors.into_values().chain(changes).cloned().collect();
        Self::from_active(merge_active_entries(entries))
    }

    fn from_active(entries: Vec<ManifestEntry>) -> Self {
        let mut ranges: HashMap<PartitionBucketKey, Vec<RowRange>> = HashMap::new();
        for entry in entries {
            if let Some((start, end)) = entry.file().row_id_range() {
                ranges
                    .entry((partition_key(entry.partition()), entry.bucket()))
                    .or_default()
                    .push(RowRange::new(start, end));
            }
        }
        for group in ranges.values_mut() {
            *group = merge_row_ranges(std::mem::take(group));
        }
        Self(ranges)
    }

    fn covers(&self, entry: &IndexManifestEntry) -> bool {
        let meta = entry.index_file.global_index_meta.as_ref().unwrap();
        self.0
            .get(&(partition_key(&entry.partition), entry.bucket))
            .is_some_and(|ranges| {
                let first = ranges.partition_point(|range| range.to() < meta.row_range_start);
                ranges.get(first).is_some_and(|range| {
                    range.from() <= meta.row_range_start && meta.row_range_end <= range.to()
                })
            })
    }
}

fn overlapping_indexes<'a>(
    change: &ManifestEntry,
    indexes: impl Iterator<Item = &'a IndexManifestEntry>,
) -> Vec<&'a IndexManifestEntry> {
    let Some((start, end)) = change.file().row_id_range() else {
        return Vec::new();
    };
    indexes
        .filter(|index| {
            let meta = index.index_file.global_index_meta.as_ref().unwrap();
            same_index_partition(&index.partition, change.partition())
                && index.bucket == change.bucket()
                && ranges_overlap(start, end, meta.row_range_start, meta.row_range_end)
        })
        .collect()
}

fn router_key<'a>(
    entry: &'a IndexManifestEntry,
    meta: &crate::spec::GlobalIndexMeta,
) -> (Vec<u8>, i32, &'a str, i32, i64) {
    (
        partition_key(&entry.partition),
        entry.bucket,
        &entry.index_file.index_type,
        meta.index_field_id,
        meta.row_range_start,
    )
}

fn index_conflict(message: impl Into<String>) -> crate::Error {
    crate::Error::CommitConflict {
        message: message.into(),
    }
}

fn partition_key(partition: &[u8]) -> Vec<u8> {
    if is_empty_partition(partition) {
        Vec::new()
    } else {
        partition.to_vec()
    }
}
