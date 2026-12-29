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

//! Append missing row-ID coverage as independent index runs. Select adjacent
//! runs with the shared UniversalCompaction policy and rebuild selected ranges
//! from current data, atomically retiring their old payloads.

use super::*;
use crate::spec::{DataEvolutionIndexSourceMeta, GlobalIndexColumnUpdateAction};
use crate::table::global_index_build_common::{
    resolve_index_fields, GlobalIndexBuildView, IndexColumns,
};
use crate::table::global_index_schema::GlobalIndexSchema;
use crate::table::global_index_types::{builtin_vector_index_type, global_index_identity_type};
use crate::table::index_build::full_text::{full_text_config, native_full_text_options};
use crate::table::source::exclude_row_ranges;
use crate::table::universal_compaction::{Run, UniversalCompaction};
use crate::table::vector_search_common::{find_metric_conflict, read_index_vector_semantics};
use crate::table::{merge_row_ranges, RowRange};
use crate::vindex::pkvector::metric::VectorSearchMetric;
use futures::future::try_join_all;
use std::collections::BTreeMap;

#[cfg(test)]
mod tests;

type UnitKey = (Vec<u8>, i32, i64);
type IndexFileKey = (Vec<u8>, i32, String);

fn index_file_key(entry: &IndexManifestEntry) -> IndexFileKey {
    (
        entry.partition.clone(),
        entry.bucket,
        entry.index_file.file_name.clone(),
    )
}

pub(super) struct MaintenancePlan {
    replaced: HashSet<IndexFileKey>,
    pub deletions: Vec<CommitMessage>,
    pub needs_build: bool,
    build_ranges: HashMap<(Vec<u8>, i32), Vec<RowRange>>,
    training_groups: Vec<RowRange>,
}

impl MaintenancePlan {
    pub(super) fn can_expand_training_range(&self, range: &RowRange) -> bool {
        self.training_groups
            .iter()
            .any(|group| group.from() <= range.from() && range.to() <= group.to() && group != range)
    }

    pub(super) fn build_view(&self, source: &GlobalIndexBuildView) -> GlobalIndexBuildView {
        let view = if self.replaced.is_empty() {
            source.clone()
        } else {
            source.filter_indexes(|entry| !self.replaced.contains(&index_file_key(entry)))
        };
        view.filter_sources(|entry| {
            let Some((start, end)) = entry.file().row_id_range() else {
                return false;
            };
            let Some(ranges) = self
                .build_ranges
                .get(&(partition_key(entry.partition()), entry.bucket()))
            else {
                return false;
            };
            let first = ranges.partition_point(|range| range.to() < start);
            ranges.get(first).is_some_and(|range| range.from() <= end)
        })
    }
}

fn partition_key(bytes: &[u8]) -> Vec<u8> {
    if super::super::is_empty_partition(bytes) {
        vec![]
    } else {
        bytes.to_vec()
    }
}

// Automatic maintenance owns only range shards declared on the original field.
async fn previous_automatic_index(
    table: &Table,
    entry: &IndexManifestEntry,
    previous_types: &mut HashMap<(i64, i64), Option<String>>,
) -> Result<bool> {
    let file = &entry.index_file;
    if crate::table::centroid_index::Descriptor::is_wrapped(file) {
        return Ok(false);
    }
    let meta = file.global_index_meta.as_ref().unwrap();
    let Some(bytes) = meta.source_meta.as_deref() else {
        return Ok(false);
    };
    if !DataEvolutionIndexSourceMeta::is_data_evolution_meta(Some(bytes)) {
        return Ok(false);
    }
    let source = DataEvolutionIndexSourceMeta::deserialize(bytes)?;
    let id = source.source_schema_id();
    let scan = if id < 0 { source.scan_snapshot_id() } else { 0 };
    if let std::collections::hash_map::Entry::Vacant(slot) = previous_types.entry((id, scan)) {
        // DEIX v1 only recorded the scan snapshot. Never guess after expiration.
        let schema_id = if id < 0 {
            table
                .snapshot_manager()
                .try_get_snapshot(scan)
                .await?
                .map(|s| s.schema_id())
        } else {
            Some(id)
        };
        let schema = match schema_id {
            Some(id) if id != table.schema().id() => {
                table.schema_manager().schema_if_exists(id).await?
            }
            _ => None,
        };
        let previous = match schema {
            Some(schema) => crate::table::global_index_options::declarations(&schema)?
                .into_iter()
                .find(|d| {
                    crate::table::find_field_id_by_name(schema.fields(), &d.column)
                        == Some(meta.index_field_id)
                })
                .map(|d| d.index_type),
            None => None,
        };
        slot.insert(previous);
    }
    Ok(
        previous_types[&(id, scan)].as_deref()
            == Some(global_index_identity_type(&file.index_type)),
    )
}

// Maintenance runs after publication. Check incompatible surviving indexes before
// publishing an append, while the caller can still safely retry it.
impl TableCommit {
    pub(in crate::table::table_commit) async fn check_automatic_vector_switch(
        &self,
        indexes: &[IndexManifestEntry],
    ) -> Result<()> {
        if self.table.schema().core_options().write_only()?
            || !indexes
                .iter()
                .any(|e| builtin_vector_index_type(&e.index_file.index_type).is_some())
        {
            return Ok(());
        }
        // A historical writer can outlive the automatic index declaration.
        let table = &self.post_commit_table().await?;
        let core = table.schema().core_options();
        if !core.vector_index_enabled() || core.write_only()? {
            return Ok(());
        }
        for definition in definitions(table)? {
            if !crate::vindex::is_vindex_index_type(&definition.index_type) {
                continue;
            }
            let field = crate::table::global_index_build_common::vector::find_index_field(
                table,
                &definition.column,
            )?;
            let mut previous_types = HashMap::new();
            let mut retained = Vec::new();
            for entry in indexes {
                let file = &entry.index_file;
                if file
                    .global_index_meta
                    .as_ref()
                    .is_some_and(|m| m.index_field_id == field.id())
                    && builtin_vector_index_type(&file.index_type)
                        .is_some_and(|kind| kind != definition.index_type)
                    && !previous_automatic_index(table, entry, &mut previous_types).await?
                {
                    retained.push(entry);
                }
            }
            if retained.is_empty() {
                continue;
            }
            let options = crate::vindex::VindexVectorIndexOptions::new(
                table.schema().options(),
                &definition.options,
                &definition.index_type,
                field,
            )?;
            let expected = VectorSearchMetric::parse(&options.native_options["metric"])?;
            if let Some(entry) = find_metric_conflict(table, retained, Some(expected)).await? {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Cannot change automatic vector metric on '{}' while retaining index '{}'",
                        definition.column, entry.index_file.index_type
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }
}

pub(super) async fn plan(
    table: &Table,
    definition: &Definition,
    data: &[ManifestEntry],
    indexes: &[IndexManifestEntry],
) -> Result<MaintenancePlan> {
    plan_impl(table, definition, data, indexes, false).await
}

/// A native training constraint may require a larger unit than an independent
/// leaf. Retry once with complete pending groups, preserving the declared codec.
pub(super) async fn plan_for_training(
    table: &Table,
    definition: &Definition,
    data: &[ManifestEntry],
    indexes: &[IndexManifestEntry],
) -> Result<MaintenancePlan> {
    plan_impl(table, definition, data, indexes, true).await
}

async fn plan_impl(
    table: &Table,
    definition: &Definition,
    data: &[ManifestEntry],
    indexes: &[IndexManifestEntry],
    force_training_merge: bool,
) -> Result<MaintenancePlan> {
    let mut options = table.schema().options().clone();
    options.extend(definition.options.clone());
    let core = CoreOptions::new(&options);
    let strategy = UniversalCompaction::from_options(&options, "global-index.")?;
    let width = match definition.index_type.as_str() {
        "rtree" => core.rtree_index_records_per_file()?,
        "btree" | "bitmap" | "multivalue" | "fm" => core.sorted_index_records_per_range()?,
        _ => core.global_index_row_count_per_shard()?,
    };
    let fields = resolve_index_fields(
        table,
        &IndexColumns::Columns(vec![definition.column.clone()]),
        &definition.index_type,
    )?;
    let field_id = fields[0].id();
    let vector_options = if crate::vindex::is_vindex_index_type(&definition.index_type) {
        let routed =
            crate::table::vindex_index_build_builder::centroid::CentroidBuildOptions::resolve(
                table.schema().options(),
                &definition.options,
                &HashMap::new(),
                &definition.index_type,
                &definition.column,
            )?
            .is_some()
                || indexes.iter().any(|entry| {
                    entry.kind == FileKind::Add
                        && global_index_identity_type(&entry.index_file.index_type)
                            == definition.index_type
                        && entry
                            .index_file
                            .global_index_meta
                            .as_ref()
                            .is_some_and(|meta| meta.index_field_id == field_id)
                        && crate::table::centroid_index::Descriptor::is_wrapped(&entry.index_file)
                });
        // Range maintenance must not retire siblings or replace a routed
        // generation with a partial rebuild over the pending input files.
        if routed {
            return Ok(MaintenancePlan {
                replaced: HashSet::new(),
                deletions: vec![],
                needs_build: false,
                build_ranges: HashMap::new(),
                training_groups: vec![],
            });
        }
        let options = crate::vindex::VindexVectorIndexOptions::new(
            table.schema().options(),
            &definition.options,
            &definition.index_type,
            fields[0],
        )?;
        VectorSearchMetric::parse(&options.native_options["metric"])?;
        Some(options)
    } else {
        None
    };
    let full_text_definition = if definition.index_type == "full-text" {
        Some(full_text_config(&native_full_text_options(&options))?)
    } else {
        None
    };
    let mut desired: HashMap<UnitKey, Vec<RowRange>> = HashMap::new();
    for entry in data {
        if *entry.kind() != FileKind::Add {
            continue;
        }
        let Some((start, end)) = entry.file().row_id_range() else {
            return Err(crate::Error::DataInvalid {
                message: "Automatic index maintenance requires assigned source row IDs".into(),
                source: None,
            });
        };
        if start < 0 || end < start {
            return Err(crate::Error::DataInvalid {
                message: "Invalid source row-ID range for automatic index maintenance".into(),
                source: None,
            });
        }
        for shard in start / width..=end / width {
            let from = shard.saturating_mul(width);
            let to = from.saturating_add(width - 1);
            desired
                .entry((partition_key(entry.partition()), entry.bucket(), shard))
                .or_default()
                .push(RowRange::new(start.max(from), end.min(to)));
        }
    }
    let desired = desired
        .into_iter()
        .map(|(key, ranges)| (key, merge_row_ranges(ranges)))
        .collect::<HashMap<_, _>>();
    let selected = indexes
        .iter()
        .filter(|entry| {
            entry.kind == FileKind::Add
                && (global_index_identity_type(&entry.index_file.index_type)
                    == definition.index_type
                    || vector_options.is_some()
                        && builtin_vector_index_type(&entry.index_file.index_type).is_some())
                && entry
                    .index_file
                    .global_index_meta
                    .as_ref()
                    .is_some_and(|meta| {
                        meta.index_field_id == field_id
                            && meta.extra_field_ids.as_ref().is_none_or(Vec::is_empty)
                    })
        })
        .collect::<Vec<_>>();
    let refresh_supported = definition.index_type == "rtree"
        || (definition.index_type == "multivalue"
            && crate::table::index_build::array_row::row_element(fields[0]).is_some());
    let stale = if refresh_supported
        && table.schema().core_options().data_evolution_enabled()
        && core.global_index_column_update_action()? == GlobalIndexColumnUpdateAction::Ignore
    {
        crate::table::global_index_freshness::stale_single_column_index_files(
            table, data, &selected, fields[0],
        )
        .await?
    } else {
        HashSet::new()
    };
    let mut current: HashMap<UnitKey, Vec<&IndexManifestEntry>> = HashMap::new();
    let mut replaced = HashSet::new();
    let mut index_schema = GlobalIndexSchema::new(table);
    let mut vector_candidates = Vec::new();
    let mut previous_types = HashMap::new();
    for entry in selected.iter().copied() {
        let meta = entry.index_file.global_index_meta.as_ref().unwrap();
        let kind = global_index_identity_type(&entry.index_file.index_type);
        if kind != definition.index_type {
            if previous_automatic_index(table, entry, &mut previous_types).await? {
                replaced.insert(index_file_key(entry));
            }
            continue;
        }
        if stale.contains(entry.index_file.file_name.as_str())
            || !index_schema.compatible(&entry.index_file).await
        {
            replaced.insert(index_file_key(entry));
            continue;
        }
        if let Some(expected) = &full_text_definition {
            // Analyzer options change matching semantics. Independent leaves
            // must agree after applying native defaults and option aliases.
            let recorded = meta
                .index_meta
                .as_deref()
                .and_then(|bytes| serde_json::from_slice::<HashMap<String, String>>(bytes).ok())
                .and_then(|options| full_text_config(&options).ok());
            if recorded.as_ref() != Some(expected) {
                replaced.insert(index_file_key(entry));
                continue;
            }
        }
        if meta.row_range_start < 0 || meta.row_range_end < meta.row_range_start {
            return Err(crate::Error::DataInvalid {
                message: "Invalid global index row-ID range during maintenance".into(),
                source: None,
            });
        }
        let shard = meta.row_range_start / width;
        let key = (partition_key(&entry.partition), entry.bucket, shard);
        let contained = desired.get(&key).is_some_and(|groups| {
            groups.iter().any(|group| {
                group.from() <= meta.row_range_start && meta.row_range_end <= group.to()
            })
        });
        if shard != meta.row_range_end / width || !contained {
            // Row removal or shard-boundary changes cannot leave stale coverage.
            replaced.insert(index_file_key(entry));
        } else if vector_options.is_some() {
            vector_candidates.push((key, entry));
        } else {
            current.entry(key).or_default().push(entry);
        }
    }
    if let Some(options) = &vector_options {
        // Only files that could be retained need a native definition check.
        for batch in vector_candidates.chunks(core.global_index_thread_num()?) {
            let mut checks = Vec::with_capacity(batch.len());
            for (key, entry) in batch {
                checks.push(async move {
                    let compatible =
                        read_index_vector_semantics(table.file_io(), table.location(), entry)
                            .await?
                            .is_some_and(|persisted| persisted.matches_options(options));
                    Ok::<_, crate::Error>((key, *entry, compatible))
                });
            }
            for (key, entry, compatible) in try_join_all(checks).await? {
                if compatible {
                    current.entry(key.clone()).or_default().push(entry);
                } else {
                    replaced.insert(index_file_key(entry));
                }
            }
        }
    }
    for files in current.values_mut() {
        retire_overlaps(files, &mut replaced);
    }
    let mut build_ranges: HashMap<(Vec<u8>, i32), Vec<RowRange>> = HashMap::new();
    let mut training_groups = Vec::new();
    for ((partition, bucket, shard), groups) in desired {
        let files = current
            .remove(&(partition.clone(), bucket, shard))
            .unwrap_or_default();
        for group in groups {
            let existing = files
                .iter()
                .copied()
                .filter(|entry| {
                    let meta = entry.index_file.global_index_meta.as_ref().unwrap();
                    group.from() <= meta.row_range_start && meta.row_range_end <= group.to()
                })
                .collect::<Vec<_>>();
            let covered =
                merge_row_ranges(existing.iter().map(|entry| index_range(entry)).collect());
            let missing = exclude_row_ranges(std::slice::from_ref(&group), &covered);
            let mut runs = existing
                .iter()
                .map(|&entry| IndexRun {
                    range: index_range(entry),
                    index: Some(entry),
                })
                .chain(
                    missing
                        .iter()
                        .cloned()
                        .map(|range| IndexRun { range, index: None }),
                )
                .collect::<Vec<_>>();
            // Increasing row IDs act as append sequence: newest runs first, as
            // in PK L0 selection. Only adjacent ranges of one group may merge.
            runs.sort_by_key(|run| std::cmp::Reverse(run.range.from()));
            let candidates = runs
                .iter()
                .map(|run| Run {
                    size: run.range.to() as u128 - run.range.from() as u128 + 1,
                    stop_before_large: true,
                })
                .collect::<Vec<_>>();
            let mut pending = missing;
            if let Some(count) = strategy.pick(&candidates, 0).filter(|&count| count >= 2) {
                for run in &runs[..count] {
                    if let Some(entry) = run.index {
                        replaced.insert(index_file_key(entry));
                    }
                    pending.push(run.range.clone());
                }
            }
            let mut pending = merge_row_ranges(pending);
            if pending.is_empty() {
                continue;
            }
            if pending.as_slice() != std::slice::from_ref(&group) && vector_options.is_some() {
                training_groups.push(group.clone());
                if force_training_merge {
                    replaced.extend(existing.iter().map(|entry| index_file_key(entry)));
                    pending = vec![group];
                }
            }
            build_ranges
                .entry((partition.clone(), bucket))
                .or_default()
                .extend(pending);
        }
    }
    let mut deletions: BTreeMap<(Vec<u8>, i32), CommitMessage> = BTreeMap::new();
    for entry in selected {
        if replaced.contains(&index_file_key(entry)) {
            deletions
                .entry((entry.partition.clone(), entry.bucket))
                .or_insert_with(|| {
                    CommitMessage::new(entry.partition.clone(), entry.bucket, vec![])
                })
                .deleted_index_files
                .push(entry.index_file.clone());
        }
    }
    let build_ranges = build_ranges
        .into_iter()
        .map(|(key, ranges)| (key, merge_row_ranges(ranges)))
        .collect::<HashMap<_, _>>();
    Ok(MaintenancePlan {
        replaced,
        deletions: deletions.into_values().collect(),
        needs_build: !build_ranges.is_empty(),
        build_ranges,
        training_groups,
    })
}

struct IndexRun<'a> {
    range: RowRange,
    index: Option<&'a IndexManifestEntry>,
}

fn index_range(entry: &IndexManifestEntry) -> RowRange {
    let meta = entry.index_file.global_index_meta.as_ref().unwrap();
    RowRange::new(meta.row_range_start, meta.row_range_end)
}

/// Adjacent fragments are legitimate runs; overlapping coverage must be
/// replaced before incremental builds can safely reuse the remaining files.
fn retire_overlaps(files: &mut Vec<&IndexManifestEntry>, replaced: &mut HashSet<IndexFileKey>) {
    files.sort_by_key(|entry| {
        entry
            .index_file
            .global_index_meta
            .as_ref()
            .unwrap()
            .row_range_start
    });
    let mut first = 0;
    while first < files.len() {
        let mut end = index_range(files[first]).to();
        let mut next = first + 1;
        while next < files.len() && index_range(files[next]).from() <= end {
            end = end.max(index_range(files[next]).to());
            next += 1;
        }
        if next > first + 1 {
            replaced.extend(files[first..next].iter().map(|entry| index_file_key(entry)));
        }
        first = next;
    }
    files.retain(|entry| !replaced.contains(&index_file_key(entry)));
}
