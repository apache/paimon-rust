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

//! Restore transported plans only after proving their files and logical groups.

use super::*;

fn same_path(a: &str, b: &str) -> bool {
    fn local(path: &str) -> Option<&str> {
        path.strip_prefix("file:/")
            .or_else(|| path.starts_with('/').then_some(path))
            .map(|path| path.trim_start_matches('/'))
    }
    a == b || matches!((local(a),local(b)), (Some(a),Some(b)) if a == b)
}

/// Resolve the captured file selection once for both the full inventory and
/// the files required by the reader's projection.
enum RestoreSource {
    Snapshot(Option<i64>),
    BatchEvents(Vec<(String, Option<i64>)>),
    Stream,
}

impl RestoreSource {
    async fn resolve(
        base: &PaimonTableScan<'_>,
        scan: &PaimonTableScan<'_>,
        snapshot: &Snapshot,
        streaming: bool,
        splits: &[DataSplit],
    ) -> crate::Result<(Self, Plan)> {
        let incremental =
            !base.full_scan && base.table.schema().core_options().has_incremental_scan();
        let mismatch = || {
            super::super::query_auth::unsupported(
                "transported splits do not match the incremental window",
            )
        };
        if streaming && base.full_scan {
            return Err(mismatch());
        }
        let source = if streaming && base.table.schema().core_options().latest_delta() {
            // This batch-only mode uses the streaming split flag. Recheck only
            // its captured delta, even if a newer snapshot has been published.
            Self::BatchEvents(
                crate::table::IncrementalScanMode::Delta
                    .event_manifest_list(snapshot)
                    .into_iter()
                    .collect(),
            )
        } else if streaming && incremental && base.read_snapshot().is_some() {
            // The wire split records the batch end. Replanning against today's
            // EARLIEST can reject a pruned prefix or move a timestamp tie.
            Self::BatchEvents(Self::batch_event_lists(base, scan, snapshot, splits).await?)
        } else if streaming {
            // Java uses the same wire flag for a checkpoint delta and a
            // combined batch. Check the actual files before applying startup
            // options, even when the checkpoint equals the batch end.
            let events = Self::Stream.plan(scan, snapshot).await?;
            let primary_key = !scan.table.schema().primary_keys().is_empty();
            if !incremental || contains_events(&events, splits, snapshot.id(), primary_key) {
                return Ok((Self::Stream, events));
            }
            let lists = Self::batch_event_lists(base, scan, snapshot, splits).await?;
            Self::BatchEvents(lists)
        } else {
            if incremental {
                return Err(mismatch());
            }
            let (selected, since) = base.batch_snapshot_at(Some(snapshot.clone())).await?;
            if selected.as_ref().map(Snapshot::id) != Some(snapshot.id()) {
                return Err(super::super::query_auth::unsupported(
                    "transported splits do not match the creation-time selection",
                ));
            }
            // A creation-time scan can select a complete snapshot below the
            // captured head. After its predecessor expires that snapshot may
            // now look like a file-time scan. Only EARLIEST can be ambiguous.
            let below_head = base
                .read_snapshot()
                .and_then(|view| view.snapshot())
                .is_some_and(|head| snapshot.id() < head.id());
            let mut cutoff = since;
            if let Some(time) = since {
                let first_retained = snapshot.id() > 1
                    && snapshot.time_millis() as i64 > time
                    && base
                        .table
                        .schema()
                        .core_options()
                        .scan_creation_time_millis()?
                        .is_some()
                    && base.table.snapshot_manager().earliest_snapshot_id().await?
                        == Some(snapshot.id());
                if first_retained
                    && (below_head || contains_older_file(splits, snapshot.id(), time)?)
                {
                    cutoff = None;
                } else if below_head {
                    return Err(super::super::query_auth::unsupported(
                        "transported splits do not match the creation-time selection",
                    ));
                }
            }
            Self::Snapshot(cutoff)
        };
        let plan = source.plan(scan, snapshot).await?;
        Ok((source, plan))
    }

    async fn batch_event_lists(
        base: &PaimonTableScan<'_>,
        scan: &PaimonTableScan<'_>,
        snapshot: &Snapshot,
        splits: &[DataSplit],
    ) -> crate::Result<Vec<(String, Option<i64>)>> {
        let mismatch = || {
            super::super::query_auth::unsupported(
                "transported splits do not match the incremental window",
            )
        };
        // SPLIT_V1 fixes the end. Resolve stable tags with the same priority
        // as planning. Only timestamp ties need the transported files below.
        let options = base.table.schema().core_options();
        let manager = base.table.snapshot_manager();
        let end_id = snapshot.id();
        let head = base.read_snapshot().and_then(|view| view.snapshot());
        let earliest = manager.earliest_snapshot_id().await?.ok_or_else(mismatch)?;
        let mut first = earliest;
        let mut tied_start = None;
        if let Some((start, end)) = options.incremental_between()? {
            let tags = base.table.tag_manager();
            let pair = tags
                .get_for_scan(start)
                .await?
                .zip(tags.get_for_scan(end).await?);
            let (from, to) = match pair {
                Some((from, to)) if options.incremental_between_tag_to_snapshot()? => {
                    (from.id(), to.id())
                }
                Some(_) => return Err(mismatch()),
                None => start
                    .parse::<i64>()
                    .ok()
                    .zip(end.parse::<i64>().ok())
                    .ok_or_else(mismatch)?,
            };
            if !(0..end_id).contains(&from) || head.map_or(to, |h| to.min(h.id())) != end_id {
                return Err(mismatch());
            }
            first = first.max(from + 1);
        } else if let Some((start, end)) = options.incremental_timestamp_window()? {
            if start >= end || snapshot.time_millis() as i64 > end {
                return Err(mismatch());
            }
            // Use the same retained IDs as planning. An exact tie may have
            // resolved differently before a prefix of the history expired.
            let upper = head.map_or(end_id, Snapshot::id);
            let ids = manager.retained_ids(earliest, upper).await?;
            if end_id < upper
                && (snapshot.time_millis() as i64) < end
                && manager
                    .earlier_or_equal_in(&ids, end)
                    .await?
                    .is_none_or(|selected| selected.id() != end_id)
            {
                return Err(mismatch());
            }
            first = manager
                .first_id_at_or_after_in(&ids, start)
                .await?
                .ok_or_else(mismatch)?;
            if first <= end_id && manager.get_snapshot(first).await?.time_millis() as i64 == start {
                // The first match is excluded unless an older tie could have expired.
                if first > earliest || first == 1 {
                    first += 1;
                }
                tied_start = Some(start);
            }
        }
        let mode = options.incremental_event_mode()?.resolve(&base.table);
        if mode == crate::table::IncrementalScanMode::Diff {
            return Err(mismatch());
        }
        // Walk backwards to the oldest supplied event. All commits strictly
        // after the lower timestamp must still participate in PK merging.
        let mut pending: HashSet<_> = splits
            .iter()
            .filter(|s| tied_start.is_some() && s.is_streaming() && s.snapshot_id() == end_id)
            .flat_map(DataSplit::data_files)
            .map(|file| file.file_name.as_str())
            .collect();
        let mut lists = Vec::new();
        let mut probe = scan.clone();
        probe.incremental_split_mode = Some(IncrementalSplitMode::Batch);
        for id in (first..=end_id).rev() {
            let prior;
            let event = if id == end_id {
                snapshot
            } else {
                prior = manager.get_snapshot(id).await?;
                &prior
            };
            if pending.is_empty() && tied_start == Some(event.time_millis() as i64) {
                break;
            }
            let Some((name, size)) = mode.event_manifest_list(event) else {
                continue;
            };
            if !pending.is_empty() {
                let entries = probe
                    .read_filtered_manifest_entries(
                        ManifestListSource::IncrementalList(&name, size),
                        None,
                        &mut ScanStats::default(),
                    )
                    .await?;
                for entry in entries {
                    pending.remove(entry.file().file_name.as_str());
                }
            }
            lists.push((name, size));
        }
        lists.reverse();
        Ok(lists)
    }

    async fn plan(&self, scan: &PaimonTableScan<'_>, snapshot: &Snapshot) -> crate::Result<Plan> {
        let mut stats = ScanStats::default();
        let plan = match self {
            Self::Snapshot(since) => {
                scan.validate_read_options()?;
                scan.plan_snapshot_from_lists(
                    snapshot,
                    ManifestListSource::Snapshot(snapshot, *since),
                    scan.projected_read_field_ids.as_deref(),
                    &mut stats,
                )
                .await?
            }
            Self::BatchEvents(lists) => {
                scan.plan_incremental_lists(snapshot, lists.clone(), &mut stats)
                    .await?
            }
            Self::Stream => {
                let mut files = Vec::new();
                if snapshot.commit_kind() == &CommitKind::APPEND
                    || (snapshot.commit_kind() == &CommitKind::OVERWRITE
                        && streams_append_overwrite(scan.table.schema()))
                {
                    files = scan
                        .plan_snapshot_delta(snapshot, &mut stats)
                        .await?
                        .into_splits();
                }
                if snapshot.changelog_manifest_list().is_some() {
                    files.extend(
                        scan.plan_snapshot_changelog(snapshot, &mut stats)
                            .await?
                            .into_splits(),
                    );
                }
                Plan::new(files)
            }
        };
        scan.finish_plan(plan).await
    }
}

// This only chooses the manifest source. Every file, deletion vector and
// merge group is still checked against the chosen inventory below.
fn contains_events(plan: &Plan, splits: &[DataSplit], id: i64, primary_key: bool) -> bool {
    let names: HashSet<_> = plan
        .splits()
        .iter()
        .flat_map(DataSplit::data_files)
        .map(|file| file.file_name.as_str())
        .collect();
    splits
        .iter()
        .filter(|split| split.is_streaming() && split.snapshot_id() == id)
        .all(|split| {
            // The stream split generator emits raw PK events. A non-raw
            // group belongs to a batch even if only its last file remains.
            (!primary_key || split.raw_convertible())
                && split
                    .data_files()
                    .iter()
                    .all(|file| names.contains(file.file_name.as_str()))
        })
}

fn contains_older_file(splits: &[DataSplit], id: i64, time: i64) -> crate::Result<bool> {
    let zone = jiff::tz::TimeZone::system();
    for file in splits
        .iter()
        .filter(|s| !s.is_streaming() && s.snapshot_id() == id)
        .flat_map(DataSplit::data_files)
    {
        if file
            .creation_time_epoch_millis_in_zone(&zone)?
            .is_none_or(|created| created < time)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn preserves_merge(split: &DataSplit, group: &DataSplit) -> bool {
    group.raw_convertible()
        || (!split.raw_convertible()
            && group
                .data_files()
                .iter()
                .all(|file| split.data_files().contains(file)))
}

pub(super) async fn validate(
    scan: &TableScan<'_>,
    splits: &[DataSplit],
    grant: &Arc<super::super::query_auth::QueryAuthGrant>,
) -> crate::Result<Vec<DataSplit>> {
    let TableScanKind::Paimon(base) = &scan.0 else {
        return Err(super::super::query_auth::unsupported(
            "only Paimon data splits carry query authorization",
        ));
    };
    let data_evolution = base.table.schema().core_options().data_evolution_enabled();
    let mut plans = HashMap::new();
    let mut normalized = Vec::with_capacity(splits.len());
    if let Some(view) = base.read_snapshot() {
        // Validate the upper bound here. RestoreSource checks the split's
        // actual selection against its manifests, including retained prefixes.
        let options = base.table.schema().core_options();
        let events = !base.full_scan && options.has_incremental_scan() && !options.latest_delta();
        let creation = !base.full_scan && options.scan_creation_time_millis()?.is_some();
        if splits.iter().any(|split| match view.snapshot() {
            None => !split.data_files().is_empty(),
            Some(head)
                if (split.is_streaming() && events) || (!split.is_streaming() && creation) =>
            {
                split.snapshot_id() > head.id()
            }
            Some(head) => split.snapshot_id() != head.id(),
        }) {
            return Err(super::super::query_auth::unsupported(
                "transported splits address another captured snapshot",
            ));
        }
    }
    for split in splits {
        let key = (split.snapshot_id(), split.is_streaming());
        if let std::collections::hash_map::Entry::Vacant(entry) = plans.entry(key) {
            let snapshot = match base.read_snapshot().and_then(|view| view.snapshot()) {
                Some(snapshot) if snapshot.id() == split.snapshot_id() => snapshot.clone(),
                _ => {
                    base.table
                        .snapshot_manager()
                        .get_snapshot(split.snapshot_id())
                        .await?
                }
            };
            let mut scan = base.restricted_by(grant);
            // Keep overlapping key runs together, but never require files
            // that were only packed together to reach the target split size.
            scan.table =
                ScanTable::Owned(Arc::new(base.table.copy_with_options(HashMap::from([(
                    "source.split.target-size".into(),
                    "1b".into(),
                )]))));
            scan.scan_all_files = splits.iter().any(|s| {
                s.snapshot_id() == split.snapshot_id()
                    && s.data_files().iter().any(|file| file.level == 0)
            });
            // Only the transported partition/bucket pairs can supply inputs.
            // Other buckets may contain legacy files without creation times.
            let mut buckets = HashMap::<_, HashSet<_>>::new();
            for s in splits
                .iter()
                .filter(|s| (s.snapshot_id(), s.is_streaming()) == key)
            {
                buckets
                    .entry(s.partition().to_serialized_bytes())
                    .or_default()
                    .insert(s.bucket());
            }
            let fields = scan.table.schema().partition_fields();
            if !fields.is_empty() {
                scan.partition_filter = Some(PartitionFilter::from_partition_set(
                    buckets.keys().cloned().collect(),
                    &fields,
                )?);
            }
            let selection = scan.split_selection.get_or_insert_with(Default::default);
            selection.selected_bucket = base.selected_bucket()?;
            selection.restored_buckets = Some(Arc::new(buckets));
            // A reader can consume a broader plan. Keep its complete inventory
            // separate from the groups required after safe key pruning.
            let projected = scan.clone();
            let filtered = !scan.data_predicates.is_empty();
            scan.data_predicates.clear();
            scan.bucket_predicate = None;
            scan.projected_read_field_ids = None;
            let (source, plan) =
                RestoreSource::resolve(base, &scan, &snapshot, split.is_streaming(), splits)
                    .await?;
            let required = if data_evolution || filtered {
                Some(source.plan(&projected, &snapshot).await?)
            } else {
                None
            };
            entry.insert((plan, required));
        }
        let (plan, required) = &plans[&key];
        // First-row and deletion-vector event scans can distribute raw
        // files individually even when their primary key ranges overlap.
        let file_sharded_events = split.is_streaming()
            && !base.table.schema().primary_keys().is_empty()
            && base.can_shard_pk_files()?;
        let candidates: Vec<_> = plan
            .splits()
            .iter()
            .filter(|candidate| {
                candidate.partition() == split.partition()
                    && candidate.bucket() == split.bucket()
                    && same_path(candidate.bucket_path(), split.bucket_path())
                    && split
                        .declared_total_buckets()
                        .is_none_or(|total| total == candidate.total_buckets())
            })
            .collect();
        let mut seen = HashSet::new();
        let mut canonical = split.clone();
        for (index, file) in split.data_files().iter().enumerate() {
            if !seen.insert(&file.file_name) {
                return Err(super::super::query_auth::unsupported(
                    "transported split repeats a physical data file",
                ));
            }
            let source = candidates.iter().find_map(|candidate| {
                candidate
                    .data_files()
                    .iter()
                    .position(|known| known == file)
                    .map(|position| (*candidate, position))
            });
            let Some((source, position)) = source else {
                return Err(super::super::query_auth::unsupported(
                    "transported file is not part of this table's snapshot",
                ));
            };
            let deletion = |split: &DataSplit, index: usize| {
                split
                    .data_deletion_files()
                    .and_then(|files| files.get(index))
                    .and_then(Option::as_ref)
                    .cloned()
            };
            if deletion(split, index) != deletion(source, position) {
                return Err(super::super::query_auth::unsupported(
                    "transported deletion vector differs from the snapshot",
                ));
            }
            canonical = canonical.restore_bucket_layout(source);
            if let Some(required) = required.as_ref().filter(|_| data_evolution) {
                let needed: Vec<_> = source
                    .data_files()
                    .iter()
                    .filter(|file| {
                        required.splits().iter().any(|candidate| {
                            candidate.bucket() == split.bucket()
                                && candidate.partition() == split.partition()
                                && candidate.data_files().contains(file)
                        })
                    })
                    .collect();
                let supplied = source
                    .data_files()
                    .iter()
                    .filter(|file| split.data_files().contains(file))
                    .count();
                if needed.iter().any(|file| !split.data_files().contains(file))
                    || (!source.raw_convertible() && supplied > 1 && split.raw_convertible())
                {
                    return Err(super::super::query_auth::unsupported(
                        "transported split omits required column files or their row merging",
                    ));
                }
            } else if !file_sharded_events
                && !preserves_merge(split, source)
                && !required.as_ref().is_some_and(|plan| {
                    plan.splits().iter().any(|group| {
                        group.partition() == split.partition()
                            && group.bucket() == split.bucket()
                            && group.data_files().contains(file)
                            && preserves_merge(split, group)
                    })
                })
            {
                return Err(super::super::query_auth::unsupported(
                    "transported split omits files required for logical row merging",
                ));
            }
        }
        normalized.push(canonical);
    }
    Ok(normalized)
}
