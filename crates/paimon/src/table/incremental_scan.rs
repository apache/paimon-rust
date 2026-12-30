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

use super::{DataSplit, GlobalIndexResult, Plan, ScanStats, SnapshotManager, Table, TableScan};
use crate::spec::{CommitKind, CoreOptions, Snapshot};

// Tag snapshots can outlive their snapshot files. A timestamp before the
// first commit has no left endpoint and selects the complete end state.
struct DiffEndpoints {
    before: Option<Snapshot>,
    after: Snapshot,
}

enum Window {
    Ids(i64, i64, IncrementalScanMode),
    Diff(Box<DiffEndpoints>),
}

// Auto-tag periods can run counter to snapshot IDs. Only explicit tag pairs
// require increasing IDs, but both forms respect a captured head.
fn tag_diff_window(head: Option<&Snapshot>, before: Snapshot, after: Snapshot) -> Option<Window> {
    let after = match head {
        Some(head) if before.id() > head.id() => return None,
        Some(head) if after.id() > head.id() => head.clone(),
        _ => after,
    };
    if before.id() == after.id() {
        return None;
    }
    Some(Window::Diff(Box::new(DiffEndpoints {
        before: Some(before),
        after,
    })))
}

/// Java IncrementalDeltaStartingScanner.betweenTimestamps. Resolve both bounds
/// once; readers consume the resulting plan and never reselect a source window.
async fn timestamp_snapshot_range(
    manager: &SnapshotManager,
    latest: Snapshot,
    start: i64,
    end: i64,
    mode: IncrementalScanMode,
) -> crate::Result<Option<Window>> {
    // A captured first snapshot is the entire DIFF history even after its file expires.
    let diff_at_first_snapshot = mode == IncrementalScanMode::Diff && latest.id() == 1;
    let earliest = if diff_at_first_snapshot {
        latest.clone()
    } else {
        let Some(earliest) = manager.earliest_snapshot_through(latest.id()).await? else {
            return Ok(None);
        };
        earliest
    };
    if end < start {
        return Err(crate::Error::DataInvalid {
            message: format!("Ending timestamp {end} should be >= starting timestamp {start}"),
            source: None,
        });
    }
    if start == end || start > latest.time_millis() as i64 || end < earliest.time_millis() as i64 {
        return Ok(None);
    }
    // Fast-forward can leave a prefix of old snapshots on disk. Search the
    // same retained history for both bounds, including ties at EARLIEST.
    let mut ids = if diff_at_first_snapshot {
        vec![latest.id()]
    } else {
        manager.retained_ids(earliest.id(), latest.id()).await?
    };
    if mode == IncrementalScanMode::Diff {
        // Keep the captured head in the search even if its file has expired.
        if ids.last() != Some(&latest.id()) {
            ids.push(latest.id());
        }
        let before = manager
            .earlier_or_equal_in_with_latest(&ids, &latest, start)
            .await?;
        let after = manager
            .earlier_or_equal_in_with_latest(&ids, &latest, end)
            .await?
            .unwrap_or(latest);
        // IncrementalDiffStartingScanner.betweenTimestamps uses the earliest
        // retained state as the baseline once the first snapshot has expired.
        let before = before.or((earliest.id() != 1).then_some(earliest));
        return Ok(Some(Window::Diff(Box::new(DiffEndpoints {
            before,
            after,
        }))));
    }
    let before = manager.earlier_or_equal_in(&ids, start).await?;
    let after = manager
        .earlier_or_equal_in(&ids, end)
        .await?
        .unwrap_or(latest);
    Ok(Some(Window::Ids(
        before.map_or(earliest.id() - 1, |s| s.id()),
        after.id(),
        mode,
    )))
}

/// Java AbstractDataTableScan resolves a pair of tags before parsing numeric
/// IDs, even for numeric-looking tags. The current branch owns both lookups.
async fn snapshot_or_tag_range(
    table: &Table,
    head: Option<&Snapshot>,
    start: &str,
    end: &str,
) -> crate::Result<Option<Window>> {
    let options = table.schema().core_options();
    let tags = table.tag_manager();
    let invalid = |message| crate::Error::DataInvalid {
        message,
        source: None,
    };
    let tag_pair = tags
        .get_for_scan(start)
        .await?
        .zip(tags.get_for_scan(end).await?);
    let (start_id, end_id, mode) = match tag_pair {
        Some((from, to)) => {
            let mode = options.incremental_between_scan_mode()?;
            if !options.incremental_between_tag_to_snapshot()? {
                if to.id() < from.id() {
                    return Err(invalid(format!("Tag end {end} with snapshot id {} should be >= tag start {start} with snapshot id {}", to.id(), from.id())));
                }
                if to.id() == from.id() {
                    // Java Snapshot.equals ignores legacy logOffsets but
                    // retains operation and refresh progress.
                    if options.data_evolution_enabled()
                        && (!to.has_same_read_metadata(&from)
                            || to.operation() != from.operation()
                            || to.refresh_state() != from.refresh_state())
                    {
                        return Err(invalid(
                            "Tags refer to different snapshots with the same ID.".into(),
                        ));
                    }
                    return Ok(None);
                }
                return Ok(tag_diff_window(head, from, to));
            }
            if mode == IncrementalScanMode::Diff {
                return Err(crate::Error::Unsupported {
                    message: "Unsupported incremental scan mode DIFF for tag event ranges".into(),
                });
            }
            (from.id(), to.id(), mode)
        }
        None => {
            let (Ok(from), Ok(to)) = (start.parse::<i64>(), end.parse::<i64>()) else {
                return Err(invalid(format!("Didn't find two tags for start '{start}' and end '{end}', and they are not two snapshot Ids. Please set two tags or two snapshot Ids.")));
            };
            // Java only short-circuits equal numeric IDs. Tag event ranges
            // still check retention and keep their end ID when empty.
            if to < from {
                return Err(invalid(format!(
                    "Ending snapshotId should >= starting snapshotId {to}. [{from}]"
                )));
            }
            let mode = options.incremental_event_mode()?;
            if from == to {
                return Ok(None);
            }
            (from, to, mode)
        }
    };
    let manager = table.snapshot_manager();
    let Some(latest) = manager.get_latest_snapshot_id().await? else {
        return Ok(None);
    };
    let Some(earliest) = manager.earliest_snapshot_id().await? else {
        return Ok(None);
    };
    let min_start = if mode == IncrementalScanMode::Diff {
        earliest
    } else {
        earliest - 1
    };
    if start_id < min_start || end_id > latest {
        return Err(invalid(format!("The specified scan snapshotId range [{start_id}, {end_id}] is out of available snapshotId range [{earliest}, {latest}].")));
    }
    let end_id = match head {
        Some(head) if start_id > head.id() => return Ok(None),
        Some(head) => end_id.min(head.id()),
        None => end_id,
    };
    if mode == IncrementalScanMode::Diff {
        let before = match head {
            Some(head) if head.id() == start_id => head.clone(),
            _ => manager.get_snapshot(start_id).await?,
        };
        let after = if end_id == start_id {
            before.clone()
        } else {
            match head {
                Some(head) if head.id() == end_id => head.clone(),
                _ => manager.get_snapshot(end_id).await?,
            }
        };
        return Ok(Some(Window::Diff(Box::new(DiffEndpoints {
            before: Some(before),
            after,
        }))));
    }
    Ok(Some(Window::Ids(start_id, end_id, mode)))
}

/// Batch incremental scan mode.
///
/// Range semantics: `(start_exclusive, end_inclusive]` — start is exclusive and
/// end is inclusive. An empty range (`start == end`) yields an empty plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncrementalScanMode {
    /// Read data files from APPEND snapshots in the range (delta manifests).
    Delta,
    /// Read existing changelog manifest files in the range.
    ///
    /// Skips [`OVERWRITE`](crate::spec::CommitKind::OVERWRITE) snapshots and
    /// snapshots without a `changelog_manifest_list`. Reads persisted input or
    /// compaction-generated changelogs; it does not generate events during reads.
    Changelog,
    /// Resolve to [`Delta`](Self::Delta) when `changelog-producer=none`,
    /// otherwise to [`Changelog`](Self::Changelog).
    Auto,
    /// Diff before/after snapshot states. Combined DE plans select changed end rows.
    ///
    /// PK Diff supports only `merge-engine=deduplicate`. Planning compares the
    /// full table state at `start_exclusive` vs `end_inclusive` and yields
    /// per-(partition, bucket) [`IncrementalSplit::DiffPair`] units.
    Diff,
}

impl IncrementalScanMode {
    pub(super) fn resolve(self, table: &Table) -> Self {
        match self {
            Self::Auto
                if table
                    .schema()
                    .core_options()
                    .changelog_producer()
                    .eq_ignore_ascii_case("none") =>
            {
                Self::Delta
            }
            Self::Auto => Self::Changelog,
            mode => mode,
        }
    }

    pub(super) fn event_manifest_list(self, snapshot: &Snapshot) -> Option<(String, Option<i64>)> {
        match self {
            Self::Delta if snapshot.commit_kind() == &CommitKind::APPEND => Some((
                snapshot.delta_manifest_list().to_owned(),
                snapshot.delta_manifest_list_size(),
            )),
            Self::Changelog if snapshot.commit_kind() != &CommitKind::OVERWRITE => snapshot
                .changelog_manifest_list()
                .map(|name| (name.to_owned(), snapshot.changelog_manifest_list_size())),
            _ => None,
        }
    }
}

/// A unit of work produced by an incremental plan.
#[derive(Debug, Clone)]
pub enum IncrementalSplit {
    Data(DataSplit),
    /// Per-(partition, bucket) diff pair.
    DiffPair {
        before: Vec<DataSplit>,
        after: Vec<DataSplit>,
    },
}

/// Planned incremental scan: resolved mode plus splits.
#[derive(Debug, Clone)]
pub struct IncrementalPlan {
    mode: IncrementalScanMode,
    splits: Vec<IncrementalSplit>,
}

impl IncrementalPlan {
    pub fn new(mode: IncrementalScanMode, splits: Vec<IncrementalSplit>) -> Self {
        Self { mode, splits }
    }

    pub fn try_new(
        mode: IncrementalScanMode,
        splits: Vec<IncrementalSplit>,
    ) -> crate::Result<Self> {
        let plan = Self::new(mode, splits);
        plan.validate()?;
        Ok(plan)
    }

    /// Validate the plan at every point it crosses into a reader.
    ///
    /// `new` is retained for source compatibility, so callers can still build
    /// an invalid plan. Readers must call this method instead of assuming a
    /// plan came from the scanner.
    pub fn validate(&self) -> crate::Result<()> {
        if self.mode == IncrementalScanMode::Auto {
            return Err(crate::Error::DataInvalid {
                message: "Incremental plan mode Auto must be resolved before consumption"
                    .to_string(),
                source: None,
            });
        }
        if self.mode == IncrementalScanMode::Diff {
            let mut before_snapshot_id = None;
            let mut after_snapshot_id = None;
            for split in &self.splits {
                let IncrementalSplit::DiffPair { before, after } = split else {
                    return Err(crate::Error::DataInvalid {
                        message: "Diff incremental plan contains a Data split".to_string(),
                        source: None,
                    });
                };
                validate_diff_pair(before, after)?;
                if let Some(snapshot_id) = before.first().map(DataSplit::snapshot_id) {
                    if before_snapshot_id.is_some_and(|expected| expected != snapshot_id) {
                        return Err(crate::Error::DataInvalid {
                            message: "Diff plan contains different before snapshots".to_string(),
                            source: None,
                        });
                    }
                    before_snapshot_id = Some(snapshot_id);
                }
                if let Some(snapshot_id) = after.first().map(DataSplit::snapshot_id) {
                    if after_snapshot_id.is_some_and(|expected| expected != snapshot_id) {
                        return Err(crate::Error::DataInvalid {
                            message: "Diff plan contains different after snapshots".to_string(),
                            source: None,
                        });
                    }
                    after_snapshot_id = Some(snapshot_id);
                }
            }
            if let (Some(before), Some(after)) = (before_snapshot_id, after_snapshot_id) {
                if before >= after {
                    return Err(crate::Error::DataInvalid {
                        message: "Diff plan before snapshot must be earlier than after snapshot"
                            .to_string(),
                        source: None,
                    });
                }
            }
        } else {
            for split in &self.splits {
                match split {
                    IncrementalSplit::Data(data) if data.object_location().is_some() => {
                        return Err(object_split_error());
                    }
                    IncrementalSplit::Data(_) => {}
                    IncrementalSplit::DiffPair { .. } => {
                        return Err(crate::Error::DataInvalid {
                            message: "Non-Diff incremental plan contains a DiffPair".to_string(),
                            source: None,
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Resolved mode (`Auto` already collapsed to `Delta` / `Changelog`).
    pub fn mode(&self) -> IncrementalScanMode {
        self.mode
    }

    pub fn splits(&self) -> &[IncrementalSplit] {
        &self.splits
    }

    pub fn data_splits(&self) -> Vec<DataSplit> {
        self.splits
            .iter()
            .filter_map(|split| match split {
                IncrementalSplit::Data(data) => Some(data.clone()),
                IncrementalSplit::DiffPair { .. } => None,
            })
            .collect()
    }
}

fn object_split_error() -> crate::Error {
    crate::Error::DataInvalid {
        message: "Incremental plans do not support object table splits".into(),
        source: None,
    }
}

pub(crate) fn validate_diff_pair(before: &[DataSplit], after: &[DataSplit]) -> crate::Result<()> {
    if before
        .iter()
        .chain(after)
        .any(|split| split.object_location().is_some())
    {
        return Err(object_split_error());
    }
    if before
        .iter()
        .chain(after)
        .any(|split| split.row_ranges().is_some())
    {
        return Err(crate::Error::DataInvalid {
            message: "Diff pair must not contain physical row ranges".to_string(),
            source: None,
        });
    }
    let first = before.first().or(after.first());
    let Some(first) = first else {
        return Ok(());
    };
    for side in [before, after] {
        if let Some(first_in_side) = side.first() {
            if side
                .iter()
                .any(|split| split.snapshot_id() != first_in_side.snapshot_id())
            {
                return Err(crate::Error::DataInvalid {
                    message: "Diff pair side contains splits from different snapshots".to_string(),
                    source: None,
                });
            }
        }
    }
    for split in before.iter().chain(after) {
        if split.partition() != first.partition()
            || split.bucket() != first.bucket()
            || split.bucket_path() != first.bucket_path()
            || split.total_buckets() != first.total_buckets()
        {
            return Err(crate::Error::DataInvalid {
                message: "Diff pair contains splits from different partition buckets".to_string(),
                source: None,
            });
        }
    }
    Ok(())
}

/// Batch incremental scan over a snapshot id range.
pub struct IncrementalScan<'a> {
    table: &'a Table,
    scan: TableScan<'a>,
    snapshot_manager: SnapshotManager,
    mode: IncrementalScanMode,
    start_exclusive: i64,
    end_inclusive: i64,
    diff_endpoints: Option<Box<DiffEndpoints>>,
}

impl<'a> IncrementalScan<'a> {
    /// Resolve batch startup options after authorization, bounded by the captured snapshot.
    pub(super) async fn from_options(
        table: &'a Table,
        scan: TableScan<'a>,
    ) -> crate::Result<Option<Self>> {
        let options = table.schema().core_options();
        let head = match scan.read_snapshot() {
            Some(view) if view.snapshot().is_none() => return Ok(None),
            view => view.and_then(|v| v.snapshot()),
        };
        if options.latest_delta() {
            // Java fixes the window to (latest - 1, latest]. Delta skips
            // COMPACT and OVERWRITE even when the table produces changelogs.
            let latest = match head {
                Some(snapshot) => Some(snapshot.id()),
                None => table.snapshot_manager().get_latest_snapshot_id().await?,
            };
            return Ok(
                latest.map(|id| Self::new(table, scan, IncrementalScanMode::Delta, id - 1, id))
            );
        }
        let range = if let Some(end) = options.incremental_to_auto_tag() {
            let Some((before, after)) = table
                .tag_manager()
                .auto_tag_window(table.schema().options(), end)
                .await?
            else {
                return Ok(None);
            };
            tag_diff_window(head, before, after)
        } else if let Some((start, end)) = options.incremental_between()? {
            snapshot_or_tag_range(table, head, start, end).await?
        } else if let Some((start, end)) = options.incremental_timestamp_window()? {
            let mode = options.incremental_event_mode()?;
            let latest = match head {
                Some(head) => head.clone(),
                None => {
                    let Some(latest) = table.resolve_read_snapshot().await? else {
                        return Ok(None);
                    };
                    latest
                }
            };
            timestamp_snapshot_range(&table.snapshot_manager(), latest, start, end, mode).await?
        } else {
            None
        };
        Ok(range.map(|window| match window {
            Window::Ids(start, end, mode) => Self::new(table, scan, mode, start, end),
            Window::Diff(endpoints) => {
                let mut result = Self::new(
                    table,
                    scan,
                    IncrementalScanMode::Diff,
                    endpoints.before.as_ref().map_or(0, Snapshot::id),
                    endpoints.after.id(),
                );
                result.diff_endpoints = Some(endpoints);
                result
            }
        }))
    }

    /// A resolved event range can be empty even when the end ID is known.
    /// Java's tag scanner does not read a snapshot file for such a range.
    pub(super) fn empty_event_end(&self) -> Option<i64> {
        (self.start_exclusive >= self.end_inclusive).then_some(self.end_inclusive)
    }

    pub(crate) fn for_table(
        table: &'a Table,
        mode: IncrementalScanMode,
        start_exclusive: i64,
        end_inclusive: i64,
    ) -> Self {
        let scan = TableScan::new(table, None, Vec::new(), None, None, None);
        Self::new(table, scan, mode, start_exclusive, end_inclusive)
    }

    pub(crate) fn new(
        table: &'a Table,
        scan: TableScan<'a>,
        mode: IncrementalScanMode,
        start_exclusive: i64,
        end_inclusive: i64,
    ) -> Self {
        let snapshot_manager = table.snapshot_manager();
        let end_inclusive = match scan.read_snapshot().and_then(|view| view.snapshot()) {
            Some(head) => end_inclusive.min(head.id()),
            None => end_inclusive,
        };
        Self {
            table,
            scan,
            snapshot_manager,
            mode: mode.resolve(table),
            diff_endpoints: None,
            start_exclusive,
            end_inclusive,
        }
    }

    /// Select half-open row positions across the combined APPEND-delta batch.
    /// This configuration requires [`Self::plan_combined_delta`]; per-commit
    /// planning has no single row-position space across snapshots.
    pub fn with_row_position_slice(mut self, start: u64, end: u64) -> crate::Result<Self> {
        self.scan = self.scan.with_row_position_slice(start, end)?;
        Ok(self)
    }

    /// Select one balanced row-position shard of the combined APPEND-delta batch.
    pub fn with_row_position_shard(mut self, index: u64, count: u64) -> crate::Result<Self> {
        self.scan = self.scan.with_row_position_shard(index, count)?;
        Ok(self)
    }

    /// Repack the combined APPEND-delta batch into deterministic chunks.
    pub fn with_chunk_shuffle(
        mut self,
        seed: impl ToString,
        chunk_size: u64,
    ) -> crate::Result<Self> {
        self.scan = self.scan.with_chunk_shuffle(seed, chunk_size)?;
        Ok(self)
    }

    /// Select one worker shard using the same rules as [`TableScan::with_shard`].
    /// Use [`Self::plan_combined`] for Delta and Changelog batch sharding.
    pub fn with_shard(mut self, index: usize, count: usize) -> crate::Result<Self> {
        self.scan = self.scan.with_shard(index, count)?;
        Ok(self)
    }

    /// Intersect a DE global-row-ID selection with the combined incremental
    /// batch. Unlike PK split results, this must retain the snapshot window.
    /// Use [`Self::plan_combined`] to retain aligned scores on the final splits.
    pub fn with_global_index_result(mut self, result: GlobalIndexResult) -> crate::Result<Self> {
        if self.is_de_diff() {
            return Err(crate::Error::Unsupported {
                message: "DE DIFF cannot combine with supplied index results".into(),
            });
        }
        if result.is_split_result() {
            return Err(crate::Error::Unsupported {
                message: "Split-based results require an ordinary batch scan".into(),
            });
        }
        self.scan = self.scan.with_global_index_result(result)?;
        Ok(self)
    }

    fn outside_captured_history(&self) -> bool {
        self.scan.read_snapshot().is_some_and(|view| {
            view.snapshot()
                .is_none_or(|head| self.start_exclusive > head.id())
        })
    }

    pub async fn plan(&self) -> crate::Result<IncrementalPlan> {
        self.scan.ensure_not_update_scan()?;
        let mode = self.mode;
        self.validate_per_snapshot_plan(mode).await?;
        if self.outside_captured_history() || self.start_exclusive == self.end_inclusive {
            return Ok(IncrementalPlan::new(mode, Vec::new()));
        }
        match mode {
            IncrementalScanMode::Delta => self.plan_delta(mode).await,
            IncrementalScanMode::Changelog => self.plan_changelog(mode).await,
            IncrementalScanMode::Auto => unreachable!("Auto must resolve before planning"),
            IncrementalScanMode::Diff => self.plan_diff(mode).await,
        }
    }

    async fn validate_per_snapshot_plan(&self, mode: IncrementalScanMode) -> crate::Result<()> {
        crate::spec::CoreOptions::new(self.table.schema().options()).ensure_read_authorized()?;
        if self.scan.has_row_position_selection()
            || self.scan.has_chunk_shuffle()
            || self.scan.has_shard()
            || self.scan.has_global_index_result()
        {
            return Err(crate::Error::Unsupported {
                message: "Incremental row-position selection and chunk_shuffle require combined Delta planning; sharding and global-index results require combined Delta or Changelog planning"
                    .into(),
            });
        }
        if self.outside_captured_history() {
            return Ok(());
        }
        self.validate_snapshot_range(mode).await
    }

    /// Plan a Delta or Changelog range as one ordinary [`Plan`].
    ///
    /// This is the bridge used by readers which already consume
    /// [`DataSplit`]s. Delta keeps its cross-snapshot packing semantics;
    /// Changelog packs physical changelog files across snapshots while preserving
    /// every row kind. `Auto` resolves from `changelog-producer`. Data Evolution
    /// Diff returns changed end rows. PK Diff requires before/after split pairs.
    pub async fn plan_combined(&self) -> crate::Result<Plan> {
        self.scan.ensure_not_update_scan()?;
        let mut stats = ScanStats {
            limit: self.scan.limit_hint(),
            ..Default::default()
        };
        let mode = self.mode;
        if mode == IncrementalScanMode::Diff {
            if self.table.schema().core_options().data_evolution_enabled() {
                let plan = self.plan_de_diff(&mut stats).await?;
                return Ok(plan.with_scan_stats(stats));
            }
            return Err(crate::Error::Unsupported {
                message: "Combined incremental planning does not support Diff mode; Diff requires before/after split pairs".into(),
            });
        }
        let scan = self.scan.authorize_snapshot_read().await?;
        if self.outside_captured_history() {
            return Ok(Plan::new(Vec::new()).with_scan_stats(stats));
        }
        self.validate_snapshot_range(mode).await?;
        // A changelog window can end at earliest-1, which need not exist.
        let plan = if mode == IncrementalScanMode::Changelog
            && self.start_exclusive == self.end_inclusive
        {
            stats.record_split_planning(0, false);
            Plan::new(Vec::new()).with_snapshot_id(self.end_inclusive)
        } else {
            let (end, lists) = self.selected_event_manifest_lists().await?;
            let plan = scan.plan_incremental_lists(&end, lists, &mut stats).await?;
            self.scan.attach_global_index_scores(plan)?
        };
        Ok(plan.with_scan_stats(stats))
    }

    /// Plan APPEND deltas with batch split packing and streaming read semantics.
    /// Each physical change is retained, including repeated keys and retracts.
    ///
    /// Unlike [`Self::plan`], this returns an ordinary [`Plan`] for a normal
    /// table reader. It does not preserve a separate result for each commit.
    /// Only Delta (or Auto resolving to Delta) is supported. The end snapshot
    /// must exist and supplies snapshot metadata. Snapshot deletion vectors and
    /// automatic global-index pruning do not apply to these historical events.
    pub async fn plan_combined_delta(&self) -> crate::Result<Plan> {
        if self.mode != IncrementalScanMode::Delta {
            return Err(crate::Error::Unsupported {
                message: "Combined incremental planning only supports Delta mode".to_string(),
            });
        }
        self.plan_combined().await
    }

    pub(super) fn diff_endpoints(&self) -> Option<(Option<&Snapshot>, &Snapshot)> {
        let endpoints = self.diff_endpoints.as_ref()?;
        Some((endpoints.before.as_ref(), &endpoints.after))
    }

    pub(super) fn is_de_diff(&self) -> bool {
        self.mode == IncrementalScanMode::Diff
            && self.table.schema().core_options().data_evolution_enabled()
    }

    pub(super) async fn plan_de_diff(&self, stats: &mut ScanStats) -> crate::Result<Plan> {
        // Comparing all fields requires unrestricted access even if the output
        // projects only one column. A masked field must not leak through row IDs.
        self.table
            .schema()
            .core_options()
            .ensure_read_authorized()?;
        if self.outside_captured_history() {
            return Ok(Plan::new(Vec::new()));
        }
        if let Some(endpoints) = &self.diff_endpoints {
            return self
                .scan
                .plan_de_diff(endpoints.before.as_ref(), &endpoints.after, stats)
                .await;
        }
        self.validate_snapshot_range(self.mode).await?;
        if self.start_exclusive == self.end_inclusive {
            return Ok(Plan::new(Vec::new()).with_snapshot_id(self.end_inclusive));
        }
        let before = self
            .snapshot_manager
            .get_snapshot(self.start_exclusive)
            .await?;
        let after = self
            .snapshot_manager
            .get_snapshot(self.end_inclusive)
            .await?;
        self.scan.plan_de_diff(Some(&before), &after, stats).await
    }

    /// Row and file scans share the event sources of the already resolved range.
    pub(super) async fn selected_event_manifest_lists(
        &self,
    ) -> crate::Result<(Snapshot, Vec<(String, Option<i64>)>)> {
        let mode = self.mode;
        if mode == IncrementalScanMode::Diff {
            return Err(crate::Error::Unsupported {
                message: "DIFF selects snapshot rows and has no event manifest list".into(),
            });
        }
        // Row positions and shuffled chunks refer to one APPEND-delta row
        // space. Changelog supports Java's file/bucket shard selection only.
        if mode == IncrementalScanMode::Changelog
            && (self.scan.has_row_position_selection() || self.scan.has_chunk_shuffle())
        {
            return Err(crate::Error::Unsupported {
                message: "Changelog batch planning does not support row-position selection or chunk_shuffle".into(),
            });
        }
        let end = match self.scan.read_snapshot().and_then(|view| view.snapshot()) {
            Some(snapshot) if snapshot.id() == self.end_inclusive => snapshot.clone(),
            _ => {
                self.snapshot_manager
                    .get_snapshot(self.end_inclusive)
                    .await?
            }
        };
        let mut lists = Vec::new();
        for id in (self.start_exclusive + 1)..self.end_inclusive {
            let snapshot = self.snapshot_manager.get_snapshot(id).await?;
            lists.extend(mode.event_manifest_list(&snapshot));
        }
        if self.start_exclusive < self.end_inclusive {
            lists.extend(mode.event_manifest_list(&end));
        }
        Ok((end, lists))
    }

    async fn validate_snapshot_range(&self, mode: IncrementalScanMode) -> crate::Result<()> {
        let earliest = self
            .snapshot_manager
            .earliest_snapshot_id()
            .await?
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "No snapshots available for incremental scan".to_string(),
                source: None,
            })?;
        let latest = self
            .snapshot_manager
            .get_latest_snapshot_id()
            .await?
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "No snapshots available for incremental scan".to_string(),
                source: None,
            })?;
        let min_start = match mode {
            IncrementalScanMode::Diff => earliest,
            IncrementalScanMode::Delta | IncrementalScanMode::Changelog => earliest - 1,
            IncrementalScanMode::Auto => unreachable!("Auto must resolve before validation"),
        };
        if self.start_exclusive < min_start
            || self.end_inclusive > latest
            || self.start_exclusive > self.end_inclusive
        {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Incremental snapshot range [{}, {}] is out of available range [{}, {}] for {:?}",
                    self.start_exclusive, self.end_inclusive, min_start, latest, mode
                ),
                source: None,
            });
        }
        Ok(())
    }

    async fn plan_delta(&self, mode: IncrementalScanMode) -> crate::Result<IncrementalPlan> {
        let mut splits = Vec::new();
        for snapshot_id in (self.start_exclusive + 1)..=self.end_inclusive {
            let snapshot = self.snapshot_manager.get_snapshot(snapshot_id).await?;
            if snapshot.commit_kind() != &CommitKind::APPEND {
                continue;
            }
            let plan = self.scan.plan_snapshot_delta(&snapshot).await?;
            splits.extend(plan.splits().iter().cloned().map(IncrementalSplit::Data));
        }
        IncrementalPlan::try_new(mode, splits)
    }

    async fn plan_changelog(&self, mode: IncrementalScanMode) -> crate::Result<IncrementalPlan> {
        let mut splits = Vec::new();
        for snapshot_id in (self.start_exclusive + 1)..=self.end_inclusive {
            let snapshot = self.snapshot_manager.get_snapshot(snapshot_id).await?;
            // OVERWRITE rewrites table contents and does not contribute changelog
            // files for batch incremental reads (Java IncrementalChangelogStartingScanner).
            if snapshot.commit_kind() == &CommitKind::OVERWRITE {
                continue;
            }
            if snapshot.changelog_manifest_list().is_none() {
                continue;
            }
            let plan = self.scan.plan_snapshot_changelog(&snapshot).await?;
            splits.extend(plan.splits().iter().cloned().map(IncrementalSplit::Data));
        }
        IncrementalPlan::try_new(mode, splits)
    }

    async fn plan_diff(&self, mode: IncrementalScanMode) -> crate::Result<IncrementalPlan> {
        let before = self
            .snapshot_manager
            .get_snapshot(self.start_exclusive)
            .await?;
        let after = self
            .snapshot_manager
            .get_snapshot(self.end_inclusive)
            .await?;
        self.validate_pk_diff_options()?;
        let pairs = self.plan_pk_pairs(&before, &after).await?;
        IncrementalPlan::try_new(
            mode,
            pairs
                .into_iter()
                .map(|(before, after)| IncrementalSplit::DiffPair { before, after })
                .collect(),
        )
    }

    pub(super) fn validate_pk_diff_options(&self) -> crate::Result<()> {
        if self.table.schema().primary_keys().is_empty() {
            return Err(crate::Error::Unsupported {
                message: "Batch incremental Diff requires a table with primary keys".to_string(),
            });
        }
        let core_options = CoreOptions::new(self.table.schema().options());
        if core_options.merge_engine()? != crate::spec::MergeEngine::Deduplicate {
            return Err(crate::Error::Unsupported {
                message: "Batch incremental Diff only supports merge-engine=deduplicate in Phase 1"
                    .to_string(),
            });
        }
        if core_options.pk_clustering_override() {
            return Err(crate::Error::Unsupported {
                message: "Primary-key DIFF requires primary-key order and does not support pk-clustering-override".into(),
            });
        }
        Ok(())
    }

    pub(super) async fn plan_pk_pairs(
        &self,
        before: &Snapshot,
        after: &Snapshot,
    ) -> crate::Result<Vec<(Vec<DataSplit>, Vec<DataSplit>)>> {
        let (before_plan, after_plan) = self.scan.plan_snapshot_diff(before, after).await?;
        use std::collections::BTreeMap;
        type PBKey = (Vec<u8>, i32);

        let mut buckets: BTreeMap<PBKey, (Vec<DataSplit>, Vec<DataSplit>)> = BTreeMap::new();
        for split in before_plan.splits() {
            let key = (split.partition().to_serialized_bytes(), split.bucket());
            buckets.entry(key).or_default().0.push(split.clone());
        }
        for split in after_plan.splits() {
            let key = (split.partition().to_serialized_bytes(), split.bucket());
            buckets.entry(key).or_default().1.push(split.clone());
        }
        Ok(buckets.into_values().collect())
    }
}
