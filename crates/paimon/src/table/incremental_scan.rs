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

/// Java IncrementalDeltaStartingScanner.betweenTimestamps. Resolve both bounds
/// once; readers consume the resulting plan and never reselect a source window.
async fn timestamp_snapshot_range(
    manager: &SnapshotManager,
    start: i64,
    end: i64,
    captured_end: Option<&Snapshot>,
) -> crate::Result<Option<(i64, i64)>> {
    let Some(latest) = manager.get_latest_snapshot().await? else {
        return Ok(None);
    };
    let Some(earliest) = manager.earliest_snapshot_through(latest.id()).await? else {
        return Ok(None);
    };
    let earliest_id = earliest.id();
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
    let last = captured_end.unwrap_or(&latest);
    if last.id() < earliest_id
        || last.id() > latest.id()
        || (captured_end.is_some() && last.time_millis() as i64 > end)
    {
        return Ok(None);
    }
    let ids = manager.retained_ids(earliest_id, last.id()).await?;
    if captured_end.is_some() {
        // SPLIT_V1 has the resolved end, but not the history length that
        // determined Java's exact binary-search hit. The first equal commit
        // is excluded unless an earlier tie could have expired.
        let Some(first) = manager.first_id_at_or_after_in(&ids, start).await? else {
            return Ok(None);
        };
        if first > last.id() {
            return Ok(None);
        }
        let equal = manager.get_snapshot(first).await?.time_millis() as i64 == start;
        let possibly_truncated = first == earliest_id && earliest_id > 1;
        let lower = if equal && !possibly_truncated {
            first
        } else {
            first - 1
        };
        return Ok(Some((lower, last.id())));
    }
    let start_id = manager
        .earlier_or_equal_in(&ids, start)
        .await?
        .map_or(earliest_id - 1, |snapshot| snapshot.id());
    let end_id = manager
        .earlier_or_equal_in(&ids, end)
        .await?
        .map_or(latest.id(), |snapshot| snapshot.id());
    Ok(Some((start_id, end_id)))
}

/// Java AbstractDataTableScan resolves a pair of tags before parsing numeric
/// IDs, even for numeric-looking tags. The current branch owns both lookups.
async fn snapshot_or_tag_range(
    table: &Table,
    start: &str,
    end: &str,
) -> crate::Result<Option<(i64, i64)>> {
    let tags = table.tag_manager();
    let invalid = |message| crate::Error::DataInvalid {
        message,
        source: None,
    };
    let tag_pair = tags
        .get_for_scan(start)
        .await?
        .zip(tags.get_for_scan(end).await?);
    let (start_id, end_id) = match tag_pair {
        Some((from, to)) => {
            if !table
                .schema()
                .core_options()
                .incremental_between_tag_to_snapshot()?
            {
                if to.id() < from.id() {
                    return Err(invalid(format!("Tag end {end} with snapshot id {} should be >= tag start {start} with snapshot id {}", to.id(), from.id())));
                }
                if to.id() == from.id() {
                    return Ok(None);
                }
                return Err(crate::Error::Unsupported {
                    message: "Incremental diff between tags needs before/after splits. Set incremental-between-tag-to-snapshot=true to read events.".into(),
                });
            }
            (from.id(), to.id())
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
            if from == to {
                return Ok(None);
            }
            (from, to)
        }
    };
    let manager = table.snapshot_manager();
    let Some(latest) = manager.get_latest_snapshot_id().await? else {
        return Ok(None);
    };
    let Some(earliest) = manager.earliest_snapshot_id().await? else {
        return Ok(None);
    };
    if start_id < earliest - 1 || end_id > latest {
        return Err(invalid(format!("The specified scan snapshotId range [{start_id}, {end_id}] is out of available snapshotId range [{earliest}, {latest}].")));
    }
    Ok(Some((start_id, end_id)))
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
    /// Diff before/after snapshot states for PK tables.
    ///
    /// Phase 1 supports only `merge-engine=deduplicate`. Planning compares the
    /// full table state at `start_exclusive` vs `end_inclusive` and yields
    /// per-(partition, bucket) [`IncrementalSplit::DiffPair`] units.
    Diff,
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
        } else if self
            .splits
            .iter()
            .any(|split| matches!(split, IncrementalSplit::DiffPair { .. }))
        {
            return Err(crate::Error::DataInvalid {
                message: "Non-Diff incremental plan contains a DiffPair".to_string(),
                source: None,
            });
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

pub(crate) fn validate_diff_pair(before: &[DataSplit], after: &[DataSplit]) -> crate::Result<()> {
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

pub(super) enum RestoredStart {
    Fixed,
    Tag,
    Timestamp(i64),
}

/// Batch incremental scan over a snapshot id range.
pub struct IncrementalScan<'a> {
    table: &'a Table,
    scan: TableScan<'a>,
    snapshot_manager: SnapshotManager,
    mode: IncrementalScanMode,
    start_exclusive: i64,
    end_inclusive: i64,
}

impl<'a> IncrementalScan<'a> {
    /// Resolve Java batch startup options once, after query authorization.
    /// Rows and file metadata use the same selected range and event source.
    pub(super) async fn from_options(
        table: &'a Table,
        scan: TableScan<'a>,
    ) -> crate::Result<Option<Self>> {
        let options = table.schema().core_options();
        let manager = table.snapshot_manager();
        let range = if let Some((start, end)) = options.incremental_between()? {
            snapshot_or_tag_range(table, start, end).await?
        } else if let Some((start, end)) = options.incremental_timestamp_window()? {
            timestamp_snapshot_range(&manager, start, end, None).await?
        } else {
            None
        };
        let Some((start, end)) = range else {
            return Ok(None);
        };
        let mode = options.incremental_event_mode()?;
        Ok(Some(Self::new(table, scan, mode, start, end)))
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
        Self {
            table,
            scan,
            snapshot_manager,
            mode,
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
        if result.is_split_result() {
            return Err(crate::Error::Unsupported {
                message: "Split-based results require an ordinary batch scan".into(),
            });
        }
        self.scan = self.scan.with_global_index_result(result)?;
        Ok(self)
    }

    pub async fn plan(&self) -> crate::Result<IncrementalPlan> {
        let mode = self.resolve_mode();
        self.validate_per_snapshot_plan(mode).await?;
        if self.start_exclusive == self.end_inclusive {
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
        self.validate_snapshot_range(mode).await
    }

    /// Plan a Delta or Changelog range as one ordinary [`Plan`].
    ///
    /// This is the bridge used by readers which already consume
    /// [`DataSplit`]s. Delta keeps its cross-snapshot packing semantics;
    /// Changelog packs physical changelog files across snapshots while preserving
    /// every row kind. `Auto` resolves from `changelog-producer`. Diff cannot be
    /// represented by an ordinary split list because each unit contains a
    /// before/after pair.
    pub async fn plan_combined(&self) -> crate::Result<Plan> {
        let mut stats = ScanStats {
            limit: self.scan.limit_hint(),
            ..Default::default()
        };
        let plan = self.plan_combined_inner(&mut stats).await?;
        Ok(plan.with_scan_stats(stats))
    }

    pub(crate) async fn plan_combined_inner(
        &self,
        scan_stats: &mut ScanStats,
    ) -> crate::Result<Plan> {
        let mode = self.resolve_mode();
        match mode {
            IncrementalScanMode::Delta | IncrementalScanMode::Changelog => {
                self.plan_combined_events(mode, scan_stats).await
            }
            IncrementalScanMode::Diff => Err(crate::Error::Unsupported {
                message: "Combined incremental planning does not support Diff mode; Diff requires before/after split pairs"
                    .to_string(),
            }),
            IncrementalScanMode::Auto => unreachable!("Auto must resolve before planning"),
        }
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
        let mode = self.resolve_mode();
        if mode != IncrementalScanMode::Delta {
            return Err(crate::Error::Unsupported {
                message: "Combined incremental planning only supports Delta mode".to_string(),
            });
        }
        self.plan_combined().await
    }

    async fn plan_combined_events(
        &self,
        mode: IncrementalScanMode,
        scan_stats: &mut ScanStats,
    ) -> crate::Result<Plan> {
        let scan = self.scan.authorize_snapshot_read().await?;
        // Row positions and shuffled chunks refer to one APPEND-delta row
        // space. Changelog supports Java's file/bucket shard selection only.
        if mode == IncrementalScanMode::Changelog
            && (self.scan.has_row_position_selection() || self.scan.has_chunk_shuffle())
        {
            return Err(crate::Error::Unsupported {
                message: "Changelog batch planning does not support row-position selection or chunk_shuffle".into(),
            });
        }
        self.validate_snapshot_range(mode).await?;
        if mode == IncrementalScanMode::Changelog && self.start_exclusive == self.end_inclusive {
            scan_stats.record_split_planning(0, false);
            // Changelog's empty range may end at earliest-1, which is a
            // valid boundary even though that snapshot need not exist.
            return Ok(Plan::new(Vec::new()).with_snapshot_id(self.end_inclusive));
        }
        let (end_snapshot, manifest_lists) = self.selected_event_manifest_lists().await?;
        let plan = scan
            .plan_incremental_lists(&end_snapshot, manifest_lists, scan_stats)
            .await?;
        self.scan.attach_global_index_scores(plan)
    }

    /// Collect the physical event sources after the caller resolves and validates
    /// the snapshot range. File metadata scans use the same AUTO selection as rows.
    pub(crate) async fn selected_event_manifest_lists(
        &self,
    ) -> crate::Result<(Snapshot, Vec<(String, Option<i64>)>)> {
        let end = self
            .snapshot_manager
            .get_snapshot(self.end_inclusive)
            .await?;
        let lists = self.event_manifest_lists(&end).await?;
        Ok((end, lists))
    }

    /// SPLIT_V1 carries the end ID, but no tag names or resolved lower bound.
    /// Preserve the kind of bound so numeric tags never enter the fixed-ID path.
    pub(super) async fn restored_events(
        table: &'a Table,
        snapshot: &Snapshot,
    ) -> crate::Result<Option<(Self, RestoredStart)>> {
        let options = table.schema().core_options();
        let manager = table.snapshot_manager();
        let end_id = snapshot.id();
        let (start_id, bound) = if let Some((start, end)) = options.incremental_between()? {
            let Some(earliest) = manager.earliest_snapshot_id().await? else {
                return Ok(None);
            };
            let ids = start.parse::<i64>().ok().zip(end.parse::<i64>().ok());
            let tags = table.tag_manager();
            // Match Java's precedence. With only one tag and the original
            // numeric end, a literal ID window still wins. A surviving tag
            // can also identify an old plan whose end tag has disappeared.
            let tag_window = if let Some((_, to)) = ids {
                let start_tag = tags.get_for_scan(start).await?.is_some();
                let end_tag = tags.get_for_scan(end).await?.is_some();
                (start_tag && end_tag) || (to != end_id && (start_tag || end_tag))
            } else {
                true
            };
            if tag_window {
                if !options.incremental_between_tag_to_snapshot()? {
                    return Ok(None);
                }
                ((earliest - 1).max(1), RestoredStart::Tag)
            } else if let Some((from, _)) = ids.filter(|(from, to)| *from >= 0 && *to == end_id) {
                // A pruned prefix can expire without invalidating the supplied
                // files. Every file must still be found in the retained events.
                (from.max(earliest - 1), RestoredStart::Fixed)
            } else {
                return Ok(None);
            }
        } else if let Some((start, end)) = options.incremental_timestamp_window()? {
            let Some((lower, _)) =
                timestamp_snapshot_range(&manager, start, end, Some(snapshot)).await?
            else {
                return Ok(None);
            };
            (lower, RestoredStart::Timestamp(start))
        } else {
            return Ok(None);
        };
        if start_id >= end_id {
            return Ok(None);
        }
        let window = Self::for_table(table, options.incremental_event_mode()?, start_id, end_id);
        Ok(Some((window, bound)))
    }

    pub(super) fn event_ids(&self) -> std::ops::RangeInclusive<i64> {
        (self.start_exclusive + 1)..=self.end_inclusive
    }

    pub(super) fn event_manifest_list(
        &self,
        snapshot: &Snapshot,
    ) -> crate::Result<Option<(String, Option<i64>)>> {
        match self.resolve_mode() {
            IncrementalScanMode::Delta => {
                Ok((snapshot.commit_kind() == &CommitKind::APPEND).then(|| {
                    (
                        snapshot.delta_manifest_list().to_owned(),
                        snapshot.delta_manifest_list_size(),
                    )
                }))
            }
            IncrementalScanMode::Changelog => Ok(snapshot
                .changelog_manifest_list()
                .filter(|_| snapshot.commit_kind() != &CommitKind::OVERWRITE)
                .map(|name| (name.to_owned(), snapshot.changelog_manifest_list_size()))),
            _ => Err(crate::Error::Unsupported {
                message: "File event sources require Delta or Changelog mode".into(),
            }),
        }
    }

    pub(super) async fn event_manifest_lists(
        &self,
        end_snapshot: &Snapshot,
    ) -> crate::Result<Vec<(String, Option<i64>)>> {
        let mut lists = Vec::new();
        for id in (self.start_exclusive + 1)..self.end_inclusive {
            let snapshot = self.snapshot_manager.get_snapshot(id).await?;
            if let Some(list) = self.event_manifest_list(&snapshot)? {
                lists.push(list);
            }
        }
        if self.start_exclusive < self.end_inclusive {
            if let Some(list) = self.event_manifest_list(end_snapshot)? {
                lists.push(list);
            }
        }
        Ok(lists)
    }

    fn resolve_mode(&self) -> IncrementalScanMode {
        match self.mode {
            IncrementalScanMode::Auto => {
                let core_options = CoreOptions::new(self.table.schema().options());
                let producer = core_options.changelog_producer();
                if producer.eq_ignore_ascii_case("none") {
                    IncrementalScanMode::Delta
                } else {
                    IncrementalScanMode::Changelog
                }
            }
            mode => mode,
        }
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
        let before = self
            .snapshot_manager
            .get_snapshot(self.start_exclusive)
            .await?;
        let after = self
            .snapshot_manager
            .get_snapshot(self.end_inclusive)
            .await?;
        let (before_plan, after_plan) = self.scan.plan_snapshot_diff(&before, &after).await?;

        use std::collections::BTreeMap;
        type PBKey = (Vec<u8>, i32);

        let mut before_map: BTreeMap<PBKey, Vec<DataSplit>> = BTreeMap::new();
        for split in before_plan.splits() {
            let key = (split.partition().to_serialized_bytes(), split.bucket());
            before_map.entry(key).or_default().push(split.clone());
        }

        let mut after_map: BTreeMap<PBKey, Vec<DataSplit>> = BTreeMap::new();
        for split in after_plan.splits() {
            let key = (split.partition().to_serialized_bytes(), split.bucket());
            after_map.entry(key).or_default().push(split.clone());
        }

        let mut keys: std::collections::BTreeSet<PBKey> = before_map.keys().cloned().collect();
        keys.extend(after_map.keys().cloned());

        let mut splits = Vec::new();
        for key in keys {
            let before = before_map.remove(&key).unwrap_or_default();
            let after = after_map.remove(&key).unwrap_or_default();
            if before.is_empty() && after.is_empty() {
                continue;
            }
            splits.push(IncrementalSplit::DiffPair { before, after });
        }

        IncrementalPlan::try_new(mode, splits)
    }
}
