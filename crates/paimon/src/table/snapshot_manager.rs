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

//! Snapshot manager for reading file and catalog snapshot metadata.
//!
//! Reference:[org.apache.paimon.utils.SnapshotManager](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java).
use crate::catalog::DEFAULT_MAIN_BRANCH;
use crate::io::FileIO;
use crate::spec::Snapshot;
use futures::{stream, StreamExt, TryStreamExt};
use std::num::NonZeroUsize;
use std::str;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

const SNAPSHOT_DIR: &str = "snapshot";
const SNAPSHOT_PREFIX: &str = "snapshot-";
const LATEST_HINT: &str = "LATEST";
const EARLIEST_HINT: &str = "EARLIEST";

/// Above this deduplicated ID count, `list_by_ids` lists existing snapshot IDs
/// and intersects first so large `IN (...)` predicates full of expired IDs do
/// not issue thousands of 404 point reads.
const DIRECT_SNAPSHOT_LOOKUP_THRESHOLD: usize = 64;

/// Bound concurrent snapshot reads to CPU count, mirroring Java `SnapshotManager`.
fn snapshot_read_concurrency() -> usize {
    std::thread::available_parallelism()
        .map(NonZeroUsize::get)
        .unwrap_or(4)
}

fn intersect_sorted(a: &[i64], b: &[i64]) -> Vec<i64> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

/// Manager for snapshot files and REST catalog snapshot resolution.
///
/// Reference: [org.apache.paimon.utils.SnapshotManager](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java).
#[derive(Debug, Clone)]
pub struct SnapshotManager {
    file_io: FileIO,
    table_path: String,
    branch: String,
    rest_env: Option<super::RESTEnv>,
    // A prediction for scheduling I/O only. Always reread LATEST from storage.
    last_hint: Arc<AtomicI64>,
}

impl SnapshotManager {
    /// Create a snapshot manager for the given table path and FileIO.
    pub fn new(file_io: FileIO, table_path: String) -> Self {
        Self {
            file_io,
            table_path,
            branch: DEFAULT_MAIN_BRANCH.to_string(),
            rest_env: None,
            last_hint: Arc::default(),
        }
    }

    pub(super) fn for_table(table: &super::Table) -> Self {
        Self {
            file_io: table.file_io.clone(),
            table_path: table.location.clone(),
            branch: table.branch.clone(),
            rest_env: table.rest_env.clone(),
            last_hint: Arc::clone(&table.snapshot_hint),
        }
    }

    pub(crate) fn with_rest_env(mut self, rest_env: Option<super::RESTEnv>) -> Self {
        self.rest_env = rest_env;
        self
    }

    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// Path to the snapshot directory (e.g. `table_path/snapshot`).
    pub fn snapshot_dir(&self) -> String {
        format!("{}/{SNAPSHOT_DIR}", self.branch_path())
    }

    pub(super) fn branch_path(&self) -> String {
        if self.branch == DEFAULT_MAIN_BRANCH {
            self.table_path.clone()
        } else {
            format!("{}/branch/branch-{}", self.table_path, self.branch)
        }
    }

    /// Create a SnapshotManager for a branch of this table.
    pub fn with_branch(&self, branch_name: &str) -> Self {
        let branch = if branch_name.trim().is_empty() {
            DEFAULT_MAIN_BRANCH
        } else {
            branch_name
        };
        Self {
            file_io: self.file_io.clone(),
            table_path: self.table_path.clone(),
            branch: branch.to_string(),
            rest_env: self.rest_env.clone(),
            last_hint: Arc::default(),
        }
    }

    /// Path to the LATEST hint file.
    pub(super) fn latest_hint_path(&self) -> String {
        format!("{}/{}", self.snapshot_dir(), LATEST_HINT)
    }

    /// Path to the EARLIEST hint file.
    fn earliest_hint_path(&self) -> String {
        format!("{}/{}", self.snapshot_dir(), EARLIEST_HINT)
    }

    /// Path to the snapshot file for the given id (e.g. `snapshot/snapshot-1`).
    pub fn snapshot_path(&self, snapshot_id: i64) -> String {
        format!("{}/snapshot-{}", self.snapshot_dir(), snapshot_id)
    }

    /// Path to the manifest directory.
    pub fn manifest_dir(&self) -> String {
        format!("{}/manifest", self.table_path)
    }

    /// Path to a manifest file.
    pub fn manifest_path(&self, manifest_name: &str) -> String {
        format!("{}/{}", self.manifest_dir(), manifest_name)
    }

    /// Read a hint file and return the id, or None if the file does not exist,
    /// is being deleted, or contains invalid content.
    ///
    /// Reference: [HintFileUtils.readHint](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/HintFileUtils.java)
    pub(super) async fn read_hint(&self, path: &str) -> Option<i64> {
        let input = self.file_io.new_input(path).ok()?;
        let content = input.read().await.ok()?;
        let id_str = str::from_utf8(&content).ok()?;
        id_str.trim().parse().ok()
    }

    /// List snapshot files and find the id using the given reducer (min or max).
    async fn find_by_list_files(&self, reducer: fn(i64, i64) -> i64) -> crate::Result<Option<i64>> {
        let snapshot_dir = self.snapshot_dir();
        let statuses = self.file_io.list_status(&snapshot_dir).await?;
        let mut result: Option<i64> = None;
        for status in statuses {
            if status.is_dir {
                continue;
            }
            let name = status.path.rsplit('/').next().unwrap_or(&status.path);
            if let Some(id_str) = name.strip_prefix(SNAPSHOT_PREFIX) {
                if let Ok(id) = id_str.parse::<i64>() {
                    result = Some(match result {
                        Some(r) => reducer(r, id),
                        None => id,
                    });
                }
            }
        }
        Ok(result)
    }

    /// Get the latest snapshot id.
    ///
    /// REST tables use the catalog snapshot. Otherwise, first tries the LATEST
    /// hint file. If the hint is valid and no next snapshot exists, returns it.
    /// Otherwise falls back to listing snapshot files.
    ///
    /// Reference: [HintFileUtils.findLatest](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/HintFileUtils.java)
    pub async fn get_latest_snapshot_id(&self) -> crate::Result<Option<i64>> {
        if self.rest_env.is_some() {
            return Ok(self
                .get_latest_snapshot()
                .await?
                .map(|snapshot| snapshot.id()));
        }
        self.latest_snapshot_id_from_filesystem().await
    }

    async fn latest_snapshot_id_from_filesystem(&self) -> crate::Result<Option<i64>> {
        let hint_path = self.latest_hint_path();
        let previous = self.last_hint.load(Ordering::Relaxed);
        let read_hint = self.read_hint(&hint_path);
        let (hint, probe) = if previous > 0 {
            let next_path = self.snapshot_path(previous + 1);
            let (hint, next) = futures::join!(read_hint, self.file_io.exists_file(&next_path));
            (hint, Some(next))
        } else {
            (read_hint.await, None)
        };
        let hint = hint.filter(|&id| id > 0 && id < i64::MAX);
        self.last_hint
            .store(hint.unwrap_or_default(), Ordering::Relaxed);
        if let Some(id) = hint {
            // Ignore even a failed speculative read if LATEST changed. Check the
            // current file only after ruling out its successor: expiration may
            // remove both files while the successor check is pending.
            let has_next = match probe {
                Some(result) if id == previous => result?,
                _ => {
                    self.file_io
                        .exists_file(&self.snapshot_path(id + 1))
                        .await?
                }
            };
            if !has_next {
                return Ok(Some(id));
            }
        }
        self.find_by_list_files(i64::max).await
    }

    /// Get the earliest snapshot id.
    ///
    /// First tries the EARLIEST hint file. If the hint is valid and the snapshot
    /// file exists, returns it. Otherwise falls back to listing snapshot files.
    ///
    /// Reference: [HintFileUtils.findEarliest](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/HintFileUtils.java)
    pub async fn earliest_snapshot_id(&self) -> crate::Result<Option<i64>> {
        let hint_path = self.earliest_hint_path();
        if let Some(hint_id) = self.read_hint(&hint_path).await {
            let snap_path = self.snapshot_path(hint_id);
            if self.file_io.exists_file(&snap_path).await? {
                return Ok(Some(hint_id));
            }
        }
        self.find_by_list_files(i64::min).await
    }

    /// List all snapshot ids sorted ascending. Returns an empty vector when
    /// the snapshot directory does not exist.
    pub async fn list_all_ids(&self) -> crate::Result<Vec<i64>> {
        let snapshot_dir = self.snapshot_dir();
        let statuses = match self.file_io.list_status(&snapshot_dir).await {
            Ok(s) => s,
            Err(crate::Error::IoUnexpected { ref source, .. })
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                return Ok(Vec::new());
            }
            Err(e) => return Err(e),
        };
        let mut ids: Vec<i64> = statuses
            .into_iter()
            .filter(|s| !s.is_dir)
            .filter_map(|s| {
                let name = s.path.rsplit('/').next().unwrap_or(&s.path);
                name.strip_prefix(SNAPSHOT_PREFIX)?.parse::<i64>().ok()
            })
            .collect();
        ids.sort_unstable();
        Ok(ids)
    }

    /// Exclude old branch files left behind by fast-forward before searching by time.
    pub(super) async fn retained_ids(&self, first: i64, last: i64) -> crate::Result<Vec<i64>> {
        let mut ids = self.list_all_ids().await?;
        ids.retain(|&id| first <= id && id <= last);
        Ok(ids)
    }

    /// List all snapshots sorted by id ascending.
    ///
    /// Reads snapshot files with bounded concurrency and skips snapshots that
    /// disappear concurrently (e.g. due to snapshot expiration).
    pub async fn list_all(&self) -> crate::Result<Vec<Snapshot>> {
        let ids = self.list_all_ids().await?;
        self.load_snapshots_sorted(ids).await
    }

    /// Load snapshots for the given ids sorted by id ascending, skipping any
    /// snapshot that does not exist (e.g. concurrently expired).
    ///
    /// Small id sets are read directly without listing the snapshot directory.
    /// Larger sets are intersected with [`Self::list_all_ids`] first so queries
    /// containing many expired ids do not amplify object-store GET requests.
    pub async fn list_by_ids(
        &self,
        snapshot_ids: impl IntoIterator<Item = i64>,
    ) -> crate::Result<Vec<Snapshot>> {
        let mut ids: Vec<i64> = snapshot_ids.into_iter().collect();
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        ids.sort_unstable();
        ids.dedup();
        if ids.len() > DIRECT_SNAPSHOT_LOOKUP_THRESHOLD {
            let existing = self.list_all_ids().await?;
            ids = intersect_sorted(&ids, &existing);
        }
        self.load_snapshots_sorted(ids).await
    }

    /// List snapshots whose id falls within the inclusive `[min_id, max_id]`
    /// bounds, sorted by id ascending.
    ///
    /// Reads matching snapshot files with bounded concurrency and skips
    /// snapshots that disappear concurrently.
    pub async fn list_in_range(
        &self,
        min_id: Option<i64>,
        max_id: Option<i64>,
    ) -> crate::Result<Vec<Snapshot>> {
        if let (Some(min), Some(max)) = (min_id, max_id) {
            if min > max {
                return Ok(Vec::new());
            }
        }
        let ids: Vec<i64> = self
            .list_all_ids()
            .await?
            .into_iter()
            .filter(|&id| min_id.is_none_or(|min| id >= min) && max_id.is_none_or(|max| id <= max))
            .collect();
        self.load_snapshots_sorted(ids).await
    }

    pub(super) async fn load_snapshots_sorted(
        &self,
        ids: Vec<i64>,
    ) -> crate::Result<Vec<Snapshot>> {
        let results = self
            .snapshots_by_id(ids, snapshot_read_concurrency())
            .await?;
        Ok(results.into_iter().flatten().collect())
    }

    /// Look up only the requested snapshot files, preserving order, duplicates
    /// and missing IDs even when reads finish out of order.
    pub async fn snapshots_by_id(
        &self,
        ids: Vec<i64>,
        concurrency: usize,
    ) -> crate::Result<Vec<Option<Snapshot>>> {
        stream::iter(ids)
            .map(|id| self.try_get_snapshot(id))
            .buffered(concurrency.max(1))
            .try_collect()
            .await
    }

    /// Get a snapshot by id, returning `Ok(None)` if the snapshot does not exist.
    pub async fn try_get_snapshot(&self, snapshot_id: i64) -> crate::Result<Option<Snapshot>> {
        match self.get_snapshot(snapshot_id).await {
            Ok(snapshot) => Ok(Some(snapshot)),
            Err(crate::Error::SnapshotNotExist { .. }) => Ok(None),
            Err(crate::Error::IoUnexpected { ref source, .. })
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                Ok(None)
            }
            Err(err) => Err(err),
        }
    }

    /// Expiration may remove the earliest snapshot between checking the hint
    /// and opening the file. Never advance beyond the scan's captured head.
    pub(super) async fn earliest_snapshot_through(
        &self,
        head: i64,
    ) -> crate::Result<Option<Snapshot>> {
        let Some(id) = self.earliest_snapshot_id().await?.filter(|&id| id <= head) else {
            return Ok(None);
        };
        self.retry_earliest_snapshot(id, head).await.map(Some)
    }

    /// Like Java's retryEarliestSnapshot, always try the first ID. The stop ID
    /// limits subsequent attempts if expiration removes the file before we open it.
    pub async fn earliest_snapshot(&self, stop_id: Option<i64>) -> crate::Result<Option<Snapshot>> {
        let Some(id) = self.earliest_snapshot_id().await? else {
            return Ok(None);
        };
        let stop = stop_id.unwrap_or_else(|| id.saturating_add(300));
        self.retry_earliest_snapshot(id, stop).await.map(Some)
    }

    async fn retry_earliest_snapshot(&self, mut id: i64, stop: i64) -> crate::Result<Snapshot> {
        loop {
            match self.get_snapshot(id).await {
                Err(crate::Error::SnapshotNotExist { .. }) if id < stop => id += 1,
                result => return result,
            }
        }
    }

    /// Get a snapshot by id.
    pub async fn get_snapshot(&self, snapshot_id: i64) -> crate::Result<Snapshot> {
        let snapshot_path = self.snapshot_path(snapshot_id);
        let snap_input = self.file_io.new_input(&snapshot_path)?;
        // A block-cache hit can survive external snapshot expiration. Keep its
        // existence check, but let uncached reads detect absence in one request.
        if self.file_io.local_cache().is_some() && !self.file_io.exists_file(&snapshot_path).await?
        {
            return Err(crate::Error::SnapshotNotExist { snapshot_id });
        }
        let snap_bytes = snap_input.read().await.map_err(|error| match error {
            crate::Error::IoUnexpected { ref source, .. }
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                crate::Error::SnapshotNotExist { snapshot_id }
            }
            other => other,
        })?;
        let snapshot: Snapshot =
            serde_json::from_slice(&snap_bytes).map_err(|e| crate::Error::DataInvalid {
                message: format!("snapshot JSON invalid: {e}"),
                source: Some(Box::new(e)),
            })?;
        if snapshot.id() != snapshot_id {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "snapshot file id mismatch: in file name is {snapshot_id}, but file contains snapshot id {}",
                    snapshot.id()
                ),
                source: None
            });
        }
        Ok(snapshot)
    }

    /// Get the latest snapshot, or None if no snapshots exist.
    pub async fn get_latest_snapshot(&self) -> crate::Result<Option<Snapshot>> {
        if let Some(env) = &self.rest_env {
            // Java REST NotImplementedException (HTTP 501) is a service error,
            // not SnapshotLoader's UnsupportedOperationException fallback.
            return env.load_snapshot(&self.branch).await;
        }
        // Java SnapshotManager.latestSnapshotFromFileSystem re-resolves the
        // head when expiration races a read. Retry the same ID only once.
        let mut head = self.latest_snapshot_id_from_filesystem().await?;
        while let Some(id) = head {
            if let Some(snapshot) = self.try_get_snapshot(id).await? {
                return Ok(Some(snapshot));
            }
            head = self.latest_snapshot_id_from_filesystem().await?;
            if head == Some(id) {
                return self.get_snapshot(id).await.map(Some);
            }
        }
        Ok(None)
    }

    /// Atomically commit a snapshot.
    ///
    /// Returns `false` if the target already existed or another snapshot won
    /// the race. An uncertain publication must not trigger cleanup of files
    /// that may already be referenced by the committed snapshot.
    ///
    /// Uses atomic no-replace publication: a staged file on the local filesystem,
    /// conditional rename, or a conditional object write. Backends without a
    /// safe primitive must use a catalog-provided SnapshotCommit instead.
    pub async fn commit_snapshot(&self, snapshot: &Snapshot) -> crate::Result<bool> {
        let target_path = self.snapshot_path(snapshot.id());
        // Like Java RenamingSnapshotCommit, reject a pre-existing snapshot
        // even if its contents match. The atomic write still decides races.
        if self.file_io.exists_file(&target_path).await? {
            return Ok(false);
        }
        let json = serde_json::to_vec(snapshot).map_err(|e| crate::Error::DataInvalid {
            message: format!("failed to serialize snapshot: {e}"),
            source: Some(Box::new(e)),
        })?;
        let published = self
            .file_io
            .write_atomic_if_not_exists(&target_path, json.into())
            .await;
        if !matches!(published, Ok(true)) {
            // A lost response can surface as an error or a retry conflicting
            // with our own write. Resolve both by comparing the whole snapshot.
            let stored = self
                .get_snapshot(snapshot.id())
                .await
                .map_err(|read_error| published.err().unwrap_or(read_error))?;
            if stored != *snapshot {
                return Ok(false);
            }
        }

        // Update LATEST hint (best-effort)
        let _ = self.write_latest_hint(snapshot.id()).await;
        Ok(true)
    }

    /// Update the LATEST hint file.
    pub async fn write_latest_hint(&self, snapshot_id: i64) -> crate::Result<()> {
        let hint_path = self.latest_hint_path();
        let output = self.file_io.new_output(&hint_path)?;
        output
            .write(bytes::Bytes::from(snapshot_id.to_string()))
            .await
    }

    /// Delete a snapshot file by id.
    pub async fn delete_snapshot(&self, snapshot_id: i64) -> crate::Result<()> {
        let path = self.snapshot_path(snapshot_id);
        self.file_io.delete_file(&path).await
    }

    /// Update the EARLIEST hint file.
    pub async fn write_earliest_hint(&self, snapshot_id: i64) -> crate::Result<()> {
        let hint_path = self.earliest_hint_path();
        let output = self.file_io.new_output(&hint_path)?;
        output
            .write(bytes::Bytes::from(snapshot_id.to_string()))
            .await
    }

    /// Returns the first snapshot whose commit time is later than or equal to the given
    /// `timestamp_millis`. If no such snapshot exists, returns None.
    ///
    /// Uses binary search over the actual snapshot ID list to handle gaps from deleted snapshots.
    pub async fn later_or_equal_time_millis(
        &self,
        timestamp_millis: i64,
    ) -> crate::Result<Option<Snapshot>> {
        let ids = self.list_all_ids().await?;
        if ids.is_empty() {
            return Ok(None);
        }

        let latest_snapshot = self.get_snapshot(*ids.last().unwrap()).await?;
        if (latest_snapshot.time_millis() as i64) < timestamp_millis {
            return Ok(None);
        }

        let mut lo: usize = 0;
        let mut hi: usize = ids.len() - 1;
        let mut result: Option<Snapshot> = None;
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            let snapshot = self.get_snapshot(ids[mid]).await?;
            let commit_time = snapshot.time_millis() as i64;
            if commit_time < timestamp_millis {
                lo = mid + 1;
            } else if commit_time > timestamp_millis {
                if mid == 0 {
                    result = Some(snapshot);
                    break;
                }
                hi = mid - 1;
                result = Some(snapshot);
            } else {
                result = Some(snapshot);
                break;
            }
        }
        Ok(result)
    }

    /// Returns the id of the first listed snapshot committed at or after
    /// `timestamp_millis`, or `latest + 1` when every snapshot is older.
    /// Returns `None` when the table has no snapshot.
    ///
    /// Unlike `later_or_equal_time_millis`, the result is the first of several
    /// snapshots sharing a commit time. Unlike Java, which adds one to
    /// `earlierThanTimeMills`, it skips ids missing from the listing.
    ///
    /// Reference: [TimeTravelUtil.earlierThanTimeMills](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/source/snapshot/TimeTravelUtil.java)
    pub(crate) async fn first_id_at_or_after_time_millis(
        &self,
        timestamp_millis: i64,
    ) -> crate::Result<Option<i64>> {
        let ids = self.list_all_ids().await?;
        self.first_id_at_or_after_in(&ids, timestamp_millis).await
    }

    pub(super) async fn first_id_at_or_after_in(
        &self,
        ids: &[i64],
        timestamp_millis: i64,
    ) -> crate::Result<Option<i64>> {
        let Some(&latest) = ids.last() else {
            return Ok(None);
        };
        let (mut lo, mut hi) = (0usize, ids.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let commit_time = self.get_snapshot(ids[mid]).await?.time_millis() as i64;
            if commit_time < timestamp_millis {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(Some(ids.get(lo).copied().unwrap_or(latest + 1)))
    }

    // Fast-forward can leave files before EARLIEST, and REST can publish a head
    // different from the last file. Probe IDs within those bounds as Java does.
    async fn history_bounds(&self) -> crate::Result<Option<(Snapshot, i64)>> {
        let Some(latest) = self.get_latest_snapshot_id().await? else {
            return Ok(None);
        };
        Ok(self
            .earliest_snapshot_through(latest)
            .await?
            .map(|first| (first, latest)))
    }

    /// Batch TimeTravelUtil.earlierThanTimeMills returns the ID preceding the
    /// first tie, or no ID when the timestamp predates the retained history.
    pub async fn earlier_than_time_millis(
        &self,
        timestamp_millis: i64,
    ) -> crate::Result<Option<i64>> {
        let Some(mut hi) = self.get_latest_snapshot_id().await? else {
            return Ok(None);
        };
        let Some(first) = self.earliest_snapshot_through(hi).await? else {
            return Ok(Some(hi - 1));
        };
        let mut lo = first.id();
        let time = first.time_millis() as i64;
        if time >= timestamp_millis {
            return Ok((time == timestamp_millis).then_some(lo - 1));
        }
        while lo < hi {
            let mid = hi - (hi - lo) / 2;
            if (self.get_snapshot(mid).await?.time_millis() as i64) < timestamp_millis {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        Ok(Some(lo))
    }

    /// Returns the first snapshot whose watermark is later than or equal to the given
    /// `watermark`. Snapshots without a watermark — `None`, or `Some(i64::MIN)`,
    /// Flink's no-watermark sentinel — are skipped. If no such snapshot exists,
    /// returns None.
    ///
    /// Reference: [SnapshotManager.laterOrEqualWatermark](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java).
    pub async fn later_or_equal_watermark(
        &self,
        watermark: i64,
    ) -> crate::Result<Option<Snapshot>> {
        fn effective_watermark(snapshot: &Snapshot) -> Option<i64> {
            snapshot.watermark().filter(|w| *w != i64::MIN)
        }

        let Some((mut first, mut hi)) = self.history_bounds().await? else {
            return Ok(None);
        };

        // Find the first snapshot that carries a watermark.
        while effective_watermark(&first).is_none() {
            if first.id() == hi {
                return Ok(None);
            }
            first = self.get_snapshot(first.id() + 1).await?;
        }
        if effective_watermark(&first).is_some_and(|w| w >= watermark) {
            return Ok(Some(first));
        }

        let mut lo = first.id();
        let mut result: Option<Snapshot> = None;
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            // A snapshot without a watermark takes the ordering position of the
            // nearest earlier snapshot that carries one.
            let mut pos = mid;
            let mut snapshot = self.get_snapshot(pos).await?;
            while effective_watermark(&snapshot).is_none() && pos > lo {
                pos -= 1;
                snapshot = self.get_snapshot(pos).await?;
            }
            match effective_watermark(&snapshot) {
                // No watermark-bearing snapshot in [lo, mid]: skip the range.
                None => lo = mid + 1,
                Some(w) if w >= watermark => {
                    result = Some(snapshot);
                    hi = pos - 1;
                }
                Some(_) => lo = mid + 1,
            }
        }
        Ok(result)
    }

    /// Returns the snapshot whose commit time is earlier than or equal to the given
    /// `timestamp_millis`. If no such snapshot exists, returns None.
    ///
    /// Reference: [SnapshotManager.earlierOrEqualTimeMills](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/SnapshotManager.java)
    pub async fn earlier_or_equal_time_millis(
        &self,
        timestamp_millis: i64,
    ) -> crate::Result<Option<Snapshot>> {
        let Some((first, latest)) = self.history_bounds().await? else {
            return Ok(None);
        };
        self.search_earlier_or_equal(first.id(), latest, first, None, timestamp_millis, |id| id)
            .await
    }

    /// Search an already captured, ascending set of snapshot IDs.
    pub(super) async fn earlier_or_equal_in(
        &self,
        ids: &[i64],
        timestamp_millis: i64,
    ) -> crate::Result<Option<Snapshot>> {
        let last = ids.len() as i64 - 1;
        self.earlier_or_equal_by(0, last, timestamp_millis, |i| ids[i as usize])
            .await
    }

    /// Search retained IDs using the captured head even if its file has expired.
    pub(super) async fn earlier_or_equal_in_with_latest(
        &self,
        ids: &[i64],
        latest: &Snapshot,
        timestamp_millis: i64,
    ) -> crate::Result<Option<Snapshot>> {
        if ids.is_empty() {
            return Ok(None);
        }
        let last = ids.len() as i64 - 1;
        let first = self.snapshot_or_latest(ids[0], Some(latest)).await?;
        self.search_earlier_or_equal(0, last, first, Some(latest), timestamp_millis, |i| {
            ids[i as usize]
        })
        .await
    }

    /// Search either a contiguous range of snapshot IDs or a list with gaps.
    pub(super) async fn earlier_or_equal_by(
        &self,
        lo: i64,
        hi: i64,
        timestamp_millis: i64,
        id_at: impl Fn(i64) -> i64,
    ) -> crate::Result<Option<Snapshot>> {
        if lo > hi {
            return Ok(None);
        }

        let first = self.get_snapshot(id_at(lo)).await?;
        self.search_earlier_or_equal(lo, hi, first, None, timestamp_millis, id_at)
            .await
    }

    async fn snapshot_or_latest(
        &self,
        id: i64,
        latest: Option<&Snapshot>,
    ) -> crate::Result<Snapshot> {
        match latest {
            Some(snapshot) if snapshot.id() == id => Ok(snapshot.clone()),
            _ => self.get_snapshot(id).await,
        }
    }

    async fn search_earlier_or_equal(
        &self,
        mut lo: i64,
        mut hi: i64,
        first: Snapshot,
        latest: Option<&Snapshot>,
        timestamp_millis: i64,
        id_at: impl Fn(i64) -> i64,
    ) -> crate::Result<Option<Snapshot>> {
        if (first.time_millis() as i64) > timestamp_millis {
            return Ok(None);
        }

        let mut result: Option<Snapshot> = None;
        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            let snapshot = self.snapshot_or_latest(id_at(mid), latest).await?;
            let commit_time = snapshot.time_millis() as i64;
            if commit_time > timestamp_millis {
                hi = mid - 1;
            } else if commit_time < timestamp_millis {
                lo = mid + 1;
                result = Some(snapshot);
            } else {
                result = Some(snapshot);
                break;
            }
        }
        Ok(result)
    }

    #[deprecated(note = "Renamed to earlier_or_equal_time_millis")]
    pub async fn earlier_or_equal_time_mills(
        &self,
        timestamp_millis: i64,
    ) -> crate::Result<Option<Snapshot>> {
        self.earlier_or_equal_time_millis(timestamp_millis).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;
    use crate::spec::CommitKind;

    #[tokio::test]
    async fn repeat_lookup_overlaps_hint_with_successor_and_discards_stale_probe() {
        #[derive(Debug)]
        struct Provider {
            op: opendal::Operator,
            checks: tokio::sync::Barrier,
            warm: std::sync::atomic::AtomicBool,
        }
        #[async_trait::async_trait]
        impl crate::io::FileIOProvider for Provider {
            async fn create(&self, path: &str) -> crate::Result<(opendal::Operator, String)> {
                let relative = path.strip_prefix("memory:/").unwrap();
                if self.warm.load(Ordering::Relaxed)
                    && matches!(
                        relative,
                        "table/snapshot/LATEST" | "table/snapshot/snapshot-2"
                    )
                {
                    self.checks.wait().await;
                    if relative.ends_with("snapshot-2") {
                        return Err(crate::Error::SnapshotNotExist { snapshot_id: 2 });
                    }
                }
                Ok((self.op.clone(), relative.to_string()))
            }
        }
        let op =
            opendal::Operator::from_config(opendal::services::MemoryConfig::default()).unwrap();
        let provider = Arc::new(Provider {
            op: op.clone(),
            checks: tokio::sync::Barrier::new(2),
            warm: false.into(),
        });
        let io = FileIOBuilder::new("memory")
            .with_provider(provider.clone())
            .build()
            .unwrap();
        let manager = SnapshotManager::new(io, "memory:/table".into());
        op.write("table/snapshot/LATEST", "1").await.unwrap();
        assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), Some(1));
        provider.warm.store(true, Ordering::Relaxed);
        op.write("table/snapshot/LATEST", "3").await.unwrap();
        let id = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            manager.get_latest_snapshot_id(),
        )
        .await
        .expect("probe must overlap LATEST")
        .unwrap();
        assert_eq!(id, Some(3));
    }

    #[tokio::test]
    async fn latest_snapshot_follows_head_after_concurrent_expiration() {
        #[derive(Debug)]
        struct AdvanceHead(opendal::Operator);

        #[async_trait::async_trait]
        impl crate::io::FileIOProvider for AdvanceHead {
            async fn create(&self, path: &str) -> crate::Result<(opendal::Operator, String)> {
                let relative = path.strip_prefix("memory:/").unwrap();
                if relative == "table/snapshot/snapshot-1" {
                    self.0.write("table/snapshot/LATEST", "3").await.unwrap();
                    self.0.delete(relative).await.unwrap();
                }
                Ok((self.0.clone(), relative.to_string()))
            }
        }

        let op =
            opendal::Operator::from_config(opendal::services::MemoryConfig::default()).unwrap();
        for id in [1, 3] {
            op.write(
                &format!("table/snapshot/snapshot-{id}"),
                serde_json::to_vec(&test_snapshot(id)).unwrap(),
            )
            .await
            .unwrap();
        }
        op.write("table/snapshot/LATEST", "1").await.unwrap();
        let io = FileIOBuilder::new("memory")
            .with_provider(std::sync::Arc::new(AdvanceHead(op)))
            .build()
            .unwrap();
        let manager = SnapshotManager::new(io, "memory:/table".into());
        assert_eq!(
            manager.get_latest_snapshot().await.unwrap().unwrap().id(),
            3
        );
    }

    #[tokio::test]
    async fn latest_snapshot_rejects_expired_cached_hint() {
        use crate::common::CatalogOptions;
        use std::sync::Arc;
        #[derive(Debug)]
        struct Provider(opendal::Operator);
        #[async_trait::async_trait]
        impl crate::io::FileIOProvider for Provider {
            async fn create(&self, path: &str) -> crate::Result<(opendal::Operator, String)> {
                let relative = path.strip_prefix("memory:/").unwrap();
                if relative == "table/snapshot/snapshot-2" {
                    tokio::task::yield_now().await;
                    self.0.delete("table/snapshot/snapshot-1").await.unwrap();
                    self.0.delete("table/snapshot/snapshot-2").await.unwrap();
                }
                Ok((self.0.clone(), relative.to_string()))
            }
            async fn create_with_cache_namespace(
                &self,
                path: &str,
            ) -> crate::Result<(opendal::Operator, String, Option<String>)> {
                Ok((
                    self.0.clone(),
                    path.strip_prefix("memory:/").unwrap().to_string(),
                    Some("fixture".into()),
                ))
            }
        }

        let op =
            opendal::Operator::from_config(opendal::services::MemoryConfig::default()).unwrap();
        for id in 1..=3 {
            op.write(
                &format!("table/snapshot/snapshot-{id}"),
                serde_json::to_vec(&test_snapshot(id)).unwrap(),
            )
            .await
            .unwrap();
        }
        op.write("table/snapshot/LATEST", "1").await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let io = FileIOBuilder::new("memory")
            .with_provider(Arc::new(Provider(op.clone())))
            .with_prop(CatalogOptions::LOCAL_CACHE_ENABLED, "true")
            .with_prop(
                CatalogOptions::LOCAL_CACHE_DIR,
                dir.path().to_str().unwrap(),
            )
            .build()
            .unwrap();
        let m = SnapshotManager::new(io, "memory:/table".into());
        assert_eq!(m.get_snapshot(1).await.unwrap().id(), 1);
        m.last_hint.store(1, Ordering::Relaxed);
        assert!(matches!(
            m.get_latest_snapshot().await,
            Err(crate::Error::SnapshotNotExist { snapshot_id: 1 })
        ));
        assert!(op.exists("table/snapshot/snapshot-3").await.unwrap());
    }

    fn test_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    async fn setup(table_path: &str) -> (FileIO, SnapshotManager) {
        let file_io = test_file_io();
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        let sm = SnapshotManager::new(file_io.clone(), table_path.to_string());
        (file_io, sm)
    }

    fn test_snapshot(id: i64) -> Snapshot {
        test_snapshot_at(id, 1000 * id as u64)
    }

    fn test_snapshot_at(id: i64, time: u64) -> Snapshot {
        Snapshot::builder()
            .version(3)
            .id(id)
            .schema_id(0)
            .base_manifest_list("base-list".to_string())
            .delta_manifest_list("delta-list".to_string())
            .commit_user("test-user".to_string())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(time)
            .build()
    }

    struct RestFixture {
        table: crate::table::Table,
        response: std::sync::Arc<std::sync::Mutex<(u16, serde_json::Value)>>,
        requests: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
        server: tokio::task::JoinHandle<()>,
    }

    impl Drop for RestFixture {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    async fn rest_fixture() -> RestFixture {
        use crate::api::rest_api::RESTApi;
        use crate::catalog::Identifier;
        use crate::common::Options;
        use crate::spec::{DataType, IntType, Schema, TableSchema};
        use axum::{
            http::{HeaderMap, StatusCode, Uri},
            Json, Router,
        };
        use std::sync::{Arc, Mutex};

        let response = Arc::new(Mutex::new((
            200_u16,
            serde_json::json!({
                "snapshot": {"snapshot": test_snapshot(7), "recordCount": 10}
            }),
        )));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let handler_response = response.clone();
        let handler_requests = requests.clone();
        let app = Router::new().fallback(move |uri: Uri, headers: HeaderMap| {
            let (status, value) = handler_response.lock().unwrap().clone();
            handler_requests.lock().unwrap().push(uri.to_string());
            assert_eq!(headers["authorization"], "Bearer test-token");
            async move { (StatusCode::from_u16(status).unwrap(), Json(value)) }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut options = Options::new();
        options.set("uri", format!("http://{}", listener.local_addr().unwrap()));
        options.set("prefix", "test");
        options.set("token.provider", "bear");
        options.set("token", "test-token");
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let api = Arc::new(RESTApi::new(options.clone(), false).await.unwrap());
        let id = Identifier::new("database", "table");
        let file_io_cache = crate::io::FileIOCacheContext::from_props(options.to_map()).unwrap();
        let env = crate::table::RESTEnv::new(
            id.clone(),
            "uuid".into(),
            api,
            options,
            false,
            None,
            file_io_cache,
        );
        let (io, manager) = setup("/rest-table").await;
        manager.commit_snapshot(&test_snapshot(2)).await.unwrap();
        let schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = crate::table::Table::new(io, id, "/rest-table".into(), schema, Some(env));
        RestFixture {
            table,
            response,
            requests,
            server,
        }
    }

    #[tokio::test]
    async fn rest_latest_snapshot_and_id_use_catalog_without_snapshot_file() {
        let fixture = rest_fixture().await;
        let sm = fixture.table.snapshot_manager();
        assert_eq!(sm.get_latest_snapshot().await.unwrap().unwrap().id(), 7);
        assert_eq!(sm.get_latest_snapshot_id().await.unwrap(), Some(7));
        assert!(sm.get_snapshot(7).await.is_err());
        assert_eq!(
            *fixture.requests.lock().unwrap(),
            vec!["/v1/test/databases/database/tables/table/snapshot"; 2]
        );
    }

    #[tokio::test]
    async fn rest_history_search_stops_at_the_catalog_head() {
        let fixture = rest_fixture().await;
        let sm = fixture.table.snapshot_manager();
        for id in 3..=8 {
            sm.commit_snapshot(&test_snapshot_with_watermark(id, Some(id)))
                .await
                .unwrap();
        }
        sm.write_earliest_hint(5).await.unwrap();
        assert!(sm
            .earlier_or_equal_time_millis(4500)
            .await
            .unwrap()
            .is_none());
        assert_eq!(sm.earlier_than_time_millis(4500).await.unwrap(), None);
        assert_eq!(pick_watermark(&sm, 3).await, Some(5));
        assert_eq!(
            sm.earlier_or_equal_time_millis(8000)
                .await
                .unwrap()
                .unwrap()
                .id(),
            7
        );
        assert_eq!(sm.earlier_than_time_millis(9000).await.unwrap(), Some(7));
        assert_eq!(pick_watermark(&sm, 7).await, Some(7));
        assert_eq!(pick_watermark(&sm, 8).await, None);
        *fixture.response.lock().unwrap() = (200, serde_json::json!({"snapshot": null}));
        assert!(sm
            .earlier_or_equal_time_millis(8000)
            .await
            .unwrap()
            .is_none());
        assert_eq!(sm.earlier_than_time_millis(9000).await.unwrap(), None);
        assert_eq!(pick_watermark(&sm, 7).await, None);
    }

    #[tokio::test]
    async fn rest_history_does_not_silently_lower_the_catalog_head() {
        let fixture = rest_fixture().await;
        let sm = fixture.table.snapshot_manager();
        sm.delete_snapshot(2).await.unwrap();
        // Java returns the predecessor of the published head when there is no earliest file.
        assert_eq!(sm.earlier_than_time_millis(8000).await.unwrap(), Some(6));

        sm.commit_snapshot(&test_snapshot_with_watermark(6, Some(6)))
            .await
            .unwrap();
        assert!(matches!(
            sm.earlier_or_equal_time_millis(7000).await,
            Err(crate::Error::SnapshotNotExist { snapshot_id: 7 })
        ));
        assert!(matches!(
            sm.earlier_than_time_millis(8000).await,
            Err(crate::Error::SnapshotNotExist { snapshot_id: 7 })
        ));
        assert!(matches!(
            sm.later_or_equal_watermark(7).await,
            Err(crate::Error::SnapshotNotExist { snapshot_id: 7 })
        ));
    }

    #[tokio::test]
    async fn rest_empty_snapshot_is_authoritative() {
        let fixture = rest_fixture().await;
        let sm = fixture.table.snapshot_manager();
        for body in [serde_json::json!({"snapshot": null}), serde_json::json!({})] {
            *fixture.response.lock().unwrap() = (200, body);
            assert!(sm.get_latest_snapshot().await.unwrap().is_none());
            assert_eq!(sm.get_latest_snapshot_id().await.unwrap(), None);
        }
        *fixture.response.lock().unwrap() = (
            404,
            serde_json::json!({
                "code": 404, "resourceType": "SNAPSHOT", "message": "No snapshot"
            }),
        );
        assert!(sm.get_latest_snapshot().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn rest_snapshot_errors_never_fall_back_to_filesystem() {
        let fixture = rest_fixture().await;
        let sm = fixture.table.snapshot_manager();
        for code in [401, 403, 404, 500, 501, 503] {
            *fixture.response.lock().unwrap() = (
                code,
                serde_json::json!({
                    "code": code, "resourceType": "TABLE", "message": "unavailable"
                }),
            );
            assert!(sm.get_latest_snapshot().await.is_err(), "status {code}");
            assert!(sm.get_latest_snapshot_id().await.is_err(), "status {code}");
        }
        *fixture.response.lock().unwrap() = (200, serde_json::json!({"snapshot": {}}));
        assert!(sm.get_latest_snapshot().await.is_err());
    }

    #[tokio::test]
    async fn resolved_schema_copy_preserves_catalog_and_branch() {
        let fixture = rest_fixture().await;
        // Changing the resolved schema must not discard the catalog provider.
        let schema = fixture
            .table
            .schema()
            .copy_with_options(std::collections::HashMap::from([(
                "source.split.target-size".into(),
                "1mb".into(),
            )]));
        let table = fixture
            .table
            .copy_with_resolved_schema(schema, "main")
            .unwrap();
        assert_eq!(
            table
                .snapshot_manager()
                .get_latest_snapshot_id()
                .await
                .unwrap(),
            Some(7)
        );
        let sm = table.snapshot_manager().with_branch("dev");
        assert_eq!(sm.get_latest_snapshot_id().await.unwrap(), Some(7));
        assert_eq!(
            fixture.requests.lock().unwrap().last().unwrap(),
            "/v1/test/databases/database/tables/table%24branch_dev/snapshot"
        );
        assert_eq!(
            sm.with_branch("main")
                .get_latest_snapshot_id()
                .await
                .unwrap(),
            Some(7)
        );
        assert_eq!(
            fixture.requests.lock().unwrap().last().unwrap(),
            "/v1/test/databases/database/tables/table/snapshot"
        );
    }

    #[tokio::test]
    async fn test_first_id_at_or_after_time_millis_keeps_ties_and_skips_holes() {
        let (_, sm) = setup("memory:/test_first_id_at_or_after_time").await;
        assert_eq!(sm.first_id_at_or_after_time_millis(0).await.unwrap(), None);
        for (id, time) in [(2, 1000), (3, 2000), (4, 2000), (6, 3000)] {
            sm.commit_snapshot(&test_snapshot_at(id, time))
                .await
                .unwrap();
        }
        for (timestamp, expected) in [
            (500, 2),
            (1000, 2),
            (1001, 3),
            (2000, 3),
            (2001, 6),
            (3000, 6),
            (3001, 7),
        ] {
            assert_eq!(
                sm.first_id_at_or_after_time_millis(timestamp)
                    .await
                    .unwrap(),
                Some(expected),
                "timestamp {timestamp}"
            );
        }
        // The batch predecessor searches snapshot IDs directly, unlike the listed-ID helper.
        assert!(matches!(
            sm.earlier_than_time_millis(3000).await,
            Err(crate::Error::SnapshotNotExist { snapshot_id: 5 })
        ));
        assert!(matches!(
            sm.earlier_or_equal_time_millis(3000).await,
            Err(crate::Error::SnapshotNotExist { snapshot_id: 5 })
        ));
    }

    #[tokio::test]
    async fn batch_history_uses_the_predecessor_of_the_first_tie() {
        let (_, sm) = setup("memory:/batch_history").await;
        for (id, time) in [(2, 1000), (3, 2000), (4, 2000), (5, 3000), (6, 3000)] {
            sm.commit_snapshot(&test_snapshot_at(id, time))
                .await
                .unwrap();
        }
        for (timestamp, expected) in [
            (500, None),
            (1000, Some(1)),
            (1001, Some(2)),
            (2000, Some(2)),
            (2001, Some(4)),
            (3000, Some(4)),
            (3001, Some(6)),
        ] {
            assert_eq!(
                sm.earlier_than_time_millis(timestamp).await.unwrap(),
                expected,
                "timestamp {timestamp}"
            );
        }
        // Java's inclusive search stops at the first midpoint that matches.
        assert_eq!(
            sm.earlier_or_equal_time_millis(2000)
                .await
                .unwrap()
                .unwrap()
                .id(),
            4
        );
    }

    #[tokio::test]
    async fn earliest_stop_id_only_limits_retries() {
        let (_, sm) = setup("memory:/earliest_stop_id").await;
        sm.commit_snapshot(&test_snapshot(2)).await.unwrap();
        assert_eq!(
            sm.earliest_snapshot(Some(1)).await.unwrap().unwrap().id(),
            2
        );
        assert!(sm.earliest_snapshot_through(1).await.unwrap().is_none());
        assert_eq!(sm.earliest_snapshot(None).await.unwrap().unwrap().id(), 2);
    }

    fn test_snapshot_with_watermark(id: i64, watermark: Option<i64>) -> Snapshot {
        Snapshot::builder()
            .version(3)
            .id(id)
            .schema_id(0)
            .base_manifest_list("base-list".to_string())
            .delta_manifest_list("delta-list".to_string())
            .commit_user("test-user".to_string())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(1000 * id as u64)
            .watermark(watermark)
            .build()
    }

    async fn pick_watermark(sm: &SnapshotManager, w: i64) -> Option<i64> {
        sm.later_or_equal_watermark(w)
            .await
            .unwrap()
            .map(|s| s.id())
    }

    #[tokio::test]
    async fn test_later_or_equal_watermark_empty() {
        let (_, sm) = setup("memory:/test_watermark_empty").await;
        assert!(sm.later_or_equal_watermark(100).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_later_or_equal_watermark_all_sentinel() {
        // Mirrors Java SnapshotManagerTest.testLaterOrEqualWatermark: snapshots
        // whose watermark is all the no-watermark sentinel never match.
        let (_, sm) = setup("memory:/test_watermark_sentinel").await;
        for id in 1..=3 {
            sm.commit_snapshot(&test_snapshot_with_watermark(id, Some(i64::MIN)))
                .await
                .unwrap();
        }
        assert!(sm.later_or_equal_watermark(100).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_later_or_equal_watermark_picks_earliest_match() {
        let (_, sm) = setup("memory:/test_watermark_earliest").await;
        for (id, w) in [(1, 100), (2, 200), (3, 200), (4, 300)] {
            sm.commit_snapshot(&test_snapshot_with_watermark(id, Some(w)))
                .await
                .unwrap();
        }

        assert_eq!(pick_watermark(&sm, 50).await, Some(1));
        assert_eq!(pick_watermark(&sm, 100).await, Some(1));
        assert_eq!(pick_watermark(&sm, 150).await, Some(2));
        // Equal watermarks still select the earliest matching snapshot.
        assert_eq!(pick_watermark(&sm, 200).await, Some(2));
        assert_eq!(pick_watermark(&sm, 201).await, Some(4));
        assert_eq!(pick_watermark(&sm, 300).await, Some(4));
        // Later than every watermark: no match.
        assert_eq!(pick_watermark(&sm, 301).await, None);
    }

    #[tokio::test]
    async fn test_later_or_equal_watermark_skips_missing_watermarks() {
        let (_, sm) = setup("memory:/test_watermark_skip_none").await;
        sm.commit_snapshot(&test_snapshot_with_watermark(1, None))
            .await
            .unwrap();
        sm.commit_snapshot(&test_snapshot_with_watermark(2, Some(200)))
            .await
            .unwrap();
        sm.commit_snapshot(&test_snapshot_with_watermark(3, None))
            .await
            .unwrap();
        sm.commit_snapshot(&test_snapshot_with_watermark(4, Some(300)))
            .await
            .unwrap();

        assert_eq!(pick_watermark(&sm, 50).await, Some(2));
        assert_eq!(pick_watermark(&sm, 200).await, Some(2));
        assert_eq!(pick_watermark(&sm, 250).await, Some(4));
        assert_eq!(pick_watermark(&sm, 301).await, None);
    }

    #[tokio::test]
    async fn test_later_or_equal_watermark_propagates_missing_snapshot() {
        let (_, sm) = setup("memory:/test_watermark_gaps").await;
        sm.commit_snapshot(&test_snapshot_with_watermark(2, Some(100)))
            .await
            .unwrap();
        sm.commit_snapshot(&test_snapshot_with_watermark(5, None))
            .await
            .unwrap();
        sm.commit_snapshot(&test_snapshot_with_watermark(9, Some(300)))
            .await
            .unwrap();

        assert_eq!(pick_watermark(&sm, 100).await, Some(2));
        // Snapshot 5 lacks a watermark, so Java probes snapshot 4.
        assert!(matches!(
            sm.later_or_equal_watermark(150).await,
            Err(crate::Error::SnapshotNotExist { snapshot_id: 4 })
        ));
    }

    #[cfg(feature = "storage-oss")]
    #[tokio::test]
    async fn test_get_snapshot_reads_without_stat_and_preserves_errors() {
        use axum::body::Body;
        use axum::http::{Method, Response, StatusCode};
        use axum::Router;
        use opendal::{HttpTransporter, OperationContext, Operator};
        use std::sync::{Arc, Mutex};

        #[derive(Debug)]
        struct SnapshotProvider(Operator);

        #[async_trait::async_trait]
        impl crate::io::FileIOProvider for SnapshotProvider {
            async fn create(&self, path: &str) -> crate::Result<(Operator, String)> {
                Ok((self.0.clone(), path.strip_prefix("test:/").unwrap().into()))
            }
        }

        for status in [
            StatusCode::OK,
            StatusCode::NOT_FOUND,
            StatusCode::FORBIDDEN,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let recorded = calls.clone();
            let body = if status == StatusCode::OK {
                serde_json::to_vec(&test_snapshot(1)).unwrap()
            } else {
                format!(
                    "<Error><Code>{}</Code><Message>snapshot read failed</Message></Error>",
                    match status {
                        StatusCode::NOT_FOUND => "NoSuchKey",
                        StatusCode::FORBIDDEN => "AccessDenied",
                        _ => "InternalError",
                    }
                )
                .into_bytes()
            };
            let app = Router::new().fallback(move |method: Method| {
                recorded.lock().unwrap().push(method);
                let body = body.clone();
                async move {
                    Response::builder()
                        .status(status)
                        .header("content-length", body.len())
                        .body(Body::from(body))
                        .unwrap()
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let mut config = opendal_service_oss::OssConfig::default();
            config.endpoint = Some(endpoint);
            config.bucket = "bucket".into();
            config.addressing_style = Some("path".into());
            config.skip_signature = true;
            let operator = Operator::from_config(config).unwrap().with_context(
                OperationContext::new().with_http_transport(HttpTransporter::new(
                    opendal_http_transport_reqwest::ReqwestTransport::default(),
                )),
            );
            let io = FileIOBuilder::new("memory")
                .with_provider(Arc::new(SnapshotProvider(operator)))
                .build()
                .unwrap();
            let manager = SnapshotManager::new(io, "test:/table".into());
            let result = manager.get_snapshot(1).await;
            server.abort();
            match status {
                StatusCode::OK => assert_eq!(result.unwrap(), test_snapshot(1)),
                StatusCode::NOT_FOUND => assert!(matches!(
                    result,
                    Err(crate::Error::SnapshotNotExist { snapshot_id: 1 })
                )),
                _ => match result.unwrap_err() {
                    crate::Error::IoUnexpected { source, .. } => assert_eq!(
                        source.kind(),
                        if status == StatusCode::FORBIDDEN {
                            opendal::ErrorKind::PermissionDenied
                        } else {
                            opendal::ErrorKind::Unexpected
                        }
                    ),
                    other => panic!("storage error was changed: {other:?}"),
                },
            }
            assert_eq!(
                *calls.lock().unwrap(),
                vec![Method::GET],
                "a snapshot read must not issue a preliminary HEAD ({status})"
            );
        }
    }

    #[cfg(feature = "storage-fs")]
    #[tokio::test]
    async fn test_get_snapshot_does_not_revive_deleted_cached_snapshot() {
        use crate::common::{CatalogOptions, Options};

        let source = tempfile::tempdir().unwrap();
        let cache_directory = tempfile::tempdir().unwrap();
        let mut options = Options::new();
        options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
        options.set(
            CatalogOptions::LOCAL_CACHE_DIR,
            cache_directory.path().to_string_lossy(),
        );
        let cache = crate::io::cache::create_local_cache(&options)
            .unwrap()
            .unwrap();
        let io = FileIOBuilder::new("file")
            .with_local_cache(cache)
            .build()
            .unwrap();
        let manager =
            SnapshotManager::new(io.clone(), source.path().to_string_lossy().into_owned());
        let snapshot_path = source.path().join("snapshot/snapshot-1");
        std::fs::create_dir(snapshot_path.parent().unwrap()).unwrap();
        std::fs::write(
            &snapshot_path,
            serde_json::to_vec(&test_snapshot(1)).unwrap(),
        )
        .unwrap();
        assert_eq!(manager.get_snapshot(1).await.unwrap(), test_snapshot(1));
        // An independent snapshot-expiration worker does not invalidate this
        // process's block cache. Prove it is populated before checking absence.
        std::fs::remove_file(snapshot_path).unwrap();
        assert!(!io
            .new_input(&manager.snapshot_path(1))
            .unwrap()
            .read()
            .await
            .unwrap()
            .is_empty());
        assert!(matches!(
            manager.get_snapshot(1).await,
            Err(crate::Error::SnapshotNotExist { snapshot_id: 1 })
        ));
    }

    #[tokio::test]
    async fn test_commit_snapshot_first() {
        let (_, sm) = setup("memory:/test_commit_first").await;
        let snap = test_snapshot(1);
        let result = sm.commit_snapshot(&snap).await.unwrap();
        assert!(result);

        let loaded = sm.get_snapshot(1).await.unwrap();
        assert_eq!(loaded.id(), 1);
    }

    #[tokio::test]
    async fn test_commit_snapshot_already_exists() {
        let (_, sm) = setup("memory:/test_commit_exists").await;
        let snap = test_snapshot(1);
        assert!(sm.commit_snapshot(&snap).await.unwrap());
        // Second commit to same id should return false
        let result = sm.commit_snapshot(&snap).await.unwrap();
        assert!(!result);
    }

    #[cfg(feature = "storage-s3")]
    #[tokio::test]
    async fn test_snapshot_commit_recovers_s3_retry_conflict() {
        use axum::extract::State;
        use axum::http::{header, HeaderMap, StatusCode};
        use axum::routing::{get, put};
        use axum::Router;
        use bytes::Bytes;
        use std::sync::{Arc, Mutex};

        #[derive(Default)]
        struct Store {
            puts: usize,
            snapshot: Option<Bytes>,
            latest: Option<Bytes>,
        }
        type Shared = Arc<Mutex<Store>>;
        let store = Shared::default();
        let app = Router::new()
            .route(
                "/bucket/table/snapshot/snapshot-1",
                get(|State(store): State<Shared>| async move {
                    store
                        .lock()
                        .unwrap()
                        .snapshot
                        .clone()
                        .ok_or(StatusCode::NOT_FOUND)
                })
                .put(
                    |State(store): State<Shared>, headers: HeaderMap, body: Bytes| async move {
                        assert_eq!(headers[header::IF_NONE_MATCH], "*");
                        let mut store = store.lock().unwrap();
                        store.puts += 1;
                        if store.snapshot.is_some() {
                            return (
                                StatusCode::PRECONDITION_FAILED,
                                "<Error><Code>PreconditionFailed</Code></Error>",
                            );
                        }
                        // The first PUT succeeded, but the client got a retryable response.
                        store.snapshot = Some(body);
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            "<Error><Code>SlowDown</Code></Error>",
                        )
                    },
                ),
            )
            .route(
                "/bucket/table/snapshot/LATEST",
                put(|State(store): State<Shared>, body: Bytes| async move {
                    store.lock().unwrap().latest = Some(body);
                }),
            )
            .with_state(store.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let io = FileIOBuilder::new("s3")
            .with_prop("s3.endpoint", endpoint)
            .with_prop("s3.path-style-access", "true")
            .with_prop("s3.region", "us-east-1")
            .with_prop("s3.access-key", "test")
            .with_prop("s3.secret-key", "test")
            .with_prop("s3.retry.count", "1")
            .with_prop("s3.retry.interval.millisecond", "1")
            .build()
            .unwrap();
        let manager = SnapshotManager::new(io, "s3://bucket/table".into());
        let snapshot = test_snapshot(1);
        let result = manager.commit_snapshot(&snapshot).await;
        assert_eq!(store.lock().unwrap().puts, 2);
        assert!(result.unwrap());
        assert_eq!(store.lock().unwrap().latest.as_deref(), Some(&b"1"[..]));
        assert!(!manager.commit_snapshot(&snapshot).await.unwrap());
        assert_eq!(store.lock().unwrap().puts, 2);
        server.abort();
    }

    #[derive(Debug)]
    struct SnapshotPublicationProvider {
        op: opendal::Operator,
        barrier: tokio::sync::Barrier,
        reject: bool,
    }

    #[async_trait::async_trait]
    impl crate::io::FileIOProvider for SnapshotPublicationProvider {
        async fn create(&self, path: &str) -> crate::Result<(opendal::Operator, String)> {
            let relative = path.strip_prefix("memory:/").unwrap();
            Ok((self.op.clone(), relative.to_string()))
        }

        async fn write_atomic_if_not_exists(
            &self,
            _: &str,
            _: bytes::Bytes,
        ) -> crate::Result<Option<bool>> {
            if self.reject {
                return Err(crate::Error::IoUnsupported {
                    message: "provider rejected snapshot publication".into(),
                });
            }
            // Both writers must pass the existence check before either can
            // publish. Only the losing writer needs to read the winner back.
            self.barrier.wait().await;
            Ok(None)
        }
    }

    #[tokio::test]
    async fn test_commit_snapshot_concurrent_publication_has_one_winner() {
        let provider = Arc::new(SnapshotPublicationProvider {
            op: opendal::Operator::from_config(opendal::services::MemoryConfig::default()).unwrap(),
            barrier: tokio::sync::Barrier::new(2),
            reject: false,
        });
        let io = FileIOBuilder::new("memory")
            .with_provider(provider)
            .build()
            .unwrap();
        let manager = SnapshotManager::new(io, "memory:/racing-snapshot".into());
        let first = test_snapshot(1);
        let mut json = serde_json::to_value(&first).unwrap();
        json["commitUser"] = "other-writer".into();
        let second: Snapshot = serde_json::from_value(json).unwrap();
        let (a, b) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                manager.commit_snapshot(&first),
                manager.commit_snapshot(&second)
            )
        })
        .await
        .expect("publication must not deadlock");
        let (a, b) = (a.unwrap(), b.unwrap());
        assert_ne!(a, b, "exactly one writer must win the same snapshot ID");
        assert_eq!(
            manager.get_snapshot(1).await.unwrap(),
            if a { first } else { second }
        );
        assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), Some(1));
        let files = manager
            .file_io
            .list_status(&manager.snapshot_dir())
            .await
            .unwrap();
        assert!(files.iter().all(|file| !file.path.contains(".tmp-")));
    }

    #[tokio::test]
    async fn test_commit_snapshot_provider_error_never_falls_back_to_operator() {
        let provider = std::sync::Arc::new(SnapshotPublicationProvider {
            op: opendal::Operator::from_config(opendal::services::MemoryConfig::default()).unwrap(),
            barrier: tokio::sync::Barrier::new(2),
            reject: true,
        });
        let io = FileIOBuilder::new("memory")
            .with_provider(provider.clone())
            .build()
            .unwrap();
        let manager = SnapshotManager::new(io, "memory:/provider-error".into());
        let error = manager
            .commit_snapshot(&test_snapshot(1))
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::Error::IoUnsupported { ref message } if message == "provider rejected snapshot publication")
        );
        assert!(provider.op.list("/").await.unwrap().is_empty());
    }

    #[cfg(feature = "storage-fs")]
    #[tokio::test]
    async fn test_commit_snapshot_local_concurrent_independent_writers() {
        let dir = tempfile::tempdir().unwrap();
        let table_path = dir.path().to_str().unwrap().to_string();
        let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(16));
        let results = futures::future::join_all((0..16).map(|writer| {
            let table_path = table_path.clone();
            let barrier = barrier.clone();
            async move {
                // Separate FileIO instances also cover writers in other processes:
                // publication must not rely on a mutex owned by a committer.
                let io = FileIOBuilder::new("file").build().unwrap();
                let manager = SnapshotManager::new(io, table_path);
                let mut json = serde_json::to_value(test_snapshot(1)).unwrap();
                json["commitUser"] = format!("writer-{writer}").into();
                let snapshot: Snapshot = serde_json::from_value(json).unwrap();
                barrier.wait().await;
                let won = manager.commit_snapshot(&snapshot).await.unwrap();
                (snapshot, won)
            }
        }))
        .await;
        let winners = results.iter().filter(|(_, won)| *won).collect::<Vec<_>>();
        assert_eq!(winners.len(), 1);
        let io = FileIOBuilder::new("file").build().unwrap();
        let manager = SnapshotManager::new(io.clone(), table_path);
        assert_eq!(manager.get_snapshot(1).await.unwrap(), winners[0].0);
        assert_eq!(manager.get_latest_snapshot_id().await.unwrap(), Some(1));
        assert_eq!(
            io.list_status(&manager.snapshot_dir()).await.unwrap().len(),
            2
        );
        assert!(!manager.commit_snapshot(&test_snapshot(1)).await.unwrap());
        assert_eq!(manager.get_snapshot(1).await.unwrap(), winners[0].0);
    }

    fn non_atomic_backend() -> (FileIO, opendal::Operator) {
        let op = opendal::Operator::from_config(opendal::services::MemoryConfig::default())
            .unwrap()
            .layer(opendal::layers::CapabilityOverrideLayer::new(|cap| {
                cap.with_write_with_if_not_exists(false)
            }));
        let io = FileIOBuilder::new("file")
            .with_fs_operator(op.clone())
            .build()
            .unwrap();
        (io, op)
    }

    #[tokio::test]
    async fn test_commit_snapshot_refuses_non_atomic_backend_without_writing() {
        let (io, op) = non_atomic_backend();
        let manager = SnapshotManager::new(io, "/unsafe-snapshot".into());
        let error = manager
            .commit_snapshot(&test_snapshot(1))
            .await
            .unwrap_err();
        assert!(matches!(error, crate::Error::IoUnsupported { .. }));
        assert!(error.to_string().contains("SnapshotCommit"), "{error}");
        assert!(
            op.list("/").await.unwrap().is_empty(),
            "unsafe backends must not receive even a staging write"
        );
    }

    #[tokio::test]
    async fn rollback_restores_tag_without_atomic_publication() -> crate::Result<()> {
        use crate::catalog::Identifier;
        use crate::spec::{Schema, TableSchema};
        use crate::table::{Instant, Table};

        let (io, op) = non_atomic_backend();
        let table = Table::new(
            io,
            Identifier::new("db", "t"),
            "/t".into(),
            TableSchema::new(0, &Schema::builder().build()?),
            None,
        );
        let manager = table.snapshot_manager();
        let snapshot = test_snapshot(1);
        table.tag_manager().create("saved", &snapshot).await?;
        op.write(
            &manager.snapshot_path(2),
            serde_json::to_vec(&test_snapshot(2)).unwrap(),
        )
        .await
        .unwrap();

        table.rollback_to(&Instant::tag("saved")).await?;
        assert_eq!(manager.list_all_ids().await?, vec![1]);
        assert_eq!(manager.get_snapshot(1).await?, snapshot);
        for path in [manager.earliest_hint_path(), manager.latest_hint_path()] {
            assert_eq!(manager.read_hint(&path).await, Some(1));
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_commit_snapshot_rename_error_never_falls_back_to_overwrite() {
        let op = opendal::Operator::from_config(opendal::services::MemoryConfig::default())
            .unwrap()
            .layer(opendal::layers::CapabilityOverrideLayer::new(|cap| {
                // Advertise rename but inject an Unsupported error from the
                // underlying memory service. Conditional put remains available.
                cap.with_rename(true).with_rename_with_if_not_exists(true)
            }));
        let io = FileIOBuilder::new("file")
            .with_fs_operator(op.clone())
            .build()
            .unwrap();
        let manager = SnapshotManager::new(io.clone(), "/failed-rename".into());
        let error = manager
            .commit_snapshot(&test_snapshot(1))
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::Error::IoUnexpected { ref source, .. } if source.kind() == opendal::ErrorKind::Unsupported)
        );
        assert!(!io.exists(&manager.snapshot_path(1)).await.unwrap());
        assert!(!io.exists(&manager.latest_hint_path()).await.unwrap());
    }

    #[cfg(feature = "storage-fs")]
    #[tokio::test]
    async fn test_commit_snapshot_refuses_custom_fs_without_conditional_rename() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = opendal_service_fs::FsConfig::default();
        config.root = Some(dir.path().to_str().unwrap().into());
        let op = opendal::Operator::from_config(config).unwrap().layer(
            opendal::layers::CapabilityOverrideLayer::new(|cap| {
                cap.with_rename_with_if_not_exists(false)
                    .with_write_with_if_not_exists(false)
            }),
        );
        let io = FileIOBuilder::new("file")
            .with_fs_operator(op)
            .build()
            .unwrap();
        let manager = SnapshotManager::new(io, "file:/custom-table".into());
        let error = manager
            .commit_snapshot(&test_snapshot(1))
            .await
            .unwrap_err();
        assert!(matches!(error, crate::Error::IoUnsupported { .. }));
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn test_commit_updates_latest_hint() {
        let (_, sm) = setup("memory:/test_commit_hint").await;
        let snap = test_snapshot(1);
        sm.commit_snapshot(&snap).await.unwrap();

        let latest_id = sm.get_latest_snapshot_id().await.unwrap();
        assert_eq!(latest_id, Some(1));
    }

    #[tokio::test]
    async fn test_write_latest_hint() {
        let (_, sm) = setup("memory:/test_write_hint").await;
        sm.write_latest_hint(42).await.unwrap();
        let hint = sm.read_hint(&sm.latest_hint_path()).await;
        assert_eq!(hint, Some(42));
    }

    #[tokio::test]
    async fn test_list_all_ids_empty() {
        let (_, sm) = setup("memory:/test_list_empty").await;
        assert!(sm.list_all_ids().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_list_all_ids_missing_dir_returns_empty() {
        let file_io = test_file_io();
        let sm = SnapshotManager::new(file_io, "memory:/test_list_missing".to_string());
        assert!(sm.list_all_ids().await.unwrap().is_empty());
        assert!(sm.list_all().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_list_all_ids_sorted() {
        let (_, sm) = setup("memory:/test_list_sorted").await;
        for id in [3, 1, 2] {
            sm.commit_snapshot(&test_snapshot(id)).await.unwrap();
        }
        assert_eq!(sm.list_all_ids().await.unwrap(), vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_list_all_loads_in_order() {
        let (_, sm) = setup("memory:/test_list_all").await;
        for id in [2, 1, 3] {
            sm.commit_snapshot(&test_snapshot(id)).await.unwrap();
        }
        let snaps = sm.list_all().await.unwrap();
        let ids: Vec<i64> = snaps.iter().map(|s| s.id()).collect();
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn test_try_get_snapshot_missing_returns_none() {
        let (_, sm) = setup("memory:/test_try_get_snapshot").await;
        sm.commit_snapshot(&test_snapshot(1)).await.unwrap();

        assert_eq!(sm.try_get_snapshot(1).await.unwrap().unwrap().id(), 1);
        assert!(sm.try_get_snapshot(99).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_list_by_ids_sorted_deduped_and_skips_missing() {
        let (_, sm) = setup("memory:/test_list_by_ids").await;
        for id in [1, 3, 5] {
            sm.commit_snapshot(&test_snapshot(id)).await.unwrap();
        }

        let snaps = sm.list_by_ids([5, 2, 1, 5, 99, 3]).await.unwrap();
        let ids: Vec<i64> = snaps.iter().map(|s| s.id()).collect();
        assert_eq!(ids, vec![1, 3, 5]);
        assert!(sm.list_by_ids(std::iter::empty()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_list_by_ids_large_set_intersects_with_existing_ids() {
        let (file_io, sm) = setup("memory:/test_list_by_ids_large").await;
        for id in [100, 200] {
            sm.commit_snapshot(&test_snapshot(id)).await.unwrap();
        }
        // Unrequested corrupt snapshot must not be read.
        file_io
            .new_output(&sm.snapshot_path(300))
            .unwrap()
            .write(bytes::Bytes::from_static(b"corrupt"))
            .await
            .unwrap();

        // Request > DIRECT_SNAPSHOT_LOOKUP_THRESHOLD ids, mostly expired/missing.
        let mut requested: Vec<i64> = (1..=250).collect();
        requested.push(100); // duplicate
        let snaps = sm.list_by_ids(requested).await.unwrap();
        let ids: Vec<i64> = snaps.iter().map(|s| s.id()).collect();
        assert_eq!(ids, vec![100, 200]);

        // All requested ids expired -> returns empty cleanly.
        let expired: Vec<i64> = (1000..=1100).collect();
        assert!(sm.list_by_ids(expired).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_list_in_range_filters_bounds() {
        let (_, sm) = setup("memory:/test_list_in_range").await;
        for id in 1..=5 {
            sm.commit_snapshot(&test_snapshot(id)).await.unwrap();
        }

        let ids = |snaps: Vec<Snapshot>| snaps.into_iter().map(|s| s.id()).collect::<Vec<_>>();
        assert_eq!(
            ids(sm.list_in_range(Some(2), Some(4)).await.unwrap()),
            vec![2, 3, 4]
        );
        assert_eq!(
            ids(sm.list_in_range(Some(4), None).await.unwrap()),
            vec![4, 5]
        );
        assert_eq!(
            ids(sm.list_in_range(None, Some(2)).await.unwrap()),
            vec![1, 2]
        );
        assert!(sm.list_in_range(Some(5), Some(2)).await.unwrap().is_empty());
        assert_eq!(
            ids(sm.list_in_range(None, None).await.unwrap()),
            vec![1, 2, 3, 4, 5]
        );
    }

    #[tokio::test]
    async fn test_load_snapshots_sorted_skips_deleted_snapshots() {
        let (_, sm) = setup("memory:/test_skip_deleted").await;
        for id in 1..=4 {
            sm.commit_snapshot(&test_snapshot(id)).await.unwrap();
        }
        // Simulate snapshot 2 expiring after list_all_ids returned [1, 2, 3, 4].
        sm.delete_snapshot(2).await.unwrap();

        let snaps = sm.load_snapshots_sorted(vec![1, 2, 3, 4]).await.unwrap();
        let ids: Vec<i64> = snaps.iter().map(|s| s.id()).collect();
        assert_eq!(ids, vec![1, 3, 4]);
    }

    #[tokio::test]
    async fn test_load_snapshots_sorted_propagates_corrupt_snapshot_error() {
        let (file_io, sm) = setup("memory:/test_corrupt_snapshot").await;
        sm.commit_snapshot(&test_snapshot(1)).await.unwrap();
        let corrupt_path = sm.snapshot_path(2);
        file_io
            .new_output(&corrupt_path)
            .unwrap()
            .write(bytes::Bytes::from_static(b"not-valid-json"))
            .await
            .unwrap();

        let err = sm.list_all().await.unwrap_err();
        assert!(matches!(err, crate::Error::DataInvalid { .. }));
    }

    #[test]
    fn test_branch_scopes_snapshot_paths_only() {
        let sm = SnapshotManager::new(test_file_io(), "memory:/test_branch_paths".to_string());
        let branch_sm = sm.with_branch("b1");

        assert_eq!(
            branch_sm.snapshot_path(1),
            "memory:/test_branch_paths/branch/branch-b1/snapshot/snapshot-1"
        );
        assert_eq!(
            branch_sm.latest_hint_path(),
            "memory:/test_branch_paths/branch/branch-b1/snapshot/LATEST"
        );
        assert_eq!(
            branch_sm.manifest_path("manifest-list-1"),
            "memory:/test_branch_paths/manifest/manifest-list-1"
        );

        let other_branch_sm = branch_sm.with_branch("b2");
        assert_eq!(
            other_branch_sm.snapshot_dir(),
            "memory:/test_branch_paths/branch/branch-b2/snapshot"
        );
        assert_eq!(
            other_branch_sm.manifest_dir(),
            "memory:/test_branch_paths/manifest"
        );
        assert_eq!(
            other_branch_sm
                .with_branch(DEFAULT_MAIN_BRANCH)
                .snapshot_dir(),
            "memory:/test_branch_paths/snapshot"
        );
    }
}
