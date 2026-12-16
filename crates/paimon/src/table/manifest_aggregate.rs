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

//! Bounded-memory, concurrent two-phase aggregation over [`SlimManifestEntry`] records.
//!
//! Shared by metadata-only partition scans (filesystem partition listing,
//! `Table::partition_stats`, `$partitions`, and `Table::partition_row_counts`):
//! - decodes manifests through [`visit_slim_manifest_entries`], skipping
//!   per-column statistics in place;
//! - scans manifests carrying DELETEs first to build a complete Paimon
//!   `Identifier` delete set while retaining up to [`RETAINED_ADD_BUDGET`] ADD
//!   payloads so delete-bearing manifests usually need only a single read;
//! - streams remaining ADD-bearing manifests concurrently (32-way async I/O
//!   pipelined into bounded blocking decode tasks), aggregating each manifest
//!   into a small per-partition map before merging into a deterministic
//!   `BTreeMap` keyed by serialized partition bytes.
//!
//! Like Java `AbstractFileStoreScan::readPartitionEntries` and this crate's
//! `TableScan` (`merge_manifest_entries`), this relies on Paimon's manifest
//! invariant that each file `Identifier` is added at most once and deleted at
//! most once: DELETEs are collected into a global set without ordering, and
//! live ADDs are streamed directly without retaining a full-table ADD set.

use std::collections::btree_map::Entry as BTreeEntry;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};

use crate::io::FileIO;
use crate::spec::avro::{visit_slim_manifest_entries, SharedSchemaCache, SlimManifestEntry};
use crate::spec::{FileKind, ManifestFileMeta};
use crate::table::partition_filter::PartitionFilter;

/// Independent I/O and blocking decode limits for data manifests.
pub(crate) const MANIFEST_READ_CONCURRENCY: usize = 32;

/// ADD identities retained from delete-bearing manifests to avoid fetching them twice.
/// This bounds entry count, not embedded-index payload bytes.
pub(crate) const RETAINED_ADD_BUDGET: i64 = 1_000_000;

fn manifest_decode_concurrency() -> usize {
    std::thread::available_parallelism()
        .map_or(2, |parallelism| parallelism.get())
        .clamp(2, MANIFEST_READ_CONCURRENCY)
}

/// Per-partition aggregation over live [`SlimManifestEntry`] records.
pub(crate) trait SlimPartitionAggregator: Send + Sync + 'static {
    type Accum: Default + Send + 'static;
    type RetainedPayload: Send + 'static;

    /// Extract the minimal per-file fields needed if an ADD from a
    /// delete-bearing manifest is retained across phase 1.
    fn retain(&self, entry: &SlimManifestEntry<'_>) -> Self::RetainedPayload;

    /// Fold one live ADD entry decoded during phase 2 into `accum`.
    fn accumulate_entry(
        &self,
        accum: &mut Self::Accum,
        entry: &SlimManifestEntry<'_>,
    ) -> crate::Result<()>;

    /// Fold one surviving ADD retained during phase 1 into `accum`.
    fn accumulate_retained(
        &self,
        accum: &mut Self::Accum,
        partition: &[u8],
        bucket: i32,
        file_name: &str,
        payload: Self::RetainedPayload,
    ) -> crate::Result<()>;

    /// Merge a per-manifest partition accumulator into the global accumulator.
    fn merge(&self, target: &mut Self::Accum, other: Self::Accum);
}

/// Identifiers of deleted files, matching the full Paimon `Identifier` semantics.
///
/// Nested so ADD lookups borrow partition/file-name bytes from the decode buffer
/// and each partition is stored only once.
#[derive(Debug, Default)]
pub(crate) struct DeleteSet {
    by_partition: HashMap<Box<[u8]>, DeletedFiles>,
}

type DeletedFiles = HashMap<Box<str>, Vec<DeletedFile>>;

#[derive(Debug, PartialEq, Eq)]
struct DeletedFile {
    bucket: i32,
    level: i32,
    extra_files: Vec<Box<str>>,
    // Exact identity matching requires the payload. A spill-backed delete set can
    // replace this copy if embedded-index memory becomes a measured bottleneck.
    embedded_index: Option<Box<[u8]>>,
    external_path: Option<Box<str>>,
}

impl DeletedFile {
    fn from_entry(entry: &SlimManifestEntry<'_>) -> Self {
        Self {
            bucket: entry.bucket,
            level: entry.level,
            extra_files: entry
                .extra_files
                .iter()
                .map(|value| Box::from(*value))
                .collect(),
            embedded_index: entry.embedded_index.map(Box::from),
            external_path: entry.external_path.map(Box::from),
        }
    }

    fn matches(&self, entry: &SlimManifestEntry<'_>) -> bool {
        self.bucket == entry.bucket
            && self.level == entry.level
            && self.embedded_index.as_deref() == entry.embedded_index
            && self.external_path.as_deref() == entry.external_path
            && self.extra_files.len() == entry.extra_files.len()
            && self
                .extra_files
                .iter()
                .zip(&entry.extra_files)
                .all(|(left, right)| &**left == *right)
    }
}

pub(crate) struct RetainedAdd<P> {
    partition: Arc<[u8]>,
    file_name: Box<str>,
    identity: DeletedFile,
    payload: P,
}

#[derive(Default)]
struct PartitionInterner {
    last: Option<Arc<[u8]>>,
}

impl PartitionInterner {
    fn intern(&mut self, partition: &[u8]) -> Arc<[u8]> {
        match &self.last {
            Some(last) if &**last == partition => Arc::clone(last),
            _ => {
                let partition = Arc::from(partition);
                self.last = Some(Arc::clone(&partition));
                partition
            }
        }
    }
}

impl DeleteSet {
    pub(crate) fn is_empty(&self) -> bool {
        self.by_partition.is_empty()
    }

    fn insert(&mut self, entry: &SlimManifestEntry<'_>) {
        let files = match self.by_partition.get_mut(entry.partition) {
            Some(files) => files,
            None => self
                .by_partition
                .entry(Box::from(entry.partition))
                .or_default(),
        };
        let deleted = DeletedFile::from_entry(entry);
        let slots = files.entry(Box::from(entry.file_name)).or_default();
        if !slots.contains(&deleted) {
            slots.push(deleted);
        }
    }

    fn contains(&self, entry: &SlimManifestEntry<'_>) -> bool {
        self.by_partition
            .get(entry.partition)
            .and_then(|files| files.get(entry.file_name))
            .is_some_and(|slots| slots.iter().any(|deleted| deleted.matches(entry)))
    }

    fn contains_retained<P>(&self, add: &RetainedAdd<P>) -> bool {
        self.by_partition
            .get(&*add.partition)
            .and_then(|files| files.get(&*add.file_name))
            .is_some_and(|slots| slots.contains(&add.identity))
    }

    fn merge(&mut self, other: DeleteSet) {
        for (partition, files) in other.by_partition {
            let target = self.by_partition.entry(partition).or_default();
            for (file_name, deleted) in files {
                let slots = target.entry(file_name).or_default();
                for entry in deleted {
                    if !slots.contains(&entry) {
                        slots.push(entry);
                    }
                }
            }
        }
    }
}

/// Entry-level partition filter, remembering the last verdict because manifests
/// list long runs of files from the same partition.
pub(crate) struct PartitionMatcher<'a> {
    filter: Option<&'a PartitionFilter>,
    last_partition: Vec<u8>,
    last_verdict: Option<bool>,
}

impl<'a> PartitionMatcher<'a> {
    pub(crate) fn new(filter: Option<&'a PartitionFilter>) -> Self {
        Self {
            filter,
            last_partition: Vec::new(),
            last_verdict: None,
        }
    }

    pub(crate) fn matches(&mut self, partition: &[u8]) -> crate::Result<bool> {
        let Some(filter) = self.filter else {
            return Ok(true);
        };
        if let Some(verdict) = self.last_verdict {
            if self.last_partition == partition {
                return Ok(verdict);
            }
        }
        let verdict = filter.matches_entry(partition)?;
        self.last_partition.clear();
        self.last_partition.extend_from_slice(partition);
        self.last_verdict = Some(verdict);
        Ok(verdict)
    }
}

pub(crate) struct DeleteManifestSummary<P> {
    pub(crate) deletes: DeleteSet,
    /// `None` when the retention budget ran out and the manifest must be re-read.
    pub(crate) adds: Option<Vec<RetainedAdd<P>>>,
}

/// Reserve a whole manifest, so concurrent decoders cannot each retain a prefix
/// then all abandon it when the shared budget runs out.
pub(crate) fn reserve_retained_adds(budget: &AtomicI64, count: i64) -> Option<usize> {
    let capacity = usize::try_from(count).ok()?;
    budget
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |available| {
            available
                .checked_sub(count)
                .filter(|remaining| *remaining >= 0)
        })
        .ok()
        .map(|_| capacity)
}

pub(crate) fn summarize_delete_manifest<A: SlimPartitionAggregator>(
    bytes: &[u8],
    cache: &SharedSchemaCache,
    budget: &AtomicI64,
    num_added_files: i64,
    filter: Option<&PartitionFilter>,
    aggregator: &A,
) -> crate::Result<DeleteManifestSummary<A::RetainedPayload>> {
    // ponytail: the whole-manifest count can over-reserve under a partition
    // filter and cause extra rereads; selected-entry reservations need profiling.
    let reservation = reserve_retained_adds(budget, num_added_files);
    let mut matcher = PartitionMatcher::new(filter);
    let mut interner = PartitionInterner::default();
    let mut deletes = DeleteSet::default();
    let mut adds = reservation.map(|_| Vec::new());
    visit_slim_manifest_entries(bytes, cache, &mut |entry| {
        if !matcher.matches(entry.partition)? {
            return Ok(());
        }
        match entry.kind {
            FileKind::Delete => deletes.insert(&entry),
            FileKind::Add => {
                if let Some(retained) = adds.as_mut() {
                    if retained.len() < reservation.unwrap_or(0) {
                        retained.push(RetainedAdd {
                            partition: interner.intern(entry.partition),
                            file_name: Box::from(entry.file_name),
                            identity: DeletedFile::from_entry(&entry),
                            payload: aggregator.retain(&entry),
                        });
                    } else {
                        // An understated manifest count must not exceed the
                        // reservation or make us lose ADDs: re-read instead.
                        adds = None;
                    }
                }
            }
        }
        Ok(())
    })?;
    if let Some(reserved) = reservation {
        let unused = reserved - adds.as_ref().map_or(0, Vec::len);
        if unused > 0 {
            budget.fetch_add(unused as i64, Ordering::Relaxed);
        }
    }
    Ok(DeleteManifestSummary { deletes, adds })
}

/// Second-pass result of one manifest: its live ADD files, already aggregated.
pub(crate) fn aggregate_manifest<A: SlimPartitionAggregator>(
    bytes: &[u8],
    cache: &SharedSchemaCache,
    deletes: Option<&DeleteSet>,
    filter: Option<&PartitionFilter>,
    aggregator: &A,
) -> crate::Result<HashMap<Vec<u8>, A::Accum>> {
    let mut matcher = PartitionMatcher::new(filter);
    let mut accums: HashMap<Vec<u8>, A::Accum> = HashMap::new();
    visit_slim_manifest_entries(bytes, cache, &mut |entry| {
        if entry.kind == FileKind::Add
            && matcher.matches(entry.partition)?
            && !deletes.is_some_and(|deletes| deletes.contains(&entry))
        {
            let accum = match accums.get_mut(entry.partition) {
                Some(accum) => accum,
                None => accums.entry(entry.partition.to_vec()).or_default(),
            };
            aggregator.accumulate_entry(accum, &entry)?;
        }
        Ok(())
    })?;
    Ok(accums)
}

/// Fetch and decode at most 32 manifests in one pipeline. A semaphore limits
/// CPU-heavy Avro work on Tokio's blocking pool without adding another buffer.
fn read_manifests<T, F>(
    file_io: &FileIO,
    manifest_dir: &str,
    manifests: Vec<ManifestFileMeta>,
    decode: F,
) -> impl futures::Stream<Item = crate::Result<(ManifestFileMeta, T)>>
where
    T: Send + 'static,
    F: Fn(&[u8], &ManifestFileMeta) -> crate::Result<T> + Send + Sync + 'static,
{
    let file_io = file_io.clone();
    let manifest_dir = manifest_dir.to_string();
    let decode = Arc::new(decode);
    let decode_permits = Arc::new(tokio::sync::Semaphore::new(manifest_decode_concurrency()));
    futures::stream::iter(manifests)
        .map(move |meta| {
            let file_io = file_io.clone();
            let path = format!("{}/{}", manifest_dir, meta.file_name());
            let decode = Arc::clone(&decode);
            let decode_permits = Arc::clone(&decode_permits);
            async move {
                let bytes = file_io
                    .new_input(&path)?
                    .read_with_size_hint(Some(meta.file_size()))
                    .await?;
                let permit = decode_permits.acquire_owned().await.map_err(|error| {
                    crate::Error::UnexpectedError {
                        message: format!("manifest decode semaphore closed: {error}"),
                        source: Some(Box::new(error)),
                    }
                })?;
                match tokio::runtime::Handle::try_current() {
                    Ok(runtime) => runtime
                        .spawn_blocking(move || {
                            let _permit = permit;
                            decode(&bytes, &meta).map(|decoded| (meta, decoded))
                        })
                        .await
                        .map_err(|error| crate::Error::UnexpectedError {
                            message: format!("manifest decode task failed: {error}"),
                            source: Some(Box::new(error)),
                        })?,
                    Err(_) => {
                        let _permit = permit;
                        decode(&bytes, &meta).map(|decoded| (meta, decoded))
                    }
                }
            }
        })
        .buffer_unordered(MANIFEST_READ_CONCURRENCY)
}

fn merge_into_totals<A: SlimPartitionAggregator>(
    totals: &mut BTreeMap<Vec<u8>, A::Accum>,
    partition: Vec<u8>,
    accum: A::Accum,
    aggregator: &A,
) {
    match totals.entry(partition) {
        BTreeEntry::Vacant(slot) => {
            slot.insert(accum);
        }
        BTreeEntry::Occupied(mut slot) => {
            aggregator.merge(slot.get_mut(), accum);
        }
    }
}

pub(crate) async fn aggregate_manifests<A: SlimPartitionAggregator>(
    file_io: &FileIO,
    manifest_dir: &str,
    manifests: Vec<ManifestFileMeta>,
    filter: Option<Arc<PartitionFilter>>,
    aggregator: Arc<A>,
    retained_add_budget: i64,
) -> crate::Result<BTreeMap<Vec<u8>, A::Accum>> {
    let cache = SharedSchemaCache::new();
    let mut with_deletes = Vec::new();
    let mut second_pass = Vec::new();
    for meta in manifests {
        if meta.num_deleted_files() > 0 {
            with_deletes.push(meta);
        } else if meta.num_added_files() > 0 {
            second_pass.push(meta);
        }
    }

    // Keep a bounded number of ADDs while collecting the global delete set.
    // Manifests without a complete reservation are fetched again.
    let mut deletes = DeleteSet::default();
    let mut retained_adds = Vec::new();
    if !with_deletes.is_empty() {
        let cache = cache.clone();
        let filter = filter.clone();
        let aggregator = Arc::clone(&aggregator);
        let budget = AtomicI64::new(retained_add_budget);
        let mut summaries = std::pin::pin!(read_manifests(
            file_io,
            manifest_dir,
            with_deletes,
            move |bytes, meta| {
                summarize_delete_manifest(
                    bytes,
                    &cache,
                    &budget,
                    meta.num_added_files(),
                    filter.as_deref(),
                    aggregator.as_ref(),
                )
            },
        ));
        while let Some((meta, summary)) = summaries.try_next().await? {
            deletes.merge(summary.deletes);
            match summary.adds {
                Some(adds) => retained_adds.extend(adds),
                None => second_pass.push(meta),
            }
        }
    }

    let mut totals: BTreeMap<Vec<u8>, A::Accum> = BTreeMap::new();
    if !retained_adds.is_empty() {
        let mut retained_accums: HashMap<Vec<u8>, A::Accum> = HashMap::new();
        for add in retained_adds {
            if !deletes.contains_retained(&add) {
                let accum = match retained_accums.get_mut(&*add.partition) {
                    Some(accum) => accum,
                    None => retained_accums.entry(add.partition.to_vec()).or_default(),
                };
                aggregator.accumulate_retained(
                    accum,
                    &add.partition,
                    add.identity.bucket,
                    &add.file_name,
                    add.payload,
                )?;
            }
        }
        for (partition, accum) in retained_accums {
            merge_into_totals(&mut totals, partition, accum, aggregator.as_ref());
        }
    }

    // Aggregate manifests without DELETEs and those that exceeded the ADD budget.
    if !second_pass.is_empty() {
        let deletes = (!deletes.is_empty()).then(|| Arc::new(deletes));
        let aggregator_for_tasks = Arc::clone(&aggregator);
        let mut aggregated = std::pin::pin!(read_manifests(
            file_io,
            manifest_dir,
            second_pass,
            move |bytes, _| {
                aggregate_manifest(
                    bytes,
                    &cache,
                    deletes.as_deref(),
                    filter.as_deref(),
                    aggregator_for_tasks.as_ref(),
                )
            },
        ));
        while let Some((_, accums)) = aggregated.try_next().await? {
            for (partition, accum) in accums {
                merge_into_totals(&mut totals, partition, accum, aggregator.as_ref());
            }
        }
    }

    Ok(totals)
}
