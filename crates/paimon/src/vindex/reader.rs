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

mod range;

use crate::vector_search::{GlobalIndexIOMeta, ScoredRowIds, VectorSearch};
use crate::vindex::vector_search_timing_enabled;
use paimon_vindex_core::distance::MetricType;
use paimon_vindex_core::index::{
    IndexType, SearchWidth, VectorIndexMetadata, VectorIndexReader as VIndexReader,
    VectorIndexReaderOptions, VectorSearchParams,
};
use paimon_vindex_core::io::{ReadRequest, SeekRead, SeekReadCapabilities};
use std::borrow::Borrow;
use std::collections::{BTreeSet, BinaryHeap, HashMap};
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const NPROBE_PARAMETER: &str = "ivf.nprobe";
// Matches Java's NativeVectorGlobalIndexReader; l_search is intentionally snake_case.
const L_SEARCH_PARAMETER: &str = "diskann.l_search";
const READER_MEMORY_BUDGET_PARAMETER: &str = "vindex.reader.memory-budget-bytes";
const NATIVE_BATCH_PROCESS_WORKING_SET_BYTES: usize = 64 * 1024 * 1024;
// Native searches run on dedicated executor threads, so blocking here does not block async I/O.
static NATIVE_BATCH_MEMORY_POOL: NativeBatchMemoryPool =
    NativeBatchMemoryPool::new(NATIVE_BATCH_PROCESS_WORKING_SET_BYTES);

struct NativeBatchMemoryPool {
    capacity: usize,
    available_bytes: Mutex<usize>,
    memory_available: Condvar,
}

impl NativeBatchMemoryPool {
    const fn new(bytes: usize) -> Self {
        Self {
            capacity: bytes,
            available_bytes: Mutex::new(bytes),
            memory_available: Condvar::new(),
        }
    }

    fn acquire(&self, bytes: usize) -> NativeBatchMemoryPermit<'_> {
        let bytes = bytes.min(self.capacity);
        let mut available = self
            .available_bytes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while *available < bytes {
            available = self
                .memory_available
                .wait(available)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
        *available -= bytes;
        NativeBatchMemoryPermit { pool: self, bytes }
    }
}

struct NativeBatchMemoryPermit<'a> {
    pool: &'a NativeBatchMemoryPool,
    bytes: usize,
}

impl Drop for NativeBatchMemoryPermit<'_> {
    fn drop(&mut self) {
        let mut available = self
            .pool
            .available_bytes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *available += self.bytes;
        drop(available);
        self.pool.memory_available.notify_all();
    }
}

fn acquire_native_batch_memory(bytes: usize) -> NativeBatchMemoryPermit<'static> {
    NATIVE_BATCH_MEMORY_POOL.acquire(bytes)
}

fn native_batch_memory_reservation(index_parallelism: usize) -> usize {
    NATIVE_BATCH_PROCESS_WORKING_SET_BYTES / index_parallelism.max(1)
}

#[derive(Clone, Copy, Default)]
struct VindexLoadTiming {
    total: Duration,
    vindex_open: Duration,
    metadata: Duration,
    optimize: Duration,
}

#[derive(Default)]
struct VindexBatchStats {
    nprobes: BTreeSet<Option<usize>>,
    native_chunk_queries: Vec<usize>,
    scalar_chunk_count: usize,
    max_chunk_size: usize,
    memory_budget_bytes: usize,
    batch_index_parallelism: usize,
}

type VindexBatchSearchResult<T> = (Vec<Option<T>>, Option<VindexBatchStats>);

// Map consumers look up individual scores. Native ranking consumes aligned
// vectors directly, without building a map and immediately unpacking it.
trait SearchHits: Sized {
    fn from_map(map: HashMap<u64, f32>) -> Self;
    fn collect_hits(hits: impl DoubleEndedIterator<Item = (u64, f32)> + ExactSizeIterator) -> Self;
}

impl SearchHits for HashMap<u64, f32> {
    fn from_map(map: Self) -> Self {
        map
    }

    fn collect_hits(hits: impl DoubleEndedIterator<Item = (u64, f32)> + ExactSizeIterator) -> Self {
        hits.collect()
    }
}

impl SearchHits for ScoredRowIds {
    fn from_map(map: HashMap<u64, f32>) -> Self {
        Self::from_scored_map(map)
    }

    fn collect_hits(hits: impl DoubleEndedIterator<Item = (u64, f32)> + ExactSizeIterator) -> Self {
        // Preserve last-write-wins when several labels identify the same row.
        let mut seen = std::collections::HashSet::with_capacity(hits.len());
        let (row_ids, scores) = hits.rev().filter(|(id, _)| seen.insert(*id)).unzip();
        Self::new(row_ids, scores)
    }
}

trait ErasedSeekRead: Send {
    fn pread_erased(&mut self, ranges: &mut [ReadRequest<'_>]) -> io::Result<()>;

    fn try_clone_erased(&self) -> io::Result<Option<VindexInput>>;

    fn capabilities_erased(&self) -> SeekReadCapabilities;
}

impl<T: SeekRead + 'static> ErasedSeekRead for T {
    fn pread_erased(&mut self, ranges: &mut [ReadRequest<'_>]) -> io::Result<()> {
        SeekRead::pread(self, ranges)
    }

    fn try_clone_erased(&self) -> io::Result<Option<VindexInput>> {
        Ok(SeekRead::try_clone_reader(self)?.map(VindexInput::new))
    }

    fn capabilities_erased(&self) -> SeekReadCapabilities {
        SeekRead::read_capabilities(self)
    }
}

// The native reader owns its input. A DiskANN F32 scan also needs positional
// access to that same immutable file, including for non-cloneable sources.
#[derive(Clone)]
struct VindexInput(Arc<Mutex<dyn ErasedSeekRead>>);

impl VindexInput {
    fn new<S: SeekRead + 'static>(source: S) -> Self {
        Self(Arc::new(Mutex::new(source)))
    }
}

impl SeekRead for VindexInput {
    fn pread(&mut self, ranges: &mut [ReadRequest<'_>]) -> io::Result<()> {
        // Only a non-cloneable DiskANN input needs to stay shared after open.
        if let Some(input) = Arc::get_mut(&mut self.0) {
            return input.get_mut().unwrap().pread_erased(ranges);
        }
        self.0.lock().unwrap().pread_erased(ranges)
    }

    fn try_clone_reader(&self) -> io::Result<Option<Self>> {
        // Native workers still get independent handles when supported.
        self.0.lock().unwrap().try_clone_erased()
    }

    fn read_capabilities(&self) -> SeekReadCapabilities {
        self.0.lock().unwrap().capabilities_erased()
    }
}

pub struct VindexVectorGlobalIndexReader {
    io_meta: GlobalIndexIOMeta,
    options: HashMap<String, String>,
    batch_index_parallelism: usize,
    list_row_count: Option<u64>,
    reader: Option<VIndexReader<VindexInput>>,
    diskann_f32_input: Option<VindexInput>,
    metadata: Option<VectorIndexMetadata>,
    timing_enabled: bool,
    load_timing: VindexLoadTiming,
    batch_stats: Option<VindexBatchStats>,
}

impl VindexVectorGlobalIndexReader {
    pub fn new(io_meta: GlobalIndexIOMeta, options: HashMap<String, String>) -> Self {
        Self {
            io_meta,
            options,
            batch_index_parallelism: 1,
            list_row_count: None,
            reader: None,
            diskann_f32_input: None,
            metadata: None,
            timing_enabled: vector_search_timing_enabled(),
            load_timing: VindexLoadTiming::default(),
            batch_stats: None,
        }
    }

    pub(crate) fn with_batch_index_parallelism(mut self, parallelism: usize) -> Self {
        self.batch_index_parallelism = parallelism.max(1);
        self
    }

    pub(crate) fn with_list_row_count(mut self, row_count: Option<u64>) -> Self {
        self.list_row_count = row_count;
        self
    }

    pub fn visit_vector_search<S: SeekRead + 'static>(
        &mut self,
        vector_search: &VectorSearch,
        stream_fn: impl FnOnce(&str) -> crate::Result<S>,
    ) -> crate::Result<Option<HashMap<u64, f32>>> {
        Ok(self
            .visit_batch_vector_search(std::slice::from_ref(vector_search), stream_fn)?
            .pop()
            .expect("single vector search result"))
    }

    pub fn visit_batch_vector_search<S: SeekRead + 'static>(
        &mut self,
        vector_searches: &[VectorSearch],
        stream_fn: impl FnOnce(&str) -> crate::Result<S>,
    ) -> crate::Result<Vec<Option<HashMap<u64, f32>>>> {
        self.visit_batch_vector_search_validated(vector_searches, stream_fn, |_| Ok(()))
    }

    pub(crate) fn visit_batch_vector_search_validated<S, F>(
        &mut self,
        vector_searches: &[VectorSearch],
        stream_fn: impl FnOnce(&str) -> crate::Result<S>,
        validate: F,
    ) -> crate::Result<Vec<Option<HashMap<u64, f32>>>>
    where
        S: SeekRead + 'static,
        F: FnOnce(&VectorIndexMetadata) -> crate::Result<()>,
    {
        self.ensure_loaded(stream_fn, validate)?;
        self.search_loaded_batch(vector_searches, None)
    }

    pub(crate) fn search_loaded_batch(
        &mut self,
        vector_searches: &[impl Borrow<VectorSearch>],
        nprobe_override: Option<usize>,
    ) -> crate::Result<Vec<Option<HashMap<u64, f32>>>> {
        self.search_loaded(vector_searches, nprobe_override)
    }

    /// Collect shard-local hits directly into maps for dictionary consumers.
    #[cfg(any(test, feature = "internal-api"))]
    pub fn search_maps(
        &mut self,
        vectors: Vec<Vec<f32>>,
        limit: usize,
        filter: Option<roaring::RoaringTreemap>,
        options: HashMap<String, String>,
    ) -> crate::Result<Vec<Option<HashMap<u64, f32>>>> {
        let searches = shard_queries(vectors, limit, filter, options)?;
        self.search_loaded_batch(&searches, None)
    }

    /// Search an open shard with one candidate bitmap shared by all queries.
    /// Returned IDs are relative to the shard.
    pub fn search_scored(
        &mut self,
        vectors: Vec<Vec<f32>>,
        limit: usize,
        filter: Option<roaring::RoaringTreemap>,
        options: HashMap<String, String>,
    ) -> crate::Result<Vec<Option<ScoredRowIds>>> {
        let searches = shard_queries(vectors, limit, filter, options)?;
        self.search_loaded(&searches, None)
    }

    fn search_loaded<T: SearchHits>(
        &mut self,
        vector_searches: &[impl Borrow<VectorSearch>],
        nprobe_override: Option<usize>,
    ) -> crate::Result<Vec<Option<T>>> {
        let search_start = self.timing_enabled.then(Instant::now);
        let results = self.search_batch(vector_searches, nprobe_override)?;
        // A preloaded reader reports its loading cost with its first search only.
        let load_timing = std::mem::take(&mut self.load_timing);
        if let (Some(search_start), Some(stats)) = (search_start, self.batch_stats.as_ref()) {
            let native_search = search_start.elapsed();
            let total = load_timing.total.saturating_add(native_search);
            let load = load_timing
                .vindex_open
                .saturating_add(load_timing.metadata)
                .saturating_add(load_timing.optimize);
            let unattributed = load_timing.total.saturating_sub(load);
            let chunk_queries = stats
                .native_chunk_queries
                .iter()
                .map(usize::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let nprobe = stats
                .nprobes
                .iter()
                .map(|width| width.map_or_else(|| "auto".to_string(), |width| width.to_string()))
                .collect::<Vec<_>>()
                .join(",");
            log::debug!(
                target: "paimon::vector_search",
                "event=paimon_vindex_reader file={} nq={} nprobe={} batch_index_parallelism={} memory_budget_bytes={} max_chunk_size={} native_chunk_count={} native_chunk_queries={} scalar_chunk_count={} total_ms={:.3} vindex_open_ms={:.3} metadata_ms={:.3} optimize_ms={:.3} native_search_wall_ms={:.3} unattributed_ms={:.3}",
                self.io_meta.file_path,
                vector_searches.len(),
                nprobe,
                stats.batch_index_parallelism,
                stats.memory_budget_bytes,
                stats.max_chunk_size,
                stats.native_chunk_queries.len(),
                chunk_queries,
                stats.scalar_chunk_count,
                total.as_secs_f64() * 1000.0,
                load_timing.vindex_open.as_secs_f64() * 1000.0,
                load_timing.metadata.as_secs_f64() * 1000.0,
                load_timing.optimize.as_secs_f64() * 1000.0,
                native_search.as_secs_f64() * 1000.0,
                unattributed.as_secs_f64() * 1000.0,
            );
        }
        Ok(results)
    }

    /// Open and optimize the index without executing a query.
    pub fn load<S: SeekRead + 'static>(
        &mut self,
        stream_fn: impl FnOnce(&str) -> crate::Result<S>,
    ) -> crate::Result<()> {
        self.ensure_loaded(stream_fn, |_| Ok(()))
    }

    pub(crate) fn load_validated<S: SeekRead + 'static>(
        &mut self,
        stream_fn: impl FnOnce(&str) -> crate::Result<S>,
        validate: impl FnOnce(&VectorIndexMetadata) -> crate::Result<()>,
    ) -> crate::Result<()> {
        self.ensure_loaded(stream_fn, validate)
    }

    pub fn metadata(&self) -> crate::Result<&VectorIndexMetadata> {
        self.metadata
            .as_ref()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "vindex metadata not initialized".to_string(),
                source: None,
            })
    }

    fn search_batch<T: SearchHits>(
        &mut self,
        vector_searches: &[impl Borrow<VectorSearch>],
        nprobe_override: Option<usize>,
    ) -> crate::Result<Vec<Option<T>>> {
        if let Some(range) = vector_searches
            .first()
            .and_then(|s| s.borrow().distance_range)
        {
            let metric = self.metadata()?.metric;
            let mut results =
                self.search_loaded_range_distances(vector_searches, range, |a, b| {
                    convert_distance_to_score(b.1, metric)
                        .total_cmp(&convert_distance_to_score(a.1, metric))
                        .then_with(|| a.0.cmp(&b.0))
                })?;
            for scores in results.iter_mut().flatten() {
                for value in scores.values_mut() {
                    *value = convert_distance_to_score(*value, metric);
                }
            }
            return Ok(results
                .into_iter()
                .map(|hits| hits.map(T::from_map))
                .collect());
        }
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "vindex reader not initialized".to_string(),
                source: None,
            })?;
        let metadata = self
            .metadata
            .as_ref()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "vindex metadata not initialized".to_string(),
                source: None,
            })?;
        if let Some(row_count) = self.list_row_count {
            if metadata.metric != MetricType::Cosine {
                return Err(super::multi_vector::invalid(
                    "MultiVector indexes require cosine similarity",
                ));
            }
            let prepared =
                prepare_batch_searches(metadata, &self.options, vector_searches, true, None)?;
            return vector_searches
                .iter()
                .zip(prepared)
                .map(|(query, prepared)| match prepared {
                    Some(prepared) => {
                        search_distinct_rows(reader, metadata, query.borrow(), row_count, prepared)
                            .map(|hits| hits.map(T::from_map))
                    }
                    None => Ok(None),
                })
                .collect();
        }
        let (results, batch_stats) = search_batch_vindex(
            reader,
            metadata,
            &self.options,
            vector_searches,
            nprobe_override,
            self.batch_index_parallelism,
            self.timing_enabled,
        )?;
        self.batch_stats = batch_stats;
        Ok(results)
    }

    #[cfg(test)]
    fn search(&mut self, vector_search: &VectorSearch) -> crate::Result<Option<HashMap<u64, f32>>> {
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "vindex reader not initialized".to_string(),
                source: None,
            })?;
        let metadata = self
            .metadata
            .as_ref()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "vindex metadata not initialized".to_string(),
                source: None,
            })?;

        search_vindex(reader, metadata, &self.options, vector_search)
    }

    fn ensure_loaded<S, F>(
        &mut self,
        stream_fn: impl FnOnce(&str) -> crate::Result<S>,
        validate: F,
    ) -> crate::Result<()>
    where
        S: SeekRead + 'static,
        F: FnOnce(&VectorIndexMetadata) -> crate::Result<()>,
    {
        self.ensure_loaded_with_optimizer(stream_fn, validate, |reader| {
            reader
                .optimize_for_search()
                .map_err(|e| crate::Error::DataInvalid {
                    message: format!("Failed to optimize paimon-vindex-core reader: {}", e),
                    source: Some(Box::new(e)),
                })
        })
    }

    fn ensure_loaded_with_optimizer<S, F, O>(
        &mut self,
        stream_fn: impl FnOnce(&str) -> crate::Result<S>,
        validate: F,
        optimize: O,
    ) -> crate::Result<()>
    where
        S: SeekRead + 'static,
        F: FnOnce(&VectorIndexMetadata) -> crate::Result<()>,
        O: FnOnce(&mut VIndexReader<VindexInput>) -> crate::Result<()>,
    {
        if self.reader.is_some() {
            return validate(self.metadata()?);
        }

        let open_start = self.timing_enabled.then(Instant::now);
        let reader_options = VectorIndexReaderOptions::new(int_parameter(
            &self.options,
            READER_MEMORY_BUDGET_PARAMETER,
            VectorIndexReaderOptions::default().memory_budget_bytes,
        )?);
        let source = VindexInput::new(stream_fn(&self.io_meta.file_path)?);
        let mut reader =
            VIndexReader::open_with_options(source.clone(), reader_options).map_err(|e| {
                crate::Error::DataInvalid {
                    message: format!("Failed to open paimon-vindex-core reader: {}", e),
                    source: Some(Box::new(e)),
                }
            })?;
        let vindex_open = open_start.map_or(Duration::ZERO, |start| start.elapsed());
        let metadata_start = self.timing_enabled.then(Instant::now);
        let metadata = reader.metadata();
        let metadata_elapsed = metadata_start.map_or(Duration::ZERO, |start| start.elapsed());
        validate(&metadata)?;
        use paimon_vindex_core::diskann::DiskAnnRawVectorEncoding;
        let f32_input = match &reader {
            VIndexReader::DiskAnn(index)
                if index.header.raw_vector_encoding == DiskAnnRawVectorEncoding::F32 as u32 =>
            {
                // Cloning is optional: a cursor or a reader that cannot acquire
                // another handle can always share the original immutable source.
                Some(source.try_clone_reader().ok().flatten().unwrap_or(source))
            }
            _ => {
                drop(source);
                None
            }
        };
        let optimize_start = self.timing_enabled.then(Instant::now);
        optimize(&mut reader)?;
        let optimize_elapsed = optimize_start.map_or(Duration::ZERO, |start| start.elapsed());

        self.diskann_f32_input = f32_input;
        self.reader = Some(reader);
        self.metadata = Some(metadata);
        self.load_timing = VindexLoadTiming {
            total: open_start.map_or(Duration::ZERO, |start| start.elapsed()),
            vindex_open,
            metadata: metadata_elapsed,
            optimize: optimize_elapsed,
        };
        Ok(())
    }
}

#[cfg(test)]
fn search_vindex(
    reader: &mut VIndexReader<impl SeekRead>,
    metadata: &VectorIndexMetadata,
    options: &HashMap<String, String>,
    vector_search: &VectorSearch,
) -> crate::Result<Option<HashMap<u64, f32>>> {
    let Some(prepared) = prepare_search(metadata, options, vector_search)? else {
        return Ok(None);
    };
    let (labels, distances) = execute_scalar_search(reader, &vector_search.vector, &prepared)?;
    Ok(collect_results(
        &labels,
        &distances,
        prepared.params.top_k,
        metadata.metric,
    ))
}

#[derive(Clone)]
struct PreparedSearch {
    params: VectorSearchParams,
    filter_bytes: Option<Arc<[u8]>>,
}

impl PreparedSearch {
    fn same_batch_group(&self, other: &Self) -> bool {
        self.params == other.params
            && match (&self.filter_bytes, &other.filter_bytes) {
                (Some(left), Some(right)) => {
                    Arc::ptr_eq(left, right) || left.as_ref() == right.as_ref()
                }
                (None, None) => true,
                _ => false,
            }
    }
}

#[cfg(test)]
fn prepare_search(
    metadata: &VectorIndexMetadata,
    options: &HashMap<String, String>,
    vector_search: &VectorSearch,
) -> crate::Result<Option<PreparedSearch>> {
    prepare_search_with_shared_filter(metadata, options, vector_search, None, false, None)
}

fn prepare_search_with_shared_filter(
    metadata: &VectorIndexMetadata,
    options: &HashMap<String, String>,
    vector_search: &VectorSearch,
    shared_filter_bytes: Option<&Arc<[u8]>>,
    multi_vector: bool,
    nprobe_override: Option<usize>,
) -> crate::Result<Option<PreparedSearch>> {
    // Query options override the defaults of a reusable index reader.
    let mut merged_options;
    let options = if vector_search.options.is_empty() {
        options
    } else {
        merged_options = options.clone();
        merged_options.extend(vector_search.options.clone());
        &merged_options
    };
    let metric_name = match metadata.metric {
        MetricType::L2 => "l2",
        MetricType::Cosine => "cosine",
        MetricType::InnerProduct => "inner_product",
    };
    vector_search.ensure_distance_metric(metric_name)?;
    if vector_search.vector.len() != metadata.dimension {
        return Err(crate::Error::DataInvalid {
            message: format!(
                "Query vector dimension mismatch: index expects {}, but got {}",
                metadata.dimension,
                vector_search.vector.len()
            ),
            source: None,
        });
    }

    let count = usize::try_from(metadata.total_vectors).unwrap_or(0);
    let mut top_k = vector_search.limit.min(count);
    if top_k == 0 {
        return Ok(None);
    }
    let (nprobe, l_search) = (
        options.get(NPROBE_PARAMETER),
        options.get(L_SEARCH_PARAMETER),
    );
    // MultiVector uses the width for the shard's actual algorithm, as Java does.
    let (nprobe, l_search) = match (multi_vector, metadata.index_type) {
        (true, IndexType::DiskAnn) => (None, l_search),
        (true, _) => (nprobe, None),
        (false, _) => (nprobe, l_search),
    };
    let nprobe = nprobe_override
        .map(Ok)
        .or_else(|| nprobe.map(|value| parse_search_width(NPROBE_PARAMETER, value)));
    let mut params = match (nprobe, l_search) {
        (Some(_), Some(_)) => {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Cannot set both '{NPROBE_PARAMETER}' and '{L_SEARCH_PARAMETER}'."
                ),
                source: None,
            });
        }
        (Some(value), None) => VectorSearchParams::new(top_k, value?),
        (None, Some(value)) => {
            let l_search = parse_search_width(L_SEARCH_PARAMETER, value)?;
            if l_search == 0 {
                return Err(crate::Error::DataInvalid {
                    message: format!("'{L_SEARCH_PARAMETER}' must be a positive integer"),
                    source: None,
                });
            }
            VectorSearchParams::with_l_search(top_k, l_search)
        }
        (None, None) => VectorSearchParams::automatic(top_k),
    };

    let filter_bytes = if let Some(include_ids) = vector_search.effective_include_row_ids() {
        if include_ids.is_empty() {
            return Ok(None);
        }
        top_k = top_k.min(include_ids.len() as usize);
        Some(match shared_filter_bytes {
            Some(filter_bytes) => Arc::clone(filter_bytes),
            None => serialize_row_id_filter(include_ids)?,
        })
    } else {
        None
    };
    params.top_k = top_k;

    Ok(Some(PreparedSearch {
        params,
        filter_bytes,
    }))
}

fn serialize_row_id_filter(include_ids: &roaring::RoaringTreemap) -> crate::Result<Arc<[u8]>> {
    let mut bytes = Vec::new();
    include_ids
        .serialize_into(&mut bytes)
        .map_err(|e| crate::Error::DataInvalid {
            message: format!("Failed to serialize vector search row-id filter: {}", e),
            source: Some(Box::new(e)),
        })?;
    Ok(Arc::from(bytes))
}

fn shard_queries(
    vectors: Vec<Vec<f32>>,
    limit: usize,
    filter: Option<roaring::RoaringTreemap>,
    options: HashMap<String, String>,
) -> crate::Result<Vec<VectorSearch>> {
    let filter = filter.map(Arc::new);
    vectors
        .into_iter()
        .map(|vector| {
            let mut query =
                VectorSearch::new(vector, limit, "vector".into())?.with_options(options.clone());
            if let Some(filter) = &filter {
                query.set_shared_include_row_ids(Arc::clone(filter));
            }
            Ok(query)
        })
        .collect()
}

fn shared_batch_include_row_ids(
    vector_searches: &[impl Borrow<VectorSearch>],
) -> Option<&Arc<roaring::RoaringTreemap>> {
    let first = vector_searches
        .first()?
        .borrow()
        .shared_include_row_ids
        .as_ref()?;
    vector_searches
        .iter()
        .skip(1)
        .all(|search| {
            search
                .borrow()
                .shared_include_row_ids
                .as_ref()
                .is_some_and(|include_row_ids| Arc::ptr_eq(first, include_row_ids))
        })
        .then_some(first)
}

fn prepare_batch_searches(
    metadata: &VectorIndexMetadata,
    options: &HashMap<String, String>,
    vector_searches: &[impl Borrow<VectorSearch>],
    multi_vector: bool,
    nprobe_override: Option<usize>,
) -> crate::Result<Vec<Option<PreparedSearch>>> {
    let shared_filter_bytes = shared_batch_include_row_ids(vector_searches)
        .filter(|include_row_ids| !include_row_ids.is_empty())
        .map(|include_row_ids| serialize_row_id_filter(include_row_ids))
        .transpose()?;
    vector_searches
        .iter()
        .map(|search| {
            prepare_search_with_shared_filter(
                metadata,
                options,
                search.borrow(),
                shared_filter_bytes.as_ref(),
                multi_vector,
                nprobe_override,
            )
        })
        .collect()
}

fn execute_scalar_search(
    reader: &mut VIndexReader<impl SeekRead>,
    vector: &[f32],
    prepared: &PreparedSearch,
) -> crate::Result<(Vec<i64>, Vec<f32>)> {
    let params = prepared.params;
    match &prepared.filter_bytes {
        Some(filter) => reader
            .search_with_roaring_filter(vector, params, filter)
            .map_err(|e| crate::Error::DataInvalid {
                message: format!("paimon-vindex-core filtered search failed: {}", e),
                source: Some(Box::new(e)),
            }),
        None => reader
            .search(vector, params)
            .map_err(|e| crate::Error::DataInvalid {
                message: format!("paimon-vindex-core search failed: {}", e),
                source: Some(Box::new(e)),
            }),
    }
}

/// Some native algorithms return Top-K embeddings. Page through unseen row
/// labels so several hits from one document cannot consume its neighbors' slots.
fn search_distinct_rows(
    reader: &mut VIndexReader<impl SeekRead>,
    metadata: &VectorIndexMetadata,
    query: &VectorSearch,
    row_count: u64,
    mut prepared: PreparedSearch,
) -> crate::Result<Option<HashMap<u64, f32>>> {
    super::multi_vector::validate_queries(&[&query.vector], Some(metadata.dimension))?;
    let limit = prepared.params.top_k;
    let vectors = usize::try_from(metadata.total_vectors).unwrap_or(0);
    let mut normalized = Vec::with_capacity(query.vector.len());
    super::multi_vector::normalize_into(&query.vector, &mut normalized);
    let mut scores = HashMap::<u64, f32>::new();
    let include = query.effective_include_row_ids();
    let initial_params = prepared.params;
    let graph_hits = if include.is_none() && metadata.index_type == IndexType::DiskAnn {
        initial_params
            .configured_diskann_l_search()
            .unwrap_or_else(|| limit.saturating_mul(2).max(100))
            .min(vectors)
            .min(i32::MAX as usize)
    } else {
        0
    };
    let mut remaining = None;
    let mut requested = limit;
    loop {
        prepared.params.top_k = requested;
        let expected = remaining
            .as_ref()
            .or(include)
            .map_or(requested, |ids| requested.min(ids.len() as usize));
        let (ids, distances) = execute_scalar_search(reader, &normalized, &prepared)?;
        let previous_count = scores.len();
        let mut hits = 0;
        for (id, distance) in ids.into_iter().zip(distances) {
            if id >= 0 {
                let id = id as u64;
                if id >= row_count {
                    return Err(super::multi_vector::invalid(
                        "MultiVector index label is outside its row range",
                    ));
                }
                let score = 1.0 - distance;
                scores
                    .entry(id)
                    .and_modify(|previous| *previous = previous.max(score))
                    .or_insert(score);
                if let Some(remaining) = &mut remaining {
                    remaining.remove(id);
                }
                hits += 1;
            }
        }

        let used_graph_retry = remaining.is_none() && requested == graph_hits && graph_hits > limit;
        if scores.len() >= limit || (!used_graph_retry && hits < expected) || hits == vectors {
            break;
        }

        let mut added = scores.len() - previous_count;
        if remaining.is_none() {
            // DiskANN treats an exclusion bitmap as a filtered scan. First try
            // taking more embeddings from the configured graph frontier.
            if requested < graph_hits {
                requested = graph_hits;
                prepared.params = VectorSearchParams::with_l_search(graph_hits, graph_hits);
                continue;
            }
            if include.is_none() && row_count >> 16 > vectors as u64 {
                // A filter spanning an exceptionally sparse range can cost
                // more than widening the native search itself.
                let next = requested
                    .saturating_mul(2)
                    .min(vectors)
                    .min(i32::MAX as usize);
                if next == requested {
                    break;
                }
                requested = next;
                continue;
            }
            let mut ids = match include {
                Some(ids) => ids.clone(),
                None => {
                    let mut ids = roaring::RoaringTreemap::new();
                    ids.insert_range(0..row_count);
                    ids
                }
            };
            for &id in scores.keys() {
                ids.remove(id);
            }
            added = scores.len();
            remaining = Some(ids);
            prepared.params = initial_params;
            if include.is_none()
                && metadata.index_type != IndexType::DiskAnn
                && prepared.params.search_width == SearchWidth::Auto
            {
                // Excluded labels are already collected. Their cardinality
                // should not inflate the initial IVF probe count.
                prepared.params = prepared.params.with_max_initial_filter_expansion_factor(1);
            }
        }
        let remaining = remaining.as_ref().expect("remaining rows initialized");
        let missing = (limit - scores.len()).min(remaining.len() as usize);
        if added == 0 || missing == 0 {
            break;
        }
        const MAX_RETRY_HITS: usize = 16_384;
        requested = (missing as u128 * hits.max(added) as u128)
            .div_ceil(added as u128)
            .min(requested.saturating_mul(2) as u128)
            .min(vectors.min(limit.max(MAX_RETRY_HITS)) as u128) as usize;
        prepared.filter_bytes = Some(serialize_row_id_filter(remaining)?);
    }
    let top = crate::vector_search::ScoredRowIds::from_scored_map(scores).top_k(limit);
    Ok((!top.row_ids.is_empty()).then(|| top.row_ids.into_iter().zip(top.scores).collect()))
}

fn group_searches(prepared: Vec<Option<PreparedSearch>>) -> Vec<(PreparedSearch, Vec<usize>)> {
    let mut groups: Vec<(PreparedSearch, Vec<usize>)> = Vec::new();
    for (index, prepared) in prepared.into_iter().enumerate() {
        let Some(prepared) = prepared else {
            continue;
        };
        if let Some((_, indices)) = groups
            .iter_mut()
            .find(|(key, _)| key.same_batch_group(&prepared))
        {
            indices.push(index);
        } else {
            groups.push((prepared, vec![index]));
        }
    }

    groups
}

fn search_batch_vindex<T: SearchHits>(
    reader: &mut VIndexReader<impl SeekRead>,
    metadata: &VectorIndexMetadata,
    options: &HashMap<String, String>,
    vector_searches: &[impl Borrow<VectorSearch>],
    nprobe_override: Option<usize>,
    index_parallelism: usize,
    timing_enabled: bool,
) -> crate::Result<VindexBatchSearchResult<T>> {
    let mut results: Vec<Option<T>> = (0..vector_searches.len()).map(|_| None).collect();
    let mut batch_stats = timing_enabled.then(|| VindexBatchStats {
        memory_budget_bytes: native_batch_memory_reservation(index_parallelism),
        batch_index_parallelism: index_parallelism,
        ..VindexBatchStats::default()
    });

    let prepared =
        prepare_batch_searches(metadata, options, vector_searches, false, nprobe_override)?;
    for (prepared, indices) in group_searches(prepared) {
        let chunk_size = native_batch_chunk_size(metadata, &prepared, index_parallelism);
        if let Some(stats) = &mut batch_stats {
            stats.max_chunk_size = stats.max_chunk_size.max(chunk_size);
            stats.nprobes.insert(
                prepared
                    .params
                    .configured_ivf_nprobe()
                    .map(|width| width.min(metadata.nlist)),
            );
        }
        for indices in indices.chunks(chunk_size) {
            if indices.len() == 1 {
                if let Some(stats) = &mut batch_stats {
                    stats.scalar_chunk_count += 1;
                }
                let index = indices[0];
                let (labels, distances) = execute_scalar_search(
                    reader,
                    &vector_searches[index].borrow().vector,
                    &prepared,
                )?;
                results[index] =
                    collect_results(&labels, &distances, prepared.params.top_k, metadata.metric);
                continue;
            }
            if let Some(stats) = &mut batch_stats {
                stats.native_chunk_queries.push(indices.len());
            }

            let reservation =
                native_batch_chunk_working_set_bytes(metadata, &prepared, indices.len());
            debug_assert!(reservation <= native_batch_memory_reservation(index_parallelism));
            let _memory_permit = acquire_native_batch_memory(reservation);
            let mut queries = Vec::with_capacity(indices.len() * metadata.dimension);
            for &index in indices {
                queries.extend_from_slice(&vector_searches[index].borrow().vector);
            }
            let params = prepared.params;
            let (labels, distances) = match &prepared.filter_bytes {
                Some(filter) => reader
                    .search_batch_with_roaring_filter(&queries, indices.len(), params, filter)
                    .map_err(|e| crate::Error::DataInvalid {
                        message: format!("paimon-vindex-core filtered batch search failed: {}", e),
                        source: Some(Box::new(e)),
                    })?,
                None => reader
                    .search_batch(&queries, indices.len(), params)
                    .map_err(|e| crate::Error::DataInvalid {
                        message: format!("paimon-vindex-core batch search failed: {}", e),
                        source: Some(Box::new(e)),
                    })?,
            };
            let expected = indices.len() * prepared.params.top_k;
            if labels.len() != expected || distances.len() != expected {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "paimon-vindex-core batch search returned labels/distances of length {}/{}, expected {expected}",
                        labels.len(),
                        distances.len()
                    ),
                    source: None,
                });
            }
            for (query_index, &result_index) in indices.iter().enumerate() {
                let start = query_index * prepared.params.top_k;
                let end = start + prepared.params.top_k;
                results[result_index] = collect_results(
                    &labels[start..end],
                    &distances[start..end],
                    prepared.params.top_k,
                    metadata.metric,
                );
            }
        }
    }

    Ok((results, batch_stats))
}

fn native_batch_chunk_size(
    metadata: &VectorIndexMetadata,
    prepared: &PreparedSearch,
    index_parallelism: usize,
) -> usize {
    let per_index_budget = native_batch_memory_reservation(index_parallelism);
    let filter_bytes = native_batch_filter_working_set_bytes(prepared);
    let query_budget = per_index_budget.saturating_sub(filter_bytes);
    query_budget
        .checked_div(native_batch_query_working_set_bytes(metadata, prepared))
        .unwrap_or(0)
        .max(1)
}

fn native_batch_chunk_working_set_bytes(
    metadata: &VectorIndexMetadata,
    prepared: &PreparedSearch,
    query_count: usize,
) -> usize {
    native_batch_filter_working_set_bytes(prepared).saturating_add(
        query_count.saturating_mul(native_batch_query_working_set_bytes(metadata, prepared)),
    )
}

fn native_batch_filter_working_set_bytes(prepared: &PreparedSearch) -> usize {
    prepared
        .filter_bytes
        .as_ref()
        .map_or(0, |filter| filter.len().saturating_mul(2))
}

fn native_batch_query_working_set_bytes(
    metadata: &VectorIndexMetadata,
    prepared: &PreparedSearch,
) -> usize {
    let query_vectors = metadata
        .dimension
        .saturating_mul(std::mem::size_of::<f32>() * 2);
    let centroid_products = metadata.nlist.saturating_mul(std::mem::size_of::<f32>());
    let ivf_nprobe = prepared.params.configured_ivf_nprobe().unwrap_or_else(|| {
        // Automatic IVF search can progressively expand across every list.
        if metadata.index_type == IndexType::DiskAnn {
            0
        } else {
            metadata.nlist
        }
    });
    let probe_results = ivf_nprobe
        .min(metadata.nlist)
        .saturating_mul(std::mem::size_of::<usize>() + std::mem::size_of::<f32>());
    let top_k_results = prepared.params.top_k.saturating_mul(
        std::mem::size_of::<i64>() + std::mem::size_of::<f32>() + std::mem::size_of::<(f32, i64)>(),
    );
    // TODO: Mirrors vindex 0.3's live frontier; use upstream scratch-byte reporting when exposed.
    let diskann_candidates = if metadata.index_type == IndexType::DiskAnn {
        prepared
            .params
            .configured_diskann_l_search()
            .unwrap_or_else(|| prepared.params.top_k.saturating_mul(2).max(100))
            .max(prepared.params.top_k)
            .saturating_mul(std::mem::size_of::<(usize, f32)>() + std::mem::size_of::<(i64, f32)>())
    } else {
        0
    };
    let pq_tables = match (metadata.pq_m, metadata.pq_bits) {
        (Some(m), Some(bits)) => 1usize
            .checked_shl(bits as u32)
            .unwrap_or(usize::MAX)
            .saturating_mul(m)
            .saturating_mul(std::mem::size_of::<f32>()),
        _ => 0,
    };

    query_vectors
        .saturating_add(centroid_products)
        .saturating_add(probe_results)
        .saturating_add(top_k_results)
        .saturating_add(diskann_candidates)
        .saturating_add(pq_tables)
        .saturating_add(256)
        .max(1)
}

fn collect_results<T: SearchHits>(
    labels: &[i64],
    distances: &[f32],
    top_k: usize,
    metric: MetricType,
) -> Option<T> {
    #[derive(PartialEq)]
    struct ScoredRow {
        row_id: u64,
        score: f32,
    }
    impl Eq for ScoredRow {}
    impl PartialOrd for ScoredRow {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }
    impl Ord for ScoredRow {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            other.score.total_cmp(&self.score)
        }
    }

    let mut min_heap: BinaryHeap<ScoredRow> = BinaryHeap::with_capacity(top_k + 1);
    for (&row_id, &distance) in labels.iter().zip(distances.iter()) {
        if row_id < 0 {
            continue;
        }
        let score = convert_distance_to_score(distance, metric);
        let row_id = row_id as u64;
        if min_heap.len() < top_k {
            min_heap.push(ScoredRow { row_id, score });
        } else if let Some(peek) = min_heap.peek() {
            if score > peek.score {
                min_heap.pop();
                min_heap.push(ScoredRow { row_id, score });
            }
        }
    }

    (!min_heap.is_empty()).then(|| {
        T::collect_hits(
            min_heap
                .into_vec()
                .into_iter()
                .map(|entry| (entry.row_id, entry.score)),
        )
    })
}

fn convert_distance_to_score(distance: f32, metric: MetricType) -> f32 {
    match metric {
        MetricType::L2 => 1.0 / (1.0 + distance),
        MetricType::Cosine => 1.0 - distance,
        MetricType::InnerProduct => -distance,
    }
}

fn int_parameter(
    options: &HashMap<String, String>,
    key: &str,
    default_value: usize,
) -> crate::Result<usize> {
    match options.get(key) {
        Some(value) => parse_int_parameter(key, value),
        None => Ok(default_value),
    }
}

// Java's NativeVectorGlobalIndexReader uses Integer.parseInt, including BMP
// decimal digits, with no whitespace/fraction coercion or values beyond i32.
fn parse_search_width(key: &str, value: &str) -> crate::Result<usize> {
    let text = value
        .chars()
        .enumerate()
        .map(|(index, ch)| {
            if index == 0 && matches!(ch, '+' | '-') {
                Some(ch)
            } else {
                crate::common::number::java_decimal_digit(ch).map(|digit| char::from(b'0' + digit))
            }
        })
        .collect::<Option<String>>();
    text.and_then(|text| text.parse::<i32>().ok())
        .and_then(|width| usize::try_from(width).ok())
        .ok_or_else(|| crate::Error::DataInvalid {
            message: format!(
                "Invalid value for '{key}': {value}. Must be a non-negative 32-bit integer."
            ),
            source: None,
        })
}

fn parse_int_parameter(key: &str, value: &str) -> crate::Result<usize> {
    value
        .parse::<usize>()
        .map_err(|_| crate::Error::DataInvalid {
            message: format!(
                "Invalid value for '{}': {}. Must be a non-negative integer.",
                key, value
            ),
            source: None,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_widths_follow_java_integer_text_and_bounds() {
        for key in [NPROBE_PARAMETER, L_SEARCH_PARAMETER] {
            for (text, expected) in [
                ("+12", 12),
                ("１２", 12),
                ("٢", 2),
                ("2147483647", 2147483647),
            ] {
                assert_eq!(parse_search_width(key, text).unwrap(), expected);
            }
            for text in ["2147483648", " 2", "2 ", "2.0", "1_0", "-1", "𝟙", "+", ""] {
                assert!(parse_search_width(key, text).is_err(), "{text}");
            }
        }
        // Reader memory budgets are usize byte counts, not Java search widths.
        assert_eq!(
            parse_int_parameter(READER_MEMORY_BUDGET_PARAMETER, "2147483648").unwrap(),
            2147483648
        );
    }
    use crate::io::FileRead;
    use crate::vindex::range_reader::VindexFileReader;
    use async_trait::async_trait;
    use bytes::Bytes;
    use paimon_vindex_core::diskann::DiskAnnBuildParams;
    use paimon_vindex_core::diskann_io::DiskAnnHeader;
    use paimon_vindex_core::index::{VectorIndexConfig, VectorIndexTrainer, VectorIndexWriter};
    use paimon_vindex_core::io::{PosWriter, SeekReadCapabilities};
    use paimon_vindex_core::ivfflat::IVFFlatIndex;
    use std::cell::Cell;
    use std::io::Cursor;
    use std::ops::Range;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    const TEST_DIMENSION: usize = 16;

    #[derive(Clone)]
    struct CloneableSeekRead {
        capabilities: SeekReadCapabilities,
    }

    impl SeekRead for CloneableSeekRead {
        fn pread(&mut self, _ranges: &mut [ReadRequest<'_>]) -> io::Result<()> {
            Ok(())
        }

        fn try_clone_reader(&self) -> io::Result<Option<Self>> {
            Ok(Some(self.clone()))
        }

        fn read_capabilities(&self) -> SeekReadCapabilities {
            self.capabilities
        }
    }

    struct TrackingIndexRead {
        data: Bytes,
        ranges: Mutex<Vec<Range<u64>>>,
        bytes_read: AtomicUsize,
    }

    impl TrackingIndexRead {
        fn new(data: Bytes) -> Arc<Self> {
            Arc::new(Self {
                data,
                ranges: Mutex::new(Vec::new()),
                bytes_read: AtomicUsize::new(0),
            })
        }

        fn ranges(&self) -> Vec<Range<u64>> {
            self.ranges.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl FileRead for TrackingIndexRead {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.bytes_read
                .fetch_add((range.end - range.start) as usize, Ordering::SeqCst);
            self.ranges.lock().unwrap().push(range.clone());
            Ok(self.data.slice(range.start as usize..range.end as usize))
        }
    }

    fn build_ivf_flat_index() -> Bytes {
        let vector_count = 8192usize;
        let mut vectors = Vec::with_capacity(vector_count * TEST_DIMENSION);
        for row in 0..vector_count {
            let cluster = (row % 16) as f32 * 100.0;
            for dimension in 0..TEST_DIMENSION {
                vectors.push(cluster + dimension as f32 * 0.01 + row as f32 * 0.000001);
            }
        }
        let ids: Vec<i64> = (0..vector_count as i64).collect();
        let options = HashMap::from([
            ("index.type".to_string(), "ivf_flat".to_string()),
            ("dimension".to_string(), TEST_DIMENSION.to_string()),
            ("nlist".to_string(), "16".to_string()),
            ("metric".to_string(), "l2".to_string()),
        ]);
        let config = VectorIndexConfig::from_options(&options).unwrap();
        let training = VectorIndexTrainer::train(config, &vectors, vector_count).unwrap();
        let mut writer = VectorIndexWriter::new(training);
        writer.add_vectors(&ids, &vectors, vector_count).unwrap();
        let mut output = Vec::new();
        writer.write(&mut PosWriter::new(&mut output)).unwrap();
        Bytes::from(output)
    }

    #[test]
    fn distance_range_consumes_multiple_native_chunks_and_honors_nprobe() {
        use crate::vector_search::{VectorDistanceRange, VectorSearchTarget};
        let index = build_ivf_flat_index();
        let meta = GlobalIndexIOMeta::new("range.index".into(), index.len() as u64, vec![]);
        let mut reader = VindexVectorGlobalIndexReader::new(meta, HashMap::new());
        let range = VectorDistanceRange::at_least(0.0).unwrap();
        let all = VectorSearch::with_target(
            query().vector,
            VectorSearchTarget::new(None, Some(range)).unwrap(),
            "embedding".into(),
        )
        .unwrap();
        let mut limited = all.clone();
        limited.limit = 3;
        let narrow = all
            .clone()
            .with_options(HashMap::from([("ivf.nprobe".into(), "1".into())]));
        let searches = [all, limited, narrow];
        let hits = reader
            .visit_batch_vector_search(&searches, |_| Ok(Cursor::new(index)))
            .unwrap();
        let full = hits[0].as_ref().unwrap();
        assert_eq!(full.len(), 8192);
        let best = crate::vector_search::ScoredRowIds::from_scored_map(full.clone()).top_k(3);
        assert_eq!(
            hits[1].as_ref().unwrap(),
            &best.row_ids.into_iter().zip(best.scores).collect()
        );
        let probed = hits[2].as_ref().unwrap().len();
        assert!(probed > 0 && probed < full.len());
    }

    fn build_range_diskann(labels: &[i64], vectors: &[f32], build: DiskAnnBuildParams) -> Vec<u8> {
        let config = VectorIndexConfig::DiskAnn {
            dimension: 8,
            metric: MetricType::L2,
            pq_m: 2,
            pq_bits: 4,
            build: DiskAnnBuildParams {
                max_degree: 8,
                build_search_list_size: 32,
                ..build
            },
            pq_train_max_points_per_centroid: 256,
        };
        let training = VectorIndexTrainer::train(config, vectors, labels.len()).unwrap();
        let mut writer = VectorIndexWriter::new(training);
        writer.add_vectors(labels, vectors, labels.len()).unwrap();
        let mut index = Vec::new();
        writer.write(&mut PosWriter::new(&mut index)).unwrap();
        index
    }

    #[test]
    fn distance_range_diskann_f32_gathers_filtered_vectors_in_both_layouts() {
        use crate::vector_search::VectorDistanceRange;
        use paimon_vindex_core::diskann::{DiskAnnRawVectorEncoding, DiskAnnStorageLayout};

        let labels = (0..65).map(|i| i * 3 + 42).collect::<Vec<i64>>();
        let vectors = (0..labels.len())
            .flat_map(|i| [i as f32, 0., 0., 0., 0., 0., 0., 0.])
            .collect::<Vec<_>>();
        for layout in [
            DiskAnnStorageLayout::Compact,
            DiskAnnStorageLayout::Interleaved,
        ] {
            let bytes = build_range_diskann(
                &labels,
                &vectors,
                DiskAnnBuildParams {
                    raw_vector_encoding: DiskAnnRawVectorEncoding::F32,
                    storage_layout: layout,
                    ..DiskAnnBuildParams::default()
                },
            );
            let meta = GlobalIndexIOMeta::new("f32.index".into(), bytes.len() as u64, vec![]);
            // A small per-index budget forces multiple, non-aligned locator reads.
            let mut reader = VindexVectorGlobalIndexReader::new(meta, HashMap::new())
                .with_batch_index_parallelism(32768);
            let search = |i: usize| {
                let mut query =
                    VectorSearch::new(vectors[i * 8..i * 8 + 8].to_vec(), 2, "embedding".into())
                        .unwrap()
                        .with_include_row_ids(
                            labels.iter().step_by(2).map(|&id| id as u64).collect(),
                        );
                query.distance_range = Some(VectorDistanceRange::closed(1., 9.).unwrap());
                query
            };
            let hits = reader
                .visit_batch_vector_search(&[search(1), search(63)], |_| Ok(Cursor::new(bytes)))
                .unwrap();
            // Reuse the same input with both queries in one batch.
            let batched = reader
                .with_batch_index_parallelism(1)
                .search_loaded_batch(&[search(1), search(63)], None)
                .unwrap();
            assert_eq!(hits, batched, "{layout:?}");
            for (actual, expected) in hits.iter().zip([[0, 2], [62, 64]]) {
                let expected = expected
                    .into_iter()
                    .map(|i| (labels[i] as u64, 0.5))
                    .collect();
                assert_eq!(actual.as_ref(), Some(&expected), "{layout:?}");
            }
        }
    }

    #[test]
    fn distance_range_diskann_is_exhaustive_by_default() {
        let dimension = 8;
        let vectors = (0..64)
            .flat_map(|id| [id as f32, 1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0])
            .collect::<Vec<_>>();
        let labels = (0..64).collect::<Vec<i64>>();
        let index = build_range_diskann(&labels, &vectors, DiskAnnBuildParams::default());
        let meta = GlobalIndexIOMeta::new("graph.index".into(), index.len() as u64, vec![]);
        let mut reader = VindexVectorGlobalIndexReader::new(meta, HashMap::new());
        let mut search =
            VectorSearch::new(vectors[..dimension].to_vec(), 64, "embedding".into()).unwrap();
        search.distance_range =
            Some(crate::vector_search::VectorDistanceRange::closed(100.0, 900.0).unwrap());
        let result = reader
            .visit_vector_search(&search, |_| Ok(Cursor::new(index)))
            .unwrap()
            .unwrap();
        assert_eq!(result.len(), 21);
        assert!((10..=30).all(|id| result.contains_key(&id)));
        search.options.insert("ivf.nprobe".into(), "1".into());
        assert!(reader.search_loaded_batch(&[search], None).is_err());
    }

    fn query_for_cluster(cluster: usize, limit: usize) -> VectorSearch {
        let cluster = cluster as f32 * 100.0;
        VectorSearch::new(
            (0..TEST_DIMENSION)
                .map(|dimension| cluster + dimension as f32 * 0.01)
                .collect(),
            limit,
            "embedding".to_string(),
        )
        .unwrap()
    }

    fn query() -> VectorSearch {
        query_for_cluster(0, 10)
    }

    fn uncached_ivf_flat_options() -> HashMap<String, String> {
        // Disable partition caching so read counts measure reuse within a batch.
        HashMap::from([
            (NPROBE_PARAMETER.to_string(), "1".to_string()),
            (READER_MEMORY_BUDGET_PARAMETER.to_string(), "0".to_string()),
        ])
    }

    async fn tracked_batch_search(
        index: Bytes,
        query_count: usize,
    ) -> (Vec<Option<HashMap<u64, f32>>>, usize) {
        tracked_batch_search_with_options(index, query_count, uncached_ivf_flat_options(), 1).await
    }

    async fn tracked_batch_search_with_options(
        index: Bytes,
        query_count: usize,
        options: HashMap<String, String>,
        index_parallelism: usize,
    ) -> (Vec<Option<HashMap<u64, f32>>>, usize) {
        let tracking = TrackingIndexRead::new(index.clone());
        let source: Arc<dyn FileRead> = tracking.clone();
        let runtime = tokio::runtime::Handle::current();
        let results = tokio::task::spawn_blocking(move || {
            let source = VindexFileReader::new(
                source,
                runtime,
                index.len() as u64,
                "batch.index".to_string(),
            );
            let io_meta =
                GlobalIndexIOMeta::new("batch.index".to_string(), index.len() as u64, Vec::new());
            let searches = vec![query(); query_count];
            let mut reader = VindexVectorGlobalIndexReader::new(io_meta, options)
                .with_batch_index_parallelism(index_parallelism);
            reader
                .visit_batch_vector_search(&searches, |_| Ok(source))
                .unwrap()
        })
        .await
        .unwrap();
        (results, tracking.bytes_read.load(Ordering::SeqCst))
    }

    #[test]
    fn test_convert_distance_to_score() {
        assert_eq!(convert_distance_to_score(0.0, MetricType::L2), 1.0);
        assert_eq!(convert_distance_to_score(1.0, MetricType::L2), 0.5);
        assert_eq!(convert_distance_to_score(0.0, MetricType::Cosine), 1.0);
        assert_eq!(convert_distance_to_score(1.0, MetricType::Cosine), 0.0);
        assert_eq!(
            convert_distance_to_score(-0.75, MetricType::InnerProduct),
            0.75
        );
    }

    #[test]
    fn test_collect_results_converts_inner_product_distance_to_similarity() {
        let labels = vec![9, 5, 1];
        let distances = vec![-0.9, -0.5, -0.1];

        let result: HashMap<u64, f32> =
            collect_results(&labels, &distances, 2, MetricType::InnerProduct).unwrap();

        assert_eq!(result.len(), 2);
        assert!(result.contains_key(&9), "0.9 similarity should be retained");
        assert!(result.contains_key(&5), "0.5 similarity should be retained");
        assert!(!result.contains_key(&1), "0.1 similarity should be trimmed");
        assert_eq!(result.get(&9), Some(&0.9));
        assert_eq!(result.get(&5), Some(&0.5));
    }

    #[test]
    fn test_collect_results_skips_negative_labels() {
        let labels = vec![0, -1, 2, 3];
        let distances = vec![0.5, 0.0, 0.1, 0.9];
        let result: HashMap<u64, f32> =
            collect_results(&labels, &distances, 2, MetricType::L2).unwrap();
        assert_eq!(result.len(), 2);
        assert!(result.contains_key(&2));
        assert!(result.contains_key(&0));
        assert!(!result.contains_key(&3));
    }

    #[test]
    fn reusable_reader_query_options_override_defaults_without_leaking() {
        let metadata = VectorIndexMetadata {
            index_type: IndexType::IvfFlat,
            dimension: TEST_DIMENSION,
            nlist: 16,
            metric: MetricType::L2,
            total_vectors: 8192,
            pq_m: None,
            pq_bits: None,
            rq_bits: None,
            diskann: None,
        };
        let defaults = HashMap::from([(NPROBE_PARAMETER.into(), "1".into())]);
        let explicit = query().with_options(HashMap::from([(NPROBE_PARAMETER.into(), "7".into())]));
        let prepared =
            prepare_batch_searches(&metadata, &defaults, &[explicit, query()], false, None)
                .unwrap();
        assert_eq!(prepared[0].as_ref().unwrap().params.width, 7);
        assert_eq!(prepared[1].as_ref().unwrap().params.width, 1);
        let conflicting =
            query().with_options(HashMap::from([(L_SEARCH_PARAMETER.into(), "32".into())]));
        assert!(prepare_search(&metadata, &defaults, &conflicting)
            .err()
            .expect("conflicting query widths must be rejected")
            .to_string()
            .contains("Cannot set both"));
    }

    #[test]
    fn native_batch_chunk_size_tracks_working_set_inputs() {
        let base_metadata = VectorIndexMetadata {
            index_type: paimon_vindex_core::index::IndexType::IvfFlat,
            dimension: 128,
            nlist: 256,
            metric: MetricType::L2,
            total_vectors: 8192,
            pq_m: None,
            pq_bits: None,
            rq_bits: None,
            diskann: None,
        };
        let base_prepared = PreparedSearch {
            params: VectorSearchParams::new(10, 16),
            filter_bytes: None,
        };
        let index_parallelism = 32;
        let base = native_batch_chunk_size(&base_metadata, &base_prepared, index_parallelism);

        let mut larger_index = base_metadata.clone();
        larger_index.dimension *= 2;
        larger_index.nlist *= 2;
        assert!(native_batch_chunk_size(&larger_index, &base_prepared, index_parallelism) < base);

        let mut larger_top_k = base_prepared.clone();
        larger_top_k.params.top_k *= 4;
        assert!(native_batch_chunk_size(&base_metadata, &larger_top_k, index_parallelism) < base);

        let mut pq_metadata = base_metadata.clone();
        pq_metadata.pq_m = Some(64);
        pq_metadata.pq_bits = Some(8);
        assert!(native_batch_chunk_size(&pq_metadata, &base_prepared, index_parallelism) < base);

        let per_index_working_set = base.saturating_mul(native_batch_query_working_set_bytes(
            &base_metadata,
            &base_prepared,
        ));
        assert!(
            per_index_working_set.saturating_mul(index_parallelism)
                <= NATIVE_BATCH_PROCESS_WORKING_SET_BYTES
        );
        for parallelism in [1, 2, 3, 32, 64] {
            assert!(
                native_batch_memory_reservation(parallelism).saturating_mul(parallelism)
                    <= NATIVE_BATCH_PROCESS_WORKING_SET_BYTES
            );
        }
    }

    #[test]
    fn automatic_ivf_batch_reserves_progressive_probe_memory() {
        let metadata = VectorIndexMetadata {
            index_type: IndexType::IvfFlat,
            dimension: 128,
            nlist: 256,
            metric: MetricType::L2,
            total_vectors: 8192,
            pq_m: None,
            pq_bits: None,
            rq_bits: None,
            diskann: None,
        };
        let automatic = PreparedSearch {
            params: VectorSearchParams::automatic(10),
            filter_bytes: None,
        };
        let widest_explicit = PreparedSearch {
            params: VectorSearchParams::new(10, metadata.nlist),
            filter_bytes: None,
        };

        assert_eq!(
            native_batch_query_working_set_bytes(&metadata, &automatic),
            native_batch_query_working_set_bytes(&metadata, &widest_explicit),
        );
    }

    #[test]
    fn native_batch_chunk_reservation_tracks_actual_chunk() {
        let metadata = VectorIndexMetadata {
            index_type: paimon_vindex_core::index::IndexType::IvfFlat,
            dimension: 128,
            nlist: 256,
            metric: MetricType::L2,
            total_vectors: 8192,
            pq_m: None,
            pq_bits: None,
            rq_bits: None,
            diskann: None,
        };
        let prepared = PreparedSearch {
            params: VectorSearchParams::new(10, 16),
            filter_bytes: Some(Arc::from(vec![0; 128])),
        };
        let chunk_size = native_batch_chunk_size(&metadata, &prepared, 1);
        let full_chunk = native_batch_chunk_working_set_bytes(&metadata, &prepared, chunk_size);
        let final_chunk = native_batch_chunk_working_set_bytes(&metadata, &prepared, 2);

        assert!(chunk_size > 2);
        assert!(full_chunk <= native_batch_memory_reservation(1));
        assert!(final_chunk < full_chunk);
    }

    #[test]
    fn scored_hits_preserve_duplicate_labels_and_ignore_empty_queries() {
        let labels = [3, 1, -1, 3];
        let distances = [0.1, 0.2, 0.3, 0.4];
        let scores: ScoredRowIds = collect_results(&labels, &distances, 4, MetricType::L2).unwrap();
        let map: HashMap<u64, f32> =
            collect_results(&labels, &distances, 4, MetricType::L2).unwrap();
        assert_eq!(scores.len(), 2);
        assert_eq!(
            scores
                .row_ids
                .into_iter()
                .zip(scores.scores)
                .collect::<HashMap<_, _>>(),
            map
        );
        assert!(collect_results::<ScoredRowIds>(&[-1], &[1.0], 1, MetricType::L2).is_none());
    }

    #[test]
    fn batch_preparation_serializes_shared_filter_once() {
        let metadata = VectorIndexMetadata {
            index_type: paimon_vindex_core::index::IndexType::IvfFlat,
            dimension: TEST_DIMENSION,
            nlist: 16,
            metric: MetricType::L2,
            total_vectors: 1_000_000,
            pq_m: None,
            pq_bits: None,
            rq_bits: None,
            diskann: None,
        };
        let searches = shard_queries(
            vec![query().vector; 128],
            10,
            Some((0..100_000).collect()),
            HashMap::new(),
        )
        .unwrap();
        assert!(shared_batch_include_row_ids(&searches).is_some());

        let prepared =
            prepare_batch_searches(&metadata, &HashMap::new(), &searches, false, None).unwrap();
        let first = prepared[0]
            .as_ref()
            .and_then(|search| search.filter_bytes.as_ref())
            .expect("shared filter should be serialized");
        assert!(prepared.iter().all(|search| {
            search
                .as_ref()
                .and_then(|search| search.filter_bytes.as_ref())
                .is_some_and(|filter| Arc::ptr_eq(first, filter))
        }));
    }

    #[test]
    fn native_batch_memory_pool_admits_only_available_bytes() {
        let pool = NativeBatchMemoryPool::new(64);
        let large = pool.acquire(48);

        std::thread::scope(|scope| {
            let pool = &pool;
            let (fits_tx, fits_rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let _permit = pool.acquire(16);
                fits_tx.send(()).unwrap();
            });
            fits_rx
                .recv_timeout(std::time::Duration::from_secs(1))
                .expect("reservation fitting the available bytes should not wait");

            let (blocked_tx, blocked_rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let _permit = pool.acquire(17);
                blocked_tx.send(()).unwrap();
            });
            assert!(
                blocked_rx
                    .recv_timeout(std::time::Duration::from_millis(50))
                    .is_err(),
                "reservation exceeding the available bytes should wait"
            );

            drop(large);
            blocked_rx
                .recv_timeout(std::time::Duration::from_secs(1))
                .expect("waiting reservation should proceed after bytes are released");
        });
    }

    #[test]
    fn native_batch_memory_pool_oversized_request_occupies_pool() {
        let pool = NativeBatchMemoryPool::new(64);

        std::thread::scope(|scope| {
            let pool = &pool;
            let (acquired_tx, acquired_rx) = std::sync::mpsc::channel();
            scope.spawn(move || {
                let permit = pool.acquire(65);
                let _ = acquired_tx.send(permit.bytes);
            });
            let acquired = acquired_rx.recv_timeout(std::time::Duration::from_secs(1));
            if acquired.is_err() {
                // Unblock the old behavior so a regression fails instead of hanging the test.
                *pool.available_bytes.lock().unwrap() = 65;
                pool.memory_available.notify_all();
            }
            assert_eq!(acquired.unwrap(), 64);
        });
    }

    #[test]
    fn test_int_parameter() {
        const FALLBACK: usize = 7;

        let mut options = HashMap::new();
        options.insert(NPROBE_PARAMETER.to_string(), "32".to_string());

        assert_eq!(
            int_parameter(&options, NPROBE_PARAMETER, FALLBACK).unwrap(),
            32
        );
        options.insert(NPROBE_PARAMETER.to_string(), "abc".to_string());
        assert!(int_parameter(&options, NPROBE_PARAMETER, FALLBACK).is_err());
        options.remove(NPROBE_PARAMETER);
        assert_eq!(
            int_parameter(&options, NPROBE_PARAMETER, FALLBACK).unwrap(),
            FALLBACK
        );
    }

    #[test]
    fn prepare_diskann_search_uses_automatic_or_explicit_l_search() {
        let metadata = VectorIndexMetadata {
            index_type: paimon_vindex_core::index::IndexType::DiskAnn,
            dimension: TEST_DIMENSION,
            nlist: 1,
            metric: MetricType::L2,
            total_vectors: 100,
            pq_m: Some(2),
            pq_bits: Some(8),
            rq_bits: None,
            diskann: None,
        };

        let automatic = prepare_search(&metadata, &HashMap::new(), &query())
            .unwrap()
            .unwrap();
        let automatic_chunk_size = native_batch_chunk_size(&metadata, &automatic, 1);
        assert!(automatic_chunk_size > 1);
        let wide_search = PreparedSearch {
            params: VectorSearchParams::with_l_search(10, 4096),
            filter_bytes: None,
        };
        assert!(native_batch_chunk_size(&metadata, &wide_search, 1) < automatic_chunk_size);
        let automatic_params = automatic.params;
        assert_eq!(
            automatic_params.search_width,
            paimon_vindex_core::index::SearchWidth::Auto
        );

        let explicit = prepare_search(
            &metadata,
            &HashMap::from([("diskann.l_search".to_string(), "64".to_string())]),
            &query(),
        )
        .unwrap()
        .unwrap();
        assert_ne!(automatic.params, explicit.params);
        let explicit_params = explicit.params;
        assert_eq!(
            explicit_params.search_width,
            paimon_vindex_core::index::SearchWidth::DiskAnnLSearch
        );
        assert_eq!(explicit_params.width, 64);

        let zero_l_search = prepare_search(
            &metadata,
            &HashMap::from([("diskann.l_search".to_string(), "0".to_string())]),
            &query(),
        )
        .err()
        .unwrap();
        assert!(zero_l_search.to_string().contains("positive integer"));

        let mixed_options = HashMap::from([
            ("ivf.nprobe".to_string(), "4".to_string()),
            ("diskann.l_search".to_string(), "64".to_string()),
        ]);
        assert!(prepare_search(&metadata, &mixed_options, &query()).is_err());
        let diskann =
            prepare_batch_searches(&metadata, &mixed_options, &[query()], true, None).unwrap();
        assert_eq!(
            diskann[0]
                .as_ref()
                .unwrap()
                .params
                .configured_diskann_l_search(),
            Some(64)
        );

        let mut ivf_metadata = metadata;
        ivf_metadata.index_type = IndexType::IvfFlat;
        assert!(prepare_search(&ivf_metadata, &mixed_options, &query()).is_err());
        let ivf =
            prepare_batch_searches(&ivf_metadata, &mixed_options, &[query()], true, None).unwrap();
        assert_eq!(
            ivf[0].as_ref().unwrap().params.configured_ivf_nprobe(),
            Some(4)
        );
    }

    #[test]
    fn prepare_ivf_search_uses_automatic_or_explicit_nprobe() {
        let metadata = VectorIndexMetadata {
            index_type: IndexType::IvfFlat,
            dimension: TEST_DIMENSION,
            nlist: 128,
            metric: MetricType::L2,
            total_vectors: 10_000,
            pq_m: None,
            pq_bits: None,
            rq_bits: None,
            diskann: None,
        };

        let automatic = prepare_search(&metadata, &HashMap::new(), &query())
            .unwrap()
            .unwrap();
        assert_eq!(
            automatic.params.search_width,
            paimon_vindex_core::index::SearchWidth::Auto
        );

        let explicit = prepare_search(
            &metadata,
            &HashMap::from([("ivf.nprobe".to_string(), "32".to_string())]),
            &query(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            explicit.params.search_width,
            paimon_vindex_core::index::SearchWidth::IvfNProbe
        );
        assert_eq!(explicit.params.width, 32);
    }

    #[test]
    fn multi_vector_diskann_keeps_duplicate_label_retry_on_the_graph() {
        let dimension = 8;
        let mut vectors = Vec::new();
        let mut labels = Vec::new();
        for id in 0..32 {
            let angle = std::f32::consts::PI * id as f32 / 32.0;
            let mut vector = [0.0; 8];
            (vector[1], vector[0]) = angle.sin_cos();
            for _ in 0..if id == 0 { 8 } else { 1 } {
                vectors.extend_from_slice(&vector);
                labels.push(id);
            }
        }
        let config = VectorIndexConfig::DiskAnn {
            dimension,
            metric: MetricType::Cosine,
            pq_m: 2,
            pq_bits: 4,
            build: DiskAnnBuildParams {
                max_degree: 8,
                build_search_list_size: 32,
                ..DiskAnnBuildParams::default()
            },
            pq_train_max_points_per_centroid: 256,
        };
        let training = VectorIndexTrainer::train(config, &vectors, labels.len()).unwrap();
        let mut writer = VectorIndexWriter::new(training);
        writer.add_vectors(&labels, &vectors, labels.len()).unwrap();
        let mut index = Vec::new();
        writer.write(&mut PosWriter::new(&mut index)).unwrap();
        let query =
            VectorSearch::new(vectors[..dimension].to_vec(), 2, "embedding".into()).unwrap();

        let mut reader = VIndexReader::open(Cursor::new(index)).unwrap();
        let metadata = reader.metadata();
        let params = VectorSearchParams::with_l_search(query.limit, 64);
        assert_eq!(reader.search(&query.vector, params).unwrap().0, [0, 0]);

        let prepared = PreparedSearch {
            params,
            filter_bytes: None,
        };
        let hits = search_distinct_rows(&mut reader, &metadata, &query, 32, prepared)
            .unwrap()
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert!(hits.contains_key(&0));
        assert_eq!(
            reader
                .diskann_search_stats()
                .unwrap()
                .filtered_exhaustive_queries,
            0
        );
    }

    #[test]
    fn multi_vector_ivf_continuation_does_not_inflate_automatic_probes() {
        struct CountedInput<'a>(Cursor<Vec<u8>>, &'a AtomicUsize);

        impl SeekRead for CountedInput<'_> {
            fn pread(&mut self, ranges: &mut [ReadRequest<'_>]) -> io::Result<()> {
                self.1.fetch_add(
                    ranges.iter().map(|range| range.buf.len()).sum(),
                    Ordering::Relaxed,
                );
                self.0.pread(ranges)
            }
        }

        let rows = 64;
        let embeddings_per_row = 8;
        let centroids = (0..rows)
            .flat_map(|row| {
                let (sin, cos) = (std::f32::consts::TAU * row as f32 / rows as f32).sin_cos();
                [cos, sin]
            })
            .collect::<Vec<_>>();
        let mut vectors = Vec::new();
        let mut labels = Vec::new();
        for (row, centroid) in centroids.as_chunks::<2>().0.iter().enumerate() {
            for _ in 0..embeddings_per_row {
                vectors.extend_from_slice(centroid);
                labels.push(row as i64);
            }
        }
        let mut writer = IVFFlatIndex::new(2, rows, MetricType::Cosine);
        writer.set_quantizer_centroids(centroids);
        let mut writer = VectorIndexWriter::IvfFlat(writer);
        writer.add_vectors(&labels, &vectors, labels.len()).unwrap();
        let mut index = Vec::new();
        writer.write(&mut PosWriter::new(&mut index)).unwrap();
        let bytes_read = AtomicUsize::new(0);
        let mut reader = VIndexReader::open(CountedInput(Cursor::new(index), &bytes_read)).unwrap();
        let metadata = reader.metadata();
        let query = VectorSearch::new(vec![1.0, 0.0], 2, "embedding".into()).unwrap();
        let prepared = prepare_search(&metadata, &HashMap::new(), &query)
            .unwrap()
            .unwrap();
        assert_eq!(
            reader.search(&query.vector, prepared.params).unwrap().0,
            [0, 0]
        );
        bytes_read.store(0, Ordering::Relaxed);
        let params = prepared.params;
        let hits = search_distinct_rows(&mut reader, &metadata, &query, rows as u64, prepared)
            .unwrap()
            .unwrap();
        assert_eq!(hits.len(), 2);
        assert!(hits.contains_key(&0));
        let capped_bytes = bytes_read.swap(0, Ordering::Relaxed);
        let filter = serialize_row_id_filter(&(1..rows as u64).collect()).unwrap();
        reader
            .search_with_roaring_filter(&query.vector, params, &filter)
            .unwrap();
        let uncapped_bytes = bytes_read.load(Ordering::Relaxed);
        assert!(
            capped_bytes < uncapped_bytes,
            "read {capped_bytes} vs {uncapped_bytes} bytes"
        );
    }

    #[test]
    fn diskann_reader_enforces_configured_memory_budget_during_optimization() {
        let header = DiskAnnHeader::for_layout(
            8,
            2,
            0,
            2,
            DiskAnnBuildParams {
                max_degree: 1,
                build_search_list_size: 2,
                ..DiskAnnBuildParams::default()
            },
        )
        .unwrap();
        let bytes = header.encode().to_vec();
        let io_meta =
            GlobalIndexIOMeta::new("budget.index".to_string(), bytes.len() as u64, Vec::new());
        let options = HashMap::from([(
            "vindex.reader.memory-budget-bytes".to_string(),
            "1".to_string(),
        )]);
        let mut reader = VindexVectorGlobalIndexReader::new(io_meta, options);

        let error = reader
            .load(|_| Ok(Cursor::new(bytes)))
            .expect_err("resident state above the configured budget must fail");
        let message = error.to_string();
        assert!(message.contains("resident"), "{message}");
        assert!(message.contains("budget"), "{message}");
    }

    #[test]
    fn erased_input_forwards_clone_and_capabilities() {
        let capabilities = SeekReadCapabilities {
            estimated_random_read_latency_nanos: 123,
            preferred_window_bytes: 64 * 1024,
            max_ranges_per_pread: 7,
        };
        let input = VindexInput::new(CloneableSeekRead { capabilities });

        assert_eq!(input.read_capabilities(), capabilities);
        let cloned = input.try_clone_reader().unwrap().unwrap();
        assert_eq!(cloned.read_capabilities(), capabilities);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn scalar_search_range_reads_instead_of_loading_the_whole_index() {
        let index = build_ivf_flat_index();
        let tracking = TrackingIndexRead::new(index.clone());
        let source: Arc<dyn FileRead> = tracking.clone();
        let index_size = index.len();
        let runtime = tokio::runtime::Handle::current();

        let result = tokio::task::spawn_blocking(move || {
            let source = VindexFileReader::new(
                source,
                runtime,
                index_size as u64,
                "scalar.index".to_string(),
            );
            let io_meta =
                GlobalIndexIOMeta::new("scalar.index".to_string(), index_size as u64, Vec::new());
            let options = HashMap::from([(NPROBE_PARAMETER.to_string(), "1".to_string())]);
            let mut reader = VindexVectorGlobalIndexReader::new(io_meta, options);
            reader.visit_vector_search(&query(), |_| Ok(source))
        })
        .await
        .unwrap()
        .unwrap();

        assert!(result.is_some());
        let bytes_read = tracking.bytes_read.load(Ordering::SeqCst);
        assert!(
            bytes_read < index_size / 2,
            "nprobe=1 should read substantially less than the full index: read={bytes_read}, file={index_size}"
        );
        assert!(
            tracking
                .ranges()
                .iter()
                .all(|range| range.start != 0 || range.end != index_size as u64),
            "range search unexpectedly read the entire index"
        );
    }

    #[test]
    fn map_and_scored_shard_search_share_filter_and_query_order() {
        let index = build_ivf_flat_index();
        let meta =
            GlobalIndexIOMeta::new("batch.index".to_string(), index.len() as u64, Vec::new());
        let mut reader = VindexVectorGlobalIndexReader::new(meta, HashMap::new());
        reader.load(|_| Ok(Cursor::new(index))).unwrap();
        let vectors = vec![
            query_for_cluster(0, 10).vector,
            query_for_cluster(5, 10).vector,
        ];
        for filter in [
            None,
            Some(roaring::RoaringTreemap::new()),
            Some([0, 16, 32].into_iter().collect()),
        ] {
            let options = HashMap::from([(NPROBE_PARAMETER.to_string(), "1".to_string())]);
            let maps = reader
                .search_maps(vectors.clone(), 10, filter.clone(), options.clone())
                .unwrap();
            let scored = reader
                .search_scored(vectors.clone(), 10, filter.clone(), options)
                .unwrap();
            assert_eq!(maps.len(), vectors.len());
            assert_eq!(
                maps,
                scored
                    .into_iter()
                    .map(|hits| {
                        hits.map(|hits| hits.row_ids.into_iter().zip(hits.scores).collect())
                    })
                    .collect::<Vec<_>>()
            );
            if filter.as_ref().is_some_and(|f| f.is_empty()) {
                assert!(maps.iter().all(Option::is_none));
            } else {
                assert!(maps[0].is_some());
            }
        }
    }

    #[test]
    fn mixed_batch_matches_scalar_searches_and_preserves_order() {
        let index = build_ivf_flat_index();
        let options = HashMap::from([(NPROBE_PARAMETER.to_string(), "1".to_string())]);
        let mut include_row_ids = roaring::RoaringTreemap::new();
        include_row_ids.insert(0);
        include_row_ids.insert(16);
        include_row_ids.insert(32);
        let searches = vec![
            query_for_cluster(0, 4),
            query_for_cluster(5, 1),
            query_for_cluster(15, 4),
            query_for_cluster(0, 10).with_include_row_ids(include_row_ids),
        ];

        let scalar_meta =
            GlobalIndexIOMeta::new("scalar.index".to_string(), index.len() as u64, Vec::new());
        let mut scalar_reader = VindexVectorGlobalIndexReader::new(scalar_meta, options.clone());
        scalar_reader
            .load(|_| Ok(Cursor::new(index.clone())))
            .unwrap();
        let expected: Vec<_> = searches
            .iter()
            .map(|search| scalar_reader.search(search).unwrap())
            .collect();

        let batch_meta =
            GlobalIndexIOMeta::new("batch.index".to_string(), index.len() as u64, Vec::new());
        let mut batch_reader = VindexVectorGlobalIndexReader::new(batch_meta, options);
        let actual = batch_reader
            .visit_batch_vector_search(&searches, |_| Ok(Cursor::new(index)))
            .unwrap();

        assert_eq!(actual, expected);
        assert_ne!(
            actual[0], actual[2],
            "interleaved batch groups lost query order"
        );
        assert_eq!(actual[1].as_ref().map(HashMap::len), Some(1));
        assert_eq!(actual[3].as_ref().map(HashMap::len), Some(3));
    }

    #[test]
    fn metadata_validation_runs_before_optimization() {
        let index = build_ivf_flat_index();
        let io_meta = GlobalIndexIOMeta::new(
            "validated.index".to_string(),
            index.len() as u64,
            Vec::new(),
        );
        let mut reader = VindexVectorGlobalIndexReader::new(io_meta, HashMap::new());
        let optimized = Cell::new(false);

        let error = reader
            .ensure_loaded_with_optimizer(
                |_| Ok(Cursor::new(index)),
                |metadata| {
                    assert_eq!(metadata.dimension, TEST_DIMENSION);
                    Err(crate::Error::DataInvalid {
                        message: "rejected test metric".to_string(),
                        source: None,
                    })
                },
                |_| {
                    optimized.set(true);
                    Ok(())
                },
            )
            .unwrap_err();

        assert!(error.to_string().contains("rejected test metric"));
        assert!(!optimized.get());
        assert!(reader.metadata().is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn batch_search_reuses_probed_lists_and_avoids_full_file_read() {
        let index = build_ivf_flat_index();
        let batch_index = index.clone();
        let options = uncached_ivf_flat_options();
        let search = query();

        let scalar_tracking = TrackingIndexRead::new(index.clone());
        let scalar_source: Arc<dyn FileRead> = scalar_tracking.clone();
        let scalar_options = options.clone();
        let scalar_search = search.clone();
        let scalar_runtime = tokio::runtime::Handle::current();
        let scalar_results = tokio::task::spawn_blocking(move || {
            let source = VindexFileReader::new(
                scalar_source,
                scalar_runtime,
                index.len() as u64,
                "scalar.index".to_string(),
            );
            let io_meta =
                GlobalIndexIOMeta::new("scalar.index".to_string(), index.len() as u64, Vec::new());
            let mut reader = VindexVectorGlobalIndexReader::new(io_meta, scalar_options);
            reader.load(|_| Ok(source)).unwrap();
            vec![
                reader.search(&scalar_search).unwrap(),
                reader.search(&scalar_search).unwrap(),
            ]
        })
        .await
        .unwrap();

        let batch_tracking = TrackingIndexRead::new(batch_index.clone());
        let batch_source: Arc<dyn FileRead> = batch_tracking.clone();
        let batch_options = options;
        let batch_search = search.clone();
        let batch_runtime = tokio::runtime::Handle::current();
        let batch_results = tokio::task::spawn_blocking(move || {
            let source = VindexFileReader::new(
                batch_source,
                batch_runtime,
                batch_index.len() as u64,
                "batch.index".to_string(),
            );
            let io_meta = GlobalIndexIOMeta::new(
                "batch.index".to_string(),
                batch_index.len() as u64,
                Vec::new(),
            );
            let mut reader = VindexVectorGlobalIndexReader::new(io_meta, batch_options);
            reader
                .visit_batch_vector_search(&[batch_search.clone(), batch_search], |_| Ok(source))
                .unwrap()
        })
        .await
        .unwrap();

        assert_eq!(batch_results, scalar_results);
        let scalar_bytes = scalar_tracking.bytes_read.load(Ordering::SeqCst);
        let batch_bytes = batch_tracking.bytes_read.load(Ordering::SeqCst);
        assert!(
            batch_bytes < scalar_bytes,
            "batch should read a shared probed list once: batch={batch_bytes}, scalar={scalar_bytes}"
        );
        assert!(
            batch_bytes < batch_tracking.data.len() / 2,
            "nprobe=1 should read substantially less than the full index: read={batch_bytes}, file={} ",
            batch_tracking.data.len()
        );
        assert!(batch_tracking
            .ranges()
            .iter()
            .all(|range| { range.start != 0 || range.end != batch_tracking.data.len() as u64 }));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn filtered_batch_matches_scalar_searches_and_reuses_probed_lists() {
        let index = build_ivf_flat_index();
        let batch_index = index.clone();
        let options = uncached_ivf_flat_options();
        let mut include_row_ids = roaring::RoaringTreemap::new();
        for row_id in (0..256).step_by(16) {
            include_row_ids.insert(row_id);
        }
        let searches = vec![
            query().with_include_row_ids(include_row_ids.clone()),
            query().with_include_row_ids(include_row_ids),
        ];

        let scalar_tracking = TrackingIndexRead::new(index.clone());
        let scalar_source: Arc<dyn FileRead> = scalar_tracking.clone();
        let scalar_options = options.clone();
        let scalar_searches = searches.clone();
        let scalar_runtime = tokio::runtime::Handle::current();
        let scalar_results = tokio::task::spawn_blocking(move || {
            let source = VindexFileReader::new(
                scalar_source,
                scalar_runtime,
                index.len() as u64,
                "scalar-filtered.index".to_string(),
            );
            let io_meta = GlobalIndexIOMeta::new(
                "scalar-filtered.index".to_string(),
                index.len() as u64,
                Vec::new(),
            );
            let mut reader = VindexVectorGlobalIndexReader::new(io_meta, scalar_options);
            reader.load(|_| Ok(source)).unwrap();
            scalar_searches
                .iter()
                .map(|search| reader.search(search).unwrap())
                .collect::<Vec<_>>()
        })
        .await
        .unwrap();

        let batch_tracking = TrackingIndexRead::new(batch_index.clone());
        let batch_source: Arc<dyn FileRead> = batch_tracking.clone();
        let batch_runtime = tokio::runtime::Handle::current();
        let batch_results = tokio::task::spawn_blocking(move || {
            let source = VindexFileReader::new(
                batch_source,
                batch_runtime,
                batch_index.len() as u64,
                "batch-filtered.index".to_string(),
            );
            let io_meta = GlobalIndexIOMeta::new(
                "batch-filtered.index".to_string(),
                batch_index.len() as u64,
                Vec::new(),
            );
            let mut reader = VindexVectorGlobalIndexReader::new(io_meta, options);
            reader
                .visit_batch_vector_search(&searches, |_| Ok(source))
                .unwrap()
        })
        .await
        .unwrap();

        assert_eq!(batch_results, scalar_results);
        let scalar_bytes = scalar_tracking.bytes_read.load(Ordering::SeqCst);
        let batch_bytes = batch_tracking.bytes_read.load(Ordering::SeqCst);
        assert!(
            batch_bytes < scalar_bytes,
            "filtered batch should read a shared probed list once: batch={batch_bytes}, scalar={scalar_bytes}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn large_homogeneous_batch_reuses_lists_across_previous_boundary() {
        let previous_batch_boundary = 16;
        let index = build_ivf_flat_index();
        let (within_limit_results, within_limit_bytes) =
            tracked_batch_search(index.clone(), previous_batch_boundary).await;
        let (over_limit_results, over_limit_bytes) =
            tracked_batch_search(index, previous_batch_boundary + 1).await;

        assert_eq!(within_limit_results.len(), previous_batch_boundary);
        assert_eq!(over_limit_results.len(), previous_batch_boundary + 1);
        assert!(within_limit_results
            .iter()
            .all(|result| result == &within_limit_results[0]));
        assert!(over_limit_results
            .iter()
            .all(|result| result == &over_limit_results[0]));
        assert_eq!(over_limit_results[0], within_limit_results[0]);
        assert_eq!(
            over_limit_bytes, within_limit_bytes,
            "compatible queries should reuse the same probed list across the former 16-query boundary"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn homogeneous_batch_chunks_at_working_set_boundary() {
        let index_parallelism = 4096;
        let metadata = VectorIndexMetadata {
            index_type: paimon_vindex_core::index::IndexType::IvfFlat,
            dimension: TEST_DIMENSION,
            nlist: 16,
            metric: MetricType::L2,
            total_vectors: 8192,
            pq_m: None,
            pq_bits: None,
            rq_bits: None,
            diskann: None,
        };
        let mut options = uncached_ivf_flat_options();
        options.insert("global-index.thread-num".to_string(), "1".to_string());
        let prepared = prepare_search(&metadata, &options, &query())
            .unwrap()
            .unwrap();
        let chunk_size = native_batch_chunk_size(&metadata, &prepared, index_parallelism);
        assert!(chunk_size > 16);

        let index = build_ivf_flat_index();
        let (within_results, within_bytes) = tracked_batch_search_with_options(
            index.clone(),
            chunk_size,
            options.clone(),
            index_parallelism,
        )
        .await;
        let (over_results, over_bytes) =
            tracked_batch_search_with_options(index, chunk_size + 1, options, index_parallelism)
                .await;

        assert_eq!(within_results.len(), chunk_size);
        assert_eq!(over_results.len(), chunk_size + 1);
        assert!(within_results
            .iter()
            .all(|result| result == &within_results[0]));
        assert!(over_results.iter().all(|result| result == &over_results[0]));
        assert_eq!(over_results[0], within_results[0]);
        assert!(over_bytes > within_bytes);
    }
}
