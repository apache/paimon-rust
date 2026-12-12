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

use super::format::{
    decode_bit_block, decode_int_block, decode_quad_block, read_blocks, read_directory,
    read_footer, read_index_meta, validate_container, BitBlock, BitBlockMeta, BitVectorMeta,
    BlockInfo, Directory, Footer, IntVectorMeta, QuadBlock, QuadBlockMeta, QuadVectorMeta,
    SharedFileRead, BLOCK_BITS, BLOCK_WORDS, MAX_DATA_BLOCK_UNCOMPRESSED_LENGTH, QUAD_BLOCK_VALUES,
    VALUE_BLOCK_INTS,
};
use crate::io::FileRead;
use lru::LruCache;
use roaring::RoaringTreemap;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

const MIN_LOCATE_CACHE_BYTES: usize = BLOCK_WORDS * 8 + (BLOCK_WORDS.div_ceil(64) + 1) * 4 * 4;
const MAX_CONCURRENT_FILE_READS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct FMReadOptions {
    pub(crate) cache_size: usize,
    pub(crate) demand_page_size: usize,
    pub(crate) locate_cost_ratio: f64,
}

impl FMReadOptions {
    pub(crate) fn validate(self) -> io::Result<Self> {
        if !(MAX_DATA_BLOCK_UNCOMPRESSED_LENGTH..=64 * 1024 * 1024).contains(&self.demand_page_size)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "FM demand page size must be in [64 KiB, 64 MiB]",
            ));
        }
        if !self.locate_cost_ratio.is_finite()
            || self.locate_cost_ratio <= 0.0
            || self.locate_cost_ratio > 1.0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "FM locate cost ratio must be in (0, 1]",
            ));
        }
        Ok(self)
    }
}

impl Default for FMReadOptions {
    fn default() -> Self {
        Self {
            cache_size: 64 * 1024 * 1024,
            demand_page_size: 512 * 1024,
            locate_cost_ratio: 0.001,
        }
    }
}

struct PartitionReader {
    footer: Footer,
    directory: Directory,
}

type SharedCache = Arc<Mutex<DecodedCache>>;

/// Retain a single byte budget per catalog. Scans pin their chosen cache, so
/// a field with another budget cannot resize an in-flight scan's LRU.
pub(crate) struct FMIndexCache {
    process_id: u32,
    active: Mutex<Option<(usize, SharedCache)>>,
}

impl Default for FMIndexCache {
    fn default() -> Self {
        Self {
            process_id: std::process::id(),
            active: Mutex::new(None),
        }
    }
}

impl std::fmt::Debug for FMIndexCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FMIndexCache").finish_non_exhaustive()
    }
}

impl FMIndexCache {
    fn acquire(&self, budget: usize) -> SharedCache {
        let mut slot = self.active.lock().unwrap();
        if let Some((size, cache)) = slot.as_ref() {
            if *size == budget {
                return Arc::clone(cache);
            }
        }
        let cache = Arc::new(Mutex::new(DecodedCache::new(budget)));
        let previous = slot.replace((budget, Arc::clone(&cache)));
        drop(slot);
        drop(previous);
        cache
    }
}

pub(crate) struct FMReadContext {
    catalog: Arc<FMIndexCache>,
    local: SharedCache,
    shared: OnceLock<SharedCache>,
    file_reads: Semaphore,
}

impl FMReadContext {
    pub(crate) fn new(cache_size: usize, catalog: Arc<FMIndexCache>) -> Self {
        Self {
            catalog,
            local: Arc::new(Mutex::new(DecodedCache::new(cache_size))),
            shared: OnceLock::new(),
            file_reads: Semaphore::new(MAX_CONCURRENT_FILE_READS),
        }
    }
}

pub(crate) struct FMGlobalIndexReader {
    reader: SharedFileRead,
    file_size: u64,
    partitions: Arc<[PartitionReader]>,
    options: FMReadOptions,
    context: Arc<FMReadContext>,
    cache: SharedCache,
    cache_namespace: [u8; 32],
}

impl FMGlobalIndexReader {
    #[cfg(test)]
    pub(crate) async fn open(
        reader: Box<dyn FileRead>,
        file_size: u64,
        manifest_meta: &[u8],
        options: FMReadOptions,
    ) -> io::Result<Self> {
        let context = Arc::new(FMReadContext::new(options.cache_size, Arc::default()));
        Self::open_with_context(reader, file_size, manifest_meta, options, context).await
    }

    pub(crate) async fn open_with_context(
        reader: Box<dyn FileRead>,
        file_size: u64,
        manifest_meta: &[u8],
        options: FMReadOptions,
        context: Arc<FMReadContext>,
    ) -> io::Result<Self> {
        let options = options.validate()?;
        let reader: SharedFileRead = Arc::from(reader);
        // An immutable storage identity includes the resolved endpoint and
        // object path. A manifest change must always revalidate the container.
        let identity = reader.cache_key().filter(|key| {
            !key.is_empty()
                && options.cache_size > 0
                && context.catalog.process_id == std::process::id()
        });
        let (cache, cache_namespace) = match identity {
            Some(key) => {
                let cache = context
                    .shared
                    .get_or_init(|| context.catalog.acquire(options.cache_size));
                let namespace = Sha256::new()
                    .chain_update((key.len() as u64).to_le_bytes())
                    .chain_update(key.as_bytes())
                    .chain_update(file_size.to_le_bytes())
                    .chain_update(manifest_meta)
                    .finalize()
                    .into();
                (Arc::clone(cache), namespace)
            }
            None => {
                // Unkeyed providers can resolve the same path to different files.
                let mut namespace = [0; 32];
                namespace[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
                (Arc::clone(&context.local), namespace)
            }
        };
        let key = CacheKey::Partitions(cache_namespace);
        let cached = cache.lock().unwrap().get(&key);
        let partitions = match cached {
            Some(CacheValue::Partitions(partitions)) => partitions,
            _ if identity.is_none() => {
                Self::load_partitions(&reader, file_size, manifest_meta, &context).await?
            }
            _ => {
                let pending = PendingRead::new(&cache, key.clone());
                let _guard = pending.gate.lock().await;
                let cached = cache.lock().unwrap().get(&key);
                if let Some(CacheValue::Partitions(partitions)) = cached {
                    partitions
                } else {
                    let partitions =
                        Self::load_partitions(&reader, file_size, manifest_meta, &context).await?;
                    cache
                        .lock()
                        .unwrap()
                        .put(key, CacheValue::Partitions(Arc::clone(&partitions)));
                    partitions
                }
            }
        };
        Ok(Self {
            reader,
            file_size,
            partitions,
            options,
            context,
            cache,
            cache_namespace,
        })
    }

    async fn load_partitions(
        reader: &SharedFileRead,
        file_size: u64,
        manifest_meta: &[u8],
        context: &FMReadContext,
    ) -> io::Result<Arc<[PartitionReader]>> {
        let index_meta = read_index_meta(manifest_meta)?;
        let _permit = context
            .file_reads
            .acquire()
            .await
            .map_err(|_| io::Error::other("FM file-read concurrency guard was closed"))?;
        validate_container(reader.as_ref(), file_size, &index_meta).await?;
        let mut partitions = Vec::with_capacity(index_meta.partitions.len());
        for partition in &index_meta.partitions {
            let footer = read_footer(reader.as_ref(), file_size, partition).await?;
            let directory = read_directory(reader.as_ref(), &footer).await?;
            partitions.push(PartitionReader { footer, directory });
        }
        Ok(partitions.into())
    }

    /// Return `None` when the configured locate budget asks the caller to scan source rows.
    pub(crate) async fn contains(&self, needle: &[u8]) -> io::Result<Option<RoaringTreemap>> {
        if needle.is_empty() {
            return self.null_rows(false).await.map(Some);
        }
        if !self.supports_locate() {
            return Ok(None);
        }
        let mut result = RoaringTreemap::new();
        for partition in self.partitions.iter() {
            let interval = self.backward_search(&partition.directory, needle).await?;
            if interval.0 >= interval.1 {
                continue;
            }
            if !self.should_locate(&partition.directory, interval) {
                return Ok(None);
            }
            let mut hits = LocateBlocks::new(&partition.directory);
            for bwt_row in interval.0..interval.1 {
                let text_position = self
                    .locate(&partition.directory, bwt_row, &mut hits)
                    .await?;
                if text_position >= partition.directory.text_length - 1 {
                    return Err(invalid("FM locate returned an invalid text position"));
                }
                let row_ordinal = self
                    .rank_ones(&partition.directory.row_boundaries, text_position)
                    .await?;
                if row_ordinal >= partition.directory.row_count {
                    return Err(invalid("FM locate returned an invalid row ordinal"));
                }
                result.insert(partition.footer.first_row_id + row_ordinal as u64);
            }
        }
        Ok(Some(result))
    }

    pub(crate) async fn is_null(&self) -> io::Result<RoaringTreemap> {
        self.null_rows(true).await
    }

    pub(crate) async fn is_not_null(&self) -> io::Result<RoaringTreemap> {
        self.null_rows(false).await
    }

    async fn backward_search(
        &self,
        directory: &Directory,
        needle: &[u8],
    ) -> io::Result<(usize, usize)> {
        let mut lower = 0usize;
        let mut upper = directory.text_length;
        for byte in needle.iter().rev() {
            if lower >= upper {
                break;
            }
            let symbol = directory.byte_to_symbol[*byte as usize];
            if symbol < 0 {
                return Ok((0, 0));
            }
            let symbol = symbol as usize;
            let cumulative = directory.cumulative_counts[symbol];
            let (lower_rank, upper_rank) = self.rank_pair(directory, symbol, lower, upper).await?;
            lower = cumulative + lower_rank;
            upper = cumulative + upper_rank;
        }
        Ok((lower, upper))
    }

    fn should_locate(&self, directory: &Directory, interval: (usize, usize)) -> bool {
        if !self.supports_locate() {
            return false;
        }
        let locate_cost = (interval.1 - interval.0) as f64 * directory.sample_rate as f64;
        let text_bytes = directory.text_length - directory.row_count - 1;
        locate_cost < self.options.locate_cost_ratio * text_bytes as f64
    }

    fn supports_locate(&self) -> bool {
        self.options.cache_size >= MIN_LOCATE_CACHE_BYTES
    }

    async fn locate(
        &self,
        directory: &Directory,
        bwt_row: usize,
        hits: &mut LocateBlocks,
    ) -> io::Result<usize> {
        let mut current = bwt_row;
        let mut steps = 0usize;
        let sample_ordinal = loop {
            let meta = directory.sampled_rows.block(current)?;
            let slot = &mut hits.sampled[current / BLOCK_BITS];
            let block = if let Some(block) = slot.upgrade() {
                block
            } else {
                let block = self.bit_block(&directory.sampled_rows, meta).await?;
                *slot = Arc::downgrade(&block);
                block
            };
            let local = current - meta.first_bit;
            if block.get(local)? {
                break meta.prefix_ones + block.rank_ones(local)?;
            }
            current = self.lf(directory, current, hits).await?;
            steps += 1;
            if steps >= directory.sample_rate {
                return Err(invalid("FM SA locate exceeded its value-sampling bound"));
            }
        };
        let sample = self
            .sample_value(&directory.sample_values, sample_ordinal)
            .await?;
        if sample >= directory.text_length || sample % directory.sample_rate != 0 {
            return Err(invalid("Invalid FM sampled suffix value"));
        }
        Ok((sample + steps) % directory.text_length)
    }

    async fn lf(
        &self,
        directory: &Directory,
        position: usize,
        hits: &mut LocateBlocks,
    ) -> io::Result<usize> {
        let mut current = position;
        let mut symbol = 0usize;
        for level in 0..directory.level_count {
            let vector = &directory.wavelets[level];
            let meta = vector.block(current)?;
            let slot = &mut hits.wavelets[level][current / QUAD_BLOCK_VALUES];
            let block = if let Some(block) = slot.upgrade() {
                block
            } else {
                let block = self.quad_block(vector, meta).await?;
                *slot = Arc::downgrade(&block);
                block
            };
            let local = current - meta.first_value;
            let digit = block.get(local)?;
            symbol = (symbol << 2) | digit;
            current = directory.digit_starts[level][digit]
                + meta.prefix_counts[digit]
                + block.rank(digit, local)?;
        }
        if symbol >= directory.alphabet_size
            || current < directory.wavelet_starts[symbol]
            || current
                >= directory.wavelet_starts[symbol] + directory.cumulative_counts[symbol + 1]
                    - directory.cumulative_counts[symbol]
        {
            return Err(invalid("FM LF mapping returned an invalid row"));
        }
        Ok(directory.cumulative_counts[symbol] + current - directory.wavelet_starts[symbol])
    }

    async fn rank_pair(
        &self,
        directory: &Directory,
        symbol: usize,
        mut lower: usize,
        mut upper: usize,
    ) -> io::Result<(usize, usize)> {
        if lower > upper || upper > directory.text_length {
            return Err(invalid("Invalid FM rank interval"));
        }
        for level in 0..directory.level_count {
            let shift = (directory.level_count - level - 1) * 2;
            let digit = (symbol >> shift) & 3;
            let start = directory.digit_starts[level][digit];
            let ranks = self
                .rank_digit_pair(&directory.wavelets[level], digit, lower, upper)
                .await?;
            lower = start + ranks.0;
            upper = start + ranks.1;
        }
        let symbol_start = directory.wavelet_starts[symbol];
        Ok((lower - symbol_start, upper - symbol_start))
    }

    async fn rank_digit_pair(
        &self,
        vector: &QuadVectorMeta,
        digit: usize,
        lower: usize,
        upper: usize,
    ) -> io::Result<(usize, usize)> {
        if lower == upper {
            let rank = self.rank_digit(vector, digit, lower).await?;
            return Ok((rank, rank));
        }
        let lower_meta = rank_block(vector, lower)?;
        let upper_meta = rank_block(vector, upper)?;
        if let (Some(lower_meta), Some(upper_meta)) = (lower_meta, upper_meta) {
            if lower_meta.first_value == upper_meta.first_value {
                let block = self.quad_block(vector, lower_meta).await?;
                return Ok((
                    lower_meta.prefix_counts[digit]
                        + block.rank(digit, lower - lower_meta.first_value)?,
                    upper_meta.prefix_counts[digit]
                        + block.rank(digit, upper - upper_meta.first_value)?,
                ));
            }
        }
        Ok((
            self.rank_digit(vector, digit, lower).await?,
            self.rank_digit(vector, digit, upper).await?,
        ))
    }

    async fn rank_digit(
        &self,
        vector: &QuadVectorMeta,
        digit: usize,
        end: usize,
    ) -> io::Result<usize> {
        if end == 0 {
            return Ok(0);
        }
        if end == vector.value_length {
            return Ok(vector.total_counts[digit]);
        }
        if end.is_multiple_of(QUAD_BLOCK_VALUES) {
            return Ok(vector.block(end)?.prefix_counts[digit]);
        }
        let meta = vector.block(end - 1)?;
        Ok(meta.prefix_counts[digit]
            + self
                .quad_block(vector, meta)
                .await?
                .rank(digit, end - meta.first_value)?)
    }

    async fn quad_block(
        &self,
        vector: &QuadVectorMeta,
        meta: &QuadBlockMeta,
    ) -> io::Result<Arc<QuadBlock>> {
        match self
            .block(
                &vector.blocks,
                meta.first_value / QUAD_BLOCK_VALUES,
                CacheKind::Quad,
                |m| m.block,
                |bytes, m| Ok(CacheValue::Quad(Arc::new(decode_quad_block(bytes, m)?))),
            )
            .await?
        {
            CacheValue::Quad(block) => Ok(block),
            _ => unreachable!("quad block cache key"),
        }
    }

    async fn rank_ones(&self, vector: &BitVectorMeta, end: usize) -> io::Result<usize> {
        if end == 0 {
            return Ok(0);
        }
        if end == vector.bit_length {
            return Ok(vector.total_ones);
        }
        if end.is_multiple_of(BLOCK_BITS) {
            return Ok(vector.block(end)?.prefix_ones);
        }
        let meta = vector.block(end - 1)?;
        Ok(meta.prefix_ones
            + self
                .bit_block(vector, meta)
                .await?
                .rank_ones(end - meta.first_bit)?)
    }

    async fn bit_block(
        &self,
        vector: &BitVectorMeta,
        meta: &BitBlockMeta,
    ) -> io::Result<Arc<BitBlock>> {
        match self
            .block(
                &vector.blocks,
                meta.first_bit / BLOCK_BITS,
                CacheKind::Bit,
                |m| m.block,
                |bytes, m| Ok(CacheValue::Bit(Arc::new(decode_bit_block(bytes, m)?))),
            )
            .await?
        {
            CacheValue::Bit(block) => Ok(block),
            _ => unreachable!("bit block cache key"),
        }
    }

    async fn sample_value(&self, vector: &IntVectorMeta, position: usize) -> io::Result<usize> {
        let meta = vector.block(position)?;
        let CacheValue::Int(values) = self
            .block(
                &vector.blocks,
                meta.first_value / VALUE_BLOCK_INTS,
                CacheKind::Int,
                |m| m.block,
                |bytes, m| Ok(CacheValue::Int(Arc::new(decode_int_block(bytes, m)?))),
            )
            .await?
        else {
            unreachable!("sample block cache key")
        };
        values
            .get(position - meta.first_value)
            .map(|&v| v as usize)
            .ok_or_else(|| invalid("FM sample offset is outside its block"))
    }

    async fn null_rows(&self, select_nulls: bool) -> io::Result<RoaringTreemap> {
        let mut result = RoaringTreemap::new();
        for partition in self.partitions.iter() {
            let vector = &partition.directory.null_rows;
            for meta in &vector.blocks {
                let block = self.bit_block(vector, meta).await?;
                for local in 0..meta.bit_count {
                    if block.get(local)? == select_nulls {
                        result.insert(
                            partition.footer.first_row_id + meta.first_bit as u64 + local as u64,
                        );
                    }
                }
            }
        }
        Ok(result)
    }

    async fn block<T>(
        &self,
        blocks: &[T],
        requested: usize,
        kind: CacheKind,
        info: fn(&T) -> BlockInfo,
        decode: fn(&[u8], &T) -> io::Result<CacheValue>,
    ) -> io::Result<CacheValue> {
        let key = |i: usize| CacheKey::Block(self.cache_namespace, info(&blocks[i]), kind);
        if let Some(hit) = self.cache.lock().unwrap().get(&key(requested)) {
            return Ok(hit);
        }
        let target = self.options.demand_page_size.min(self.options.cache_size);
        let page = demand_page(blocks, requested, target, |v| info(v).uncompressed_length)?;
        // Coordinate on the untrimmed page so misses for adjacent blocks also share I/O.
        let pending = PendingRead::new(&self.cache, key(page.start));
        let _guard = pending.gate.lock().await;
        let page = {
            let mut cache = self.cache.lock().unwrap();
            if let Some(hit) = cache.get(&key(requested)) {
                return Ok(hit);
            }
            trim_cached_edges(page, requested, |i| cache.entries.contains(&key(i)))
        };
        let infos = blocks[page.clone()].iter().map(info).collect::<Vec<_>>();
        let bytes = self.read_blocks(&infos).await?;
        let mut result = None;
        for (i, bytes) in page.zip(bytes) {
            let cached = self.cache.lock().unwrap().get(&key(i));
            let value = if let Some(value) = cached {
                value
            } else {
                let value = decode(&bytes, &blocks[i])?;
                self.cache.lock().unwrap().put(key(i), value.clone());
                value
            };
            if i == requested {
                result = Some(value);
            }
        }
        result.ok_or_else(|| invalid("FM demand page missed its requested block"))
    }

    async fn read_blocks(&self, blocks: &[BlockInfo]) -> io::Result<Vec<Vec<u8>>> {
        let _permit = self
            .context
            .file_reads
            .acquire()
            .await
            .map_err(|_| io::Error::other("FM file-read concurrency guard was closed"))?;
        read_blocks(self.reader.as_ref(), blocks, self.file_size).await
    }
}

// LF walks revisit the same rank blocks many times. A partition-local weak
// lookup avoids contending on the shared LRU without pinning its payloads.
struct LocateBlocks {
    wavelets: Vec<Vec<Weak<QuadBlock>>>,
    sampled: Vec<Weak<BitBlock>>,
}

impl LocateBlocks {
    fn new(directory: &Directory) -> Self {
        fn slots<T>(len: usize) -> Vec<Weak<T>> {
            (0..len).map(|_| Weak::new()).collect()
        }

        Self {
            wavelets: directory
                .wavelets
                .iter()
                .map(|v| slots(v.blocks.len()))
                .collect(),
            sampled: slots(directory.sampled_rows.blocks.len()),
        }
    }
}

fn rank_block(vector: &QuadVectorMeta, end: usize) -> io::Result<Option<&QuadBlockMeta>> {
    if end == 0 || end == vector.value_length || end.is_multiple_of(QUAD_BLOCK_VALUES) {
        Ok(None)
    } else {
        vector.block(end - 1).map(Some)
    }
}

fn trim_cached_edges(
    mut page: std::ops::Range<usize>,
    requested: usize,
    cached: impl Fn(usize) -> bool,
) -> std::ops::Range<usize> {
    // Keep a single contiguous read, including the requested block even if
    // another reader has populated it in the meantime.
    while page.start < requested && cached(page.start) {
        page.start += 1;
    }
    while page.end > requested + 1 && cached(page.end - 1) {
        page.end -= 1;
    }
    page
}

fn demand_page<T>(
    blocks: &[T],
    requested: usize,
    target_bytes: usize,
    size: impl Fn(&T) -> usize,
) -> io::Result<std::ops::Range<usize>> {
    if requested >= blocks.len() {
        return Err(invalid("FM requested block is outside its vector"));
    }
    // Directory validation guarantees equal uncompressed lengths except for
    // the tail. Preserve the greedy grouping when a short tail fits as well.
    let full = size(&blocks[0]);
    let width = (target_bytes / full).max(1);
    let last = blocks.len() - 1;
    let mut start = requested / width * width;
    let mut end = (start + width).min(blocks.len());
    if width * full + size(&blocks[last]) <= target_bytes {
        if end == last {
            end += 1;
        } else if start == last && last > 0 {
            start -= width;
        }
    }
    Ok(start..end)
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CacheKind {
    Quad,
    Bit,
    Int,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum CacheKey {
    Partitions([u8; 32]),
    Block([u8; 32], BlockInfo, CacheKind),
}

#[derive(Clone)]
enum CacheValue {
    Partitions(Arc<[PartitionReader]>),
    Quad(Arc<QuadBlock>),
    Bit(Arc<BitBlock>),
    Int(Arc<Vec<u32>>),
}

impl CacheValue {
    fn retained_bytes(&self) -> usize {
        match self {
            Self::Partitions(p) => {
                std::mem::size_of_val(p.as_ref())
                    + p.iter().map(|p| p.directory.heap_bytes()).sum::<usize>()
            }
            Self::Quad(b) => b.retained_size(),
            Self::Bit(b) => b.retained_size(),
            Self::Int(v) => std::mem::size_of_val(v.as_slice()),
        }
    }
}

// Only misses register a gate. The last participant removes it even on I/O failure
// or cancellation. Never wait for a file read or a gate while holding the LRU lock.
struct PendingRead<'a> {
    cache: &'a Mutex<DecodedCache>,
    key: CacheKey,
    gate: Arc<AsyncMutex<()>>,
}

impl<'a> PendingRead<'a> {
    fn new(cache: &'a Mutex<DecodedCache>, key: CacheKey) -> Self {
        let gate = {
            let mut state = cache.lock().unwrap();
            let (gate, users) = state.pending.entry(key.clone()).or_default();
            *users += 1;
            Arc::clone(gate)
        };
        Self { cache, key, gate }
    }
}

impl Drop for PendingRead<'_> {
    fn drop(&mut self) {
        let mut cache = self.cache.lock().unwrap();
        let (_, users) = cache.pending.get_mut(&self.key).unwrap();
        *users -= 1;
        if *users == 0 {
            cache.pending.remove(&self.key);
        }
    }
}

struct CacheEntry {
    value: CacheValue,
    retained_bytes: usize,
}

struct DecodedCache {
    budget: usize,
    retained_bytes: usize,
    entries: LruCache<CacheKey, CacheEntry>,
    pending: HashMap<CacheKey, (Arc<AsyncMutex<()>>, usize)>,
}

impl DecodedCache {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            retained_bytes: 0,
            entries: LruCache::unbounded(),
            pending: HashMap::new(),
        }
    }

    fn get(&mut self, key: &CacheKey) -> Option<CacheValue> {
        self.entries.get(key).map(|entry| entry.value.clone())
    }

    fn put(&mut self, key: CacheKey, value: CacheValue) {
        let retained_bytes = value.retained_bytes();
        if retained_bytes > self.budget {
            return;
        }
        if let Some(previous) = self.entries.put(
            key,
            CacheEntry {
                value,
                retained_bytes,
            },
        ) {
            self.retained_bytes -= previous.retained_bytes;
        }
        self.retained_bytes += retained_bytes;
        while self.retained_bytes > self.budget {
            let Some((_, oldest)) = self.entries.pop_lru() else {
                break;
            };
            self.retained_bytes -= oldest.retained_bytes;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_boundaries_match_greedy_reads_including_short_tails() {
        for count in 1..20 {
            for tail in 1..=8 {
                let mut sizes = vec![8usize; count];
                sizes[count - 1] = tail;
                for budget in 0..=36 {
                    let mut start = 0;
                    while start < count {
                        let mut end = start + 1;
                        let mut bytes = sizes[start];
                        while end < count && bytes + sizes[end] <= budget {
                            bytes += sizes[end];
                            end += 1;
                        }
                        for i in start..end {
                            assert_eq!(demand_page(&sizes, i, budget, |&n| n).unwrap(), start..end);
                        }
                        start = end;
                    }
                }
            }
        }
    }

    #[test]
    fn partial_hits_trim_page_edges_without_splitting_the_read() {
        let warm = [true, true, false, true, false, true];
        assert_eq!(trim_cached_edges(1..6, 2, |i| warm[i]), 2..5);
        assert_eq!(trim_cached_edges(1..6, 3, |_| true), 3..4);
        assert_eq!(trim_cached_edges(1..2, 1, |_| true), 1..2);
    }
}
