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

//! BTree index reader compatible with Java Paimon's BTreeIndexReader.
//!
//! Supports:
//! - Point lookup (equal)
//! - Range queries (less than, greater than, between, etc.)
//! - On-demand null bitmap reading
//! - IN / NOT IN queries

use crate::btree::block::{BlockHandle, BlockReader, BLOCK_TRAILER_LENGTH};
use crate::btree::bloom_filter::BloomFilter;
use crate::btree::footer::{BTreeFileFooter, BloomFilterHandle, BTREE_FOOTER_ENCODED_LENGTH};
use crate::btree::key_serde::key_comparison_io_error;
use crate::btree::meta::BTreeIndexMeta;
use crate::btree::posting_list;
use crate::btree::sst_file::{read_block_from_bytes, SstFileReader};
use crate::io::index_cache::{
    GlobalIndexCacheContext, IndexContentCache, IndexFileCache, IndexKey,
};
use crate::io::FileRead;
use crate::spec::murmur_hash::hash_bytes;
use roaring::RoaringTreemap;
use std::cmp::Ordering;
use std::io;
use std::sync::Arc;
use tokio::sync::OnceCell;

struct LazyBloomFilter {
    handle: BloomFilterHandle,
    filter: OnceCell<Arc<BloomFilter>>,
}

struct BTreeFileIndex {
    footer: BTreeFileFooter,
    sst_reader: SstFileReader,
}

/// `slice::sort_by` with a fallible comparator. The first failure is reported and the
/// resulting order is unspecified, so the caller must not use the slice afterwards.
fn try_sort_by<T>(
    values: &mut [T],
    mut cmp: impl FnMut(&T, &T) -> io::Result<Ordering>,
) -> io::Result<()> {
    let mut failure = None;
    values.sort_by(|left, right| match cmp(left, right) {
        Ok(order) => order,
        Err(error) => {
            failure.get_or_insert(error);
            Ordering::Equal
        }
    });
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// BTree index reader with on-demand async block loading.
pub struct BTreeIndexReader<F: Fn(&[u8], &[u8]) -> crate::Result<Ordering>> {
    reader: Box<dyn FileRead>,
    index: Arc<BTreeFileIndex>,
    // Keep lazy synchronization state from inflating enums that embed this reader.
    null_bitmap: Box<OnceCell<Arc<RoaringTreemap>>>,
    min_key: Option<Vec<u8>>,
    max_key: Option<Vec<u8>>,
    key_comparator: F,
    bloom_filter: Option<LazyBloomFilter>,
    cache: Arc<IndexContentCache>,
    cache_key: Arc<str>,
}

impl<F: Fn(&[u8], &[u8]) -> crate::Result<Ordering>> BTreeIndexReader<F> {
    /// Open a BTree index reader from a FileRead and file metadata.
    /// Only reads the footer and index block on open.
    /// Data blocks, the Bloom filter, and the null bitmap are read on demand.
    pub async fn open(
        reader: Box<dyn FileRead>,
        file_size: u64,
        meta: &BTreeIndexMeta,
        key_comparator: F,
    ) -> io::Result<Self> {
        Self::open_with_cache(
            reader,
            file_size,
            meta,
            key_comparator,
            GlobalIndexCacheContext::new(0, 0).for_key(""),
        )
        .await
    }

    pub(crate) async fn open_with_cache(
        reader: Box<dyn FileRead>,
        file_size: u64,
        meta: &BTreeIndexMeta,
        key_comparator: F,
        cache: IndexFileCache,
    ) -> io::Result<Self> {
        let index = cache
            .metadata
            .get_or_try_insert_with(
                Some(IndexKey::File(Arc::clone(&cache.key))),
                cache.key.len(),
                || Self::read_file_index(reader.as_ref(), file_size),
                |index| {
                    std::mem::size_of_val(index) + index.sst_reader.index_block().retained_bytes()
                },
            )
            .await?;
        let bloom_filter = index
            .footer
            .bloom_filter_handle
            .map(|handle| LazyBloomFilter {
                handle,
                filter: OnceCell::new(),
            });
        // Nulls live in a separate bitmap. A data block in a legacy file
        // with two zero-length bounds proves the empty key is present.
        let (min_key, max_key) = if meta.has_ambiguous_null_bounds() {
            let key = (index.sst_reader.index_block().record_count() > 0).then(Vec::new);
            (key.clone(), key)
        } else {
            (meta.first_key.clone(), meta.last_key.clone())
        };
        Ok(Self {
            reader,
            index,
            null_bitmap: Box::new(OnceCell::new()),
            min_key,
            max_key,
            key_comparator,
            bloom_filter,
            cache: cache.content,
            cache_key: cache.key,
        })
    }

    async fn read_file_index(
        reader: &dyn FileRead,
        file_size: u64,
    ) -> io::Result<Arc<BTreeFileIndex>> {
        if file_size < BTREE_FOOTER_ENCODED_LENGTH as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "File too small for BTree footer",
            ));
        }

        // 1. Read footer (last 52 bytes)
        let footer_start = file_size - BTREE_FOOTER_ENCODED_LENGTH as u64;
        let footer_bytes = reader
            .read(footer_start..file_size)
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;
        let footer = BTreeFileFooter::read_footer(&footer_bytes)?;

        // 2. Read index block
        let idx = &footer.index_block_handle;
        let idx_end = idx
            .offset
            .checked_add(u64::from(idx.size) + BLOCK_TRAILER_LENGTH as u64)
            .filter(|end| *end <= footer_start)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Invalid BTree index block range",
                )
            })?;
        let index_bytes = reader
            .read(idx.offset..idx_end)
            .await
            .map_err(|e| io::Error::other(e.to_string()))?;
        let index_block = read_block_from_bytes(&index_bytes, idx.size)?;
        Ok(Arc::new(BTreeFileIndex {
            footer,
            sst_reader: SstFileReader::from_index_block(index_block),
        }))
    }

    /// Load the null bitmap (row ids of null keys) on first access.
    /// Concurrent callers share successful initialization within this reader.
    /// I/O, CRC, and deserialization errors are returned here rather than on open;
    /// failed loads are not cached and may be retried. An absent block returns an
    /// empty bitmap without reading the file.
    pub async fn null_bitmap(&self) -> io::Result<&RoaringTreemap> {
        self.null_bitmap
            .get_or_try_init(|| async {
                let Some(handle) = &self.index.footer.null_bitmap_handle else {
                    return Ok(Arc::new(RoaringTreemap::new()));
                };
                self.cache
                    .entries
                    .get_or_try_insert_with(
                        Some(IndexKey::File(Arc::clone(&self.cache_key))),
                        self.cache_key.len(),
                        || async {
                            read_null_bitmap(self.reader.as_ref(), handle)
                                .await
                                .map(Arc::new)
                        },
                        null_bitmap_weight,
                    )
                    .await
            })
            .await
            .map(Arc::as_ref)
    }

    /// Compare two keys, reporting a stored key that cannot belong to the column's
    /// current type as a distinguishable I/O error so the caller can give up on the
    /// index instead of failing the query.
    fn compare(&self, left: &[u8], right: &[u8]) -> io::Result<Ordering> {
        (self.key_comparator)(left, right).map_err(key_comparison_io_error)
    }

    /// Collect all non-null row ids into a bitmap.
    pub async fn all_non_null_rows(&self) -> io::Result<RoaringTreemap> {
        self.scan_entries(|_| true).await
    }

    pub(crate) fn has_non_null_keys(&self) -> bool {
        self.index.sst_reader.index_block().record_count() > 0
    }

    /// Scan all non-null entries and collect row ids for keys matching `predicate`.
    pub async fn scan_entries(
        &self,
        predicate: impl Fn(&[u8]) -> bool + Send + Sync,
    ) -> io::Result<RoaringTreemap> {
        // A full scan needs neither bounds nor a comparison against the
        // current column type. The payload may predate a schema change.
        let mut index_iter = self.index.sst_reader.index_block().iter();
        let mut result = RoaringTreemap::new();

        while let Some((_key, handle_bytes)) = index_iter.next() {
            let handle = BlockHandle::decode(handle_bytes)?;
            let block = self.read_data_block(&handle).await?;
            let mut offset = 0;
            while offset < block.data.len() {
                let (key, value, next_offset) = block.read_entry_at(offset);
                offset = next_offset;
                if predicate(key) {
                    posting_list::add_to(value, self.index.footer.version, &mut result)?;
                }
            }
        }

        Ok(result)
    }

    /// Seek to each virtual tuple boundary; NULLs in individual components are
    /// ordinary tuple keys and never use the scalar NULL bitmap.
    pub(crate) async fn query_composite(
        &self,
        plan: &super::CompositePlan,
    ) -> io::Result<RoaringTreemap> {
        if plan.is_point_lookup() {
            let keys = plan
                .intervals
                .iter()
                .map(|interval| interval.point_key.as_deref().expect("complete tuple point"))
                .collect::<Vec<_>>();
            return match keys.as_slice() {
                [key] => self.query_equal(key).await,
                _ => self.query_in(&keys).await,
            };
        }
        // The planner emits disjoint prefix intervals in input literal order.
        // Sort them so scans only move forwards, retaining their last block
        // across intervals even when the shared block cache is disabled.
        let mut intervals = plan.intervals.iter().collect::<Vec<_>>();
        try_sort_by(&mut intervals, |left, right| {
            left.lower
                .compare(&right.lower, &plan.codec)
                .map_err(key_comparison_io_error)
        })?;
        let mut last_block: Option<(BlockHandle, Arc<BlockReader>)> = None;
        let mut result = RoaringTreemap::new();
        for interval in intervals {
            let cmp = |key: &[u8], _: &[u8]| {
                interval
                    .lower
                    .compare_key(key, &plan.codec)
                    .map_err(key_comparison_io_error)
            };
            let (_, mut index_iter) = self
                .index
                .sst_reader
                .index_block()
                .seek_and_iter(&[], &cmp)?;
            let mut first = true;
            while let Some((_, handle_bytes)) = index_iter.next() {
                let handle = BlockHandle::decode(handle_bytes)?;
                let block = match &last_block {
                    Some((previous, block))
                        if previous.offset == handle.offset && previous.size == handle.size =>
                    {
                        Arc::clone(block)
                    }
                    _ => {
                        let block = self.read_data_block(&handle).await?;
                        last_block = Some((handle, Arc::clone(&block)));
                        block
                    }
                };
                let mut offset = if first {
                    first = false;
                    block.seek_and_iter(&[], &cmp)?.1.offset
                } else {
                    0
                };
                let mut done = false;
                while offset < block.data.len() {
                    let (key, value, next) = block.read_entry_at(offset);
                    offset = next;
                    if interval
                        .upper
                        .compare_key(key, &plan.codec)
                        .map_err(key_comparison_io_error)?
                        != Ordering::Less
                    {
                        done = true;
                        break;
                    }
                    posting_list::add_to(value, self.index.footer.version, &mut result)?;
                }
                if done {
                    break;
                }
            }
        }
        Ok(result)
    }

    /// Range query: returns a bitmap of all row ids whose keys fall in [from, to]
    /// with configurable inclusivity. Reads data blocks on demand.
    pub async fn range_query(
        &self,
        from: &[u8],
        to: &[u8],
        from_inclusive: bool,
        to_inclusive: bool,
    ) -> io::Result<RoaringTreemap> {
        let cmp = |left: &[u8], right: &[u8]| self.compare(left, right);
        let mut result = RoaringTreemap::new();

        match self.compare(from, to)? {
            Ordering::Greater => return Ok(result),
            Ordering::Equal if !from_inclusive || !to_inclusive => return Ok(result),
            _ => {}
        }

        // Seek in index block to find the first data block that may contain `from`
        let index_block = self.index.sst_reader.index_block();
        let (_, mut index_iter) = index_block.seek_and_iter(from, &cmp)?;

        // First data block: seek within it
        let first_block = match index_iter.next() {
            Some((_key, handle_bytes)) => {
                let handle = BlockHandle::decode(handle_bytes)?;
                self.read_data_block(&handle).await?
            }
            None => return Ok(result),
        };

        let (_, seeked) = first_block.seek_and_iter(from, &cmp)?;
        let mut offset = seeked.offset;

        // Iterate first block from seeked position
        if self.scan_block(
            &first_block,
            &mut offset,
            from,
            to,
            from_inclusive,
            to_inclusive,
            &mut result,
        )? {
            return Ok(result);
        }

        // Continue with subsequent data blocks
        while let Some((_key, handle_bytes)) = index_iter.next() {
            let handle = BlockHandle::decode(handle_bytes)?;
            let block = self.read_data_block(&handle).await?;
            let mut block_offset = 0;
            if self.scan_block(
                &block,
                &mut block_offset,
                from,
                to,
                from_inclusive,
                to_inclusive,
                &mut result,
            )? {
                return Ok(result);
            }
        }

        Ok(result)
    }

    /// Scan entries in a block, inserting matching row ids into result.
    /// Returns true if we've passed the upper bound (done).
    #[allow(clippy::too_many_arguments)]
    fn scan_block(
        &self,
        block: &BlockReader,
        offset: &mut usize,
        from: &[u8],
        to: &[u8],
        from_inclusive: bool,
        to_inclusive: bool,
        result: &mut RoaringTreemap,
    ) -> io::Result<bool> {
        while *offset < block.data.len() {
            let (key, value, next_offset) = block.read_entry_at(*offset);
            *offset = next_offset;

            if !from_inclusive && self.compare(key, from)? == Ordering::Equal {
                continue;
            }

            let diff = self.compare(key, to)?;
            if diff == Ordering::Greater || (!to_inclusive && diff == Ordering::Equal) {
                return Ok(true);
            }

            posting_list::add_to(value, self.index.footer.version, result)?;
        }
        Ok(false)
    }

    /// Read a data block from the file on demand.
    async fn read_data_block(&self, handle: &BlockHandle) -> io::Result<Arc<BlockReader>> {
        self.cache
            .entries
            .get_or_try_insert_with(
                Some(IndexKey::Block(
                    Arc::clone(&self.cache_key),
                    handle.offset,
                    handle.size as usize,
                )),
                self.cache_key.len(),
                || async {
                    let end = handle
                        .offset
                        .checked_add(u64::from(handle.size) + BLOCK_TRAILER_LENGTH as u64)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "Invalid BTree data block range",
                            )
                        })?;
                    let bytes = self
                        .reader
                        .read(handle.offset..end)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))?;
                    Ok(Arc::new(read_block_from_bytes(&bytes, handle.size)?))
                },
                |block| std::mem::size_of_val(block) + block.retained_bytes(),
            )
            .await
    }

    async fn bloom_might_contain(&self, key: &[u8]) -> io::Result<bool> {
        let Some(lazy) = &self.bloom_filter else {
            return Ok(true);
        };
        let filter = lazy
            .filter
            .get_or_try_init(|| {
                // The cache includes the decoded type in its key. Each file has
                // at most one Bloom filter and one null bitmap.
                self.cache.entries.get_or_try_insert_with(
                    Some(IndexKey::File(Arc::clone(&self.cache_key))),
                    self.cache_key.len(),
                    || async { self.read_bloom_filter(&lazy.handle).await.map(Arc::new) },
                    |filter| std::mem::size_of_val(filter) + filter.bytes().len(),
                )
            })
            .await?;
        Ok(filter.test_hash(hash_bytes(key)))
    }

    async fn read_bloom_filter(&self, handle: &BloomFilterHandle) -> io::Result<BloomFilter> {
        if handle.size == 0 || handle.expected_entries == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "BTree Bloom filter handle must have positive size and expected entries",
            ));
        }
        let end = handle
            .offset
            .checked_add(u64::from(handle.size))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "BTree Bloom filter range overflows",
                )
            })?;
        let bits = self
            .reader
            .read(handle.offset..end)
            .await
            .map_err(|error| io::Error::other(error.to_string()))?;
        if bits.len() != handle.size as usize {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "BTree Bloom filter expected {} bytes, read {}",
                    handle.size,
                    bits.len()
                ),
            ));
        }
        BloomFilter::from_bytes(handle.expected_entries, bits)
    }

    /// Equal query: returns row ids for the given key.
    pub async fn query_equal(&self, key: &[u8]) -> io::Result<RoaringTreemap> {
        let cmp = |left: &[u8], right: &[u8]| self.compare(left, right);
        let outside_bounds = match self.min_key.as_deref() {
            None => true,
            Some(min) if self.compare(key, min)? == Ordering::Less => true,
            Some(_) => match self.max_key.as_deref() {
                None => true,
                Some(max) => self.compare(key, max)? == Ordering::Greater,
            },
        };
        if outside_bounds {
            return Ok(RoaringTreemap::new());
        }
        if !self.bloom_might_contain(key).await? {
            return Ok(RoaringTreemap::new());
        }

        let index_block = self.index.sst_reader.index_block();
        let (_, mut index_iter) = index_block.seek_and_iter(key, &cmp)?;
        let Some((_last_key, handle_bytes)) = index_iter.next() else {
            return Ok(RoaringTreemap::new());
        };
        let handle = BlockHandle::decode(handle_bytes)?;
        let block = self.read_data_block(&handle).await?;
        let (found, mut entry_iter) = block.seek_and_iter(key, &cmp)?;
        let mut result = RoaringTreemap::new();
        if let (true, Some((_entry_key, value))) = (found, entry_iter.next()) {
            posting_list::add_to(value, self.index.footer.version, &mut result)?;
        }
        Ok(result)
    }

    /// Less than query.
    pub async fn query_less_than(&self, key: &[u8]) -> io::Result<RoaringTreemap> {
        match &self.min_key {
            Some(min) => self.range_query(min, key, true, false).await,
            None => Ok(RoaringTreemap::new()),
        }
    }

    /// Less or equal query.
    pub async fn query_less_or_equal(&self, key: &[u8]) -> io::Result<RoaringTreemap> {
        match &self.min_key {
            Some(min) => self.range_query(min, key, true, true).await,
            None => Ok(RoaringTreemap::new()),
        }
    }

    /// Greater than query.
    pub async fn query_greater_than(&self, key: &[u8]) -> io::Result<RoaringTreemap> {
        match &self.max_key {
            Some(max) => self.range_query(key, max, false, true).await,
            None => Ok(RoaringTreemap::new()),
        }
    }

    /// Greater or equal query.
    pub async fn query_greater_or_equal(&self, key: &[u8]) -> io::Result<RoaringTreemap> {
        match &self.max_key {
            Some(max) => self.range_query(key, max, true, true).await,
            None => Ok(RoaringTreemap::new()),
        }
    }

    pub async fn query_prefix(&self, prefix: &[u8]) -> io::Result<RoaringTreemap> {
        match prefix_successor(prefix) {
            Some(upper) => self.range_query(prefix, &upper, true, false).await,
            None => self.query_greater_or_equal(prefix).await,
        }
    }

    /// Between query (inclusive on both ends).
    pub async fn query_between(&self, from: &[u8], to: &[u8]) -> io::Result<RoaringTreemap> {
        self.range_query(from, to, true, true).await
    }

    /// IN query: group sorted target keys by data block, then scan or seek within each block.
    /// This reads every target block at most once and skips unrelated blocks and entries between
    /// sparse target keys.
    pub async fn query_in(&self, keys: &[&[u8]]) -> io::Result<RoaringTreemap> {
        if keys.is_empty() {
            return Ok(RoaringTreemap::new());
        }

        let cmp = |left: &[u8], right: &[u8]| self.compare(left, right);
        let (Some(min_key), Some(max_key)) = (self.min_key.as_deref(), self.max_key.as_deref())
        else {
            return Ok(RoaringTreemap::new());
        };

        // Discard keys outside this file's bounds, then sort and deduplicate the rest
        // before resolving blocks.
        let mut sorted_keys: Vec<&[u8]> = Vec::with_capacity(keys.len());
        for key in keys {
            if self.compare(key, min_key)? != Ordering::Less
                && self.compare(key, max_key)? != Ordering::Greater
            {
                sorted_keys.push(key);
            }
        }
        try_sort_by(&mut sorted_keys, |left, right| self.compare(left, right))?;
        let mut unique_keys: Vec<&[u8]> = Vec::with_capacity(sorted_keys.len());
        for key in sorted_keys {
            let duplicate = match unique_keys.last() {
                Some(previous) => self.compare(previous, key)? == Ordering::Equal,
                None => false,
            };
            if !duplicate {
                unique_keys.push(key);
            }
        }
        if unique_keys.is_empty() {
            return Ok(RoaringTreemap::new());
        }

        let mut bloom_matches = Vec::with_capacity(unique_keys.len());
        for key in unique_keys {
            if self.bloom_might_contain(key).await? {
                bloom_matches.push(key);
            }
        }
        if bloom_matches.is_empty() {
            return Ok(RoaringTreemap::new());
        }

        // The index block is already resident in memory. Resolve every target key to its first
        // possible data block and coalesce adjacent targets that share the same block handle.
        let index_block = self.index.sst_reader.index_block();
        let mut target_blocks: Vec<(BlockHandle, Vec<&[u8]>)> = Vec::new();
        for key in bloom_matches {
            let (_, mut index_iter) = index_block.seek_and_iter(key, &cmp)?;
            let Some((_last_key, handle_bytes)) = index_iter.next() else {
                break;
            };
            let handle = BlockHandle::decode(handle_bytes)?;

            match target_blocks.last_mut() {
                Some((current, block_keys))
                    if current.offset == handle.offset && current.size == handle.size =>
                {
                    block_keys.push(key);
                }
                _ => target_blocks.push((handle, vec![key])),
            }
        }

        let mut result = RoaringTreemap::new();
        for (handle, block_keys) in target_blocks {
            let block = self.read_data_block(&handle).await?;
            // Merging K sorted targets with N entries takes at most N + K comparisons.
            // Compare the per-target bound with the estimated cost of a binary search.
            let n = block.record_count();
            let seek_cost = n.checked_ilog2().unwrap_or(0) as usize;
            if n.div_ceil(block_keys.len()) + 1 < seek_cost {
                self.scan_in_block(&block, &block_keys, &mut result)?;
                continue;
            }
            for key in block_keys {
                let (found, mut entry_iter) = block.seek_and_iter(key, &cmp)?;
                if let (true, Some((_entry_key, value))) = (found, entry_iter.next()) {
                    posting_list::add_to(value, self.index.footer.version, &mut result)?;
                }
            }
        }

        Ok(result)
    }

    fn scan_in_block(
        &self,
        block: &BlockReader,
        keys: &[&[u8]],
        result: &mut RoaringTreemap,
    ) -> io::Result<()> {
        let mut entries = block.iter();
        let mut entry = entries.next();
        let mut targets = keys.iter();
        let mut target = targets.next();
        while let (Some((key, value)), Some(wanted)) = (entry, target) {
            match self.compare(key, wanted)? {
                Ordering::Less => entry = entries.next(),
                Ordering::Greater => target = targets.next(),
                Ordering::Equal => {
                    posting_list::add_to(value, self.index.footer.version, result)?;
                    entry = entries.next();
                    target = targets.next();
                }
            }
        }
        Ok(())
    }

    /// Not equal query.
    pub async fn query_not_equal(&self, key: &[u8]) -> io::Result<RoaringTreemap> {
        let mut result = self.all_non_null_rows().await?;
        let equal = self.query_equal(key).await?;
        result -= equal;
        Ok(result)
    }
}

/// Returns the smallest byte string greater than every string with the prefix,
/// or `None` if there is none.
pub(crate) fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut bound = prefix.to_vec();
    while let Some(&last) = bound.last() {
        if last != 0xFF {
            *bound.last_mut().unwrap() = last + 1;
            return Some(bound);
        }
        bound.pop();
    }
    None
}

fn null_bitmap_weight(bitmap: &RoaringTreemap) -> usize {
    bitmap
        .bitmaps()
        .fold(std::mem::size_of_val(bitmap), |bytes, (_, part)| {
            bytes.saturating_add(crate::common::roaring_bitmap_retained_bytes(part))
        })
}

/// Read null bitmap from a FileRead at the given handle.
async fn read_null_bitmap(
    reader: &dyn FileRead,
    handle: &BlockHandle,
) -> io::Result<RoaringTreemap> {
    let offset = handle.offset;
    let size = handle.size as u64;
    // Read bitmap bytes + CRC (4 bytes)
    let bytes = reader
        .read(offset..offset + size + 4)
        .await
        .map_err(|e| io::Error::other(e.to_string()))?;
    let bitmap_bytes = &bytes[..size as usize];
    let crc_bytes = &bytes[size as usize..];

    verify_null_bitmap_crc(bitmap_bytes, crc_bytes)?;

    RoaringTreemap::deserialize_from(bitmap_bytes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

fn verify_null_bitmap_crc(bitmap_bytes: &[u8], crc_bytes: &[u8]) -> io::Result<()> {
    let expected_crc = u32::from_le_bytes([crc_bytes[0], crc_bytes[1], crc_bytes[2], crc_bytes[3]]);
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(bitmap_bytes);
    let actual_crc = hasher.finalize();
    if actual_crc != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Null bitmap CRC mismatch: expected 0x{:08X}, got 0x{:08X}",
                expected_crc, actual_crc
            ),
        ));
    }
    Ok(())
}
