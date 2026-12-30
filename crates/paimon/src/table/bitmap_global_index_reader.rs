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

//! Reader for Java Paimon's bitmap global index file format.
//!
//! Reference: `org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexFormat`.

use super::bitmap_global_index_format::{
    block_info, is_bitmap_floating_residual_sensitive_op, make_bitmap_key_comparator,
    serialize_bitmap_datum, BlockInfo, BLOCK_TRAILER_LENGTH, FOOTER_LENGTH, MAGIC, VERSION,
};
#[cfg(test)]
use super::bitmap_global_index_writer::BitmapGlobalIndexWriter;
use crate::btree::key_serde::key_comparison_io_error;
use crate::btree::var_len::{decode_var_int, decode_var_long};
use crate::btree::{compute_crc32, decompress_block, prefix_successor, BlockCompressionType};
#[cfg(test)]
use crate::io::index_cache::GlobalIndexCacheContext;
use crate::io::index_cache::{IndexContentCache, IndexKey, IndexReadContext};
use crate::io::FileRead;
use crate::spec::{like_match, DataType, Datum, PredicateOperator};
#[cfg(test)]
use bytes::Bytes;
use indexmap::IndexMap;
use roaring::RoaringTreemap;
use std::cmp::Ordering;
use std::io::{self, Cursor, Read};
use std::sync::Arc;

#[derive(Clone)]
struct DictionaryBlockMeta {
    first_key: Vec<u8>,
    block: BlockInfo,
}

#[derive(Clone)]
struct DictionaryEntry {
    key: Vec<u8>,
    bitmap_block: BlockInfo,
}

struct Footer {
    null_rows_block: BlockInfo,
    non_null_rows_block: BlockInfo,
    index_block: BlockInfo,
}

struct BitmapFileIndex {
    footer: Footer,
    dictionary_blocks: Vec<DictionaryBlockMeta>,
}

impl BitmapFileIndex {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of_val(self)
            + self.dictionary_blocks.capacity() * std::mem::size_of::<DictionaryBlockMeta>()
            + self
                .dictionary_blocks
                .iter()
                .map(|b| b.first_key.capacity())
                .sum::<usize>()
    }
}

pub(crate) struct BitmapGlobalIndexReader {
    reader: Box<dyn FileRead>,
    index: Arc<BitmapFileIndex>,
    cache: Arc<IndexContentCache>,
    cache_key: Arc<str>,
}

/// A key comparator for this reader's `io::Result` signatures.
///
/// A dictionary key was written with the type the column had when the index was built,
/// so comparing it against a literal serialized from the column's current type can fail.
/// The failure is wrapped so the caller can tell it from a real I/O failure and give up
/// on the index rather than failing the query.
type IoKeyComparator<'a> = dyn Fn(&[u8], &[u8]) -> io::Result<Ordering> + Send + Sync + 'a;

fn io_key_comparator(
    data_type: &DataType,
) -> impl Fn(&[u8], &[u8]) -> io::Result<Ordering> + Send + Sync {
    let cmp = make_bitmap_key_comparator(data_type);
    move |left, right| cmp(left, right).map_err(key_comparison_io_error)
}

impl BitmapGlobalIndexReader {
    #[cfg(test)]
    pub(crate) async fn open(reader: Box<dyn FileRead>, file_size: u64) -> io::Result<Self> {
        let context = Arc::new(GlobalIndexCacheContext::new(usize::MAX, usize::MAX)).context();
        Self::open_with_context(reader, file_size, &context).await
    }

    pub(crate) async fn open_with_context(
        reader: Box<dyn FileRead>,
        file_size: u64,
        context: &IndexReadContext,
    ) -> io::Result<Self> {
        let cache = context.for_file(reader.as_ref(), file_size);
        let index = cache
            .metadata
            .get_or_try_insert_with(
                Some(IndexKey::File(Arc::clone(&cache.key))),
                cache.key.len(),
                || async {
                    let footer = read_footer(reader.as_ref(), file_size).await?;
                    let bytes =
                        read_compressible_block(reader.as_ref(), footer.index_block).await?;
                    Ok::<_, io::Error>(Arc::new(BitmapFileIndex {
                        footer,
                        dictionary_blocks: read_index_block(&bytes)?,
                    }))
                },
                BitmapFileIndex::retained_bytes,
            )
            .await?;
        Ok(Self {
            reader,
            index,
            cache: cache.content,
            cache_key: cache.key,
        })
    }

    pub(crate) async fn query(
        &self,
        op: PredicateOperator,
        literals: &[Datum],
        data_type: &DataType,
    ) -> io::Result<RoaringTreemap> {
        if is_floating_point(data_type) && is_bitmap_floating_residual_sensitive_op(op) {
            return self.is_not_null().await;
        }
        match op {
            PredicateOperator::IsNaN
            | PredicateOperator::BBoxIntersects
            | PredicateOperator::MatchAny
            | PredicateOperator::MatchAll => Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                format!("Bitmap index does not support {op}"),
            )),
            PredicateOperator::ArrayContains | PredicateOperator::Eq => {
                let key = serialize_bitmap_datum(&literals[0], data_type);
                self.equal(&key, data_type).await.map(Arc::unwrap_or_clone)
            }
            PredicateOperator::In | PredicateOperator::ArraysOverlap => {
                self.query_keys(literals, data_type, false).await
            }
            PredicateOperator::ArrayContainsAll => self.query_keys(literals, data_type, true).await,
            PredicateOperator::NotEq => {
                let mut result = self.is_not_null().await?;
                let key = serialize_bitmap_datum(&literals[0], data_type);
                result -= self.equal(&key, data_type).await?.as_ref();
                Ok(result)
            }
            PredicateOperator::NotIn => {
                let mut result = self.is_not_null().await?;
                result -= self.query_keys(literals, data_type, false).await?;
                Ok(result)
            }
            PredicateOperator::IsNull => self.is_null().await,
            PredicateOperator::IsNotNull => self.is_not_null().await,
            PredicateOperator::Lt | PredicateOperator::LtEq => {
                let key = serialize_bitmap_datum(&literals[0], data_type);
                let inclusive = op == PredicateOperator::LtEq;
                self.scan_dictionary(data_type, None, Some((&key, inclusive)))
                    .await
            }
            PredicateOperator::Gt | PredicateOperator::GtEq => {
                let key = serialize_bitmap_datum(&literals[0], data_type);
                let inclusive = op == PredicateOperator::GtEq;
                self.scan_dictionary(data_type, Some((&key, inclusive)), None)
                    .await
            }
            PredicateOperator::Between => {
                let from = serialize_bitmap_datum(&literals[0], data_type);
                let to = serialize_bitmap_datum(&literals[1], data_type);
                self.range_query(&from, &to, data_type, true, true).await
            }
            PredicateOperator::NotBetween => {
                let mut result = self.is_not_null().await?;
                let from = serialize_bitmap_datum(&literals[0], data_type);
                let to = serialize_bitmap_datum(&literals[1], data_type);
                let inside = self.range_query(&from, &to, data_type, true, true).await?;
                result -= inside;
                Ok(result)
            }
            PredicateOperator::StartsWith => {
                if !is_character_string(data_type) {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "Bitmap global index starts_with only supports string columns",
                    ));
                }
                let prefix = serialize_bitmap_datum(&literals[0], data_type);
                if prefix.is_empty() {
                    return self.is_not_null().await;
                }
                // Strings are sorted by their bytes, so the matches are adjacent.
                let upper = prefix_successor(&prefix);
                self.scan_dictionary(
                    data_type,
                    Some((&prefix, true)),
                    upper.as_deref().map(|key| (key, false)),
                )
                .await
            }
            PredicateOperator::EndsWith => {
                if !is_character_string(data_type) {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "Bitmap global index ends_with only supports string columns",
                    ));
                }
                let suffix = serialize_bitmap_datum(&literals[0], data_type);
                if suffix.is_empty() {
                    return self.is_not_null().await;
                }
                self.scan_serialized_dictionary(|candidate| Ok(candidate.ends_with(&suffix)))
                    .await
            }
            PredicateOperator::Contains => {
                if !is_character_string(data_type) {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "Bitmap global index contains only supports string columns",
                    ));
                }
                let needle = serialize_bitmap_datum(&literals[0], data_type);
                if needle.is_empty() {
                    return self.is_not_null().await;
                }
                self.scan_serialized_dictionary(|candidate| Ok(contains_bytes(candidate, &needle)))
                    .await
            }
            PredicateOperator::Like => {
                if !is_character_string(data_type) {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "Bitmap global index like only supports string columns",
                    ));
                }
                let pattern = string_literal(literals, op)?.to_string();
                self.scan_serialized_dictionary(|candidate| {
                    Ok(std::str::from_utf8(candidate)
                        .is_ok_and(|value| like_match(value, &pattern)))
                })
                .await
            }
        }
    }

    pub(crate) async fn range_query(
        &self,
        from: &[u8],
        to: &[u8],
        data_type: &DataType,
        from_inclusive: bool,
        to_inclusive: bool,
    ) -> io::Result<RoaringTreemap> {
        if is_floating_point(data_type) {
            return self.is_not_null().await;
        }
        self.scan_dictionary(
            data_type,
            Some((from, from_inclusive)),
            Some((to, to_inclusive)),
        )
        .await
    }

    pub(super) async fn is_null(&self) -> io::Result<RoaringTreemap> {
        self.read_bitmap(self.index.footer.null_rows_block)
            .await
            .map(Arc::unwrap_or_clone)
    }

    pub(super) async fn is_not_null(&self) -> io::Result<RoaringTreemap> {
        self.read_bitmap(self.index.footer.non_null_rows_block)
            .await
            .map(Arc::unwrap_or_clone)
    }

    async fn equal(&self, key: &[u8], data_type: &DataType) -> io::Result<Arc<RoaringTreemap>> {
        let cmp = io_key_comparator(data_type);
        let Some(meta) = self.find_dictionary_block_meta(key, &cmp)? else {
            return Ok(Arc::default());
        };
        let entries = self.read_dictionary_block(meta.block).await?;
        self.equal_in_block(&entries, key, &cmp).await
    }

    async fn equal_in_block(
        &self,
        entries: &[DictionaryEntry],
        key: &[u8],
        cmp: &IoKeyComparator<'_>,
    ) -> io::Result<Arc<RoaringTreemap>> {
        let mut low = 0;
        let mut high = entries.len();
        while low < high {
            let mid = low + (high - low) / 2;
            let entry = &entries[mid];
            match cmp(&entry.key, key)? {
                Ordering::Equal => return self.read_bitmap(entry.bitmap_block).await,
                Ordering::Greater => high = mid,
                Ordering::Less => low = mid + 1,
            }
        }
        Ok(Arc::default())
    }

    async fn query_keys(
        &self,
        literals: &[Datum],
        data_type: &DataType,
        match_all: bool,
    ) -> io::Result<RoaringTreemap> {
        let cmp = io_key_comparator(data_type);
        // Group by the actual dictionary block. Serialized key order can differ
        // from logical order, and the cache may be disabled or reject the block.
        let mut by_block = IndexMap::<BlockInfo, Vec<_>>::new();
        for literal in literals {
            let key = serialize_bitmap_datum(literal, data_type);
            match self.find_dictionary_block_meta(&key, &cmp)? {
                Some(meta) => by_block.entry(meta.block).or_default().push(key),
                None if match_all => return Ok(RoaringTreemap::new()),
                None => {}
            }
        }

        let mut result = None;
        for (block, mut keys) in by_block {
            keys.sort_unstable();
            keys.dedup();
            let entries = self.read_dictionary_block(block).await?;
            for key in keys {
                let rows = self.equal_in_block(&entries, &key, &cmp).await?;
                match &mut result {
                    None => result = Some(Arc::unwrap_or_clone(rows)),
                    Some(current) if match_all => *current &= rows.as_ref(),
                    Some(current) => *current |= rows.as_ref(),
                }
            }
        }
        Ok(result.unwrap_or_default())
    }

    async fn scan_dictionary(
        &self,
        data_type: &DataType,
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> io::Result<RoaringTreemap> {
        let cmp = io_key_comparator(data_type);
        if let (Some((from, from_inclusive)), Some((to, to_inclusive))) = (lower, upper) {
            match cmp(from, to)? {
                Ordering::Greater => return Ok(RoaringTreemap::new()),
                Ordering::Equal if !from_inclusive || !to_inclusive => {
                    return Ok(RoaringTreemap::new());
                }
                _ => {}
            }
        }

        let blocks = &self.index.dictionary_blocks;
        // A block covers [first_key, next_first_key). Even an exclusive lower
        // bound can match later entries in the block starting at that key.
        let start = match lower {
            Some((key, _)) => self
                .dictionary_block_end(key, true, &cmp)?
                .saturating_sub(1),
            None => 0,
        };
        let end = match upper {
            Some((key, inclusive)) => self.dictionary_block_end(key, inclusive, &cmp)?,
            None => blocks.len(),
        };
        self.scan_dictionary_blocks(&blocks[start..end], |candidate| {
            if let Some((key, inclusive)) = lower {
                let order = cmp(candidate, key)?;
                if order.is_lt() || (!inclusive && order.is_eq()) {
                    return Ok(false);
                }
            }
            if let Some((key, inclusive)) = upper {
                let order = cmp(candidate, key)?;
                return Ok(order.is_lt() || (inclusive && order.is_eq()));
            }
            Ok(true)
        })
        .await
    }

    async fn scan_serialized_dictionary(
        &self,
        predicate: impl Fn(&[u8]) -> io::Result<bool>,
    ) -> io::Result<RoaringTreemap> {
        self.scan_dictionary_blocks(&self.index.dictionary_blocks, predicate)
            .await
    }

    async fn scan_dictionary_blocks(
        &self,
        blocks: &[DictionaryBlockMeta],
        predicate: impl Fn(&[u8]) -> io::Result<bool>,
    ) -> io::Result<RoaringTreemap> {
        let mut result = RoaringTreemap::new();
        for block_meta in blocks {
            for entry in self.read_dictionary_block(block_meta.block).await?.iter() {
                if predicate(&entry.key)? {
                    result |= self.read_bitmap(entry.bitmap_block).await?.as_ref();
                }
            }
        }
        Ok(result)
    }

    fn find_dictionary_block_meta(
        &self,
        key: &[u8],
        compare: impl Fn(&[u8], &[u8]) -> io::Result<Ordering>,
    ) -> io::Result<Option<&DictionaryBlockMeta>> {
        let end = self.dictionary_block_end(key, true, compare)?;
        Ok(self.index.dictionary_blocks[..end].last())
    }

    /// Number of blocks whose first key is below the bound, including ties
    /// only for an inclusive bound. First keys are sorted in logical order.
    fn dictionary_block_end(
        &self,
        key: &[u8],
        inclusive: bool,
        compare: impl Fn(&[u8], &[u8]) -> io::Result<Ordering>,
    ) -> io::Result<usize> {
        let mut low = 0usize;
        let mut high = self.index.dictionary_blocks.len();
        while low < high {
            let mid = (low + high) / 2;
            let order = compare(&self.index.dictionary_blocks[mid].first_key, key)?;
            if order.is_lt() || (inclusive && order.is_eq()) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        Ok(low)
    }

    fn block_key(&self, block: BlockInfo) -> IndexKey {
        IndexKey::Block(Arc::clone(&self.cache_key), block.offset, block.length)
    }

    async fn read_dictionary_block(
        &self,
        block: BlockInfo,
    ) -> io::Result<Arc<Vec<DictionaryEntry>>> {
        self.cache
            .entries
            .get_or_try_insert_with(
                Some(self.block_key(block)),
                self.cache_key.len(),
                || self.load_dictionary_block(block),
                |entries| {
                    std::mem::size_of_val(entries)
                        + entries.capacity() * std::mem::size_of::<DictionaryEntry>()
                        + entries
                            .iter()
                            .map(|entry| entry.key.capacity())
                            .sum::<usize>()
                },
            )
            .await
    }

    async fn load_dictionary_block(
        &self,
        block: BlockInfo,
    ) -> io::Result<Arc<Vec<DictionaryEntry>>> {
        let bytes = read_compressible_block(self.reader.as_ref(), block).await?;
        let mut cursor = Cursor::new(bytes.as_slice());
        let entry_count = decode_var_int(&mut cursor)?;
        if entry_count < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Invalid bitmap dictionary entry count: {entry_count}"),
            ));
        }
        let mut entries = Vec::with_capacity(entry_count as usize);
        for _ in 0..entry_count {
            let key = read_key(&mut cursor)?;
            let offset = decode_var_long(&mut cursor)?;
            let length = decode_var_int(&mut cursor)?;
            entries.push(DictionaryEntry {
                key,
                bitmap_block: block_info(offset, length)?,
            });
        }
        Ok(Arc::new(entries))
    }

    // Borrow cached postings for set operations and copy only for owned results.
    async fn read_bitmap(&self, block: BlockInfo) -> io::Result<Arc<RoaringTreemap>> {
        self.cache
            .entries
            .get_or_try_insert_with(
                Some(self.block_key(block)),
                self.cache_key.len(),
                || async {
                    let bytes = self
                        .reader
                        .read(block.offset..block.offset + block.length as u64)
                        .await
                        .map_err(|e| io::Error::other(e.to_string()))?;
                    RoaringTreemap::deserialize_from(bytes.as_ref())
                        .map(Arc::new)
                        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
                },
                |rows| {
                    rows.bitmaps()
                        .fold(std::mem::size_of_val(rows), |total, (_, bitmap)| {
                            total.saturating_add(crate::common::roaring_bitmap_retained_bytes(
                                bitmap,
                            ))
                        })
                },
            )
            .await
    }
}

async fn read_footer(reader: &dyn FileRead, file_size: u64) -> io::Result<Footer> {
    if file_size < FOOTER_LENGTH as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid bitmap global index file size",
        ));
    }
    let bytes = reader
        .read(file_size - FOOTER_LENGTH as u64..file_size)
        .await
        .map_err(|e| io::Error::other(e.to_string()))?;

    let null_rows_block = block_info(read_i64_be(&bytes, 0)?, read_i32_be(&bytes, 8)?)?;
    let non_null_rows_block = block_info(read_i64_be(&bytes, 12)?, read_i32_be(&bytes, 20)?)?;
    let index_block = block_info(read_i64_be(&bytes, 24)?, read_i32_be(&bytes, 32)?)?;
    let value_count = read_i32_be(&bytes, 36)?;
    let version = read_i32_be(&bytes, 40)?;
    let magic = read_i32_be(&bytes, 44)?;

    if magic != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "File is not a bitmap global index file",
        ));
    }
    if version != VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unsupported bitmap global index file version: {version}"),
        ));
    }
    if value_count < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid bitmap value count",
        ));
    }

    Ok(Footer {
        null_rows_block,
        non_null_rows_block,
        index_block,
    })
}

fn read_index_block(bytes: &[u8]) -> io::Result<Vec<DictionaryBlockMeta>> {
    let mut cursor = Cursor::new(bytes);
    let block_count = decode_var_int(&mut cursor)?;
    if block_count < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid bitmap dictionary block count: {block_count}"),
        ));
    }
    let mut blocks = Vec::with_capacity(block_count as usize);
    for _ in 0..block_count {
        let first_key = read_key(&mut cursor)?;
        let offset = decode_var_long(&mut cursor)?;
        let length = decode_var_int(&mut cursor)?;
        blocks.push(DictionaryBlockMeta {
            first_key,
            block: block_info(offset, length)?,
        });
    }
    Ok(blocks)
}

async fn read_compressible_block(reader: &dyn FileRead, block: BlockInfo) -> io::Result<Vec<u8>> {
    if block.length > usize::MAX - BLOCK_TRAILER_LENGTH {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Bitmap block is too large",
        ));
    }
    let bytes = reader
        .read(block.offset..block.offset + (block.length + BLOCK_TRAILER_LENGTH) as u64)
        .await
        .map_err(|e| io::Error::other(e.to_string()))?;
    if bytes.len() != block.length + BLOCK_TRAILER_LENGTH {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid bitmap block length",
        ));
    }
    let block_bytes = &bytes[..block.length];
    let trailer = &bytes[block.length..block.length + BLOCK_TRAILER_LENGTH];
    let compression_type = BlockCompressionType::from_persistent_id(trailer[0])?;
    let expected_crc = u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]);
    let actual_crc = compute_crc32(block_bytes, compression_type);
    if expected_crc != actual_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Bitmap block CRC mismatch: expected 0x{expected_crc:08X}, got 0x{actual_crc:08X}"
            ),
        ));
    }

    decompress_block(block_bytes, compression_type)
}

fn read_key(input: &mut impl Read) -> io::Result<Vec<u8>> {
    let key_length = decode_var_int(input)?;
    if key_length < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Invalid bitmap key length: {key_length}"),
        ));
    }
    let mut key = vec![0; key_length as usize];
    input.read_exact(&mut key)?;
    Ok(key)
}

fn read_i64_be(bytes: &[u8], offset: usize) -> io::Result<i64> {
    let end = offset + 8;
    let value = bytes
        .get(offset..end)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Bitmap footer is truncated"))?;
    Ok(i64::from_be_bytes(value.try_into().unwrap()))
}

fn read_i32_be(bytes: &[u8], offset: usize) -> io::Result<i32> {
    let end = offset + 4;
    let value = bytes
        .get(offset..end)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Bitmap footer is truncated"))?;
    Ok(i32::from_be_bytes(value.try_into().unwrap()))
}

fn is_character_string(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Char(_) | DataType::VarChar(_))
}

fn is_floating_point(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Float(_) | DataType::Double(_))
}

fn string_literal(literals: &[Datum], op: PredicateOperator) -> io::Result<&str> {
    match literals.first() {
        Some(Datum::String(value)) => Ok(value),
        Some(other) => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Bitmap global index {op} requires a string literal, got {other}"),
        )),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Bitmap global index {op} requires one literal"),
        )),
    }
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

#[cfg(test)]
mod tests {
    impl BitmapGlobalIndexReader {
        pub(crate) async fn test_bitmap_bytes() -> Vec<u8> {
            write_bitmap_bytes(&DataType::Int(IntType::new()), &[(Datum::Int(42), 7)], 4096).await
        }

        pub(crate) fn test_content_pool(&self) -> (usize, usize) {
            (
                Arc::as_ptr(&self.cache) as usize,
                self.cache.entries.retained_bytes(),
            )
        }
    }

    use super::*;
    use crate::btree::compress_block;
    use crate::btree::test_util::{BytesFileRead, VecFileWrite};
    use crate::btree::var_len::encode_var_int;
    use crate::spec::{DoubleType, FloatType, IntType};
    use std::ops::Range;
    use std::sync::{Arc, Mutex};

    struct TrackingFileRead {
        bytes: Bytes,
        ranges: Arc<Mutex<Vec<Range<u64>>>>,
    }

    #[async_trait::async_trait]
    impl FileRead for TrackingFileRead {
        async fn read(&self, range: Range<u64>) -> crate::Result<Bytes> {
            self.ranges.lock().unwrap().push(range.clone());
            Ok(self.bytes.slice(range.start as usize..range.end as usize))
        }
    }

    #[tokio::test]
    async fn dense_bitmap_fits_content_budget_and_avoids_reread() {
        let ty = DataType::Int(IntType::new());
        let values = (0..65536i64)
            .step_by(2)
            .map(|i| (Datum::Int(42), i))
            .collect::<Vec<_>>();
        let bytes = write_bitmap_bytes(&ty, &values, 1 << 20).await;
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let cache = Arc::new(GlobalIndexCacheContext::new(32768, 32768));
        let reader = BitmapGlobalIndexReader::open_with_context(
            Box::new(TrackingFileRead {
                bytes: Bytes::from(bytes.clone()),
                ranges: ranges.clone(),
            }),
            bytes.len() as u64,
            &cache.context(),
        )
        .await
        .unwrap();
        let block = reader
            .read_dictionary_block(reader.index.dictionary_blocks[0].block)
            .await
            .unwrap()[0]
            .bitmap_block;
        let posting = reader.read_bitmap(block).await.unwrap();
        let (_, part) = posting.bitmaps().next().unwrap();
        let stats = part.statistics();
        let charged = crate::common::roaring_bitmap_retained_bytes(part);
        assert_eq!(stats.n_bitset_containers, 1);
        assert!((8192..9000).contains(&charged));
        assert_eq!(posting.len(), 32768);
        ranges.lock().unwrap().clear();
        let again = reader
            .query(PredicateOperator::Eq, &[Datum::Int(42)], &ty)
            .await
            .unwrap();
        assert_eq!(again.len(), 32768);
        assert!(
            ranges.lock().unwrap().is_empty(),
            "an 8 KiB bitmap was reread with a 32 KiB budget"
        );
    }

    async fn write_bitmap_bytes(
        data_type: &DataType,
        values: &[(Datum, i64)],
        dictionary_block_size: usize,
    ) -> Vec<u8> {
        let output = VecFileWrite::new();
        let captured = output.clone();
        let mut writer = BitmapGlobalIndexWriter::new(
            Box::new(output),
            dictionary_block_size,
            BlockCompressionType::None,
            make_bitmap_key_comparator(data_type),
        );
        for (value, row_id) in values {
            let key = serialize_bitmap_datum(value, data_type);
            writer.write(Some(&key), *row_id).unwrap();
        }
        writer.finish().await.unwrap();
        captured.to_vec()
    }

    async fn write_and_read_entries(
        data_type: &DataType,
        values: &[(Datum, i64)],
    ) -> (BitmapGlobalIndexReader, Vec<DictionaryEntry>) {
        let bytes = write_bitmap_bytes(data_type, values, 1 << 20).await;
        let reader = BitmapGlobalIndexReader::open(
            Box::new(BytesFileRead(Bytes::from(bytes.clone()))),
            bytes.len() as u64,
        )
        .await
        .unwrap();
        let mut entries = Vec::new();
        for block in &reader.index.dictionary_blocks {
            entries.extend(
                reader
                    .read_dictionary_block(block.block)
                    .await
                    .unwrap()
                    .iter()
                    .cloned(),
            );
        }
        (reader, entries)
    }

    fn java_codec_envelope(compressed: &[u8], original_len: usize) -> Vec<u8> {
        let mut encoded = Vec::with_capacity(8 + compressed.len());
        encoded.extend_from_slice(&i32::try_from(compressed.len()).unwrap().to_le_bytes());
        encoded.extend_from_slice(&i32::try_from(original_len).unwrap().to_le_bytes());
        encoded.extend_from_slice(compressed);
        encoded
    }

    #[tokio::test]
    async fn test_decode_java_lz4_and_lzo_bitmap_blocks() {
        use base64::Engine;

        let original = b"java-compatible multivalue bitmap block".repeat(16);

        let lz4 = lz4_flex::block::compress(&original);
        let mut lz4_block = Vec::new();
        encode_var_int(&mut lz4_block, i32::try_from(original.len()).unwrap()).unwrap();
        lz4_block.extend_from_slice(&java_codec_envelope(&lz4, original.len()));
        assert_eq!(
            decompress_block(&lz4_block, BlockCompressionType::Lz4).unwrap(),
            original
        );

        // Produced by Airlift 2.0.3 `LzoCompressor`, the implementation used
        // by Java Paimon. Keep this as a cross-language golden rather than a
        // Rust self-roundtrip.
        let lzo = base64::engine::general_purpose::STANDARD
            .decode("OGphdmEtY29tcGF0aWJsZSBtdWx0aXZhbHVlIGJpdG1hcCBibG9jayAAACWYAAJibG9jaxEAAA==")
            .unwrap();
        let mut lzo_block = Vec::new();
        encode_var_int(&mut lzo_block, i32::try_from(original.len()).unwrap()).unwrap();
        lzo_block.extend_from_slice(&java_codec_envelope(&lzo, original.len()));
        assert_eq!(
            decompress_block(&lzo_block, BlockCompressionType::Lzo).unwrap(),
            original
        );

        let mut block = Vec::new();
        encode_var_int(&mut block, i32::try_from(original.len()).unwrap()).unwrap();
        block.extend_from_slice(&java_codec_envelope(&lzo, original.len()));
        let block_len = block.len();
        let crc = compute_crc32(&block, BlockCompressionType::Lzo);
        block.push(BlockCompressionType::Lzo as u8);
        block.extend_from_slice(&crc.to_le_bytes());
        assert_eq!(
            read_compressible_block(
                &BytesFileRead(Bytes::from(block)),
                BlockInfo {
                    offset: 0,
                    length: block_len,
                },
            )
            .await
            .unwrap(),
            original
        );
    }

    #[tokio::test]
    async fn test_encode_supported_java_bitmap_compressions() {
        let original = b"java-compatible multivalue bitmap block".repeat(64);
        for (compression_type, compression_level) in [
            (BlockCompressionType::Zstd, 7),
            (BlockCompressionType::Lz4, 1),
            (BlockCompressionType::Lzo, 1),
        ] {
            let (encoded, actual_type) =
                compress_block(&original, compression_type, compression_level).unwrap();
            assert_eq!(actual_type, compression_type);

            let block_length = encoded.len();
            let crc = compute_crc32(encoded.as_ref(), actual_type);
            let mut stored = encoded.into_owned();
            stored.push(actual_type as u8);
            stored.extend_from_slice(&crc.to_le_bytes());
            let decoded = read_compressible_block(
                &BytesFileRead(Bytes::from(stored)),
                BlockInfo {
                    offset: 0,
                    length: block_length,
                },
            )
            .await
            .unwrap();
            assert_eq!(decoded, original, "{compression_type:?}");
        }
    }

    #[tokio::test]
    async fn equal_in_block_bounds_comparisons_for_hits_and_misses() {
        use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

        let ty = DataType::Int(IntType::new());
        // Even keys leave gaps, and their little-endian bytes are not in logical order.
        let values = (0..1024)
            .map(|row| (Datum::Int(2 * row - 1024), i64::from(row)))
            .collect::<Vec<_>>();
        let (reader, entries) = write_and_read_entries(&ty, &values).await;
        assert_eq!(reader.index.dictionary_blocks.len(), 1);
        let cmp = io_key_comparator(&ty);
        for (key, expected) in [
            (-1025_i32, vec![]),
            (-1024, vec![0]),
            (-1, vec![]),
            (0, vec![512]),
            (1022, vec![1023]),
            (1023, vec![]),
        ] {
            let comparisons = AtomicU32::new(0);
            let rows = reader
                .equal_in_block(&entries, &key.to_le_bytes(), &|left, right| {
                    comparisons.fetch_add(1, Relaxed);
                    cmp(left, right)
                })
                .await
                .unwrap();
            assert_eq!(rows.iter().collect::<Vec<_>>(), expected, "key {key}");
            let count = comparisons.load(Relaxed);
            assert!(
                count <= entries.len().ilog2() + 1,
                "key {key} took {count} comparisons"
            );
        }
    }

    #[tokio::test]
    async fn equal_in_block_propagates_key_comparison_failure() {
        let ty = DataType::Int(IntType::new());
        let (reader, entries) = write_and_read_entries(&ty, &[(Datum::Int(1), 0)]).await;
        let cmp = io_key_comparator(&DataType::BigInt(crate::spec::BigIntType::new()));
        let error = reader
            .equal_in_block(&entries, &1_i64.to_le_bytes(), &cmp)
            .await
            .unwrap_err();
        assert!(crate::btree::key_serde::is_key_comparison_failure(&error));
    }

    #[tokio::test]
    async fn exact_predicates_use_logical_order_within_one_block() {
        let ty = DataType::Int(IntType::new());
        let values = [
            (Datum::Int(-1), 0),
            (Datum::Int(1), 1),
            (Datum::Int(256), 2),
        ];
        let (reader, _) = write_and_read_entries(&ty, &values).await;
        let single = [Datum::Int(256)];
        let multiple = [256, -1, 2, 256].map(Datum::Int);
        for (op, keys, expected) in [
            (PredicateOperator::Eq, single.as_slice(), vec![2]),
            (PredicateOperator::NotEq, &single, vec![0, 1]),
            (PredicateOperator::ArrayContains, &single, vec![2]),
            (PredicateOperator::In, &multiple, vec![0, 2]),
            (PredicateOperator::NotIn, &multiple, vec![1]),
            (PredicateOperator::ArraysOverlap, &multiple, vec![0, 2]),
            (PredicateOperator::ArrayContainsAll, &multiple, vec![]),
        ] {
            let rows = reader.query(op, keys, &ty).await.unwrap();
            assert_eq!(rows.iter().collect::<Vec<_>>(), expected, "{op}");
        }
    }

    #[tokio::test]
    async fn test_multivalue_queries_reuse_dictionary_and_immutable_postings() {
        let data_type = DataType::Int(IntType::new());
        let values = [(Datum::Int(1), 0), (Datum::Int(2), 1), (Datum::Int(3), 2)];
        let bytes = write_bitmap_bytes(&data_type, &values, 1 << 20).await;
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let reader = BitmapGlobalIndexReader::open(
            Box::new(TrackingFileRead {
                bytes: Bytes::from(bytes.clone()),
                ranges: Arc::clone(&ranges),
            }),
            bytes.len() as u64,
        )
        .await
        .unwrap();
        assert_eq!(reader.index.dictionary_blocks.len(), 1);
        let dictionary = reader.index.dictionary_blocks[0].block;
        let dictionary_range = dictionary.offset
            ..dictionary.offset + (dictionary.length + BLOCK_TRAILER_LENGTH) as u64;

        ranges.lock().unwrap().clear();
        let overlap = reader
            .query(
                PredicateOperator::ArraysOverlap,
                &[Datum::Int(1), Datum::Int(2), Datum::Int(3)],
                &data_type,
            )
            .await
            .unwrap();
        assert_eq!(overlap.iter().collect::<Vec<_>>(), vec![0, 1, 2]);
        assert_eq!(
            ranges
                .lock()
                .unwrap()
                .iter()
                .filter(|range| **range == dictionary_range)
                .count(),
            1,
            "all overlap literals in the same block should share one dictionary read"
        );

        ranges.lock().unwrap().clear();
        let contains_all = reader
            .query(
                PredicateOperator::ArrayContainsAll,
                &[Datum::Int(1), Datum::Int(2), Datum::Int(3)],
                &data_type,
            )
            .await
            .unwrap();
        assert!(contains_all.is_empty());
        // The intersection must leave the cached first posting intact.
        let again = reader
            .query(PredicateOperator::Eq, &[Datum::Int(1)], &data_type)
            .await
            .unwrap();
        assert_eq!(again.iter().collect::<Vec<_>>(), vec![0]);
        assert!(
            ranges.lock().unwrap().is_empty(),
            "both predicates should reuse the dictionary and all postings"
        );
    }

    #[tokio::test]
    async fn multi_key_predicates_read_each_dictionary_once_without_cache_admission() {
        let ty = DataType::Int(IntType::new());
        // Little-endian byte order interleaves keys from the two logical blocks.
        let values = [
            (Datum::Int(1), 0),
            (Datum::Int(2), 0),
            (Datum::Int(2), 1),
            (Datum::Int(257), 0),
            (Datum::Int(257), 2),
            (Datum::Int(258), 0),
            (Datum::Int(258), 3),
        ];
        let bytes = Bytes::from(write_bitmap_bytes(&ty, &values, 18).await);
        let keys = [258, 1, 257, 2, 1].map(Datum::Int);
        for budget in [0, 256] {
            let context = Arc::new(GlobalIndexCacheContext::new(1024, budget)).context();
            let ranges = Arc::new(Mutex::new(Vec::new()));
            let reader = BitmapGlobalIndexReader::open_with_context(
                Box::new(TrackingFileRead {
                    bytes: bytes.clone(),
                    ranges: Arc::clone(&ranges),
                }),
                bytes.len() as u64,
                &context,
            )
            .await
            .unwrap();
            assert_eq!(reader.index.dictionary_blocks.len(), 2);
            for (op, expected) in [
                (PredicateOperator::In, vec![0, 1, 2, 3]),
                (PredicateOperator::NotIn, vec![]),
                (PredicateOperator::ArraysOverlap, vec![0, 1, 2, 3]),
                (PredicateOperator::ArrayContainsAll, vec![0]),
            ] {
                ranges.lock().unwrap().clear();
                let rows = reader.query(op, &keys, &ty).await.unwrap();
                assert_eq!(rows.iter().collect::<Vec<_>>(), expected);
                let reads = ranges.lock().unwrap();
                for meta in &reader.index.dictionary_blocks {
                    let offset = meta.block.offset;
                    assert_eq!(
                        reads.iter().filter(|range| range.start == offset).count(),
                        1,
                        "{op} with budget {budget}"
                    );
                }
            }
        }
    }

    async fn open_tracked_bitmap(
        bytes: Vec<u8>,
        content_budget: usize,
    ) -> (BitmapGlobalIndexReader, Arc<Mutex<Vec<Range<u64>>>>) {
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let context = Arc::new(GlobalIndexCacheContext::new(1024, content_budget)).context();
        let size = bytes.len() as u64;
        let reader = BitmapGlobalIndexReader::open_with_context(
            Box::new(TrackingFileRead {
                bytes: Bytes::from(bytes),
                ranges: Arc::clone(&ranges),
            }),
            size,
            &context,
        )
        .await
        .unwrap();
        ranges.lock().unwrap().clear();
        (reader, ranges)
    }

    #[tokio::test]
    async fn ordered_predicates_read_only_intersecting_dictionary_blocks() {
        use PredicateOperator::{Between, Gt, GtEq, Lt, LtEq, NotBetween};

        let ty = DataType::Int(IntType::new());
        // Two keys per block. In little-endian byte order 256 sorts before 1.
        let keys = [-300, -256, -9, -1, 1, 2, 256, 257];
        let values = keys
            .iter()
            .enumerate()
            .map(|(id, &key)| (Datum::Int(key), id as i64))
            .collect::<Vec<_>>();
        let bytes = write_bitmap_bytes(&ty, &values, 18).await;
        let (reader, ranges) = open_tracked_bitmap(bytes, 0).await;
        let blocks = &reader.index.dictionary_blocks;
        assert_eq!(blocks.len(), 4);
        let blocks_read = || {
            ranges
                .lock()
                .unwrap()
                .drain(..)
                .filter_map(|read| blocks.iter().position(|m| m.block.offset == read.start))
                .collect::<Vec<_>>()
        };

        for (op, literals, expected_rows, expected_blocks) in [
            (Lt, vec![-9], vec![0, 1], vec![0]),
            (LtEq, vec![-9], vec![0, 1, 2], vec![0, 1]),
            (Gt, vec![1], vec![5, 6, 7], vec![2, 3]),
            (GtEq, vec![256], vec![6, 7], vec![3]),
            (Lt, vec![-300], vec![], vec![]),
            (Between, vec![-1, 2], vec![3, 4, 5], vec![1, 2]),
            (NotBetween, vec![1, 2], vec![0, 1, 2, 3, 6, 7], vec![2]),
            (Between, vec![2, 1], vec![], vec![]),
        ] {
            let literals = literals.into_iter().map(Datum::Int).collect::<Vec<_>>();
            let rows = reader.query(op, &literals, &ty).await.unwrap();
            assert_eq!(
                rows.iter().collect::<Vec<_>>(),
                expected_rows,
                "{op} {literals:?}"
            );
            assert_eq!(blocks_read(), expected_blocks, "{op} {literals:?}");
        }

        for (lo, hi, include_lo, include_hi, expected_blocks) in [
            (-9, 1, false, false, vec![1]),
            (-9, 1, true, true, vec![1, 2]),
            (-5, 256, true, false, vec![1, 2]),
            (1, 256, false, true, vec![2, 3]),
            (1, 2, true, false, vec![2]),
            (2, 2, true, true, vec![2]),
            (2, 2, true, false, vec![]),
            (2, 2, false, true, vec![]),
            (-400, -301, true, true, vec![]),
            (-400, 300, true, true, vec![0, 1, 2, 3]),
        ] {
            let from = serialize_bitmap_datum(&Datum::Int(lo), &ty);
            let to = serialize_bitmap_datum(&Datum::Int(hi), &ty);
            let rows = reader
                .range_query(&from, &to, &ty, include_lo, include_hi)
                .await
                .unwrap();
            let expected = keys
                .iter()
                .enumerate()
                .filter(|&(_, &key)| {
                    (key > lo || include_lo && key == lo) && (key < hi || include_hi && key == hi)
                })
                .map(|(id, _)| id as u64)
                .collect::<Vec<_>>();
            assert_eq!(rows.iter().collect::<Vec<_>>(), expected, "{lo}..{hi}");
            assert_eq!(blocks_read(), expected_blocks, "{lo}..{hi}");
        }
    }

    #[tokio::test]
    async fn starts_with_reads_only_dictionary_blocks_with_the_prefix() {
        let ty = DataType::VarChar(crate::spec::VarCharType::string_type());
        // One key per block.
        let keys = ["a", "ab", "aba", "abb", "ac", "b", "é", "éa", "한", "한글"];
        let values = keys
            .iter()
            .enumerate()
            .map(|(id, key)| (Datum::String(key.to_string()), id as i64))
            .collect::<Vec<_>>();
        let bytes = write_bitmap_bytes(&ty, &values, 1).await;
        let (reader, ranges) = open_tracked_bitmap(bytes, 0).await;
        let blocks = &reader.index.dictionary_blocks;

        for (prefix, expected_blocks) in [
            ("a", vec![0, 1, 2, 3, 4]),
            ("ab", vec![1, 2, 3]),
            ("abb", vec![3]),
            ("é", vec![6, 7]),
            ("한글", vec![9]),
            // The block before the prefix is read when no key equals the prefix.
            ("abc", vec![3]),
            ("z", vec![5]),
            ("힣", vec![9]),
            ("A", vec![]),
        ] {
            let rows = reader
                .query(
                    PredicateOperator::StartsWith,
                    &[Datum::String(prefix.to_string())],
                    &ty,
                )
                .await
                .unwrap();
            let expected = keys
                .iter()
                .enumerate()
                .filter(|(_, key)| key.starts_with(prefix))
                .map(|(id, _)| id as u64)
                .collect::<Vec<_>>();
            assert_eq!(rows.iter().collect::<Vec<_>>(), expected, "{prefix}");
            let blocks_read = ranges
                .lock()
                .unwrap()
                .drain(..)
                .filter_map(|read| blocks.iter().position(|m| m.block.offset == read.start))
                .collect::<Vec<_>>();
            assert_eq!(blocks_read, expected_blocks, "{prefix}");
        }
    }

    #[tokio::test]
    async fn range_query_reuses_cached_blocks_and_postings() {
        let ty = DataType::Int(IntType::new());
        let values = [(Datum::Int(1), 0), (Datum::Int(2), 1), (Datum::Int(256), 2)];
        let bytes = write_bitmap_bytes(&ty, &values, 1).await;
        let (reader, ranges) = open_tracked_bitmap(bytes, usize::MAX).await;
        let expected = reader
            .query(PredicateOperator::In, &[Datum::Int(1), Datum::Int(2)], &ty)
            .await
            .unwrap();
        ranges.lock().unwrap().clear();
        let rows = reader
            .range_query(&1i32.to_le_bytes(), &256i32.to_le_bytes(), &ty, true, false)
            .await
            .unwrap();
        assert_eq!(rows, expected);
        assert!(ranges.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn range_lookup_reports_incompatible_dictionary_keys_before_reading_blocks() {
        let bytes = BitmapGlobalIndexReader::test_bitmap_bytes().await;
        let (reader, ranges) = open_tracked_bitmap(bytes, 0).await;
        let widened = DataType::BigInt(crate::spec::BigIntType::new());
        let error = reader
            .query(PredicateOperator::Lt, &[Datum::Long(42)], &widened)
            .await
            .unwrap_err();
        assert!(crate::btree::key_serde::is_key_comparison_failure(&error));
        assert!(ranges.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn multi_key_predicates_handle_missing_and_empty_keys() {
        let ty = DataType::Int(IntType::new());
        let values = [(Datum::Int(1), 0), (Datum::Int(3), 1)];
        let (reader, _) = write_and_read_entries(&ty, &values).await;
        for missing in [0, 2] {
            let literals = [Datum::Int(1), Datum::Int(missing)];
            for (op, expected) in [
                (PredicateOperator::In, vec![0]),
                (PredicateOperator::NotIn, vec![1]),
                (PredicateOperator::ArraysOverlap, vec![0]),
                (PredicateOperator::ArrayContainsAll, vec![]),
            ] {
                let rows = reader.query(op, &literals, &ty).await.unwrap();
                assert_eq!(rows.iter().collect::<Vec<_>>(), expected, "{op}");
            }
        }
        for (op, expected) in [
            (PredicateOperator::In, vec![]),
            (PredicateOperator::NotIn, vec![0, 1]),
            (PredicateOperator::ArraysOverlap, vec![]),
            (PredicateOperator::ArrayContainsAll, vec![]),
        ] {
            let rows = reader.query(op, &[], &ty).await.unwrap();
            assert_eq!(rows.iter().collect::<Vec<_>>(), expected, "{op}");
        }
    }

    #[tokio::test]
    async fn test_multivalue_writer_keeps_empty_source_coverage() {
        let data_type = DataType::Int(IntType::new());
        let output = VecFileWrite::new();
        let captured = output.clone();
        let writer = BitmapGlobalIndexWriter::new(
            Box::new(output),
            1 << 20,
            BlockCompressionType::None,
            make_bitmap_key_comparator(&data_type),
        );

        let result = writer.finish_with_source_row_count(4).await.unwrap();
        assert_eq!(result.row_count, 4);
        assert_eq!(result.meta.first_key, None);
        assert_eq!(result.meta.last_key, None);
        assert!(!result.meta.has_nulls);

        let bytes = captured.to_vec();
        let reader = BitmapGlobalIndexReader::open(
            Box::new(BytesFileRead(Bytes::from(bytes.clone()))),
            bytes.len() as u64,
        )
        .await
        .unwrap();
        let rows = reader
            .query(
                PredicateOperator::ArrayContains,
                &[Datum::Int(10)],
                &data_type,
            )
            .await
            .unwrap();
        assert!(rows.is_empty());
    }

    #[test]
    fn test_bitmap_floating_residual_sensitive_operator_set() {
        for op in [
            PredicateOperator::NotEq,
            PredicateOperator::NotIn,
            PredicateOperator::Lt,
            PredicateOperator::LtEq,
            PredicateOperator::Gt,
            PredicateOperator::GtEq,
            PredicateOperator::Between,
            PredicateOperator::NotBetween,
        ] {
            assert!(is_bitmap_floating_residual_sensitive_op(op), "{op}");
        }
        for op in [
            PredicateOperator::Eq,
            PredicateOperator::In,
            PredicateOperator::IsNull,
            PredicateOperator::IsNotNull,
            PredicateOperator::StartsWith,
            PredicateOperator::EndsWith,
            PredicateOperator::Contains,
            PredicateOperator::Like,
        ] {
            assert!(!is_bitmap_floating_residual_sensitive_op(op), "{op}");
        }
    }

    #[tokio::test]
    async fn test_writer_orders_numeric_keys_logically() {
        let data_type = DataType::Int(IntType::new());
        let output = VecFileWrite::new();
        let captured = output.clone();
        let mut writer = BitmapGlobalIndexWriter::new(
            Box::new(output),
            1 << 20,
            BlockCompressionType::None,
            make_bitmap_key_comparator(&data_type),
        );

        writer.write(None, 5).unwrap();
        for (value, row_id) in [(-1i32, 0), (0, 1), (0, 2), (1, 3), (256, 4)] {
            writer.write(Some(&value.to_le_bytes()), row_id).unwrap();
        }
        writer.finish().await.unwrap();

        let bytes = captured.to_vec();
        let reader = BitmapGlobalIndexReader::open(
            Box::new(BytesFileRead(Bytes::from(bytes.clone()))),
            bytes.len() as u64,
        )
        .await
        .unwrap();
        assert_eq!(reader.index.dictionary_blocks.len(), 1);
        let keys = reader
            .read_dictionary_block(reader.index.dictionary_blocks[0].block)
            .await
            .unwrap()
            .iter()
            .map(|entry| i32::from_le_bytes(entry.key.as_slice().try_into().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(keys, vec![-1, 0, 1, 256]);
    }

    #[tokio::test]
    async fn test_writer_orders_and_canonicalizes_float_keys_like_java() {
        let data_type = DataType::Float(FloatType::new());
        let values = [
            (Datum::Float(f32::from_bits(0xffc0_0001)), 0),
            (Datum::Float(-1.0), 1),
            (Datum::Float(-0.0), 2),
            (Datum::Float(0.0), 3),
            (Datum::Float(1.0), 4),
            (Datum::Float(f32::from_bits(0x7fc0_0010)), 5),
            (Datum::Float(f32::from_bits(0x7fff_1234)), 6),
        ];
        let (reader, entries) = write_and_read_entries(&data_type, &values).await;

        let key_bits = entries
            .iter()
            .map(|entry| u32::from_le_bytes(entry.key.as_slice().try_into().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(
            key_bits,
            vec![
                (-1.0f32).to_bits(),
                (-0.0f32).to_bits(),
                0.0f32.to_bits(),
                1.0f32.to_bits(),
                0x7fc0_0000,
            ]
        );
        let nan_rows = reader
            .read_bitmap(entries.last().unwrap().bitmap_block)
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(nan_rows, vec![0, 5, 6]);
    }

    #[tokio::test]
    async fn test_writer_orders_and_canonicalizes_double_keys_like_java() {
        let data_type = DataType::Double(DoubleType::new());
        let values = [
            (Datum::Double(f64::from_bits(0xfff8_0000_0000_0001)), 0),
            (Datum::Double(-1.0), 1),
            (Datum::Double(-0.0), 2),
            (Datum::Double(0.0), 3),
            (Datum::Double(1.0), 4),
            (Datum::Double(f64::from_bits(0x7ff8_0000_0000_0010)), 5),
            (Datum::Double(f64::from_bits(0x7fff_1234_5678_9abc)), 6),
        ];
        let (reader, entries) = write_and_read_entries(&data_type, &values).await;

        let key_bits = entries
            .iter()
            .map(|entry| u64::from_le_bytes(entry.key.as_slice().try_into().unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(
            key_bits,
            vec![
                (-1.0f64).to_bits(),
                (-0.0f64).to_bits(),
                0.0f64.to_bits(),
                1.0f64.to_bits(),
                0x7ff8_0000_0000_0000,
            ]
        );
        let nan_rows = reader
            .read_bitmap(entries.last().unwrap().bitmap_block)
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(nan_rows, vec![0, 5, 6]);
    }

    async fn assert_eq_and_in_read_only_logical_candidate_block(
        data_type: DataType,
        negative_nan: Datum,
        positive_nan: Datum,
        canonical_nan: Datum,
        negative_one: Datum,
        zero: Datum,
        one: Datum,
    ) {
        let values = [
            (negative_nan.clone(), 0),
            (positive_nan.clone(), 1),
            (canonical_nan.clone(), 2),
            (negative_one.clone(), 3),
            (zero, 4),
            (one, 5),
        ];
        let bytes = write_bitmap_bytes(&data_type, &values, 1).await;
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let reader = BitmapGlobalIndexReader::open(
            Box::new(TrackingFileRead {
                bytes: Bytes::from(bytes.clone()),
                ranges: Arc::clone(&ranges),
            }),
            bytes.len() as u64,
        )
        .await
        .unwrap();
        assert!(reader.index.dictionary_blocks.len() > 1);

        let cases = [
            (PredicateOperator::Eq, vec![negative_nan], vec![0, 1, 2]),
            (
                PredicateOperator::In,
                vec![positive_nan, canonical_nan],
                vec![0, 1, 2],
            ),
            (PredicateOperator::Eq, vec![negative_one], vec![3]),
        ];
        let mut seen = std::collections::HashSet::new();
        for (op, literals, expected) in cases {
            let key = serialize_bitmap_datum(&literals[0], &data_type);
            let cmp = io_key_comparator(&data_type);
            let expected_block = reader
                .find_dictionary_block_meta(&key, cmp)
                .unwrap()
                .unwrap()
                .block;
            let was_cached = !seen.insert(expected_block);
            ranges.lock().unwrap().clear();

            let actual = reader
                .query(op, &literals, &data_type)
                .await
                .unwrap()
                .iter()
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "{data_type:?}: {op}");

            let actual_ranges = ranges.lock().unwrap().clone();
            assert_eq!(
                actual_ranges.len(),
                if was_cached { 0 } else { 2 },
                "{data_type:?}: {op}"
            );
            if !was_cached {
                assert_eq!(
                    actual_ranges[0],
                    expected_block.offset
                        ..expected_block.offset
                            + (expected_block.length + BLOCK_TRAILER_LENGTH) as u64,
                    "{data_type:?}: {op}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_eq_and_in_read_only_logical_candidate_block() {
        assert_eq_and_in_read_only_logical_candidate_block(
            DataType::Float(FloatType::new()),
            Datum::Float(f32::from_bits(0xffc0_0001)),
            Datum::Float(f32::from_bits(0x7fc0_0010)),
            Datum::Float(f32::NAN),
            Datum::Float(-1.0),
            Datum::Float(0.0),
            Datum::Float(1.0),
        )
        .await;
        assert_eq_and_in_read_only_logical_candidate_block(
            DataType::Double(DoubleType::new()),
            Datum::Double(f64::from_bits(0xfff8_0000_0000_0001)),
            Datum::Double(f64::from_bits(0x7ff8_0000_0000_0010)),
            Datum::Double(f64::NAN),
            Datum::Double(-1.0),
            Datum::Double(0.0),
            Datum::Double(1.0),
        )
        .await;
    }

    async fn assert_floating_residual_sensitive_ops_return_all_non_null_candidates(
        data_type: DataType,
        negative_nan: Datum,
        zero: Datum,
        one: Datum,
    ) {
        let output = VecFileWrite::new();
        let captured = output.clone();
        let mut writer = BitmapGlobalIndexWriter::new(
            Box::new(output),
            1,
            BlockCompressionType::None,
            make_bitmap_key_comparator(&data_type),
        );
        for (row_id, value) in [&negative_nan, &zero, &one].into_iter().enumerate() {
            let key = serialize_bitmap_datum(value, &data_type);
            writer.write(Some(&key), row_id as i64).unwrap();
        }
        writer.write(None, 3).unwrap();
        writer.finish().await.unwrap();

        let bytes = captured.to_vec();
        let reader = BitmapGlobalIndexReader::open(
            Box::new(BytesFileRead(Bytes::from(bytes.clone()))),
            bytes.len() as u64,
        )
        .await
        .unwrap();
        let expected = vec![0, 1, 2];
        let cases = [
            (PredicateOperator::NotEq, vec![negative_nan.clone()]),
            (
                PredicateOperator::NotIn,
                vec![negative_nan.clone(), zero.clone()],
            ),
            (PredicateOperator::Lt, vec![zero.clone()]),
            (PredicateOperator::LtEq, vec![zero.clone()]),
            (PredicateOperator::Gt, vec![negative_nan.clone()]),
            (PredicateOperator::GtEq, vec![negative_nan.clone()]),
            (
                PredicateOperator::Between,
                vec![negative_nan.clone(), zero.clone()],
            ),
            (
                PredicateOperator::NotBetween,
                vec![negative_nan.clone(), zero.clone()],
            ),
        ];
        for (op, literals) in cases {
            let actual = reader
                .query(op, &literals, &data_type)
                .await
                .unwrap()
                .iter()
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "{data_type:?}: {op}");
        }

        let direct_cases = [
            (PredicateOperator::Eq, vec![negative_nan.clone()], vec![0]),
            (
                PredicateOperator::In,
                vec![negative_nan.clone(), zero.clone()],
                vec![0, 1],
            ),
            (PredicateOperator::Eq, vec![zero.clone()], vec![1]),
            (
                PredicateOperator::In,
                vec![zero.clone(), one.clone()],
                vec![1, 2],
            ),
        ];
        for (op, literals, expected) in direct_cases {
            let actual = reader
                .query(op, &literals, &data_type)
                .await
                .unwrap()
                .iter()
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "{data_type:?}: direct {op}");
        }

        let from = serialize_bitmap_datum(&negative_nan, &data_type);
        let to = serialize_bitmap_datum(&zero, &data_type);
        let actual = reader
            .range_query(&from, &to, &data_type, true, true)
            .await
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "{data_type:?}: combined range");
    }

    #[tokio::test]
    async fn test_floating_residual_sensitive_ops_return_all_non_null_candidates() {
        assert_floating_residual_sensitive_ops_return_all_non_null_candidates(
            DataType::Float(FloatType::new()),
            Datum::Float(f32::from_bits(0xffc0_0001)),
            Datum::Float(0.0),
            Datum::Float(1.0),
        )
        .await;
        assert_floating_residual_sensitive_ops_return_all_non_null_candidates(
            DataType::Double(DoubleType::new()),
            Datum::Double(f64::from_bits(0xfff8_0000_0000_0001)),
            Datum::Double(0.0),
            Datum::Double(1.0),
        )
        .await;
    }
}
