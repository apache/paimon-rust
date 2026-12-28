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

//! SST block infrastructure compatible with Java Paimon's sst package.
//!
//! Block layout:
//! ```text
//!     +---------------+
//!     | Block Trailer |  (5 bytes: 1 byte compression type + 4 bytes CRC32)
//!     +---------------+
//!     |  Block Data   |
//!     +---------------+--------------------------------+----+
//!     | key len | key bytes | value len | value bytes  |    |
//!     +------------------------------------------------+    |
//!     | key len | key bytes | value len | value bytes  |    +-> Key-Value pairs
//!     +------------------------------------------------+    |
//!     |                  ... ...                       |    |
//!     +------------------------------------------------+----+
//!     | entry pos | entry pos |     ...    | entry pos |    +-> optional, for unaligned block
//!     +------------------------------------------------+----+
//!     |   entry num  /  entry size   |   aligned type  |
//!     +------------------------------------------------+
//! ```

use crate::btree::var_len::{
    decode_var_int, decode_var_int_from_slice, encode_var_int, encode_var_int_to_slice,
};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::io::{self, Cursor, Read, Write};

/// Block compression type, compatible with Java's BlockCompressionType.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum BlockCompressionType {
    None = 0,
    Zstd = 1,
    Lz4 = 2,
    Lzo = 3,
}

impl BlockCompressionType {
    pub fn from_persistent_id(id: u8) -> io::Result<Self> {
        match id {
            0 => Ok(Self::None),
            1 => Ok(Self::Zstd),
            2 => Ok(Self::Lz4),
            3 => Ok(Self::Lzo),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown compression type: {id}"),
            )),
        }
    }
}

/// Compress a Java Paimon block, including the outer uncompressed-size varint
/// and the LZ4/LZO codec envelope when applicable. Compression is retained only
/// when it saves at least 12.5%, matching Java's block writer.
///
/// The varint belongs to the SST and bitmap-index *block formats*, not to the
/// codec: Java writes it in `SstFileWriter#writeBlock` and
/// `BitmapGlobalIndexFormat#encodeBlock`. Formats that store `BlockCompressor`
/// output verbatim want [`compress_codec_block`] instead.
pub(crate) fn compress_block(
    data: &[u8],
    compression_type: BlockCompressionType,
    compression_level: i32,
) -> io::Result<(Cow<'_, [u8]>, BlockCompressionType)> {
    if compression_type == BlockCompressionType::None {
        return Ok((Cow::Borrowed(data), BlockCompressionType::None));
    }

    let mut encoded = Vec::with_capacity(5);
    encode_var_int(&mut encoded, block_length(data.len())?)?;
    append_codec_envelope(&mut encoded, data, compression_type, compression_level)?;
    Ok(retain_if_smaller(encoded, data, compression_type))
}

/// Compress a block the way a format that stores `BlockCompressor` output
/// verbatim expects: the LZ4/LZO codec header when applicable, and no outer
/// uncompressed-size varint. Java's `FMIndexFile#writeBlock` stores the
/// compressor's bytes unchanged and records `storedLength = compressedLength`.
pub(crate) fn compress_codec_block(
    data: &[u8],
    compression_type: BlockCompressionType,
    compression_level: i32,
) -> io::Result<(Cow<'_, [u8]>, BlockCompressionType)> {
    if compression_type == BlockCompressionType::None {
        return Ok((Cow::Borrowed(data), BlockCompressionType::None));
    }

    let mut encoded = Vec::new();
    append_codec_envelope(&mut encoded, data, compression_type, compression_level)?;
    Ok(retain_if_smaller(encoded, data, compression_type))
}

fn block_length(len: usize) -> io::Result<i32> {
    i32::try_from(len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "Block is larger than i32::MAX"))
}

/// Append what Java's `BlockCompressor#compress` writes: for LZ4 and LZO the
/// `[le32 compressedLength][le32 srcLen]` header and then the payload, for ZSTD
/// the bare frame.
fn append_codec_envelope(
    encoded: &mut Vec<u8>,
    data: &[u8],
    compression_type: BlockCompressionType,
    compression_level: i32,
) -> io::Result<()> {
    let payload = match compression_type {
        BlockCompressionType::None => unreachable!("callers handle None"),
        BlockCompressionType::Zstd => zstd::bulk::compress(data, compression_level)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?,
        BlockCompressionType::Lz4 => lz4_flex::block::compress(data),
        BlockCompressionType::Lzo => lzokay_native::compress(data)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
    };
    if matches!(
        compression_type,
        BlockCompressionType::Lz4 | BlockCompressionType::Lzo
    ) {
        encoded.reserve(8 + payload.len());
        encoded.extend_from_slice(
            &i32::try_from(payload.len())
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Compressed block is larger than i32::MAX",
                    )
                })?
                .to_le_bytes(),
        );
        encoded.extend_from_slice(&block_length(data.len())?.to_le_bytes());
    } else {
        encoded.reserve(payload.len());
    }
    encoded.extend_from_slice(&payload);
    Ok(())
}

/// Java keeps the compressed form only when it saves at least 12.5%; both
/// `SstFileWriter#writeBlock` and `FMIndexFile#writeBlock` compare against the
/// bytes they are about to store, so each caller applies this to its own output.
fn retain_if_smaller<'a>(
    encoded: Vec<u8>,
    data: &'a [u8],
    compression_type: BlockCompressionType,
) -> (Cow<'a, [u8]>, BlockCompressionType) {
    if encoded.len() < data.len() - (data.len() / 8) {
        (Cow::Owned(encoded), compression_type)
    } else {
        (Cow::Borrowed(data), BlockCompressionType::None)
    }
}

/// Decode the payload written by [`compress_block`] or Java's corresponding
/// block compressors: an uncompressed-size varint followed by the codec block.
pub(crate) fn decompress_block(
    data: &[u8],
    compression_type: BlockCompressionType,
) -> io::Result<Vec<u8>> {
    if compression_type == BlockCompressionType::None {
        return Ok(data.to_vec());
    }

    let mut cursor = Cursor::new(data);
    let uncompressed_size = usize::try_from(decode_var_int(&mut cursor)?).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid negative uncompressed block size",
        )
    })?;
    let compressed_start = cursor.position() as usize;
    decompress_codec_payload(
        &data[compressed_start..],
        compression_type,
        uncompressed_size,
    )
}

/// Decode a codec block stored without the outer uncompressed-size varint, the
/// way Java's `FMIndexFile#decodeStoredBlock` reads it. The decoded size comes
/// from the caller's own metadata, so it also bounds the allocation.
pub(crate) fn decompress_codec_block(
    data: &[u8],
    compression_type: BlockCompressionType,
    uncompressed_size: usize,
) -> io::Result<Vec<u8>> {
    if compression_type == BlockCompressionType::None {
        if uncompressed_size != data.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Uncompressed block size does not match its metadata",
            ));
        }
        return Ok(data.to_vec());
    }
    decompress_codec_payload(data, compression_type, uncompressed_size)
}

fn decompress_codec_payload(
    compressed: &[u8],
    compression_type: BlockCompressionType,
    uncompressed_size: usize,
) -> io::Result<Vec<u8>> {
    match compression_type {
        BlockCompressionType::None => unreachable!("callers handle None"),
        BlockCompressionType::Zstd => {
            let mut decompressed = vec![0u8; uncompressed_size];
            let actual = zstd::bulk::decompress_to_buffer(compressed, &mut decompressed)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            if actual != uncompressed_size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "Block decompressed size mismatch: expected {uncompressed_size}, got {actual}"
                    ),
                ));
            }
            Ok(decompressed)
        }
        BlockCompressionType::Lz4 | BlockCompressionType::Lzo => {
            decompress_java_header_block(compressed, uncompressed_size, compression_type)
        }
    }
}

fn decompress_java_header_block(
    block: &[u8],
    expected_size: usize,
    compression_type: BlockCompressionType,
) -> io::Result<Vec<u8>> {
    if block.len() < 8 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Compressed block is shorter than the Java codec header",
        ));
    }
    let compressed_len = i32::from_le_bytes(block[..4].try_into().unwrap());
    let original_len = i32::from_le_bytes(block[4..8].try_into().unwrap());
    let (compressed_len, original_len) = match (
        usize::try_from(compressed_len),
        usize::try_from(original_len),
    ) {
        (Ok(compressed_len), Ok(original_len))
            if original_len == expected_size
                && compressed_len <= block.len().saturating_sub(8)
                && ((original_len == 0) == (compressed_len == 0)) =>
        {
            (compressed_len, original_len)
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid Java LZ4/LZO block lengths",
            ))
        }
    };
    let payload = &block[8..8 + compressed_len];
    let decompressed = match compression_type {
        BlockCompressionType::Lz4 => lz4_flex::block::decompress(payload, original_len)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
        BlockCompressionType::Lzo => lzokay_native::decompress_all(payload, Some(original_len))
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?,
        _ => unreachable!("only Java header codecs use this decoder"),
    };
    if decompressed.len() != original_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "Block decompressed size mismatch: expected {original_len}, got {}",
                decompressed.len()
            ),
        ));
    }
    Ok(decompressed)
}

/// Block aligned type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum BlockAlignedType {
    Aligned = 0,
    Unaligned = 1,
}

impl BlockAlignedType {
    pub fn from_byte(b: u8) -> io::Result<Self> {
        match b {
            0 => Ok(Self::Aligned),
            1 => Ok(Self::Unaligned),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown aligned type: {b}"),
            )),
        }
    }
}

/// Block trailer: compression type (1 byte) + CRC32 (4 bytes) = 5 bytes.
pub const BLOCK_TRAILER_LENGTH: usize = 5;

pub struct BlockTrailer {
    pub compression_type: BlockCompressionType,
    pub crc32c: u32,
}

impl BlockTrailer {
    #[allow(dead_code)]
    pub fn write_to(&self, out: &mut impl Write) -> io::Result<()> {
        out.write_all(&[self.compression_type as u8])?;
        out.write_all(&(self.crc32c as i32).to_le_bytes())?;
        Ok(())
    }

    /// Encode trailer to a fixed-size stack array.
    pub fn to_bytes(&self) -> [u8; BLOCK_TRAILER_LENGTH] {
        let crc_bytes = (self.crc32c as i32).to_le_bytes();
        [
            self.compression_type as u8,
            crc_bytes[0],
            crc_bytes[1],
            crc_bytes[2],
            crc_bytes[3],
        ]
    }

    pub fn read_from(data: &[u8]) -> io::Result<Self> {
        if data.len() < BLOCK_TRAILER_LENGTH {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Block trailer too short",
            ));
        }
        let compression_type = BlockCompressionType::from_persistent_id(data[0])?;
        let crc32c = u32::from_le_bytes([data[1], data[2], data[3], data[4]]);
        Ok(Self {
            compression_type,
            crc32c,
        })
    }
}

/// Compute CRC32 of block data + compression type byte (compatible with Java).
pub fn compute_crc32(data: &[u8], compression_type: BlockCompressionType) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(data);
    hasher.update(&[compression_type as u8]);
    hasher.finalize()
}

/// BlockHandle: offset + size of a block in the file.
pub const BLOCK_HANDLE_MAX_ENCODED_LENGTH: usize = 14; // 9 (var long) + 5 (var int)

#[derive(Debug, Clone, Copy, Default)]
pub struct BlockHandle {
    pub offset: u64,
    pub size: u32,
}

impl BlockHandle {
    pub fn new(offset: u64, size: u32) -> Self {
        Self { offset, size }
    }

    pub fn full_block_size(&self) -> u32 {
        self.size + BLOCK_TRAILER_LENGTH as u32
    }

    pub fn write_to(&self, out: &mut impl Write) -> io::Result<()> {
        crate::btree::var_len::encode_var_long(out, self.offset as i64)?;
        encode_var_int(out, self.size as i32)?;
        Ok(())
    }

    pub fn read_from(input: &mut impl Read) -> io::Result<Self> {
        let offset = crate::btree::var_len::decode_var_long(input)? as u64;
        let size = decode_var_int(input)? as u32;
        Ok(Self { offset, size })
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(BLOCK_HANDLE_MAX_ENCODED_LENGTH);
        self.write_to(&mut buf).unwrap();
        buf
    }

    /// Encode into a stack buffer, returning (buffer, length).
    pub fn encode_to_buf(&self) -> ([u8; BLOCK_HANDLE_MAX_ENCODED_LENGTH], usize) {
        let mut buf = [0u8; BLOCK_HANDLE_MAX_ENCODED_LENGTH];
        let mut cursor = io::Cursor::new(&mut buf[..]);
        self.write_to(&mut cursor).unwrap();
        let len = cursor.position() as usize;
        (buf, len)
    }

    pub fn decode(data: &[u8]) -> io::Result<Self> {
        Self::read_from(&mut Cursor::new(data))
    }
}

/// BlockWriter: builds a block of key-value pairs.
pub struct BlockWriter {
    data: Vec<u8>,
    positions: Vec<i32>,
    aligned_size: i32,
    aligned: bool,
}

impl BlockWriter {
    pub fn new(capacity: usize) -> Self {
        Self {
            data: Vec::with_capacity(capacity),
            positions: Vec::with_capacity(32),
            aligned_size: 0,
            aligned: true,
        }
    }

    pub fn add(&mut self, key: &[u8], value: &[u8]) {
        let start = self.data.len() as i32;

        // key_len (var int) + key + value_len (var int) + value
        let mut var_buf = [0u8; 5];
        let n = encode_var_int_to_slice(&mut var_buf, 0, key.len() as i32);
        self.data.extend_from_slice(&var_buf[..n]);
        self.data.extend_from_slice(key);

        let n = encode_var_int_to_slice(&mut var_buf, 0, value.len() as i32);
        self.data.extend_from_slice(&var_buf[..n]);
        self.data.extend_from_slice(value);

        let end = self.data.len() as i32;
        self.positions.push(start);

        if self.aligned {
            let current_size = end - start;
            if self.aligned_size == 0 {
                self.aligned_size = current_size;
            } else {
                self.aligned = self.aligned_size == current_size;
            }
        }
    }

    pub fn entry_count(&self) -> usize {
        self.positions.len()
    }

    /// Estimated memory usage of the block.
    pub fn memory(&self) -> usize {
        let mut mem = self.data.len() + 5;
        if !self.aligned {
            mem += self.positions.len() * 4;
        }
        mem
    }

    /// Finish building the block, returning the raw block bytes.
    pub fn finish(&mut self) -> Vec<u8> {
        if self.positions.is_empty() {
            self.aligned = false;
        }

        if self.aligned {
            self.data
                .extend_from_slice(&(self.aligned_size).to_le_bytes());
        } else {
            for &pos in &self.positions {
                self.data.extend_from_slice(&pos.to_le_bytes());
            }
            self.data
                .extend_from_slice(&(self.positions.len() as i32).to_le_bytes());
        }
        self.data.push(if self.aligned {
            BlockAlignedType::Aligned as u8
        } else {
            BlockAlignedType::Unaligned as u8
        });

        let result = std::mem::take(&mut self.data);
        self.reset();
        result
    }

    pub fn reset(&mut self) {
        self.data.clear();
        self.positions.clear();
        self.aligned_size = 0;
        self.aligned = true;
    }
}

/// BlockReader: reads a block and supports binary search.
pub struct BlockReader {
    /// The raw data portion (key-value pairs only, no index/footer).
    pub(crate) data: Vec<u8>,
    record_count: usize,
    /// For aligned blocks: record_size; for unaligned: index offsets.
    seek_info: SeekInfo,
}

enum SeekInfo {
    Aligned { record_size: usize },
    Unaligned { offsets: Vec<i32> },
}

fn invalid_block_data(message: impl Into<String>) -> crate::Error {
    crate::Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

fn checked_entry_length(len: i32, offset: usize, what: &str) -> crate::Result<usize> {
    usize::try_from(len).map_err(|_| {
        invalid_block_data(format!(
            "Negative {what} length {len} at block offset {offset}"
        ))
    })
}

impl BlockReader {
    /// Create a BlockReader from raw (decompressed) block bytes (borrows and copies).
    #[allow(dead_code)]
    pub fn create(block: &[u8]) -> io::Result<Self> {
        Self::create_from_vec(block.to_vec())
    }

    /// Create a BlockReader taking ownership of the decompressed block bytes (zero-copy).
    pub fn create_from_vec(mut block: Vec<u8>) -> io::Result<Self> {
        if block.is_empty() {
            return Ok(Self {
                data: Vec::new(),
                record_count: 0,
                seek_info: SeekInfo::Unaligned {
                    offsets: Vec::new(),
                },
            });
        }

        let aligned_type = BlockAlignedType::from_byte(block[block.len() - 1])?;
        let int_value = i32::from_le_bytes([
            block[block.len() - 5],
            block[block.len() - 4],
            block[block.len() - 3],
            block[block.len() - 2],
        ]);

        match aligned_type {
            BlockAlignedType::Aligned => {
                let record_size = int_value as usize;
                let data_len = block.len() - 5;
                let record_count = data_len.checked_div(record_size).unwrap_or(0);
                block.truncate(data_len);
                Ok(Self {
                    data: block,
                    record_count,
                    seek_info: SeekInfo::Aligned { record_size },
                })
            }
            BlockAlignedType::Unaligned => {
                let num_entries = int_value as usize;
                let index_len = num_entries * 4;
                let data_end = block.len() - 5 - index_len;
                let index_start = data_end;

                let mut offsets = Vec::with_capacity(num_entries);
                for i in 0..num_entries {
                    let pos = index_start + i * 4;
                    let off = i32::from_le_bytes([
                        block[pos],
                        block[pos + 1],
                        block[pos + 2],
                        block[pos + 3],
                    ]);
                    offsets.push(off);
                }

                block.truncate(data_end);
                Ok(Self {
                    data: block,
                    record_count: num_entries,
                    seek_info: SeekInfo::Unaligned { offsets },
                })
            }
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        let seek_bytes = match &self.seek_info {
            SeekInfo::Aligned { .. } => 0,
            SeekInfo::Unaligned { offsets } => offsets
                .capacity()
                .saturating_mul(std::mem::size_of::<i32>()),
        };
        self.data.capacity().saturating_add(seek_bytes)
    }

    pub fn record_count(&self) -> usize {
        self.record_count
    }

    fn seek_to_position(&self, record_pos: usize) -> usize {
        match &self.seek_info {
            SeekInfo::Aligned { record_size } => record_pos * record_size,
            SeekInfo::Unaligned { offsets } => offsets[record_pos] as usize,
        }
    }

    fn checked_entry_end(
        &self,
        start: usize,
        len: usize,
        offset: usize,
        what: &str,
    ) -> crate::Result<usize> {
        start
            .checked_add(len)
            .filter(|&end| end <= self.data.len())
            .ok_or_else(|| {
                invalid_block_data(format!(
                    "Block {what} at offset {offset} extends past the end of a {}-byte block",
                    self.data.len()
                ))
            })
    }

    /// Read only the key at the given byte offset, skipping value parsing.
    /// Returns (key_slice, next_entry_offset).
    fn read_key_at(&self, offset: usize) -> crate::Result<(&[u8], usize)> {
        let (key_len, consumed) = decode_var_int_from_slice(&self.data, offset)?;
        let key_len = checked_entry_length(key_len, offset, "key")?;
        let key_start = offset
            .checked_add(consumed)
            .ok_or_else(|| invalid_block_data("Block entry offset overflow"))?;
        let key_end = self.checked_entry_end(key_start, key_len, offset, "key")?;
        let key = &self.data[key_start..key_end];

        let (val_len, consumed2) = decode_var_int_from_slice(&self.data, key_end)?;
        let val_len = checked_entry_length(val_len, key_end, "value")?;
        let val_start = key_end
            .checked_add(consumed2)
            .ok_or_else(|| invalid_block_data("Block entry offset overflow"))?;
        let next_offset = self.checked_entry_end(val_start, val_len, key_end, "value")?;

        Ok((key, next_offset))
    }

    /// Read a key-value entry at the given byte offset, returning (key, value, next_offset).
    /// Returns slices into the block's data buffer (zero-copy).
    pub(crate) fn read_entry_at(&self, offset: usize) -> crate::Result<(&[u8], &[u8], usize)> {
        let (key_len, consumed) = decode_var_int_from_slice(&self.data, offset)?;
        let key_len = checked_entry_length(key_len, offset, "key")?;
        let key_start = offset
            .checked_add(consumed)
            .ok_or_else(|| invalid_block_data("Block entry offset overflow"))?;
        let key_end = self.checked_entry_end(key_start, key_len, offset, "key")?;
        let key = &self.data[key_start..key_end];

        let (val_len, consumed2) = decode_var_int_from_slice(&self.data, key_end)?;
        let val_len = checked_entry_length(val_len, key_end, "value")?;
        let val_start = key_end
            .checked_add(consumed2)
            .ok_or_else(|| invalid_block_data("Block entry offset overflow"))?;
        let next_offset = self.checked_entry_end(val_start, val_len, key_end, "value")?;
        let value = &self.data[val_start..next_offset];

        Ok((key, value, next_offset))
    }

    /// Create a sequential iterator over all entries.
    pub fn iter(&self) -> BlockIter<'_> {
        BlockIter {
            reader: self,
            offset: 0,
            index: 0,
        }
    }

    /// Binary search for the given target key. Returns an iterator positioned at the
    /// first entry whose key >= target_key.
    /// The comparator compares two key byte slices, and fails when the stored keys are
    /// not keys of the column's current type.
    pub fn seek_and_iter<F>(&self, target_key: &[u8], cmp: &F) -> io::Result<(bool, BlockIter<'_>)>
    where
        F: Fn(&[u8], &[u8]) -> io::Result<Ordering>,
    {
        let mut left: i32 = 0;
        let mut right: i32 = self.record_count as i32 - 1;
        let mut found = false;
        let mut best_index: Option<usize> = None;
        let mut best_offset: Option<usize> = None;

        while left <= right {
            let mid = left + (right - left) / 2;
            let byte_offset = self.seek_to_position(mid as usize);
            let (key, _next_offset) = self
                .read_key_at(byte_offset)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;

            match cmp(key, target_key)? {
                Ordering::Equal => {
                    found = true;
                    best_index = Some(mid as usize);
                    best_offset = Some(byte_offset);
                    break;
                }
                Ordering::Greater => {
                    best_index = Some(mid as usize);
                    best_offset = Some(byte_offset);
                    right = mid - 1;
                }
                Ordering::Less => {
                    left = mid + 1;
                }
            }
        }

        Ok(match (best_index, best_offset) {
            (Some(idx), Some(off)) => (
                found,
                BlockIter {
                    reader: self,
                    offset: off,
                    index: idx,
                },
            ),
            _ => (
                false,
                BlockIter {
                    reader: self,
                    offset: self.data.len(),
                    index: self.record_count,
                },
            ),
        })
    }
}

/// Iterator over block entries.
pub struct BlockIter<'a> {
    reader: &'a BlockReader,
    pub(crate) offset: usize,
    index: usize,
}

impl<'a> BlockIter<'a> {
    pub fn has_next(&self) -> bool {
        self.index < self.reader.record_count && self.offset < self.reader.data.len()
    }

    /// Returns (key, value) as borrowed slices (zero-copy).
    pub fn next(&mut self) -> Option<crate::Result<(&'a [u8], &'a [u8])>> {
        if !self.has_next() {
            return None;
        }
        match self.reader.read_entry_at(self.offset) {
            Ok((key, value, next_offset)) => {
                self.offset = next_offset;
                self.index += 1;
                Some(Ok((key, value)))
            }
            Err(error) => Some(Err(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constrained_decompression_rejects_header_size_before_decoding() {
        let source = vec![0u8; 4096];
        let (compressed, compression) =
            compress_codec_block(&source, BlockCompressionType::Zstd, 1).unwrap();
        assert_eq!(compression, BlockCompressionType::Zstd);

        let error = decompress_codec_block(&compressed, compression, 64)
            .expect_err("the caller's metadata size must constrain allocation");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn codec_block_is_the_varint_block_without_its_prefix() {
        // Java's FM index stores `BlockCompressor` output verbatim, while the SST and
        // bitmap formats prepend an uncompressed-size varint to the same bytes.
        let source: Vec<u8> = (0..32768u32).map(|value| (value / 97) as u8).collect();
        for compression in [
            BlockCompressionType::Zstd,
            BlockCompressionType::Lz4,
            BlockCompressionType::Lzo,
        ] {
            let (with_prefix, kept) = compress_block(&source, compression, 1).unwrap();
            assert_eq!(kept, compression, "{compression:?} must stay compressed");
            let (codec_only, kept) = compress_codec_block(&source, compression, 1).unwrap();
            assert_eq!(kept, compression, "{compression:?} must stay compressed");

            let mut prefix = Vec::new();
            encode_var_int(&mut prefix, source.len() as i32).unwrap();
            assert_eq!(
                with_prefix.as_ref(),
                [prefix.as_slice(), codec_only.as_ref()].concat(),
                "{compression:?}"
            );
            assert_eq!(
                decompress_codec_block(codec_only.as_ref(), compression, source.len()).unwrap(),
                source,
                "{compression:?}"
            );
            assert_eq!(
                decompress_block(with_prefix.as_ref(), compression).unwrap(),
                source,
                "{compression:?}"
            );
        }
    }

    #[test]
    fn codec_block_rejects_the_varint_prefixed_form() {
        // Reading a Java FM block with the SST reader, or the reverse, must fail
        // rather than silently return the wrong bytes.
        let source = vec![7u8; 4096];
        let (with_prefix, _) = compress_block(&source, BlockCompressionType::Lz4, 1).unwrap();
        assert!(decompress_codec_block(
            with_prefix.as_ref(),
            BlockCompressionType::Lz4,
            source.len()
        )
        .is_err());
        let (codec_only, _) = compress_codec_block(&source, BlockCompressionType::Lz4, 1).unwrap();
        assert!(decompress_block(codec_only.as_ref(), BlockCompressionType::Lz4).is_err());
    }

    #[test]
    fn test_block_roundtrip_aligned() {
        let mut writer = BlockWriter::new(1024);
        // All entries same size -> aligned
        writer.add(b"aa", b"11");
        writer.add(b"bb", b"22");
        writer.add(b"cc", b"33");

        let block = writer.finish();
        let reader = BlockReader::create(&block).unwrap();
        assert_eq!(reader.record_count(), 3);

        let entries: Vec<_> = {
            let mut iter = reader.iter();
            let mut v = Vec::new();
            while let Some(e) = iter.next() {
                v.push(e.unwrap());
            }
            v
        };
        assert_eq!(entries[0], (&b"aa"[..], &b"11"[..]));
        assert_eq!(entries[1], (&b"bb"[..], &b"22"[..]));
        assert_eq!(entries[2], (&b"cc"[..], &b"33"[..]));
    }

    #[test]
    fn test_block_roundtrip_unaligned() {
        let mut writer = BlockWriter::new(1024);
        writer.add(b"a", b"1");
        writer.add(b"bb", b"22");
        writer.add(b"ccc", b"333");

        let block = writer.finish();
        let reader = BlockReader::create(&block).unwrap();
        assert_eq!(reader.record_count(), 3);

        let entries: Vec<_> = {
            let mut iter = reader.iter();
            let mut v = Vec::new();
            while let Some(e) = iter.next() {
                v.push(e.unwrap());
            }
            v
        };
        assert_eq!(entries[0], (&b"a"[..], &b"1"[..]));
        assert_eq!(entries[1], (&b"bb"[..], &b"22"[..]));
        assert_eq!(entries[2], (&b"ccc"[..], &b"333"[..]));
    }

    #[test]
    fn test_block_seek() {
        let mut writer = BlockWriter::new(1024);
        writer.add(b"apple", b"1");
        writer.add(b"banana", b"2");
        writer.add(b"cherry", b"3");
        writer.add(b"date", b"4");

        let block = writer.finish();
        let reader = BlockReader::create(&block).unwrap();

        let cmp = |a: &[u8], b: &[u8]| Ok(a.cmp(b));

        // Exact match
        let (found, mut iter) = reader.seek_and_iter(b"banana", &cmp).unwrap();
        assert!(found);
        let (k, v) = iter.next().unwrap().unwrap();
        assert_eq!(k, b"banana");
        assert_eq!(v, b"2");

        // Seek to position >= "bz" -> should land on "cherry"
        let (found, mut iter) = reader.seek_and_iter(b"bz", &cmp).unwrap();
        assert!(!found);
        let (k, _) = iter.next().unwrap().unwrap();
        assert_eq!(k, b"cherry");

        // Seek past all entries
        let (found, iter) = reader.seek_and_iter(b"zzz", &cmp).unwrap();
        assert!(!found);
        assert!(!iter.has_next());
    }

    /// A comparator that rejects the stored keys must abort the search, not settle on
    /// whatever entry the half-finished binary search last looked at.
    #[test]
    fn test_block_seek_propagates_a_comparator_failure() {
        let mut writer = BlockWriter::new(1024);
        writer.add(b"apple", b"1");
        writer.add(b"banana", b"2");

        let block = writer.finish();
        let reader = BlockReader::create(&block).unwrap();

        let cmp =
            |_: &[u8], _: &[u8]| Err(io::Error::new(io::ErrorKind::InvalidData, "not my key"));
        let Err(error) = reader.seek_and_iter(b"banana", &cmp) else {
            panic!("a failing comparator must abort the seek");
        };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn test_block_handle_roundtrip() {
        let handle = BlockHandle::new(12345, 6789);
        let encoded = handle.encode();
        let decoded = BlockHandle::decode(&encoded).unwrap();
        assert_eq!(decoded.offset, 12345);
        assert_eq!(decoded.size, 6789);
    }

    #[test]
    fn test_block_trailer_roundtrip() {
        let trailer = BlockTrailer {
            compression_type: BlockCompressionType::None,
            crc32c: 0xDEADBEEF,
        };
        let mut buf = Vec::new();
        trailer.write_to(&mut buf).unwrap();
        assert_eq!(buf.len(), BLOCK_TRAILER_LENGTH);
        let decoded = BlockTrailer::read_from(&buf).unwrap();
        assert_eq!(decoded.compression_type, BlockCompressionType::None);
        assert_eq!(decoded.crc32c, 0xDEADBEEF);
    }

    #[test]
    fn test_crc32_compatible() {
        let data = b"hello world";
        let crc = compute_crc32(data, BlockCompressionType::None);
        // Just verify it's deterministic
        let crc2 = compute_crc32(data, BlockCompressionType::None);
        assert_eq!(crc, crc2);
    }

    #[test]
    fn malformed_entry_lengths_return_errors() {
        let reader = |data: Vec<u8>| BlockReader {
            data,
            record_count: 1,
            seek_info: SeekInfo::Unaligned { offsets: vec![0] },
        };

        // Key length runs past the end of the block.
        assert!(reader(vec![0x05, b'k']).read_entry_at(0).is_err());
        // Key length decodes to -1 as an i32.
        assert!(reader(vec![0xFF, 0xFF, 0xFF, 0xFF, 0x0F])
            .read_entry_at(0)
            .is_err());
        // Truncated var-int.
        assert!(reader(vec![0x80]).read_entry_at(0).is_err());
    }
}
