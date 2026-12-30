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

use roaring::{RoaringBitmap, RoaringTreemap};
use std::sync::Arc;

/// DeletionVector represents a set of row positions that have been deleted.
/// Uses RoaringBitmap for efficient storage, similar to Java's BitmapDeletionVector.
///
/// Impl Reference: <https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/deletionvectors/BitmapDeletionVector.java>
#[derive(Debug, Clone)]
pub struct DeletionVector {
    bitmap: Arc<RoaringTreemap>,
    // Preserve the format of a Java v2 vector even when all positions fit in u32.
    wide: bool,
}

/// Magic number for BitmapDeletionVector serialization format
/// Same as Java: 1581511376
const MAGIC_NUMBER: u32 = 1581511376;
/// Magic number for Java `Bitmap64DeletionVector` (v2). Written little-endian,
/// unlike the v1 magic, so the two are told apart by byte order as well as value.
const MAGIC_NUMBER_64: u32 = 1681511377;
const MAGIC_NUMBER_SIZE_BYTES: u64 = 4;
/// Adjacent deleted positions walked one by one before switching to
/// `next_range` in [`DeletionVector::deleted_ranges`].
const RUN_PROBE_LEN: u32 = 4;
/// Size of the `bitmapLength` prefix and of the trailing CRC. Mirrors Java
/// `Bitmap64DeletionVector.LENGTH_SIZE_BYTES` / `CRC_SIZE_BYTES`; a v2 entry
/// counts both in `DeletionFile.length()` while a v1 entry counts neither.
const LENGTH_SIZE_BYTES: u64 = 4;
const CRC_SIZE_BYTES: u64 = 4;

impl DeletionVector {
    /// Create a new empty DeletionVector
    pub fn empty() -> Self {
        Self {
            bitmap: Arc::new(RoaringTreemap::new()),
            wide: false,
        }
    }

    /// Create a new DeletionVector from a RoaringBitmap
    pub fn from_bitmap(bitmap: RoaringBitmap) -> Self {
        Self {
            wide: bitmap.max().is_some_and(|p| p > i32::MAX as u32),
            bitmap: Arc::new(RoaringTreemap::from_bitmaps([(0, bitmap)])),
        }
    }

    /// Java v1 checks even non-deleted positions against the signed int limit.
    pub(crate) fn for_file(row_count: i64) -> Self {
        Self {
            wide: row_count > i64::from(i32::MAX),
            ..Self::empty()
        }
    }

    /// Union two masks without narrowing a Java Bitmap64DeletionVector.
    pub fn merge(&mut self, other: &Self) {
        self.wide |= other.wide;
        *Arc::make_mut(&mut self.bitmap) |= other.bitmap.as_ref();
    }

    pub(crate) fn insert(&mut self, position: u64) -> crate::Result<bool> {
        if position >> 32 >= i32::MAX as u64 {
            return Err(crate::Error::DataInvalid {
                message: format!("Deletion vector position is too large: {position}"),
                source: None,
            });
        }
        self.wide |= position > i32::MAX as u64;
        Ok(Arc::make_mut(&mut self.bitmap).insert(position))
    }

    pub(crate) fn is_subset(&self, other: &Self) -> bool {
        self.bitmap.is_subset(&other.bitmap)
    }

    /// A caller using 32-bit positions must never silently drop high buckets.
    pub(crate) fn to_bitmap(&self) -> crate::Result<RoaringBitmap> {
        if self.bitmap.max().is_some_and(|max| max > u32::MAX as u64) {
            return Err(crate::Error::Unsupported {
                message: "Cannot convert wide deletion vector positions to u32".into(),
            });
        }
        Ok(self
            .bitmap
            .bitmaps()
            .next()
            .map(|(_, bitmap)| bitmap.clone())
            .unwrap_or_default())
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        // RoaringTreemap stores the high words in a BTreeMap. Even a single
        // v1 mask allocates a full leaf. Charge an upper estimate of one node
        // per occupied bucket: 11 entries, 12 child links and 3 metadata words.
        const NODE_BYTES: usize =
            11 * std::mem::size_of::<(u32, RoaringBitmap)>() + 15 * std::mem::size_of::<usize>();
        let arc_bytes = std::mem::size_of::<RoaringTreemap>() + 2 * std::mem::size_of::<usize>();
        self.bitmap.bitmaps().fold(arc_bytes, |bytes, (_, bitmap)| {
            bytes
                .saturating_add(NODE_BYTES)
                .saturating_add(crate::common::roaring_bitmap_retained_bytes(bitmap))
        })
    }

    /// Number of deleted positions in this vector.
    pub fn cardinality(&self) -> u64 {
        self.bitmap.len()
    }

    /// Returns true if the position is deleted.
    pub fn is_deleted(&self, position: u64) -> bool {
        self.bitmap.contains(position)
    }

    /// Returns an iterator over deleted positions that supports [DeletionVectorIterator::advance_to].
    /// Required for efficient row selection building when skipping row groups (avoid re-scanning
    /// deletes in skipped ranges).
    ///
    /// Ideally we would wrap `roaring::RoaringBitmap::iter()` directly, but that iterator does not
    /// expose `advance_to`. There is a PR open on roaring to add this
    /// (<https://github.com/RoaringBitmap/roaring-rs/pull/314>); once merged we can simplify
    /// by delegating `advance_to` to the underlying iterator.
    pub fn iter(&self) -> DeletionVectorIterator {
        DeletionVectorIterator::new(self.bitmap.iter().collect())
    }

    /// Deleted positions in `start..=end`, ascending, without visiting the
    /// positions outside it.
    pub(crate) fn deleted_in(&self, start: u64, end: u64) -> impl Iterator<Item = u64> + '_ {
        self.bitmap
            .bitmaps()
            .skip_while(move |(key, _)| u64::from(*key) < start >> 32)
            .take_while(move |(key, _)| u64::from(*key) <= end >> 32)
            .flat_map(move |(key, bitmap)| {
                let base = u64::from(key) << 32;
                let low = start.saturating_sub(base) as u32;
                let high = (end - base).min(u64::from(u32::MAX)) as u32;
                bitmap
                    .range(low..=high)
                    .map(move |position| base | u64::from(position))
            })
    }

    /// Check if the deletion vector is empty (no deleted rows)
    pub fn is_empty(&self) -> bool {
        self.bitmap.is_empty()
    }

    /// Deleted positions as ascending inclusive `(start, end)` runs.
    ///
    /// Short runs are walked with `next`; once a run is longer than
    /// [`RUN_PROBE_LEN`], the rest of it is taken with `next_range`, one roaring
    /// container at a time. `next_range` alone is slower than `next` on
    /// scattered deletes.
    pub(crate) fn deleted_ranges(&self) -> impl Iterator<Item = (i64, i64)> + '_ {
        let mut runs = self
            .bitmap
            .bitmaps()
            .flat_map(|(key, bitmap)| {
                let base = i64::from(key) << 32;
                Self::bucket_ranges(bitmap)
                    .map(move |(lo, hi)| (base + i64::from(lo), base + i64::from(hi)))
            })
            .peekable();
        std::iter::from_fn(move || {
            let (start, mut end) = runs.next()?;
            while let Some((_, next)) = runs.next_if(|(lo, _)| *lo == end + 1) {
                end = next;
            }
            Some((start, end))
        })
    }

    fn bucket_ranges(bitmap: &RoaringBitmap) -> impl Iterator<Item = (u32, u32)> + '_ {
        let mut iter = bitmap.iter();
        let mut pending: Option<(u32, u32)> = None;
        std::iter::from_fn(move || {
            let (start, mut end) = match pending.take() {
                Some(run) => run,
                None => {
                    let pos = iter.next()?;
                    (pos, pos)
                }
            };
            let mut walked = end - start;
            while walked < RUN_PROBE_LEN {
                match iter.next() {
                    Some(pos) if end.checked_add(1) == Some(pos) => {
                        end = pos;
                        walked += 1;
                    }
                    Some(pos) => {
                        pending = Some((pos, pos));
                        return Some((start, end));
                    }
                    None => return Some((start, end)),
                }
            }
            // A run split at a container boundary comes back in pieces; join them.
            while let Some(run) = iter.next_range() {
                if end.checked_add(1) == Some(*run.start()) {
                    end = *run.end();
                } else {
                    pending = Some((*run.start(), *run.end()));
                    break;
                }
            }
            Some((start, end))
        })
    }

    pub(crate) fn serialized_length(&self, bytes: &[u8]) -> crate::Result<i32> {
        let length = if self.wide {
            bytes.len()
        } else {
            bytes.len() - 8
        };
        i32::try_from(length).map_err(|_| crate::Error::DataInvalid {
            message: "Deletion vector exceeds manifest length limit".into(),
            source: None,
        })
    }

    /// Serialize using the Java v1 or v2 envelope:
    /// `i32 bitmapLength | i32 magic | roaring bitmap bytes | i32 crc`.
    pub(crate) fn serialize_to_bytes(&self) -> crate::Result<Vec<u8>> {
        let mut bitmap_bytes = Vec::new();
        let magic = if self.wide {
            MAGIC_NUMBER_64.to_le_bytes()
        } else {
            MAGIC_NUMBER.to_be_bytes()
        };
        if self.wide {
            self.bitmap.serialize_into(&mut bitmap_bytes)
        } else {
            let empty = RoaringBitmap::new();
            self.bitmap
                .bitmaps()
                .next()
                .map_or(&empty, |(_, bitmap)| bitmap)
                .serialize_into(&mut bitmap_bytes)
        }
        .map_err(|e| crate::Error::DataInvalid {
            message: format!("Failed to serialize RoaringBitmap: {e}"),
            source: Some(Box::new(e)),
        })?;

        let bitmap_length = i32::try_from(MAGIC_NUMBER_SIZE_BYTES as usize + bitmap_bytes.len())
            .map_err(|_| crate::Error::DataInvalid {
                message: "Deletion vector bitmap is too large to serialize".to_string(),
                source: None,
            })?;

        let mut payload = Vec::with_capacity(8 + bitmap_bytes.len() + 4);
        payload.extend_from_slice(&bitmap_length.to_be_bytes());
        payload.extend_from_slice(&magic);
        payload.extend_from_slice(&bitmap_bytes);

        let mut crc = crc32fast::Hasher::new();
        crc.update(&payload[4..]);
        payload.extend_from_slice(&(crc.finalize() as i32).to_be_bytes());
        Ok(payload)
    }

    /// Get the underlying bitmap (read-only)
    #[cfg(test)]
    fn bitmap(&self) -> &RoaringBitmap {
        self.bitmap.bitmaps().next().unwrap().1
    }

    /// Read a DeletionVector from bytes, mirroring Java `DeletionVector.read(DataInputStream, length)`,
    /// which accepts two on-disk formats and dispatches on the magic number.
    ///
    /// `BitmapDeletionVector` (v1):
    /// - `bitmapLength` (i32 big-endian): magic + bitmap data
    /// - magic [`MAGIC_NUMBER`] (i32 big-endian)
    /// - bitmap data (`bitmapLength - 4` bytes): serialized roaring32 bitmap
    /// - CRC (i32): not verified here, matching Java's `dis.skipBytes(4)`
    ///
    /// `Bitmap64DeletionVector` (v2), whose payload is little-endian:
    /// - `bitmapLength` (i32 **big**-endian): magic + bitmap data
    /// - magic [`MAGIC_NUMBER_64`] (i32 **little**-endian)
    /// - bitmap data: portable 64-bit roaring (`u64` bucket count, then `u32` key
    ///   plus a roaring32 bitmap per bucket), possibly run-length encoded
    /// - CRC (i32): not verified here either
    ///
    /// `expected_length` is `DeletionFile.length()`. The two formats count it
    /// differently: v1 excludes the length prefix and the CRC, v2 includes both.
    pub fn read_from_bytes(bytes: &[u8], expected_length: Option<u64>) -> crate::Result<Self> {
        use bytes::Buf;
        if bytes.len() < 8 {
            return Err(crate::Error::DataInvalid {
                message: "Deletion vector data too short".to_string(),
                source: None,
            });
        }

        let mut buf = bytes;

        // Read bitmapLength (magic + bitmap data). Both formats store it
        // big-endian. Reject a negative value here so the size arithmetic below
        // cannot wrap: `as usize` would turn -1 into u64::MAX and make the
        // "data incomplete" guard compute a tiny requirement and pass.
        let bitmap_length =
            u64::try_from(buf.get_i32()).map_err(|_| crate::Error::DataInvalid {
                message: "Deletion vector bitmap length is negative".to_string(),
                source: None,
            })?;

        // Read magic number. v1 is big-endian, v2 little-endian.
        let magic_number = buf.get_i32() as u32;
        let is_bitmap64 = if magic_number == MAGIC_NUMBER {
            false
        } else if magic_number.swap_bytes() == MAGIC_NUMBER_64 {
            true
        } else {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Invalid magic number: {magic_number}, \
                     v1 dv magic number: {MAGIC_NUMBER}, v2 magic number: {MAGIC_NUMBER_64}"
                ),
                source: None,
            });
        };

        // Verify length if provided, using each format's own convention.
        if let Some(expected) = expected_length {
            let expected_bitmap_length = if is_bitmap64 {
                expected
                    .checked_sub(LENGTH_SIZE_BYTES + CRC_SIZE_BYTES)
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: format!("Deletion vector length {expected} is too small"),
                        source: None,
                    })?
            } else {
                expected
            };
            if bitmap_length != expected_bitmap_length {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Size not match, actual size: {bitmap_length}, expected size: {expected_bitmap_length}"
                    ),
                    source: None,
                });
            }
        }

        // Bitmap data follows the magic, which bitmapLength counts.
        let bitmap_data_size = bitmap_length
            .checked_sub(MAGIC_NUMBER_SIZE_BYTES)
            .and_then(|size| usize::try_from(size).ok())
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!("Deletion vector bitmap length {bitmap_length} is too small"),
                source: None,
            })?;
        // The CRC is not verified, so it need not be present: a v2 entry that
        // ends the index file cannot be over-read (see `DeletionVectorFactory::read`).
        let needed = 8 + bitmap_data_size;
        if bytes.len() < needed {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Deletion vector data incomplete: need {needed} bytes, got {}",
                    bytes.len()
                ),
                source: None,
            });
        }

        let bitmap_data = &bytes[8..needed];
        if is_bitmap64 {
            Self::from_bitmap64_bytes(bitmap_data)
        } else {
            let bitmap = RoaringBitmap::deserialize_from(bitmap_data).map_err(|e| {
                crate::Error::DataInvalid {
                    message: format!("Failed to deserialize RoaringBitmap: {e}"),
                    source: Some(Box::new(e)),
                }
            })?;
            Ok(Self::from_bitmap(bitmap))
        }
    }

    /// Decode Java v2 without expanding its roaring buckets into individual positions.
    fn from_bitmap64_bytes(bitmap_data: &[u8]) -> crate::Result<Self> {
        // The outer layer is decoded here rather than through
        // `RoaringTreemap::deserialize_from`, which validates each inner roaring32
        // bitmap but inserts the bucket keys straight into a `BTreeMap` -- a
        // duplicate key silently replaces the earlier bucket and its deletes are
        // lost. Java's `OptimizedRoaringBitmap64.deserialize` rejects that, so the
        // count and every key are checked the same way here
        // (`readBitmapCount` / `readKey`).
        let mut cursor = bitmap_data;
        let bucket_count = read_u64_le(&mut cursor)?;
        if bucket_count > i32::MAX as u64 {
            return Err(crate::Error::DataInvalid {
                message: format!("Invalid deletion vector bitmap count: {bucket_count}"),
                source: None,
            });
        }

        let mut buckets = Vec::new();
        let mut last_key: Option<u32> = None;
        for _ in 0..bucket_count {
            let key = read_u32_le(&mut cursor)?;
            if key > (i32::MAX as u32 - 1) {
                return Err(crate::Error::DataInvalid {
                    message: format!("Deletion vector bitmap key is too large: {key}"),
                    source: None,
                });
            }
            if last_key.is_some_and(|previous| key <= previous) {
                return Err(crate::Error::DataInvalid {
                    message: "Deletion vector bitmap keys must be sorted in ascending order"
                        .to_string(),
                    source: None,
                });
            }
            last_key = Some(key);

            let bucket = RoaringBitmap::deserialize_from(&mut cursor).map_err(|e| {
                crate::Error::DataInvalid {
                    message: format!("Failed to deserialize 64-bit RoaringBitmap bucket: {e}"),
                    source: Some(Box::new(e)),
                }
            })?;
            if !bucket.is_empty() {
                buckets.push((key, bucket));
            }
        }
        Ok(Self {
            bitmap: Arc::new(RoaringTreemap::from_bitmaps(buckets)),
            wide: true,
        })
    }
}

/// Read a little-endian `u64`, advancing `cursor`.
fn read_u64_le(cursor: &mut &[u8]) -> crate::Result<u64> {
    let bytes: [u8; 8] = cursor
        .get(..8)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| crate::Error::DataInvalid {
            message: "Deletion vector bitmap data truncated".to_string(),
            source: None,
        })?;
    *cursor = &cursor[8..];
    Ok(u64::from_le_bytes(bytes))
}

/// Read a little-endian `u32`, advancing `cursor`.
fn read_u32_le(cursor: &mut &[u8]) -> crate::Result<u32> {
    let bytes: [u8; 4] = cursor
        .get(..4)
        .and_then(|slice| slice.try_into().ok())
        .ok_or_else(|| crate::Error::DataInvalid {
            message: "Deletion vector bitmap data truncated".to_string(),
            source: None,
        })?;
    *cursor = &cursor[4..];
    Ok(u32::from_le_bytes(bytes))
}

impl Default for DeletionVector {
    fn default() -> Self {
        Self::empty()
    }
}

/// Iterator over deleted row positions with [advance_to](DeletionVectorIterator::advance_to) support.
///
/// See [DeletionVector::iter] for why we use an internal sorted vec instead of wrapping
/// `roaring::RoaringBitmap::iter()` (which does not provide `advance_to`).
#[derive(Debug)]
pub struct DeletionVectorIterator {
    /// Sorted deleted positions (from bitmap.iter()).
    positions: Vec<u64>,
    cursor: usize,
}

impl DeletionVectorIterator {
    pub(crate) fn new(positions: Vec<u64>) -> Self {
        Self {
            positions,
            cursor: 0,
        }
    }
}

impl Iterator for DeletionVectorIterator {
    type Item = u64;

    fn next(&mut self) -> Option<Self::Item> {
        if self.cursor < self.positions.len() {
            let v = self.positions[self.cursor];
            self.cursor += 1;
            Some(v)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use roaring::RoaringBitmap;
    use std::env::current_dir;

    #[test]
    fn dense_vectors_charge_container_memory_instead_of_one_integer_per_deletion() {
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert_range(0..8_500_000);
        let vector = DeletionVector::from_bitmap(bitmap);
        assert_eq!(vector.cardinality(), 8_500_000);
        assert!(vector.retained_bytes() < 4 * 1024 * 1024);
        assert!(
            vector.retained_bytes()
                >= vector.bitmap().statistics().n_bitset_containers as usize * (65_536 / 8)
        );
    }
    #[test]
    fn test_read_deletion_vector() {
        let workdir = current_dir().unwrap();
        let path =
            workdir.join("tests/fixtures/index/index-7e53780d-2faa-4e4c-9f2e-93af5082bbdb-0");

        // the first byte is for version, we skip to read the first byte
        let bytes = &std::fs::read(&path).expect("fixture index file must exist")[1..];
        assert!(!bytes.is_empty(), "fixture file must not be empty");

        // the expected bitmap length is 24
        let dv = DeletionVector::read_from_bytes(bytes, Some(24))
            .expect("failed to read DeletionVector");

        let expected_bitmap = RoaringBitmap::from_iter([1u32, 2u32]);
        assert_eq!(dv.bitmap(), &expected_bitmap, "bitmap should be [1, 2]");
    }

    /// Build the on-disk bytes Java `Bitmap64DeletionVector.serializeTo` writes:
    /// `i32 BE bitmapLength | i32 LE magic | portable 64-bit roaring | i32 BE crc`,
    /// where the payload is `u64 LE bucket count` then `u32 LE key` plus a
    /// roaring32 bitmap per bucket, densely for every key from 0 upwards.
    fn java_bitmap64_bytes(buckets: &[&[u32]], run_length_encode: bool) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(buckets.len() as u64).to_le_bytes());
        for (key, values) in buckets.iter().enumerate() {
            payload.extend_from_slice(&(key as u32).to_le_bytes());
            let mut bitmap = RoaringBitmap::new();
            for value in *values {
                bitmap.insert(*value);
            }
            if run_length_encode {
                // Java calls `roaringBitmap.runLengthEncode()` before serializing.
                bitmap.optimize();
            }
            bitmap.serialize_into(&mut payload).unwrap();
        }

        let bitmap_length = 4 + payload.len();
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(bitmap_length as i32).to_be_bytes());
        bytes.extend_from_slice(&MAGIC_NUMBER_64.to_le_bytes());
        bytes.extend_from_slice(&payload);
        let mut crc = crc32fast::Hasher::new();
        crc.update(&bytes[4..]);
        bytes.extend_from_slice(&(crc.finalize() as i32).to_be_bytes());
        bytes
    }

    /// `DeletionFile.length()` for a v2 entry is the whole on-disk run.
    fn bitmap64_declared_length(bytes: &[u8]) -> u64 {
        bytes.len() as u64
    }

    /// Wrap a bitmap64 payload in the on-disk envelope Java writes.
    fn wrap_bitmap64_payload(payload: &[u8]) -> Vec<u8> {
        let bitmap_length = 4 + payload.len();
        let mut bytes = (bitmap_length as i32).to_be_bytes().to_vec();
        bytes.extend_from_slice(&MAGIC_NUMBER_64.to_le_bytes());
        bytes.extend_from_slice(payload);
        let mut crc = crc32fast::Hasher::new();
        crc.update(&bytes[4..]);
        bytes.extend_from_slice(&(crc.finalize() as i32).to_be_bytes());
        bytes
    }

    #[test]
    fn test_read_bitmap64_deletion_vector() {
        let bytes = java_bitmap64_bytes(&[&[1u32, 2u32, 9u32]], false);
        let dv = DeletionVector::read_from_bytes(&bytes, Some(bitmap64_declared_length(&bytes)))
            .expect("v2 deletion vector must be readable");
        assert_eq!(dv.bitmap(), &RoaringBitmap::from_iter([1u32, 2, 9]));
        assert!(dv.is_deleted(2) && !dv.is_deleted(3));
        assert_eq!(dv.cardinality(), 3);
    }

    #[test]
    fn test_read_bitmap64_run_length_encoded() {
        // Java run-length encodes before writing, which switches the container
        // type and the serialization cookie.
        let run: Vec<u32> = (100u32..400).collect();
        let bytes = java_bitmap64_bytes(&[&run], true);
        let dv = DeletionVector::read_from_bytes(&bytes, Some(bitmap64_declared_length(&bytes)))
            .expect("run-length encoded v2 deletion vector must be readable");
        assert_eq!(dv.cardinality(), run.len() as u64);
        assert!(dv.is_deleted(100) && dv.is_deleted(399) && !dv.is_deleted(400));
    }

    /// `RoaringTreemap::deserialize_from` would accept a duplicate bucket key and
    /// let the later bucket replace the earlier one, dropping its deletes; Java
    /// rejects it in `readKey`. Descending keys and a bogus count are the same
    /// class of corruption.
    #[test]
    fn test_read_bitmap64_rejects_bad_bucket_keys() {
        // Two buckets both keyed 0: {1} then {2}. Without the check this decodes
        // to {2} alone and position 1 reads as a live row.
        let mut payload = 2u64.to_le_bytes().to_vec();
        for values in [[1u32], [2u32]] {
            payload.extend_from_slice(&0u32.to_le_bytes());
            let mut bucket = RoaringBitmap::new();
            bucket.insert(values[0]);
            bucket.serialize_into(&mut payload).unwrap();
        }
        let bytes = wrap_bitmap64_payload(&payload);
        let err = DeletionVector::read_from_bytes(&bytes, Some(bytes.len() as u64))
            .expect_err("a duplicate bucket key must be rejected");
        assert!(err.to_string().contains("ascending order"), "got: {err}");

        // Descending keys. Bucket 1 is left empty so the order check is what
        // rejects this, not the `u32::MAX` guard.
        let mut payload = 2u64.to_le_bytes().to_vec();
        for (key, values) in [(1u32, &[][..]), (0u32, &[6u32][..])] {
            payload.extend_from_slice(&key.to_le_bytes());
            let mut bucket = RoaringBitmap::new();
            for value in values {
                bucket.insert(*value);
            }
            bucket.serialize_into(&mut payload).unwrap();
        }
        let bytes = wrap_bitmap64_payload(&payload);
        let err = DeletionVector::read_from_bytes(&bytes, Some(bytes.len() as u64))
            .expect_err("descending bucket keys must be rejected");
        assert!(err.to_string().contains("ascending order"), "got: {err}");

        // A count larger than i32::MAX cannot be a real bucket count.
        let payload = (i32::MAX as u64 + 1).to_le_bytes().to_vec();
        let bytes = wrap_bitmap64_payload(&payload);
        let err = DeletionVector::read_from_bytes(&bytes, Some(bytes.len() as u64))
            .expect_err("a bogus bucket count must be rejected");
        assert!(
            err.to_string()
                .contains("Invalid deletion vector bitmap count"),
            "got: {err}"
        );

        // A truncated payload must error, not panic.
        let bytes = wrap_bitmap64_payload(&1u64.to_le_bytes()[..4]);
        let err = DeletionVector::read_from_bytes(&bytes, Some(bytes.len() as u64))
            .expect_err("a truncated payload must be rejected");
        assert!(err.to_string().contains("truncated"), "got: {err}");
    }

    #[test]
    fn retained_bytes_includes_the_tree_for_small_and_wide_vectors() {
        // A B-tree leaf alone holds eleven values and keys, even when only
        // one slot is occupied. The bitmap's container storage is separate.
        let leaf = 11 * (std::mem::size_of::<u32>() + std::mem::size_of::<RoaringBitmap>());
        let mask = DeletionVector::from_bitmap(RoaringBitmap::from([37]));
        let inner = crate::common::roaring_bitmap_retained_bytes(mask.bitmap());
        assert!(mask.retained_bytes() >= leaf + inner);
        let mut wide = mask.clone();
        wide.insert((1u64 << 32) + 37).unwrap();
        assert!(wide.retained_bytes() >= leaf + 2 * inner);
        assert!(wide.retained_bytes() > mask.retained_bytes());
    }

    #[test]
    fn java_signed_position_limit_selects_bitmap64() {
        let mut small = DeletionVector::for_file(i64::from(i32::MAX));
        small.insert(7).unwrap();
        assert!(!small.wide);
        let mut large = DeletionVector::for_file(3_000_000_000);
        large.insert(7).unwrap();
        assert_eq!(
            large.serialize_to_bytes().unwrap(),
            java_bitmap64_bytes(&[&[7]], false)
        );
        let mut inserted = DeletionVector::empty();
        inserted.insert(2_500_000_000).unwrap();
        let imported = DeletionVector::from_bitmap(RoaringBitmap::from([2_500_000_000]));
        for mask in [inserted, imported] {
            let bytes = mask.serialize_to_bytes().unwrap();
            assert_eq!(bytes, java_bitmap64_bytes(&[&[2_500_000_000]], false));
            assert_eq!(
                mask.serialized_length(&bytes).unwrap() as usize,
                bytes.len()
            );
        }
    }

    #[test]
    fn test_read_bitmap64_with_empty_leading_bucket() {
        // Java writes every key from 0 densely, so bucket 0 is present and empty
        // when no position below 2^32 is deleted. Rust's own writer omits it.
        let bytes = java_bitmap64_bytes(&[&[], &[7u32]], false);
        let mut dv =
            DeletionVector::read_from_bytes(&bytes, Some(bitmap64_declared_length(&bytes)))
                .unwrap();
        let high = 1u64 << 32;
        assert!(dv.is_deleted(high + 7));
        assert!(!dv.is_deleted(7));
        assert!(dv.to_bitmap().is_err());
        let low = DeletionVector::from_bitmap(RoaringBitmap::from([7, u32::MAX]));
        dv.merge(&low);
        dv.merge(&low);
        assert!(dv.insert(high).unwrap());
        assert_eq!(dv.cardinality(), 4);
        let encoded = dv.serialize_to_bytes().unwrap();
        assert_eq!(
            encoded,
            java_bitmap64_bytes(&[&[7, u32::MAX], &[0, 7]], false)
        );
        let decoded =
            DeletionVector::read_from_bytes(&encoded, Some(encoded.len() as u64)).unwrap();
        assert_eq!(
            decoded.iter().collect::<Vec<_>>(),
            [7, high - 1, high, high + 7]
        );
        let high = high as i64;
        assert_eq!(
            decoded.deleted_ranges().collect::<Vec<_>>(),
            [(7, 7), (high - 1, high), (high + 7, high + 7)]
        );
    }

    #[test]
    fn test_read_bitmap64_uses_its_own_length_convention() {
        let bytes = java_bitmap64_bytes(&[&[5u32]], false);
        let declared = bitmap64_declared_length(&bytes);
        // v1's convention (length == bitmapLength) must not be applied to v2.
        let err = DeletionVector::read_from_bytes(&bytes, Some(declared - 8))
            .expect_err("v2 length is the whole on-disk run, prefix and CRC included");
        assert!(err.to_string().contains("Size not match"), "got: {err}");
        assert!(DeletionVector::read_from_bytes(&bytes, Some(declared)).is_ok());
    }

    #[test]
    fn test_read_rejects_unknown_magic_naming_both_formats() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&8i32.to_be_bytes());
        bytes.extend_from_slice(&0xDEAD_BEEFu32.to_be_bytes());
        bytes.extend_from_slice(&[0u8; 8]);
        let err = DeletionVector::read_from_bytes(&bytes, None).expect_err("magic must be checked");
        let message = err.to_string();
        assert!(
            message.contains(&MAGIC_NUMBER.to_string()),
            "got: {message}"
        );
        assert!(
            message.contains(&MAGIC_NUMBER_64.to_string()),
            "got: {message}"
        );
    }

    #[test]
    fn test_read_rejects_negative_bitmap_length() {
        // Taken straight from the file, a negative length used to become a huge
        // usize and wrap the "data incomplete" guard into passing.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&(-1i32).to_be_bytes());
        bytes.extend_from_slice(&MAGIC_NUMBER.to_be_bytes());
        bytes.extend_from_slice(&[0u8; 8]);
        let err = DeletionVector::read_from_bytes(&bytes, None).expect_err("must not panic");
        assert!(err.to_string().contains("negative"), "got: {err}");
    }

    #[test]
    fn deleted_in_matches_filtering_every_position() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(3);
        for _ in 0..100 {
            let mut dv = DeletionVector::empty();
            for _ in 0..rng.gen_range(0..300) {
                let bucket = [0u64, 1, 3][rng.gen_range(0..3)];
                dv.insert((bucket << 32) | rng.gen_range(0..200u64))
                    .unwrap();
            }
            for _ in 0..50 {
                let mut point =
                    || [0u64, 1, 2, 3, 4][rng.gen_range(0..5)] << 32 | rng.gen_range(0..220u64);
                let (a, b) = (point(), point());
                let (start, end) = (a.min(b), a.max(b));
                let expected: Vec<u64> = dv.iter().filter(|p| (start..=end).contains(p)).collect();
                assert_eq!(dv.deleted_in(start, end).collect::<Vec<_>>(), expected);
            }
        }
        let full = DeletionVector::from_bitmap([0, u32::MAX].into_iter().collect());
        assert_eq!(
            full.deleted_in(0, u64::from(u32::MAX)).collect::<Vec<_>>(),
            [0, u64::from(u32::MAX)]
        );
    }

    #[test]
    fn test_is_deleted_reports_membership_and_guards_u32_overflow() {
        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(2);
        let dv = DeletionVector::from_bitmap(bitmap);
        assert!(dv.is_deleted(2), "position 2 was deleted");
        assert!(!dv.is_deleted(0), "position 0 was not deleted");
        // Positions above u32::MAX cannot exist in a roaring32 bitmap -> not deleted.
        assert!(!dv.is_deleted(u64::from(u32::MAX) + 1));
    }

    /// Runs of `bitmap.iter()`, the obvious way.
    fn model_ranges(bitmap: &RoaringBitmap) -> Vec<(u32, u32)> {
        let mut ranges: Vec<(u32, u32)> = Vec::new();
        for pos in bitmap {
            match ranges.last_mut() {
                Some((_, end)) if end.checked_add(1) == Some(pos) => *end = pos,
                _ => ranges.push((pos, pos)),
            }
        }
        ranges
    }

    fn assert_ranges(bitmap: RoaringBitmap) {
        let expected = model_ranges(&bitmap)
            .into_iter()
            .map(|(a, b)| (i64::from(a), i64::from(b)))
            .collect::<Vec<_>>();
        let dv = DeletionVector::from_bitmap(bitmap);
        assert_eq!(dv.deleted_ranges().collect::<Vec<_>>(), expected);
    }

    #[test]
    fn test_deleted_ranges_edges() {
        assert_ranges(RoaringBitmap::new());
        assert_ranges(RoaringBitmap::from([7]));
        // Runs right at the probe length, and one past it.
        assert_ranges((10..14).chain(20..25).chain(30..31).collect());
        // One run across several roaring containers, then a short one.
        assert_ranges((65_530..200_000).chain([200_002]).collect());
        // A long run followed by an adjacent-container run that does not touch it.
        assert_ranges((0..65_535).chain(65_537..70_000).collect());
        // Runs ending at u32::MAX.
        assert_ranges([u32::MAX].into_iter().collect());
        assert_ranges((u32::MAX - 70_000..=u32::MAX).collect());
    }

    #[test]
    fn test_deleted_ranges_match_model_on_random_bitmaps() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for round in 0..128 {
            let max_gap = [2u64, 30, 3_000, 100_000][round % 4];
            let max_len = [3u64, 50, 3_000, 70_000][(round / 4) % 4];
            let mut bitmap = RoaringBitmap::new();
            let mut pos = (next() % 200_000) as u32;
            for _ in 0..40 {
                let len = 1 + (next() % max_len) as u32;
                let end = pos.saturating_add(len);
                bitmap.insert_range(pos..end);
                pos = end.saturating_add(1 + (next() % max_gap) as u32);
            }
            assert_ranges(bitmap);
        }
    }
}
