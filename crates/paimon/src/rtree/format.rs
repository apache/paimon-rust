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

use super::{invalid, BoundingBox};
use std::io;

pub(crate) const FOOTER_SIZE: usize = 104;
pub(crate) const PAGE_OVERHEAD: usize = 12;
pub(crate) const ENTRY_SIZE: usize = 40;
pub(super) const CRC_SIZE: usize = 4;
const MAGIC: u32 = 0x5052_5431;
const VERSION: u32 = 1;

/// Container metadata and immutable-file identity supplied by the build owner.
#[derive(Clone, Debug)]
pub struct RTreeFileMeta {
    pub name: String,
    pub file_size: u64,
    pub row_count: u64,
    pub footer: [u8; FOOTER_SIZE],
}

#[derive(Clone, Debug)]
pub(crate) struct Metadata {
    pub page_size: usize,
    pub items: u64,
    pub pages: u64,
    pub nulls: u64,
    pub non_nulls: u64,
    pub first: u64,
    pub last: u64,
    pub bounds: BoundingBox,
    pub null_block_size: usize,
    pub non_null_block_size: usize,
}

pub(crate) fn page_bytes(capacity: usize) -> usize {
    PAGE_OVERHEAD + ENTRY_SIZE * capacity
}

pub(super) fn tree_shape(mut items: u64, capacity: usize) -> (u64, u32) {
    let mut pages = 0;
    let mut levels = 0;
    while items > 0 {
        items = items.div_ceil(capacity as u64);
        pages += items;
        levels += 1;
        if items == 1 {
            break;
        }
    }
    (pages, levels)
}

pub(crate) fn checksum(bytes: &mut [u8]) {
    let at = bytes.len() - CRC_SIZE;
    let checksum = crc32fast::hash(&bytes[..at]);
    bytes[at..].copy_from_slice(&checksum.to_be_bytes());
}

pub(crate) fn verify(bytes: &[u8]) -> io::Result<()> {
    let Some((data, crc)) = bytes.split_last_chunk::<CRC_SIZE>() else {
        return Err(invalid("Missing R-tree checksum"));
    };
    if crc32fast::hash(data) != u32::from_be_bytes(*crc) {
        return Err(invalid("R-tree checksum mismatch"));
    }
    Ok(())
}

pub(crate) fn put_box(target: &mut [u8], bounds: BoundingBox) {
    for (index, value) in bounds.coordinates.into_iter().enumerate() {
        target[index * 8..index * 8 + 8].copy_from_slice(&value.to_be_bytes());
    }
}

pub(crate) fn get_box(bytes: &[u8]) -> io::Result<BoundingBox> {
    let mut values = [0.0; 4];
    for (index, value) in values.iter_mut().enumerate() {
        *value = f64::from_be_bytes(
            bytes[index * 8..index * 8 + 8]
                .try_into()
                .expect("checked box length"),
        );
    }
    BoundingBox::new(values[0], values[1], values[2], values[3])
}

pub(crate) fn int(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("checked integer length"),
    )
}

pub(crate) fn long(bytes: &[u8], offset: usize) -> u64 {
    u64::from_be_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("checked long length"),
    )
}

impl Metadata {
    pub fn row_count(&self) -> u64 {
        self.nulls + self.non_nulls
    }
    pub fn rows_offset(&self) -> u64 {
        self.pages * page_bytes(self.page_size) as u64
    }
    pub fn file_size(&self) -> io::Result<u64> {
        let trailer =
            self.null_block_size as u64 + self.non_null_block_size as u64 + FOOTER_SIZE as u64;
        self.pages
            .checked_mul(page_bytes(self.page_size) as u64)
            .and_then(|pages| pages.checked_add(trailer))
            .filter(|size| *size <= i64::MAX as u64)
            .ok_or_else(|| invalid("R-tree file size exceeds the signed 64-bit range"))
    }

    pub fn encode(&self) -> [u8; FOOTER_SIZE] {
        let mut result = [0; FOOTER_SIZE];
        result[..4].copy_from_slice(&MAGIC.to_be_bytes());
        result[4..8].copy_from_slice(&VERSION.to_be_bytes());
        result[8..12].copy_from_slice(&(self.page_size as u32).to_be_bytes());
        for (index, value) in [
            self.items,
            self.pages,
            self.nulls,
            self.non_nulls,
            self.first,
            self.last,
        ]
        .into_iter()
        .enumerate()
        {
            let offset = 12 + index * 8;
            result[offset..offset + 8].copy_from_slice(&value.to_be_bytes());
        }
        put_box(&mut result[60..92], self.bounds);
        result[92..96].copy_from_slice(&(self.null_block_size as u32).to_be_bytes());
        result[96..100].copy_from_slice(&(self.non_null_block_size as u32).to_be_bytes());
        checksum(&mut result);
        result
    }

    pub fn parse(file: &RTreeFileMeta, total_rows: u64) -> io::Result<Self> {
        let meta = Self::from_footer(&file.footer, total_rows)?;
        if file.row_count != meta.row_count() || file.file_size != meta.file_size()? {
            return Err(invalid("R-tree file size or row count mismatch"));
        }
        Ok(meta)
    }

    pub(crate) fn from_footer(bytes: &[u8; FOOTER_SIZE], total_rows: u64) -> io::Result<Self> {
        verify(bytes)?;
        let version = int(bytes, 4);
        if int(bytes, 0) != MAGIC || version != VERSION {
            return Err(invalid("Unsupported R-tree file format"));
        }
        let page_size = int(bytes, 8) as usize;
        let items = long(bytes, 12);
        let pages = long(bytes, 20);
        let nulls = long(bytes, 28);
        let non_nulls = long(bytes, 36);
        let first = long(bytes, 44);
        let last = long(bytes, 52);
        let row_count = nulls
            .checked_add(non_nulls)
            .filter(|count| (1..=i64::MAX as u64).contains(count))
            .ok_or_else(|| invalid("Invalid R-tree footer row count"))?;
        let max_page_size = (i32::MAX as usize - PAGE_OVERHEAD) / ENTRY_SIZE;
        if !(2..=max_page_size).contains(&page_size)
            || items > non_nulls
            || first > last
            || row_count - 1 > last - first
            || (row_count == 1 && first != last)
            || total_rows > i64::MAX as u64
            || last >= total_rows
            || pages != tree_shape(items, page_size).0
        {
            return Err(invalid("Invalid R-tree footer counts or row range"));
        }
        let null_block_size = int(bytes, 92) as usize;
        let non_null_block_size = int(bytes, 96) as usize;
        if !valid_bitmap_size(nulls, null_block_size)
            || !valid_bitmap_size(non_nulls, non_null_block_size)
        {
            return Err(invalid("Invalid R-tree bitmap block size"));
        }
        let bounds = if items == 0 {
            let expected = BoundingBox::empty();
            let mut encoded = [0; 32];
            put_box(&mut encoded, expected);
            if bytes[60..92] != encoded {
                return Err(invalid("Invalid empty R-tree bounds"));
            }
            expected
        } else {
            get_box(&bytes[60..92])?
        };
        let meta = Self {
            page_size,
            items,
            pages,
            nulls,
            non_nulls,
            first,
            last,
            bounds,
            null_block_size,
            non_null_block_size,
        };
        meta.file_size()?;
        Ok(meta)
    }
}

fn valid_bitmap_size(rows: u64, bytes: usize) -> bool {
    if rows == 0 {
        bytes == 0
    } else {
        (CRC_SIZE + 1..=i32::MAX as usize).contains(&bytes)
    }
}
