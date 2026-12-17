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

use super::format::{checksum, page_bytes, put_box, tree_shape, Metadata, CRC_SIZE, ENTRY_SIZE};
use super::sort::SortedEnvelopes;
use super::{invalid, BoundingBox, RTreeFileMeta, RTreeIndexOptions};
use crate::io::FileWrite;
use bytes::Bytes;
use roaring::RoaringTreemap;
use std::io;
use tokio::io::{AsyncWriteExt, BufWriter};

/// Supplies uniquely named output files. Publishing index metadata is the caller's responsibility.
#[async_trait::async_trait]
pub trait RTreeOutput: Send {
    async fn create(&mut self) -> io::Result<(String, Box<dyn FileWrite>)>;
}

#[derive(Clone, Copy)]
struct Entry {
    bounds: BoundingBox,
    id: u64,
}

/// Builds one file from a shard of unique, non-negative Java long row IDs.
/// Staging envelopes on disk lets the Hilbert sort use the full shard bounds.
pub struct RTreeIndexWriter<O: RTreeOutput> {
    output: O,
    page_size: usize,
    sort_budget: usize,
    staging: Option<BufWriter<tokio::fs::File>>,
    bounds: BoundingBox,
    items: u64,
    nulls: RoaringTreemap,
    non_nulls: RoaringTreemap,
    first: u64,
    last: u64,
    duplicate: bool,
    finished: bool,
}

impl<O: RTreeOutput> RTreeIndexWriter<O> {
    pub fn new(output: O, options: RTreeIndexOptions) -> io::Result<Self> {
        if options.write_buffer_size == 0 {
            return Err(invalid("R-tree write-buffer-size must be positive"));
        }
        Ok(Self {
            output,
            page_size: options.page_size()?,
            sort_budget: options.write_buffer_size,
            staging: None,
            bounds: BoundingBox::empty(),
            items: 0,
            nulls: RoaringTreemap::new(),
            non_nulls: RoaringTreemap::new(),
            first: u64::MAX,
            last: 0,
            duplicate: false,
            finished: false,
        })
    }

    pub async fn write(&mut self, wkb: Option<&[u8]>, row_id: u64) -> io::Result<()> {
        if self.finished {
            return Err(invalid("R-tree writer is finished"));
        }
        if row_id >= i64::MAX as u64 {
            return Err(invalid("R-tree row ID must be less than i64::MAX"));
        }
        let envelope = wkb.map(BoundingBox::from_wkb).transpose()?;
        if let Some(bounds) = envelope.filter(|bounds| !bounds.is_empty()) {
            // An interrupted staging write cannot safely be retried on the same buffer.
            self.finished = true;
            self.stage(bounds, row_id).await?;
            self.finished = false;
            self.bounds = self.bounds.union(bounds);
            self.items += 1;
        }
        self.first = self.first.min(row_id);
        self.last = self.last.max(row_id);
        let bitmap = if envelope.is_some() {
            &mut self.non_nulls
        } else {
            &mut self.nulls
        };
        self.duplicate |= !bitmap.insert(row_id);
        Ok(())
    }

    async fn stage(&mut self, bounds: BoundingBox, row_id: u64) -> io::Result<()> {
        if self.staging.is_none() {
            let file = tokio::fs::File::from_std(tempfile::tempfile()?);
            self.staging = Some(BufWriter::with_capacity(64 << 10, file));
        }
        let mut entry = [0; ENTRY_SIZE];
        put_box(&mut entry[..32], bounds);
        entry[32..].copy_from_slice(&row_id.to_be_bytes());
        self.staging.as_mut().unwrap().write_all(&entry).await
    }

    pub async fn finish(&mut self) -> io::Result<Option<RTreeFileMeta>> {
        if self.finished {
            return Err(invalid("R-tree writer is finished"));
        }
        // A partial write cannot safely be retried through the same writer.
        self.finished = true;
        if self.first == u64::MAX {
            return Ok(None);
        }
        let staging = self.staging.take();
        if self.duplicate || !self.nulls.is_disjoint(&self.non_nulls) {
            return Err(invalid("Duplicate R-tree source row ID"));
        }
        let (name, mut output) = if let Some(mut staging) = staging {
            staging.flush().await?;
            let file = staging.into_inner().into_std().await;
            let mut sorted =
                SortedEnvelopes::start(file, self.bounds, self.items, self.sort_budget)?;
            let first = sorted
                .next()
                .await?
                .ok_or_else(|| invalid("R-tree sort lost staged envelopes"))?;
            let (name, mut output) = self.output.create().await?;
            write_pages(output.as_mut(), self.page_size, self.items, first, sorted).await?;
            (name, output)
        } else {
            self.output.create().await?
        };
        let mut nulls = std::mem::take(&mut self.nulls);
        let mut non_nulls = std::mem::take(&mut self.non_nulls);
        let meta = Metadata {
            page_size: self.page_size,
            items: self.items,
            pages: tree_shape(self.items, self.page_size).0,
            nulls: nulls.len(),
            non_nulls: non_nulls.len(),
            first: self.first,
            last: self.last,
            bounds: self.bounds,
            null_block_size: write_bitmap(output.as_mut(), &mut nulls).await?,
            non_null_block_size: write_bitmap(output.as_mut(), &mut non_nulls).await?,
        };
        let file_size = meta.file_size()?;
        let footer = meta.encode();
        output
            .write(Bytes::copy_from_slice(&footer))
            .await
            .map_err(io::Error::other)?;
        output.close().await.map_err(io::Error::other)?;
        Ok(Some(RTreeFileMeta {
            name,
            file_size,
            row_count: meta.row_count(),
            footer,
        }))
    }
}

async fn write_pages(
    output: &mut dyn FileWrite,
    page_size: usize,
    items: u64,
    first: (BoundingBox, u64),
    mut sorted: SortedEnvelopes,
) -> io::Result<()> {
    let mut leaf = Vec::new();
    let mut children = Vec::new();
    let mut next_page_id = 0;
    let mut remaining = items;
    let mut next = Some(first);
    while let Some((bounds, id)) = next {
        remaining = remaining
            .checked_sub(1)
            .ok_or_else(|| invalid("Unexpected extra R-tree sort record"))?;
        leaf.push(Entry { bounds, id });
        if leaf.len() == page_size {
            children.push(write_page(output, page_size, 0, next_page_id, &leaf).await?);
            leaf.clear();
            next_page_id += 1;
        }
        next = sorted.next().await?;
    }
    if remaining != 0 {
        return Err(invalid("R-tree sort lost staged envelopes"));
    }
    if !leaf.is_empty() {
        children.push(write_page(output, page_size, 0, next_page_id, &leaf).await?);
        next_page_id += 1;
    }
    let mut level = 1;
    while children.len() > 1 {
        let mut parents = Vec::with_capacity(children.len().div_ceil(page_size));
        for page in children.chunks(page_size) {
            parents.push(write_page(output, page_size, level, next_page_id, page).await?);
            next_page_id += 1;
        }
        children = parents;
        level += 1;
    }
    Ok(())
}

async fn write_page(
    output: &mut dyn FileWrite,
    page_size: usize,
    level: u32,
    id: u64,
    entries: &[Entry],
) -> io::Result<Entry> {
    let mut bytes = vec![0; page_bytes(page_size)];
    bytes[..4].copy_from_slice(&(entries.len() as u32).to_be_bytes());
    bytes[4..8].copy_from_slice(&level.to_be_bytes());
    let mut bounds = BoundingBox::empty();
    for (index, entry) in entries.iter().enumerate() {
        let at = 8 + index * ENTRY_SIZE;
        put_box(&mut bytes[at..at + 32], entry.bounds);
        bytes[at + 32..at + ENTRY_SIZE].copy_from_slice(&entry.id.to_be_bytes());
        bounds = bounds.union(entry.bounds);
    }
    checksum(&mut bytes);
    output
        .write(Bytes::from(bytes))
        .await
        .map_err(io::Error::other)?;
    Ok(Entry { bounds, id })
}

async fn write_bitmap(
    output: &mut dyn FileWrite,
    bitmap: &mut RoaringTreemap,
) -> io::Result<usize> {
    if bitmap.is_empty() {
        return Ok(0);
    }
    bitmap.optimize();
    let size = bitmap
        .serialized_size()
        .checked_add(CRC_SIZE)
        .filter(|size| *size <= i32::MAX as usize)
        .ok_or_else(|| invalid("R-tree bitmap block exceeds the signed 32-bit range"))?;
    let mut block = Vec::with_capacity(size);
    bitmap.serialize_into(&mut block)?;
    block.extend_from_slice(&[0; CRC_SIZE]);
    checksum(&mut block);
    output
        .write(Bytes::from(block))
        .await
        .map_err(io::Error::other)?;
    Ok(size)
}
