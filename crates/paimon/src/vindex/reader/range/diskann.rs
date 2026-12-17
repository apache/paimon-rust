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

//! Exact range scans over the stored F32 vectors of a DiskANN index.
//!
//! vindex 0.6 filters distances before invoking its consumer. DiskANN's
//! byte-oriented kernels round differently from IVF-Flat, so rescoring
//! surviving hits would still lose rows on inclusive boundaries. Use the
//! native reader's validated layout and node-to-label map, and apply the
//! same distance kernel as raw rows before making any cut.

use super::{canonical_distance, VectorDistanceRange, CHUNK_SIZE};
use crate::vector_search::RangeCosine;
use bytes::Buf;
use paimon_vindex_core::diskann_io::{DiskAnnHeader, DiskAnnIndexReader, DISKANN_VERSION};
use paimon_vindex_core::distance::{fvec_distance, MetricType};
use paimon_vindex_core::io::{ReadRequest, SeekRead};
use roaring::RoaringTreemap;
use std::io;
use std::mem::size_of;

pub(super) fn scan_f32(
    index: &DiskAnnIndexReader<impl SeekRead>,
    input: &mut impl SeekRead,
    queries: &mut [f32],
    filter: Option<&RoaringTreemap>,
    range: VectorDistanceRange,
    budget: usize,
    mut offer: impl FnMut(usize, u64, f32),
) -> crate::Result<()> {
    let header = &index.header;
    let dimension = header.dimension as usize;
    let metric = MetricType::from_code(header.metric).expect("validated DiskANN metric");
    if metric == MetricType::Cosine {
        // Stored cosine vectors have already been normalized once at ingestion.
        for query in queries.chunks_exact_mut(dimension) {
            RangeCosine::normalize(query)?;
        }
    }
    let read_error = |error: io::Error| crate::Error::DataInvalid {
        message: format!("Failed to read DiskANN F32 vectors: {error}"),
        source: Some(Box::new(error)),
    };
    let count = index.row_id_count().map_err(read_error)?;
    let width = header.vector_record_size as usize;
    // A block holds vector bytes, (label, offset) pairs and read requests.
    // The smaller locator buffers are dropped before requests are built.
    let per_row = width + size_of::<ReadRequest>() + size_of::<(u64, u64)>();
    let capabilities = input.read_capabilities();
    let window = match capabilities.preferred_window_bytes {
        0 => 1024 * 1024,
        bytes => bytes,
    };
    let block = (budget
        .saturating_sub(size_of_val(queries))
        .saturating_sub(width)
        / per_row)
        .min((window / width).max(1))
        .min(CHUNK_SIZE)
        .min(count);
    if block == 0 {
        return Err(crate::Error::ResourceExhausted {
            message: "DiskANN range working memory budget exceeded".into(),
        });
    }
    let mut bytes = vec![0u8; block * width];
    let mut row = vec![0.; dimension];
    let mut selected = Vec::with_capacity(block);
    let max_ranges = match capabilities.max_ranges_per_pread {
        0 => block,
        limit => limit,
    };
    for start in (0..count).step_by(block) {
        let end = (start + block).min(count);
        selected.clear();
        for node in start..end {
            let id = u64::try_from(index.row_id(node).map_err(read_error)?).map_err(|_| {
                crate::Error::DataInvalid {
                    message: "Negative DiskANN vector label".into(),
                    source: None,
                }
            })?;
            if filter.is_none_or(|ids| ids.contains(id)) {
                selected.push((id, node as u64));
            }
        }
        if selected.is_empty() {
            continue;
        }
        if header.sections.vectors.length == 0 {
            interleaved_offsets(input, header, start, end, &mut selected).map_err(read_error)?;
        } else {
            for (_, offset) in &mut selected {
                *offset = header.sections.vectors.offset + *offset * width as u64;
            }
        }
        let data = &mut bytes[..selected.len() * width];
        if header.sections.vectors.length != 0 && selected.len() == end - start {
            input
                .pread(&mut [ReadRequest::new(selected[0].1, data)])
                .map_err(read_error)?;
        } else {
            let mut requests = selected
                .iter()
                .zip(data.chunks_exact_mut(width))
                .map(|(&(_, offset), record)| ReadRequest::new(offset, record))
                .collect::<Vec<_>>();
            for batch in requests.chunks_mut(max_ranges) {
                input.pread(batch).map_err(read_error)?;
            }
        }
        for (&(id, _), mut record) in selected.iter().zip(data.chunks_exact(width)) {
            for value in &mut row {
                *value = record.get_f32_le();
                if !value.is_finite() {
                    return Err(crate::Error::DataInvalid {
                        message: "Non-finite DiskANN F32 vector component".into(),
                        source: None,
                    });
                }
            }
            for (i, query) in queries.chunks_exact(dimension).enumerate() {
                let distance = canonical_distance(fvec_distance(query, &row, metric), metric);
                if range.matches_exact(distance, metric == MetricType::L2)? {
                    offer(i, id, distance);
                }
            }
        }
    }
    Ok(())
}

// DiskANN v1 interleaves each vector immediately before its adjacency list.
// The native reader validates the locators when it loads the row IDs, but
// exposes only the section addresses. Read just this block's locator slices.
fn interleaved_offsets(
    input: &mut impl SeekRead,
    header: &DiskAnnHeader,
    start: usize,
    end: usize,
    selected: &mut [(u64, u64)],
) -> io::Result<()> {
    const NODES_PER_BASE: usize = 16;
    if DISKANN_VERSION != 1 || header.adjacency_locator_encoding != 3 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Unknown DiskANN locator format",
        ));
    }
    let section = header.sections.adjacency_index.offset;
    let first = start / NODES_PER_BASE;
    let mut bases = vec![0; (end.div_ceil(NODES_PER_BASE) - first) * 8];
    let mut offsets = vec![0; (end - start) * 2];
    let base_bytes = header.vector_count.div_ceil(NODES_PER_BASE as u64) * 8;
    input.pread(&mut [ReadRequest::new(section + first as u64 * 8, &mut bases)])?;
    input.pread(&mut [ReadRequest::new(
        section + base_bytes + start as u64 * 2,
        &mut offsets,
    )])?;
    let section = header.sections.adjacency;
    for (_, offset) in selected {
        let node = *offset as usize;
        let base = (&bases[(node / NODES_PER_BASE - first) * 8..]).get_u64_le();
        let relative = (&offsets[(node - start) * 2..]).get_u16_le();
        let position = base
            .checked_add(u64::from(relative))
            .filter(|&end| end <= section.length)
            .and_then(|end| end.checked_sub(u64::from(header.vector_record_size)))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "Invalid DiskANN vector offset")
            })?;
        *offset = section.offset + position;
    }
    Ok(())
}
