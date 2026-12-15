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

mod diskann;

use super::*;
use crate::vector_search::{canonical_distance, VectorDistanceRange};
use paimon_vindex_core::range::{Bound, DistanceBand, RangeSearchParams};

const CHUNK_SIZE: usize = 4096;

fn range_params(
    metadata: &VectorIndexMetadata,
    band: Option<DistanceBand>,
    params: VectorSearchParams,
) -> crate::Result<Option<RangeSearchParams>> {
    let error = |message: &str| crate::Error::ConfigInvalid {
        message: message.into(),
    };
    match (metadata.index_type, params.search_width) {
        (IndexType::DiskAnn, SearchWidth::IvfNProbe) => {
            Err(error("ivf.nprobe cannot be used for DiskANN range search"))
        }
        (IndexType::DiskAnn, SearchWidth::DiskAnnLSearch) => {
            Ok(band.map(|band| RangeSearchParams::diskann(band, params.width)))
        }
        (IndexType::DiskAnn, SearchWidth::Auto) => {
            Ok(band.map(|band| RangeSearchParams::diskann(band, 1).with_exhaustive(true)))
        }
        (_, SearchWidth::DiskAnnLSearch) => Err(error(
            "diskann.l_search cannot be used for IVF range search",
        )),
        (_, SearchWidth::IvfNProbe) if params.width == 0 => {
            Err(error("ivf.nprobe must be positive for range search"))
        }
        (_, SearchWidth::IvfNProbe) => {
            Ok(band.map(|band| RangeSearchParams::ivf(band, params.width)))
        }
        (_, SearchWidth::Auto) => Ok(band.map(|band| RangeSearchParams::ivf(band, metadata.nlist))),
    }
}

impl VindexVectorGlobalIndexReader {
    /// Keep distances until PK position ranking is complete. A round trip via
    /// the public score can collapse distinct small L2 distances to zero.
    pub(crate) fn search_loaded_range_distances(
        &mut self,
        searches: &[impl Borrow<VectorSearch>],
        range: VectorDistanceRange,
        best_first: impl Fn(&(u64, f32), &(u64, f32)) -> std::cmp::Ordering + Sync,
    ) -> crate::Result<Vec<Option<HashMap<u64, f32>>>> {
        let metadata = self
            .metadata
            .as_ref()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "vindex metadata not initialized".into(),
                source: None,
            })?;
        let prepared = prepare_batch_searches(metadata, &self.options, searches, false, None)?;
        let mut results = vec![None; searches.len()];
        let band = range.native_band(metadata.metric)?;
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "vindex reader not initialized".into(),
                source: None,
            })?;
        for (mut group, indices) in group_searches(prepared) {
            // An empty band still needs the index-specific option checks.
            let Some(mut params) = range_params(metadata, band, group.params)? else {
                continue;
            };
            let limit = group.params.top_k;
            let reduce = |rows: &mut Vec<(u64, f32)>| {
                if rows.len() > limit {
                    rows.select_nth_unstable_by(limit, &best_first);
                    rows.truncate(limit);
                }
            };
            // A native consumer delivers bounded blocks, regardless of the
            // number of matches. Do not size the working set from the final K.
            group.params.top_k = CHUNK_SIZE;
            let parallelism = self.batch_index_parallelism;
            let chunk_size = native_batch_chunk_size(metadata, &group, parallelism);
            let budget = native_batch_memory_reservation(parallelism).max(1);
            // IVF shares the outer admission budget but rejects DiskANN tuning.
            if metadata.index_type == IndexType::DiskAnn {
                params = params.with_max_working_bytes(budget);
            }
            for indices in indices.chunks(chunk_size) {
                let _permit = acquire_native_batch_memory(budget);
                let mut queries: Vec<_> = indices
                    .iter()
                    .flat_map(|&idx| searches[idx].borrow().vector.iter().copied())
                    .collect();
                let mut candidates = vec![Vec::new(); indices.len()];
                // Reduce by blocks so wide ranges take linear work even for
                // small K, while bounding temporary hits for each query.
                let reduce_at = limit.saturating_mul(2).max(CHUNK_SIZE);
                let mut offer = |query: usize, label, distance| {
                    let out = &mut candidates[query];
                    out.push((label, distance));
                    if out.len() >= reduce_at {
                        reduce(out);
                    }
                };
                // With no finite upper cut even an explicit l_search falls
                // back to an exhaustive scan in vindex.
                let exhaustive = group.params.search_width == SearchWidth::Auto
                    || params.band().raw_upper() == Bound::Unbounded;
                if let (VIndexReader::DiskAnn(index), Some(input)) = (
                    &mut *reader,
                    self.diskann_f32_input.as_mut().filter(|_| exhaustive),
                ) {
                    let filter = searches[indices[0]].borrow().effective_include_row_ids();
                    diskann::scan_f32(
                        index,
                        input,
                        &mut queries,
                        filter,
                        range,
                        budget,
                        &mut offer,
                    )?;
                } else {
                    reader
                        .range_search_batch_consume(
                            &queries,
                            indices.len(),
                            params,
                            CHUNK_SIZE,
                            group.filter_bytes.as_deref(),
                            &mut |query, hits| {
                                for &(label, raw) in hits {
                                    if label < 0 || !raw.is_finite() {
                                        return Err(io::Error::new(
                                            io::ErrorKind::InvalidData,
                                            "Invalid vector range hit",
                                        ));
                                    }
                                    let distance = canonical_distance(raw, metadata.metric);
                                    if range.contains(distance) {
                                        offer(query, label as u64, distance);
                                    }
                                }
                                Ok(())
                            },
                        )
                        .map_err(|e| crate::Error::DataInvalid {
                            message: format!("paimon-vindex-core range search failed: {e}"),
                            source: Some(Box::new(e)),
                        })?;
                }
                for (&idx, mut rows) in indices.iter().zip(candidates) {
                    if !rows.is_empty() {
                        reduce(&mut rows);
                        results[idx] = Some(rows.into_iter().collect());
                    }
                }
            }
        }
        Ok(results)
    }
}
