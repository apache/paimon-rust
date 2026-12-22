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

//! Common utilities for Paimon.

pub(crate) mod date_time;
pub use date_time::format_iso_timestamp;
pub(crate) mod decimal;
pub(crate) mod number;
pub mod options;

pub use options::{CatalogOptions, FuseOptions, Options};

/// Estimate a decoded bitmap's cache weight, including its container allocations.
pub(crate) fn roaring_bitmap_retained_bytes(bitmap: &roaring::RoaringBitmap) -> usize {
    let stats = bitmap.statistics();
    // In roaring 0.11.4 the bitset statistic is a bit count, and array
    // capacity is scaled by sizeof(u32) despite storing u16 offsets.
    // Each bitmap container owns 65,536 bits, independent of cardinality.
    let bitset_bytes = u64::from(stats.n_bitset_containers) * (65_536 / 8);
    let array_bytes =
        (stats.n_bytes_array_containers / 2).max(u64::from(stats.n_values_array_containers) * 2);
    let bytes = array_bytes
        .saturating_add(bitset_bytes)
        .saturating_add(stats.n_bytes_run_containers)
        .saturating_add(u64::from(stats.n_containers).saturating_mul(64))
        .saturating_add(64);
    usize::try_from(bytes).unwrap_or(usize::MAX)
}
