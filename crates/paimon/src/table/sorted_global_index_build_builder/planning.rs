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

//! Planning of uncovered, row-range-aligned index shards.

use crate::spec::{
    bucket_dir_name, BinaryRow, CoreOptions, DataField, DataFileMeta, FileKind, ManifestEntry,
    PartitionComputer,
};
use crate::table::global_index_build_common::vector::VectorIndexShard;
use crate::table::source::{exclude_row_ranges, is_data_evolution_normal_file};
use crate::table::RowRange;
use crate::{Error, Result};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SortedGlobalIndexShard {
    pub partition: BinaryRow,
    pub partition_bytes: Vec<u8>,
    pub files: Vec<DataFileMeta>,
    pub row_range_start: i64,
    pub row_range_end: i64,
    pub(super) snapshot_id: i64,
    pub(super) source_bucket: i32,
    pub(super) total_buckets: i32,
    pub(super) bucket_path: String,
}

impl From<SortedGlobalIndexShard> for VectorIndexShard {
    fn from(shard: SortedGlobalIndexShard) -> Self {
        Self {
            partition: shard.partition,
            partition_bytes: shard.partition_bytes,
            files: shard.files,
            row_range_start: shard.row_range_start,
            row_range_end: shard.row_range_end,
            snapshot_id: shard.snapshot_id,
            source_bucket: shard.source_bucket,
            total_buckets: shard.total_buckets,
            bucket_path: shard.bucket_path,
        }
    }
}

impl From<&VectorIndexShard> for SortedGlobalIndexShard {
    fn from(shard: &VectorIndexShard) -> Self {
        Self {
            partition: shard.partition.clone(),
            partition_bytes: shard.partition_bytes.clone(),
            files: shard.files.clone(),
            row_range_start: shard.row_range_start,
            row_range_end: shard.row_range_end,
            snapshot_id: shard.snapshot_id,
            source_bucket: shard.source_bucket,
            total_buckets: shard.total_buckets,
            bucket_path: shard.bucket_path.clone(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(in crate::table) fn plan_sorted_index_shards(
    table_location: &str,
    partition_keys: &[String],
    schema_fields: &[DataField],
    core_options: &CoreOptions,
    snapshot_id: i64,
    entries: Vec<ManifestEntry>,
    records_per_range: i64,
    indexed: &[RowRange],
) -> Result<Vec<SortedGlobalIndexShard>> {
    if records_per_range <= 0 {
        return Err(Error::DataInvalid {
            message: format!(
                "Option 'sorted-index.records-per-range' must be greater than 0, got: {records_per_range}"
            ),
            source: None,
        });
    }

    let mut by_partition_bucket = HashMap::<_, Vec<_>>::new();
    for entry in entries {
        if *entry.kind() != FileKind::Add {
            continue;
        }
        let Some((from, to)) = entry.file().row_id_range() else {
            return Err(Error::DataInvalid {
                message: format!(
                    "Data file '{}' is missing first_row_id; cannot build a complete sorted global index",
                    entry.file().file_name
                ),
                source: None,
            });
        };
        let (partition, bucket, total_buckets, file) = entry.into_parts();
        by_partition_bucket
            .entry((partition, bucket, total_buckets))
            .or_default()
            .push((RowRange::new(from, to), file));
    }

    let mut result = Vec::new();
    for ((partition_bytes, source_bucket, total_buckets), mut files) in by_partition_bucket {
        let partition = if partition_keys.is_empty() {
            BinaryRow::new(0)
        } else {
            BinaryRow::from_serialized_bytes(&partition_bytes)?
        };
        let bucket_path = bucket_path(
            table_location,
            partition_keys,
            schema_fields,
            core_options,
            &partition,
            source_bucket,
        )?;
        let coverage: Vec<_> = files
            .iter()
            .filter(|(_, file)| is_data_evolution_normal_file(file))
            .map(|(range, _)| range.clone())
            .collect();
        let build_segments = exclude_row_ranges(&coverage, indexed);
        files.sort_by(|(left, left_file), (right, right_file)| {
            left.from()
                .cmp(&right.from())
                .then_with(|| {
                    is_data_evolution_normal_file(right_file)
                        .cmp(&is_data_evolution_normal_file(left_file))
                })
                .then_with(|| left_file.file_name.cmp(&right_file.file_name))
        });
        let mut files = files.into_iter().peekable();
        let mut overlapping: Vec<(i64, DataFileMeta)> = Vec::new();
        for seg in build_segments {
            let start_range = seg.from() / records_per_range;
            let end_range = seg.to() / records_per_range;
            for range_id in start_range..=end_range {
                let range_start = range_id * records_per_range;
                let range_end = range_start.saturating_add(records_per_range - 1);
                let row_range_start = seg.from().max(range_start);
                let row_range_end = seg.to().min(range_end);
                // Shards are ordered by row ID. Keep each overlapping file until its
                // last row falls before the next shard, including column sidecars.
                overlapping.retain(|(end, _)| *end >= row_range_start);
                while let Some((range, file)) =
                    files.next_if(|(range, _)| range.from() <= row_range_end)
                {
                    if range.to() >= row_range_start {
                        overlapping.push((range.to(), file));
                    }
                }
                result.push(SortedGlobalIndexShard {
                    partition: partition.clone(),
                    partition_bytes: partition_bytes.clone(),
                    files: overlapping.iter().map(|(_, file)| file.clone()).collect(),
                    row_range_start,
                    row_range_end,
                    snapshot_id,
                    source_bucket,
                    total_buckets,
                    bucket_path: bucket_path.clone(),
                });
            }
        }
    }
    result.sort_by(|a, b| {
        a.partition
            .to_serialized_bytes()
            .cmp(&b.partition.to_serialized_bytes())
            .then(a.source_bucket.cmp(&b.source_bucket))
            .then(a.row_range_start.cmp(&b.row_range_start))
    });
    Ok(result)
}

fn bucket_path(
    table_location: &str,
    partition_keys: &[String],
    schema_fields: &[DataField],
    core_options: &CoreOptions,
    partition: &BinaryRow,
    bucket: i32,
) -> Result<String> {
    let data_root =
        crate::spec::data_file_path(table_location, core_options.data_file_path_directory());
    let base = data_root.trim_end_matches('/');
    if partition_keys.is_empty() {
        return Ok(format!("{base}/{}", bucket_dir_name(bucket)));
    }
    let computer = PartitionComputer::new(
        partition_keys,
        schema_fields,
        core_options.partition_default_name(),
        core_options.legacy_partition_name(),
    )?;
    Ok(format!(
        "{base}/{}{}",
        computer.generate_partition_path(partition)?,
        bucket_dir_name(bucket)
    ))
}
