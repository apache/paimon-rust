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

//! A PK search hit is a file-local position, not a table-wide row ID.
use super::{DataFileReader, PaimonTableRead, TableRead, TableReadKind};
use crate::spec::should_read_pk_index_source;
use crate::table::pk_vector_indexed_split_read::expand_ranges;
use crate::table::{merge_row_ranges, ArrowRecordBatchStream, DataSplit, Plan, RowRange};
use arrow_array::UInt64Array;
use arrow_schema::SchemaRef;
use futures::{stream, TryStreamExt};
use std::collections::HashMap;

type Output = (SchemaRef, ArrowRecordBatchStream);

/// Keep each plan's authorization, split order and limit independent. Only
/// compatible primary-key position selections can share physical reads.
pub async fn read_plans(
    read: &TableRead<'_>,
    plans: &[&Plan],
    include_row_kind: bool,
) -> crate::Result<Vec<Output>> {
    let mut authorized = Vec::with_capacity(plans.len());
    for plan in plans {
        authorized.push(read.authorize_splits(plan.splits()).await?);
    }
    if let TableReadKind::Paimon(inner) = &read.kind {
        if !include_row_kind && can_share(inner) {
            if let Some(groups) = group_files(&authorized) {
                if let Some(outputs) = read_shared(inner, groups, plans.len()).await? {
                    return Ok(outputs);
                }
            }
        }
    }
    authorized
        .iter()
        .map(|splits| crate::table::internal::read_arrow(read, splits, include_row_kind))
        .collect()
}

fn can_share(read: &PaimonTableRead<'_>) -> bool {
    !read.table.schema().primary_keys().is_empty()
        && !read.table.schema().core_options().query_auth_enabled()
        && !read.update_read
        && read.data_predicates.is_empty()
        && read.partition_predicate.is_none()
        && !read.resolves_inline_views()
        && read
            .table
            .schema()
            .core_options()
            .blob_view_fields()
            .is_empty()
}

struct FileGroup {
    split: DataSplit,
    requests: Vec<(usize, usize, Vec<RowRange>)>,
}

fn group_files(plans: &[Vec<DataSplit>]) -> Option<Vec<FileGroup>> {
    let mut files = HashMap::new();
    let mut groups: Vec<FileGroup> = Vec::new();
    let mut shared = false;
    for (query, splits) in plans.iter().enumerate() {
        for (order, split) in splits.iter().enumerate() {
            let [file] = split.data_files() else {
                return None;
            };
            if !should_read_pk_index_source(file)
                || split.is_streaming()
                || split.diff_before.is_some()
                || split.query_auth_required()
            {
                return None;
            }
            let ranges = split.row_ranges()?;
            if ranges.is_empty()
                || ranges
                    .iter()
                    .any(|r| r.from() < 0 || r.to() < r.from() || r.to() >= file.row_count)
            {
                return None;
            }
            let key = (
                split.snapshot_id(),
                split.partition().to_serialized_bytes(),
                split.bucket(),
                &file.file_name,
            );
            let normalized = split.clone().with_selected_row_ranges(Vec::new());
            let id = *files.entry(key).or_insert_with(|| {
                groups.push(FileGroup {
                    split: normalized.clone(),
                    requests: Vec::new(),
                });
                groups.len() - 1
            });
            let group = &mut groups[id];
            // Different file metadata or deletion vectors must never share a reader.
            if group.split != normalized
                || group.requests.last().is_some_and(|(id, _, _)| *id == query)
            {
                return None;
            }
            shared |= !group.requests.is_empty();
            group
                .requests
                .push((query, order, merge_row_ranges(ranges.to_vec())));
        }
    }
    shared.then_some(groups)
}

async fn read_shared(
    read: &PaimonTableRead<'_>,
    groups: Vec<FileGroup>,
    count: usize,
) -> crate::Result<Option<Vec<Output>>> {
    let schema = crate::arrow::build_target_arrow_schema(&read.read_type)?;
    let options = read.table.schema().core_options();
    let mut unbounded = read.clone();
    unbounded.limit = None;
    let mut outputs = vec![Vec::new(); count];
    for group in groups {
        let mut ranges = merge_row_ranges(
            group
                .requests
                .iter()
                .flat_map(|(_, _, r)| r.iter().cloned())
                .collect(),
        );
        let file = &group.split.data_files()[0];
        let mut positions = expand_ranges(&ranges, file.row_count)?;
        if group.split.deletion_file_for_data_file_index(0).is_some() {
            let factory = read
                .new_data_file_reader()?
                .build_split_dv_factory(&group.split)
                .await?;
            if let Some(dv) =
                DataFileReader::deletion_vector_for_file(factory.as_ref(), &file.file_name)
            {
                positions.retain(|&p| !dv.is_deleted(p as u64));
                if positions.is_empty() {
                    continue;
                }
                ranges = merge_row_ranges(positions.iter().map(|&p| RowRange::new(p, p)).collect());
            }
        }
        // Use the regular PK reader, including LSM merge and retract handling.
        // Even a compact file can contain old retracts or repeated keys. If
        // merging changed cardinality the results cannot be mapped by position.
        let split = group.split.with_visible_positions(ranges);
        let batches = unbounded
            .read_pk(&[split], &options)?
            .try_collect::<Vec<_>>()
            .await?;
        if batches.iter().map(|b| b.num_rows()).sum::<usize>() != positions.len() {
            return Ok(None);
        }
        let mut offset = 0;
        for values in batches {
            let positions = &positions[offset..offset + values.num_rows()];
            offset += values.num_rows();
            for (query, order, ranges) in &group.requests {
                let indices = UInt64Array::from_iter_values(ranges.iter().flat_map(|r| {
                    let start = positions.partition_point(|&p| p < r.from());
                    let end = positions.partition_point(|&p| p <= r.to());
                    start as u64..end as u64
                }));
                if indices.is_empty() {
                    continue;
                }
                let first = indices.value(0);
                // Contiguous selections can share the original Arrow buffers.
                // A noncontiguous selection needs a gather in physical order.
                let rows = if indices.value(indices.len() - 1) - first + 1 == indices.len() as u64 {
                    values.slice(first as usize, indices.len())
                } else {
                    arrow_select::take::take_record_batch(&values, &indices).map_err(arrow_error)?
                };
                outputs[*query].push((*order, rows));
            }
        }
    }
    outputs
        .into_iter()
        .map(|mut batches| {
            batches.sort_by_key(|(order, _)| *order);
            let batches = batches.into_iter().map(|(_, batch)| Ok(batch));
            // Ordinary reads enforce the per-query limit before opening managed
            // BLOB ranges, including ARRAY and MAP elements.
            let stream = read
                .resolving_primary_key_blobs(&options, |_| Ok(Box::pin(stream::iter(batches))))?;
            Ok((schema.clone(), stream))
        })
        .collect::<crate::Result<Vec<_>>>()
        .map(Some)
}

fn arrow_error(error: arrow_schema::ArrowError) -> crate::Error {
    crate::Error::UnexpectedError {
        message: error.to_string(),
        source: Some(Box::new(error)),
    }
}
