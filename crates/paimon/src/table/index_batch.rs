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
use super::{PaimonTableRead, TableRead, TableReadKind};
use crate::spec::should_read_pk_index_source;
use crate::table::pk_vector_indexed_split_read::expand_ranges;
use crate::table::{merge_row_ranges, ArrowRecordBatchStream, DataSplit, Plan, RowRange};
use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::SchemaRef;
use futures::{stream, TryStreamExt};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::OnceCell;

/// Use the ordinary ordered split scheduler for every plan. Only physical
/// positions inside a compatible PK file can be shared across readers.
pub async fn read_plans(
    mut read: TableRead<'_>,
    plans: &[&Plan],
    include_row_kind: bool,
) -> crate::Result<Vec<(SchemaRef, ArrowRecordBatchStream)>> {
    let mut authorized = Vec::with_capacity(plans.len());
    for plan in plans {
        authorized.push(read.authorize_splits(plan.splits()).await?);
    }
    if let TableReadKind::Paimon(inner) = &mut read.kind {
        if !include_row_kind && plans.len() > 1 && can_share(inner) {
            inner.shared_files = SharedFiles::new(
                &authorized,
                inner.table.schema().core_options().read_batch_size()?,
            );
        }
    }
    authorized
        .iter()
        .map(|splits| crate::table::internal::read_arrow(&read, splits, include_row_kind))
        .collect()
}

fn can_share(read: &PaimonTableRead<'_>) -> bool {
    !read.table.schema().primary_keys().is_empty()
        && !read.table.schema().core_options().query_auth_enabled()
        && !read.update_read
        && read.limit != Some(0)
        && read.resources.is_none()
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

// Readers may be drained in any order or abandoned. Never wait for another
// reader to release space. Large lookups use the ordinary streaming reader.
const MAX_SHARED_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug)]
pub(super) struct SharedFiles {
    files: HashMap<String, SharedFile>,
    remaining: AtomicUsize,
}

#[derive(Debug)]
struct SharedFile {
    split: DataSplit,
    rows: usize,
    cached: OnceCell<Option<SharedBatch>>,
}

#[derive(Debug)]
struct SharedBatch {
    positions: Vec<i64>,
    batch: RecordBatch,
}

impl SharedFiles {
    fn new(plans: &[Vec<DataSplit>], batch_size: usize) -> Option<Arc<Self>> {
        let mut groups = HashMap::new();
        for split in plans.iter().flatten() {
            let [file] = split.data_files() else { continue };
            let Some(ranges) = split.row_ranges() else {
                continue;
            };
            if !should_read_pk_index_source(file)
                || split.is_streaming()
                || split.diff_before.is_some()
                || split.query_auth_required()
                || ranges.is_empty()
                || ranges
                    .iter()
                    .any(|r| r.from() < 0 || r.to() < r.from() || r.to() >= file.row_count)
            {
                return None;
            }
            let normalized = split.clone().with_selected_row_ranges(Vec::new());
            let (first, count, union) = groups
                .entry(&file.file_name)
                .or_insert_with(|| (normalized.clone(), 0, Vec::new()));
            // Includes snapshot, partition, bucket, file metadata and DV.
            if *first == normalized {
                *count += 1;
                union.extend_from_slice(ranges);
            }
        }
        let mut files = HashMap::new();
        for (name, (split, count, ranges)) in groups {
            if count < 2 {
                continue;
            }
            let ranges = merge_row_ranges(ranges);
            let rows = usize::try_from(ranges.iter().map(RowRange::count).sum::<i64>()).ok()?;
            if rows > batch_size || rows > MAX_SHARED_BYTES / size_of::<i64>() {
                continue;
            }
            files.insert(
                name.clone(),
                SharedFile {
                    split: split.with_selected_row_ranges(ranges),
                    rows,
                    cached: OnceCell::new(),
                },
            );
        }
        (!files.is_empty()).then(|| {
            Arc::new(Self {
                files,
                remaining: AtomicUsize::new(MAX_SHARED_BYTES),
            })
        })
    }

    pub(super) fn read(
        self: &Arc<Self>,
        read: &PaimonTableRead<'_>,
        split: &DataSplit,
    ) -> crate::Result<Option<ArrowRecordBatchStream>> {
        let [file] = split.data_files() else {
            return Ok(None);
        };
        let Some(group) = self.files.get(&file.file_name) else {
            return Ok(None);
        };
        let Some(ranges) = split.row_ranges() else {
            return Ok(None);
        };
        if split.clone().with_selected_row_ranges(Vec::new())
            != group.split.clone().with_selected_row_ranges(Vec::new())
        {
            return Ok(None);
        }
        let ranges = merge_row_ranges(ranges.to_vec());
        if let Some(cached) = group.cached.get() {
            return Ok(cached.as_ref().map(|rows| {
                Box::pin(stream::iter([rows.select(&ranges)])) as ArrowRecordBatchStream
            }));
        }
        let files = Arc::clone(self);
        let name = file.file_name.clone();
        let options = read.table.schema().core_options();
        // Stream construction does no I/O. Only the first reader polls the
        // union; the original split remains available if sharing is unsafe.
        let union = read.read_pk(std::slice::from_ref(&group.split), &options)?;
        let mut individual = read.read_pk(std::slice::from_ref(split), &options)?;
        Ok(Some(Box::pin(async_stream::try_stream! {
            let group = &files.files[&name];
            let cached = group.cached.get_or_try_init(|| group.load(union, &files.remaining)).await?;
            if let Some(rows) = cached {
                yield rows.select(&ranges)?;
            } else {
                while let Some(batch) = individual.try_next().await? {
                    yield batch;
                }
            }
        })))
    }
}

impl SharedFile {
    async fn load(
        &self,
        mut union: ArrowRecordBatchStream,
        remaining: &AtomicUsize,
    ) -> crate::Result<Option<SharedBatch>> {
        // Retain at most one batch. DVs and LSM merges may remove rows,
        // in which case physical positions cannot index the returned batch.
        let Some(batch) = union.try_next().await? else {
            return Ok(None);
        };
        if batch.num_rows() != self.rows {
            return Ok(None);
        }
        let bytes = batch
            .get_array_memory_size()
            .saturating_add(self.rows * size_of::<i64>());
        if remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                left.checked_sub(bytes)
            })
            .is_err()
        {
            return Ok(None);
        }
        let positions = expand_ranges(
            self.split.row_ranges().unwrap(),
            self.split.data_files()[0].row_count,
        )?;
        Ok(Some(SharedBatch { positions, batch }))
    }
}

impl SharedBatch {
    fn select(&self, ranges: &[RowRange]) -> crate::Result<RecordBatch> {
        let indices = UInt64Array::from_iter_values(ranges.iter().flat_map(|r| {
            let start = self.positions.partition_point(|&p| p < r.from());
            let end = self.positions.partition_point(|&p| p <= r.to());
            start as u64..end as u64
        }));
        if indices.is_empty() {
            return Ok(self.batch.slice(0, 0));
        }
        // Contiguous selections can share the original Arrow buffers.
        let first = indices.value(0);
        if indices.value(indices.len() - 1) - first + 1 == indices.len() as u64 {
            Ok(self.batch.slice(first as usize, indices.len()))
        } else {
            arrow_select::take::take_record_batch(&self.batch, &indices).map_err(arrow_error)
        }
    }
}

fn arrow_error(error: arrow_schema::ArrowError) -> crate::Error {
    crate::Error::UnexpectedError {
        message: error.to_string(),
        source: Some(Box::new(error)),
    }
}
