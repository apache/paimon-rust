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

//! Data Evolution DIFF selects visible end rows by their stable row IDs.

use super::{
    group_by_overlapping_row_id, DataSplit, Plan, RowRange, ScanStats, Snapshot, SnapshotScanMode,
    TableScan, TableScanKind, ROW_ID_FIELD_NAME,
};
use crate::table::row_id_predicate::intersect_sorted_ranges;
use crate::table::source::column_update_range;
use crate::table::ArrowRecordBatchStream;
use crate::{Error, Result};
use arrow_array::{Array, Int64Array, RecordBatch};
use futures::{Stream, TryStreamExt};
use std::sync::Arc;

impl TableScan<'_> {
    pub(crate) async fn plan_de_diff(
        &self,
        before: &Snapshot,
        after: &Snapshot,
        stats: &mut ScanStats,
    ) -> Result<Plan> {
        let TableScanKind::Paimon(scan) = &self.0 else {
            return Err(Error::Unsupported {
                message: "DIFF needs a Paimon Data Evolution table".into(),
            });
        };
        scan.validate_read_options()?;
        if self.has_row_position_selection()
            || self.has_chunk_shuffle()
            || self.has_global_index_result()
        {
            return Err(Error::Unsupported {
                message: "DE DIFF cannot combine with physical row selections, chunk shuffle or supplied index results".into(),
            });
        }

        // Use the end schema on both sides. Output projection, predicates and
        // limits belong only to the final scan, never to the comparison.
        let table = scan.table.copy_with_resolved_snapshot(after).await?;
        let mut builder = table.new_read_builder();
        let mut names = table
            .schema()
            .fields()
            .iter()
            .map(|f| f.name())
            .collect::<Vec<_>>();
        names.push(ROW_ID_FIELD_NAME);
        builder.with_projection(&names)?;
        let source = builder.new_scan();
        let left = source
            .plan_selected_snapshot(before.clone(), SnapshotScanMode::All)
            .await?;
        let right = source
            .plan_selected_snapshot(after.clone(), SnapshotScanMode::All)
            .await?;
        let (left, right) = changed_groups(groups(left)?, groups(right)?);
        let read = builder.new_read()?.with_parallelism(1)?.with_ordered(true);
        let mut changed = changed_rows(read.to_arrow(&left)?, read.to_arrow(&right)?).await?;
        if let Some(ranges) = &scan.row_ranges {
            changed = intersect_sorted_ranges(&changed, ranges);
        }
        if changed.is_empty() {
            return Ok(Plan::new(Vec::new()).with_snapshot_id(after.id()));
        }
        let output = scan.clone().with_row_ranges(changed);
        let fields = output.projected_read_field_ids()?;
        let plan = output.plan_snapshot(after, fields.as_ref(), stats).await?;
        output.finish_plan(plan).await
    }
}

// Split packing and physical boundaries can change between endpoints.
fn groups(plan: Plan) -> Result<Vec<(RowRange, DataSplit)>> {
    let mut groups = Vec::new();
    for split in plan.into_splits() {
        for files in group_by_overlapping_row_id(split.data_files().to_vec()) {
            let range = column_update_range(&files)?;
            groups.push((range, split.for_data_evolution_files(files)));
        }
    }
    groups.sort_by_key(|(range, _)| range.from());
    if groups
        .windows(2)
        .any(|pair| pair[0].0.to() >= pair[1].0.from())
    {
        return Err(invalid("Overlapping Data Evolution row-ID groups"));
    }
    Ok(groups)
}

// Identical immutable file groups, including their deletion masks, need no I/O.
fn changed_groups(
    mut left: Vec<(RowRange, DataSplit)>,
    right: Vec<(RowRange, DataSplit)>,
) -> (Vec<DataSplit>, Vec<DataSplit>) {
    let mut changed = Vec::new();
    let mut ranges = Vec::new();
    for (range, split) in right {
        if let Ok(i) = left.binary_search_by_key(&range.from(), |(r, _)| r.from()) {
            let old = &left[i].1;
            if old.data_files() == split.data_files()
                && old.data_deletion_files() == split.data_deletion_files()
            {
                continue;
            }
        }
        ranges.push(range);
        changed.push(split);
    }
    left.retain(|(range, _)| {
        let pos = ranges.partition_point(|r| r.to() < range.from());
        ranges.get(pos).is_some_and(|r| r.from() <= range.to())
    });
    (left.into_iter().map(|(_, split)| split).collect(), changed)
}

fn invalid(message: &str) -> Error {
    Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

fn rows(
    mut stream: ArrowRecordBatchStream,
) -> impl Stream<Item = Result<(i64, Arc<RecordBatch>, usize)>> {
    async_stream::try_stream! {
        let mut previous = None;
        while let Some(batch) = stream.try_next().await? {
            let batch = Arc::new(batch);
            let ids = batch.column_by_name(ROW_ID_FIELD_NAME)
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .ok_or_else(|| invalid("DE DIFF requires a BIGINT _ROW_ID"))?;
            for (index, id) in ids.iter().enumerate() {
                let id = id.ok_or_else(|| invalid("DE DIFF requires non-null _ROW_ID"))?;
                if previous.is_some_and(|last| id <= last) {
                    Err(invalid("DE DIFF requires increasing row IDs"))?;
                }
                previous = Some(id);
                yield (id, Arc::clone(&batch), index);
            }
        }
    }
}

// Merge the two ordered streams, retaining only the current batches and
// coalesced result ranges. Missing end rows are deletions, never output.
async fn changed_rows(
    before: ArrowRecordBatchStream,
    after: ArrowRecordBatchStream,
) -> Result<Vec<RowRange>> {
    let mut left = Box::pin(rows(before));
    let mut right = Box::pin(rows(after));
    let mut old = left.try_next().await?;
    let mut ranges: Vec<RowRange> = Vec::new();
    while let Some((id, batch, index)) = right.try_next().await? {
        while old.as_ref().is_some_and(|(key, _, _)| *key < id) {
            old = left.try_next().await?;
        }
        if let Some((key, previous, pos)) = &old {
            if *key == id
                && previous
                    .columns()
                    .iter()
                    .zip(batch.columns())
                    .all(|(a, b)| a.slice(*pos, 1).as_ref() == b.slice(index, 1).as_ref())
            {
                continue;
            }
        }
        match ranges.last_mut() {
            Some(last) if last.to().checked_add(1) == Some(id) => {
                *last = RowRange::new(last.from(), id)
            }
            _ => ranges.push(RowRange::new(id, id)),
        }
    }
    Ok(ranges)
}
