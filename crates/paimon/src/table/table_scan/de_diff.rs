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
use crate::spec::{CommitKind, ManifestList};
use crate::table::compact::diff_values_equal;
use crate::table::row_id_predicate::intersect_sorted_ranges;
use crate::table::source::{column_update_range, merge_row_ranges};
use crate::table::table_read::configured_parquet_read_budget;
use crate::table::{ArrowRecordBatchStream, Table};
use crate::{Error, Result};
use arrow_array::{Array, Int64Array, RecordBatch};
use futures::{Stream, TryStreamExt};
use std::collections::{HashMap, HashSet};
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
        let mut table = scan.table.copy_with_resolved_snapshot(after).await?;
        if table.schema().core_options().blob_as_descriptor() {
            // Rewriting identical bytes can change the descriptor's physical location.
            table = table.copy_with_options(HashMap::from([(
                "blob-as-descriptor".into(),
                "false".into(),
            )]));
        }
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
        let (left, right) = (groups(left)?, groups(right)?);
        check_stable_row_ids(&table, before, after, &left, &right).await?;
        let (left, right, mut changed) = changed_groups(left, right);
        if !right.is_empty() {
            let fields = comparison_fields(&table, &left, &right).await?;
            if !fields.is_empty() && before.schema_id() != after.schema_id() {
                check_comparison_schema(&table, before.schema_id()).await?;
            }
            let mut columns = table
                .schema()
                .fields()
                .iter()
                .filter(|field| fields.contains(&field.id()))
                .map(|field| field.name())
                .collect::<Vec<_>>();
            columns.push(ROW_ID_FIELD_NAME);
            builder.with_projection(&columns)?;
            // One input can hold every prefetch permit while the merge waits
            // for the other input. Keep both ordered cursors demand-driven.
            let budget = configured_parquet_read_budget(&table)?;
            builder.with_parquet_read_budget(Arc::new(budget.without_prefetch()));
            let read = builder.new_read()?.with_parallelism(1)?.with_ordered(true);
            changed.extend(changed_rows(read.to_arrow(&left)?, read.to_arrow(&right)?).await?);
        }
        let mut changed = merge_row_ranges(changed);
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

// Java validates the full schema before narrowing the comparison projection.
// With the end schema, a newly added field must read as null on the old side.
async fn check_comparison_schema(table: &Table, start_id: i64) -> Result<()> {
    let start = table.schema_manager().schema(start_id).await?;
    let mut old = start
        .fields()
        .iter()
        .map(|f| (f.id(), f.data_type()))
        .collect::<HashMap<_, _>>();
    let compatible = table
        .schema()
        .fields()
        .iter()
        .all(|field| match old.remove(&field.id()) {
            Some(data_type) => data_type == field.data_type(),
            None => {
                field.data_type().is_nullable()
                    && field.default_value().is_none()
                    && field.generation_expression().is_none()
            }
        });
    if !compatible || !old.is_empty() {
        return Err(invalid(
            "Data Evolution DIFF cannot compare incompatible schemas",
        ));
    }
    Ok(())
}

// As in SnapshotReaderImpl.collectComparisonFields, a removed update can
// expose an older value. Compare columns written by either added or removed
// files, leaving unchanged payloads (including remote blobs) unopened.
async fn comparison_fields(
    table: &Table,
    left: &[DataSplit],
    right: &[DataSplit],
) -> Result<HashSet<i32>> {
    let mut previous = HashMap::new();
    for split in left {
        for file in split.data_files() {
            previous.insert((split.bucket_path(), file.file_name.as_str()), file);
        }
    }
    let mut changed = Vec::new();
    for split in right {
        for file in split.data_files() {
            let key = (split.bucket_path(), file.file_name.as_str());
            if previous.get(&key) == Some(&file) {
                previous.remove(&key);
            } else {
                changed.push(file);
            }
        }
    }
    let mut cache = super::DataFileFieldIdsCache::new();
    let mut fields = HashSet::new();
    for file in changed.into_iter().chain(previous.into_values()) {
        fields.extend(
            super::data_file_field_ids(
                table.schema().id(),
                table.schema().fields(),
                table.schema_manager(),
                file,
                &mut cache,
            )
            .await?,
        );
    }
    Ok(fields)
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

// Shared immutable files prove stability even when intermediate snapshots
// have expired. Only inspect snapshot headers when that proof is incomplete.
async fn check_stable_row_ids(
    table: &Table,
    before: &Snapshot,
    after: &Snapshot,
    left: &[(RowRange, DataSplit)],
    right: &[(RowRange, DataSplit)],
) -> Result<()> {
    let unstable = || invalid("Cannot rule out row ID reassignment in Data Evolution DIFF");
    let start = before.next_row_id().ok_or_else(unstable)?;
    let end = after.next_row_id().ok_or_else(unstable)?;
    if end < start {
        return Err(unstable());
    }
    let mut live = HashMap::new();
    for (_, split) in right {
        for file in split.data_files() {
            live.insert(
                (split.bucket_path(), file.file_name.as_str()),
                file.row_id_range(),
            );
        }
    }
    let mut shared = Vec::new();
    for (_, split) in left {
        for file in split.data_files() {
            if let Some(range) = live.get(&(split.bucket_path(), file.file_name.as_str())) {
                let (from, to) = file.row_id_range().ok_or_else(unstable)?;
                if *range != Some((from, to)) {
                    return Err(unstable());
                }
                shared.push(RowRange::new(from, to));
            }
        }
    }
    if start == end
        || merge_row_ranges(shared)
            == merge_row_ranges(left.iter().map(|(r, _)| r.clone()).collect())
    {
        return Ok(());
    }

    let manager = table.snapshot_manager();
    let mut current = after.clone();
    while current.id() > before.id() {
        if current
            .properties()
            .is_some_and(|p| p.contains_key("row-id-reassign.plan"))
        {
            return Err(unstable());
        }
        let previous = if current.id() == before.id() + 1 {
            before.clone()
        } else {
            manager
                .try_get_snapshot(current.id() - 1)
                .await?
                .ok_or_else(unstable)?
        };
        let prev = previous.next_row_id().ok_or_else(unstable)?;
        let next = current.next_row_id().ok_or_else(unstable)?;
        if prev > next || (*current.commit_kind() == CommitKind::COMPACT && prev != next) {
            return Err(unstable());
        }
        // Older reassignments can replace the base manifest without setting
        // a plan property. A subsequent compaction may hide the original names.
        if prev < next
            && *current.commit_kind() == CommitKind::OVERWRITE
            && current.delta_record_count().is_none_or(|count| count == 0)
        {
            let path = manager.manifest_path(current.delta_manifest_list());
            if ManifestList::read_with_size(
                table.file_io(),
                &path,
                current.delta_manifest_list_size(),
            )
            .await?
            .is_empty()
            {
                return Err(unstable());
            }
        }
        current = previous;
    }
    Ok(())
}

// Identical immutable file groups, including their deletion masks, need no I/O.
fn changed_groups(
    mut left: Vec<(RowRange, DataSplit)>,
    right: Vec<(RowRange, DataSplit)>,
) -> (Vec<DataSplit>, Vec<DataSplit>, Vec<RowRange>) {
    let mut changed = Vec::new();
    let mut inserted = Vec::new();
    let mut ranges = Vec::new();
    for (range, split) in right {
        let pos = left.partition_point(|(old, _)| old.to() < range.from());
        let Some((old_range, old)) = left.get(pos).filter(|(r, _)| r.from() <= range.to()) else {
            // All visible rows are new. The final scan applies deletion vectors
            // and projection without opening unrequested columns here.
            inserted.push(range);
            continue;
        };
        if *old_range == range
            && old.data_files() == split.data_files()
            // Split packing can represent an untouched group with either
            // no deletion array or one empty slot per file.
            && (0..split.data_files().len()).all(|i| {
                old.deletion_file_for_data_file_index(i) == split.deletion_file_for_data_file_index(i)
            })
        {
            continue;
        }
        ranges.push(range);
        changed.push(split);
    }
    left.retain(|(range, _)| {
        let pos = ranges.partition_point(|r| r.to() < range.from());
        ranges.get(pos).is_some_and(|r| r.from() <= range.to())
    });
    (
        left.into_iter().map(|(_, split)| split).collect(),
        changed,
        inserted,
    )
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
                    .all(|(a, b)| diff_values_equal(&a.slice(*pos, 1), &b.slice(index, 1)))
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
