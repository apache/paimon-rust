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
use crate::io::uri_reader::UriInput;
use crate::io::FileIO;
use crate::spec::{BlobDescriptor, CommitKind, ManifestList, VideoFrameDescriptor};
use crate::table::compact::diff_values_equal;
use crate::table::data_evolution_reader::{BlobViewCatalog, BlobViewLookup, ComparisonBlob};
use crate::table::row_id_predicate::intersect_sorted_ranges;
use crate::table::source::{column_update_range, merge_row_ranges};
use crate::table::table_read::configured_parquet_read_budget;
use crate::table::{ArrowRecordBatchStream, Table};
use crate::{Error, Result};
use arrow_array::{Array, Int64Array, LargeBinaryArray, RecordBatch};
use futures::{Stream, TryStreamExt};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

impl TableScan<'_> {
    pub(crate) async fn plan_de_diff(
        &self,
        before: Option<&Snapshot>,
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

        if scan.row_ranges.as_ref().is_some_and(Vec::is_empty)
            || before.is_some_and(|snapshot| snapshot.id() == after.id())
        {
            return Ok(Plan::new(Vec::new()).with_snapshot_id(after.id()));
        }
        let Some(before) = before else {
            let fields = scan.projected_read_field_ids()?;
            let plan = scan.plan_snapshot(after, fields.as_ref(), stats).await?;
            return scan.finish_plan(plan).await;
        };

        // Compare both states under the end schema. Apply output projection,
        // row predicates and limits only to the final scan.
        let mut table = scan.table.with_snapshot_schema(after).await?;
        if table.schema().core_options().blob_as_descriptor() {
            // Rewriting identical bytes can change the descriptor's physical location.
            table = table.copy_with_options(HashMap::from([(
                "blob-as-descriptor".into(),
                "false".into(),
            )]));
        }
        let mut comparison = RowComparison::new(&table);
        if !comparison.views.is_empty() {
            // Preserve the reference until both descriptors are available.
            table = table.copy_with_options(HashMap::from([(
                "blob-view.resolve.enabled".into(),
                "false".into(),
            )]));
        }
        let mut builder = table.new_read_builder();
        // A dropped column can be the only field in a changed file. Retain the
        // complete manifest until we have checked comparison compatibility.
        let mut source = builder.new_scan().with_projected_read_field_ids(None);
        // Both endpoints must see only this worker's buckets before any
        // payload comparison. DE sharding keeps a bucket together.
        if let Some((index, count)) = scan.shard() {
            source = source.with_shard(index, count)?;
        }
        if let Some(bucket) = scan.selected_bucket()? {
            source = source.with_bucket(bucket)?;
        }
        if let TableScanKind::Paimon(source) = &mut source.0 {
            source.partition_filter = scan.partition_filter.clone();
        }
        let left = source
            .plan_selected_snapshot(before.clone(), SnapshotScanMode::All)
            .await?;
        let right = source
            .plan_selected_snapshot(after.clone(), SnapshotScanMode::All)
            .await?;
        let (left, right) = (groups(left)?, groups(right)?);
        check_stable_row_ids(&table, before, after, &left, &right).await?;
        // Restrict both sides before choosing comparison columns or opening
        // BLOBs. Output predicates and limits still belong to the final scan.
        let (left, right) = match scan.row_ranges.as_deref() {
            Some(ranges) => (
                restrict_groups(left, ranges),
                restrict_groups(right, ranges),
            ),
            None => (left, right),
        };
        // Only a complete end group can rule out a match. Pruning the start
        // side by values would turn updates into apparent inserts.
        let predicates = scan.stats_pruning_predicates();
        let right = if predicates.is_empty() {
            right
        } else {
            let mut cache = HashMap::new();
            let mut retained = Vec::with_capacity(right.len());
            for (range, split) in right {
                if super::data_evolution_group_matches_predicates_for_table(
                    &scan.table,
                    split.data_files(),
                    &predicates,
                    &mut cache,
                )
                .await
                {
                    retained.push((range, split));
                }
            }
            retained
        };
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
            let read = builder
                .new_read()?
                .defer_external_blobs()
                .with_parallelism(1)?
                .with_ordered(true);
            changed.extend(
                changed_rows(
                    read.to_arrow(&left)?,
                    read.to_arrow(&right)?,
                    &mut comparison,
                )
                .await?,
            );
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
    let mut normal_schemas = HashSet::new();
    for file in changed.into_iter().chain(previous.into_values()) {
        if file.write_cols.is_none() {
            // An omitted column list describes the normal file schema at
            // write time, which may exclude dedicated BLOB and vector files.
            if normal_schemas.insert(file.schema_id) {
                let schema = table.schema_manager().schema(file.schema_id).await?;
                fields.extend(schema.data_file_fields(None).iter().map(|f| f.id()));
            }
            continue;
        }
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
        if has_row_id_reassignment_plan(&current) {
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

/// Returns `true` only when this snapshot itself committed a row-ID
/// reassignment plan, ignoring properties inherited by later snapshots such as
/// manifest compaction. Matches Java `SerializationAssignment.planFile`.
fn has_row_id_reassignment_plan(snapshot: &Snapshot) -> bool {
    let Some(properties) = snapshot.properties() else {
        return false;
    };
    properties.contains_key("row-id-reassign.plan")
        && properties
            .get("reassign-snapshot-id")
            .is_some_and(|id| id == &snapshot.id().to_string())
}

fn restrict_groups(
    groups: Vec<(RowRange, DataSplit)>,
    requested: &[RowRange],
) -> Vec<(RowRange, DataSplit)> {
    groups
        .into_iter()
        .filter_map(|(range, split)| {
            let start = requested.partition_point(|r| r.to() < range.from());
            let end = requested.partition_point(|r| r.from() <= range.to());
            if start >= end {
                return None;
            }
            let selected =
                intersect_sorted_ranges(std::slice::from_ref(&range), &requested[start..end]);
            Some((range, split.with_selected_row_ranges(selected)))
        })
        .collect()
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
            // An initial DV can only remove rows. Only replacing or
            // clearing a previous DV can restore a row in unchanged files.
            && (0..split.data_files().len()).all(|i| {
                old.deletion_file_for_data_file_index(i).is_none_or(|previous| {
                    Some(previous) == split.deletion_file_for_data_file_index(i)
                })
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
    comparison: &mut RowComparison,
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
            if *key == id && comparison.equal(previous, *pos, &batch, index).await? {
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

/// Java RowDiffSplit.RowComparison compares a video frame by its logical
/// index and the underlying encoded payload, independently of storage path.
struct RowComparison {
    io: FileIO,
    videos: HashSet<String>,
    descriptors: HashSet<String>,
    views: HashSet<String>,
    catalog: Option<BlobViewCatalog>,
    lookup: BlobViewLookup,
    last_pair: Option<(ComparisonBlob, ComparisonBlob, bool)>,
}

impl RowComparison {
    fn new(table: &Table) -> Self {
        let options = table.schema().core_options();
        let catalog = BlobViewCatalog::for_table(table);
        let views = if options.blob_view_resolve_enabled() && catalog.is_some() {
            options.blob_view_fields()
        } else {
            HashSet::new()
        };
        Self {
            io: table.file_io().clone(),
            videos: options.video_frame_fields(),
            descriptors: options.blob_descriptor_fields(),
            views,
            catalog,
            lookup: BlobViewLookup::default(),
            last_pair: None,
        }
    }

    async fn equal(
        &mut self,
        a: &RecordBatch,
        i: usize,
        b: &RecordBatch,
        j: usize,
    ) -> Result<bool> {
        for (column, (left, right)) in a.columns().iter().zip(b.columns()).enumerate() {
            let name = a.schema_ref().field(column).name();
            if self.views.contains(name)
                || self.videos.contains(name)
                || self.descriptors.contains(name)
            {
                let raw_a = crate::table::row_sidecar::is_blob_data(a.schema_ref().field(column));
                let raw_b = crate::table::row_sidecar::is_blob_data(b.schema_ref().field(column));
                if raw_a && raw_b {
                    if left.slice(i, 1) != right.slice(j, 1) {
                        return Ok(false);
                    }
                    continue;
                }
                if raw_a || raw_b {
                    let (data, reference) = if raw_a {
                        (blob_bytes(a, column, i)?, self.blob(b, column, j).await?)
                    } else {
                        (blob_bytes(b, column, j)?, self.blob(a, column, i).await?)
                    };
                    if !equal_materialized(data, reference).await? {
                        return Ok(false);
                    }
                    continue;
                }
                let left = self.blob(a, column, i).await?;
                let right = self.blob(b, column, j).await?;
                if !self.equal_blobs(left, right).await? {
                    return Ok(false);
                }
            } else if !diff_values_equal(&left.slice(i, 1), &right.slice(j, 1)) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    async fn blob(
        &mut self,
        batch: &RecordBatch,
        column: usize,
        row: usize,
    ) -> Result<Option<ComparisonBlob>> {
        let Some(bytes) = blob_bytes(batch, column, row)? else {
            return Ok(None);
        };
        if self.views.contains(batch.schema_ref().field(column).name()) {
            let catalog = self
                .catalog
                .as_ref()
                .ok_or_else(|| invalid("Missing BlobView catalog"))?;
            return self
                .lookup
                .comparison_value(catalog, batch, &self.views, bytes)
                .await;
        }
        if self
            .descriptors
            .contains(batch.schema_ref().field(column).name())
        {
            return Ok(Some(ComparisonBlob {
                io: self.io.clone(),
                payload: BlobDescriptor::deserialize(bytes)?,
                frame_index: None,
            }));
        }
        let frame = VideoFrameDescriptor::deserialize(bytes)?;
        Ok(Some(ComparisonBlob {
            io: self.io.clone(),
            payload: frame.payload_descriptor().clone(),
            frame_index: Some(frame.frame_index()),
        }))
    }

    async fn equal_blobs(
        &mut self,
        left: Option<ComparisonBlob>,
        right: Option<ComparisonBlob>,
    ) -> Result<bool> {
        let (a, b) = match (left, right) {
            (None, None) => return Ok(true),
            (Some(a), Some(b)) if a.frame_index == b.frame_index => (a, b),
            _ => return Ok(false),
        };
        let same_payload = |a: &ComparisonBlob, b: &ComparisonBlob| {
            a.io.shares_backend(&b.io) && a.payload == b.payload
        };
        if same_payload(&a, &b) {
            return Ok(true);
        }
        let (left_len, right_len) = (a.payload.length(), b.payload.length());
        if left_len >= 0 && right_len >= 0 && left_len != right_len {
            return Ok(false);
        }
        if let Some((l, r, equal)) = &self.last_pair {
            if same_payload(l, &a) && same_payload(r, &b) {
                return Ok(*equal);
            }
        }
        let equal = equal_payloads(&a, &b).await?;
        self.last_pair = Some((a, b, equal));
        Ok(equal)
    }
}

fn blob_bytes(batch: &RecordBatch, column: usize, row: usize) -> Result<Option<&[u8]>> {
    let values = batch
        .column(column)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| invalid("DE DIFF expects a binary BLOB column"))?;
    Ok((!values.is_null(row)).then(|| values.value(row)))
}

fn payload_chunks(blob: &ComparisonBlob) -> Result<impl Stream<Item = Result<bytes::Bytes>>> {
    let input = UriInput::new(&blob.io, blob.payload.uri())?;
    let range = blob.payload.range_spec()?;
    Ok(input.payload_chunks(range.offset(), range.length(), 1024 * 1024))
}

async fn equal_materialized(
    data: Option<&[u8]>,
    reference: Option<ComparisonBlob>,
) -> Result<bool> {
    let (mut data, reference) = match (data, reference) {
        (Some(bytes), Some(reference)) => (bytes, reference),
        (None, None) => return Ok(true),
        _ => return Ok(false),
    };
    if reference.payload.length() >= 0 && reference.payload.length() as usize != data.len() {
        return Ok(false);
    }
    let mut chunks = Box::pin(payload_chunks(&reference)?);
    while let Some(bytes) = chunks.try_next().await? {
        let Some(rest) = data.strip_prefix(bytes.as_ref()) else {
            return Ok(false);
        };
        data = rest;
    }
    Ok(data.is_empty())
}

async fn equal_payloads(a: &ComparisonBlob, b: &ComparisonBlob) -> Result<bool> {
    let mut left = Box::pin(payload_chunks(a)?);
    let mut right = Box::pin(payload_chunks(b)?);
    loop {
        match tokio::try_join!(left.try_next(), right.try_next())? {
            (None, None) => return Ok(true),
            (Some(a), Some(b)) if a == b => {}
            _ => return Ok(false),
        }
    }
}
