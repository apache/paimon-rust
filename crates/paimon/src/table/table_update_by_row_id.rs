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

//! Row-ID updates sharing one target snapshot and file index.

use super::data_evolution_writer::{group_by_normal_row_id, RowIdFileIndex};
use crate::table::{CommitMessage, DataEvolutionWriter, DataSplit, Plan, RowRange, Table};
use arrow_array::{Array, Int64Array, RecordBatch};
use std::collections::{BTreeMap, HashMap, HashSet};

fn invalid(message: impl Into<String>) -> crate::Error {
    crate::Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

/// Routing metadata for complete row-tracked file groups in a captured plan.
///
/// Constructing this object performs no I/O and grants no file access. The
/// reader or mutation executing the retained plan must authorize independently.
#[derive(Debug, Clone)]
pub struct RowIdPlan {
    plan: Plan,
    groups: Vec<(i64, i64, DataSplit)>,
    bucket_first_row_ids: Vec<i64>,
    bucket_count: usize,
}

// group_by_normal_row_id keeps the normal files first, followed by the
// dedicated files overlapping the anchor. Dedicated files may span groups.
fn complete_group(split: &DataSplit) -> Option<(i64, i64)> {
    let files = split.data_files();
    let anchor = files.first()?;
    if !super::source::is_data_evolution_normal_file(anchor)
        || split.raw_convertible() != (files.len() == 1)
    {
        return None;
    }
    let (first, last) = anchor.row_id_range()?;
    let mut dedicated = false;
    for file in &files[1..] {
        let range = file.row_id_range()?;
        if super::source::is_data_evolution_normal_file(file) {
            if dedicated || range != (first, last) {
                return None;
            }
        } else {
            dedicated = true;
            if range.0 > last || range.1 < first {
                return None;
            }
        }
    }
    Some((first, last))
}

impl RowIdPlan {
    pub fn from_plan(plan: Plan) -> crate::Result<Self> {
        // Staged files are readable, but cannot establish a conflict baseline.
        if !plan.splits().is_empty() && plan.snapshot_id().is_none_or(|id| id <= 0) {
            return Err(invalid("A row-ID plan requires its captured snapshot ID"));
        }
        let mut groups = Vec::new();
        for split in plan.splits() {
            if Some(split.snapshot_id()) != plan.snapshot_id()
                || split.is_streaming()
                || split.row_ranges().is_some()
                || split.scores().is_some()
            {
                return Err(invalid(
                    "A row-ID plan requires full snapshot file groups without row selection",
                ));
            }
            if split.data_files().is_empty() {
                return Err(invalid("A row-ID split must contain data files"));
            }
            if split
                .data_deletion_files()
                .is_some_and(|files| files.len() != split.data_files().len())
            {
                return Err(invalid(
                    "Row-ID deletion metadata must match the captured data files",
                ));
            }
            let mut names = HashSet::new();
            for file in split.data_files() {
                if file.row_id_range().is_none() || !names.insert(&file.file_name) {
                    return Err(invalid(
                        "A row-ID split contains invalid or duplicate file metadata",
                    ));
                }
            }
            // A worker receives one already grouped split per anchor. Check the
            // serialized metadata before reusing it, without copying and sorting
            // the file list or rebuilding the deletion-vector mapping.
            if let Some((first, last)) = complete_group(split) {
                groups.push((first, last, split.clone()));
                continue;
            }
            let file_groups = group_by_normal_row_id(split.data_files().to_vec());
            if file_groups.is_empty() {
                return Err(invalid("A row-ID split requires a normal anchor file"));
            }
            let mut grouped = HashSet::new();
            for files in file_groups {
                let anchor = super::source::data_evolution_anchor_file(&files)?;
                let (first, last) = anchor
                    .row_id_range()
                    .ok_or_else(|| invalid("Invalid row-ID anchor range"))?;
                for file in &files {
                    grouped.insert(file.file_name.clone());
                    if super::source::is_data_evolution_normal_file(file)
                        && file.row_id_range() != Some((first, last))
                    {
                        return Err(invalid(
                            "Overlapping row-ID anchors must have identical ranges",
                        ));
                    }
                }
                groups.push((first, last, split.for_data_evolution_files(files)));
            }
            if grouped.len() != names.len() {
                return Err(invalid(
                    "A row-ID split contains a dedicated file without its normal anchor",
                ));
            }
        }
        if !groups.is_sorted_by_key(|group| group.0) {
            groups.sort_by_key(|group| group.0);
        }
        if groups.windows(2).any(|pair| pair[0].1 >= pair[1].0) {
            return Err(invalid("A row-ID plan contains overlapping file groups"));
        }
        Ok(Self::ordered(plan, groups))
    }

    fn ordered(plan: Plan, groups: Vec<(i64, i64, DataSplit)>) -> Self {
        let mut buckets = HashMap::new();
        let bucket_first_row_ids = groups
            .iter()
            .map(|(first, _, split)| {
                // Groups are sorted, so the first anchor encountered is a
                // deterministic representative for its partition and bucket.
                *buckets
                    .entry((split.partition().to_serialized_bytes(), split.bucket()))
                    .or_insert(*first)
            })
            .collect();
        Self {
            plan,
            groups,
            bucket_first_row_ids,
            bucket_count: buckets.len(),
        }
    }

    pub fn snapshot_id(&self) -> Option<i64> {
        self.plan.snapshot_id()
    }

    pub fn groups(&self) -> &[(i64, i64, DataSplit)] {
        &self.groups
    }

    /// Isolate one complete group for a worker without re-planning or re-grouping its files.
    pub fn for_group(&self, index: usize) -> Option<Self> {
        let group = self.groups.get(index)?;
        Some(Self {
            plan: self.plan.with_splits(vec![group.2.clone()]),
            groups: vec![group.clone()],
            bucket_first_row_ids: vec![group.0],
            bucket_count: 1,
        })
    }

    /// Balanced, contiguous group indices for one worker of a positional update.
    pub fn shard_range(&self, index: usize, count: usize) -> crate::Result<std::ops::Range<usize>> {
        if index >= count {
            return Err(invalid(
                "Shard index must be smaller than a positive shard count",
            ));
        }
        let size = self.groups.len() / count;
        let remainder = self.groups.len() % count;
        let begin = index * size + index.min(remainder);
        Ok(begin..begin + size + usize::from(index < remainder))
    }

    /// Slice complete groups for one worker. Bucket representatives are local
    /// to the selected groups, and the original snapshot and grants travel with them.
    pub fn for_groups(&self, range: std::ops::Range<usize>) -> Option<Self> {
        let groups = self.groups.get(range)?;
        let splits = groups.iter().map(|group| group.2.clone()).collect();
        let plan = self.plan.with_splits(splits);
        Some(Self::ordered(plan, groups.to_vec()))
    }

    /// The first group in each partition/bucket is its routing representative.
    pub fn bucket_count(&self) -> usize {
        self.bucket_count
    }

    pub fn plan(&self) -> &Plan {
        &self.plan
    }

    /// Route each row ID to its normal-file group's first row ID.
    ///
    /// Output retains input order and duplicates. NULLs, negative IDs and IDs
    /// outside the captured groups are rejected. This is metadata routing:
    /// deletion vectors and row existence are checked by the eventual reader
    /// or mutation, which must authorize independently.
    pub fn route(&self, row_ids: &Int64Array) -> crate::Result<Int64Array> {
        self.route_chunks(std::slice::from_ref(row_ids))
    }

    /// Route Arrow chunks into one ordered result without concatenating the inputs.
    pub fn route_chunks(&self, chunks: &[Int64Array]) -> crate::Result<Int64Array> {
        self.owners(chunks, |index| self.groups[index].0)
    }

    /// Route each row ID to a stable representative of its partition/bucket.
    ///
    /// The representative is the smallest anchor first row ID in that bucket
    /// across this captured plan. Deletion-vector mutations must assign all
    /// rows for one partition/bucket to the same worker, including rows from
    /// different normal-file groups sharing that bucket's index file.
    pub fn route_by_bucket(&self, row_ids: &Int64Array) -> crate::Result<Int64Array> {
        self.route_by_bucket_chunks(std::slice::from_ref(row_ids))
    }

    /// Route all chunks using the same captured partition and bucket owners.
    pub fn route_by_bucket_chunks(&self, chunks: &[Int64Array]) -> crate::Result<Int64Array> {
        self.owners(chunks, |index| self.bucket_first_row_ids[index])
    }

    fn owners(
        &self,
        chunks: &[Int64Array],
        owner: impl Fn(usize) -> i64,
    ) -> crate::Result<Int64Array> {
        let mut ids = Vec::with_capacity(chunks.iter().map(Int64Array::len).sum());
        self.visit_groups(chunks, |index, _| ids.push(owner(index)))?;
        Ok(Int64Array::from(ids))
    }

    /// Select row IDs for reading from the captured snapshot.
    ///
    /// Keep every file, deletion vector, exact path and authorization grant in
    /// each selected logical group. Only the read's absolute row-ID ranges are
    /// narrowed; input duplicates and order do not duplicate or reorder rows.
    /// The returned plan is a read selection, not a complete mutation plan.
    pub fn select(&self, row_ids: &Int64Array) -> crate::Result<Plan> {
        self.select_chunks(std::slice::from_ref(row_ids))
    }

    /// Merge selections across chunks before narrowing each captured split.
    pub fn select_chunks(&self, chunks: &[Int64Array]) -> crate::Result<Plan> {
        let mut selections: BTreeMap<usize, Vec<RowRange>> = BTreeMap::new();
        self.visit_groups(chunks, |index, row_id| {
            selections
                .entry(index)
                .or_default()
                .push(RowRange::new(row_id, row_id));
        })?;
        let splits = selections
            .into_iter()
            .map(|(index, ranges)| {
                self.groups[index]
                    .2
                    .clone()
                    .with_selected_row_ranges(super::source::merge_row_ranges(ranges))
            })
            .collect();
        Ok(self.plan.with_splits(splits))
    }

    fn visit_groups(
        &self,
        chunks: &[Int64Array],
        mut visit: impl FnMut(usize, i64),
    ) -> crate::Result<()> {
        for chunk in chunks {
            if chunk.null_count() != 0 {
                return Err(invalid("_ROW_ID must not be null"));
            }
            for &row_id in chunk.values() {
                let position = self
                    .groups
                    .partition_point(|(first, _, _)| *first <= row_id);
                let index = position
                    .checked_sub(1)
                    .filter(|index| row_id >= 0 && row_id <= self.groups[*index].1)
                    .ok_or_else(|| {
                        invalid(format!(
                            "_ROW_ID {row_id} does not belong to any valid range in the captured plan"
                        ))
                    })?;
                visit(index, row_id);
            }
        }
        Ok(())
    }
}

/// Update columns selected per input table, as in PyPaimon.
///
/// Each call to `update_columns` stages its files immediately and returns all
/// messages accumulated so far. Different calls may update different columns
/// of the same file group; updating a common column of that group is rejected.
pub struct TableUpdateByRowId {
    table: Table,
    index: RowIdFileIndex,
    updated: HashMap<i32, HashSet<i64>>,
    messages: Vec<CommitMessage>,
    pub(super) blob_uri_reader_factory: Option<std::sync::Arc<dyn crate::io::UriReaderFactory>>,
}

impl TableUpdateByRowId {
    pub(crate) async fn new(table: &Table) -> crate::Result<Self> {
        Self::with_index(table, RowIdFileIndex::load(table, None).await?)
    }

    pub(super) async fn with_plan(table: &Table, plan: &RowIdPlan) -> crate::Result<Self> {
        Self::with_index(table, RowIdFileIndex::load_plan(table, plan).await?)
    }

    pub(super) fn with_index(table: &Table, index: RowIdFileIndex) -> crate::Result<Self> {
        // Validate table layout without fixing any update columns.
        let _ = DataEvolutionWriter::new(table, Vec::new())?;
        Ok(Self {
            table: table.clone(),
            index,
            updated: HashMap::new(),
            messages: Vec::new(),
            blob_uri_reader_factory: None,
        })
    }

    /// URI reader selection for referenced Blob values. Core performs the
    /// bounded or streamed copy; callers need not materialize payloads.
    pub fn with_blob_uri_reader_factory(
        &mut self,
        factory: Option<std::sync::Arc<dyn crate::io::UriReaderFactory>>,
    ) -> &mut Self {
        self.blob_uri_reader_factory = factory;
        self
    }

    /// Stage one logical Arrow table. Its chunks may share a file group.
    /// Partition columns may carry their existing values. Changing them is
    /// rejected before writing, because a move requires delete + insert.
    pub async fn update_columns(
        &mut self,
        batches: Vec<RecordBatch>,
        column_names: Vec<String>,
    ) -> crate::Result<Vec<CommitMessage>> {
        self.stage_columns(batches, column_names, false).await?;
        Ok(self.messages.clone())
    }

    pub(super) async fn update_projected_columns(
        &mut self,
        batches: Vec<RecordBatch>,
        column_names: Vec<String>,
    ) -> crate::Result<()> {
        self.stage_columns(batches, column_names, true).await
    }

    async fn stage_columns(
        &mut self,
        batches: Vec<RecordBatch>,
        column_names: Vec<String>,
        projected: bool,
    ) -> crate::Result<()> {
        if column_names.is_empty() {
            return Err(invalid("column_names cannot be empty"));
        }
        let mut seen = HashSet::new();
        let columns = column_names
            .into_iter()
            .filter(|name| seen.insert(name.clone()))
            .collect::<Vec<_>>();
        let mut writer = DataEvolutionWriter::for_row_id(&self.table, columns.clone())?;
        if projected {
            writer.use_projected_input();
        }
        writer.with_blob_uri_reader_factory(self.blob_uri_reader_factory.clone());
        let batches = batches
            .into_iter()
            .map(super::update_input::normalize_row_ids)
            .collect::<crate::Result<Vec<_>>>()?
            .into_iter()
            // Keep schema validation for empty inputs, then let both the
            // writer and file index consume the same logical rows.
            .filter(|batch| batch.num_rows() > 0)
            .collect::<Vec<_>>();
        writer.add_matched_group(batches)?;
        let matches = writer.match_rows(&self.index).await?;
        let first_row_ids = self.index.matched_first_row_ids(&matches);
        // Use the same leaf identities as commit-time conflict detection.
        // Whole ROW and child paths must not produce two versions of one leaf.
        let leaf_ids = super::data_evolution_fields::write_leaf_ids(
            self.table.schema().fields(),
            Some(&columns),
        )?;
        for id in &leaf_ids {
            if let Some(previous) = self.updated.get(id) {
                let overlap: Vec<_> = first_row_ids.intersection(previous).copied().collect();
                if !overlap.is_empty() {
                    return Err(invalid(format!(
                        "Input batches contain overlapping first_row_ids by column {columns:?} (field ID {id}): {overlap:?}"
                    )));
                }
            }
        }
        let messages = writer.prepare_matched(&self.index, matches).await?;
        for id in leaf_ids {
            self.updated.entry(id).or_default().extend(&first_row_ids);
        }
        self.messages.extend(messages);
        Ok(())
    }

    /// Cumulative messages; commit this collection once after all updates.
    pub fn commit_messages(&self) -> &[CommitMessage] {
        &self.messages
    }

    /// Reset update state while preserving prepared files.
    pub async fn abort(&mut self) -> crate::Result<()> {
        // Never delete CommitMessage files. They may already be published even
        // when the caller received an exception from commit.
        self.messages.clear();
        self.updated.clear();
        Ok(())
    }
}
