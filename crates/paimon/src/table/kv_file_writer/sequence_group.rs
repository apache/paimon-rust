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

use super::*;
use crate::spec::BinaryRow;
use crate::table::merge_tree_split_generator::{pack_sorted_runs_by, KeyComparator};
use crate::table::table_read::MAX_MERGE_INPUT_STREAMS;
use crate::table::{DataSplit, Table, TableWrite};
use arrow_row::{OwnedRow, Rows};
use futures::TryStreamExt;
use std::collections::{BTreeMap, HashSet};
use std::ops::Range;

/// Sorted buffer ranges that must be reduced independently, indexed by the
/// first position of a key. Unlisted keys use the ordinary single reduction.
pub(super) type FlushPlan = HashMap<usize, Vec<Range<usize>>>;

pub(super) struct History {
    table: Table,
    partition: Vec<u8>,
    files: Vec<DataFileMeta>,
    refresh: bool,
    prepared: bool,
}

pub(super) fn check_run_count(count: usize) -> Result<()> {
    if count > MAX_MERGE_INPUT_STREAMS {
        return Err(crate::Error::Unsupported {
            message: format!(
                "Preserving partial-update order would require {count} overlapping sorted runs, exceeding the merge limit of {MAX_MERGE_INPUT_STREAMS}"
            ),
        });
    }
    Ok(())
}

impl History {
    async fn active_files(&self, bucket: i32) -> Result<Vec<DataFileMeta>> {
        if self.refresh && self.prepared {
            // Compaction can replace prepared files while this writer is
            // retained. Refresh only a known committed prefix and keep later
            // prepares that have not reached a snapshot yet.
            let mut buckets =
                TableWrite::scan_partition_sequence_numbers(&self.table, None, &self.partition)
                    .await?;
            if let Some(mut active) = buckets.remove(&bucket).filter(|active| {
                self.files
                    .iter()
                    .any(|f| f.max_sequence_number + 1 == active.next)
            }) {
                active.files.extend(
                    self.files
                        .iter()
                        .filter(|f| f.min_sequence_number >= active.next)
                        .cloned(),
                );
                return Ok(active.files);
            }
        }
        Ok(self.files.clone())
    }

    pub(super) async fn prepare(
        &mut self,
        files: &[DataFileMeta],
        config: &KeyValueWriteConfig,
    ) -> Result<()> {
        if !files.is_empty() && self.files.len() + files.len() > MAX_MERGE_INPUT_STREAMS {
            self.files = self.active_files(config.bucket).await?;
            // The limit applies to overlapping runs, not disjoint rolled files.
            let runs = pack_sorted_runs_by(
                self.files.iter().chain(files).collect(),
                &KeyComparator::new(config.primary_key_types.clone()),
                |file| file,
            );
            check_run_count(runs.len())?;
        }
        self.prepared |= !files.is_empty();
        self.files.extend_from_slice(files);
        Ok(())
    }
}

struct Group {
    fields: Vec<String>,
    columns: Vec<usize>,
    order: RowConverter,
    sequences: Rows,
    removes: bool,
    retracts: bool,
    preserve_reversed: bool,
    first: Vec<(usize, bool)>,
}

fn invalid(error: arrow_schema::ArrowError) -> crate::Error {
    crate::Error::DataInvalid {
        message: format!("Failed to encode partial-update sequences: {error}"),
        source: Some(Box::new(error)),
    }
}

fn columns(batch: &RecordBatch, names: &[String]) -> Result<Vec<usize>> {
    let schema = batch.schema();
    names
        .iter()
        .map(|name| schema.index_of(name).map_err(invalid))
        .collect()
}

fn order(batch: &RecordBatch, columns: &[usize], ascending: bool) -> Result<RowConverter> {
    let options = SortOptions {
        descending: !ascending,
        nulls_first: true,
    };
    RowConverter::new(
        columns
            .iter()
            .map(|&idx| SortField::new_with_options(batch.column(idx).data_type().clone(), options))
            .collect(),
    )
    .map_err(invalid)
}

fn encode(batch: &RecordBatch, columns: &[usize], order: &RowConverter) -> Result<Rows> {
    let arrays = columns
        .iter()
        .map(|&idx| batch.column(idx).clone())
        .collect::<Vec<_>>();
    order.convert_columns(&arrays).map_err(invalid)
}

impl KeyValueFileWriter {
    pub(in crate::table) fn with_history(
        mut self,
        table: &Table,
        partition: &[u8],
        files: Vec<DataFileMeta>,
        refresh: bool,
    ) -> Self {
        if self.preserve_first_value_resets {
            self.history = Some(Box::new(History {
                table: table.clone(),
                partition: partition.to_vec(),
                files,
                refresh,
                prepared: false,
            }));
        }
        self
    }

    async fn previous_sequences(
        &self,
        keys: &HashSet<Vec<u8>>,
        groups: &[Group],
    ) -> Result<HashMap<Vec<u8>, Vec<OwnedRow>>> {
        let mut previous = HashMap::new();
        let Some(history) = &self.history else {
            return Ok(previous);
        };
        if keys.is_empty() || (history.files.is_empty() && self.written_files.is_empty()) {
            return Ok(previous);
        }
        let mut files = history.active_files(self.config.bucket).await?;
        files.extend_from_slice(&self.written_files);
        let split = DataSplit::builder()
            .with_snapshot(0)
            .with_partition(BinaryRow::from_serialized_bytes(&history.partition)?)
            .with_bucket(self.config.bucket)
            .with_bucket_path(self.paths.bucket_path().to_string())
            .with_data_files(files)
            .build()?;
        let key_names = history.table.schema().trimmed_primary_keys();
        let fields = self
            .config
            .value_fields
            .iter()
            .filter(|field| {
                key_names.iter().any(|key| key == field.name())
                    || groups
                        .iter()
                        .any(|g| g.fields.iter().any(|name| name == field.name()))
            })
            .cloned()
            .collect();
        let mut batches = crate::table::compact::primary_key::read_group_sequences(
            &history.table,
            self.resources.clone(),
            fields,
            &split,
        )?;
        while let Some(batch) = batches.try_next().await? {
            let key_columns = columns(&batch, &key_names)?;
            let converter = order(&batch, &key_columns, true)?;
            let batch_keys = encode(&batch, &key_columns, &converter)?;
            let sequences = groups
                .iter()
                .map(|g| encode(&batch, &columns(&batch, &g.fields)?, &g.order))
                .collect::<Result<Vec<_>>>()?;
            for (i, key) in batch_keys.iter().enumerate() {
                if keys.contains(key.as_ref()) {
                    previous.insert(
                        key.as_ref().to_vec(),
                        sequences.iter().map(|seq| seq.row(i).owned()).collect(),
                    );
                }
            }
            if previous.len() == keys.len() {
                break;
            }
        }
        Ok(previous)
    }

    pub(super) async fn plan_first_values(
        &self,
        batch: &RecordBatch,
        rows: &[MergeRow],
        key_rows: &Rows,
        start_seq: i64,
    ) -> Result<FlushPlan> {
        let mut plan = FlushPlan::new();
        if !self.preserve_first_value_resets || rows.len() < 2 {
            return Ok(plan);
        }
        let key_at = |i: usize| key_rows.row(rows[i].row_idx);
        let mut repeated = Vec::new();
        let mut start = 0;
        for group in rows.chunk_by(|a, b| key_rows.row(a.row_idx) == key_rows.row(b.row_idx)) {
            let end = start + group.len();
            if group.len() > 1
                && (start_seq != 0 || group.iter().any(|row| matches!(row.value_kind, 1 | 3)))
            {
                // A reversed first value may need a prefix, the winning input
                // and a suffix. For short histories keeping the inputs already
                // costs at most those three runs and avoids a bucket read.
                // An explicit sequence.field can interleave other files.
                if end - start <= 3
                    || self.history.is_none()
                    || !self.config.sequence_field_indices.is_empty()
                {
                    plan.insert(start, (start..end).map(|i| i..i + 1).collect());
                } else {
                    repeated.push(start..end);
                }
            }
            start = end;
        }
        if repeated.is_empty() {
            return Ok(plan);
        }
        let options = PartialUpdateConfig::new(&self.config.table_options);
        let functions = options
            .validated_aggregate_functions(&self.config.value_fields, &self.config.primary_keys)?;
        let remove = options
            .remove_record_on_sequence_group()
            .unwrap()
            .split(',')
            .map(str::trim)
            .collect::<HashSet<_>>();
        let mut groups = Vec::new();
        for group in options.sequence_groups()? {
            let fields = group.sequence_fields;
            let indices = columns(batch, &fields)?;
            let order = order(batch, &indices, group.ascending)?;
            let sequences = encode(batch, &indices, &order)?;
            let removes = fields.iter().any(|field| remove.contains(field.as_str()));
            let mut first = Vec::new();
            let mut retracts = false;
            let mut preserve_reversed = false;
            for field in &group.protected_fields {
                let Some(function) = functions.get(field) else {
                    continue;
                };
                retracts |= !self
                    .config
                    .table_options
                    .get(&format!("fields.{field}.ignore-retract"))
                    .is_some_and(|v| v.eq_ignore_ascii_case("true"));
                match crate::spec::canonical_aggregator_name(function) {
                    name @ ("first_value" | "first_non_null_value") => {
                        first.push((
                            batch.schema().index_of(field).map_err(invalid)?,
                            name == "first_non_null_value",
                        ));
                    }
                    "sum" | "product" | "min" | "max" | "bool_and" | "bool_or" | "last_value" => {}
                    // Other aggregates can depend on the order of multiple older inputs.
                    _ => preserve_reversed = true,
                }
            }
            groups.push(Group {
                fields,
                columns: indices,
                order,
                sequences,
                removes,
                first,
                retracts,
                preserve_reversed,
            });
        }
        let keys = repeated
            .iter()
            .map(|range| key_at(range.start).as_ref().to_vec())
            .collect();
        let previous = self.previous_sequences(&keys, &groups).await?;
        for range in repeated {
            let before = previous.get(key_at(range.start).as_ref());
            let ranges = split_group(
                batch,
                rows,
                range.clone(),
                &groups,
                before.map(Vec::as_slice),
            )?;
            if ranges.len() > 1 || ranges[0] != range {
                plan.insert(range.start, ranges);
            }
        }
        Ok(plan)
    }
}

fn split_group(
    batch: &RecordBatch,
    rows: &[MergeRow],
    range: Range<usize>,
    groups: &[Group],
    before: Option<&[OwnedRow]>,
) -> Result<Vec<Range<usize>>> {
    let mut current: Vec<_> = (0..groups.len())
        .map(|i| before.map(|prior| prior[i].row()))
        .collect();
    let mut start = range.start;
    let mut separate = BTreeMap::new();
    let mut reversed = HashMap::new();
    for pos in range.clone() {
        let row = rows[pos].row_idx;
        let kind = RowKind::from_value(rows[pos].value_kind)?;
        if kind.is_retract() {
            // Keep the initial payload and final sequence number. A stale
            // retract between them can be omitted only if it affects no field.
            separate.insert(
                pos,
                (pos == start && before.is_none()) || pos + 1 == range.end,
            );
        }
        for (idx, group) in groups.iter().enumerate() {
            if group.columns.iter().all(|&i| batch.column(i).is_null(row)) {
                continue;
            }
            let seq = group.sequences.row(row);
            let reversed_input = current[idx].is_some_and(|old| seq < old);
            if kind.is_retract() && (!reversed_input || group.retracts) {
                separate.insert(pos, true);
            }
            if reversed_input {
                // A reversed input can overwrite an already initialized first
                // value. Only the last such input for each field can survive.
                if kind.is_add() {
                    if group.preserve_reversed {
                        separate.insert(pos, true);
                    }
                    for &(field, skip_null) in &group.first {
                        if !skip_null || batch.column(field).is_valid(row) {
                            reversed.insert(field, pos);
                        }
                    }
                }
            } else if kind == RowKind::Delete && group.removes {
                // Drop a prefix only if the DELETE still removes the row
                // against the original sequences, without any earlier reset.
                if before.is_none_or(|old| seq >= old[idx].row()) {
                    start = pos;
                    separate.clear();
                    separate.insert(pos, true);
                    reversed.clear();
                }
                for (slot, other) in current.iter_mut().zip(groups) {
                    *slot = Some(other.sequences.row(row));
                }
                break;
            } else {
                current[idx] = Some(seq);
            }
        }
    }
    separate.extend(reversed.into_values().map(|pos| (pos, true)));
    let mut ranges = Vec::new();
    for (pos, keep) in separate {
        if start < pos {
            ranges.push(start..pos);
        }
        if keep {
            ranges.push(pos..pos + 1);
        }
        start = pos + 1;
    }
    if start < range.end {
        ranges.push(start..range.end);
    }
    Ok(ranges)
}
