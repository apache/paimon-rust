// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use crate::spec::TableSchema;
use crate::table::compact::data_evolution::normal_fields;
use crate::table::data_evolution_fields::project_by_paths;
use crate::table::data_evolution_writer::{rewrite_read_table, RowIdFileIndex};
use crate::table::{DataSplit, TableUpdateByRowId};
use futures::TryStreamExt;
use indexmap::IndexMap;

impl TableCommit {
    /// Enable PyPaimon's bounded recovery of partial updates after compaction.
    /// Other callers retain Java's normal row-ID existence check.
    pub fn with_row_id_conflict_rewrite(mut self) -> Result<Self> {
        self.row_id_rewrite_limit = self
            .table
            .schema()
            .core_options()
            .row_id_conflict_rewrite_max_size()?;
        Ok(self)
    }

    pub(super) async fn rewrite_row_id_conflict(
        &self,
        latest: Option<&Snapshot>,
        base: &[ManifestEntry],
        entries: &[ManifestEntry],
        check_from: Option<i64>,
    ) -> Result<Option<Vec<ManifestEntry>>> {
        let (Some(snapshot), Some(source)) = (latest, check_from) else {
            return Ok(None);
        };
        if self.row_id_rewrite_limit == 0
            || self.deletion_vectors_enabled
            || self.table.schema().core_options().query_auth_enabled()
            || source >= snapshot.id()
            || snapshot.schema_id() < self.table.schema().id()
            || entries.iter().any(|e| *e.kind() != FileKind::Add)
        {
            return Ok(None);
        }

        let schema = self.table.schema();
        let current = base
            .iter()
            .filter(|e| is_data_evolution_normal_file(e.file()))
            .filter_map(|e| Some(((e.partition(), e.bucket()), e.file().row_id_range()?)))
            .collect::<HashSet<_>>();
        let mut keep = Vec::new();
        let mut by_column = IndexMap::<String, Vec<usize>>::new();
        let mut ranges = HashMap::<_, Vec<RowRange>>::new();
        for (i, entry) in entries.iter().enumerate() {
            let file = entry.file();
            if !Self::references_existing_rows(file, snapshot.next_row_id()) {
                keep.push(entry.clone());
                continue;
            }
            // A dedicated file can cover part of an anchor and must never be
            // decoded as an independent normal file.
            if !is_data_evolution_normal_file(file) {
                return Ok(None);
            }
            let Some((start, end)) = file.row_id_range() else {
                return Ok(None);
            };
            let key = (entry.partition(), entry.bucket());
            if current.contains(&(key, (start, end))) {
                keep.push(entry.clone());
                continue;
            }
            if file.schema_id != schema.id() {
                return Ok(None);
            }
            // DataEvolutionUtils.partialFileWriteCols: omitted write columns
            // describe the normal fields when dedicated columns are separate.
            let columns = match &file.write_cols {
                Some(columns) => columns.clone(),
                None => {
                    let fields = schema.data_file_fields(None);
                    if fields.len() == schema.fields().len() {
                        return Ok(None);
                    }
                    fields.iter().map(|field| field.name().to_owned()).collect()
                }
            };
            if columns.is_empty() || columns.iter().any(|c| is_system_field(c)) {
                return Ok(None);
            }
            ranges
                .entry(key)
                .or_default()
                .push(RowRange::new(start, end));
            for column in columns {
                by_column.entry(column).or_default().push(i);
            }
        }
        if by_column.is_empty() {
            return Ok(None);
        }

        // Physical changes alone are recoverable. Validate the original
        // columns and history before reading staged files or producing output.
        self.check_row_id_from_snapshot(latest, entries, check_from)
            .await?;
        let Some(splits) = self.rewrite_inputs(snapshot, base, ranges)? else {
            return Ok(None);
        };
        // Read both sides with the checked snapshot's schema. Keeping the
        // caller's older type could narrow untouched rows after compaction.
        if snapshot.schema_id() != schema.id() {
            // REST may store the new schema only in the catalog. Resolve and
            // cache it before opening the snapshot's read view.
            let current = self.latest_row_id_schema().await?;
            let paths = by_column.keys().cloned().collect::<Vec<_>>();
            if current.id() != snapshot.schema_id()
                || !compatible_write_paths(schema, &current, &paths)?
            {
                return Ok(None);
            }
        }
        let table = self.table.copy_with_resolved_snapshot(snapshot).await?;
        let index = RowIdFileIndex::from_splits(table.clone(), &splits)?;
        let mut updater = TableUpdateByRowId::with_index(&table, index)?;
        let read_table = rewrite_read_table(&table);
        for (files, columns) in rewrite_groups(schema, by_column) {
            let staged = files.into_iter().map(|i| &entries[i]);
            let batches = self
                .read_staged_updates(&read_table, snapshot, &columns, staged)
                .await?;
            updater.update_projected_columns(batches, columns).await?;
        }
        keep.extend(self.messages_to_entries(updater.commit_messages()));
        Ok(Some(keep))
    }

    fn rewrite_inputs(
        &self,
        snapshot: &Snapshot,
        base: &[ManifestEntry],
        ranges: HashMap<(&[u8], i32), Vec<RowRange>>,
    ) -> Result<Option<Vec<DataSplit>>> {
        let mut by_bucket = HashMap::<_, Vec<_>>::new();
        for entry in base {
            let key = (entry.partition(), entry.bucket());
            if ranges.contains_key(&key) && is_data_evolution_normal_file(entry.file()) {
                by_bucket.entry(key).or_default().push(entry.file());
            }
        }
        let mut splits = Vec::new();
        let mut size = 0_i64;
        for ((partition, bucket), wanted) in ranges {
            let wanted = RowRangeIndex::create(wanted);
            let mut covered = Vec::new();
            let mut files = Vec::new();
            let Some(inputs) = by_bucket.remove(&(partition, bucket)) else {
                return Ok(None);
            };
            for file in inputs {
                let Some((start, end)) = file.row_id_range() else {
                    continue;
                };
                if !wanted.intersects(start, end) {
                    continue;
                }
                if file.schema_id > snapshot.schema_id() {
                    return Ok(None);
                }
                covered.push(RowRange::new(start, end));
                size = size.saturating_add(file.file_size);
                files.push(file.clone());
            }
            let covered = RowRangeIndex::create(covered);
            if wanted.ranges().iter().any(|range| {
                covered.intersection_row_count(range.from(), range.to()) as i64
                    != range.to() - range.from() + 1
            }) {
                // An overwrite, reassignment or gap removed some of the rows.
                return Ok(None);
            }
            splits.push(self.rewrite_split(snapshot, partition, bucket, files)?);
        }
        if size > self.row_id_rewrite_limit {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Row ID existence conflict: rewriting {size} bytes exceeds \
                     'data-evolution.row-id-conflict-rewrite.max-size'={} bytes.",
                    self.row_id_rewrite_limit
                ),
                source: None,
            });
        }
        Ok(Some(splits))
    }

    async fn read_staged_updates<'a>(
        &self,
        table: &Table,
        snapshot: &Snapshot,
        columns: &[String],
        staged: impl Iterator<Item = &'a ManifestEntry>,
    ) -> Result<Vec<arrow_array::RecordBatch>> {
        let mut projection = project_by_paths(table.schema().fields(), columns)?;
        projection.push(crate::spec::row_id_data_field());
        let mut builder = table.new_read_builder();
        builder.with_read_type(projection);
        let read = builder.new_read()?.for_update();
        let mut batches = Vec::new();
        for entry in staged {
            let split = self.rewrite_split(
                snapshot,
                entry.partition(),
                entry.bucket(),
                vec![entry.file().clone()],
            )?;
            let data: Vec<_> = read.to_arrow(&[split])?.try_collect().await?;
            if data
                .iter()
                .map(|batch| batch.num_rows() as i64)
                .sum::<i64>()
                != entry.file().row_count
            {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Row count mismatch for staged update '{}'",
                        entry.file().file_name
                    ),
                    source: None,
                });
            }
            batches.extend(data);
        }
        Ok(batches)
    }

    fn rewrite_split(
        &self,
        snapshot: &Snapshot,
        partition: &[u8],
        bucket: i32,
        files: Vec<DataFileMeta>,
    ) -> Result<DataSplit> {
        let row = if is_empty_partition(partition) {
            BinaryRow::new(0)
        } else {
            BinaryRow::from_serialized_bytes(partition)?
        };
        DataSplit::builder()
            .with_snapshot(snapshot.id())
            .with_partition(row)
            .with_bucket(bucket)
            .with_bucket_path(self.bucket_path(partition, bucket)?)
            .with_total_buckets(self.total_buckets)
            .with_data_files(files)
            .build()
    }
}

fn compatible_write_paths(
    staged: &TableSchema,
    current: &TableSchema,
    paths: &[String],
) -> Result<bool> {
    let old = project_by_paths(staged.fields(), paths)?;
    // A layout change can move a formerly inline field to dedicated storage.
    let Ok(new) = project_by_paths(&normal_fields(current), paths) else {
        return Ok(false);
    };
    // A reused name must not redirect a write. A changed ROW can contain
    // newly added children absent from the staged file.
    Ok(old.len() == new.len()
        && old.iter().zip(&new).all(|(old, new)| {
            let (from, to) = (old.data_type(), new.data_type());
            old.id() == new.id()
                && (from == to
                    || (!from.contains_row_type()
                        && !to.contains_row_type()
                        && crate::spec::supports_cast(from, to, false)))
        }))
}

/// Compaction can combine ranges that wrote [x] and [x, y]. Replay x once
/// across both ranges, and y only where it was actually staged. Columns
/// supplied by the same files still share a read and write.
fn rewrite_groups(
    schema: &TableSchema,
    mut by_column: IndexMap<String, Vec<usize>>,
) -> IndexMap<Vec<usize>, Vec<String>> {
    // A whole ROW and one of its children may also share a new range.
    // Split the ROW only when a child is supplied separately.
    if schema.core_options().data_evolution_nested_field_enabled() {
        for field in schema.fields() {
            let DataType::Row(row) = field.data_type() else {
                continue;
            };
            if !by_column.contains_key(field.name()) {
                continue;
            }
            let children = row
                .fields()
                .iter()
                .map(|child| format!("{}.{}", field.name(), child.name()));
            if !children.clone().any(|path| by_column.contains_key(&path)) {
                continue;
            }
            let whole = by_column.shift_remove(field.name()).unwrap();
            for path in children {
                let files = by_column.entry(path).or_default();
                files.extend_from_slice(&whole);
                files.sort_unstable();
            }
        }
    }
    let mut groups = IndexMap::<Vec<usize>, Vec<String>>::new();
    for (column, files) in by_column {
        groups.entry(files).or_default().push(column);
    }
    groups
}
