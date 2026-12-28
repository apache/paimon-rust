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
use crate::table::data_evolution_fields::project_by_paths;
use crate::table::data_evolution_writer::{rewrite_read_table, RowIdFileIndex};
use crate::table::{DataSplit, Plan, RowIdPlan, TableUpdateByRowId};
use futures::TryStreamExt;
use indexmap::IndexMap;

struct RewriteInputs {
    keep: HashSet<usize>,
    groups: IndexMap<Vec<usize>, Vec<String>>,
    splits: Vec<DataSplit>,
    size: i64,
}

/// An unpublished, distributed rewrite of prepared row-ID updates.
pub struct RowIdRewritePlan {
    /// Messages outside the stale ranges, rebased after the logical conflict check.
    pub remaining_messages: Vec<CommitMessage>,
    /// Staged files may participate in several column groups. Count them once.
    pub rewritten_file_count: usize,
    pub groups: Vec<RowIdRewriteGroup>,
}

/// Replay the projected columns in staged files against complete current file groups.
pub struct RowIdRewriteGroup {
    pub columns: Vec<String>,
    pub staged: Plan,
    pub current: Plan,
}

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
        retries: &mut CommitRetries,
    ) -> Result<Option<Vec<ManifestEntry>>> {
        let (Some(snapshot), Some(source)) = (latest, check_from) else {
            return Ok(None);
        };
        if self.row_id_rewrite_limit == 0
            || self.deletion_vectors_enabled
            || self.table.schema().core_options().query_auth_enabled()
            || source >= snapshot.id()
            || entries.iter().any(|e| *e.kind() != FileKind::Add)
        {
            return Ok(None);
        }

        let Some(RewriteInputs {
            keep,
            groups,
            splits,
            size,
        }) = self.collect_rewrite_inputs(snapshot, base, entries).await?
        else {
            return Ok(None);
        };
        self.check_row_id_from_snapshot(latest, entries, check_from)
            .await?;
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
        let mut keep = entries
            .iter()
            .enumerate()
            .filter(|(i, _)| keep.contains(i))
            .map(|(_, entry)| entry.clone())
            .collect::<Vec<_>>();
        // A replacement needs another attempt to publish. Check before doing
        // data I/O, and again in the retry loop to include time spent here.
        self.check_retry_budget(retries, snapshot.id() + 1)?;
        let index = RowIdFileIndex::from_splits(self.table.clone(), &splits)?;
        let mut updater = TableUpdateByRowId::with_index(&self.table, index)?;
        let read_table = rewrite_read_table(&self.table);
        for (files, columns) in groups {
            let staged = files.into_iter().map(|i| &entries[i]);
            let batches = self
                .read_staged_updates(&read_table, snapshot, &columns, staged)
                .await?;
            updater.update_projected_columns(batches, columns).await?;
        }
        keep.extend(self.messages_to_entries(updater.commit_messages()));
        Ok(Some(keep))
    }

    /// Plan distributed recovery against a captured snapshot without publishing.
    /// Only local rewrites are subject to the driver's byte limit.
    pub async fn plan_row_id_rewrite(
        &self,
        messages: &[CommitMessage],
        snapshot: &Snapshot,
    ) -> Result<Option<RowIdRewritePlan>> {
        let Some(source) = self.check_from_snapshot(messages)? else {
            return Ok(None);
        };
        let head = snapshot.id();
        if !self.data_evolution_enabled
            || self.deletion_vectors_enabled
            || self.table.schema().core_options().query_auth_enabled()
            || source >= head
            || messages
                .iter()
                .any(|m| !m.deleted_files.is_empty() || !m.new_changelog_files.is_empty())
        {
            return Ok(None);
        }
        let entries = self.messages_to_entries(messages);
        let partitions =
            self.build_entries_partition_filter(&entries.iter().collect::<Vec<_>>())?;
        let base = TableScan::new(&self.table, partitions, vec![], None, None, None)
            .with_scan_all_files()
            .plan_manifest_entries(snapshot)
            .await?;
        let Some(inputs) = self
            .collect_rewrite_inputs(snapshot, &base, &entries)
            .await?
        else {
            return Ok(None);
        };
        self.check_row_id_conflicts(messages, head, source).await?;
        let mut remaining = messages.to_vec();
        let mut index = 0;
        for message in &mut remaining {
            message.check_from_snapshot = Some(head);
            message.new_files.retain(|_| {
                let keep = inputs.keep.contains(&index);
                index += 1;
                keep
            });
        }
        remaining.retain(|m| {
            !m.new_files.is_empty()
                || !m.new_index_files.is_empty()
                || !m.deleted_index_files.is_empty()
        });
        let current = RowIdPlan::from_plan(Plan::from_splits(Some(head), inputs.splits))?;
        let mut groups = Vec::new();
        for (files, columns) in inputs.groups {
            let mut staged = Vec::new();
            let mut ranges = Vec::new();
            for i in files {
                let entry = &entries[i];
                if let Some((start, end)) = entry.file().row_id_range() {
                    ranges.push(RowRange::new(start, end));
                }
                staged.push(self.rewrite_split(
                    snapshot,
                    entry.partition(),
                    entry.bucket(),
                    vec![entry.file().clone()],
                )?);
            }
            // A bucket can contain unrelated anchors. Keep every version and
            // dedicated file of each intersecting group, including its unchanged rows.
            let ranges = RowRangeIndex::create(ranges);
            let targets = current
                .groups()
                .iter()
                .filter(|(start, end, _)| ranges.intersects(*start, *end))
                .map(|(_, _, split)| split.clone())
                .collect();
            groups.push(RowIdRewriteGroup {
                columns,
                staged: Plan::from_splits(Some(head), staged),
                current: Plan::from_splits(Some(head), targets),
            });
        }
        Ok(Some(RowIdRewritePlan {
            remaining_messages: remaining,
            rewritten_file_count: entries.len() - inputs.keep.len(),
            groups,
        }))
    }

    async fn collect_rewrite_inputs(
        &self,
        snapshot: &Snapshot,
        base: &[ManifestEntry],
        entries: &[ManifestEntry],
    ) -> Result<Option<RewriteInputs>> {
        let schema = self.table.schema();
        let current = base
            .iter()
            .filter(|e| is_data_evolution_normal_file(e.file()))
            .filter_map(|e| Some(((e.partition(), e.bucket()), e.file().row_id_range()?)))
            .collect::<HashSet<_>>();
        let mut keep = HashSet::new();
        let mut by_column = IndexMap::<String, Vec<usize>>::new();
        let mut ranges = HashMap::<_, Vec<RowRange>>::new();
        for (i, entry) in entries.iter().enumerate() {
            let file = entry.file();
            if !Self::references_existing_rows(file, snapshot.next_row_id()) {
                keep.insert(i);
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
                keep.insert(i);
                continue;
            }
            // DataEvolutionUtils.partialFileWriteCols: omitted write columns
            // describe the normal fields when dedicated columns are separate.
            let columns = match &file.write_cols {
                Some(columns) => columns.clone(),
                None => {
                    let schema = self.row_id_file_schema(file).await?;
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
            let historical = if file.schema_id == schema.id() {
                None
            } else {
                Some(self.row_id_file_schema(file).await?)
            };
            for column in columns {
                let column = match &historical {
                    Some(old) => {
                        super::row_id_fields::rewrite_path(old.fields(), schema.fields(), &column)?
                    }
                    None => column,
                };
                by_column.entry(column).or_default().push(i);
            }
        }
        if by_column.is_empty() {
            return Ok(None);
        }

        // Preserve the original existence conflict if an overwrite removed
        // the rows. Its deletes would otherwise look like concurrent updates.
        let Some((splits, size)) = self.rewrite_inputs(snapshot, base, ranges)? else {
            return Ok(None);
        };
        Ok(
            rewrite_groups(schema, by_column).map(|groups| RewriteInputs {
                keep,
                groups,
                splits,
                size,
            }),
        )
    }

    fn rewrite_inputs(
        &self,
        snapshot: &Snapshot,
        base: &[ManifestEntry],
        ranges: HashMap<(&[u8], i32), Vec<RowRange>>,
    ) -> Result<Option<(Vec<DataSplit>, i64)>> {
        let mut by_bucket = HashMap::<_, Vec<_>>::new();
        for entry in base {
            let key = (entry.partition(), entry.bucket());
            if ranges.contains_key(&key) {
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
            for &file in &inputs {
                let Some((start, end)) = file.row_id_range() else {
                    continue;
                };
                if !is_data_evolution_normal_file(file) || !wanted.intersects(start, end) {
                    continue;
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
            // A dedicated file can cover the unchanged part of a compacted anchor.
            // Select it using the whole current range, never the smaller staged one.
            files.extend(
                inputs
                    .into_iter()
                    .filter(|file| {
                        !is_data_evolution_normal_file(file)
                            && file
                                .row_id_range()
                                .is_some_and(|(start, end)| covered.intersects(start, end))
                    })
                    .cloned(),
            );
            splits.push(self.rewrite_split(snapshot, partition, bucket, files)?);
        }
        Ok(Some((splits, size)))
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

/// Compaction can combine ranges that wrote [x] and [x, y]. Replay x once
/// across both ranges, and y only where it was actually staged. Columns
/// supplied by the same files still share a read and write.
fn rewrite_groups(
    schema: &TableSchema,
    mut by_column: IndexMap<String, Vec<usize>>,
) -> Option<IndexMap<Vec<usize>, Vec<String>>> {
    // A whole ROW and one of its children may also share a new range.
    // Split the ROW only when a child is supplied separately.
    if schema.core_options().data_evolution_nested_field_enabled() {
        // RowType.projectByPaths prefers exact top-level names, even when
        // they contain dots. Only a genuine nested write requires a split.
        let top_level = schema
            .fields()
            .iter()
            .map(|f| f.name())
            .collect::<HashSet<_>>();
        for field in schema.fields() {
            let DataType::Row(row) = field.data_type() else {
                continue;
            };
            if field.name().contains('.') || !by_column.contains_key(field.name()) {
                continue;
            }
            let children = row
                .fields()
                .iter()
                .map(|child| (child, format!("{}.{}", field.name(), child.name())));
            if !children.clone().any(|(_, path)| {
                by_column.contains_key(&path) && !top_level.contains(path.as_str())
            }) {
                continue;
            }
            let whole = by_column.shift_remove(field.name()).unwrap();
            for (child, path) in children {
                // As in RowType.collectLeafPaths, every generated path must
                // unambiguously identify the same child when read back.
                if child.name().contains('.') || top_level.contains(path.as_str()) {
                    return None;
                }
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
    Some(groups)
}
