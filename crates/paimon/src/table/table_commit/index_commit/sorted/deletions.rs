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
use crate::deletion_vector::DeletionVectorFactory;
use crate::table::{deletion_vector_index, merge_row_ranges, RowRange};

impl TableCommit {
    /// Resolve only the DV ranges anchored in the requested partitions,
    /// buckets and global row ranges. A container may cover unrelated files.
    pub(super) async fn sorted_deletions<'a>(
        &self,
        snapshot: &Option<Snapshot>,
        changes: &[ManifestEntry],
        indexes: &[IndexManifestEntry],
        keys: impl Iterator<Item = &'a SortedRunKey>,
    ) -> Result<RoaringTreemap> {
        let mut selected = HashMap::new();
        for key in keys {
            selected
                .entry((key.partition.as_slice(), key.bucket))
                .or_insert_with(Vec::new)
                .push(RowRange::new(key.range.0, key.range.1));
        }
        let mut deleted = RoaringTreemap::new();
        if selected.is_empty() {
            return Ok(deleted);
        }
        for ranges in selected.values_mut() {
            *ranges = merge_row_ranges(std::mem::take(ranges));
        }
        let fields = self.table.schema().partition_fields();
        let filter = if fields.is_empty() {
            None
        } else {
            Some(PartitionFilter::from_partition_set(
                selected.keys().map(|(p, _)| p.to_vec()).collect(),
                &fields,
            )?)
        };
        let mut entries = self
            .scan_snapshot_entries(snapshot, filter.as_ref())
            .await?;
        entries.extend_from_slice(changes);
        let active = merge_active_entries(entries);
        let anchors = active
            .iter()
            .filter_map(|entry| {
                let partition = partition_key(entry.partition());
                let ranges = selected.get(&(partition, entry.bucket()))?;
                let (start, end) = entry.file().row_id_range()?;
                let first = ranges.partition_point(|range| range.to() < start);
                if ranges.get(first)?.from() > end {
                    return None;
                }
                Some((
                    (partition, entry.bucket(), entry.file().file_name.as_str()),
                    (start, end, &ranges[first..]),
                ))
            })
            .collect::<HashMap<_, _>>();

        for entry in indexes
            .iter()
            .filter(|entry| entry.index_file.index_type == DELETION_VECTORS_INDEX_TYPE)
        {
            let partition = partition_key(&entry.partition);
            for (name, meta) in entry.index_file.deletion_vectors_ranges.iter().flatten() {
                let Some(&(start, end, mut ranges)) =
                    anchors.get(&(partition, entry.bucket, name.as_str()))
                else {
                    continue;
                };
                let path = deletion_vector_index::file_path(
                    &self.table,
                    partition,
                    entry.bucket,
                    &entry.index_file,
                )?;
                let file = crate::DeletionFile::new(
                    path,
                    meta.offset.into(),
                    meta.length.into(),
                    meta.cardinality,
                );
                let dv = DeletionVectorFactory::read(self.table.file_io(), &file).await?;
                for (from, to) in dv.deleted_ranges() {
                    if i64::from(to) > end - start {
                        return Err(Error::DataInvalid {
                            message: format!("Deletion vector exceeds data file '{name}'"),
                            source: None,
                        });
                    }
                    let from = start + i64::from(from);
                    let to = start + i64::from(to);
                    ranges = &ranges[ranges.partition_point(|range| range.to() < from)..];
                    for range in ranges.iter().take_while(|range| range.from() <= to) {
                        deleted.insert_range(
                            from.max(range.from()) as u64..=to.min(range.to()) as u64,
                        );
                    }
                }
            }
        }
        Ok(deleted)
    }
}
