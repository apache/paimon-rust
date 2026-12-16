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

//! Validate the local row IDs of rotated and sparse Java sorted indexes.

use super::*;
use crate::btree::{make_key_comparator, BTreeIndexMeta, BTreeIndexReader};
use crate::spec::{DataEvolutionIndexSourceMeta, PredicateOperator, RowType};
use crate::table::bitmap_global_index_reader::BitmapGlobalIndexReader;
use crate::table::global_index_scanner::sorted_file_meta;
use crate::table::global_index_types::BTREE_GLOBAL_INDEX_TYPE;
use crate::table::index_file_path::IndexFileLocation;
use crate::table::search_scan_split::deleted_row_ranges_for_search_sources;
use crate::table::RowRange;
use crate::Error;
use roaring::RoaringTreemap;
use std::collections::hash_map::Entry;

#[derive(PartialEq, Eq, Hash)]
pub(super) struct RunKey<'a> {
    kind: &'static str,
    field: i32,
    extra_fields: &'a [i32],
    partition: &'a [u8],
    bucket: i32,
    range: (i64, i64),
}

pub(super) fn run_key(entry: &IndexManifestEntry) -> Option<RunKey<'_>> {
    let file = &entry.index_file;
    let meta = file.global_index_meta.as_ref()?;
    Some(RunKey {
        kind: sorted_run_type(&file.index_type)?,
        field: meta.index_field_id,
        extra_fields: meta.extra_field_ids.as_deref().unwrap_or_default(),
        partition: partition_key(&entry.partition),
        bucket: entry.bucket,
        range: (meta.row_range_start, meta.row_range_end),
    })
}

#[derive(Debug)]
pub(in crate::table::table_commit) struct SortedRun<'a> {
    meta: &'a GlobalIndexMeta,
    source_id: i64,
    width: u64,
    missing: u64,
    files: Vec<(&'a IndexFileMeta, BTreeIndexMeta)>,
}

impl<'a> SortedRun<'a> {
    // Java rotates files even within one repeated key. The source metadata
    // identifies a snapshot, not an attempt, so counts alone cannot detect
    // duplicate fragments from a retry.
    pub(super) fn prepare(
        run: &[(&'a IndexManifestEntry, &'a GlobalIndexMeta)],
    ) -> Result<Option<Self>> {
        let (first, meta) = run[0];
        let invalid = || coverage_error(meta);
        let width = meta
            .row_range_end
            .checked_sub(meta.row_range_start)
            .and_then(|n| n.checked_add(1))
            .filter(|n| *n > 0 && meta.row_range_start >= 0)
            .ok_or_else(invalid)?;
        let Some(source) = meta.source_meta.as_deref() else {
            if let Some(&(other, other_meta)) = run.get(1) {
                return Err(global_index_overlap_error(first, meta, other, other_meta));
            }
            return Err(Error::DataInvalid {
                message: format!(
                    "Missing source metadata for sorted index file '{}'",
                    first.index_file.file_name
                ),
                source: None,
            });
        };
        let source_id = DataEvolutionIndexSourceMeta::deserialize(source)?.scan_snapshot_id();
        let file_bounds = |file: &IndexFileMeta, piece: &GlobalIndexMeta| {
            let bounds = sorted_file_meta(
                &file.file_name,
                piece.index_meta.as_deref().unwrap_or_default(),
            )?;
            if bounds.first_key.is_some() != bounds.last_key.is_some()
                || (bounds.only_nulls() && !bounds.has_nulls)
            {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Invalid bounds for nonempty sorted index file '{}'",
                        file.file_name
                    ),
                    source: None,
                });
            }
            Ok(bounds)
        };
        if run.len() == 1 && first.index_file.row_count == width {
            // A complete native file can skip the row-ID scan, but still
            // needs a verifiable source snapshot and readable bounds.
            file_bounds(&first.index_file, meta)?;
            return Ok(None);
        }

        let mut names = HashSet::new();
        let mut files = Vec::with_capacity(run.len());
        let mut missing = width;
        for &(entry, piece) in run {
            let file = &entry.index_file;
            if !same_index_partition(&first.partition, &entry.partition)
                || first.bucket != entry.bucket
                || meta.source_meta != piece.source_meta
                || !names.insert(file.file_name.as_str())
            {
                return Err(global_index_overlap_error(first, meta, entry, piece));
            }
            if file.row_count <= 0 || file.row_count > missing {
                return Err(invalid());
            }
            missing -= file.row_count;
            files.push((file, file_bounds(file, piece)?));
        }
        Ok(Some(Self {
            meta,
            source_id,
            width: width as u64,
            missing: missing as u64,
            files,
        }))
    }

    fn key_type(&self, table: &Table) -> Result<DataType> {
        let fields = std::iter::once(&self.meta.index_field_id)
            .chain(self.meta.extra_field_ids.iter().flatten())
            .map(|id| {
                table
                    .schema()
                    .fields()
                    .iter()
                    .find(|f| f.id() == *id)
                    .cloned()
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| coverage_error(self.meta))?;
        Ok(if fields.len() == 1 {
            fields[0].data_type().clone()
        } else {
            DataType::Row(RowType::new(fields))
        })
    }
}

impl TableCommit {
    pub(super) async fn check_sorted_index_coverage(&self, runs: Vec<SortedRun<'_>>) -> Result<()> {
        let mut deletions = HashMap::new();
        for run in runs {
            let mut covered = RoaringTreemap::new();
            if run.missing > 0 {
                // Spark can omit rows deleted at build time. Later deletions
                // cannot explain a hole in an already prepared index.
                let ranges = match deletions.entry(run.source_id) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => {
                        let source = self.index_history_snapshot(run.source_id).await?;
                        let pinned = self.table.copy_with_pinned_snapshot(Some(&source));
                        entry.insert(deleted_row_ranges_for_search_sources(&pinned).await?)
                    }
                };
                let start = run.meta.row_range_start;
                let end = run.meta.row_range_end;
                let first = ranges.partition_point(|range: &RowRange| range.to() < start);
                for range in ranges[first..]
                    .iter()
                    .take_while(|range| range.from() <= end)
                {
                    covered.insert_range(
                        (range.from().max(start) - start) as u64
                            ..=(range.to().min(end) - start) as u64,
                    );
                }
                if covered.len() != run.missing {
                    return Err(coverage_error(run.meta));
                }
            }
            let key_type = run.key_type(&self.table)?;
            for (file, bounds) in run.files {
                let rows = sorted_file_rows(&self.table, file, &bounds, &key_type).await?;
                if rows.len() != file.row_count as u64
                    || rows.max().is_some_and(|id| id >= run.width)
                    || !covered.is_disjoint(&rows)
                {
                    return Err(coverage_error(run.meta));
                }
                covered |= rows;
            }
            debug_assert_eq!(covered.len(), run.width);
        }
        Ok(())
    }
}

async fn sorted_file_rows(
    table: &Table,
    file: &IndexFileMeta,
    bounds: &BTreeIndexMeta,
    key_type: &DataType,
) -> Result<RoaringTreemap> {
    let path = IndexFileLocation::Global {
        table_path: table.location().trim_end_matches('/'),
    }
    .resolve(&file.file_name, file.external_path.as_deref());
    let io = table.file_io();
    let input = io.new_input(&path)?;
    let size = if file.file_size > 0 {
        file.file_size as u64
    } else {
        input.metadata().await?.size
    };
    let reader = Box::new(input.reader_with_size(size).await?);
    let invalid = |error| Error::DataInvalid {
        message: format!(
            "Failed to read sorted index row IDs from '{}'",
            file.file_name
        ),
        source: Some(Box::new(error)),
    };
    if sorted_run_type(&file.index_type) == Some(BTREE_GLOBAL_INDEX_TYPE) {
        let reader = BTreeIndexReader::open(reader, size, bounds, make_key_comparator(key_type))
            .await
            .map_err(invalid)?;
        let mut rows = reader.all_non_null_rows().await.map_err(invalid)?;
        rows |= reader.null_bitmap().await.map_err(invalid)?;
        Ok(rows)
    } else {
        let context = io.global_index_cache.context();
        let reader = BitmapGlobalIndexReader::open_with_context(reader, size, &context)
            .await
            .map_err(invalid)?;
        let mut rows = reader
            .query(PredicateOperator::IsNotNull, &[], key_type)
            .await
            .map_err(invalid)?;
        rows |= reader
            .query(PredicateOperator::IsNull, &[], key_type)
            .await
            .map_err(invalid)?;
        Ok(rows)
    }
}

fn coverage_error(meta: &GlobalIndexMeta) -> Error {
    Error::DataInvalid {
        message: format!(
            "Sorted index files for field {} must cover row range [{}, {}] exactly once, excluding only rows deleted at the source snapshot.",
            meta.index_field_id, meta.row_range_start, meta.row_range_end
        ),
        source: None,
    }
}
