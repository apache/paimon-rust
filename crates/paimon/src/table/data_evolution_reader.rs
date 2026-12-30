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

mod blob_fallback;
mod blob_order;
mod vector_versions;

use super::blob_resolver::BlobReadLimiter;
use super::data_file_reader::{
    file_index_selection_to_local_ranges, insert_column_at, project_residual_output,
    row_id_column_for_batch, selected_row_ids, DataFileReadTiming, DataFileReader,
};
use super::read_limit::take_limited_batch;
use crate::arrow::format::FilePredicates;
use crate::arrow::format::MosaicPrefetchOptions;
use crate::arrow::ReadBudget;
use crate::deletion_vector::{DeletionVector, DeletionVectorFactory};
use crate::file_index::evaluator::evaluate_file_index;
use crate::file_index::file_index_result::FileIndexResult;
use crate::io::FileIO;
use crate::spec::{
    BlobDescriptor, BlobViewStruct, CoreOptions, DataField, DataFileMeta, DataType, Predicate,
    VideoFrameDescriptor, ROW_ID_FIELD_NAME, SEQUENCE_NUMBER_FIELD_ID,
};
use crate::table::dedicated_format_file_writer::is_blob_or_video_file_name;
use crate::table::schema_manager::SchemaManager;
use crate::table::source::{
    any_range_overlaps_file, column_update_range, is_data_evolution_normal_file,
    is_vector_store_file_name,
};
use crate::table::stats_filter::group_by_overlapping_row_id;
use crate::table::{ArrowRecordBatchStream, RESTEnv, RowRange, Table};
use crate::{DataSplit, Error};
use arrow_array::{Array, Int64Array, LargeBinaryArray, RecordBatch};
use async_stream::try_stream;
use futures::{StreamExt, TryStreamExt};
use roaring::RoaringBitmap;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

/// Whether the files in a split can be read independently (no column-wise merge needed).
pub(super) fn is_raw_convertible(files: &[DataFileMeta]) -> bool {
    // A split containing a dedicated vector file must go through the column-merge
    // path so vector columns are routed to their VectorBunch source. Check this
    // BEFORE the single-file early-return.
    if files
        .iter()
        .any(|file| is_vector_store_file_name(&file.file_name))
    {
        return false;
    }
    if files.len() <= 1 {
        return true;
    }
    // If all files have first_row_id and their row_id ranges don't overlap, they're independent.
    if files.iter().any(|f| f.first_row_id.is_none()) {
        return false;
    }
    let mut ranges: Vec<(i64, i64)> = files
        .iter()
        .map(|f| {
            let start = f.first_row_id.unwrap();
            (start, start + f.row_count)
        })
        .collect();
    ranges.sort_by_key(|r| r.0);
    for w in ranges.windows(2) {
        if w[0].1 > w[1].0 {
            return false;
        }
    }
    true
}

pub(super) const MAX_MERGE_BATCH_ROWS: usize = 1024;

/// Split a reader input into independently readable row-id groups.
///
/// Native chunk shuffle can deliberately combine several disjoint groups in
/// one split. If any group needs column merging, checking only the whole split
/// is insufficient: all normal files would then be sent to one merge group,
/// which requires a single shared row-id range.
fn reader_file_groups(files: &[DataFileMeta]) -> Vec<Vec<DataFileMeta>> {
    if files.iter().all(is_data_evolution_normal_file) && is_raw_convertible(files) {
        vec![files.to_vec()]
    } else {
        group_by_overlapping_row_id(files.to_vec())
    }
}

/// Reuse the field merger without an anchor or deletion mask. The compactor
/// has already checked contiguous physical coverage for every written field.
pub(super) async fn read_vector_compaction(
    table: &crate::table::Table,
    split: &DataSplit,
    fields: Vec<DataField>,
    first: i64,
    last: i64,
    resources: Option<crate::resource::ResourceContext>,
) -> crate::Result<ArrowRecordBatchStream> {
    let budget = super::table_read::configured_parquet_read_budget(table)?;
    let budget = resources.map_or_else(
        || budget.clone(),
        |resources| Arc::new(budget.with_resources(resources)),
    );
    let reader = DataEvolutionReader::new(
        table.file_io().clone(),
        table.schema_manager().clone(),
        table.schema().id(),
        table.schema().fields().to_vec(),
        fields,
        Vec::new(),
        true,
        HashSet::new(),
        HashSet::new(),
        false,
        None,
    )?
    .with_batch_size(Some(table.schema().core_options().read_batch_size()?))
    .with_table_options(table.schema().options().clone())
    .with_mosaic_prefetch(super::table_read::configured_mosaic_prefetch(table)?)
    .with_parquet_read_budget(Some(budget));
    let group = PreparedMergeGroup {
        files: normalize_merge_group(split.data_files().to_vec())?,
        logical_row_count: last - first + 1,
        first_row_id: first,
    };
    let plan = reader.plan_sources(&group, None).await?;
    reader.merge_files_by_columns(
        split,
        plan,
        None,
        None,
        usize::try_from(last - first + 1).map_err(|_| Error::DataInvalid {
            message: "Vector compaction range exceeds addressable rows".into(),
            source: None,
        })?,
        None,
    )
}

/// Read one validated BLOB compaction range without a normal-file anchor or
/// deletion filtering. Descriptors let the writer stream the payload copies.
pub(super) fn read_blob_compaction(
    split: &DataSplit,
    field: DataField,
    file_io: FileIO,
    first: i64,
    last: i64,
    batch_size: usize,
) -> crate::Result<ArrowRecordBatchStream> {
    let mut bunch = BlobBunch::new(first, last - first + 1);
    for file in split.data_files() {
        bunch.add(file.clone())?;
    }
    bunch.finalize()?;
    bunch.validate_logical_range()?;
    blob_fallback::read(
        split,
        bunch,
        vec![field],
        None,
        Some(batch_size),
        file_io,
        true,
        BlobReadLimiter::new(),
        true,
        None,
    )
}

/// Reads data files in data evolution mode, merging columns from files
/// that share the same logical row range.
pub(crate) struct DataEvolutionReader {
    file_io: FileIO,
    schema_manager: SchemaManager,
    table_schema_id: i64,
    table_fields: Vec<DataField>,
    partition_fields: Vec<DataField>,
    /// read_type with _ROW_ID filtered out, widened with complete predicate
    /// ROW inputs and extra top-level columns — used for file reads and the
    /// column-merge plan.
    wide_file_read_type: Vec<DataField>,
    /// Position of _ROW_ID in the original read_type, if requested.
    row_id_index: Option<usize>,
    /// Arrow schema of the FINAL output (the caller's read_type, including
    /// _ROW_ID if requested). Batches are projected back to this after the
    /// residual filter.
    output_schema: Arc<arrow_schema::Schema>,
    output_read_type: Vec<DataField>,
    /// Arrow schema of wide batches at the _ROW_ID attach point: the original
    /// read_type columns in caller order, then the extra predicate columns.
    wide_output_schema: Arc<arrow_schema::Schema>,
    /// Data predicates (table-schema leaf indices). Available for pruning and
    /// applied exactly after `_ROW_ID` attachment before yielding.
    predicates: Vec<Predicate>,
    blob_as_descriptor: bool,
    defer_external_blobs: bool,
    blob_descriptor_fields: HashSet<String>,
    blob_view_fields: HashSet<String>,
    blob_view_resolve_enabled: bool,
    blob_view_catalog: Option<BlobViewCatalog>,
    blob_read_limiter: BlobReadLimiter,
    batch_size: Option<usize>,
    limit: Option<usize>,
    parquet_read_budget: Option<Arc<ReadBudget>>,
    table_options: Arc<HashMap<String, String>>,
    mosaic_prefetch: MosaicPrefetchOptions,
    read_timing: Option<Arc<DataFileReadTiming>>,
}

// A merge cursor can retain every field read for a residual predicate across
// yields, even after projecting that field out of the final output.
pub(super) fn data_evolution_scan_fields(
    read_type: &[DataField],
    table_fields: &[DataField],
    predicates: &[Predicate],
) -> Vec<DataField> {
    let file_read_type: Vec<DataField> = read_type
        .iter()
        .filter(|f| f.name() != ROW_ID_FIELD_NAME)
        .cloned()
        .collect();
    if predicates.is_empty() {
        return file_read_type;
    }

    // Nested predicates widen the complete ROW. Their root indices refer to
    // the table schema, including columns outside the requested projection.
    let file_predicates = FilePredicates {
        predicates: predicates.to_vec(),
        row_filter_factory: None,
        file_fields: table_fields.to_vec(),
    };
    crate::arrow::residual::widen_scan_fields(&file_read_type, Some(&file_predicates))
}

impl DataEvolutionReader {
    // Lockstep readers cannot wait for another input while holding the first reservation.
    pub(super) fn supports_split_output_budget(split: &DataSplit) -> bool {
        if split.is_streaming() {
            return false;
        }
        let mut has_parquet = false;
        for file in split.data_files() {
            // Match the reader selected for _EXTERNAL_PATH, including dedicated files.
            let path = split.data_file_path(file);
            if file.file_name.ends_with(".blob") && path.ends_with(".blob") {
                continue;
            }
            // Sparse reads can switch to a ROW sidecar before Parquet reserves output bytes.
            if has_parquet
                || !path.ends_with(".parquet")
                || file.extra_files.iter().any(|name| name.ends_with(".row"))
            {
                return false;
            }
            has_parquet = true;
        }
        has_parquet
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        file_io: FileIO,
        schema_manager: SchemaManager,
        table_schema_id: i64,
        table_fields: Vec<DataField>,
        read_type: Vec<DataField>,
        predicates: Vec<Predicate>,
        blob_as_descriptor: bool,
        blob_descriptor_fields: HashSet<String>,
        blob_view_fields: HashSet<String>,
        blob_view_resolve_enabled: bool,
        blob_view_catalog: Option<BlobViewCatalog>,
    ) -> crate::Result<Self> {
        let projected_row_id_index = read_type.iter().position(|f| f.name() == ROW_ID_FIELD_NAME);
        let output_schema = crate::arrow::build_target_arrow_schema(&read_type)?;
        let wide_file_read_type =
            data_evolution_scan_fields(&read_type, &table_fields, &predicates);
        // Wide batches at the _ROW_ID attach point: original read_type columns
        // (caller order, _ROW_ID at row_id_index) followed by the extras. A
        // projected row_id_index falls within the original projection, so
        // inserting _ROW_ID never displaces a trailing extra column.
        let mut wide_read_type = wide_file_read_type.clone();
        if let Some(index) = projected_row_id_index {
            wide_read_type.insert(index, read_type[index].clone());
        }
        // A residual on `_ROW_ID` needs the column when `filter_wide_batch`
        // runs, even unprojected. `widen_scan_fields` cannot supply a
        // synthesized column, so append it and let `project_output` trim it.
        let row_id_index = match projected_row_id_index {
            Some(index) => Some(index),
            None if predicates
                .iter()
                .any(super::row_id_predicate::references_row_id) =>
            {
                wide_read_type.push(crate::spec::row_id_data_field());
                Some(wide_read_type.len() - 1)
            }
            None => None,
        };
        let wide_output_schema = crate::arrow::build_target_arrow_schema(&wide_read_type)?;

        Ok(Self {
            file_io,
            schema_manager,
            table_schema_id,
            table_fields,
            partition_fields: Vec::new(),
            wide_file_read_type,
            row_id_index,
            output_schema,
            output_read_type: read_type,
            wide_output_schema,
            predicates,
            blob_as_descriptor,
            defer_external_blobs: false,
            blob_descriptor_fields,
            blob_view_fields,
            blob_view_resolve_enabled,
            blob_view_catalog,
            blob_read_limiter: BlobReadLimiter::new(),
            batch_size: None,
            limit: None,
            parquet_read_budget: None,
            table_options: Arc::new(HashMap::new()),
            mosaic_prefetch: MosaicPrefetchOptions::default(),
            read_timing: None,
        })
    }

    pub(crate) fn with_deferred_external_blobs(mut self, defer: bool) -> Self {
        self.defer_external_blobs = defer;
        self
    }

    pub(crate) fn with_batch_size(mut self, batch_size: Option<usize>) -> Self {
        self.batch_size = batch_size;
        self
    }

    pub(crate) fn with_partition_fields(mut self, fields: Vec<DataField>) -> Self {
        self.partition_fields = fields;
        self
    }

    pub(super) fn with_blob_read_limiter(mut self, limiter: BlobReadLimiter) -> Self {
        self.blob_read_limiter = limiter;
        self
    }

    pub(crate) fn with_limit(mut self, limit: Option<usize>) -> Self {
        self.limit = limit;
        self
    }

    fn effective_batch_size(&self) -> Option<usize> {
        if self.limit.is_some() && self.predicate_needs_blob_resolution() {
            // A predicate on the resolved payload must inspect candidates in
            // order. Reading more than one before the quota is updated can
            // fetch a later, unselected payload (or invalid view reference).
            return Some(1);
        }
        match (self.batch_size, self.limit) {
            (Some(size), Some(limit)) if limit > 0 => Some(size.min(limit)),
            (None, Some(limit)) if limit > 0 => Some(limit),
            (size, _) => size,
        }
    }

    /// Managed BLOB payloads are fetched by the format reader, before the
    /// residual predicate. Select rows using ordinary-column predicates before
    /// opening payloads, including when the query has no output limit.
    fn needs_managed_blob_preselection(&self, splits: &[DataSplit]) -> bool {
        if self.predicates.is_empty()
            || self.blob_as_descriptor
            || !self
                .wide_file_read_type
                .iter()
                .any(|field| field.data_type().is_blob_file_field())
            || !splits.iter().any(|split| {
                split
                    .data_files()
                    .iter()
                    .any(|file| is_blob_or_video_file_name(&file.file_name))
            })
            // A legacy raw file without first_row_id cannot be addressed by
            // the preselection's global row ranges. Keep its existing read
            // behavior rather than changing a valid read into an error.
            || !splits.iter().all(|split| {
                split
                    .data_files()
                    .iter()
                    .all(|file| file.first_row_id.is_some())
            })
        {
            return false;
        }

        // A transported batch split can also contain only column files.
        // Dropping a projected vector during the prescan can discard rows
        // from an older version when there is no normal file fixing the range.
        if splits.iter().any(DataSplit::has_unanchored_vectors) {
            return false;
        }

        let blob_fields = self
            .table_fields
            .iter()
            .filter(|field| field.data_type().is_blob_file_field())
            .map(|field| field.name().to_string())
            .collect::<HashSet<_>>();
        !predicates_reference_any_field(&self.predicates, &blob_fields, &self.table_fields)
    }

    async fn preselect_managed_blob_rows(
        &self,
        splits: &[DataSplit],
    ) -> crate::Result<Vec<DataSplit>> {
        let mut remaining = self.limit;
        let mut selected = Vec::new();
        for split in splits {
            if remaining == Some(0) {
                break;
            }
            // This read projects only synthesized row IDs. Predicate columns
            // are widened internally; no managed BLOB field is requested, so
            // a .blob source may read its index but never its payload.
            let preselection = Self::new(
                self.file_io.clone(),
                self.schema_manager.clone(),
                self.table_schema_id,
                self.table_fields.clone(),
                vec![crate::spec::row_id_data_field()],
                self.predicates.clone(),
                true,
                HashSet::new(),
                HashSet::new(),
                false,
                None,
            )?
            .with_partition_fields(self.partition_fields.clone())
            .with_batch_size(self.batch_size)
            .with_limit(remaining)
            .with_parquet_read_budget(
                self.parquet_read_budget
                    .as_ref()
                    .map(ReadBudget::for_prescan),
            )
            .with_table_options(Arc::clone(&self.table_options))
            .with_mosaic_prefetch(self.mosaic_prefetch)
            .with_read_timing(self.read_timing.clone());
            let mut rows = preselection.read(std::slice::from_ref(split))?;
            let mut ranges = Vec::new();
            let mut selected_count = 0usize;
            while let Some(batch) = rows.next().await {
                let batch = batch?;
                let row_ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| Error::DataInvalid {
                        message: "Managed BLOB preselection did not return _ROW_ID".to_string(),
                        source: None,
                    })?;
                for index in 0..row_ids.len() {
                    if row_ids.is_null(index) {
                        return Err(Error::DataInvalid {
                            message: "Managed BLOB preselection requires non-null _ROW_ID"
                                .to_string(),
                            source: None,
                        });
                    }
                    let id = row_ids.value(index);
                    ranges.push(RowRange::new(id, id));
                    selected_count += 1;
                }
            }
            if !ranges.is_empty() {
                selected.push(
                    split
                        .clone()
                        .with_selected_row_ranges(crate::table::merge_row_ranges(ranges)),
                );
            }
            remaining = remaining.map(|limit| limit.saturating_sub(selected_count));
        }
        Ok(selected)
    }

    fn predicate_needs_blob_resolution(&self) -> bool {
        if self.predicates.is_empty() {
            return false;
        }
        let mut resolved_fields = HashSet::new();
        if self.blob_view_resolve_enabled && self.blob_view_catalog.is_some() {
            resolved_fields.extend(self.blob_view_fields.iter().cloned());
        }
        if !self.blob_as_descriptor {
            resolved_fields.extend(self.blob_descriptor_fields.iter().cloned());
            resolved_fields.extend(
                self.table_fields
                    .iter()
                    .filter(|field| field.data_type().is_blob_file_field())
                    .map(|field| field.name().to_string()),
            );
        }
        predicates_reference_any_field(&self.predicates, &resolved_fields, &self.table_fields)
    }

    pub(crate) fn with_parquet_read_budget(
        mut self,
        parquet_read_budget: Option<Arc<ReadBudget>>,
    ) -> Self {
        self.parquet_read_budget = parquet_read_budget;
        self
    }

    pub(crate) fn with_table_options(
        mut self,
        options: impl Into<Arc<HashMap<String, String>>>,
    ) -> Self {
        self.table_options = options.into();
        self
    }

    pub(crate) fn with_mosaic_prefetch(mut self, mosaic_prefetch: MosaicPrefetchOptions) -> Self {
        self.mosaic_prefetch = mosaic_prefetch;
        self
    }

    pub(crate) fn with_read_timing(mut self, read_timing: Option<Arc<DataFileReadTiming>>) -> Self {
        self.read_timing = read_timing;
        self
    }

    // Partition strings are expanded once per output row, outside the Parquet projection.
    fn partition_output_bytes(&self, split: &DataSplit) -> crate::Result<u64> {
        let rows = self.effective_batch_size().unwrap_or(1024) as u64;
        let mut bytes = 0u64;
        for field in &self.wide_file_read_type {
            let Some(index) = self
                .partition_fields
                .iter()
                .position(|p| p.id() == field.id())
            else {
                continue;
            };
            if !matches!(field.data_type(), DataType::Char(_) | DataType::VarChar(_)) {
                continue;
            }
            let partition = split.partition();
            let len = if partition.is_null_at(index) {
                0
            } else {
                partition.get_string(index)?.len() as u64
            };
            // UTF-8 data and one i32 offset per row plus the final offset.
            bytes = bytes
                .saturating_add(rows.saturating_mul(len + 4))
                .saturating_add(4);
        }
        Ok(bytes)
    }

    /// Read data files in data evolution mode.
    pub fn read(mut self, data_splits: &[DataSplit]) -> crate::Result<ArrowRecordBatchStream> {
        if self.limit == Some(0) {
            return Ok(futures::stream::empty().boxed());
        }
        let splits: Vec<DataSplit> = data_splits.to_vec();

        if self.needs_managed_blob_preselection(&splits) {
            return Ok(try_stream! {
                let selected = self.preselect_managed_blob_rows(&splits).await?;
                let mut reader = self;
                reader.predicates.clear();
                let mut rows = reader.read(&selected)?;
                while let Some(batch) = rows.next().await {
                    yield batch?;
                }
            }
            .boxed());
        }

        if let Some(budget) = self
            .parquet_read_budget
            .as_ref()
            .filter(|b| b.has_split_output_budget())
        {
            let mut bytes = 0;
            for split in &splits {
                bytes = bytes.max(self.partition_output_bytes(split)?);
            }
            self.parquet_read_budget = Some(Arc::new(budget.with_partition_bytes(bytes)));
        }

        Ok(try_stream! {
            let mut remaining = self.limit;
            let resolve_blob_views = !self.blob_view_read_fields().is_empty();
            let descriptor_fields = self.descriptor_fields_to_resolve(resolve_blob_views);
            let filter_before_blob_resolution =
                self.can_filter_before_blob_resolution(resolve_blob_views, &descriptor_fields);
            // LIMIT reads resolve views only after the surviving batch has
            // been selected. Eagerly scanning every split here can fail on a
            // reference beyond the quota and load unrelated upstream blobs.
            let mut blob_view_lookup = if resolve_blob_views && (self.limit.is_some() || splits.iter().any(|split|
                split.data_files().iter().any(|file| file.extra_files.iter().any(|name| name.ends_with(".row"))))) {
                Some(BlobViewLookup::default())
            } else {
                self.preload_blob_view_lookup(&splits, filter_before_blob_resolution)
                    .await?
            };
            let descriptor_fields = self.descriptor_fields_to_resolve(blob_view_lookup.is_some());
            let filter_before_blob_resolution =
                self.can_filter_before_blob_resolution(blob_view_lookup.is_some(), &descriptor_fields);

            // A raw-convertible split consists only of independent files: every
            // row-id segment has a single column provider, so predicates can be
            // pushed into its file reader. Keep the exact residual below as a
            // format-independent backstop.
            //
            // Positional `_ROW_ID` attachment needs the unfiltered physical row
            // stream, and predicates on resolved BLOB/BLOB-view values must run
            // after that transformation. Both cases deliberately stay on the
            // residual-only path.
            let push_down_raw_predicates = !self.predicates.is_empty()
                && self.row_id_index.is_none()
                && filter_before_blob_resolution;
            // A bitmap selection preserves physical positions, including when
            // `_ROW_ID` needs attaching before the residual predicate runs.
            let file_index_predicates = if filter_before_blob_resolution
                && CoreOptions::new(&self.table_options).file_index_read_enabled()
            {
                super::bucket_filter::exclude_partition_conjuncts(
                    &self.predicates, &self.table_fields, &self.partition_fields,
                )
            } else {
                Vec::new()
            };
            // A managed BLOB file fetches payloads as its batch is decoded.
            // Keep batches small and restrict predicate-free file selections
            // to the remaining output quota below.
            let batch_size = self.effective_batch_size();
            let raw_file_reader = DataFileReader::new(
                self.file_io.clone(),
                self.schema_manager.clone(),
                self.table_schema_id,
                self.table_fields.clone(),
                |fields| Ok(fields.to_vec()),
                self.wide_file_read_type.clone(),
                if push_down_raw_predicates {
                    self.predicates.clone()
                } else {
                    Vec::new()
                },
            )
            .with_partition_fields(self.partition_fields.clone())
            .with_batch_size(batch_size)
            .with_blob_parallelism(self.blob_read_limiter.parallelism())
            .with_parquet_read_budget(self.parquet_read_budget.clone())
            .with_table_options(Arc::clone(&self.table_options))
            .with_mosaic_prefetch(self.mosaic_prefetch)
            .with_read_timing(self.read_timing.clone());

            'splits: for split in splits {
                if remaining == Some(0) {
                    break;
                }
                let row_ranges = split
                    .row_ranges()
                    .map(|ranges| crate::table::merge_row_ranges(ranges.to_vec()));
                // A chunk may span several disjoint row-id groups while one
                // group still needs column-wise merging. Process each aligned
                // group independently; treating the whole chunk as one merge
                // group would require unrelated normal files to share a range.
                let file_groups = if split.is_streaming() {
                    group_by_overlapping_row_id(split.data_files().to_vec())
                } else {
                    reader_file_groups(split.data_files())
                };

                for files in file_groups {
                    if remaining == Some(0) {
                        break 'splits;
                    }
                    let column_updates = !files.iter().any(is_data_evolution_normal_file);
                    if (!column_updates && is_raw_convertible(&files))
                        || (column_updates && self.single_data_file_with_vector_marker(&files).await?) {
                        for file_meta in files {
                            if remaining == Some(0) {
                                break 'splits;
                            }
                            let deletion_vector = read_file_deletion_vector(
                                &self.file_io,
                                &split,
                                &file_meta,
                            )
                            .await?;
                            let (data_fields, file_schema_nested_enabled) = raw_file_physical_fields(
                                &self.schema_manager,
                                self.table_schema_id,
                                &self.table_fields,
                                &file_meta,
                            )
                            .await?;

                            let has_row_id = file_meta.first_row_id.is_some();
                            let requested_row_ranges = if has_row_id { row_ranges.clone() } else { None };
                            let mut effective_row_ranges = requested_row_ranges.clone();
                            let mut has_bitmap_selection = false;
                            if !file_index_predicates.is_empty() {
                                match evaluate_file_index(
                                    &self.file_io,
                                    split.bucket_path(),
                                    &file_meta,
                                    &self.table_fields,
                                    data_fields.as_deref().unwrap_or(&self.table_fields),
                                    &file_index_predicates,
                                ).await? {
                                    FileIndexResult::Skip => continue,
                                    FileIndexResult::Selection(selection) => {
                                        if let Some(local_ranges) =
                                            file_index_selection_to_local_ranges(
                                                &selection,
                                                file_meta.row_count,
                                            )? {
                                            has_bitmap_selection = selection.len() < file_meta.row_count as u64;
                                            let base = file_meta.first_row_id.unwrap_or(0);
                                            let index_ranges = local_ranges
                                                .into_iter()
                                                .map(|range| RowRange::new(
                                                    base + range.from(),
                                                    base + range.to(),
                                                ))
                                                .collect::<Vec<_>>();
                                            effective_row_ranges = Some(match effective_row_ranges {
                                                Some(ref ranges) =>
                                                    intersect_local_ranges(ranges, &index_ranges),
                                                None => index_ranges,
                                            });
                                        }
                                    }
                                    FileIndexResult::Remain => {}
                                }
                            }
                            // Java applies DV to a selective bitmap before
                            // choosing ROW. DV alone and LIMIT cannot trigger it.
                            let sidecar_row_ranges = if has_bitmap_selection {
                                selected_absolute_row_ranges_for_file(
                                    file_meta.first_row_id.unwrap_or(0),
                                    file_meta.row_count,
                                    effective_row_ranges.as_deref(),
                                    deletion_vector.as_deref(),
                                )?
                            } else {
                                effective_row_ranges.clone()
                            };
                            if self.predicates.is_empty() {
                                if let Some(left) = remaining {
                                    let selected = selected_absolute_row_ranges_for_file(
                                        file_meta.first_row_id.unwrap_or(0),
                                        file_meta.row_count,
                                        effective_row_ranges.as_deref(),
                                        deletion_vector.as_deref(),
                                    )?;
                                    effective_row_ranges = Some(prefix_row_ranges(
                                        selected,
                                        file_meta.first_row_id.unwrap_or(0),
                                        file_meta.row_count,
                                        left,
                                    ));
                                }
                            }

                            let mut ids = if self.row_id_index.is_some() && has_row_id {
                                selected_absolute_row_ranges_for_file(
                                    file_meta.first_row_id.unwrap(),
                                    file_meta.row_count,
                                    effective_row_ranges.as_deref(),
                                    deletion_vector.as_deref(),
                                )?
                                .map(|ranges| selected_row_ids(0, ranges))
                            } else {
                                None
                            };
                            let mut row_id_cursor = file_meta.first_row_id;

                            let mut stream = raw_file_reader.clone()
                                .with_nested_field_enabled(
                                    CoreOptions::new(&self.table_options)
                                        .data_evolution_nested_field_enabled()
                                        || file_schema_nested_enabled,
                                )
                                .read_single_file_stream_with_requested_ranges(
                                &split,
                                file_meta,
                                data_fields,
                                deletion_vector,
                                effective_row_ranges,
                                sidecar_row_ranges,
                            )?;
                            while remaining != Some(0) {
                                let Some(batch) = stream.next().await else { break };
                                let batch = batch?;
                                let num_rows = batch.num_rows();
                                let batch = if let Some(idx) = self.row_id_index {
                                    let array = row_id_column_for_batch(
                                        num_rows, &mut row_id_cursor, ids.as_mut(),
                                    )?;
                                    insert_column_at(batch, Arc::new(array), idx, &self.wide_output_schema)?
                                } else {
                                    batch
                                };
                                yield self.finish_wide_batch(
                                    batch,
                                    &mut blob_view_lookup,
                                    &descriptor_fields,
                                    filter_before_blob_resolution,
                                    &mut remaining,
                                ).await?;
                            }
                        }
                    } else {
                        let prepared_group = PreparedMergeGroup::new(files)?;
                        let mut indexed_row_ranges = row_ranges.clone();
                        let mut has_bitmap_selection = false;
                        if !file_index_predicates.is_empty() {
                            match self.evaluate_group_file_indexes(&split, &prepared_group).await? {
                                FileIndexResult::Skip => continue,
                                FileIndexResult::Selection(selection) => {
                                    if let Some(local_ranges) = file_index_selection_to_local_ranges(
                                        &selection,
                                        prepared_group.logical_row_count,
                                    )? {
                                        has_bitmap_selection = selection.len() < prepared_group.logical_row_count as u64;
                                        let index_ranges = local_ranges.into_iter().map(|range| {
                                            RowRange::new(
                                                prepared_group.first_row_id + range.from(),
                                                prepared_group.first_row_id + range.to(),
                                            )
                                        }).collect::<Vec<_>>();
                                        indexed_row_ranges = Some(match indexed_row_ranges {
                                            Some(ref ranges) => intersect_local_ranges(ranges, &index_ranges),
                                            None => index_ranges,
                                        });
                                    }
                                }
                                FileIndexResult::Remain => {}
                            }
                        }
                        if indexed_row_ranges.as_ref().is_some_and(Vec::is_empty) {
                            continue;
                        }
                        let anchor_deletion_vector = read_anchor_deletion_vector(
                            &self.file_io,
                            &split,
                            &prepared_group.files,
                        )
                        .await?;
                        let mut selected_ranges = selected_absolute_row_ranges_for_file(
                            prepared_group.first_row_id,
                            prepared_group.logical_row_count,
                            indexed_row_ranges.as_deref(),
                            anchor_deletion_vector
                                .as_ref()
                                .map(|ctx| ctx.deletion_vector.as_ref()),
                        )?;
                        // Every provider shares the DV-aware bitmap. Without
                        // a selective bitmap, only caller ranges choose ROW.
                        // LIMIT never changes sidecar eligibility.
                        let sidecar_row_ranges = if has_bitmap_selection {
                            selected_ranges.clone()
                        } else {
                            indexed_row_ranges.clone()
                        };
                        // Plan against the caller's selection, before LIMIT, shuffle
                        // or positional slicing narrows physical I/O.
                        let planning_ranges = if column_updates {
                            split.column_update_ranges(sidecar_row_ranges.as_deref())
                        } else {
                            sidecar_row_ranges.as_deref()
                        };
                        let source_plan = self.plan_sources(&prepared_group, planning_ranges).await?;
                        if let Some(coverage) = &source_plan.tracking_ranges {
                            let ranges = match selected_ranges.as_deref() {
                                Some(selected) => intersect_local_ranges(selected, coverage),
                                None => coverage.clone(),
                            };
                            if ranges.is_empty() {
                                continue;
                            }
                            indexed_row_ranges = Some(ranges.clone());
                            selected_ranges = Some(ranges);
                        }
                        let effective_row_ranges = if self.predicates.is_empty() {
                            if let Some(left) = remaining {
                                selected_ranges = Some(prefix_row_ranges(
                                    selected_ranges,
                                    prepared_group.first_row_id,
                                    prepared_group.logical_row_count,
                                    left,
                                ));
                                selected_ranges.clone()
                            } else {
                                indexed_row_ranges.clone()
                            }
                        } else {
                            indexed_row_ranges
                        };
                        let expected_output_rows = match selected_ranges.as_ref() {
                            Some(ranges) => ranges.iter().map(|r| r.count() as usize).sum(),
                            None => prepared_group.logical_row_count as usize,
                        };

                        let mut ids = selected_ranges.map(|ranges| selected_row_ids(0, ranges));
                        let mut row_id_cursor = Some(prepared_group.first_row_id);

                        let mut merge_stream = self.merge_files_by_columns(
                            &split,
                            source_plan,
                            effective_row_ranges,
                            sidecar_row_ranges,
                            expected_output_rows,
                            anchor_deletion_vector,
                        )?;
                        while remaining != Some(0) {
                            let Some(batch) = merge_stream.next().await else { break };
                            let batch = batch?;
                            let num_rows = batch.num_rows();
                            let batch = if let Some(idx) = self.row_id_index {
                                let array = row_id_column_for_batch(
                                    num_rows, &mut row_id_cursor, ids.as_mut(),
                                )?;
                                insert_column_at(batch, Arc::new(array), idx, &self.wide_output_schema)?
                            } else {
                                batch
                            };
                            yield self.finish_wide_batch(
                                batch,
                                &mut blob_view_lookup,
                                &descriptor_fields,
                                filter_before_blob_resolution,
                                &mut remaining,
                            ).await?;
                        }
                    }
                }
            }
        }
        .boxed())
    }

    /// Apply the residual predicates to a wide batch (post `_ROW_ID` attach).
    ///
    /// `_ROW_ID` correctness: ids are attached before this filter, so surviving
    /// rows keep their original ids.
    fn filter_wide_batch(&self, batch: RecordBatch) -> crate::Result<RecordBatch> {
        if self.predicates.is_empty() {
            return Ok(batch);
        }

        let mask = crate::arrow::residual::evaluate_predicates_mask(
            &batch,
            &self.predicates,
            &self.table_fields,
            &self.wide_file_read_type,
        )?;
        match mask {
            Some(mask) => arrow_select::filter::filter_record_batch(&batch, &mask).map_err(|e| {
                Error::DataInvalid {
                    message: format!("Failed to filter data-evolution batch by predicates: {e}"),
                    source: Some(Box::new(e)),
                }
            }),
            None => Ok(batch),
        }
    }

    /// Restore the original top-level prefix and nested projection after the
    /// residual has evaluated against complete ROW inputs.
    fn project_output(&self, filtered: RecordBatch) -> crate::Result<RecordBatch> {
        // DIFF needs to tell materialized ROW payloads from references,
        // even when their bytes happen to encode a valid descriptor.
        let schema = if self.defer_external_blobs {
            super::row_sidecar::propagate_blob_data(&self.output_schema, &filtered)
        } else {
            self.output_schema.clone()
        };
        project_residual_output(
            filtered,
            &self.wide_file_read_type,
            &self.output_read_type,
            schema,
        )
    }

    async fn finish_wide_batch(
        &self,
        batch: RecordBatch,
        blob_view_lookup: &mut Option<BlobViewLookup>,
        descriptor_fields: &HashSet<String>,
        filter_before_blob_resolution: bool,
        remaining: &mut Option<usize>,
    ) -> crate::Result<RecordBatch> {
        let mut batch = if filter_before_blob_resolution {
            self.filter_wide_batch(batch)?
        } else {
            batch
        };
        if filter_before_blob_resolution {
            batch = take_limited_batch(batch, remaining);
        }
        if filter_before_blob_resolution && batch.num_rows() == 0 {
            return self.project_output(batch);
        }

        if let (Some(lookup), Some(catalog)) =
            (blob_view_lookup.as_mut(), self.blob_view_catalog.clone())
        {
            lookup
                .load_missing(catalog, &batch, &self.blob_view_fields)
                .await?;
        }
        batch = self
            .resolve_blob_view_columns(batch, blob_view_lookup.as_ref())
            .await?;
        let mut batch = if !self.blob_as_descriptor && !descriptor_fields.is_empty() {
            // View payloads were resolved with their upstream table's FileIO.
            let fields = if blob_view_lookup.is_some() {
                descriptor_fields
                    .difference(&self.blob_view_fields)
                    .cloned()
                    .collect()
            } else {
                descriptor_fields.clone()
            };
            resolve_descriptor_columns(batch, &fields, &self.file_io, &self.blob_read_limiter)
                .await?
        } else {
            batch
        };

        if !filter_before_blob_resolution {
            batch = self.filter_wide_batch(batch)?;
            batch = take_limited_batch(batch, remaining);
        }
        self.project_output(batch)
    }

    fn can_filter_before_blob_resolution(
        &self,
        resolve_blob_views: bool,
        descriptor_fields: &HashSet<String>,
    ) -> bool {
        let mut transformed_fields = HashSet::new();
        if resolve_blob_views {
            transformed_fields.extend(self.blob_view_fields.iter().cloned());
        }
        if !self.blob_as_descriptor {
            transformed_fields.extend(descriptor_fields.iter().cloned());
        }
        transformed_fields.is_empty()
            || !predicates_reference_any_field(
                &self.predicates,
                &transformed_fields,
                &self.table_fields,
            )
    }

    fn blob_view_read_fields(&self) -> Vec<DataField> {
        if !self.blob_view_resolve_enabled || self.blob_view_catalog.is_none() {
            return Vec::new();
        }
        self.wide_file_read_type
            .iter()
            .filter(|field| self.blob_view_fields.contains(field.name()))
            .cloned()
            .collect()
    }

    async fn preload_blob_view_lookup(
        &self,
        splits: &[DataSplit],
        filter_before_blob_resolution: bool,
    ) -> crate::Result<Option<BlobViewLookup>> {
        let view_fields = self.blob_view_read_fields();
        if view_fields.is_empty() {
            return Ok(None);
        }
        let Some(catalog) = self.blob_view_catalog.clone() else {
            return Ok(None);
        };

        let prescan = DataEvolutionReader::new(
            self.file_io.clone(),
            self.schema_manager.clone(),
            self.table_schema_id,
            self.table_fields.clone(),
            view_fields.clone(),
            if filter_before_blob_resolution {
                self.predicates.clone()
            } else {
                Vec::new()
            },
            true,
            // View structs are physically inline even during the unresolved
            // prescan. They must come from normal Parquet column providers.
            self.blob_view_fields
                .union(&self.blob_descriptor_fields)
                .cloned()
                .collect(),
            HashSet::new(),
            false,
            None,
        )?
        .with_partition_fields(self.partition_fields.clone())
        .with_blob_read_limiter(self.blob_read_limiter.clone())
        .with_batch_size(self.batch_size)
        .with_parquet_read_budget(
            self.parquet_read_budget
                .as_ref()
                .map(ReadBudget::for_prescan),
        )
        .with_table_options(Arc::clone(&self.table_options))
        .with_mosaic_prefetch(self.mosaic_prefetch);
        let mut stream = prescan.read(splits)?;
        let mut view_structs = HashSet::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            collect_blob_view_structs(&batch, &self.blob_view_fields, &mut view_structs)?;
        }

        // Release the prescan reservation before waiting on the catalog.
        drop(stream);
        BlobViewLookup::load(catalog, view_structs).await.map(Some)
    }

    fn descriptor_fields_to_resolve(&self, resolve_blob_views: bool) -> HashSet<String> {
        let mut fields = if self.defer_external_blobs {
            HashSet::new()
        } else {
            self.blob_descriptor_fields.clone()
        };
        if resolve_blob_views {
            fields.extend(self.blob_view_fields.iter().cloned());
        }
        fields
    }

    async fn resolve_blob_view_columns(
        &self,
        batch: RecordBatch,
        lookup: Option<&BlobViewLookup>,
    ) -> crate::Result<RecordBatch> {
        let Some(lookup) = lookup else {
            return Ok(batch);
        };

        replace_blob_view_columns(
            batch,
            &self.blob_view_fields,
            lookup,
            self.blob_as_descriptor,
            false,
            &self.blob_read_limiter,
        )
        .await
    }

    /// Evaluate only the fields each normal file wins in the merged row.
    ///
    /// The group is newest first. A newer writer claims its fields even when
    /// it has no index, so an obsolete value can never reject a live row.
    async fn evaluate_group_file_indexes(
        &self,
        split: &DataSplit,
        group: &PreparedMergeGroup,
    ) -> crate::Result<FileIndexResult> {
        // Dedicated sources may cover only part of the normal files' range.
        // Like Java, they prevent a shared positional bitmap selection.
        let can_select = group.files.iter().all(is_data_evolution_normal_file);
        let mut claimed = HashSet::new();
        let mut result = FileIndexResult::Remain;
        for file in &group.files {
            if !is_data_evolution_normal_file(file) {
                continue;
            }
            let (data_fields, _) = raw_file_physical_fields(
                &self.schema_manager,
                self.table_schema_id,
                &self.table_fields,
                file,
            )
            .await?;
            let data_fields = data_fields.as_deref().unwrap_or(&self.table_fields);
            let winning_ids = data_fields
                .iter()
                .filter_map(|field| claimed.insert(field.id()).then_some(field.id()))
                .collect::<HashSet<_>>();
            let mapping = self
                .table_fields
                .iter()
                .enumerate()
                .map(|(index, field)| {
                    // Partition values come from the split. A partially written
                    // ROW can have several providers for its parent nullness.
                    (winning_ids.contains(&field.id())
                        && !matches!(field.data_type(), DataType::Row(_))
                        && !self.partition_fields.iter().any(|p| p.id() == field.id()))
                    .then_some(index)
                })
                .collect::<Vec<_>>();
            let predicates = self
                .predicates
                .iter()
                .filter_map(|predicate| predicate.project_field_index_inclusive(&mapping))
                .collect::<Vec<_>>();
            let file_result = evaluate_file_index(
                &self.file_io,
                split.bucket_path(),
                file,
                &self.table_fields,
                data_fields,
                &predicates,
            )
            .await?;
            if !file_result.remain() {
                return Ok(FileIndexResult::Skip);
            }
            if can_select {
                // Each file contributes a necessary condition, so intersect
                // candidates rather than independently filtering its stream.
                result = result.and(file_result);
                if !result.remain() {
                    return Ok(FileIndexResult::Skip);
                }
            }
        }
        Ok(result)
    }

    // Java reads a single file by its physical columns. A configured prefix
    // can contain ".vector." even though the file stores ordinary fields.
    // Keep actual vector files on the metadata-only path for tracking reads.
    async fn single_data_file_with_vector_marker(
        &self,
        files: &[DataFileMeta],
    ) -> crate::Result<bool> {
        let [file] = files else { return Ok(false) };
        if !is_vector_store_file_name(&file.file_name) {
            return Ok(false);
        }
        let Some(columns) = &file.write_cols else {
            // Dedicated vectors always declare their write columns.
            return Ok(true);
        };
        let schema;
        let fields = if file.schema_id == self.table_schema_id {
            self.table_fields.as_slice()
        } else {
            schema = self.schema_manager.schema(file.schema_id).await?;
            schema.fields()
        };
        Ok(columns.iter().any(|name| {
            fields
                .iter()
                .find(|field| field.name() == name)
                .is_none_or(|field| !matches!(field.data_type(), DataType::Vector(_)))
        }))
    }

    async fn plan_sources(
        &self,
        group: &PreparedMergeGroup,
        row_ranges: Option<&[RowRange]>,
    ) -> crate::Result<SourcePlan> {
        let (infos, file_nested) = load_file_infos(
            &self.schema_manager,
            self.table_schema_id,
            &self.table_fields,
            &group.files,
        )
        .await?;
        let mut inline = self.blob_descriptor_fields.clone();
        inline.extend(self.blob_view_fields.iter().cloned());
        build_source_plan_with_row_id_pushdown(
            group,
            &infos,
            &self.wide_file_read_type,
            &inline,
            SourcePlanReadContext {
                partition_fields: &self.partition_fields,
                table_fields: &self.table_fields,
                read_row_id: self.row_id_index.is_some(),
                row_ranges,
                nested_enabled: file_nested
                    || CoreOptions::new(&self.table_options).data_evolution_nested_field_enabled(),
            },
        )
    }

    /// Merge multiple logical sources column-wise for data evolution.
    ///
    /// Normal partial-column files remain one source per file. Rolling `.blob`
    /// files are first grouped into a logical BlobBunch source per field, then
    /// source streams are merged by projected field position.
    fn merge_files_by_columns(
        &self,
        split: &DataSplit,
        source_plan: SourcePlan,
        row_ranges: Option<Vec<RowRange>>,
        requested_row_ranges: Option<Vec<RowRange>>,
        expected_output_rows: usize,
        anchor_deletion_vector: Option<DeletionVectorContext>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let nested_enabled = source_plan.nested_enabled;

        let file_io = self.file_io.clone();
        let schema_manager = self.schema_manager.clone();
        let table_schema_id = self.table_schema_id;
        let split = split.clone();
        // The merge plan reads the WIDE field set so widened predicate columns
        // are materialized for the residual filter. Blob descriptor/view
        // resolution is intentionally deferred to `finish_wide_batch`, where
        // the reader can filter first when predicates do not depend on fields
        // whose values would be transformed by resolution.
        let read_type = self.wide_file_read_type.clone();
        let table_fields = self.table_fields.clone();
        let partition_fields = self.partition_fields.clone();
        let filter_after_merge = self
            .predicates
            .iter()
            .any(|p| !matches!(p, Predicate::AlwaysTrue));
        let blob_as_descriptor = self.blob_as_descriptor;
        let blob_read_limiter = self.blob_read_limiter.clone();
        let batch_size = self.effective_batch_size();
        let parquet_read_budget = self.parquet_read_budget.clone();
        let table_options = Arc::clone(&self.table_options);
        let mosaic_prefetch = self.mosaic_prefetch;
        let read_timing = self.read_timing.clone();
        let anchor_deletion_vector = anchor_deletion_vector.clone();
        // Match the input cap so a LIMIT cannot resolve payloads for rows that
        // are only going to be discarded from the merge output.
        let merge_batch_size = batch_size
            .unwrap_or(MAX_MERGE_BATCH_ROWS)
            .clamp(1, MAX_MERGE_BATCH_ROWS);
        let target_schema = crate::arrow::build_target_arrow_schema(&read_type)?;

        Ok(try_stream! {

            let active_source_indices: Vec<usize> = source_plan
                .sources
                .iter()
                .enumerate()
                .filter_map(|(idx, source)| (!source.read_fields().is_empty()).then_some(idx))
                .collect();

            // A partition-only or BLOB-only projection can skip the Parquet reader.
            if let Some(budget) = &parquet_read_budget {
                if budget.has_split_output_budget() && active_source_indices.iter().all(|&i|
                    matches!(source_plan.sources[i], FieldSource::BlobBunch { .. } | FieldSource::UpdateSequence { .. })
                ) {
                    budget.reserve_split_output(|| 0).await?;
                }
            }

            // Edge case: no file provides any projected column.
            if active_source_indices.is_empty() {
                let mut emitted = 0usize;
                while emitted < expected_output_rows {
                    let rows_to_emit = (expected_output_rows - emitted).min(merge_batch_size);
                    let columns: Vec<Arc<dyn arrow_array::Array>> = target_schema
                        .fields()
                        .iter()
                        .zip(&read_type)
                        .map(|(arrow_field, field)| super::data_file_reader::missing_file_column(
                            field, arrow_field.data_type(), split.partition(),
                            &partition_fields, rows_to_emit,
                        ))
                        .collect::<crate::Result<_>>()?;
                    let batch = if columns.is_empty() {
                        RecordBatch::try_new_with_options(
                            target_schema.clone(),
                            columns,
                            &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows_to_emit)),
                        )
                    } else {
                        RecordBatch::try_new(target_schema.clone(), columns)
                    }
                    .map_err(|e| Error::UnexpectedError {
                        message: format!("Failed to build NULL-filled RecordBatch: {e}"),
                        source: Some(Box::new(e)),
                    })?;
                    emitted += rows_to_emit;
                    yield batch;
                }
                return;
            }

            // Column evolution advances every active source in lockstep. If
            // several sources shared the row-group budget, the first source
            // could occupy every permit while this loop waits for the next
            // source's initial batch. Use the sequential Parquet path for
            // multi-source merges; single-source evolution can still prefetch
            // row groups concurrently.
            let source_parquet_read_budget = if active_source_indices.len() == 1 {
                parquet_read_budget.clone()
            } else {
                parquet_read_budget.as_ref()
                    .filter(|budget| budget.has_resources() || budget.has_split_output_budget())
                    .map(|budget| Arc::new(budget.without_prefetch()))
            };
            let mut source_streams: Vec<Option<ArrowRecordBatchStream>> = source_plan
                .sources
                .iter()
                .map(|source| {
                    if source.read_fields().is_empty() {
                        Ok(None)
                    } else {
                        open_source_stream(
                            &split,
                            source,
                            row_ranges.clone(),
                            requested_row_ranges.clone(),
                            file_io.clone(),
                            schema_manager.clone(),
                            table_schema_id,
                            table_fields.clone(),
                            batch_size,
                            blob_as_descriptor,
                            blob_read_limiter.clone(),
                            filter_after_merge,
                            source_parquet_read_budget.clone(),
                            Arc::clone(&table_options),
                            nested_enabled,
                            mosaic_prefetch,
                            read_timing.clone(),
                            anchor_deletion_vector.as_ref(),
                        )
                        .map(Some)
                    }
                })
                .collect::<crate::Result<_>>()?;
            let mut source_cursors: Vec<Option<(RecordBatch, usize)>> = source_plan
                .sources
                .iter()
                .map(|_| None)
                .collect();
            let mut emitted_rows = 0usize;

            loop {
                for &source_idx in &active_source_indices {
                    let needs_next = match source_cursors[source_idx].as_ref() {
                        None => true,
                        Some((batch, offset)) => *offset >= batch.num_rows(),
                    };
                    if needs_next {
                        source_cursors[source_idx] = None;
                        if let Some(stream) = source_streams[source_idx].as_mut() {
                            while let Some(batch_result) = stream.next().await {
                                let batch = batch_result?;
                                if batch.num_rows() == 0 {
                                    continue;
                                }
                                source_cursors[source_idx] = Some((batch, 0));
                                break;
                            }
                        }
                    }
                }

                let finished_sources = active_source_indices
                    .iter()
                    .filter(|&&idx| source_cursors[idx].is_none())
                    .count();
                if finished_sources > 0 {
                    if finished_sources == active_source_indices.len() {
                        if emitted_rows != expected_output_rows {
                            Err(Error::DataInvalid {
                                message: format!(
                                    "Merged data evolution sources produced {emitted_rows} rows but expected {expected_output_rows}"
                                ),
                                source: None,
                            })?;
                        }
                        break;
                    }

                    Err(Error::DataInvalid {
                        message: "Data evolution sources exhausted at different row counts".to_string(),
                        source: None,
                    })?;
                }

                let remaining = active_source_indices
                    .iter()
                    .map(|&idx| {
                        let (batch, offset) = source_cursors[idx].as_ref().unwrap();
                        batch.num_rows() - offset
                    })
                    .min()
                    .unwrap_or(0);
                if remaining == 0 {
                    Err(Error::UnexpectedError {
                        message: "Data evolution source cursor reached an empty batch".to_string(),
                        source: None,
                    })?;
                }

                let rows_to_emit = remaining.min(merge_batch_size);
                let mut columns: Vec<Arc<dyn arrow_array::Array>> =
                    Vec::with_capacity(source_plan.column_plan.len());

                for (idx, provider) in source_plan.column_plan.iter().enumerate() {
                    let target_field = &target_schema.fields()[idx];
                    if let Some(nested) = &source_plan.nested_plan[idx] {
                        columns.push(super::data_evolution_nested::assemble_nested_row(
                            nested,
                            target_field.data_type(),
                            &source_cursors,
                            rows_to_emit,
                        )?);
                        continue;
                    }
                    let array = provider
                        .and_then(|(source_idx, field_offset)| {
                            source_cursors[source_idx].as_ref().map(|(batch, offset)| {
                                batch.column(field_offset).slice(*offset, rows_to_emit)
                            })
                        });
                    let array = match array {
                        Some(array) => array,
                        None => super::data_file_reader::missing_file_column(
                            &read_type[idx], target_field.data_type(), split.partition(),
                            &partition_fields, rows_to_emit,
                        )?,
                    };
                    let array = if let Some((source_idx, field_offset)) = provider {
                        crate::arrow::nested_evolution::evolve_field(
                            &array,
                            &source_plan.sources[*source_idx].read_fields()[*field_offset],
                            &read_type[idx],
                        )?
                    } else {
                        array
                    };
                    columns.push(array);
                }

                for &source_idx in &active_source_indices {
                    if let Some((_, offset)) = source_cursors[source_idx].as_mut() {
                        *offset += rows_to_emit;
                    }
                }

                emitted_rows += rows_to_emit;
                let blob_data_fields = source_plan.column_plan.iter().enumerate().filter_map(|(idx, provider)| {
                    let (source_idx, field_offset) = provider.as_ref()?;
                    let (batch, _) = source_cursors[*source_idx].as_ref()?;
                    super::row_sidecar::is_blob_data(batch.schema().field(*field_offset))
                        .then(|| target_schema.field(idx).name().clone())
                }).collect();
                let merged_schema = super::row_sidecar::mark_blob_data(&target_schema, &blob_data_fields);
                let merged =
                    RecordBatch::try_new(merged_schema, columns).map_err(|e| {
                        Error::UnexpectedError {
                            message: format!("Failed to build merged RecordBatch: {e}"),
                            source: Some(Box::new(e)),
                        }
                    })?;
                yield merged;
            }
        }
        .boxed())
    }
}

/// Resolve the schema that a raw-convertible file physically stores.
///
/// Partial-column files omit fields listed outside `write_cols`; returning only
/// their physical fields lets `DataFileReader` apply field-id mapping and
/// all-NULL semantics consistently, with or without predicate pushdown.
async fn raw_file_physical_fields(
    schema_manager: &SchemaManager,
    table_schema_id: i64,
    table_fields: &[DataField],
    file: &DataFileMeta,
) -> crate::Result<(Option<Vec<DataField>>, bool)> {
    let (schema_fields, file_schema_nested_enabled) = if file.schema_id == table_schema_id {
        (None, false)
    } else {
        let schema = schema_manager.schema(file.schema_id).await?;
        (
            Some(schema.fields().to_vec()),
            schema.core_options().data_evolution_nested_field_enabled(),
        )
    };

    let Some(write_cols) = file.write_cols.as_ref() else {
        return Ok((schema_fields, file_schema_nested_enabled));
    };
    let fields = schema_fields.as_deref().unwrap_or(table_fields);
    let written_fields = super::data_evolution_fields::project_by_paths(fields, write_cols)?;
    Ok((Some(written_fields), file_schema_nested_enabled))
}

async fn resolve_descriptor_columns(
    batch: RecordBatch,
    blob_descriptor_fields: &HashSet<String>,
    file_io: &FileIO,
    limiter: &BlobReadLimiter,
) -> crate::Result<RecordBatch> {
    resolve_descriptor_columns_with(
        batch,
        blob_descriptor_fields,
        limiter.parallelism(),
        |column| {
            let file_io = file_io.clone();
            let limiter = limiter.clone();
            async move {
                super::blob_resolver::resolve_descriptor_column(&column, &file_io, limiter).await
            }
        },
    )
    .await
}

async fn resolve_descriptor_columns_with<F, Fut>(
    batch: RecordBatch,
    blob_descriptor_fields: &HashSet<String>,
    blob_parallelism: usize,
    resolve: F,
) -> crate::Result<RecordBatch>
where
    F: Fn(LargeBinaryArray) -> Fut,
    Fut: Future<Output = crate::Result<LargeBinaryArray>>,
{
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    let mut descriptor_columns = Vec::new();

    for (idx, field) in schema.fields().iter().enumerate() {
        if blob_descriptor_fields.contains(field.name()) && !super::row_sidecar::is_blob_data(field)
        {
            if let Some(bin_col) = batch
                .column(idx)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
            {
                descriptor_columns.push((idx, bin_col.clone()));
            }
        }
    }

    if descriptor_columns.is_empty() {
        return Ok(batch);
    }

    let resolve = &resolve;
    let resolved_columns: Vec<(usize, LargeBinaryArray)> =
        futures::stream::iter(descriptor_columns)
            .map(move |(idx, column)| {
                let future = resolve(column);
                async move { future.await.map(|resolved| (idx, resolved)) }
            })
            .buffer_unordered(blob_parallelism)
            .try_collect()
            .await?;
    for (idx, resolved) in resolved_columns {
        columns[idx] = Arc::new(resolved);
    }

    RecordBatch::try_new(schema, columns).map_err(|e| Error::UnexpectedError {
        message: format!("Failed to rebuild RecordBatch after resolving blob descriptors: {e}"),
        source: Some(Box::new(e)),
    })
}

fn predicates_reference_any_field(
    predicates: &[Predicate],
    field_names: &HashSet<String>,
    table_fields: &[DataField],
) -> bool {
    predicates
        .iter()
        .any(|predicate| predicate_references_any_field(predicate, field_names, table_fields))
}

fn predicate_references_any_field(
    predicate: &Predicate,
    field_names: &HashSet<String>,
    table_fields: &[DataField],
) -> bool {
    match predicate {
        Predicate::NestedLeaf { root, .. } => field_names.contains(root.name()),
        Predicate::Leaf { column, index, .. } => {
            // Never a BLOB column; resolving its placeholder index would force
            // every BLOB to be resolved before filtering.
            if crate::spec::is_row_tracking_column(column) {
                return false;
            }
            field_names.contains(column)
                || table_fields
                    .get(*index)
                    .is_some_and(|field| field_names.contains(field.name()))
        }
        Predicate::And(children) | Predicate::Or(children) => children
            .iter()
            .any(|child| predicate_references_any_field(child, field_names, table_fields)),
        Predicate::Not(inner) => predicate_references_any_field(inner, field_names, table_fields),
        Predicate::AlwaysTrue | Predicate::AlwaysFalse => false,
    }
}

fn collect_blob_view_structs(
    batch: &RecordBatch,
    blob_view_fields: &HashSet<String>,
    view_structs: &mut HashSet<BlobViewStruct>,
) -> crate::Result<()> {
    for (idx, field) in batch.schema().fields().iter().enumerate() {
        if !blob_view_fields.contains(field.name()) || super::row_sidecar::is_blob_data(field) {
            continue;
        }
        let col = large_binary_column(batch, idx, field.name())?;
        for row in 0..col.len() {
            if col.is_null(row) {
                continue;
            }
            let value = col.value(row);
            if !BlobViewStruct::is_blob_view_struct(value) {
                return Err(Error::DataInvalid {
                    message: format!(
                        "blob-view-field '{}' requires blob field value to be a serialized BlobViewStruct",
                        field.name()
                    ),
                    source: None,
                });
            }
            view_structs.insert(BlobViewStruct::deserialize(value)?);
        }
    }
    Ok(())
}

async fn replace_blob_view_columns(
    batch: RecordBatch,
    blob_view_fields: &HashSet<String>,
    lookup: &BlobViewLookup,
    blob_as_descriptor: bool,
    validity_only: bool,
    limiter: &BlobReadLimiter,
) -> crate::Result<RecordBatch> {
    let schema = batch.schema();
    let mut columns: Vec<Arc<dyn arrow_array::Array>> = Vec::with_capacity(batch.num_columns());
    let mut changed = false;

    for (idx, field) in schema.fields().iter().enumerate() {
        if !blob_view_fields.contains(field.name()) || super::row_sidecar::is_blob_data(field) {
            columns.push(batch.column(idx).clone());
            continue;
        }

        let col = large_binary_column(&batch, idx, field.name())?;
        let mut values = vec![None; col.len()];
        let mut by_table: HashMap<crate::catalog::Identifier, Vec<(usize, Vec<u8>)>> =
            HashMap::new();
        for (row, slot) in values.iter_mut().enumerate() {
            if col.is_null(row) {
                continue;
            }

            let value = col.value(row);
            if !BlobViewStruct::is_blob_view_struct(value) {
                return Err(Error::DataInvalid {
                    message: format!(
                        "blob-view-field '{}' requires blob field value to be a serialized BlobViewStruct",
                        field.name()
                    ),
                    source: None,
                });
            }
            let view_struct = BlobViewStruct::deserialize(value)?;
            match lookup.descriptor(&view_struct)? {
                None => {}
                // Carry a valid reference through null checks. Resolve the
                // value only if this row survives and the field is projected.
                Some(_) if validity_only => *slot = Some(value.to_vec()),
                Some(descriptor) if blob_as_descriptor => *slot = Some(descriptor.serialize()),
                Some(descriptor) => by_table
                    .entry(view_struct.identifier().clone())
                    .or_default()
                    .push((row, descriptor.payload().serialize())),
            }
        }
        for (identifier, entries) in by_table {
            let file_io = lookup
                .file_ios
                .get(&identifier)
                .ok_or_else(|| Error::DataInvalid {
                    message: format!("Missing upstream FileIO for {}", identifier.full_name()),
                    source: None,
                })?;
            let descriptors =
                LargeBinaryArray::from_iter_values(entries.iter().map(|(_, value)| value));
            let payloads = super::blob_resolver::resolve_descriptor_column(
                &descriptors,
                file_io,
                limiter.clone(),
            )
            .await?;
            for ((row, _), value) in entries.into_iter().zip(payloads.iter()) {
                values[row] = value.map(<[u8]>::to_vec);
            }
        }
        columns.push(Arc::new(LargeBinaryArray::from_iter(values)));
        changed = true;
    }

    if !changed {
        return Ok(batch);
    }

    RecordBatch::try_new(schema, columns).map_err(|e| Error::UnexpectedError {
        message: format!("Failed to rebuild RecordBatch after resolving blob views: {e}"),
        source: Some(Box::new(e)),
    })
}

fn large_binary_column<'a>(
    batch: &'a RecordBatch,
    idx: usize,
    field_name: &str,
) -> crate::Result<&'a LargeBinaryArray> {
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| Error::DataInvalid {
            message: format!("blob-view-field '{field_name}' requires a LargeBinaryArray column"),
            source: None,
        })
}

/// The catalog that issued a view owns its upstream table resolution.
/// Only REST needs a read-via context for dependency requests.
#[derive(Clone, Debug)]
pub(crate) enum BlobViewCatalog {
    Rest(Arc<RESTEnv>),
    FileSystem(Arc<crate::catalog::FileSystemCatalog>),
    #[cfg(feature = "jdbc")]
    Jdbc(Arc<crate::JdbcCatalog>),
}

impl BlobViewCatalog {
    pub(super) fn for_table(table: &Table) -> Option<Self> {
        #[cfg(feature = "jdbc")]
        if let Some(catalog) = &table.jdbc_catalog {
            return Some(Self::Jdbc(catalog.clone()));
        }
        if let Some(env) = table.rest_env() {
            Some(Self::Rest(Arc::new(env.clone())))
        } else {
            table.filesystem_catalog.clone().map(Self::FileSystem)
        }
    }

    async fn for_dependency_reads(&self) -> crate::Result<Self> {
        match self {
            Self::Rest(env) => Ok(Self::Rest(Arc::new(env.for_dependency_reads().await?))),
            Self::FileSystem(_) => Ok(self.clone()),
            #[cfg(feature = "jdbc")]
            Self::Jdbc(_) => Ok(self.clone()),
        }
    }

    async fn get_table(&self, identifier: &crate::catalog::Identifier) -> crate::Result<Table> {
        use crate::catalog::Catalog;
        match self {
            Self::Rest(env) => env.get_table(identifier).await,
            Self::FileSystem(catalog) => catalog.get_table(identifier).await,
            #[cfg(feature = "jdbc")]
            Self::Jdbc(catalog) => catalog.get_table(identifier).await,
        }
    }
}

/// Java's VideoFrameDescriptor retains the frame metadata when serialized,
/// but reads the encoded range through its underlying BlobDescriptor.
#[derive(Debug)]
enum ViewDescriptor {
    Blob(BlobDescriptor),
    Frame(VideoFrameDescriptor),
}

impl ViewDescriptor {
    fn serialize(&self) -> Vec<u8> {
        match self {
            Self::Blob(blob) => blob.serialize(),
            Self::Frame(frame) => frame.serialize(),
        }
    }

    fn payload(&self) -> &BlobDescriptor {
        match self {
            Self::Blob(blob) => blob,
            Self::Frame(frame) => frame.payload_descriptor(),
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct BlobViewLookup {
    tables: HashMap<crate::catalog::Identifier, super::SnapshotRead>,
    descriptors: HashMap<BlobViewStruct, Option<ViewDescriptor>>,
    file_ios: HashMap<crate::catalog::Identifier, FileIO>,
    catalog: Option<BlobViewCatalog>,
}

/// Cache upstream descriptors across predicates and output projection.
pub(super) struct BlobViewResolver {
    catalog: BlobViewCatalog,
    lookup: tokio::sync::Mutex<BlobViewLookup>,
    as_descriptor: bool,
    limiter: BlobReadLimiter,
}

impl BlobViewResolver {
    pub(super) fn new(catalog: BlobViewCatalog, as_descriptor: bool, parallelism: usize) -> Self {
        Self {
            catalog,
            lookup: Default::default(),
            as_descriptor,
            limiter: BlobReadLimiter::with_parallelism(parallelism),
        }
    }

    pub(super) async fn resolve_batch(
        &self,
        batch: RecordBatch,
        fields: &HashSet<String>,
        validity_only: bool,
    ) -> crate::Result<RecordBatch> {
        let mut lookup = self.lookup.lock().await;
        lookup
            .load_missing(self.catalog.clone(), &batch, fields)
            .await?;
        replace_blob_view_columns(
            batch,
            fields,
            &lookup,
            self.as_descriptor,
            validity_only,
            &self.limiter,
        )
        .await
    }
}

pub(super) struct ComparisonBlob {
    pub(super) io: FileIO,
    pub(super) payload: BlobDescriptor,
    pub(super) frame_index: Option<i64>,
}

impl BlobViewLookup {
    /// DIFF must compare frame indices before resolving payloads, using the
    /// FileIO of the referenced table even when two URIs look identical.
    pub(super) async fn comparison_value(
        &mut self,
        catalog: &BlobViewCatalog,
        batch: &RecordBatch,
        fields: &HashSet<String>,
        bytes: &[u8],
    ) -> crate::Result<Option<ComparisonBlob>> {
        let view = BlobViewStruct::deserialize(bytes)?;
        if !self.descriptors.contains_key(&view) {
            self.load_missing(catalog.clone(), batch, fields).await?;
        }
        let Some(descriptor) = self.descriptor(&view)? else {
            return Ok(None);
        };
        let file_io = self
            .file_ios
            .get(view.identifier())
            .ok_or_else(|| Error::DataInvalid {
                message: format!(
                    "Missing upstream FileIO for {}",
                    view.identifier().full_name()
                ),
                source: None,
            })?;
        let index = match descriptor {
            ViewDescriptor::Frame(frame) => Some(frame.frame_index()),
            ViewDescriptor::Blob(_) => None,
        };
        Ok(Some(ComparisonBlob {
            io: file_io.clone(),
            payload: descriptor.payload().clone(),
            frame_index: index,
        }))
    }

    async fn load_missing(
        &mut self,
        catalog: BlobViewCatalog,
        batch: &RecordBatch,
        blob_view_fields: &HashSet<String>,
    ) -> crate::Result<()> {
        let mut view_structs = HashSet::new();
        collect_blob_view_structs(batch, blob_view_fields, &mut view_structs)?;
        view_structs.retain(|view| !self.descriptors.contains_key(view));
        self.load_references(catalog, view_structs).await
    }

    async fn load(
        catalog: BlobViewCatalog,
        view_structs: HashSet<BlobViewStruct>,
    ) -> crate::Result<Self> {
        let mut lookup = Self::default();
        lookup.load_references(catalog, view_structs).await?;
        Ok(lookup)
    }

    async fn load_references(
        &mut self,
        catalog: BlobViewCatalog,
        view_structs: HashSet<BlobViewStruct>,
    ) -> crate::Result<()> {
        if view_structs.is_empty() {
            return Ok(());
        }
        let catalog = match &self.catalog {
            Some(catalog) => catalog.clone(),
            None => {
                let catalog = catalog.for_dependency_reads().await?;
                self.catalog = Some(catalog.clone());
                catalog
            }
        };
        let mut by_table: HashMap<crate::catalog::Identifier, Vec<BlobViewStruct>> = HashMap::new();
        for view_struct in view_structs {
            by_table
                .entry(view_struct.identifier().clone())
                .or_default()
                .push(view_struct);
        }

        for (identifier, refs) in by_table {
            // Short-circuiting can discover columns or rows of the same table
            // in different leaves. Keep one upstream snapshot for all of them.
            let table = match self.tables.entry(identifier.clone()) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let table = catalog.get_table(&identifier).await?;
                    self.file_ios
                        .insert(identifier.clone(), table.file_io().clone());
                    let snapshot = table.resolve_read_snapshot().await?;
                    entry.insert(super::SnapshotRead::new(table).with_snapshot(snapshot.as_ref()))
                }
            };
            let field_ids: HashSet<_> = refs.iter().map(BlobViewStruct::field_id).collect();
            // Java groups fields and row ranges by table. One projected scan
            // keeps all referenced fields on the same upstream snapshot.
            let fields: Vec<_> = table
                .schema()
                .fields()
                .iter()
                .filter(|field| field_ids.contains(&field.id()))
                .cloned()
                .collect();
            for id in &field_ids {
                if !fields.iter().any(|field| field.id() == *id) {
                    return Err(Error::DataInvalid {
                        message: format!(
                            "Cannot find blob field id {id} in upstream table {}",
                            identifier.full_name()
                        ),
                        source: None,
                    });
                }
            }
            for field in &fields {
                if !field.data_type().is_blob_type() {
                    return Err(Error::DataInvalid {
                        message: format!(
                            "Field id {} in upstream table {} is not a BLOB field",
                            field.id(),
                            identifier.full_name()
                        ),
                        source: None,
                    });
                }
            }

            let selection = table.selection.clone();
            let table = table.copy_with_options(HashMap::from([(
                "blob-as-descriptor".to_string(),
                "true".to_string(),
            )]));
            let mut read_fields = fields.clone();
            read_fields.push(crate::spec::row_id_data_field());
            let mut read_builder = table.new_read_builder();
            if let Some(head) = selection {
                read_builder.with_snapshot(head).with_full_scan();
            }
            read_builder.with_read_type(read_fields);
            read_builder.with_row_ranges(row_ranges_for_blob_view_refs(&refs));
            let plan = read_builder.new_scan().plan().await?;
            let mut stream = read_builder.new_read()?.to_arrow(plan.splits())?;
            let inline_descriptors = table.schema().core_options().blob_descriptor_fields();

            while let Some(batch) = stream.next().await {
                let batch = batch?;
                let row_id_col = batch
                    .column(fields.len())
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| Error::DataInvalid {
                        message: "Upstream _ROW_ID did not read as Int64Array".to_string(),
                        source: None,
                    })?;
                for (index, field) in fields.iter().enumerate() {
                    let blob_col = large_binary_column(&batch, index, field.name())?;
                    for row in 0..batch.num_rows() {
                        if row_id_col.is_null(row) {
                            continue;
                        }
                        let view_struct = BlobViewStruct::new(
                            identifier.clone(),
                            field.id(),
                            row_id_col.value(row),
                        );
                        let descriptor = if blob_col.is_null(row) {
                            None
                        } else {
                            let value = blob_col.value(row);
                            // A frame may itself have arrived through an upstream view.
                            if VideoFrameDescriptor::is_video_frame_descriptor(value) {
                                Some(ViewDescriptor::Frame(VideoFrameDescriptor::deserialize(
                                    value,
                                )?))
                            } else if BlobDescriptor::is_blob_descriptor(value)
                                || (inline_descriptors.contains(field.name())
                                    && value.first() == Some(&1))
                            {
                                // Legacy inline v1 descriptors predate the BLOBDESC magic.
                                Some(ViewDescriptor::Blob(BlobDescriptor::deserialize(value)?))
                            } else {
                                return Err(Error::DataInvalid {
                                    message: format!("BlobViewStruct {} field_id={} row_id={} resolved to non-BlobDescriptor bytes",
                                                     identifier.full_name(), field.id(), row_id_col.value(row)),
                                    source: None,
                                });
                            }
                        };
                        self.descriptors.insert(view_struct, descriptor);
                    }
                }
            }

            for view_struct in refs {
                if !self.descriptors.contains_key(&view_struct) {
                    return Err(Error::DataInvalid {
                        message: format!(
                            "BlobViewStruct not found in upstream table: identifier={}, field_id={}, row_id={}",
                            view_struct.identifier().full_name(),
                            view_struct.field_id(),
                            view_struct.row_id()
                        ),
                        source: None,
                    });
                }
            }
        }

        Ok(())
    }

    fn descriptor(&self, view_struct: &BlobViewStruct) -> crate::Result<Option<&ViewDescriptor>> {
        self.descriptors
            .get(view_struct)
            .map(Option::as_ref)
            .ok_or_else(|| Error::DataInvalid {
                message: format!(
                    "BlobViewStruct not found in lookup cache: identifier={}, field_id={}, row_id={}",
                    view_struct.identifier().full_name(),
                    view_struct.field_id(),
                    view_struct.row_id()
                ),
                source: None,
            })
    }
}

fn row_ranges_for_blob_view_refs(refs: &[BlobViewStruct]) -> Vec<RowRange> {
    let mut row_ids = refs.iter().map(BlobViewStruct::row_id).collect::<Vec<_>>();
    row_ids.sort_unstable();
    row_ids.dedup();

    let mut ranges = Vec::new();
    let mut iter = row_ids.into_iter();
    let Some(mut start) = iter.next() else {
        return ranges;
    };
    let mut end = start;
    for row_id in iter {
        if end.checked_add(1) == Some(row_id) {
            end = row_id;
        } else {
            ranges.push(RowRange::new(start, end));
            start = row_id;
            end = row_id;
        }
    }
    ranges.push(RowRange::new(start, end));
    ranges
}

#[allow(clippy::too_many_arguments)]
fn open_source_stream(
    split: &DataSplit,
    source: &FieldSource,
    row_ranges: Option<Vec<RowRange>>,
    requested_row_ranges: Option<Vec<RowRange>>,
    file_io: FileIO,
    schema_manager: SchemaManager,
    table_schema_id: i64,
    table_fields: Vec<DataField>,
    batch_size: Option<usize>,
    blob_as_descriptor: bool,
    blob_read_limiter: BlobReadLimiter,
    filter_after_merge: bool,
    parquet_read_budget: Option<Arc<ReadBudget>>,
    table_options: Arc<HashMap<String, String>>,
    nested_field_enabled: bool,
    mosaic_prefetch: MosaicPrefetchOptions,
    read_timing: Option<Arc<DataFileReadTiming>>,
    anchor_deletion_vector: Option<&DeletionVectorContext>,
) -> crate::Result<ArrowRecordBatchStream> {
    let mut row_ranges = row_ranges;
    if let FieldSource::BlobBunch { bunch, read_fields } = source {
        let selected_ranges = selected_absolute_row_ranges_for_file(
            bunch.expected_first_row_id,
            bunch.expected_row_count,
            row_ranges.as_deref(),
            anchor_deletion_vector.map(|context| context.deletion_vector.as_ref()),
        )?;
        // A compacted file or column-only delta can span rows that do not
        // have a BLOB value. The sequence itself is never NULL.
        let expected_range = bunch.expected_range()?;
        let selected = selected_ranges
            .as_deref()
            .unwrap_or(std::slice::from_ref(&expected_range));
        let uncovered_ranges =
            crate::table::source::exclude_row_ranges(selected, bunch.logical_ranges());
        // Even a single version can contain placeholders. The fallback
        // reader must resolve them when this bunch provides row tracking.
        if !uncovered_ranges.is_empty()
            || !bunch.can_read_sequentially()
            || read_fields
                .iter()
                .any(|field| field.id() == SEQUENCE_NUMBER_FIELD_ID)
        {
            return blob_fallback::read(
                split,
                bunch.clone(),
                read_fields.clone(),
                row_ranges,
                batch_size,
                file_io,
                blob_as_descriptor,
                blob_read_limiter,
                CoreOptions::new(&table_options).blob_read_verify_crc()?,
                anchor_deletion_vector.cloned(),
            );
        }
        row_ranges = selected_ranges;
    }

    let file_reader = DataFileReader::new(
        file_io,
        schema_manager,
        table_schema_id,
        table_fields,
        |fields| Ok(fields.to_vec()),
        source.read_fields().to_vec(),
        Vec::new(),
    )
    .with_batch_size(batch_size)
    .with_blob_as_descriptor(blob_as_descriptor)
    .with_filter_after_merge(filter_after_merge)
    .with_blob_parallelism(blob_read_limiter.parallelism())
    .with_parquet_read_budget(parquet_read_budget)
    .with_table_options(table_options)
    .with_nested_field_enabled(nested_field_enabled)
    .with_mosaic_prefetch(mosaic_prefetch)
    .with_read_timing(read_timing);

    match source {
        FieldSource::UpdateSequence {
            updates,
            range,
            read_fields,
        } => {
            let schema = crate::arrow::build_target_arrow_schema(read_fields)?;
            let mut values = update_sequences(updates.clone(), range.clone(), row_ranges);
            let batch_size = batch_size
                .unwrap_or(MAX_MERGE_BATCH_ROWS)
                .clamp(1, MAX_MERGE_BATCH_ROWS);
            Ok(try_stream! {
                loop {
                    let batch = values.by_ref().take(batch_size).collect::<crate::Result<Vec<_>>>()?;
                    if batch.is_empty() {
                        break;
                    }
                    yield RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(batch))])
                        .map_err(|e| Error::UnexpectedError {
                            message: format!("Failed to build sequence number batch: {e}"),
                            source: Some(Box::new(e)),
                        })?;
                }
            }.boxed())
        }
        FieldSource::VectorVersions {
            files,
            first,
            rows,
            read_fields,
        } => {
            let selected = selected_absolute_row_ranges_for_file(
                *first,
                *rows,
                row_ranges.as_deref(),
                anchor_deletion_vector.map(|context| context.deletion_vector.as_ref()),
            )?;
            vector_versions::read(
                file_reader,
                split,
                files,
                *first,
                *rows,
                selected,
                read_fields,
                batch_size,
            )
        }
        FieldSource::DataFile {
            file, data_fields, ..
        } => {
            let deletion_vector = shifted_deletion_vector_for_file(file, anchor_deletion_vector)?;
            file_reader.read_single_file_stream_with_requested_ranges(
                split,
                file.as_ref().clone(),
                data_fields.clone(),
                deletion_vector,
                row_ranges,
                requested_row_ranges,
            )
        }
        FieldSource::BlobBunch { bunch, .. } => {
            let files = match row_ranges.as_deref() {
                Some(ranges) => bunch.files_overlapping(ranges)?,
                None => bunch.files.clone(),
            };
            read_bunch_files_stream(
                file_reader,
                split,
                files,
                None,
                row_ranges,
                anchor_deletion_vector.cloned(),
            )
        }
        FieldSource::VectorBunch {
            bunch, data_fields, ..
        } => {
            let selected_ranges = selected_absolute_row_ranges_for_file(
                bunch.expected_first_row_id,
                bunch.expected_row_count,
                row_ranges.as_deref(),
                anchor_deletion_vector.map(|context| context.deletion_vector.as_ref()),
            )?;
            let files = match selected_ranges.as_deref() {
                Some([]) => Vec::new(),
                Some(ranges) => {
                    let covered_ranges = bunch
                        .files
                        .iter()
                        .map(dedicated_file_row_range)
                        .collect::<crate::Result<Vec<_>>>()?;
                    let uncovered_ranges =
                        crate::table::source::exclude_row_ranges(ranges, &covered_ranges);
                    if !uncovered_ranges.is_empty() {
                        return read_vector_bunch_with_null_gaps_stream(
                            file_reader,
                            split,
                            bunch.files_overlapping(ranges),
                            data_fields.clone(),
                            ranges.to_vec(),
                            anchor_deletion_vector.cloned(),
                            source.read_fields(),
                            batch_size,
                        );
                    }
                    bunch.files_overlapping(ranges)
                }
                None => bunch.files.clone(),
            };
            read_bunch_files_stream(
                file_reader,
                split,
                files,
                data_fields.clone(),
                selected_ranges,
                anchor_deletion_vector.cloned(),
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn read_vector_bunch_with_null_gaps_stream(
    file_reader: DataFileReader,
    split: &DataSplit,
    files: Vec<DataFileMeta>,
    data_fields: Option<Vec<DataField>>,
    selected_ranges: Vec<RowRange>,
    anchor_deletion_vector: Option<DeletionVectorContext>,
    read_fields: &[DataField],
    batch_size: Option<usize>,
) -> crate::Result<ArrowRecordBatchStream> {
    let files = files
        .into_iter()
        .map(|file| dedicated_file_row_range(&file).map(|range| (file, range)))
        .collect::<crate::Result<Vec<_>>>()?;
    let mut reads: Vec<(Option<usize>, Vec<RowRange>)> = Vec::new();
    let mut file_idx = 0usize;
    for selected in selected_ranges {
        let mut cursor = selected.from();
        loop {
            while files
                .get(file_idx)
                .is_some_and(|(_, range)| range.to() < cursor)
            {
                file_idx += 1;
            }
            let (provider, range_to) = match files
                .get(file_idx)
                .filter(|(_, range)| range.from() <= cursor)
            {
                Some((_, range)) => (Some(file_idx), selected.to().min(range.to())),
                None => (
                    None,
                    files
                        .get(file_idx)
                        .map(|(_, range)| selected.to().min(range.from() - 1))
                        .unwrap_or_else(|| selected.to()),
                ),
            };
            let range = RowRange::new(cursor, range_to);
            match reads.last_mut() {
                Some((last_provider, ranges)) if *last_provider == provider => ranges.push(range),
                _ => reads.push((provider, vec![range])),
            }
            if range_to == selected.to() {
                break;
            }
            cursor = range_to + 1;
        }
    }

    let target_schema = crate::arrow::build_target_arrow_schema(read_fields)?;
    let null_batch_size = batch_size.unwrap_or(1024).max(1);
    let split = split.clone();

    Ok(try_stream! {
        for (provider, ranges) in reads {
            if let Some(file_idx) = provider {
                let file = &files[file_idx].0;
                let deletion_vector =
                    shifted_deletion_vector_for_file(file, anchor_deletion_vector.as_ref())?;
                let mut stream = file_reader.read_single_file_stream(
                    &split,
                    file.clone(),
                    data_fields.clone(),
                    deletion_vector,
                    Some(ranges),
                )?;
                while let Some(batch) = stream.next().await {
                    yield batch?;
                }
            } else {
                let mut gap_rows = ranges.iter().map(RowRange::count).sum::<i64>();
                while gap_rows > 0 {
                    let rows = usize::try_from(gap_rows)
                        .unwrap_or(usize::MAX)
                        .min(null_batch_size);
                    let columns = target_schema
                        .fields()
                        .iter()
                        .map(|field| arrow_array::new_null_array(field.data_type(), rows))
                        .collect::<Vec<_>>();
                    yield RecordBatch::try_new(target_schema.clone(), columns).map_err(|e| {
                        Error::UnexpectedError {
                            message: format!("Failed to build NULL-filled vector batch: {e}"),
                            source: Some(Box::new(e)),
                        }
                    })?;
                    gap_rows -= i64::try_from(rows).unwrap_or(i64::MAX);
                }
            }
        }
    }
    .boxed())
}

fn read_bunch_files_stream(
    file_reader: DataFileReader,
    split: &DataSplit,
    files: Vec<DataFileMeta>,
    data_fields: Option<Vec<DataField>>,
    row_ranges: Option<Vec<RowRange>>,
    anchor_deletion_vector: Option<DeletionVectorContext>,
) -> crate::Result<ArrowRecordBatchStream> {
    let split = split.clone();
    Ok(try_stream! {
        for file in files {
            let deletion_vector =
                shifted_deletion_vector_for_file(&file, anchor_deletion_vector.as_ref())?;
            let file_fields = match &data_fields {
                Some(fields) => Some(fields.clone()),
                None => file_reader.derive_data_fields(&file).await?,
            };
            let mut stream = file_reader.read_single_file_stream(
                &split,
                file,
                file_fields,
                deletion_vector,
                row_ranges.clone(),
            )?;
            while let Some(batch) = stream.next().await {
                yield batch?;
            }
        }
    }
    .boxed())
}

#[derive(Debug, Clone)]
struct DeletionVectorContext {
    first_row_id: i64,
    deletion_vector: Arc<DeletionVector>,
}

async fn read_file_deletion_vector(
    file_io: &FileIO,
    split: &DataSplit,
    file: &DataFileMeta,
) -> crate::Result<Option<Arc<DeletionVector>>> {
    let Some(deletion_file) = split.deletion_file_for_data_file(file) else {
        return Ok(None);
    };
    Ok(Some(Arc::new(
        DeletionVectorFactory::read(file_io, deletion_file).await?,
    )))
}

async fn read_anchor_deletion_vector(
    file_io: &FileIO,
    split: &DataSplit,
    files: &[DataFileMeta],
) -> crate::Result<Option<DeletionVectorContext>> {
    // A file window can exclude the ordinary file carrying a bucket's DV.
    // Only require an anchor if a file in this group actually has a DV.
    if split.data_deletion_files().is_none()
        || (!files.iter().any(is_data_evolution_normal_file)
            && files
                .iter()
                .all(|file| split.deletion_file_for_data_file(file).is_none()))
    {
        return Ok(None);
    }
    let anchor = crate::table::source::data_evolution_anchor_file(files)?;
    let Some(deletion_file) = split.deletion_file_for_data_file(anchor) else {
        return Ok(None);
    };
    let first_row_id = anchor.first_row_id.ok_or_else(|| Error::DataInvalid {
        message: format!(
            "Data-evolution anchor file '{}' is missing first_row_id",
            anchor.file_name
        ),
        source: None,
    })?;
    Ok(Some(DeletionVectorContext {
        first_row_id,
        deletion_vector: Arc::new(DeletionVectorFactory::read(file_io, deletion_file).await?),
    }))
}

fn shifted_deletion_vector_for_file(
    file: &DataFileMeta,
    context: Option<&DeletionVectorContext>,
) -> crate::Result<Option<Arc<DeletionVector>>> {
    let Some(context) = context else {
        return Ok(None);
    };
    let Some(file_first_row_id) = file.first_row_id else {
        return Ok(None);
    };

    if file_first_row_id == context.first_row_id {
        return Ok(Some(context.deletion_vector.clone()));
    }

    // The file's rows as positions of the anchor's deletion vector.
    let start = (file_first_row_id - context.first_row_id).max(0);
    let end = file_first_row_id + file.row_count - 1 - context.first_row_id;
    if end < start {
        return Ok(None);
    }
    let mut bitmap = RoaringBitmap::new();
    for deleted in context.deletion_vector.deleted_in(start as u64, end as u64) {
        let row_id = context.first_row_id + deleted as i64;
        let local = u32::try_from(row_id - file_first_row_id).map_err(|_| Error::DataInvalid {
            message: format!(
                "Deleted row id {row_id} cannot be represented as a local deletion-vector position for file '{}'",
                file.file_name
            ),
            source: None,
        })?;
        bitmap.insert(local);
    }

    if bitmap.is_empty() {
        Ok(None)
    } else {
        Ok(Some(Arc::new(DeletionVector::from_bitmap(bitmap))))
    }
}

fn selected_absolute_row_ranges_for_file(
    first_row_id: i64,
    row_count: i64,
    row_ranges: Option<&[RowRange]>,
    deletion_vector: Option<&DeletionVector>,
) -> crate::Result<Option<Vec<RowRange>>> {
    let has_ranges = row_ranges.is_some();
    let has_deletion_vector = deletion_vector.is_some_and(|dv| !dv.is_empty());
    if !has_ranges && !has_deletion_vector {
        return Ok(None);
    }
    if row_count == 0 {
        return Ok(Some(Vec::new()));
    }

    let mut local_ranges = if let Some(dv) = deletion_vector {
        non_deleted_local_ranges(row_count, dv)
    } else {
        vec![RowRange::new(0, row_count - 1)]
    };

    if let Some(ranges) = row_ranges {
        let selected = crate::table::merge_row_ranges(
            ranges
                .iter()
                .filter_map(|range| {
                    range
                        .intersect_inclusive(first_row_id, first_row_id + row_count - 1)
                        .map(|range| {
                            RowRange::new(range.from() - first_row_id, range.to() - first_row_id)
                        })
                })
                .collect(),
        );
        local_ranges = intersect_local_ranges(&local_ranges, &selected);
    }

    let absolute = local_ranges
        .into_iter()
        .map(|range| RowRange::new(first_row_id + range.from(), first_row_id + range.to()))
        .collect::<Vec<_>>();
    Ok(Some(absolute))
}

/// Select at most the first `limit` surviving physical rows, preserving gaps
/// from row-range selection or deletion vectors before any BLOB payload is read.
fn prefix_row_ranges(
    selected: Option<Vec<RowRange>>,
    first_row_id: i64,
    row_count: i64,
    limit: usize,
) -> Vec<RowRange> {
    let ranges = selected.unwrap_or_else(|| {
        if row_count == 0 {
            Vec::new()
        } else {
            vec![RowRange::new(first_row_id, first_row_id + row_count - 1)]
        }
    });
    let mut left = limit;
    let mut prefix = Vec::new();
    for range in ranges {
        let take = usize::try_from(range.count())
            .unwrap_or(usize::MAX)
            .min(left);
        if take == 0 {
            break;
        }
        prefix.push(RowRange::new(
            range.from(),
            range.from() + i64::try_from(take).unwrap_or(i64::MAX) - 1,
        ));
        left -= take;
        if left == 0 {
            break;
        }
    }
    prefix
}

fn non_deleted_local_ranges(row_count: i64, deletion_vector: &DeletionVector) -> Vec<RowRange> {
    let mut ranges = Vec::new();
    let mut cursor = 0i64;
    for (start, end) in deletion_vector.deleted_ranges() {
        if start >= row_count {
            break;
        }
        if start > cursor {
            ranges.push(RowRange::new(cursor, start - 1));
        }
        cursor = end + 1;
    }
    if cursor < row_count {
        ranges.push(RowRange::new(cursor, row_count - 1));
    }
    ranges
}

fn intersect_local_ranges(left: &[RowRange], right: &[RowRange]) -> Vec<RowRange> {
    let mut result = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < left.len() && j < right.len() {
        let from = left[i].from().max(right[j].from());
        let to = left[i].to().min(right[j].to());
        if from <= to {
            result.push(RowRange::new(from, to));
        }
        if left[i].to() < right[j].to() {
            i += 1;
        } else {
            j += 1;
        }
    }
    result
}

#[derive(Debug, Clone)]
struct PreparedMergeGroup {
    files: Vec<DataFileMeta>,
    logical_row_count: i64,
    first_row_id: i64,
}

impl PreparedMergeGroup {
    fn new(files: Vec<DataFileMeta>) -> crate::Result<Self> {
        let files = normalize_merge_group(files)?;
        // Normal versions all have one range. A column-only group
        // needs the union of the already grouped, overlapping segments.
        let (first_row_id, logical_row_count) = match files.first() {
            None => (0, 0),
            Some(first) if is_data_evolution_normal_file(first) => (
                first
                    .first_row_id
                    .expect("validated by normalize_merge_group"),
                first.row_count,
            ),
            Some(_) => {
                let range = column_update_range(&files)?;
                (range.from(), range.count())
            }
        };
        Ok(Self {
            files,
            logical_row_count,
            first_row_id,
        })
    }
}

#[derive(Debug, Clone)]
struct ResolvedFileInfo {
    field_ids: Vec<i32>,
    data_fields: Option<Vec<DataField>>,
    normalized_write_cols: Option<Vec<String>>,
}

async fn load_file_infos(
    schema_manager: &SchemaManager,
    table_schema_id: i64,
    table_fields: &[DataField],
    files: &[DataFileMeta],
) -> crate::Result<(Vec<ResolvedFileInfo>, bool)> {
    let mut infos = Vec::with_capacity(files.len());
    let mut nested_enabled = false;

    for file in files {
        let (field_ids, data_fields, effective_fields_owned);
        if file.schema_id == table_schema_id {
            field_ids = resolve_field_ids(file, table_fields)?;
            data_fields = None;
            effective_fields_owned = None;
        } else {
            let data_schema = schema_manager.schema(file.schema_id).await?;
            nested_enabled |=
                CoreOptions::new(data_schema.options()).data_evolution_nested_field_enabled();
            let fields = data_schema.fields().to_vec();
            field_ids = resolve_field_ids(file, &fields)?;
            data_fields = Some(fields.clone());
            effective_fields_owned = Some(fields);
        }

        let normalized_write_cols = if is_vector_store_file_name(&file.file_name) {
            let effective_fields: &[DataField] = match effective_fields_owned.as_deref() {
                Some(fields) => fields,
                None => table_fields,
            };
            Some(normalize_vector_write_cols(file, effective_fields)?)
        } else {
            None
        };

        infos.push(ResolvedFileInfo {
            field_ids,
            data_fields,
            normalized_write_cols,
        });
    }

    Ok((infos, nested_enabled))
}

pub(super) fn resolve_field_ids(
    file: &DataFileMeta,
    fields: &[DataField],
) -> crate::Result<Vec<i32>> {
    match &file.write_cols {
        Some(write_cols) => Ok(
            super::data_evolution_fields::project_by_paths(fields, write_cols)?
                .iter()
                .map(DataField::id)
                .collect(),
        ),
        None => Ok(fields.iter().map(|field| field.id()).collect()),
    }
}

/// The `.vector.` marker already supplies both extension separators.
fn vector_format_suffix(file_name: &str) -> &str {
    super::data_file_path_factory::data_file_format_identifier(file_name).unwrap_or_default()
}

/// Normalize a vector file's write columns into a stable key component: the write
/// column names sorted by their field position in the file's effective row type.
/// A `.vector.` file with no `write_cols` is ambiguous and rejected. An unknown
/// column name is rejected. Raw orderings that differ but normalize equal compare equal.
fn normalize_vector_write_cols(
    file: &DataFileMeta,
    fields: &[DataField],
) -> crate::Result<Vec<String>> {
    let write_cols = file.write_cols.as_ref().ok_or_else(|| Error::DataInvalid {
        message: format!("Vector file '{}' must declare write_cols", file.file_name),
        source: None,
    })?;

    let mut indexed: Vec<(usize, String)> = write_cols
        .iter()
        .map(|name| {
            fields
                .iter()
                .position(|field| field.name() == name)
                .map(|pos| (pos, name.clone()))
                .ok_or_else(|| Error::DataInvalid {
                    message: format!(
                        "Failed to resolve vector write column '{}' in file '{}'",
                        name, file.file_name
                    ),
                    source: None,
                })
        })
        .collect::<crate::Result<_>>()?;

    indexed.sort_by_key(|(pos, _)| *pos);
    Ok(indexed.into_iter().map(|(_, name)| name).collect())
}

#[derive(Debug, Clone)]
struct SourcePlan {
    sources: Vec<FieldSource>,
    nested_enabled: bool,
    tracking_ranges: Option<Vec<RowRange>>,
    column_plan: Vec<Option<(usize, usize)>>,
    nested_plan: Vec<Option<super::data_evolution_nested::NestedFieldPlan>>,
}

/// Logical inputs needed while selecting physical column providers.
/// The split provides partition columns, even when a file also contains them.
struct SourcePlanReadContext<'a> {
    partition_fields: &'a [DataField],
    table_fields: &'a [DataField],
    read_row_id: bool,
    row_ranges: Option<&'a [RowRange]>,
    nested_enabled: bool,
}

#[cfg(test)]
fn build_source_plan(
    prepared_group: &PreparedMergeGroup,
    file_infos: &[ResolvedFileInfo],
    read_type: &[DataField],
    blob_descriptor_fields: &HashSet<String>,
) -> crate::Result<SourcePlan> {
    build_source_plan_with_row_id_pushdown(
        prepared_group,
        file_infos,
        read_type,
        blob_descriptor_fields,
        SourcePlanReadContext {
            partition_fields: &[],
            table_fields: read_type,
            read_row_id: false,
            row_ranges: None,
            nested_enabled: false,
        },
    )
}

fn build_source_plan_with_row_id_pushdown(
    prepared_group: &PreparedMergeGroup,
    file_infos: &[ResolvedFileInfo],
    read_type: &[DataField],
    blob_descriptor_fields: &HashSet<String>,
    context: SourcePlanReadContext<'_>,
) -> crate::Result<SourcePlan> {
    let SourcePlanReadContext {
        partition_fields,
        table_fields,
        read_row_id,
        row_ranges,
        nested_enabled,
    } = context;
    let row_id_pushdown = row_ranges.is_some();
    let mut sources = Vec::new();
    let column_only = !prepared_group
        .files
        .iter()
        .any(is_data_evolution_normal_file);
    let column_sequence = column_only
        && read_type
            .iter()
            .any(|field| field.id() == SEQUENCE_NUMBER_FIELD_ID);
    let selected = row_ranges.filter(|_| column_only);
    // Row IDs are synthesized outside the file reader. Include them in the
    // logical projection so a row-ID query is distinct from a zero-column read.
    let projected = column_only.then(|| {
        read_type
            .iter()
            .map(DataField::id)
            .chain(read_row_id.then_some(crate::spec::ROW_ID_FIELD_ID))
            .collect::<HashSet<_>>()
    });
    let vector_plan = vector_versions::plan(
        prepared_group,
        file_infos,
        column_only,
        projected.as_ref(),
        selected,
    );
    let mut normal_providers: HashMap<i32, usize> = HashMap::new(); // field_id -> source_idx
    let mut vector_field_providers: HashMap<i32, usize> = HashMap::new(); // field_id -> source_idx
    let mut vector_bunch_indices: HashMap<(i64, String, Vec<String>), usize> = HashMap::new();
    let mut blob_source_indices: HashMap<i32, usize> = HashMap::new();
    let mut normal_sources: Vec<(usize, Vec<DataField>)> = Vec::new();

    for (file_idx, file) in prepared_group.files.iter().enumerate() {
        let info = &file_infos[file_idx];
        if is_blob_or_video_file_name(&file.file_name) {
            let field_id = resolve_blob_field_id(file, info)?;
            let source_idx = if let Some(&existing_idx) = blob_source_indices.get(&field_id) {
                existing_idx
            } else {
                let source_idx = sources.len();
                sources.push(FieldSource::BlobBunch {
                    bunch: BlobBunch::new(
                        prepared_group.first_row_id,
                        prepared_group.logical_row_count,
                    ),
                    read_fields: Vec::new(),
                });
                blob_source_indices.insert(field_id, source_idx);
                source_idx
            };

            sources[source_idx]
                .blob_bunch_mut()
                .unwrap()
                .add(file.clone())?;
        } else if is_vector_store_file_name(&file.file_name) {
            if vector_plan.versioned {
                for &field_id in &info.field_ids {
                    let source_idx = *vector_field_providers.entry(field_id).or_insert_with(|| {
                        let index = sources.len();
                        sources.push(FieldSource::VectorVersions {
                            files: Vec::new(),
                            first: prepared_group.first_row_id,
                            rows: prepared_group.logical_row_count,
                            read_fields: Vec::new(),
                        });
                        index
                    });
                    if let FieldSource::VectorVersions { files, .. } = &mut sources[source_idx] {
                        files.push(file.clone());
                    }
                }
                continue;
            }
            // Do not validate or open unused vector bunches. They can have
            // overlaps even when every projected column reads sequentially.
            if projected
                .as_ref()
                .is_some_and(|ids| !info.field_ids.iter().any(|id| ids.contains(id)))
            {
                continue;
            }
            // Segments with the same schema, format and write columns form one bunch.
            let normalized =
                info.normalized_write_cols
                    .clone()
                    .ok_or_else(|| Error::DataInvalid {
                        message: format!(
                            "Vector file '{}' is missing normalized write columns",
                            file.file_name
                        ),
                        source: None,
                    })?;
            let format_suffix = vector_format_suffix(&file.file_name).to_owned();
            let key = (file.schema_id, format_suffix.clone(), normalized.clone());

            let source_idx = if let Some(&existing_idx) = vector_bunch_indices.get(&key) {
                existing_idx
            } else {
                let source_idx = sources.len();
                sources.push(FieldSource::VectorBunch {
                    bunch: VectorBunch::new(
                        prepared_group.first_row_id,
                        prepared_group.logical_row_count,
                        file.schema_id,
                        format_suffix,
                        normalized.clone(),
                    )
                    .with_row_id_pushdown(row_id_pushdown),
                    data_fields: info.data_fields.clone(),
                    read_fields: Vec::new(),
                });
                vector_bunch_indices.insert(key, source_idx);
                source_idx
            };

            sources[source_idx]
                .vector_bunch_mut()
                .unwrap()
                .add(file.clone(), &normalized)?;

            for &field_id in &info.field_ids {
                match vector_field_providers.get(&field_id) {
                    // Same bunch aggregating another segment: fine.
                    Some(&existing_idx) if existing_idx == source_idx => {}
                    // Different bunch key advertising the same field id: ambiguous.
                    Some(_) => {
                        return Err(Error::DataInvalid {
                            message: format!(
                                "Vector field id {field_id} is provided by more than one vector bunch"
                            ),
                            source: None,
                        });
                    }
                    None => {
                        vector_field_providers.insert(field_id, source_idx);
                    }
                }
            }
        } else {
            let source_idx = sources.len();
            if nested_enabled {
                let effective_fields = info.data_fields.as_deref().unwrap_or(table_fields);
                let physical_fields = match file.write_cols.as_deref() {
                    Some(write_cols) => super::data_evolution_fields::project_by_paths(
                        effective_fields,
                        write_cols,
                    )?,
                    None => effective_fields.to_vec(),
                };
                normal_sources.push((source_idx, physical_fields));
            }
            sources.push(FieldSource::DataFile {
                file: Box::new(file.clone()),
                data_fields: info.data_fields.clone(),
                read_fields: Vec::new(),
            });
            // Java rowTypeWithRowTracking adds this metadata provider even
            // when write_cols omits the physical sequence column. The newest
            // normal file supplies the group version, independently of the
            // requested data columns.
            normal_providers
                .entry(SEQUENCE_NUMBER_FIELD_ID)
                .or_insert(source_idx);
            for &field_id in &info.field_ids {
                // first normal file that carries the id wins (preserve existing semantics)
                normal_providers.entry(field_id).or_insert(source_idx);
            }
        }
    }

    // Without a physical provider Java uses the first bunch even for
    // synthesized row IDs, missing fields and zero-column projections.
    // Otherwise keep the projected values' own range unless the sequence
    // must also come from a different bunch.
    let first_vector = if column_only
        && !vector_plan.versioned
        && blob_source_indices.is_empty()
        && (column_sequence || vector_field_providers.is_empty())
    {
        vector_versions::first_field(&prepared_group.files, file_infos)
    } else {
        None
    };
    let vector_provider = first_vector.and_then(|id| vector_field_providers.get(id));
    let (tracking_files, mut tracking_ranges) = match (first_vector, vector_provider) {
        (Some(&id), None) => {
            let (files, coverage) = vector_versions::tracking_files(
                &prepared_group.files,
                file_infos,
                id,
                row_id_pushdown,
            );
            (Some(files), coverage)
        }
        _ => (None, None),
    };

    // The first BLOB bunch precedes vectors. Resolve the sequence and
    // value together, including explicit NULLs.
    if column_sequence {
        let first_blob = blob_order::first_source(
            &blob_source_indices,
            prepared_group
                .files
                .iter()
                .zip(file_infos)
                .filter(|(file, _)| is_blob_or_video_file_name(&file.file_name))
                .map(|(_, info)| info.field_ids[0]),
        );
        let provider = match (first_blob, vector_provider) {
            (Some(index), _) if prepared_group.files.len() > 1 => index,
            (None, Some(&index)) => index,
            _ => {
                // A single dedicated file provides its own file sequence. For
                // versioned vectors the first provider can change per row range.
                let range = column_update_range(&prepared_group.files)?;
                let updates = if let Some(files) = tracking_files {
                    files
                        .into_iter()
                        .map(|(file, preferred)| {
                            let (first, last) =
                                file.row_id_range().expect("validated column update");
                            (first, preferred, file.max_sequence_number, last)
                        })
                        .collect()
                } else {
                    prepared_group
                        .files
                        .iter()
                        .zip(file_infos)
                        .map(|(file, info)| {
                            let preferred =
                                read_type.iter().any(|f| info.field_ids.contains(&f.id()));
                            let (first, last) =
                                file.row_id_range().expect("validated column update");
                            (first, preferred, file.max_sequence_number, last)
                        })
                        .collect()
                };
                let index = sources.len();
                sources.push(FieldSource::UpdateSequence {
                    updates,
                    range,
                    read_fields: Vec::new(),
                });
                index
            }
        };
        normal_providers.insert(SEQUENCE_NUMBER_FIELD_ID, provider);
    }

    let mut column_plan = Vec::with_capacity(read_type.len());
    let mut nested_plan = Vec::with_capacity(read_type.len());
    for field in read_type {
        // Leave a slot for the split value instead of selecting a file provider.
        if partition_fields
            .iter()
            .any(|partition| partition.id() == field.id())
        {
            column_plan.push(None);
            nested_plan.push(None);
            continue;
        }
        if nested_enabled && matches!(field.data_type(), DataType::Row(_)) {
            let physical_sources = normal_sources
                .iter()
                .map(
                    |(source_index, fields)| super::data_evolution_nested::PhysicalRowSource {
                        source_index: *source_index,
                        fields,
                    },
                )
                .collect::<Vec<_>>();
            if let Some(selection) =
                super::data_evolution_nested::select_nested_row(field, &physical_sources)?
            {
                if selection.whole_source.is_none() {
                    let current_field = table_fields
                        .iter()
                        .find(|candidate| candidate.id() == field.id())
                        .unwrap_or(field);
                    let mut offsets = HashMap::new();
                    for source in &selection.anchors {
                        let physical_fields = normal_sources
                            .iter()
                            .find(|(index, _)| index == source)
                            .map(|(_, fields)| fields.as_slice())
                            .ok_or_else(|| Error::DataInvalid {
                                message: format!(
                                    "Missing physical nested source {source} for '{}'",
                                    field.name()
                                ),
                                source: None,
                            })?;
                        let source_field = super::data_evolution_nested::source_read_field(
                            field,
                            current_field,
                            *source,
                            physical_fields,
                            &selection,
                        )?;
                        offsets.insert(*source, sources[*source].add_read_field(source_field));
                    }
                    nested_plan.push(Some(super::data_evolution_nested::NestedFieldPlan {
                        anchors: selection
                            .anchors
                            .iter()
                            .map(|source| (*source, offsets[source]))
                            .collect(),
                        children: selection
                            .children
                            .iter()
                            .map(|source| source.map(|source| (source, offsets[&source])))
                            .collect(),
                    }));
                    column_plan.push(None);
                    continue;
                }
            }
        }
        let source_field = table_fields
            .iter()
            .find(|source| source.id() == field.id())
            .filter(|_| crate::spec::is_map_selected_keys_field(field))
            .filter(|source| source.data_type().is_blob_file_field())
            .unwrap_or(field);
        let source_idx = if source_field.data_type().is_blob_file_field()
            && !blob_descriptor_fields.contains(field.name())
        {
            blob_source_indices.get(&field.id()).copied()
        } else if matches!(field.data_type(), DataType::Vector(_)) {
            // Prefer the dedicated .vector. bunch; fall back to a normal data file
            // (PR 2 inline-vector compatibility path).
            vector_field_providers
                .get(&field.id())
                .copied()
                .or_else(|| normal_providers.get(&field.id()).copied())
        } else {
            // Non-vector fields never read from a .vector. file.
            normal_providers.get(&field.id()).copied()
        };

        if let Some(source_idx) = source_idx {
            let field_offset = sources[source_idx].add_read_field(source_field.clone());
            column_plan.push(Some((source_idx, field_offset)));
            nested_plan.push(None);
        } else {
            column_plan.push(None);
            nested_plan.push(None);
        }
    }

    let mut prefix = vector_plan.tracking_prefix;
    for source in &mut sources {
        if let FieldSource::BlobBunch {
            bunch, read_fields, ..
        } = source
        {
            // All BLOB ranges affect alignment. Only a reader needs to
            // build sequence groups and check for same-version overlaps.
            if read_fields.is_empty() {
                bunch.finalize_ranges()?;
            } else {
                bunch.finalize()?;
                if !row_id_pushdown {
                    bunch.validate_anchor_bounds()?;
                }
            }
            // Keep sparse and unequal bunches on the existing NULL-fill path.
            prefix = prefix.filter(|range| bunch.logical_ranges() == std::slice::from_ref(range));
        }
    }
    if let Some(range) = prefix {
        tracking_ranges = Some(vec![range]);
    }

    for source in &sources {
        if let FieldSource::VectorBunch {
            bunch, read_fields, ..
        } = source
        {
            if !read_fields.is_empty()
                && !row_id_pushdown
                && bunch.row_count() != prepared_group.logical_row_count
            {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Vector bunch row count {} does not match logical row count {}",
                        bunch.row_count(),
                        prepared_group.logical_row_count
                    ),
                    source: None,
                });
            }
        }
    }

    Ok(SourcePlan {
        sources,
        nested_enabled,
        tracking_ranges,
        column_plan,
        nested_plan,
    })
}

fn resolve_blob_field_id(file: &DataFileMeta, info: &ResolvedFileInfo) -> crate::Result<i32> {
    if info.field_ids.len() != 1 {
        return Err(Error::DataInvalid {
            message: format!(
                "Blob file '{}' should resolve to exactly one write column, got {}",
                file.file_name,
                info.field_ids.len()
            ),
            source: None,
        });
    }

    Ok(info.field_ids[0])
}

// The first active projected vector provider wins in each range. Where
// no projected vector is populated, Java retains the newest active file.
fn update_sequences(
    mut updates: Vec<(i64, bool, i64, i64)>,
    range: RowRange,
    selection: Option<Vec<RowRange>>,
) -> impl Iterator<Item = crate::Result<i64>> {
    updates.sort_unstable();
    let mut updates = updates.into_iter().peekable();
    let mut active = std::collections::BinaryHeap::new();
    let ranges = match selection {
        Some(ranges) => intersect_local_ranges(&ranges, &[range]),
        None => vec![range],
    };
    ranges
        .into_iter()
        .flat_map(|range| range.from()..=range.to())
        .map(move |id| {
            while let Some((_, preferred, sequence, last)) =
                updates.next_if(|(first, ..)| *first <= id)
            {
                active.push((preferred, sequence, last));
            }
            while active.peek().is_some_and(|(_, _, last)| *last < id) {
                active.pop();
            }
            active
                .peek()
                .map(|(_, sequence, _)| *sequence)
                .ok_or_else(|| Error::DataInvalid {
                    message: format!("Missing column update for row ID {id}"),
                    source: None,
                })
        })
}

#[derive(Debug, Clone)]
enum FieldSource {
    UpdateSequence {
        updates: Vec<(i64, bool, i64, i64)>,
        range: RowRange,
        read_fields: Vec<DataField>,
    },
    VectorVersions {
        files: Vec<DataFileMeta>,
        first: i64,
        rows: i64,
        read_fields: Vec<DataField>,
    },
    DataFile {
        file: Box<DataFileMeta>,
        data_fields: Option<Vec<DataField>>,
        read_fields: Vec<DataField>,
    },
    VectorBunch {
        bunch: VectorBunch,
        data_fields: Option<Vec<DataField>>,
        read_fields: Vec<DataField>,
    },
    BlobBunch {
        bunch: BlobBunch,
        read_fields: Vec<DataField>,
    },
}

impl FieldSource {
    fn read_fields(&self) -> &[DataField] {
        match self {
            FieldSource::UpdateSequence { read_fields, .. }
            | FieldSource::VectorVersions { read_fields, .. }
            | FieldSource::DataFile { read_fields, .. }
            | FieldSource::VectorBunch { read_fields, .. }
            | FieldSource::BlobBunch { read_fields, .. } => read_fields,
        }
    }

    fn add_read_field(&mut self, field: DataField) -> usize {
        let read_fields = match self {
            FieldSource::UpdateSequence { read_fields, .. }
            | FieldSource::VectorVersions { read_fields, .. }
            | FieldSource::DataFile { read_fields, .. }
            | FieldSource::VectorBunch { read_fields, .. }
            | FieldSource::BlobBunch { read_fields, .. } => read_fields,
        };
        if let Some(offset) = read_fields
            .iter()
            .position(|existing| existing.id() == field.id())
        {
            return offset;
        }

        read_fields.push(field);
        read_fields.len() - 1
    }

    fn blob_bunch_mut(&mut self) -> Option<&mut BlobBunch> {
        match self {
            FieldSource::BlobBunch { bunch, .. } => Some(bunch),
            FieldSource::UpdateSequence { .. }
            | FieldSource::VectorVersions { .. }
            | FieldSource::DataFile { .. }
            | FieldSource::VectorBunch { .. } => None,
        }
    }

    fn vector_bunch_mut(&mut self) -> Option<&mut VectorBunch> {
        match self {
            FieldSource::VectorBunch { bunch, .. } => Some(bunch),
            FieldSource::UpdateSequence { .. }
            | FieldSource::VectorVersions { .. }
            | FieldSource::DataFile { .. }
            | FieldSource::BlobBunch { .. } => None,
        }
    }
}

/// All physical BLOB files for one field, including overlapping older sequence groups.
#[derive(Debug, Clone)]
struct BlobBunch {
    files: Vec<DataFileMeta>,
    expected_first_row_id: i64,
    expected_row_count: i64,
    logical_ranges: Option<Vec<RowRange>>,
    sequence_group_ranges: Vec<Range<usize>>,
}

impl BlobBunch {
    fn new(expected_first_row_id: i64, expected_row_count: i64) -> Self {
        Self {
            files: Vec::new(),
            expected_first_row_id,
            expected_row_count,
            logical_ranges: None,
            sequence_group_ranges: Vec::new(),
        }
    }

    fn add(&mut self, file: DataFileMeta) -> crate::Result<()> {
        assert!(
            self.logical_ranges.is_none(),
            "Cannot add files to a finalized blob bunch"
        );
        if !is_blob_or_video_file_name(&file.file_name) {
            return Err(Error::DataInvalid {
                message: "Only blob file can be added to a blob bunch.".to_string(),
                source: None,
            });
        }

        dedicated_file_row_range(&file)?;
        if let Some(first_file) = self.files.first() {
            // Sources are grouped by field ID; names can differ across schemas.
            if file.schema_id == first_file.schema_id && file.write_cols != first_file.write_cols {
                return Err(Error::DataInvalid {
                    message: "All files in a blob bunch should have the same write columns."
                        .to_string(),
                    source: None,
                });
            }
        }

        self.files.push(file);
        Ok(())
    }

    fn finalize(&mut self) -> crate::Result<()> {
        self.finalize_ranges()?;
        self.files.sort_by(|left, right| {
            right
                .max_sequence_number
                .cmp(&left.max_sequence_number)
                .then_with(|| {
                    left.first_row_id
                        .expect("validated blob first_row_id")
                        .cmp(&right.first_row_id.expect("validated blob first_row_id"))
                })
        });

        let mut sequence_group_ranges = Vec::new();
        let mut group_start = 0;
        while group_start < self.files.len() {
            let sequence_number = self.files[group_start].max_sequence_number;
            let mut group_end = group_start + 1;
            while group_end < self.files.len()
                && self.files[group_end].max_sequence_number == sequence_number
            {
                let previous = &self.files[group_end - 1];
                let current = &self.files[group_end];
                let previous_range = dedicated_file_row_range(previous)?;
                let current_range = dedicated_file_row_range(current)?;
                if current_range.overlaps_inclusive(previous_range.from(), previous_range.to()) {
                    return Err(Error::DataInvalid {
                        message: format!(
                            "Blob files '{}' and '{}' in the same max sequence group overlap",
                            previous.file_name, current.file_name
                        ),
                        source: None,
                    });
                }
                group_end += 1;
            }
            sequence_group_ranges.push(group_start..group_end);
            group_start = group_end;
        }
        self.sequence_group_ranges = sequence_group_ranges;
        Ok(())
    }

    fn finalize_ranges(&mut self) -> crate::Result<()> {
        assert!(
            self.logical_ranges.is_none(),
            "Blob bunch can only be finalized once"
        );
        let logical_ranges = crate::table::merge_row_ranges(
            self.files
                .iter()
                .map(dedicated_file_row_range)
                .collect::<crate::Result<_>>()?,
        );
        let row_count = logical_ranges.iter().map(RowRange::count).sum::<i64>();
        if row_count > self.expected_row_count {
            return Err(Error::DataInvalid {
                message: format!(
                    "Blob files logical row count {row_count} exceeds the expected {}",
                    self.expected_row_count
                ),
                source: None,
            });
        }

        self.logical_ranges = Some(logical_ranges);
        Ok(())
    }

    fn row_count(&self) -> i64 {
        self.logical_ranges().iter().map(RowRange::count).sum()
    }

    fn logical_ranges(&self) -> &[RowRange] {
        self.logical_ranges
            .as_deref()
            .expect("blob bunch should be finalized before reading logical ranges")
    }

    fn expected_range(&self) -> crate::Result<RowRange> {
        if self.expected_row_count <= 0 {
            return Err(Error::DataInvalid {
                message: format!(
                    "Blob bunch expected row count must be positive, got {}",
                    self.expected_row_count
                ),
                source: None,
            });
        }
        let to = self
            .expected_first_row_id
            .checked_add(self.expected_row_count - 1)
            .ok_or_else(|| Error::DataInvalid {
                message: "Blob bunch expected row range overflows i64".to_string(),
                source: None,
            })?;
        Ok(RowRange::new(self.expected_first_row_id, to))
    }

    fn validate_logical_range(&self) -> crate::Result<()> {
        let ranges = self.logical_ranges();
        let expected = self.expected_range()?;
        if ranges != [expected.clone()] {
            return Err(Error::DataInvalid {
                message: format!(
                    "Blob bunch logical row ranges {ranges:?} ({} rows) do not match expected range {expected:?}",
                    self.row_count()
                ),
                source: None,
            });
        }
        Ok(())
    }

    /// Java BlobFileBunch uses the normal file's logical range. Physical BLOB
    /// ranges may leave gaps, but cannot extend beyond that anchor on a full scan.
    fn validate_anchor_bounds(&self) -> crate::Result<()> {
        let expected = self.expected_range()?;
        for range in self.logical_ranges() {
            if range.from() < expected.from() || range.to() > expected.to() {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Blob file range {range:?} should be within normal file range {expected:?}"
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn sequence_groups(&self) -> impl Iterator<Item = &[DataFileMeta]> {
        self.sequence_group_ranges
            .iter()
            .map(|range| &self.files[range.clone()])
    }

    fn into_sequence_groups(self) -> Vec<Vec<DataFileMeta>> {
        self.logical_ranges
            .expect("blob bunch should be finalized before reading sequence groups");

        let mut files = self.files.into_iter();
        let mut groups = Vec::with_capacity(self.sequence_group_ranges.len());
        for range in self.sequence_group_ranges {
            let group_len = range.len();
            let group = files.by_ref().take(group_len).collect::<Vec<_>>();
            debug_assert_eq!(group.len(), group_len);
            groups.push(group);
        }
        debug_assert!(files.next().is_none());
        groups
    }

    fn can_read_sequentially(&self) -> bool {
        self.sequence_group_ranges.len() == 1
    }

    fn files_overlapping(&self, ranges: &[RowRange]) -> crate::Result<Vec<DataFileMeta>> {
        let mut files = Vec::new();
        for file in &self.files {
            let file_range = dedicated_file_row_range(file)?;
            if row_range_overlaps_any(&file_range, ranges) {
                files.push(file.clone());
            }
        }
        Ok(files)
    }
}

fn row_range_overlaps_any(range: &RowRange, ranges: &[RowRange]) -> bool {
    ranges
        .iter()
        .any(|selected| range.overlaps_inclusive(selected.from(), selected.to()))
}

fn dedicated_file_row_range(file: &DataFileMeta) -> crate::Result<RowRange> {
    file.row_id_range()
        .map(|(from, to)| RowRange::new(from, to))
        .ok_or_else(|| Error::DataInvalid {
            message: format!("Invalid row range for '{}'", file.file_name),
            source: None,
        })
}

/// Aggregates rolled `.vector.<format>` segments belonging to one logical vector
/// source, mirroring upstream `VectorFileBunch` non-pushdown semantics. Unlike
/// `BlobBunch`, the expected row count is taken directly from the prepared group's
/// logical row count (vectors sit before blobs and never anchor a blob's row count).
///
/// `normalize_merge_group` is responsible for ordering segments; `add` assumes sorted
/// input and enforces continuity/dedup.
#[derive(Debug, Clone)]
struct VectorBunch {
    files: Vec<DataFileMeta>,
    schema_id: i64,
    format_suffix: String,
    normalized_write_cols: Vec<String>,
    expected_first_row_id: i64,
    expected_row_count: i64,
    latest_first_row_id: i64,
    expected_next_first_row_id: i64,
    latest_max_sequence_number: i64,
    row_count: i64,
    row_id_pushdown: bool,
}

impl VectorBunch {
    fn new(
        expected_first_row_id: i64,
        expected_row_count: i64,
        schema_id: i64,
        format_suffix: String,
        normalized_write_cols: Vec<String>,
    ) -> Self {
        Self {
            files: Vec::new(),
            schema_id,
            format_suffix,
            normalized_write_cols,
            expected_first_row_id,
            expected_row_count,
            latest_first_row_id: -1,
            expected_next_first_row_id: -1,
            latest_max_sequence_number: -1,
            row_count: 0,
            row_id_pushdown: false,
        }
    }

    fn with_row_id_pushdown(mut self, row_id_pushdown: bool) -> Self {
        self.row_id_pushdown = row_id_pushdown;
        self
    }

    fn files_overlapping(&self, ranges: &[RowRange]) -> Vec<DataFileMeta> {
        self.files
            .iter()
            .filter(|file| any_range_overlaps_file(ranges, file))
            .cloned()
            .collect()
    }

    fn add(&mut self, file: DataFileMeta, normalized_write_cols: &[String]) -> crate::Result<()> {
        if !is_vector_store_file_name(&file.file_name) {
            return Err(Error::DataInvalid {
                message: "Only vector file can be added to a vector bunch.".to_string(),
                source: None,
            });
        }

        let first_row_id = file.first_row_id.ok_or_else(|| Error::DataInvalid {
            message: format!("Vector file '{}' is missing first_row_id", file.file_name),
            source: None,
        })?;

        if first_row_id == self.latest_first_row_id {
            if file.max_sequence_number >= self.latest_max_sequence_number {
                return Err(Error::DataInvalid {
                    message:
                        "Vector file with same first row id should have decreasing sequence number."
                            .to_string(),
                    source: None,
                });
            }
            return Ok(());
        }

        if !self.files.is_empty() {
            if first_row_id < self.expected_next_first_row_id {
                if file.max_sequence_number >= self.latest_max_sequence_number {
                    return Err(Error::DataInvalid {
                        message:
                            "Vector file with overlapping row id should have decreasing sequence number."
                                .to_string(),
                        source: None,
                    });
                } else {
                    return Ok(());
                }
            } else if first_row_id > self.expected_next_first_row_id && !self.row_id_pushdown {
                return Err(Error::DataInvalid {
                    message: format!(
                        "Vector file first row id should be continuous, expect {} but got {}",
                        self.expected_next_first_row_id, first_row_id
                    ),
                    source: None,
                });
            }
        }

        // Defensive key-identity check against the bunch's key (not raw write_cols).
        if file.schema_id != self.schema_id {
            return Err(Error::DataInvalid {
                message: "All files in a vector bunch should have the same schema id.".to_string(),
                source: None,
            });
        }
        if vector_format_suffix(&file.file_name) != self.format_suffix {
            return Err(Error::DataInvalid {
                message: "All files in a vector bunch should have the same format.".to_string(),
                source: None,
            });
        }
        if normalized_write_cols != self.normalized_write_cols.as_slice() {
            return Err(Error::DataInvalid {
                message:
                    "All files in a vector bunch should have the same normalized write columns."
                        .to_string(),
                source: None,
            });
        }

        self.row_count += file.row_count;
        if self.row_count > self.expected_row_count {
            return Err(Error::DataInvalid {
                message: format!(
                    "Vector files row count {} exceed the expected {}",
                    self.row_count, self.expected_row_count
                ),
                source: None,
            });
        }
        self.latest_max_sequence_number = file.max_sequence_number;
        self.latest_first_row_id = first_row_id;
        self.expected_next_first_row_id = first_row_id + file.row_count;
        self.files.push(file);
        Ok(())
    }

    fn row_count(&self) -> i64 {
        self.row_count
    }
}

fn normalize_merge_group(files: Vec<DataFileMeta>) -> crate::Result<Vec<DataFileMeta>> {
    let mut normal = Vec::new();
    let mut vectors = Vec::new();
    let mut blobs = Vec::new();
    for file in files {
        if file.first_row_id.is_none() {
            return Err(Error::DataInvalid {
                message: format!("File '{}' is missing first_row_id", file.file_name),
                source: None,
            });
        }
        if is_blob_or_video_file_name(&file.file_name) {
            blobs.push(file);
        } else if is_vector_store_file_name(&file.file_name) {
            vectors.push(file);
        } else {
            normal.push(file);
        }
    }

    // Only normal versions must share a range. Each dedicated store rolls
    // independently, with newer versions first at a given starting row ID.
    if normal.windows(2).any(|pair| {
        pair[0].first_row_id != pair[1].first_row_id || pair[0].row_count != pair[1].row_count
    }) {
        return Err(Error::DataInvalid {
            message: "All data files in a field merge split should have the same row id range."
                .into(),
            source: None,
        });
    }
    normal.sort_by_key(|file| std::cmp::Reverse(file.max_sequence_number));
    for mut segments in [vectors, blobs] {
        segments.sort_by_key(|file| {
            (
                file.first_row_id,
                std::cmp::Reverse(file.max_sequence_number),
            )
        });
        normal.extend(segments);
    }
    Ok(normal)
}

#[cfg(test)]
mod tests {
    mod incremental;

    use super::*;
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::stats::BinaryTableStats;
    use crate::spec::{
        ArrayType, BinaryRow, BinaryRowBuilder, BlobType, Datum, FloatType, IntType,
        PredicateBuilder, Schema, TableSchema, VectorType,
    };
    use crate::table::{
        CommitMessage, DataSplitBuilder, DeletionFile, Table, TableCommit, TableRead,
    };
    use arrow_array::{
        Array, FixedSizeListArray, Float32Array, Int32Array, Int64Array, LargeBinaryArray,
        ListArray, RecordBatch,
    };
    use bytes::Bytes;
    use futures::TryStreamExt;
    use std::fs;
    use std::path::{Path, PathBuf};
    use tempfile::tempdir;

    #[tokio::test]
    async fn nested_predicates_restore_projection_after_raw_and_column_merge_reads() {
        use crate::arrow::format::create_format_writer;
        use crate::spec::{RowType, VarCharType};
        use arrow_array::{StringArray, StructArray};
        use arrow_buffer::NullBuffer;
        use arrow_schema::DataType as ArrowDataType;

        let score = DataField::new(1, "score".into(), DataType::Int(IntType::new()));
        let label = DataField::new(
            2,
            "label".into(),
            DataType::VarChar(VarCharType::string_type()),
        );
        let profile = DataField::new(
            0,
            "profile".into(),
            DataType::Row(RowType::new(vec![score.clone(), label.clone()])),
        );
        let other = DataField::new(3, "other".into(), DataType::Int(IntType::new()));
        let fields = vec![profile.clone(), other.clone()];
        let schema =
            crate::arrow::build_target_arrow_schema(std::slice::from_ref(&profile)).unwrap();
        let ArrowDataType::Struct(children) = schema.field(0).data_type() else {
            unreachable!()
        };
        let profiles = StructArray::new(
            children.clone(),
            vec![
                Arc::new(Int32Array::from(vec![7, 9, 7])),
                Arc::new(StringArray::from(vec!["match", "other", "hidden"])),
            ],
            Some(NullBuffer::from(vec![true, true, false])),
        );
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(profiles)]).unwrap();
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/de_nested_residual";
        let bucket_path = format!("{table_path}/bucket-0");
        let mut files = Vec::new();
        for (name, batch, columns) in [
            ("profile.parquet", batch, vec!["profile"]),
            (
                "other.parquet",
                RecordBatch::try_new(
                    crate::arrow::build_target_arrow_schema(&[other]).unwrap(),
                    vec![Arc::new(Int32Array::from(vec![10, 20, 30]))],
                )
                .unwrap(),
                vec!["other"],
            ),
        ] {
            let output = file_io
                .new_output(&format!("{bucket_path}/{name}"))
                .unwrap();
            let mut writer =
                create_format_writer(&output, batch.schema(), "zstd", 1, None, None, None)
                    .await
                    .unwrap();
            writer.write(&batch).await.unwrap();
            let mut file = data_file(name, 100, 3, 1, Some(columns));
            file.file_size = writer.close().await.unwrap().file_size as i64;
            files.push(file);
        }
        let builder = PredicateBuilder::new(&fields);
        let score_ref = builder.nested_field("profile", &["score"]).unwrap();
        let predicate = builder.equal(&score_ref, Datum::Int(7)).unwrap();
        for merged in [false, true] {
            let split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(bucket_path.clone())
                .with_total_buckets(1)
                .with_data_files(if merged {
                    files.clone()
                } else {
                    files[..1].to_vec()
                })
                .build()
                .unwrap();
            for children in [
                vec![score.clone()],
                vec![label.clone()],
                vec![label.clone(), score.clone()],
            ] {
                for row_id_at in [None, Some(0), Some(1)] {
                    let mut projected = vec![DataField::new(
                        0,
                        "profile".into(),
                        DataType::Row(RowType::new(children.clone())),
                    )];
                    if let Some(index) = row_id_at {
                        projected.insert(index, crate::spec::row_id_data_field());
                    }
                    let reader = DataEvolutionReader::new(
                        file_io.clone(),
                        SchemaManager::new(file_io.clone(), table_path.into()),
                        0,
                        fields.clone(),
                        projected.clone(),
                        vec![predicate.clone()],
                        false,
                        HashSet::new(),
                        HashSet::new(),
                        false,
                        None,
                    )
                    .unwrap();
                    let batches = reader
                        .read(std::slice::from_ref(&split))
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap();
                    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
                    for batch in batches {
                        assert_eq!(
                            batch.schema(),
                            crate::arrow::build_target_arrow_schema(&projected).unwrap()
                        );
                        let profile_at = usize::from(row_id_at == Some(0));
                        let values = batch
                            .column(profile_at)
                            .as_any()
                            .downcast_ref::<StructArray>()
                            .unwrap();
                        assert_eq!(values.num_columns(), children.len());
                        for (index, child) in children.iter().enumerate() {
                            if child.name() == "score" {
                                assert_eq!(
                                    values
                                        .column(index)
                                        .as_any()
                                        .downcast_ref::<Int32Array>()
                                        .unwrap()
                                        .value(0),
                                    7
                                );
                            } else {
                                assert_eq!(
                                    values
                                        .column(index)
                                        .as_any()
                                        .downcast_ref::<StringArray>()
                                        .unwrap()
                                        .value(0),
                                    "match"
                                );
                            }
                        }
                        if let Some(index) = row_id_at {
                            assert_eq!(
                                batch
                                    .column(index)
                                    .as_any()
                                    .downcast_ref::<Int64Array>()
                                    .unwrap()
                                    .value(0),
                                100
                            );
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn blob_view_payloads_use_each_upstream_file_io_even_for_the_same_uri() {
        let uri = "memory:/referenced-payload";
        let first_io = FileIO::from_path(uri).unwrap().build().unwrap();
        let second_io = FileIO::from_path(uri).unwrap().build().unwrap();
        first_io
            .new_output(uri)
            .unwrap()
            .write(Bytes::from_static(b"first"))
            .await
            .unwrap();
        second_io
            .new_output(uri)
            .unwrap()
            .write(Bytes::from_static(b"other"))
            .await
            .unwrap();
        let first = BlobViewStruct::new(Identifier::new("db", "first"), 1, 0);
        let second = BlobViewStruct::new(Identifier::new("db", "second"), 1, 0);
        let null = BlobViewStruct::new(first.identifier().clone(), 1, 1);
        let descriptor = BlobDescriptor::new(uri.to_string(), 0, 5);
        let mut lookup = BlobViewLookup::default();
        lookup.descriptors.insert(
            first.clone(),
            Some(ViewDescriptor::Blob(descriptor.clone())),
        );
        lookup.descriptors.insert(
            second.clone(),
            Some(ViewDescriptor::Blob(descriptor.clone())),
        );
        lookup.descriptors.insert(null.clone(), None);
        lookup.file_ios.insert(first.identifier().clone(), first_io);
        lookup
            .file_ios
            .insert(second.identifier().clone(), second_io);
        let refs = [
            Some(first.serialize().unwrap()),
            None,
            Some(second.serialize().unwrap()),
            Some(first.serialize().unwrap()),
            Some(null.serialize().unwrap()),
        ];
        let batch = RecordBatch::try_from_iter([(
            "payload",
            Arc::new(LargeBinaryArray::from_iter(refs)) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let fields = HashSet::from(["payload".to_string()]);
        let result = replace_blob_view_columns(
            batch.clone(),
            &fields,
            &lookup,
            false,
            false,
            &BlobReadLimiter::new(),
        )
        .await
        .unwrap();
        let values = large_binary_column(&result, 0, "payload")
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            vec![
                Some(b"first".as_slice()),
                None,
                Some(b"other".as_slice()),
                Some(b"first".as_slice()),
                None
            ]
        );
        // Descriptor output must not open payload files.
        lookup.file_ios.clear();
        let result = replace_blob_view_columns(
            batch.clone(),
            &fields,
            &lookup,
            true,
            false,
            &BlobReadLimiter::new(),
        )
        .await
        .unwrap();
        let expected = descriptor.serialize();
        assert_eq!(
            large_binary_column(&result, 0, "payload")
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![
                Some(expected.as_slice()),
                None,
                Some(expected.as_slice()),
                Some(expected.as_slice()),
                None
            ]
        );
        let error = replace_blob_view_columns(
            batch,
            &fields,
            &lookup,
            false,
            false,
            &BlobReadLimiter::new(),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("Missing upstream FileIO"));
    }

    mod blob_test_utils {
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/blob_test_utils.rs"));
    }

    #[allow(dead_code)]
    mod test_utils {
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/test_utils.rs"));
    }

    use blob_test_utils::{write_blob_file, write_blob_file_with_values, BlobFixtureValue};
    use test_utils::{local_file_path, write_int_parquet_file};

    #[test]
    fn wide_dv_row_ids_are_generated_one_batch_at_a_time() {
        let high = 1_i64 << 32;
        let mut dv = DeletionVector::for_file(high + 3);
        dv.insert(2).unwrap();
        dv.insert(high as u64).unwrap();
        let ranges = selected_absolute_row_ranges_for_file(10, high + 3, None, Some(&dv))
            .unwrap()
            .unwrap();
        let mut ids = selected_row_ids(0, ranges);
        let mut cursor = Some(10);
        let mut batch = |n| row_id_column_for_batch(n, &mut cursor, Some(&mut ids)).unwrap();
        assert_eq!(batch(1).values().as_ref(), &[10]);
        assert_eq!(batch(3).values().as_ref(), &[11, 13, 14]);

        let window = [RowRange::new(high + 9, high + 12)];
        let ranges = selected_absolute_row_ranges_for_file(10, high + 3, Some(&window), Some(&dv))
            .unwrap()
            .unwrap();
        assert_eq!(
            selected_row_ids(0, ranges).collect::<Vec<_>>(),
            [high + 9, high + 11, high + 12]
        );
    }

    #[test]
    fn test_selected_absolute_row_ranges_normalizes_before_intersection() {
        let selected = selected_absolute_row_ranges_for_file(
            0,
            6,
            Some(&[
                RowRange::new(4, 4),
                RowRange::new(2, 3),
                RowRange::new(0, 2),
                RowRange::new(4, 4),
            ]),
            None,
        )
        .unwrap()
        .unwrap();

        assert_eq!(selected, vec![RowRange::new(0, 4)]);
    }

    #[test]
    fn test_prefix_row_ranges_counts_selected_rows_across_gaps() {
        assert_eq!(
            prefix_row_ranges(
                Some(vec![RowRange::new(0, 0), RowRange::new(2, 4)]),
                0,
                5,
                3,
            ),
            vec![RowRange::new(0, 0), RowRange::new(2, 3)]
        );
        assert_eq!(
            prefix_row_ranges(None, 10, 4, 3),
            vec![RowRange::new(10, 12)]
        );
        assert!(prefix_row_ranges(None, 10, 4, 0).is_empty());
    }

    #[test]
    fn test_limit_uses_single_candidate_only_for_payload_predicates() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "payload".to_string(), DataType::Blob(BlobType::new())),
        ];
        let predicate_builder = PredicateBuilder::new(&fields);
        let reader = |predicate, blob_as_descriptor| {
            DataEvolutionReader::new(
                file_io.clone(),
                SchemaManager::new(file_io.clone(), "memory:/blob_batch_size".to_string()),
                1,
                fields.clone(),
                fields.clone(),
                vec![predicate],
                blob_as_descriptor,
                HashSet::new(),
                HashSet::new(),
                false,
                None,
            )
            .unwrap()
            .with_batch_size(Some(8))
            .with_limit(Some(3))
        };

        assert_eq!(
            reader(predicate_builder.is_not_null("payload").unwrap(), false).effective_batch_size(),
            Some(1)
        );
        assert_eq!(
            reader(predicate_builder.equal("id", Datum::Int(1)).unwrap(), false)
                .effective_batch_size(),
            Some(3)
        );
        assert_eq!(
            reader(predicate_builder.is_not_null("payload").unwrap(), true).effective_batch_size(),
            Some(3)
        );
        assert_eq!(
            reader(predicate_builder.is_not_null("payload").unwrap(), false)
                .with_limit(None)
                .effective_batch_size(),
            Some(8)
        );
    }

    #[tokio::test]
    async fn test_descriptor_columns_resolve_concurrently_and_preserve_order() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("blob_a", arrow_schema::DataType::LargeBinary, true),
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("blob_b", arrow_schema::DataType::LargeBinary, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(LargeBinaryArray::from(vec![Some(b"a".as_slice())])),
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(LargeBinaryArray::from(vec![Some(b"b".as_slice())])),
            ],
        )
        .unwrap();
        let fields = HashSet::from(["blob_a".to_string(), "blob_b".to_string()]);
        let in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let max_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        let resolved = resolve_descriptor_columns_with(batch, &fields, 2, |column| {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            async move {
                let current = in_flight.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                max_in_flight.fetch_max(current, std::sync::atomic::Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                in_flight.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                Ok(column)
            }
        })
        .await
        .unwrap();

        assert_eq!(resolved.schema().field(0).name(), "blob_a");
        assert_eq!(resolved.schema().field(1).name(), "id");
        assert_eq!(resolved.schema().field(2).name(), "blob_b");
        assert_eq!(
            resolved
                .column(0)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(0),
            b"a"
        );
        assert_eq!(
            resolved
                .column(2)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(0),
            b"b"
        );
        assert_eq!(max_in_flight.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn test_build_source_plan_aggregates_same_key_vector_segments() {
        // Two contiguous vector segments, same key -> ONE VectorBunch, files in sorted order.
        let files = vec![
            data_file("d1.parquet", 0, 20, 1, Some(vec!["id"])),
            data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
            data_file("v2.vector.parquet", 10, 10, 1, Some(vec!["emb"])),
        ];
        let prepared_group = PreparedMergeGroup {
            files: files.clone(),
            logical_row_count: 20,
            first_row_id: 0,
        };
        let file_infos = vec![
            ResolvedFileInfo {
                field_ids: vec![1],
                data_fields: None,
                normalized_write_cols: None,
            },
            ResolvedFileInfo {
                field_ids: vec![2],
                data_fields: None,
                normalized_write_cols: Some(vec!["emb".to_string()]),
            },
            ResolvedFileInfo {
                field_ids: vec![2],
                data_fields: None,
                normalized_write_cols: Some(vec!["emb".to_string()]),
            },
        ];
        let read_type = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "emb".to_string(), vector_float_type(2)),
        ];
        let plan =
            build_source_plan(&prepared_group, &file_infos, &read_type, &HashSet::new()).unwrap();

        // sources: [DataFile(d1), VectorBunch(v1,v2)]
        assert_eq!(plan.sources.len(), 2);
        assert_eq!(plan.column_plan, vec![Some((0, 0)), Some((1, 0))]);
        match &plan.sources[1] {
            FieldSource::VectorBunch { bunch, .. } => {
                let names: Vec<&str> = bunch.files.iter().map(|f| f.file_name.as_str()).collect();
                assert_eq!(names, vec!["v1.vector.parquet", "v2.vector.parquet"]);
            }
            _ => panic!("expected vector bunch source"),
        }
    }

    #[test]
    fn test_build_source_plan_aggregates_differently_ordered_write_cols() {
        // Two segments with multiple vector cols whose RAW write_cols differ in order but
        // normalize to the same key -> one bunch (#5b). field 2 = "a", field 3 = "b".
        let files = vec![
            data_file("d1.parquet", 0, 20, 1, Some(vec!["id"])),
            data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["a", "b"])),
            data_file("v2.vector.parquet", 10, 10, 1, Some(vec!["b", "a"])),
        ];
        let prepared_group = PreparedMergeGroup {
            files: files.clone(),
            logical_row_count: 20,
            first_row_id: 0,
        };
        // Both segments normalize to ["a","b"] (field-position order).
        let file_infos = vec![
            ResolvedFileInfo {
                field_ids: vec![1],
                data_fields: None,
                normalized_write_cols: None,
            },
            ResolvedFileInfo {
                field_ids: vec![2, 3],
                data_fields: None,
                normalized_write_cols: Some(vec!["a".to_string(), "b".to_string()]),
            },
            ResolvedFileInfo {
                field_ids: vec![2, 3],
                data_fields: None,
                normalized_write_cols: Some(vec!["a".to_string(), "b".to_string()]),
            },
        ];
        let read_type = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "a".to_string(), vector_float_type(2)),
            DataField::new(3, "b".to_string(), vector_float_type(2)),
        ];
        let plan =
            build_source_plan(&prepared_group, &file_infos, &read_type, &HashSet::new()).unwrap();
        // One vector bunch holding both segments; both vector columns map to it.
        assert_eq!(plan.sources.len(), 2);
        match &plan.sources[1] {
            FieldSource::VectorBunch { bunch, .. } => assert_eq!(bunch.files.len(), 2),
            _ => panic!("expected vector bunch source"),
        }
        assert_eq!(plan.column_plan[1].map(|(s, _)| s), Some(1));
        assert_eq!(plan.column_plan[2].map(|(s, _)| s), Some(1));
    }

    #[test]
    fn test_build_source_plan_merges_field_id_across_two_bunch_keys() {
        let files = vec![
            data_file("d1.parquet", 0, 10, 1, Some(vec!["id"])),
            data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
            data_file("v2.vector.parquet", 0, 10, 2, Some(vec!["emb", "other"])),
        ];
        let prepared_group = PreparedMergeGroup {
            files: files.clone(),
            logical_row_count: 10,
            first_row_id: 0,
        };
        let file_infos = vec![
            ResolvedFileInfo {
                field_ids: vec![1],
                data_fields: None,
                normalized_write_cols: None,
            },
            ResolvedFileInfo {
                field_ids: vec![2],
                data_fields: None,
                normalized_write_cols: Some(vec!["emb".to_string()]),
            },
            ResolvedFileInfo {
                field_ids: vec![2, 3],
                data_fields: None,
                normalized_write_cols: Some(vec!["emb".to_string(), "other".to_string()]),
            },
        ];
        let read_type = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "emb".to_string(), vector_float_type(2)),
            DataField::new(3, "other".to_string(), vector_float_type(2)),
        ];
        let plan =
            build_source_plan(&prepared_group, &file_infos, &read_type, &HashSet::new()).unwrap();
        assert_eq!(
            plan.column_plan,
            vec![Some((0, 0)), Some((1, 0)), Some((2, 0))]
        );
        assert!(
            matches!(&plan.sources[1], FieldSource::VectorVersions { files, .. } if files.len() == 2)
        );
    }

    #[test]
    fn test_normalize_merge_group_orders_blob_files_after_data_files() {
        let files = vec![
            data_file("file1.parquet", 1, 10, 1, None),
            data_file("file2.blob", 1, 1, 1, Some(vec!["payload"])),
            data_file("file3.blob", 1, 1, 3, Some(vec!["payload"])),
            data_file("file4.blob", 2, 9, 1, Some(vec!["payload"])),
            data_file("file7.parquet", 1, 10, 3, None),
        ];

        let normalized = normalize_merge_group(files).unwrap();
        let file_names: Vec<&str> = normalized
            .iter()
            .map(|file| file.file_name.as_str())
            .collect();
        assert_eq!(
            file_names,
            vec![
                "file7.parquet",
                "file1.parquet",
                "file3.blob",
                "file2.blob",
                "file4.blob",
            ]
        );
    }

    #[test]
    fn test_normalize_merge_group_orders_vector_files_between_data_and_blob() {
        // Discriminating fixture: the vector file has a HIGHER max_sequence_number than
        // the normal file and is listed first. Old two-group code sorted it among the
        // "data files" by Reverse(seq), yielding [v1, d1, ...]; the three-way split must
        // force normal -> vector -> blob regardless of sequence, yielding [d1, v1, b1].
        let files = vec![
            data_file("v1.vector.parquet", 0, 10, 5, Some(vec!["emb"])),
            data_file("b1.blob", 0, 1, 1, Some(vec!["payload"])),
            data_file("d1.parquet", 0, 10, 1, Some(vec!["id"])),
        ];
        let normalized = normalize_merge_group(files).unwrap();
        let names: Vec<&str> = normalized.iter().map(|f| f.file_name.as_str()).collect();
        // normal first, then vector, then blob
        assert_eq!(names, vec!["d1.parquet", "v1.vector.parquet", "b1.blob"]);
    }

    #[test]
    fn test_normalize_merge_group_accepts_rolled_vectors_with_differing_ranges() {
        // Rolled vector segments are slices with differing row ranges; they must NOT be
        // rejected against the normal anchor's full range (inverts the old reject test).
        let files = vec![
            data_file("d1.parquet", 0, 20, 1, Some(vec!["id"])),
            data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
            data_file("v2.vector.parquet", 10, 10, 1, Some(vec!["emb"])),
        ];
        let normalized = normalize_merge_group(files).unwrap();
        let names: Vec<&str> = normalized.iter().map(|f| f.file_name.as_str()).collect();
        assert_eq!(
            names,
            vec!["d1.parquet", "v1.vector.parquet", "v2.vector.parquet"]
        );
    }

    #[test]
    fn test_normalize_merge_group_sorts_multi_segment_vectors() {
        // Vectors out of order: must sort by first_row_id asc, then max_seq desc,
        // and land after normal, before blob.
        let files = vec![
            data_file("b1.blob", 0, 1, 1, Some(vec!["payload"])),
            data_file("v-mid.vector.parquet", 10, 10, 1, Some(vec!["emb"])),
            data_file("d1.parquet", 0, 30, 1, Some(vec!["id"])),
            data_file("v-late-low.vector.parquet", 20, 10, 1, Some(vec!["emb"])),
            data_file("v-late-high.vector.parquet", 20, 10, 5, Some(vec!["emb"])),
            data_file("v-early.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
        ];
        let normalized = normalize_merge_group(files).unwrap();
        let names: Vec<&str> = normalized.iter().map(|f| f.file_name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "d1.parquet",
                "v-early.vector.parquet",
                "v-mid.vector.parquet",
                "v-late-high.vector.parquet", // same first_row_id 20, higher seq first
                "v-late-low.vector.parquet",
                "b1.blob",
            ]
        );
    }

    #[test]
    fn test_normalize_merge_group_requires_first_row_id_on_vector_files() {
        let mut vector_no_rid = data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"]));
        vector_no_rid.first_row_id = None;
        let files = vec![
            data_file("d1.parquet", 0, 10, 1, Some(vec!["id"])),
            vector_no_rid,
        ];
        let err = normalize_merge_group(files);
        assert!(matches!(err, Err(Error::DataInvalid { .. })));
    }

    #[test]
    fn test_blob_bunch_retains_same_range_from_older_sequence() {
        let mut bunch = BlobBunch::new(0, 1000);
        bunch
            .add(data_file(
                "blob-high.blob",
                0,
                100,
                3,
                Some(vec!["payload"]),
            ))
            .unwrap();
        bunch
            .add(data_file("blob-low.blob", 0, 100, 2, Some(vec!["payload"])))
            .unwrap();
        bunch.finalize().unwrap();

        assert_eq!(bunch.row_count(), 100);
        assert_eq!(bunch.files.len(), 2);
        assert_eq!(bunch.files[0].file_name, "blob-high.blob");
        assert_eq!(bunch.files[1].file_name, "blob-low.blob");
    }

    #[test]
    fn test_is_vector_store_file_name() {
        assert!(is_vector_store_file_name("data-1.vector.parquet"));
        assert!(is_vector_store_file_name("data-1.vector.vortex"));
        assert!(!is_vector_store_file_name("PART.VECTOR.PARQUET"));
        assert!(!is_vector_store_file_name("data-1.parquet"));
        assert!(!is_vector_store_file_name("data-1.blob"));
        assert!(!is_vector_store_file_name("etl.vector.1.blob"));
        assert!(!is_vector_store_file_name("etl.vector.1.VIDEO"));
        assert!(!is_vector_store_file_name("x.vectorstuff")); // not the ".vector." segment
    }

    #[test]
    fn test_is_raw_convertible_false_for_single_vector_file() {
        // A lone vector file must NOT be raw-convertible (would bypass merge routing).
        let files = vec![data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"]))];
        assert!(!is_raw_convertible(&files));
    }

    #[test]
    fn test_reader_file_groups_separates_disjoint_merge_groups() {
        let files = vec![
            data_file("base-0.parquet", 0, 10, 1, Some(vec!["id"])),
            data_file("partial-0.parquet", 0, 10, 2, Some(vec!["value"])),
            data_file("base-10.parquet", 10, 10, 1, Some(vec!["id"])),
            data_file("partial-10.parquet", 10, 10, 2, Some(vec!["value"])),
        ];

        assert!(!is_raw_convertible(&files));
        let groups = reader_file_groups(&files);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].len(), 2);
        assert_eq!(groups[1].len(), 2);
        let starts = groups
            .into_iter()
            .map(|files| PreparedMergeGroup::new(files).unwrap().first_row_id)
            .collect::<Vec<_>>();
        assert_eq!(starts, [0, 10]);
    }

    #[test]
    fn test_column_update_sequences_follow_row_ranges_and_projection() {
        let updates = vec![(1, true, 3, 4), (2, true, 7, 3), (1, false, 9, 4)];
        let sequences = |ranges| {
            update_sequences(updates.clone(), RowRange::new(1, 4), ranges)
                .collect::<crate::Result<Vec<_>>>()
                .unwrap()
        };
        assert_eq!(sequences(None), [3, 7, 7, 3]);
        assert_eq!(
            sequences(Some(vec![RowRange::new(0, 1), RowRange::new(3, 99)])),
            [3, 7, 3]
        );
    }

    #[test]
    fn test_prepared_merge_group_uses_union_of_vector_ranges() {
        let group = PreparedMergeGroup::new(vec![
            data_file("v1.vector.parquet", 7, 10, 1, Some(vec!["emb"])),
            data_file("v2.vector.parquet", 15, 9, 2, Some(vec!["emb"])),
        ])
        .unwrap();
        assert_eq!((group.first_row_id, group.logical_row_count), (7, 17));
    }

    #[test]
    fn test_blob_bunch_groups_sequences_in_descending_order() {
        let mut bunch = BlobBunch::new(0, 1000);
        bunch
            .add(data_file(
                "blob-low-late.blob",
                100,
                100,
                2,
                Some(vec!["payload"]),
            ))
            .unwrap();
        bunch
            .add(data_file(
                "blob-high-late.blob",
                100,
                100,
                3,
                Some(vec!["payload"]),
            ))
            .unwrap();
        bunch
            .add(data_file(
                "blob-low-first.blob",
                0,
                100,
                2,
                Some(vec!["payload"]),
            ))
            .unwrap();
        bunch
            .add(data_file(
                "blob-high-first.blob",
                0,
                100,
                3,
                Some(vec!["payload"]),
            ))
            .unwrap();
        bunch.finalize().unwrap();

        assert_eq!(
            blob_sequence_group_names(&bunch),
            vec![
                vec!["blob-high-first.blob", "blob-high-late.blob"],
                vec!["blob-low-first.blob", "blob-low-late.blob"],
            ]
        );
    }

    #[test]
    fn test_blob_bunch_retains_overlapping_ranges_across_sequences() {
        let mut bunch = BlobBunch::new(0, 1000);
        bunch
            .add(data_file("blob1.blob", 0, 100, 1, Some(vec!["payload"])))
            .unwrap();
        bunch
            .add(data_file("blob2.blob", 50, 150, 2, Some(vec!["payload"])))
            .unwrap();
        bunch.finalize().unwrap();

        assert_eq!(bunch.files.len(), 2);
        assert_eq!(bunch.row_count(), 200);
        assert_eq!(bunch.logical_ranges(), vec![RowRange::new(0, 199)]);
    }

    #[test]
    fn test_blob_bunch_rejects_overlapping_ranges_within_sequence() {
        let mut bunch = BlobBunch::new(0, 1000);
        bunch
            .add(data_file("blob1.blob", 0, 100, 2, Some(vec!["payload"])))
            .unwrap();
        bunch
            .add(data_file("blob2.blob", 50, 150, 2, Some(vec!["payload"])))
            .unwrap();
        let err = bunch.finalize().unwrap_err();

        assert!(
            matches!(err, Error::DataInvalid { message, .. } if message.contains("same max sequence group"))
        );
    }

    #[test]
    fn test_blob_bunch_rejects_non_contiguous_logical_range() {
        let mut bunch = BlobBunch::new(0, 250);
        bunch
            .add(data_file("blob1.blob", 0, 100, 3, Some(vec!["payload"])))
            .unwrap();
        bunch
            .add(data_file("blob2.blob", 150, 100, 2, Some(vec!["payload"])))
            .unwrap();
        bunch.finalize().unwrap();
        let err = bunch.validate_logical_range().unwrap_err();

        assert!(
            matches!(err, Error::DataInvalid { message, .. } if message.contains("logical row ranges"))
        );
    }

    #[test]
    fn test_blob_bunch_rejects_mixed_write_columns() {
        let mut bunch = BlobBunch::new(0, 200);
        bunch
            .add(data_file("blob1.blob", 0, 100, 3, Some(vec!["payload"])))
            .unwrap();

        let err = bunch
            .add(data_file("blob2.blob", 100, 100, 2, Some(vec!["payload2"])))
            .unwrap_err();

        assert!(
            matches!(err, Error::DataInvalid { message, .. } if message.contains("same write columns"))
        );
    }

    #[test]
    fn test_blob_bunch_accepts_mixed_schema_ids() {
        let mut bunch = BlobBunch::new(0, 200);
        bunch
            .add(data_file("blob1.blob", 0, 100, 3, Some(vec!["payload"])))
            .unwrap();

        let mut mixed_schema = data_file("blob2.blob", 100, 100, 3, Some(vec!["payload"]));
        mixed_schema.schema_id = 1;
        bunch.add(mixed_schema).unwrap();
        bunch.finalize().unwrap();

        assert_eq!(bunch.files.len(), 2);
        assert_eq!(bunch.files[0].schema_id, 0);
        assert_eq!(bunch.files[1].schema_id, 1);
        assert_eq!(bunch.row_count(), 200);
        assert!(bunch.can_read_sequentially());
        bunch.validate_logical_range().unwrap();
    }

    #[test]
    fn test_blob_bunch_rejects_row_count_exceeding_expected() {
        let mut bunch = BlobBunch::new(0, 100);
        bunch
            .add(data_file("blob1.blob", 0, 60, 3, Some(vec!["payload"])))
            .unwrap();
        bunch
            .add(data_file("blob2.blob", 60, 50, 2, Some(vec!["payload"])))
            .unwrap();
        let err = bunch.finalize().unwrap_err();

        assert!(
            matches!(err, Error::DataInvalid { message, .. } if message.contains("exceeds the expected"))
        );
    }

    #[test]
    fn test_vector_bunch_aggregates_contiguous_segments() {
        let mut bunch = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch
            .add(
                data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        bunch
            .add(
                data_file("v2.vector.parquet", 10, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        bunch
            .add(
                data_file("v3.vector.parquet", 20, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        assert_eq!(bunch.row_count(), 30);
        let names: Vec<&str> = bunch.files.iter().map(|f| f.file_name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "v1.vector.parquet",
                "v2.vector.parquet",
                "v3.vector.parquet"
            ]
        );
    }

    #[test]
    fn test_vector_bunch_rejects_gap() {
        let mut bunch = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch
            .add(
                data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        // first_row_id 15 > expected_next 10 -> gap
        let err = bunch
            .add(
                data_file("v2.vector.parquet", 15, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap_err();
        assert!(
            matches!(err, Error::DataInvalid { message, .. } if message.contains("continuous"))
        );
    }

    #[test]
    fn test_vector_bunch_ignores_same_first_row_id_lower_seq() {
        let mut bunch = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch
            .add(
                data_file("v-high.vector.parquet", 0, 10, 3, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        // same first_row_id, strictly lower seq -> ignored (dedup), no row_count contribution
        bunch
            .add(
                data_file("v-low.vector.parquet", 0, 10, 2, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        assert_eq!(bunch.row_count(), 10);
        assert_eq!(bunch.files.len(), 1);
        assert_eq!(bunch.files[0].file_name, "v-high.vector.parquet");
    }

    #[test]
    fn test_vector_bunch_rejects_same_first_row_id_higher_seq() {
        let mut bunch = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch
            .add(
                data_file("v-low.vector.parquet", 0, 10, 2, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        let err = bunch
            .add(
                data_file("v-high.vector.parquet", 0, 10, 3, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap_err();
        assert!(matches!(err, Error::DataInvalid { .. }));
    }

    #[test]
    fn test_vector_bunch_ignores_overlapping_lower_seq() {
        let mut bunch = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch
            .add(
                data_file("v1.vector.parquet", 0, 10, 3, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        // first_row_id 5 < expected_next 10 -> overlap; lower seq -> ignored
        bunch
            .add(
                data_file("v2.vector.parquet", 5, 10, 2, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        assert_eq!(bunch.row_count(), 10);
        assert_eq!(bunch.files.len(), 1);
    }

    #[test]
    fn test_selected_vector_bunch_rejects_partial_higher_sequence_overlap() {
        let mut bunch = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()])
            .with_row_id_pushdown(true);
        bunch
            .add(
                data_file("v-old.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        let err = bunch
            .add(
                data_file("v-new.vector.parquet", 5, 10, 2, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap_err();

        assert_eq!(bunch.row_count(), 10);
        assert_eq!(bunch.files.len(), 1);
        assert_eq!(bunch.files[0].file_name, "v-old.vector.parquet");
        assert!(
            matches!(err, Error::DataInvalid { message, .. } if message.contains("overlapping"))
        );
    }

    #[test]
    fn test_vector_bunch_rejects_row_count_overflow() {
        let mut bunch = VectorBunch::new(0, 15, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch
            .add(
                data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        let err = bunch
            .add(
                data_file("v2.vector.parquet", 10, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap_err();
        assert!(matches!(err, Error::DataInvalid { message, .. } if message.contains("exceed")));
    }

    #[test]
    fn test_vector_bunch_rejects_key_identity_mismatch() {
        // schema_id mismatch
        let mut bunch = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch
            .add(
                data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        let mut wrong_schema = data_file("v2.vector.parquet", 10, 10, 1, Some(vec!["emb"]));
        wrong_schema.schema_id = 99;
        let err = bunch.add(wrong_schema, &["emb".to_string()]).unwrap_err();
        assert!(matches!(err, Error::DataInvalid { .. }));

        // format_suffix mismatch
        let mut bunch2 = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch2
            .add(
                data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        let err2 = bunch2
            .add(
                data_file("v2.vector.vortex", 10, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap_err();
        assert!(matches!(err2, Error::DataInvalid { .. }));

        // normalized_write_cols mismatch
        let mut bunch3 = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        bunch3
            .add(
                data_file("v1.vector.parquet", 0, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap();
        let err3 = bunch3
            .add(
                data_file("v2.vector.parquet", 10, 10, 1, Some(vec!["other"])),
                &["other".to_string()],
            )
            .unwrap_err();
        assert!(matches!(err3, Error::DataInvalid { .. }));
    }

    #[test]
    fn test_vector_bunch_rejects_non_vector_file() {
        let mut bunch = VectorBunch::new(0, 30, 0, "parquet".to_string(), vec!["emb".to_string()]);
        let err = bunch
            .add(
                data_file("v1.parquet", 0, 10, 1, Some(vec!["emb"])),
                &["emb".to_string()],
            )
            .unwrap_err();
        assert!(matches!(err, Error::DataInvalid { .. }));
    }

    #[test]
    fn test_vector_format_suffix() {
        assert_eq!(vector_format_suffix("data.vector.parquet"), "parquet");
        assert_eq!(vector_format_suffix("emb-1.vector.vortex"), "vortex");
        assert_eq!(vector_format_suffix("X.vector.PARQUET"), "PARQUET");
        assert_eq!(vector_format_suffix("data.vector.json.GZ"), "json");
        assert_eq!(vector_format_suffix("data.vector.JSON.zst"), "JSON");
    }

    #[test]
    fn test_build_source_plan_retains_all_blob_sequence_groups() {
        let files = vec![
            data_file("others.parquet", 0, 1000, 1, None),
            data_file("blob1.blob", 0, 1000, 1, Some(vec!["payload"])),
            data_file("blob2.blob", 0, 500, 2, Some(vec!["payload"])),
            data_file("blob3.blob", 500, 250, 2, Some(vec!["payload"])),
            data_file("blob4.blob", 750, 250, 2, Some(vec!["payload"])),
            data_file("blob5.blob", 0, 100, 3, Some(vec!["payload"])),
            data_file("blob6.blob", 100, 400, 3, Some(vec!["payload"])),
            data_file("blob7.blob", 750, 100, 3, Some(vec!["payload"])),
            data_file("blob8.blob", 850, 150, 3, Some(vec!["payload"])),
            data_file("blob9.blob", 100, 650, 4, Some(vec!["payload"])),
        ];
        let prepared_group = PreparedMergeGroup::new(files).unwrap();
        let file_infos: Vec<ResolvedFileInfo> = prepared_group
            .files
            .iter()
            .map(|file| {
                if is_blob_or_video_file_name(&file.file_name) {
                    resolved_info(vec![2])
                } else {
                    resolved_info(vec![1])
                }
            })
            .collect();

        let read_type = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "payload".to_string(), DataType::Blob(BlobType::new())),
        ];
        let source_plan =
            build_source_plan(&prepared_group, &file_infos, &read_type, &HashSet::new()).unwrap();

        assert_eq!(source_plan.sources.len(), 2);
        assert_eq!(source_plan.column_plan, vec![Some((0, 0)), Some((1, 0))]);

        match &source_plan.sources[1] {
            FieldSource::BlobBunch { bunch, .. } => {
                assert_eq!(
                    blob_sequence_group_names(bunch),
                    vec![
                        vec!["blob9.blob"],
                        vec!["blob5.blob", "blob6.blob", "blob7.blob", "blob8.blob"],
                        vec!["blob2.blob", "blob3.blob", "blob4.blob"],
                        vec!["blob1.blob"],
                    ]
                );
            }
            FieldSource::UpdateSequence { .. }
            | FieldSource::VectorVersions { .. }
            | FieldSource::DataFile { .. }
            | FieldSource::VectorBunch { .. } => {
                panic!("expected blob bunch source")
            }
        }
    }

    #[test]
    fn test_build_source_plan_prefers_latest_normal_file_provider() {
        let files = vec![
            data_file("base-v1.parquet", 0, 4, 1, None),
            data_file("base-v2.parquet", 0, 4, 2, None),
            data_file("payload.blob", 0, 4, 2, Some(vec!["payload"])),
        ];
        let prepared_group = PreparedMergeGroup::new(files).unwrap();
        let file_infos = vec![
            resolved_info(vec![1]),
            resolved_info(vec![1]),
            resolved_info(vec![2]),
        ];
        let read_type = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "payload".to_string(), DataType::Blob(BlobType::new())),
        ];

        let source_plan =
            build_source_plan(&prepared_group, &file_infos, &read_type, &HashSet::new()).unwrap();

        assert_eq!(source_plan.column_plan, vec![Some((0, 0)), Some((2, 0))]);
    }

    #[test]
    fn test_row_id_pushdown_leaves_missing_columns_for_arrow() {
        let files = vec![data_file("data.parquet", 0, 4, 1, None)];
        let prepared_group = PreparedMergeGroup::new(files).unwrap();
        let file_infos = vec![resolved_info(vec![1])];
        let read_type = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                2,
                "payload".to_string(),
                DataType::Blob(BlobType::with_nullable(false)),
            ),
        ];

        let plan = build_source_plan_with_row_id_pushdown(
            &prepared_group,
            &file_infos,
            &read_type,
            &HashSet::new(),
            SourcePlanReadContext {
                partition_fields: &[],
                table_fields: &read_type,
                read_row_id: false,
                row_ranges: Some(&[RowRange::new(0, 0)]),
                nested_enabled: false,
            },
        )
        .unwrap();
        assert_eq!(plan.column_plan, [Some((0, 0)), None]);
    }

    #[test]
    fn test_build_source_plan_accepts_incomplete_read_blob_source() {
        let files = vec![
            data_file("data.parquet", 0, 100, 1, None),
            data_file("payload.blob", 10, 90, 1, Some(vec!["payload"])),
        ];
        let prepared_group = PreparedMergeGroup::new(files).unwrap();
        let file_infos = vec![resolved_info(vec![1]), resolved_info(vec![2])];
        let read_type = vec![DataField::new(
            1,
            "id".to_string(),
            DataType::Int(IntType::new()),
        )];

        let source_plan =
            build_source_plan(&prepared_group, &file_infos, &read_type, &HashSet::new()).unwrap();

        assert_eq!(source_plan.sources.len(), 2);
        assert_eq!(source_plan.column_plan, vec![Some((0, 0))]);

        let read_type_with_blob = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "payload".to_string(), DataType::Blob(BlobType::new())),
        ];
        let plan = build_source_plan(
            &prepared_group,
            &file_infos,
            &read_type_with_blob,
            &HashSet::new(),
        )
        .unwrap();
        assert_eq!(plan.column_plan, vec![Some((0, 0)), Some((1, 0))]);
    }

    #[test]
    fn test_blob_anchor_bounds_allow_gaps_but_reject_shifted_ranges() {
        for extension in ["blob", "video"] {
            let mut bunch = BlobBunch::new(10, 10);
            for (index, first) in [11, 16].into_iter().enumerate() {
                bunch
                    .add(data_file(
                        &format!("gap-{index}.{extension}"),
                        first,
                        2,
                        1,
                        Some(vec!["payload"]),
                    ))
                    .unwrap();
            }
            bunch.finalize().unwrap();
            bunch.validate_anchor_bounds().unwrap();
            // Compaction of a physical range still requires complete coverage.
            assert!(bunch.validate_logical_range().is_err());
            for first in [9, 19] {
                let files = vec![
                    data_file("normal.parquet", 10, 10, 1, Some(vec!["id"])),
                    data_file(
                        &format!("outside.{extension}"),
                        first,
                        2,
                        1,
                        Some(vec!["payload"]),
                    ),
                ];
                let group = PreparedMergeGroup::new(files).unwrap();
                let fields = vec![
                    DataField::new(1, "id".into(), DataType::Int(IntType::new())),
                    DataField::new(2, "payload".into(), DataType::Blob(BlobType::new())),
                ];
                let error = build_source_plan(
                    &group,
                    &[resolved_info(vec![1]), resolved_info(vec![2])],
                    &fields,
                    &HashSet::new(),
                )
                .unwrap_err();
                assert!(error.to_string().contains("within normal file range"));
            }
        }
    }

    #[test]
    fn test_build_source_plan_rejects_oversized_unread_blob_source() {
        let files = vec![
            data_file("data.parquet", 0, 100, 1, None),
            data_file("payload.blob", 0, 101, 1, Some(vec!["payload"])),
        ];
        let prepared_group = PreparedMergeGroup::new(files).unwrap();
        let file_infos = vec![resolved_info(vec![1]), resolved_info(vec![2])];
        let read_type = vec![DataField::new(
            1,
            "id".to_string(),
            DataType::Int(IntType::new()),
        )];

        let err = build_source_plan(&prepared_group, &file_infos, &read_type, &HashSet::new())
            .unwrap_err();

        assert!(
            matches!(err, Error::DataInvalid { message, .. } if message.contains("exceeds the expected"))
        );
    }

    #[test]
    fn selected_map_blob_uses_the_blob_provider_and_original_map_type() {
        let map = DataField::new(
            2,
            "payload".into(),
            DataType::Map(crate::spec::MapType::new(
                DataType::VarChar(crate::spec::VarCharType::string_type()),
                DataType::Blob(BlobType::new()),
            )),
        );
        let selected = crate::spec::map_selected_keys_field(&map, &["key".into()]).unwrap();
        let files = vec![
            data_file("others.parquet", 0, 3, 1, Some(vec!["id"])),
            data_file("payload.blob", 0, 3, 1, Some(vec!["payload"])),
        ];
        let group = PreparedMergeGroup::new(files).unwrap();
        let plan = build_source_plan_with_row_id_pushdown(
            &group,
            &[resolved_info(vec![1]), resolved_info(vec![2])],
            &[selected],
            &HashSet::new(),
            SourcePlanReadContext {
                partition_fields: &[],
                table_fields: std::slice::from_ref(&map),
                read_row_id: false,
                row_ranges: None,
                nested_enabled: false,
            },
        )
        .unwrap();
        assert_eq!(plan.column_plan, vec![Some((1, 0))]);
        assert!(matches!(plan.sources[1], FieldSource::BlobBunch { .. }));
        assert_eq!(plan.sources[1].read_fields(), &[map]);
    }

    #[test]
    fn test_build_source_plan_groups_multiple_blob_columns() {
        let files = vec![
            data_file("others.parquet", 0, 1000, 1, None),
            data_file("blob5.blob", 0, 100, 3, Some(vec!["payload"])),
            data_file("blob9.blob", 100, 650, 4, Some(vec!["payload"])),
            data_file("blob7.blob", 750, 100, 3, Some(vec!["payload"])),
            data_file("blob8.blob", 850, 150, 3, Some(vec!["payload"])),
            data_file("blob15.blob", 0, 100, 3, Some(vec!["payload2"])),
            data_file("blob19.blob", 100, 650, 4, Some(vec!["payload2"])),
            data_file("blob17.blob", 750, 100, 3, Some(vec!["payload2"])),
            data_file("blob18.blob", 850, 150, 3, Some(vec!["payload2"])),
        ];
        let prepared_group = PreparedMergeGroup::new(files).unwrap();
        let file_infos: Vec<ResolvedFileInfo> = prepared_group
            .files
            .iter()
            .map(
                |file| match file.write_cols.as_ref().and_then(|cols| cols.first()) {
                    Some(name) if name == "payload" => resolved_info(vec![2]),
                    Some(name) if name == "payload2" => resolved_info(vec![3]),
                    _ => resolved_info(vec![1]),
                },
            )
            .collect();

        let read_type = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "payload".to_string(), DataType::Blob(BlobType::new())),
            DataField::new(3, "payload2".to_string(), DataType::Blob(BlobType::new())),
        ];
        let source_plan =
            build_source_plan(&prepared_group, &file_infos, &read_type, &HashSet::new()).unwrap();

        assert_eq!(source_plan.sources.len(), 3);
        assert_eq!(
            source_plan.column_plan,
            vec![Some((0, 0)), Some((1, 0)), Some((2, 0))]
        );

        match &source_plan.sources[1] {
            FieldSource::BlobBunch { bunch, .. } => {
                assert_eq!(
                    blob_sequence_group_names(bunch),
                    vec![
                        vec!["blob9.blob"],
                        vec!["blob5.blob", "blob7.blob", "blob8.blob"],
                    ]
                );
            }
            FieldSource::UpdateSequence { .. }
            | FieldSource::VectorVersions { .. }
            | FieldSource::DataFile { .. }
            | FieldSource::VectorBunch { .. } => {
                panic!("expected blob bunch source")
            }
        }

        match &source_plan.sources[2] {
            FieldSource::BlobBunch { bunch, .. } => {
                assert_eq!(
                    blob_sequence_group_names(bunch),
                    vec![
                        vec!["blob19.blob"],
                        vec!["blob15.blob", "blob17.blob", "blob18.blob"],
                    ]
                );
            }
            FieldSource::UpdateSequence { .. }
            | FieldSource::VectorVersions { .. }
            | FieldSource::DataFile { .. }
            | FieldSource::VectorBunch { .. } => {
                panic!("expected blob bunch source")
            }
        }
    }

    #[test]
    fn split_output_budget_checks_external_paths() {
        use crate::table::table_read::tests::{file, split};

        let mut data = file("data.parquet", 0, None);
        data.external_path = Some("file:/external/data.orc".into());
        assert!(!DataEvolutionReader::supports_split_output_budget(&split(
            vec![data.clone()],
            false
        )));

        data.external_path = Some("file:/external/data.parquet".into());
        assert!(DataEvolutionReader::supports_split_output_budget(&split(
            vec![data.clone()],
            false
        )));

        let mut blob = file("payload.blob", 0, None);
        blob.external_path = Some("file:/external/payload.orc".into());
        assert!(!DataEvolutionReader::supports_split_output_budget(&split(
            vec![data, blob],
            false
        )));
    }

    #[test]
    fn split_output_budget_requires_one_parquet_input_without_row_sidecars() {
        use crate::table::table_read::tests::{file, split};

        let supports =
            |files| DataEvolutionReader::supports_split_output_budget(&split(files, false));
        let mut data = file("data.parquet", 0, None);
        let blob = file("payload.blob", 0, None);
        data.extra_files.push("data.index".into());
        assert!(supports(vec![data.clone(), blob.clone()]));
        assert!(!supports(vec![
            data.clone(),
            file("second.parquet", 0, None)
        ]));
        assert!(!supports(vec![file("data.orc", 0, None)]));
        assert!(!supports(vec![blob.clone()]));

        data.extra_files.push("data.parquet.row".into());
        assert!(!supports(vec![data, blob]));
    }

    #[tokio::test]
    async fn descriptor_merge_only_reuses_small_parquet_files_for_filtered_reads() {
        use crate::io::metadata_cache::FormatKey;

        let (_dir, table, splits) = blob_budget_fixture(false);
        let table = table.copy_with_options(HashMap::from([(
            "blob-as-descriptor".to_string(),
            "true".to_string(),
        )]));
        let fields = table.schema().fields();
        let cache = table
            .file_io()
            .file_format_metadata_cache()
            .metadata_cache()
            .unwrap();
        for selected in [None, Some(2), Some(1)] {
            // Use a separate file for the unfiltered scan so the filtered scan
            // starts with a cold footer and needs no prior scalar-only query.
            let split = &splits[usize::from(selected.is_none())];
            let predicates = selected
                .map(|id| {
                    PredicateBuilder::new(fields)
                        .equal("id", Datum::Int(id))
                        .unwrap()
                })
                .into_iter()
                .collect();
            let batches = TableRead::new(
                &table,
                vec![fields[0].clone(), fields[2].clone()],
                predicates,
            )
            .to_arrow(std::slice::from_ref(split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
            let expected = selected.map_or_else(|| vec![1, 2], |id| vec![id]);
            assert_eq!(collect_int_values(&batches, "id"), expected);
            for (id, value) in expected
                .into_iter()
                .zip(collect_binary_values(&batches, "payload"))
            {
                if id == 1 {
                    BlobDescriptor::deserialize(value.as_deref().unwrap()).unwrap();
                } else {
                    assert!(value.is_none());
                }
            }

            let data = &split.data_files()[0];
            let size = data.file_size as u64;
            let reader = table
                .file_io()
                .new_input(&split.data_file_path(data))
                .unwrap()
                .reader_with_size(size)
                .await
                .unwrap();
            let file = cache.format_file_key(&reader).unwrap();
            let key = FormatKey::ParquetFile { file, size };
            assert_eq!(cache.file_bytes(&key).is_some(), selected.is_some());
        }
    }

    fn blob_budget_fixture(streaming: bool) -> (tempfile::TempDir, Table, [DataSplit; 2]) {
        use crate::spec::VarCharType;
        use arrow_array::StringArray;
        use parquet::arrow::ArrowWriter;

        let dir = tempdir().unwrap();
        let path = dir.path().join("data.parquet");
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2])) as arrow_array::ArrayRef,
            ),
            (
                "caption",
                Arc::new(StringArray::from(vec!["a", "b"])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(fs::File::create(&path).unwrap(), batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let blob = dir.path().join("blob-part-1.blob");
        copy_blob_fixture("blob-part-1.blob", &blob);
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("caption", DataType::VarChar(VarCharType::string_type()))
            .column("payload", DataType::Blob(BlobType::new()))
            .column("region", DataType::VarChar(VarCharType::string_type()))
            .partition_keys(["region"])
            .option("read.batch-size", "2")
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        let table = Table::new(
            FileIOBuilder::new("file").build().unwrap(),
            Identifier::new("default", "t"),
            local_file_path(dir.path()),
            TableSchema::new(0, &schema),
            None,
        );
        fs::copy(&path, dir.path().join("second.parquet")).unwrap();
        fs::copy(&blob, dir.path().join("second.blob")).unwrap();
        let make_split = |data_name: &str, blob_name: &str, first_row_id| {
            DataSplitBuilder::new()
                .with_snapshot(1)
                .with_streaming(streaming)
                .with_partition({
                    let mut row = crate::spec::BinaryRowBuilder::new(1);
                    row.write_string(0, &"x".repeat(600));
                    row.build()
                })
                .with_bucket(0)
                .with_bucket_path(local_file_path(dir.path()))
                .with_total_buckets(1)
                .with_data_files(vec![
                    data_file_meta_with_path(
                        data_name,
                        first_row_id,
                        2,
                        1,
                        path.metadata().unwrap().len() as i64,
                        Some(vec!["id", "caption"]),
                    ),
                    data_file_meta_with_path(
                        blob_name,
                        first_row_id,
                        2,
                        1,
                        blob.metadata().unwrap().len() as i64,
                        Some(vec!["payload"]),
                    ),
                ])
                .build()
                .unwrap()
        };
        let splits = [
            make_split("data.parquet", "blob-part-1.blob", 0),
            make_split("second.parquet", "second.blob", 2),
        ];
        (dir, table, splits)
    }

    #[tokio::test]
    async fn split_output_budget_stays_serial_for_ordered_or_streaming_reads() {
        for (ordered, streaming) in [(true, false), (false, true)] {
            let (_dir, table, splits) = blob_budget_fixture(streaming);
            let budget = Arc::new(ReadBudget::default());
            let read = TableRead::new(&table, table.schema().fields().to_vec(), vec![])
                .with_parquet_read_budget(Arc::clone(&budget))
                .with_split_output_budget()
                .with_parallelism(2)
                .unwrap()
                .with_ordered(ordered);
            let batches = read
                .to_arrow(&splits)
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
            assert!(budget.observed_split_pool().is_none());
        }
    }

    #[tokio::test]
    async fn split_output_budget_survives_lockstep_blob_merge() {
        let (_dir, table, splits) = blob_budget_fixture(false);
        let capacity = ReadBudget::split_output_pool().available_permits();
        let budget = Arc::new(ReadBudget::default());
        for descriptors in ["false", "true"] {
            let table = table.copy_with_options(HashMap::from([(
                "blob-as-descriptor".to_string(),
                descriptors.to_string(),
            )]));
            let predicate = PredicateBuilder::new(table.schema().fields())
                .is_not_null("id")
                .unwrap();
            let read = TableRead::new(&table, table.schema().fields().to_vec(), vec![predicate])
                .with_parquet_read_budget(Arc::clone(&budget))
                .with_split_output_budget()
                .with_parallelism(2)
                .unwrap();
            let mut stream = read.to_arrow(&splits).unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                assert_eq!(stream.try_next().await.unwrap().unwrap().num_rows(), 2);
                // Pause consumption. Each partition expands to 1200 bytes plus offsets.
                let pool = budget.observed_split_pool().unwrap();
                while pool.available_permits() != capacity - 4 {
                    tokio::task::yield_now().await;
                }
                drop(stream);
                while pool.available_permits() != capacity {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("both splits should reserve output and release it on cancellation");
        }
    }

    #[tokio::test]
    async fn test_table_read_merges_parquet_and_java_rolling_blob_files() {
        check_rolling_blob_files(1).await;
        check_rolling_blob_files(2).await;
    }

    async fn check_rolling_blob_files(second_sequence: i64) {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let blob_part1_path = bucket_dir.join("blob-part-1.blob");
        let blob_part2_path = bucket_dir.join("blob-part-2.blob");
        copy_blob_fixture("blob-part-1.blob", &blob_part1_path);
        copy_blob_fixture("blob-part-2.blob", &blob_part2_path);

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "blob_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    4,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "blob-part-1.blob",
                    0,
                    2,
                    1,
                    blob_part1_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
                data_file_meta_with_path(
                    "blob-part-2.blob",
                    2,
                    2,
                    second_sequence,
                    blob_part2_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3, 4]);
        assert_eq!(
            collect_binary_values(&batches, "payload"),
            vec![
                Some(b"hello".to_vec()),
                None,
                Some(b"world".to_vec()),
                Some(Vec::new()),
            ]
        );

        let descriptor_table = table.copy_with_options(HashMap::from([(
            "blob-as-descriptor".to_string(),
            "true".to_string(),
        )]));
        let descriptor_read = TableRead::new(
            &descriptor_table,
            descriptor_table.schema().fields().to_vec(),
            Vec::new(),
        );
        let batches = descriptor_read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3, 4]);
        let descriptors = collect_binary_values(&batches, "payload");
        assert!(descriptors[1].is_none());
        for (index, file) in [
            (0, "blob-part-1.blob"),
            (2, "blob-part-2.blob"),
            (3, "blob-part-2.blob"),
        ] {
            assert!(
                BlobDescriptor::deserialize(descriptors[index].as_deref().unwrap())
                    .unwrap()
                    .uri()
                    .ends_with(file)
            );
        }
    }

    #[tokio::test]
    async fn test_table_read_accepts_selected_rolled_blob_segment_with_row_ranges() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let blob_path = bucket_dir.join("blob-part-2.blob");
        copy_blob_fixture("blob-part-2.blob", &blob_path);

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "selected_blob_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    4,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "blob-part-2.blob",
                    2,
                    2,
                    1,
                    blob_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
            ])
            .with_row_ranges(vec![RowRange::new(2, 2)])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![3]);
        assert_eq!(
            collect_binary_values(&batches, "payload"),
            vec![Some(b"world".to_vec())]
        );

        let descriptor_table = table.copy_with_options(HashMap::from([(
            "blob-as-descriptor".to_string(),
            "true".to_string(),
        )]));
        let descriptor_read = TableRead::new(
            &descriptor_table,
            descriptor_table.schema().fields().to_vec(),
            Vec::new(),
        );
        let descriptor_batches = descriptor_read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let descriptor = collect_binary_values(&descriptor_batches, "payload")[0]
            .clone()
            .unwrap();
        let descriptor = BlobDescriptor::deserialize(&descriptor).unwrap();
        assert!(descriptor.uri().ends_with("blob-part-2.blob"));
        assert_eq!(descriptor.length(), 5);
    }

    #[tokio::test]
    async fn test_table_read_merges_java_array_blob_file() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let blob_path = bucket_dir.join("payloads.blob");
        copy_blob_fixture("blob-array.blob", &blob_path);

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(
                    "payloads",
                    DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
                )
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "blob_array_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    4,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "payloads.blob",
                    0,
                    4,
                    1,
                    blob_path.metadata().unwrap().len() as i64,
                    Some(vec!["payloads"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3, 4]);
        assert_eq!(
            collect_blob_array_values(&batches, "payloads"),
            vec![
                Some(vec![Some(b"hello".to_vec()), None, Some(b"world".to_vec())]),
                None,
                None,
                Some(Vec::new()),
            ]
        );

        let descriptor_table = table.copy_with_options(HashMap::from([(
            "blob-as-descriptor".to_string(),
            "true".to_string(),
        )]));
        let descriptor_read = TableRead::new(
            &descriptor_table,
            descriptor_table.schema().fields().to_vec(),
            Vec::new(),
        );
        let descriptor_batches = descriptor_read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let descriptor_rows = collect_blob_array_values(&descriptor_batches, "payloads");
        let first = descriptor_rows[0].as_ref().unwrap();
        let hello = BlobDescriptor::deserialize(first[0].as_deref().unwrap()).unwrap();
        let world = BlobDescriptor::deserialize(first[2].as_deref().unwrap()).unwrap();
        assert!(hello.uri().ends_with("payloads.blob"));
        assert_eq!((hello.offset(), hello.length()), (13, 5));
        assert_eq!((world.offset(), world.length()), (18, 5));
        assert_eq!(descriptor_rows[1], None);
        assert_eq!(descriptor_rows[2], None);
        assert_eq!(descriptor_rows[3], Some(Vec::new()));
    }

    #[tokio::test]
    async fn test_table_read_falls_back_across_array_blob_sequence_groups() {
        use BlobFixtureValue::{Null, Placeholder, Value};

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let old_0 = build_blob_array_payload(&[Some(&b"old-0"[..]), None]);
        let old_1 = build_blob_array_payload(&[Some(&b"old-1"[..])]);
        let old_2 = build_blob_array_payload(&[Some(&b"old-2"[..])]);
        let empty = build_blob_array_payload(&[]);
        let new_2 = build_blob_array_payload(&[Some(&b"new-2"[..])]);

        let base_path = bucket_dir.join("array-base.blob");
        write_blob_file_with_values(
            &base_path,
            &[Value(&old_0), Value(&old_1), Value(&old_2), Value(&empty)],
        );
        let latest_path = bucket_dir.join("array-latest.blob");
        write_blob_file_with_values(
            &latest_path,
            &[Placeholder, Null, Value(&new_2), Placeholder],
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(
                    "payloads",
                    DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
                )
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "blob_array_fallback_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    4,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "array-base.blob",
                    0,
                    4,
                    1,
                    base_path.metadata().unwrap().len() as i64,
                    Some(vec!["payloads"]),
                ),
                data_file_meta_with_path(
                    "array-latest.blob",
                    0,
                    4,
                    2,
                    latest_path.metadata().unwrap().len() as i64,
                    Some(vec!["payloads"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(
            collect_blob_array_values(&batches, "payloads"),
            vec![
                Some(vec![Some(b"old-0".to_vec()), None]),
                None,
                Some(vec![Some(b"new-2".to_vec())]),
                Some(Vec::new()),
            ]
        );

        let descriptor_table = table.copy_with_options(HashMap::from([(
            "blob-as-descriptor".to_string(),
            "true".to_string(),
        )]));
        let descriptor_read = TableRead::new(
            &descriptor_table,
            descriptor_table.schema().fields().to_vec(),
            Vec::new(),
        );
        let descriptor_batches = descriptor_read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let descriptor_rows = collect_blob_array_values(&descriptor_batches, "payloads");
        let old_0 = descriptor_rows[0].as_ref().unwrap();
        let old_0 = BlobDescriptor::deserialize(old_0[0].as_deref().unwrap()).unwrap();
        let new_2 = descriptor_rows[2].as_ref().unwrap();
        let new_2 = BlobDescriptor::deserialize(new_2[0].as_deref().unwrap()).unwrap();
        assert!(old_0.uri().ends_with("array-base.blob"));
        assert_eq!(descriptor_rows[0].as_ref().unwrap()[1], None);
        assert_eq!(descriptor_rows[1], None);
        assert!(new_2.uri().ends_with("array-latest.blob"));
        assert_eq!(descriptor_rows[3], Some(Vec::new()));
    }

    #[tokio::test]
    async fn test_nested_blob_fallback_obeys_crc_verification_option() {
        use crate::spec::{MapType, VarCharType};
        use arrow_array::{MapArray, StringArray};

        // Historical Python writer fixtures. Corrupt only the outer BLOB entry CRC;
        // the ARRAY/MAP payload and row index remain structurally valid.
        let cases = [
            (
                "array",
                "cf114e584243424101030000006c65676163790c0d0203000000260000000000000081ec551d4c0100000001",
                34,
                DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
            ),
            (
                "map",
                "cf114e584243424d01010000006b65796c6567616379060c01000000010000002c00000000000000495fc62d580100000001",
                40,
                DataType::Map(MapType::new(
                    DataType::VarChar(VarCharType::string_type()),
                    DataType::Blob(BlobType::new()),
                )),
            ),
        ];

        for (kind, fixture, crc_offset, blob_type) in cases {
            let tempdir = tempdir().unwrap();
            let bucket_dir = tempdir.path().join("bucket-0");
            fs::create_dir_all(&bucket_dir).unwrap();
            let parquet_path = bucket_dir.join("data.parquet");
            write_int_parquet_file(&parquet_path, vec![("id", vec![7])], None);

            let base_path = bucket_dir.join("base.blob");
            let mut bytes = hex::decode(fixture).unwrap();
            bytes[crc_offset] ^= 0xff;
            fs::write(&base_path, &bytes).unwrap();
            let latest_path = bucket_dir.join("latest.blob");
            write_blob_file_with_values(&latest_path, &[BlobFixtureValue::Placeholder]);

            let table_schema = TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("payloads", blob_type)
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true")
                    .build()
                    .unwrap(),
            );
            let table = Table::new(
                FileIOBuilder::new("file").build().unwrap(),
                Identifier::new("default", format!("blob_{kind}_crc_fallback")),
                local_file_path(tempdir.path()),
                table_schema,
                None,
            );
            let split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(local_file_path(&bucket_dir))
                .with_total_buckets(1)
                .with_data_files(vec![
                    data_file_meta_with_path(
                        "data.parquet",
                        0,
                        1,
                        1,
                        parquet_path.metadata().unwrap().len() as i64,
                        Some(vec!["id"]),
                    ),
                    data_file_meta_with_path(
                        "base.blob",
                        0,
                        1,
                        1,
                        base_path.metadata().unwrap().len() as i64,
                        Some(vec!["payloads"]),
                    ),
                    data_file_meta_with_path(
                        "latest.blob",
                        0,
                        1,
                        2,
                        latest_path.metadata().unwrap().len() as i64,
                        Some(vec!["payloads"]),
                    ),
                ])
                .build()
                .unwrap();

            let default_read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
            let error = default_read
                .to_arrow(std::slice::from_ref(&split))
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap_err();
            assert!(
                error.to_string().contains("CRC32 mismatch"),
                "{kind}: expected CRC failure, got {error}"
            );

            let unchecked = table.copy_with_options(HashMap::from([(
                "blob.read.verify-crc".to_string(),
                "false".to_string(),
            )]));
            let read = TableRead::new(&unchecked, unchecked.schema().fields().to_vec(), Vec::new());
            let batches = read
                .to_arrow(std::slice::from_ref(&split))
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_int_values(&batches, "id"), vec![7]);
            let payload = batches[0].column_by_name("payloads").unwrap();
            match kind {
                "array" => assert_eq!(
                    collect_blob_array_values(&batches, "payloads"),
                    vec![Some(vec![Some(b"legacy".to_vec()), None, Some(Vec::new())])]
                ),
                "map" => {
                    let map = payload.as_any().downcast_ref::<MapArray>().unwrap();
                    let keys = map.keys().as_any().downcast_ref::<StringArray>().unwrap();
                    let values = map
                        .values()
                        .as_any()
                        .downcast_ref::<LargeBinaryArray>()
                        .unwrap();
                    assert_eq!(map.value_length(0), 1);
                    assert_eq!(keys.value(0), "key");
                    assert_eq!(values.value(0), b"legacy");
                }
                _ => unreachable!(),
            }
        }
    }

    #[tokio::test]
    async fn test_table_read_falls_back_across_blob_sequence_groups() {
        use BlobFixtureValue::{Null, Placeholder, Value};

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4, 5, 6])], None);

        let base_path = bucket_dir.join("blob-base.blob");
        let middle_path = bucket_dir.join("blob-middle.blob");
        let latest_path = bucket_dir.join("blob-latest.blob");
        write_blob_file_with_values(
            &base_path,
            &[
                Value(b"old-0"),
                Value(b"old-1"),
                Value(b"old-2"),
                Value(b"old-3"),
                Null,
                Placeholder,
            ],
        );
        write_blob_file_with_values(
            &middle_path,
            &[Placeholder, Value(b"middle-1"), Value(b"middle-2")],
        );
        copy_blob_fixture("blob-placeholder.blob", &latest_path);

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "blob_fallback_t"),
            table_path,
            table_schema,
            None,
        );

        let files = vec![
            data_file_meta_with_path(
                "data.parquet",
                0,
                6,
                1,
                parquet_path.metadata().unwrap().len() as i64,
                Some(vec!["id"]),
            ),
            data_file_meta_with_path(
                "blob-base.blob",
                0,
                6,
                1,
                base_path.metadata().unwrap().len() as i64,
                Some(vec!["payload"]),
            ),
            data_file_meta_with_path(
                "blob-middle.blob",
                0,
                3,
                2,
                middle_path.metadata().unwrap().len() as i64,
                Some(vec!["payload"]),
            ),
            data_file_meta_with_path(
                "blob-latest.blob",
                1,
                4,
                3,
                latest_path.metadata().unwrap().len() as i64,
                Some(vec!["payload"]),
            ),
        ];
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(files.clone())
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3, 4, 5, 6]);
        assert_eq!(
            collect_binary_values(&batches, "payload"),
            vec![
                Some(b"old-0".to_vec()),
                Some(b"middle-1".to_vec()),
                None,
                Some(b"latest-3".to_vec()),
                None,
                None,
            ]
        );

        let descriptor_table = table.copy_with_options(HashMap::from([(
            "blob-as-descriptor".to_string(),
            "true".to_string(),
        )]));
        let descriptor_read = TableRead::new(
            &descriptor_table,
            descriptor_table.schema().fields().to_vec(),
            Vec::new(),
        );
        let descriptor_batches = descriptor_read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let descriptors = collect_binary_values(&descriptor_batches, "payload");
        assert!(
            BlobDescriptor::deserialize(descriptors[0].as_deref().unwrap())
                .unwrap()
                .uri()
                .ends_with("blob-base.blob")
        );
        assert!(
            BlobDescriptor::deserialize(descriptors[1].as_deref().unwrap())
                .unwrap()
                .uri()
                .ends_with("blob-middle.blob")
        );
        assert!(descriptors[2].is_none());
        assert!(
            BlobDescriptor::deserialize(descriptors[3].as_deref().unwrap())
                .unwrap()
                .uri()
                .ends_with("blob-latest.blob")
        );
        assert!(descriptors[4].is_none());
        assert!(descriptors[5].is_none());

        let deletion_path = format!("{}/index/dv-0", local_file_path(tempdir.path()));
        let deletion_file = write_test_deletion_file(&file_io, &deletion_path, &[2]).await;
        let selected_split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(files)
            .with_data_deletion_files(vec![Some(deletion_file), None, None, None])
            .with_row_ranges(vec![RowRange::new(1, 5)])
            .build()
            .unwrap();
        let selected = read
            .to_arrow(&[selected_split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&selected, "id"), vec![2, 4, 5, 6]);
        assert_eq!(
            collect_binary_values(&selected, "payload"),
            vec![
                Some(b"middle-1".to_vec()),
                Some(b"latest-3".to_vec()),
                None,
                None
            ]
        );
    }

    #[tokio::test]
    async fn test_blob_fallback_across_schema_ids_skips_unselected_files() {
        use BlobFixtureValue::{Placeholder, Value};

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let old_path = bucket_dir.join("blob-old-selected.blob");
        let latest_path = bucket_dir.join("blob-latest-selected.blob");
        write_blob_file_with_values(&old_path, &[Value(b"old-2"), Value(b"old-3")]);
        write_blob_file_with_values(&latest_path, &[Placeholder, Placeholder]);

        let schema_v0 = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let schema_v1 = TableSchema::new(
            1,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .column("added", DataType::Int(IntType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        assert_eq!(schema_v0.fields()[1].id(), schema_v1.fields()[1].id());

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "blob_schema_fallback_t"),
            table_path,
            schema_v1.clone(),
            None,
        );
        write_schema_file(&table, &schema_v0).await;
        write_schema_file(&table, &schema_v1).await;

        let mut anchor = data_file_meta_with_path(
            "data.parquet",
            0,
            4,
            1,
            parquet_path.metadata().unwrap().len() as i64,
            Some(vec!["id"]),
        );
        anchor.schema_id = 1;

        // These two files make each sequence group cover rows 0..=3, but are
        // deliberately absent. A read restricted to rows 2..=3 must not open them.
        let mut latest_unselected = data_file_meta_with_path(
            "blob-latest-unselected.blob",
            0,
            2,
            2,
            5,
            Some(vec!["payload"]),
        );
        latest_unselected.schema_id = 1;
        let old_unselected = data_file_meta_with_path(
            "blob-old-unselected.blob",
            0,
            2,
            1,
            5,
            Some(vec!["payload"]),
        );
        let mut latest_selected = data_file_meta_with_path(
            "blob-latest-selected.blob",
            2,
            2,
            2,
            latest_path.metadata().unwrap().len() as i64,
            Some(vec!["payload"]),
        );
        latest_selected.schema_id = 1;
        let old_selected = data_file_meta_with_path(
            "blob-old-selected.blob",
            2,
            2,
            1,
            old_path.metadata().unwrap().len() as i64,
            Some(vec!["payload"]),
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                anchor,
                latest_unselected,
                old_unselected,
                latest_selected,
                old_selected,
            ])
            .with_row_ranges(vec![RowRange::new(2, 3)])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![3, 4]);
        assert_eq!(
            collect_binary_values(&batches, "payload"),
            vec![Some(b"old-2".to_vec()), Some(b"old-3".to_vec())]
        );
    }

    #[tokio::test]
    async fn test_full_blob_and_video_reads_fill_nullable_anchor_gaps() {
        use crate::arrow::format::create_format_writer;
        use crate::spec::VideoFrameDescriptor;

        for extension in ["blob", "video"] {
            for nullable in [true, false] {
                let directory = tempdir().unwrap();
                let table_path = local_file_path(directory.path());
                let bucket_dir = directory.path().join("bucket-0");
                fs::create_dir_all(&bucket_dir).unwrap();
                let parquet_path = bucket_dir.join("data.parquet");
                write_int_parquet_file(&parquet_path, vec![("id", vec![0, 1, 2, 3, 4])], None);
                let source_path = directory.path().join("source.mp4");
                fs::write(&source_path, b"payload").unwrap();
                let file_io = FileIOBuilder::new("file").build().unwrap();
                let mut schema = Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("payload", DataType::Blob(BlobType::with_nullable(nullable)))
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
                if extension == "video" {
                    schema = schema.option("video-frame-field", "payload");
                }
                let table = Table::new(
                    file_io.clone(),
                    Identifier::new("default", "gaps"),
                    table_path,
                    TableSchema::new(0, &schema.build().unwrap()),
                    None,
                );
                let mut files = vec![data_file_meta_with_path(
                    "data.parquet",
                    100,
                    5,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                )];
                for (index, first) in [101, 103].into_iter().enumerate() {
                    let name = format!("payload-{index}.{extension}");
                    let output = file_io
                        .new_output(&local_file_path(&bucket_dir.join(&name)))
                        .unwrap();
                    let value = if extension == "video" {
                        VideoFrameDescriptor::new(local_file_path(&source_path), 0, 7, index as i64)
                            .unwrap()
                            .serialize()
                    } else {
                        b"payload".to_vec()
                    };
                    let batch = RecordBatch::try_from_iter([(
                        "payload",
                        Arc::new(LargeBinaryArray::from(vec![Some(value.as_slice())]))
                            as arrow_array::ArrayRef,
                    )])
                    .unwrap();
                    let mut writer = create_format_writer(
                        &output,
                        batch.schema(),
                        "",
                        0,
                        Some(file_io.clone()),
                        Some(&table.schema().fields()[1..]),
                        None,
                    )
                    .await
                    .unwrap();
                    writer.write(&batch).await.unwrap();
                    let size = writer.close().await.unwrap().file_size;
                    files.push(data_file_meta_with_path(
                        &name,
                        first,
                        1,
                        1,
                        size as i64,
                        Some(vec!["payload"]),
                    ));
                }
                for selected in [false, true] {
                    let mut builder = DataSplitBuilder::new()
                        .with_snapshot(1)
                        .with_partition(BinaryRow::new(0))
                        .with_bucket(0)
                        .with_bucket_path(local_file_path(&bucket_dir))
                        .with_total_buckets(1)
                        .with_data_files(files.clone());
                    if selected {
                        builder = builder.with_row_ranges(vec![
                            RowRange::new(101, 101),
                            RowRange::new(103, 103),
                        ]);
                    }
                    let split = builder.build().unwrap();
                    let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
                    let result = read
                        .to_arrow(&[split])
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await;
                    if !nullable && !selected {
                        assert!(result
                            .unwrap_err()
                            .to_string()
                            .contains("Column 'payload' is declared as non-nullable"));
                        continue;
                    }
                    let batches = result.unwrap();
                    assert_eq!(
                        collect_int_values(&batches, "id"),
                        if selected {
                            vec![1, 3]
                        } else {
                            vec![0, 1, 2, 3, 4]
                        }
                    );
                    let values = collect_binary_values(&batches, "payload");
                    let present: Vec<_> = values
                        .iter()
                        .enumerate()
                        .filter_map(|(index, value)| value.as_ref().map(|_| index))
                        .collect();
                    assert_eq!(present, if selected { vec![0, 1] } else { vec![1, 3] });
                    for (index, value) in values.into_iter().flatten().enumerate() {
                        if extension == "video" {
                            assert_eq!(
                                VideoFrameDescriptor::deserialize(&value)
                                    .unwrap()
                                    .frame_index(),
                                index as i64
                            );
                        } else {
                            assert_eq!(value, b"payload");
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_selected_blob_fallback_fills_uncovered_nullable_range() {
        use BlobFixtureValue::{Placeholder, Value};

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let latest_path = bucket_dir.join("blob-latest.blob");
        let old_path = bucket_dir.join("blob-old.blob");
        write_blob_file_with_values(&latest_path, &[Placeholder]);
        write_blob_file_with_values(&old_path, &[Value(b"covered")]);

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "selected_blob_gap_t"),
            table_path,
            table_schema,
            None,
        );

        let deletion_path = format!("{}/index/dv-gap", local_file_path(tempdir.path()));
        let deletion_file = write_test_deletion_file(&file_io, &deletion_path, &[1]).await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    4,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "blob-latest.blob",
                    2,
                    1,
                    2,
                    latest_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
                data_file_meta_with_path(
                    "blob-old.blob",
                    2,
                    1,
                    1,
                    old_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
            ])
            .with_data_deletion_files(vec![Some(deletion_file), None, None])
            .with_row_ranges(vec![RowRange::new(1, 3)])
            .build()
            .unwrap();

        // Row 0 is outside the selection and row 1 is deleted. Row 2 is covered
        // by the BLOB provider, while the uncovered row 3 must be NULL-filled.
        for blob_as_descriptor in [false, true] {
            let mode_table = table.copy_with_options(HashMap::from([(
                "blob-as-descriptor".to_string(),
                blob_as_descriptor.to_string(),
            )]));
            let read = TableRead::new(
                &mode_table,
                mode_table.schema().fields().to_vec(),
                Vec::new(),
            );
            let batches = read
                .to_arrow(std::slice::from_ref(&split))
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_int_values(&batches, "id"), vec![3, 4]);
            let payloads = collect_binary_values(&batches, "payload");
            assert_eq!(payloads.len(), 2);
            assert!(payloads[0].is_some());
            assert_eq!(payloads[1], None);
            if !blob_as_descriptor {
                assert_eq!(payloads[0], Some(b"covered".to_vec()));
            }
        }
    }

    #[tokio::test]
    async fn test_selected_blob_range_is_clipped_to_anchor_before_sequential_read() {
        use BlobFixtureValue::Value;

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![10, 20])], None);

        let blob_path = bucket_dir.join("blob-straddling.blob");
        write_blob_file_with_values(
            &blob_path,
            &[Value(b"outside-anchor"), Value(b"anchor-row-0")],
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "selected_blob_anchor_clip_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    2,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "blob-straddling.blob",
                    -1,
                    2,
                    1,
                    blob_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
            ])
            .with_row_ranges(vec![RowRange::new(-1, 0)])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let mut stream = read.to_arrow(&[split]).unwrap();
        let first_batch = stream.try_next().await.unwrap().unwrap();
        assert_eq!(
            collect_int_values(std::slice::from_ref(&first_batch), "id"),
            vec![10]
        );
        assert_eq!(
            collect_binary_values(&[first_batch], "payload"),
            vec![Some(b"anchor-row-0".to_vec())]
        );
    }

    #[tokio::test]
    async fn test_single_blob_sequence_group_yields_before_opening_next_file() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let first_blob_path = bucket_dir.join("blob-first.blob");
        write_blob_file(
            &first_blob_path,
            &[Some(&b"first-0"[..]), Some(&b"first-1"[..])],
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "blob_lazy_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    4,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "blob-first.blob",
                    0,
                    2,
                    1,
                    first_blob_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
                data_file_meta_with_path(
                    "blob-missing-next.blob",
                    2,
                    2,
                    1,
                    5,
                    Some(vec!["payload"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let mut stream = read.to_arrow(&[split]).unwrap();
        let first_batch = stream.try_next().await.unwrap().unwrap();

        assert_eq!(
            collect_int_values(std::slice::from_ref(&first_batch), "id"),
            vec![1, 2]
        );
        assert_eq!(
            collect_binary_values(std::slice::from_ref(&first_batch), "payload"),
            vec![Some(b"first-0".to_vec()), Some(b"first-1".to_vec())]
        );
    }

    #[tokio::test]
    async fn test_blob_filter_without_limit_reads_only_matching_latest_rows() {
        for split_blob_files in [false, true] {
            let tempdir = tempdir().unwrap();
            let table_path = local_file_path(tempdir.path());
            let bucket_dir = tempdir.path().join("bucket-0");
            fs::create_dir_all(&bucket_dir).unwrap();
            let mut files = Vec::new();
            // The update changes which physical rows match. Filtering the old
            // column would select the corrupt fourth payload and miss row one.
            for (name, ids, sequence) in [
                ("old.parquet", vec![1, 2, 3, 4], 1),
                ("new.parquet", vec![4, 2, 3, 1], 2),
            ] {
                let path = bucket_dir.join(name);
                write_int_parquet_file(&path, vec![("id", ids)], None);
                files.push(data_file_meta_with_path(
                    name,
                    100,
                    4,
                    sequence,
                    path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ));
            }
            let blob_groups: Vec<(i64, Vec<Option<&[u8]>>)> = if split_blob_files {
                vec![
                    (100, vec![Some(b"first"), Some(b"second")]),
                    (102, vec![Some(b"third"), Some(b"fourth")]),
                ]
            } else {
                vec![(
                    100,
                    vec![
                        Some(b"first"),
                        Some(b"second"),
                        Some(b"third"),
                        Some(b"fourth"),
                    ],
                )]
            };
            for (index, (first_row_id, values)) in blob_groups.into_iter().enumerate() {
                let name = format!("payload-{index}.blob");
                let path = bucket_dir.join(&name);
                write_blob_file(&path, &values);
                if values.iter().any(|value| *value == Some(&b"fourth"[..])) {
                    // Leave the descriptor index readable, but invalidate the
                    // excluded payload's entry header so decoding it fails.
                    let mut bytes = fs::read(&path).unwrap();
                    let offset = bytes
                        .windows(b"fourth".len())
                        .position(|window| window == b"fourth")
                        .unwrap()
                        - 4;
                    bytes[offset] ^= 1;
                    fs::write(&path, bytes).unwrap();
                }
                files.push(data_file_meta_with_path(
                    &name,
                    first_row_id,
                    values.len() as i64,
                    1,
                    path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ));
            }
            let schema = TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("payload", DataType::Blob(BlobType::new()))
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true")
                    .option("read.batch-size", "2")
                    .build()
                    .unwrap(),
            );
            let table = Table::new(
                FileIOBuilder::new("file").build().unwrap(),
                Identifier::new("default", "blob_filtered_latest_t"),
                table_path,
                schema,
                None,
            );
            let split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(local_file_path(&bucket_dir))
                .with_total_buckets(1)
                .with_data_files(files)
                .build()
                .unwrap();
            for threshold in [1, 4] {
                let mut builder = table.new_read_builder();
                builder.with_filter(
                    PredicateBuilder::new(table.schema().fields())
                        .greater_than("id", Datum::Int(threshold))
                        .unwrap(),
                );
                let batches = builder
                    .new_read()
                    .unwrap()
                    .to_arrow(std::slice::from_ref(&split))
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                if threshold == 1 {
                    assert_eq!(collect_int_values(&batches, "id"), vec![4, 2, 3]);
                    assert_eq!(
                        collect_binary_values(&batches, "payload"),
                        vec![
                            Some(b"first".to_vec()),
                            Some(b"second".to_vec()),
                            Some(b"third".to_vec())
                        ]
                    );
                } else {
                    assert!(collect_int_values(&batches, "id").is_empty());
                }
            }
        }
    }

    #[tokio::test]
    async fn test_blob_limit_skips_corrupt_payload_after_quota_across_batches_and_files() {
        for split_blob_files in [false, true] {
            let tempdir = tempdir().unwrap();
            let table_path = local_file_path(tempdir.path());
            let bucket_dir = tempdir.path().join("bucket-0");
            fs::create_dir_all(&bucket_dir).unwrap();

            let parquet_path = bucket_dir.join("data.parquet");
            write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);
            let mut files = vec![data_file_meta_with_path(
                "data.parquet",
                0,
                4,
                1,
                parquet_path.metadata().unwrap().len() as i64,
                Some(vec!["id"]),
            )];
            let blob_groups: Vec<(i64, Vec<Option<&[u8]>>)> = if split_blob_files {
                vec![
                    (0, vec![Some(b"first"), Some(b"second")]),
                    (2, vec![Some(b"third"), Some(b"fourth")]),
                ]
            } else {
                vec![(
                    0,
                    vec![
                        Some(b"first"),
                        Some(b"second"),
                        Some(b"third"),
                        Some(b"fourth"),
                    ],
                )]
            };
            for (index, (first_row_id, values)) in blob_groups.into_iter().enumerate() {
                let name = format!("payload-{index}.blob");
                let path = bucket_dir.join(&name);
                write_blob_file(&path, &values);
                if values.iter().any(|value| *value == Some(&b"fourth"[..])) {
                    // Preserve the index, but invalidate the fourth entry's checksum.
                    let mut bytes = fs::read(&path).unwrap();
                    let offset = bytes
                        .windows(b"fourth".len())
                        .position(|window| window == b"fourth")
                        .map(|position| position - 4)
                        .unwrap();
                    bytes[offset] ^= 1;
                    fs::write(&path, bytes).unwrap();
                }
                files.push(data_file_meta_with_path(
                    &name,
                    first_row_id,
                    values.len() as i64,
                    1,
                    path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ));
            }

            let file_io = FileIOBuilder::new("file").build().unwrap();
            let schema = TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("payload", DataType::Blob(BlobType::new()))
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true")
                    .option("read.batch-size", "2")
                    .build()
                    .unwrap(),
            );
            let table = Table::new(
                file_io,
                Identifier::new("default", "blob_limit_batch_t"),
                table_path,
                schema,
                None,
            );
            let raw_split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(local_file_path(&bucket_dir))
                .with_total_buckets(1)
                .with_data_files(files[1..].to_vec())
                .build()
                .unwrap();
            let split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(local_file_path(&bucket_dir))
                .with_total_buckets(1)
                .with_data_files(files)
                .build()
                .unwrap();
            let mut builder = table.new_read_builder();
            builder.with_limit(3);
            let batches = builder
                .new_read()
                .unwrap()
                .to_arrow(std::slice::from_ref(&split))
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3]);
            assert_eq!(
                collect_binary_values(&batches, "payload"),
                vec![
                    Some(b"first".to_vec()),
                    Some(b"second".to_vec()),
                    Some(b"third".to_vec()),
                ]
            );

            // The first row fails an ordinary-column predicate. The second
            // output batch must read row 3, but not the corrupt row 4 payload.
            let mut filtered_builder = table.new_read_builder();
            filtered_builder.with_limit(2);
            filtered_builder.with_filter(
                PredicateBuilder::new(table.schema().fields())
                    .greater_than("id", Datum::Int(1))
                    .unwrap(),
            );
            let filtered = filtered_builder
                .new_read()
                .unwrap()
                .to_arrow(std::slice::from_ref(&split))
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_int_values(&filtered, "id"), vec![2, 3]);
            assert_eq!(
                collect_binary_values(&filtered, "payload"),
                vec![Some(b"second".to_vec()), Some(b"third".to_vec())]
            );

            // The same selection must preserve the quota across split
            // boundaries, without touching row 4 in the second split.
            let first_half = split
                .clone()
                .with_selected_row_ranges(vec![RowRange::new(0, 1)]);
            let second_half = split
                .clone()
                .with_selected_row_ranges(vec![RowRange::new(2, 3)]);
            let filtered_across_splits = filtered_builder
                .new_read()
                .unwrap()
                .to_arrow(&[first_half, second_half])
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                collect_int_values(&filtered_across_splits, "id"),
                vec![2, 3]
            );
            assert_eq!(
                collect_binary_values(&filtered_across_splits, "payload"),
                vec![Some(b"second".to_vec()), Some(b"third".to_vec())]
            );

            let mut no_match_builder = table.new_read_builder();
            no_match_builder.with_limit(1);
            no_match_builder.with_filter(
                PredicateBuilder::new(table.schema().fields())
                    .greater_than("id", Datum::Int(4))
                    .unwrap(),
            );
            let no_match = no_match_builder
                .new_read()
                .unwrap()
                .to_arrow(std::slice::from_ref(&split))
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert!(collect_int_values(&no_match, "id").is_empty());

            // A predicate on the BLOB value must inspect each candidate, but
            // the next batch may not fetch row 4 after three matches satisfy
            // the quota. Its payload has a deliberately invalid checksum.
            let mut blob_filter_builder = table.new_read_builder();
            blob_filter_builder.with_limit(3);
            blob_filter_builder.with_filter(
                PredicateBuilder::new(table.schema().fields())
                    .is_not_null("payload")
                    .unwrap(),
            );
            let filtered = blob_filter_builder
                .new_read()
                .unwrap()
                .to_arrow(&[split])
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_int_values(&filtered, "id"), vec![1, 2, 3]);

            // A BLOB-only raw-convertible split must obey the same quota.
            builder.with_projection(&["payload"]).unwrap();
            let raw_batches = builder
                .new_read()
                .unwrap()
                .to_arrow(&[raw_split])
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                collect_binary_values(&raw_batches, "payload"),
                vec![
                    Some(b"first".to_vec()),
                    Some(b"second".to_vec()),
                    Some(b"third".to_vec()),
                ]
            );
        }
    }

    #[tokio::test]
    async fn test_blob_fallback_defers_later_files_until_their_batch() {
        use BlobFixtureValue::{Placeholder, Value};

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(
            &parquet_path,
            vec![("id", (0..2048).collect::<Vec<_>>())],
            None,
        );

        let latest_path = bucket_dir.join("blob-latest-first.blob");
        let older_path = bucket_dir.join("blob-older-first.blob");
        let latest_values = vec![Placeholder; 1024];
        let older_values = vec![Value(b"old"); 1024];
        write_blob_file_with_values(&latest_path, &latest_values);
        write_blob_file_with_values(&older_path, &older_values);

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "blob_lazy_fallback_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    2048,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "blob-latest-first.blob",
                    0,
                    1024,
                    2,
                    latest_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
                data_file_meta_with_path(
                    "blob-older-first.blob",
                    0,
                    1024,
                    1,
                    older_path.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
                data_file_meta_with_path(
                    "blob-older-missing.blob",
                    1024,
                    1024,
                    1,
                    5,
                    Some(vec!["payload"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let mut stream = read.to_arrow(&[split]).unwrap();
        let first_batch = stream.try_next().await.unwrap().unwrap();

        assert_eq!(first_batch.num_rows(), 1024);
        let ids = collect_int_values(std::slice::from_ref(&first_batch), "id");
        assert_eq!(ids.first(), Some(&0));
        assert_eq!(ids.last(), Some(&1023));
        assert!(
            collect_binary_values(std::slice::from_ref(&first_batch), "payload")
                .into_iter()
                .all(|value| value.as_deref() == Some(&b"old"[..]))
        );

        assert!(stream.try_next().await.is_err());
    }

    #[tokio::test]
    async fn test_table_read_merges_multiple_blob_columns_with_row_ranges() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let payload_a_1 = bucket_dir.join("payload-a-1.blob");
        let payload_a_2 = bucket_dir.join("payload-a-2.blob");
        let payload_b_1 = bucket_dir.join("payload-b-1.blob");
        let payload_b_2 = bucket_dir.join("payload-b-2.blob");
        write_blob_file(&payload_a_1, &[Some(&b"a1"[..]), Some(&b"a2"[..])]);
        write_blob_file(&payload_a_2, &[Some(&b"a3"[..]), Some(&b"a4"[..])]);
        write_blob_file(&payload_b_1, &[Some(&b"b1"[..]), Some(&b"b2"[..])]);
        write_blob_file(&payload_b_2, &[Some(&b"b3"[..]), Some(&b"b4"[..])]);

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .column("payload2", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "blob_multi_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    4,
                    1,
                    parquet_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "payload-a-1.blob",
                    0,
                    2,
                    1,
                    payload_a_1.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
                data_file_meta_with_path(
                    "payload-a-2.blob",
                    2,
                    2,
                    1,
                    payload_a_2.metadata().unwrap().len() as i64,
                    Some(vec!["payload"]),
                ),
                data_file_meta_with_path(
                    "payload-b-1.blob",
                    0,
                    2,
                    1,
                    payload_b_1.metadata().unwrap().len() as i64,
                    Some(vec!["payload2"]),
                ),
                data_file_meta_with_path(
                    "payload-b-2.blob",
                    2,
                    2,
                    1,
                    payload_b_2.metadata().unwrap().len() as i64,
                    Some(vec!["payload2"]),
                ),
            ])
            .with_row_ranges(vec![RowRange::new(1, 2)])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![2, 3]);
        assert_eq!(
            collect_binary_values(&batches, "payload"),
            vec![Some(b"a2".to_vec()), Some(b"a3".to_vec())]
        );
        assert_eq!(
            collect_binary_values(&batches, "payload2"),
            vec![Some(b"b2".to_vec()), Some(b"b3".to_vec())]
        );
    }

    fn write_fixed_size_list_parquet(
        path: &std::path::Path,
        col: &str,
        dim: i32,
        rows: &[Option<Vec<f32>>],
    ) {
        write_fixed_size_list_columns_parquet(path, &[col], dim, rows);
    }

    fn write_fixed_size_list_columns_parquet(
        path: &std::path::Path,
        columns: &[&str],
        dim: i32,
        rows: &[Option<Vec<f32>>],
    ) {
        use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
        use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
        use parquet::arrow::ArrowWriter;
        use std::fs::File;

        let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), dim).with_field(
            Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
        );
        for row in rows {
            match row {
                Some(vals) => {
                    assert_eq!(vals.len() as i32, dim);
                    for v in vals {
                        builder.values().append_value(*v);
                    }
                    builder.append(true);
                }
                None => {
                    for _ in 0..dim {
                        builder.values().append_value(0.0);
                    }
                    builder.append(false);
                }
            }
        }
        let array = builder.finish();
        let array = Arc::new(array) as arrow_array::ArrayRef;
        let schema = Arc::new(ArrowSchema::new(
            columns
                .iter()
                .map(|name| {
                    ArrowField::new(
                        *name,
                        ArrowDataType::FixedSizeList(
                            Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
                            dim,
                        ),
                        true,
                    )
                })
                .collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(schema.clone(), vec![array; columns.len()]).unwrap();
        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// Build a `VECTOR<FLOAT, dim>` column type whose element is nullable, matching the
    /// arrow `FixedSizeList(element: Float32 nullable)` produced by the writer helper.
    fn vector_float_type(dim: u32) -> DataType {
        DataType::Vector(VectorType::try_new(true, dim, DataType::Float(FloatType::new())).unwrap())
    }

    #[test]
    fn test_normalize_vector_write_cols_sorts_by_field_position() {
        let fields = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "a".to_string(), vector_float_type(2)),
            DataField::new(3, "b".to_string(), vector_float_type(2)),
        ];
        // raw write_cols listed b, a -> normalized must be a, b (field-position order)
        let file = data_file("v.vector.parquet", 0, 10, 1, Some(vec!["b", "a"]));
        let normalized = normalize_vector_write_cols(&file, &fields).unwrap();
        assert_eq!(normalized, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn test_normalize_vector_write_cols_rejects_missing_write_cols() {
        let fields = vec![DataField::new(2, "a".to_string(), vector_float_type(2))];
        let file = data_file("v.vector.parquet", 0, 10, 1, None);
        let err = normalize_vector_write_cols(&file, &fields).unwrap_err();
        assert!(matches!(err, Error::DataInvalid { .. }));
    }

    #[test]
    fn test_normalize_vector_write_cols_rejects_unknown_column() {
        let fields = vec![DataField::new(2, "a".to_string(), vector_float_type(2))];
        let file = data_file("v.vector.parquet", 0, 10, 1, Some(vec!["ghost"]));
        let err = normalize_vector_write_cols(&file, &fields).unwrap_err();
        assert!(matches!(err, Error::DataInvalid { .. }));
    }

    /// Locate the embedding column, downcast to `FixedSizeListArray`, and assert the
    /// per-row validity bitmap and child `Float32` values across all batches.
    fn assert_fixed_size_list(
        batches: &[RecordBatch],
        column_name: &str,
        expected_dim: i32,
        expected: &[Option<Vec<f32>>],
    ) {
        let mut row = 0usize;
        for batch in batches {
            let idx = batch.schema().index_of(column_name).unwrap();
            let list = batch
                .column(idx)
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap();
            assert_eq!(list.value_length(), expected_dim);
            for i in 0..list.len() {
                let want = &expected[row];
                match want {
                    Some(vals) => {
                        assert!(list.is_valid(i), "row {row} expected non-null");
                        let child = list.value(i);
                        let floats = child.as_any().downcast_ref::<Float32Array>().unwrap();
                        let got: Vec<f32> = (0..floats.len()).map(|j| floats.value(j)).collect();
                        assert_eq!(&got, vals, "row {row} value mismatch");
                    }
                    None => {
                        assert!(list.is_null(i), "row {row} expected null");
                    }
                }
                row += 1;
            }
        }
        assert_eq!(row, expected.len(), "row count mismatch");
    }

    /// (1) Provider priority: the normal data file ALSO advertises the embedding write_col,
    /// but the dedicated `.vector.parquet` file must win.
    #[tokio::test]
    async fn test_read_dedicated_vector_parquet_file_with_provider_priority() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        // Normal data file carries id AND a (wrong) inline embedding to prove priority.
        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3])], None);

        // Dedicated vector file: row1=[1,2], row2=null, row3=[3,4].
        let vector_path = bucket_dir.join("data.vector.parquet");
        write_fixed_size_list_parquet(
            &vector_path,
            "embedding",
            2,
            &[Some(vec![1.0, 2.0]), None, Some(vec![3.0, 4.0])],
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "vec_priority_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                // Normal file advertises BOTH id and embedding write_cols.
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    3,
                    1,
                    normal_path.metadata().unwrap().len() as i64,
                    Some(vec!["id", "embedding"]),
                ),
                data_file_meta_with_path(
                    "data.vector.parquet",
                    0,
                    3,
                    1,
                    vector_path.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3]);
        // Value MUST come from the .vector. file (vector-provider priority).
        assert_fixed_size_list(
            &batches,
            "embedding",
            2,
            &[Some(vec![1.0, 2.0]), None, Some(vec![3.0, 4.0])],
        );
    }

    #[tokio::test]
    async fn test_filtered_vector_read_keeps_each_merge_group_range() {
        let tempdir = tempdir().unwrap();
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();
        let mut files = Vec::new();
        for (index, first_row_id) in [100, 200].into_iter().enumerate() {
            let ids = vec![index as i32 * 2 + 1, index as i32 * 2 + 2];
            let normal_name = format!("data-{index}.parquet");
            let vector_name = format!("data-{index}.vector.parquet");
            let normal_path = bucket_dir.join(&normal_name);
            let vector_path = bucket_dir.join(&vector_name);
            write_int_parquet_file(&normal_path, vec![("id", ids)], None);
            let vector = vec![index as f32 + 1.0, index as f32 + 2.0];
            write_fixed_size_list_parquet(
                &vector_path,
                "embedding",
                2,
                &[Some(vector.clone()), Some(vector)],
            );
            for (name, path, columns) in [
                (normal_name, normal_path, vec!["id"]),
                (vector_name, vector_path, vec!["embedding"]),
            ] {
                files.push(data_file_meta_with_path(
                    &name,
                    first_row_id,
                    2,
                    1,
                    path.metadata().unwrap().len() as i64,
                    Some(columns),
                ));
            }
        }
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("embedding", vector_float_type(2))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        let table = Table::new(
            FileIOBuilder::new("file").build().unwrap(),
            Identifier::new("default", "vector_groups"),
            local_file_path(tempdir.path()),
            TableSchema::new(0, &schema),
            None,
        );
        // A Python plan can bundle multiple independent file groups in one
        // split. Each group's vectors must use its own normal-file anchor.
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(files)
            .with_row_ranges(vec![RowRange::new(100, 100), RowRange::new(201, 201)])
            .build()
            .unwrap();
        let batches = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new())
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![1, 4]);
        assert_fixed_size_list(
            &batches,
            "embedding",
            2,
            &[Some(vec![1.0, 2.0]), Some(vec![2.0, 3.0])],
        );
    }

    /// (2) Same shape but the dedicated vector file is `.vector.vortex`.
    #[cfg(feature = "vortex")]
    #[tokio::test]
    async fn test_read_dedicated_vector_vortex_file() {
        use crate::arrow::format::create_format_writer;
        use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
        use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3])], None);

        // Write data.vector.vortex via the format writer (dispatches on the .vortex suffix).
        let vector_path = bucket_dir.join("data.vector.vortex");
        let file_io = FileIOBuilder::new("file").build().unwrap();
        {
            let mut builder = FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(
                Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
            );
            for row in [Some([1.0_f32, 2.0]), None, Some([3.0, 4.0])] {
                match row {
                    Some(vals) => {
                        for v in vals {
                            builder.values().append_value(v);
                        }
                        builder.append(true);
                    }
                    None => {
                        builder.values().append_value(0.0);
                        builder.values().append_value(0.0);
                        builder.append(false);
                    }
                }
            }
            let array = builder.finish();
            let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "embedding",
                ArrowDataType::FixedSizeList(
                    Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
                    2,
                ),
                true,
            )]));
            let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(array)]).unwrap();
            let output = file_io.new_output(&local_file_path(&vector_path)).unwrap();
            let mut writer =
                create_format_writer(&output, arrow_schema, "zstd", 1, None, None, None)
                    .await
                    .unwrap();
            writer.write(&batch).await.unwrap();
            let _ = writer.close().await.unwrap();
        }

        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "vec_vortex_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    3,
                    1,
                    normal_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "data.vector.vortex",
                    0,
                    3,
                    1,
                    vector_path.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
            ])
            .build()
            .unwrap();

        let standalone = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![split.data_files()[1].clone()])
            .build()
            .unwrap();
        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["embedding", "_SEQUENCE_NUMBER"])
            .unwrap();
        let updates = builder
            .new_read()
            .unwrap()
            .to_arrow(&[standalone])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_long_values(&updates, "_SEQUENCE_NUMBER"), [1, 1, 1]);

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3]);
        assert_fixed_size_list(
            &batches,
            "embedding",
            2,
            &[Some(vec![1.0, 2.0]), None, Some(vec![3.0, 4.0])],
        );
    }

    /// (3) Multiple vector columns living in ONE `.vector.parquet` file; both must
    /// route to the same VectorBunch source and materialize.
    #[tokio::test]
    async fn test_read_dedicated_vector_file_multiple_columns() {
        use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
        use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
        use parquet::arrow::ArrowWriter;
        use std::fs::File;

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3])], None);

        // One vector file with two FixedSizeList columns: emb1 (dim 2), emb2 (dim 3).
        let vector_path = bucket_dir.join("data.vector.parquet");
        {
            let elem = || Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
            let mut b1 = FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(elem());
            let mut b2 = FixedSizeListBuilder::new(Float32Builder::new(), 3).with_field(elem());
            // emb1: [1,2], null, [5,6]
            for row in [Some(vec![1.0_f32, 2.0]), None, Some(vec![5.0, 6.0])] {
                match row {
                    Some(v) => {
                        for x in v {
                            b1.values().append_value(x);
                        }
                        b1.append(true);
                    }
                    None => {
                        b1.values().append_value(0.0);
                        b1.values().append_value(0.0);
                        b1.append(false);
                    }
                }
            }
            // emb2: [7,8,9], [1,1,1], null
            for row in [
                Some(vec![7.0_f32, 8.0, 9.0]),
                Some(vec![1.0, 1.0, 1.0]),
                None,
            ] {
                match row {
                    Some(v) => {
                        for x in v {
                            b2.values().append_value(x);
                        }
                        b2.append(true);
                    }
                    None => {
                        for _ in 0..3 {
                            b2.values().append_value(0.0);
                        }
                        b2.append(false);
                    }
                }
            }
            let schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("emb1", ArrowDataType::FixedSizeList(elem(), 2), true),
                ArrowField::new("emb2", ArrowDataType::FixedSizeList(elem(), 3), true),
            ]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(b1.finish()), Arc::new(b2.finish())],
            )
            .unwrap();
            let file = File::create(&vector_path).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("emb1", vector_float_type(2))
                .column("emb2", vector_float_type(3))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "vec_multi_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    3,
                    1,
                    normal_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "data.vector.parquet",
                    0,
                    3,
                    1,
                    vector_path.metadata().unwrap().len() as i64,
                    Some(vec!["emb1", "emb2"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3]);
        assert_fixed_size_list(
            &batches,
            "emb1",
            2,
            &[Some(vec![1.0, 2.0]), None, Some(vec![5.0, 6.0])],
        );
        assert_fixed_size_list(
            &batches,
            "emb2",
            3,
            &[Some(vec![7.0, 8.0, 9.0]), Some(vec![1.0, 1.0, 1.0]), None],
        );
    }

    /// (4) Inline fallback: embedding lives in the normal parquet, NO `.vector.` file
    /// present. Routing must fall back to the normal provider (PR 2 compatibility).
    #[tokio::test]
    async fn test_inline_vector_fallback_still_reads() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        // Single normal parquet holding id + an inline FixedSizeList embedding.
        let normal_path = bucket_dir.join("data.parquet");
        {
            use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
            use arrow_schema::{
                DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema,
            };
            use parquet::arrow::ArrowWriter;
            use std::fs::File;

            let mut emb = FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(Arc::new(
                ArrowField::new("element", ArrowDataType::Float32, true),
            ));
            for row in [Some([1.0_f32, 2.0]), None, Some([3.0, 4.0])] {
                match row {
                    Some(vals) => {
                        for v in vals {
                            emb.values().append_value(v);
                        }
                        emb.append(true);
                    }
                    None => {
                        emb.values().append_value(0.0);
                        emb.values().append_value(0.0);
                        emb.append(false);
                    }
                }
            }
            let schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new(
                    "embedding",
                    ArrowDataType::FixedSizeList(
                        Arc::new(ArrowField::new("element", ArrowDataType::Float32, true)),
                        2,
                    ),
                    true,
                ),
            ]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1, 2, 3])),
                    Arc::new(emb.finish()),
                ],
            )
            .unwrap();
            let file = File::create(&normal_path).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "vec_inline_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "data.parquet",
                0,
                3,
                1,
                normal_path.metadata().unwrap().len() as i64,
                Some(vec!["id", "embedding"]),
            )])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3]);
        assert_fixed_size_list(
            &batches,
            "embedding",
            2,
            &[Some(vec![1.0, 2.0]), None, Some(vec![3.0, 4.0])],
        );
    }

    /// (5) A `.vector.` file is present, but a non-vector field (`id`) must still be
    /// read from the normal file, never mis-selected from the vector file.
    #[tokio::test]
    async fn test_non_vector_field_ignores_vector_file() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![10, 20, 30])], None);

        let vector_path = bucket_dir.join("data.vector.parquet");
        write_fixed_size_list_parquet(
            &vector_path,
            "embedding",
            2,
            &[Some(vec![1.0, 2.0]), None, Some(vec![3.0, 4.0])],
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "vec_nonvec_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    3,
                    1,
                    normal_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "data.vector.parquet",
                    0,
                    3,
                    1,
                    vector_path.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
            ])
            .build()
            .unwrap();

        // Project only the non-vector `id` field.
        let id_field = table
            .schema()
            .fields()
            .iter()
            .find(|f| f.name() == "id")
            .unwrap()
            .clone();
        let read = TableRead::new(&table, vec![id_field], Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![10, 20, 30]);
    }

    /// (8) normal data.parquet (id) + 3 rolled .vector.parquet segments (embedding,
    /// contiguous row ranges) reassemble into one column with values in correct order.
    #[tokio::test]
    async fn test_read_rolled_vector_segments_reassemble() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        // Normal data file: id 1..=6 (6 rows total).
        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3, 4, 5, 6])], None);

        // Three rolled vector segments, 2 rows each, contiguous first_row_ids 0,2,4.
        let seg1 = bucket_dir.join("emb-1.vector.parquet");
        write_fixed_size_list_parquet(
            &seg1,
            "embedding",
            2,
            &[Some(vec![1.0, 1.0]), Some(vec![2.0, 2.0])],
        );
        let seg2 = bucket_dir.join("emb-2.vector.parquet");
        write_fixed_size_list_parquet(&seg2, "embedding", 2, &[Some(vec![3.0, 3.0]), None]);
        let seg3 = bucket_dir.join("emb-3.vector.parquet");
        write_fixed_size_list_parquet(
            &seg3,
            "embedding",
            2,
            &[Some(vec![5.0, 5.0]), Some(vec![6.0, 6.0])],
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "vec_rolled_t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    6,
                    1,
                    normal_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "emb-1.vector.parquet",
                    0,
                    2,
                    1,
                    seg1.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
                data_file_meta_with_path(
                    "emb-2.vector.parquet",
                    2,
                    2,
                    1,
                    seg2.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
                data_file_meta_with_path(
                    "emb-3.vector.parquet",
                    4,
                    2,
                    1,
                    seg3.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3, 4, 5, 6]);
        assert_fixed_size_list(
            &batches,
            "embedding",
            2,
            &[
                Some(vec![1.0, 1.0]),
                Some(vec![2.0, 2.0]),
                Some(vec![3.0, 3.0]),
                None,
                Some(vec![5.0, 5.0]),
                Some(vec![6.0, 6.0]),
            ],
        );
    }

    #[tokio::test]
    async fn test_read_accepts_selected_rolled_vector_segment_with_row_ranges() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3, 4, 5, 6])], None);

        let vector_path = bucket_dir.join("emb-1.vector.parquet");
        write_fixed_size_list_parquet(
            &vector_path,
            "embedding",
            2,
            &[Some(vec![1.0, 1.0]), Some(vec![2.0, 2.0])],
        );
        let last_vector_path = bucket_dir.join("emb-3.vector.parquet");
        write_fixed_size_list_parquet(
            &last_vector_path,
            "embedding",
            2,
            &[Some(vec![5.0, 5.0]), Some(vec![6.0, 6.0])],
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "selected_vector_t"),
            table_path,
            table_schema,
            None,
        );

        let normal_meta = data_file_meta_with_path(
            "data.parquet",
            0,
            6,
            1,
            normal_path.metadata().unwrap().len() as i64,
            Some(vec!["id"]),
        );
        let first_vector_meta = data_file_meta_with_path(
            "emb-1.vector.parquet",
            0,
            2,
            1,
            vector_path.metadata().unwrap().len() as i64,
            Some(vec!["embedding"]),
        );
        let last_vector_meta = data_file_meta_with_path(
            "emb-3.vector.parquet",
            4,
            2,
            1,
            last_vector_path.metadata().unwrap().len() as i64,
            Some(vec!["embedding"]),
        );

        let partial_split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                normal_meta.clone(),
                first_vector_meta.clone(),
                last_vector_meta.clone(),
            ])
            .with_row_ranges(vec![RowRange::new(0, 0), RowRange::new(4, 4)])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[partial_split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 5]);
        assert_fixed_size_list(
            &batches,
            "embedding",
            2,
            &[Some(vec![1.0, 1.0]), Some(vec![5.0, 5.0])],
        );

        let uncovered_split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                normal_meta.clone(),
                first_vector_meta.clone(),
                last_vector_meta.clone(),
            ])
            .with_row_ranges(vec![RowRange::new(2, 2), RowRange::new(4, 4)])
            .build()
            .unwrap();
        let batches = read
            .to_arrow(&[uncovered_split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![3, 5]);
        assert_fixed_size_list(&batches, "embedding", 2, &[None, Some(vec![5.0, 5.0])]);

        let full_split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                normal_meta,
                first_vector_meta,
                data_file_meta_with_path(
                    "missing.vector.parquet",
                    2,
                    2,
                    1,
                    1,
                    Some(vec!["embedding"]),
                ),
                last_vector_meta,
            ])
            .with_row_ranges(vec![RowRange::new(0, 0), RowRange::new(4, 4)])
            .build()
            .unwrap();
        let batches = read
            .to_arrow(&[full_split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 5]);
        assert_fixed_size_list(
            &batches,
            "embedding",
            2,
            &[Some(vec![1.0, 1.0]), Some(vec![5.0, 5.0])],
        );
    }

    /// (9) row_ranges selecting rows ACROSS a segment boundary -> correct subset,
    /// locking in the to_local_row_ranges clip-per-segment behavior.
    ///
    /// `RowRange::new` is inclusive on both ends (see source::RowRange::count), so the
    /// absolute window [1, 3] selects rows at index 1,2,3 (ids 2,3,4). Row 1 lives in
    /// segment emb-1 [0,2) and rows 2,3 live in emb-2 [2,4), so the window straddles the
    /// emb-1/emb-2 boundary and must be clipped per segment via `to_local_row_ranges`.
    #[tokio::test]
    async fn test_read_rolled_vector_segments_with_cross_boundary_row_ranges() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        // Normal data file: id 1..=6 (6 rows total).
        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3, 4, 5, 6])], None);

        // Three rolled vector segments, 2 rows each, contiguous first_row_ids 0,2,4.
        let seg1 = bucket_dir.join("emb-1.vector.parquet");
        write_fixed_size_list_parquet(
            &seg1,
            "embedding",
            2,
            &[Some(vec![1.0, 1.0]), Some(vec![2.0, 2.0])],
        );
        let seg2 = bucket_dir.join("emb-2.vector.parquet");
        write_fixed_size_list_parquet(&seg2, "embedding", 2, &[Some(vec![3.0, 3.0]), None]);
        let seg3 = bucket_dir.join("emb-3.vector.parquet");
        write_fixed_size_list_parquet(
            &seg3,
            "embedding",
            2,
            &[Some(vec![5.0, 5.0]), Some(vec![6.0, 6.0])],
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "vec_rolled_rr_t"),
            table_path,
            table_schema,
            None,
        );

        // Select absolute rows [1, 3] -> rows at index 1,2,3 (ids 2,3,4;
        // embeddings [2,2],[3,3],null). This window straddles the emb-1/emb-2 boundary.
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "data.parquet",
                    0,
                    6,
                    1,
                    normal_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "emb-1.vector.parquet",
                    0,
                    2,
                    1,
                    seg1.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
                data_file_meta_with_path(
                    "emb-2.vector.parquet",
                    2,
                    2,
                    1,
                    seg2.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
                data_file_meta_with_path(
                    "emb-3.vector.parquet",
                    4,
                    2,
                    1,
                    seg3.metadata().unwrap().len() as i64,
                    Some(vec!["embedding"]),
                ),
            ])
            .with_row_ranges(vec![RowRange::new(1, 3)])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![2, 3, 4]);
        assert_fixed_size_list(
            &batches,
            "embedding",
            2,
            &[Some(vec![2.0, 2.0]), Some(vec![3.0, 3.0]), None],
        );
    }

    #[tokio::test]
    async fn test_scan_and_read_prunes_rolled_dedicated_ranges() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();
        fs::create_dir_all(tempdir.path().join("snapshot")).unwrap();
        fs::create_dir_all(tempdir.path().join("manifest")).unwrap();

        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3, 4, 5, 6])], None);

        let vector_rows = [
            [Some(vec![1.0, 1.0]), Some(vec![2.0, 2.0])],
            [Some(vec![3.0, 3.0]), Some(vec![4.0, 4.0])],
            [Some(vec![5.0, 5.0]), Some(vec![6.0, 6.0])],
        ];
        let blob_rows: [[Option<&[u8]>; 2]; 3] = [
            [Some(b"b1"), Some(b"b2")],
            [Some(b"b3"), Some(b"b4")],
            [Some(b"b5"), Some(b"b6")],
        ];

        let mut files = vec![data_file_meta_with_path(
            "data.parquet",
            0,
            6,
            1,
            normal_path.metadata().unwrap().len() as i64,
            Some(vec!["id"]),
        )];
        for segment in 0..3 {
            let vector_name = format!("emb-{}.vector.parquet", segment + 1);
            let vector_path = bucket_dir.join(&vector_name);
            write_fixed_size_list_parquet(&vector_path, "embedding", 2, &vector_rows[segment]);
            files.push(data_file_meta_with_path(
                &vector_name,
                (segment * 2) as i64,
                2,
                1,
                vector_path.metadata().unwrap().len() as i64,
                Some(vec!["embedding"]),
            ));

            let blob_name = format!("payload-{}.blob", segment + 1);
            let blob_path = bucket_dir.join(&blob_name);
            write_blob_file(&blob_path, &blob_rows[segment]);
            files.push(data_file_meta_with_path(
                &blob_name,
                (segment * 2) as i64,
                2,
                1,
                blob_path.metadata().unwrap().len() as i64,
                Some(vec!["payload"]),
            ));
        }
        for file in &mut files {
            file.first_row_id = None;
            file.file_source = Some(0);
        }

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "rolled_dedicated_scan_t"),
            table_path,
            table_schema,
            None,
        );
        TableCommit::new(table.clone(), "rolled-dedicated-test".to_string())
            .commit(vec![CommitMessage::new(
                BinaryRowBuilder::new(0).build_serialized(),
                0,
                files,
            )])
            .await
            .unwrap();

        let mut builder = table.new_read_builder();
        builder.with_row_ranges(vec![RowRange::new(0, 0)]);
        let plan = builder.new_scan().plan().await.unwrap();
        let scan_stats = plan.stats().clone();
        let mut planned_files = plan
            .splits()
            .iter()
            .flat_map(|split| split.data_files())
            .map(|file| file.file_name.clone())
            .collect::<Vec<_>>();
        planned_files.sort();
        let expected_planned_files = vec![
            "data.parquet".to_string(),
            "emb-1.vector.parquet".to_string(),
            "payload-1.blob".to_string(),
        ];
        assert_eq!(planned_files, expected_planned_files);
        assert_eq!(scan_stats.manifest_entries_pruned_by_row_ranges, 4);
        assert_eq!(scan_stats.final_files, 3);

        let batches = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![1]);
        assert_fixed_size_list(&batches, "embedding", 2, &[Some(vec![1.0, 1.0])]);
        assert_eq!(
            collect_binary_values(&batches, "payload"),
            vec![Some(b"b1".to_vec())]
        );

        for field in ["embedding", "payload"] {
            let predicate = PredicateBuilder::new(table.schema().fields())
                .is_null(field)
                .unwrap();
            let mut predicate_builder = table.new_read_builder();
            predicate_builder.with_projection(&["id"]).unwrap();
            predicate_builder.with_filter(predicate);
            predicate_builder.with_row_ranges(vec![RowRange::new(0, 0)]);
            let predicate_plan = predicate_builder.new_scan().plan().await.unwrap();
            let predicate_batches = predicate_builder
                .new_read()
                .unwrap()
                .to_arrow(predicate_plan.splits())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert!(
                collect_int_values(&predicate_batches, "id").is_empty(),
                "predicate-only dedicated field '{field}' must not be treated as missing/null"
            );
        }

        let snapshot = table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .unwrap();
        let delta_plan = builder
            .new_scan()
            .plan_snapshot_delta(&snapshot)
            .await
            .unwrap();
        let mut delta_files = delta_plan
            .splits()
            .iter()
            .flat_map(|split| split.data_files())
            .map(|file| file.file_name.clone())
            .collect::<Vec<_>>();
        delta_files.sort();
        assert_eq!(delta_files, expected_planned_files);
    }

    #[tokio::test]
    async fn test_scan_and_read_null_fills_selected_dedicated_gap() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();
        fs::create_dir_all(tempdir.path().join("snapshot")).unwrap();
        fs::create_dir_all(tempdir.path().join("manifest")).unwrap();

        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3, 4, 5, 6])], None);

        let mut files = vec![
            data_file_meta_with_path(
                "data.parquet",
                0,
                6,
                1,
                normal_path.metadata().unwrap().len() as i64,
                Some(vec!["id"]),
            ),
            data_file_meta_with_path(
                "emb-left.vector.parquet",
                0,
                2,
                1,
                1,
                Some(vec!["embedding"]),
            ),
            data_file_meta_with_path(
                "emb-middle.vector.parquet",
                2,
                2,
                1,
                1,
                Some(vec!["embedding"]),
            ),
            data_file_meta_with_path(
                "emb-right.vector.parquet",
                4,
                2,
                1,
                1,
                Some(vec!["embedding"]),
            ),
            data_file_meta_with_path("payload-left.blob", 0, 2, 1, 1, Some(vec!["payload"])),
            data_file_meta_with_path("payload-middle.blob", 2, 2, 1, 1, Some(vec!["payload"])),
            data_file_meta_with_path("payload-right.blob", 4, 2, 1, 1, Some(vec!["payload"])),
        ];
        for file in &mut files {
            file.first_row_id = None;
            file.file_source = Some(0);
        }

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_float_type(2))
                .column("payload", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "missing_selected_dedicated_t"),
            table_path,
            table_schema,
            None,
        );
        let commit = TableCommit::new(table.clone(), "missing-selected-dedicated-test".to_string());
        commit
            .commit(vec![CommitMessage::new(
                BinaryRowBuilder::new(0).build_serialized(),
                0,
                files,
            )])
            .await
            .unwrap();
        let mut delete_middle =
            CommitMessage::new(BinaryRowBuilder::new(0).build_serialized(), 0, Vec::new());
        delete_middle.deleted_files = vec![
            data_file_meta_with_path(
                "emb-middle.vector.parquet",
                2,
                2,
                1,
                1,
                Some(vec!["embedding"]),
            ),
            data_file_meta_with_path("payload-middle.blob", 2, 2, 1, 1, Some(vec!["payload"])),
        ];
        for file in &mut delete_middle.deleted_files {
            file.file_source = Some(0);
        }
        commit.commit(vec![delete_middle]).await.unwrap();

        for (field, provider_kind) in [("embedding", "Vector"), ("payload", "Blob")] {
            let mut builder = table.new_read_builder();
            builder.with_projection(&["id", field]).unwrap();
            builder.with_row_ranges(vec![RowRange::new(2, 2)]);
            let plan = builder.new_scan().plan().await.unwrap();

            let mut stream = builder.new_read().unwrap().to_arrow(plan.splits()).unwrap();
            let batch = stream.try_next().await.unwrap().unwrap();
            assert_eq!(
                collect_int_values(std::slice::from_ref(&batch), "id"),
                vec![3]
            );
            let column = batch.column_by_name(field).unwrap();
            assert!(
                column.is_null(0),
                "missing {provider_kind} range should be null-filled"
            );
        }
    }

    #[tokio::test]
    async fn test_btree_hit_null_fills_missing_nullable_blob() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();
        fs::create_dir_all(tempdir.path().join("snapshot")).unwrap();
        fs::create_dir_all(tempdir.path().join("manifest")).unwrap();

        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", vec![1, 2, 3])], None);
        let mut normal_file = data_file_meta_with_path(
            "data.parquet",
            0,
            3,
            1,
            normal_path.metadata().unwrap().len() as i64,
            Some(vec!["id"]),
        );
        normal_file.first_row_id = None;
        normal_file.file_source = Some(0);

        let table = Table::new(
            FileIOBuilder::new("file").build().unwrap(),
            Identifier::new("default", "btree_missing_blob_t"),
            table_path,
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("payload", DataType::Blob(BlobType::new()))
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true")
                    .option("global-index.enabled", "true")
                    .option("sorted-index.records-per-range", "10")
                    .build()
                    .unwrap(),
            ),
            None,
        );
        TableCommit::new(table.clone(), "btree-missing-blob-test".to_string())
            .commit(vec![CommitMessage::new(
                BinaryRowBuilder::new(0).build_serialized(),
                0,
                vec![normal_file],
            )])
            .await
            .unwrap();
        table
            .new_global_index_build_builder()
            .with_index_column("id")
            .execute()
            .await
            .unwrap();

        let mut builder = table.new_read_builder();
        builder.with_projection(&["id", "payload"]).unwrap();
        builder.with_filter(
            PredicateBuilder::new(table.schema().fields())
                .equal("id", Datum::Int(2))
                .unwrap(),
        );
        let plan = builder.new_scan().plan().await.unwrap();
        assert_eq!(
            plan.splits()[0].row_ranges(),
            Some(&[RowRange::new(1, 1)][..])
        );

        let batches = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![2]);
        assert_eq!(collect_binary_values(&batches, "payload"), vec![None]);
    }

    #[tokio::test]
    async fn test_read_missing_vector_rows_respects_nullability_and_selected_ranges() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let normal_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&normal_path, vec![("id", (1..=7).collect())], None);
        let mut files = vec![data_file_meta_with_path(
            "data.parquet",
            0,
            7,
            1,
            normal_path.metadata().unwrap().len() as i64,
            Some(vec!["id"]),
        )];
        for first in [1, 4] {
            let name = format!("{first}.vector.parquet");
            let path = bucket_dir.join(&name);
            write_fixed_size_list_parquet(
                &path,
                "embedding",
                2,
                &[Some(vec![1.0, 2.0]), Some(vec![3.0, 4.0])],
            );
            files.push(data_file_meta_with_path(
                &name,
                first,
                2,
                1,
                path.metadata().unwrap().len() as i64,
                Some(vec!["embedding"]),
            ));
        }

        for nullable in [false, true] {
            let table_schema = TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column(
                        "embedding",
                        vector_float_type(2).copy_with_nullable(nullable).unwrap(),
                    )
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true")
                    .option("read.batch-size", "1")
                    .build()
                    .unwrap(),
            );
            let table = Table::new(
                FileIOBuilder::new("file").build().unwrap(),
                Identifier::new("default", "missing_vectors"),
                table_path.clone(),
                table_schema,
                None,
            );
            for (ranges, expected_ids) in [
                (None, vec![1, 2, 3, 4, 5, 6, 7]),
                (
                    Some(vec![RowRange::new(1, 2), RowRange::new(4, 5)]),
                    vec![2, 3, 5, 6],
                ),
                (
                    Some(vec![
                        RowRange::new(0, 0),
                        RowRange::new(3, 3),
                        RowRange::new(6, 6),
                    ]),
                    vec![1, 4, 7],
                ),
                (Some(vec![RowRange::new(7, 8)]), vec![]),
            ] {
                let mut split = DataSplitBuilder::new()
                    .with_snapshot(1)
                    .with_partition(BinaryRow::new(0))
                    .with_bucket(0)
                    .with_bucket_path(local_file_path(&bucket_dir))
                    .with_total_buckets(1)
                    .with_data_files(files.clone());
                if let Some(ranges) = ranges {
                    split = split.with_row_ranges(ranges);
                }
                let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
                let collected = match read.to_arrow(&[split.build().unwrap()]) {
                    Ok(stream) => stream.try_collect::<Vec<_>>().await,
                    Err(error) => Err(error),
                };
                if !nullable && expected_ids.iter().any(|id| [1, 4, 7].contains(id)) {
                    let error = collected.unwrap_err();
                    assert!(matches!(error, Error::DataInvalid { .. }));
                    assert!(error
                        .to_string()
                        .contains("Column 'embedding' is declared as non-nullable"));
                    continue;
                }
                let batches = collected.unwrap();
                assert_eq!(collect_int_values(&batches, "id"), expected_ids);
                for batch in batches {
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    let vectors = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<FixedSizeListArray>()
                        .unwrap();
                    assert_eq!(vectors.value_length(), 2);
                    for row in 0..batch.num_rows() {
                        let id = ids.value(row);
                        assert_eq!(vectors.is_null(row), [1, 4, 7].contains(&id));
                        if !vectors.is_null(row) {
                            let value = vectors.value(row);
                            let value = value
                                .as_any()
                                .downcast_ref::<arrow_array::Float32Array>()
                                .unwrap();
                            let expected = if [2, 5].contains(&id) {
                                [1.0, 2.0]
                            } else {
                                [3.0, 4.0]
                            };
                            assert_eq!(value.null_count(), 0);
                            assert_eq!(value.values().as_ref(), expected);
                        }
                    }
                }
            }
        }
    }

    fn resolved_info(field_ids: Vec<i32>) -> ResolvedFileInfo {
        ResolvedFileInfo {
            field_ids,
            data_fields: None,
            normalized_write_cols: None,
        }
    }

    fn blob_sequence_group_names(bunch: &BlobBunch) -> Vec<Vec<&str>> {
        bunch
            .sequence_groups()
            .map(|files| files.iter().map(|file| file.file_name.as_str()).collect())
            .collect()
    }

    #[test]
    fn shifted_deletion_vector_keeps_the_rows_of_the_file() {
        let deleted = [0u32, 5, 9, 10, 15, 19, 25];
        let context = DeletionVectorContext {
            first_row_id: 100,
            deletion_vector: Arc::new(DeletionVector::from_bitmap(deleted.into_iter().collect())),
        };
        let local = |first_row_id: i64, row_count: i64| {
            shifted_deletion_vector_for_file(
                &data_file("f", first_row_id, row_count, 1, None),
                Some(&context),
            )
            .unwrap()
            .map(|dv| dv.iter().collect::<Vec<_>>())
        };
        assert_eq!(
            local(100, 30),
            Some(deleted.iter().map(|&p| p as u64).collect())
        );
        assert_eq!(local(110, 10), Some(vec![0, 5, 9]));
        assert_eq!(local(111, 9), Some(vec![4, 8]));
        assert_eq!(local(95, 10), Some(vec![5]));
        assert_eq!(local(120, 5), None);
        assert_eq!(local(126, 10), None);
        assert_eq!(local(80, 10), None);
        assert_eq!(local(110, 0), None);
    }

    fn data_file(
        file_name: &str,
        first_row_id: i64,
        row_count: i64,
        max_sequence_number: i64,
        write_cols: Option<Vec<&str>>,
    ) -> DataFileMeta {
        DataFileMeta {
            file_name: file_name.to_string(),
            file_size: 0,
            row_count,
            min_key: Vec::new(),
            max_key: Vec::new(),
            key_stats: BinaryTableStats::new(Vec::new(), Vec::new(), Vec::new()),
            value_stats: BinaryTableStats::new(Vec::new(), Vec::new(), Vec::new()),
            min_sequence_number: 0,
            max_sequence_number,
            schema_id: 0,
            level: 0,
            extra_files: Vec::new(),
            creation_time: None,
            delete_row_count: None,
            embedded_index: None,
            file_source: None,
            value_stats_cols: None,
            external_path: None,
            first_row_id: Some(first_row_id),
            write_cols: write_cols.map(|cols| cols.into_iter().map(str::to_string).collect()),
            column_max_sequence_numbers: None,
        }
    }

    pub(super) fn data_file_meta_with_path(
        file_name: &str,
        first_row_id: i64,
        row_count: i64,
        max_sequence_number: i64,
        file_size: i64,
        write_cols: Option<Vec<&str>>,
    ) -> DataFileMeta {
        let mut file = data_file(
            file_name,
            first_row_id,
            row_count,
            max_sequence_number,
            write_cols,
        );
        file.file_size = file_size;
        file
    }

    async fn write_schema_file(table: &Table, schema: &TableSchema) {
        let path = table.schema_manager().schema_path(schema.id());
        let dir = path.rsplit_once('/').map(|(dir, _)| dir).unwrap();
        table.file_io().mkdirs(dir).await.unwrap();
        let json = serde_json::to_vec(schema).unwrap();
        table
            .file_io()
            .new_output(&path)
            .unwrap()
            .write(Bytes::from(json))
            .await
            .unwrap();
    }

    async fn write_test_deletion_file(
        file_io: &crate::io::FileIO,
        path: &str,
        deleted_rows: &[u32],
    ) -> DeletionFile {
        let mut bitmap = RoaringBitmap::new();
        for row in deleted_rows {
            bitmap.insert(*row);
        }
        let bytes = DeletionVector::from_bitmap(bitmap)
            .serialize_to_bytes()
            .unwrap();
        let bitmap_length = i32::from_be_bytes(bytes[0..4].try_into().unwrap());
        file_io
            .new_output(path)
            .unwrap()
            .write(Bytes::from(bytes))
            .await
            .unwrap();

        DeletionFile::new(
            path.to_string(),
            0,
            bitmap_length as i64,
            Some(deleted_rows.len() as i64),
        )
    }

    fn copy_blob_fixture(name: &str, destination: &Path) {
        let source = blob_fixture_path(name);
        fs::copy(&source, destination).unwrap_or_else(|e| {
            panic!("Failed to copy blob fixture {source:?} -> {destination:?}: {e}")
        });
    }

    fn blob_fixture_path(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("testdata/blob/{name}"))
    }

    fn collect_int_values(batches: &[RecordBatch], column_name: &str) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                let idx = batch.schema().index_of(column_name).unwrap();
                let array = batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                (0..array.len())
                    .map(|row| array.value(row))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn collect_long_values(batches: &[RecordBatch], column_name: &str) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                let idx = batch.schema().index_of(column_name).unwrap();
                let array = batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                (0..array.len())
                    .map(|row| array.value(row))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn collect_binary_values(batches: &[RecordBatch], column_name: &str) -> Vec<Option<Vec<u8>>> {
        batches
            .iter()
            .flat_map(|batch| {
                let idx = batch.schema().index_of(column_name).unwrap();
                let array = batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .unwrap();
                (0..array.len())
                    .map(|row| (!array.is_null(row)).then(|| array.value(row).to_vec()))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn collect_blob_array_values(
        batches: &[RecordBatch],
        column_name: &str,
    ) -> Vec<Option<Vec<Option<Vec<u8>>>>> {
        batches
            .iter()
            .flat_map(|batch| {
                let idx = batch.schema().index_of(column_name).unwrap();
                let array = batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .unwrap();
                (0..array.len())
                    .map(|row| {
                        if array.is_null(row) {
                            return None;
                        }
                        let values = array.value(row);
                        let values = values.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
                        Some(
                            (0..values.len())
                                .map(|idx| {
                                    (!values.is_null(idx)).then(|| values.value(idx).to_vec())
                                })
                                .collect(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    fn build_blob_array_payload(elements: &[Option<&[u8]>]) -> Vec<u8> {
        const ARRAY_MAGIC_NUMBER: i32 = 1094861634;
        const ARRAY_VERSION: u8 = 1;

        let lengths = elements
            .iter()
            .map(|element| element.map_or(-1, |bytes| bytes.len() as i64))
            .collect::<Vec<_>>();
        let index = blob_test_utils::encode_delta_varints(&lengths);
        let mut payload = Vec::new();
        payload.extend_from_slice(&ARRAY_MAGIC_NUMBER.to_le_bytes());
        payload.push(ARRAY_VERSION);
        payload.extend_from_slice(&(elements.len() as i32).to_le_bytes());
        for bytes in elements.iter().flatten() {
            payload.extend_from_slice(bytes);
        }
        payload.extend_from_slice(&index);
        payload.extend_from_slice(&(index.len() as i32).to_le_bytes());
        payload
    }

    fn two_col_evolution_table(table_path: String) -> Table {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        Table::new(
            file_io,
            Identifier::new("default", "resid_t"),
            table_path,
            table_schema,
            None,
        )
    }

    /// A positional `.row` file must be decoded with its physical `write_cols`,
    /// not the full table schema. With BLOB first in the table schema, decoding
    /// an id-only file as `[payload, id]` reads the id bytes as a BLOB offset and
    /// either corrupts alignment or runs past the row payload.
    #[tokio::test]
    async fn test_raw_row_file_uses_write_cols_when_blob_precedes_projection() {
        use crate::arrow::format::create_format_writer;

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/raw-row-write-cols";
        let bucket_path = format!("{table_path}/bucket-0");
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("payload", DataType::Blob(BlobType::new()))
                .column("id", DataType::Int(IntType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let id_field = table_schema.fields()[1].clone();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "raw_row_write_cols_t"),
            table_path.to_string(),
            table_schema,
            None,
        );

        let row_schema =
            crate::arrow::build_target_arrow_schema(std::slice::from_ref(&id_field)).unwrap();
        let batch = RecordBatch::try_new(
            row_schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2]))],
        )
        .unwrap();
        let output = file_io
            .new_output(&format!("{bucket_path}/data.row"))
            .unwrap();
        let mut writer = create_format_writer(&output, row_schema, "zstd", 1, None, None, None)
            .await
            .unwrap();
        writer.write(&batch).await.unwrap();
        let file_size = writer.close().await.unwrap().file_size as i64;

        let mut file_meta = data_file("data.row", 0, 2, 1, Some(vec!["id"]));
        file_meta.file_size = file_size;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(bucket_path)
            .with_total_buckets(1)
            .with_data_files(vec![file_meta])
            .build()
            .unwrap();

        let batches = TableRead::new(&table, vec![id_field], Vec::new())
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2]);
    }

    /// Raw-convertible branch: a leaf predicate is applied exactly through the
    /// public ReadBuilder -> TableRead -> to_arrow path.
    #[tokio::test]
    async fn test_evolution_read_applies_leaf_predicate_exactly_raw_branch() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(
            &parquet_path,
            vec![("id", vec![1, 2, 3, 4]), ("value", vec![5, 20, 30, 40])],
            None,
        );

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "data.parquet",
                0,
                4,
                1,
                parquet_path.metadata().unwrap().len() as i64,
                Some(vec!["id", "value"]),
            )])
            .build()
            .unwrap();

        let pb = PredicateBuilder::new(table.schema().fields());
        let predicate = pb.greater_than("value", Datum::Int(15)).unwrap();

        let mut builder = table.new_read_builder();
        builder.with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![2, 3, 4]);
        assert_eq!(collect_int_values(&batches, "value"), vec![20, 30, 40]);

        builder.with_limit(1);
        let limited = builder
            .new_read()
            .unwrap()
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&limited, "id"), vec![2]);
    }

    /// Multiple non-overlapping, single-file row-id segments may share one
    /// raw-convertible split. Each file can still receive the predicate
    /// independently because no column-wise merge is required.
    #[tokio::test]
    async fn test_evolution_read_pushes_predicate_to_single_file_row_id_segments() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let first_path = bucket_dir.join("first.parquet");
        write_int_parquet_file(
            &first_path,
            vec![("id", vec![1, 2]), ("value", vec![5, 20])],
            None,
        );
        let second_path = bucket_dir.join("second.parquet");
        write_int_parquet_file(
            &second_path,
            vec![("id", vec![3, 4]), ("value", vec![30, 10])],
            None,
        );

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "first.parquet",
                    0,
                    2,
                    1,
                    first_path.metadata().unwrap().len() as i64,
                    Some(vec!["id", "value"]),
                ),
                data_file_meta_with_path(
                    "second.parquet",
                    2,
                    2,
                    1,
                    second_path.metadata().unwrap().len() as i64,
                    Some(vec!["id", "value"]),
                ),
            ])
            .build()
            .unwrap();

        let predicate = PredicateBuilder::new(table.schema().fields())
            .greater_or_equal("value", Datum::Int(20))
            .unwrap();
        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(predicate);
        let batches = builder
            .new_read()
            .unwrap()
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![2, 3]);
    }

    /// Raw-convertible branch: a compound `Or` predicate referencing a
    /// NON-projected column filters exactly, and the widened predicate column
    /// does not leak into the output schema.
    #[tokio::test]
    async fn test_evolution_read_applies_or_predicate_no_projection_leak() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(
            &parquet_path,
            vec![("id", vec![1, 2, 3, 4]), ("value", vec![5, 20, 30, 40])],
            None,
        );

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "data.parquet",
                0,
                4,
                1,
                parquet_path.metadata().unwrap().len() as i64,
                Some(vec!["id", "value"]),
            )])
            .build()
            .unwrap();

        // id = 1 OR value = 40 -> rows {id=1} and {id=4}.
        let pb = PredicateBuilder::new(table.schema().fields());
        let predicate = Predicate::or(vec![
            pb.equal("id", Datum::Int(1)).unwrap(),
            pb.equal("value", Datum::Int(40)).unwrap(),
        ]);

        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 4]);
        // Widened predicate column `value` must NOT leak into the output.
        for batch in &batches {
            let schema = batch.schema();
            let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, vec!["id"]);
        }
    }

    /// Column-merge branch: predicate on a column from file B while projecting
    /// only the column from file A. Exact rows, no schema leak.
    #[tokio::test]
    async fn test_evolution_read_merge_branch_cross_file_predicate() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        // Two partial-column files covering the SAME rows 0..4 -> merge branch.
        let id_path = bucket_dir.join("id.parquet");
        write_int_parquet_file(&id_path, vec![("id", vec![1, 2, 3, 4])], None);
        let value_path = bucket_dir.join("value.parquet");
        write_int_parquet_file(&value_path, vec![("value", vec![5, 20, 30, 40])], None);

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "id.parquet",
                    0,
                    4,
                    1,
                    id_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "value.parquet",
                    0,
                    4,
                    2,
                    value_path.metadata().unwrap().len() as i64,
                    Some(vec!["value"]),
                ),
            ])
            .build()
            .unwrap();

        let pb = PredicateBuilder::new(table.schema().fields());
        let predicate = pb.equal("value", Datum::Int(20)).unwrap();

        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![2]);
        for batch in &batches {
            let schema = batch.schema();
            let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(names, vec!["id"]);
        }
    }

    #[tokio::test]
    async fn test_evolution_multi_source_merge_preserves_memory_admission() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let id_path = bucket_dir.join("id.parquet");
        write_int_parquet_file(&id_path, vec![("id", vec![1, 2, 3, 4])], Some(2));
        let value_path = bucket_dir.join("value.parquet");
        write_int_parquet_file(&value_path, vec![("value", vec![10, 20, 30, 40])], Some(2));

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "id.parquet",
                    0,
                    4,
                    1,
                    id_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "value.parquet",
                    0,
                    4,
                    2,
                    value_path.metadata().unwrap().len() as i64,
                    Some(vec!["value"]),
                ),
            ])
            .build()
            .unwrap();

        for limit in [None, Some(0), Some(1024 * 1024)] {
            let resources = limit.map(|limit| {
                crate::resource::ResourceContext::builder()
                    .memory_limit(limit)
                    .build()
                    .unwrap()
            });
            let mut builder = table.new_read_builder();
            builder.with_parquet_read_budget(Arc::new(ReadBudget::new(2, 1).unwrap()));
            if let Some(resources) = &resources {
                builder.with_resources(resources.clone());
            }
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                builder
                    .new_read()
                    .unwrap()
                    .to_arrow(std::slice::from_ref(&split))
                    .unwrap()
                    .try_collect::<Vec<_>>(),
            )
            .await
            .expect("column merges must not wait on shared prefetch permits");

            if limit == Some(0) {
                assert!(matches!(result, Err(Error::ResourceExhausted { .. })));
            } else {
                let batches = result.unwrap();
                assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 3, 4]);
                assert_eq!(collect_int_values(&batches, "value"), vec![10, 20, 30, 40]);
                if let Some(resources) = &resources {
                    let peak = resources.metrics().peak_reserved_memory_bytes;
                    assert!(peak > 0 && peak <= limit.unwrap());
                }
            }
            if let Some(resources) = &resources {
                assert_eq!(resources.metrics().reserved_memory_bytes, 0);
            }
        }
    }

    #[tokio::test]
    async fn test_evolution_input_decode_honors_read_batch_size_on_all_file_paths() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let raw_path = bucket_dir.join("raw.parquet");
        write_int_parquet_file(
            &raw_path,
            vec![
                ("id", vec![1, 2, 3, 4, 5]),
                ("value", vec![10, 20, 30, 40, 50]),
            ],
            None,
        );
        let id_path = bucket_dir.join("id.parquet");
        write_int_parquet_file(&id_path, vec![("id", vec![6, 7, 8, 9, 10])], None);
        let value_path = bucket_dir.join("value.parquet");
        write_int_parquet_file(
            &value_path,
            vec![("value", vec![60, 70, 80, 90, 100])],
            None,
        );

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .option("read.batch-size", "2")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "evolution_batch_size_t"),
            table_path,
            table_schema,
            None,
        );

        let raw_split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "raw.parquet",
                0,
                5,
                1,
                raw_path.metadata().unwrap().len() as i64,
                Some(vec!["id", "value"]),
            )])
            .build()
            .unwrap();
        let merge_split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "id.parquet",
                    5,
                    5,
                    1,
                    id_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "value.parquet",
                    5,
                    5,
                    2,
                    value_path.metadata().unwrap().len() as i64,
                    Some(vec!["value"]),
                ),
            ])
            .build()
            .unwrap();

        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let batches = read
            .to_arrow(&[raw_split.clone(), merge_split.clone()])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![2, 2, 1, 2, 2, 1]
        );
        assert_eq!(
            collect_int_values(&batches, "id"),
            vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10]
        );

        for (limit, expected) in [(0, vec![]), (1, vec![1]), (6, vec![1, 2, 3, 4, 5, 6])] {
            let mut builder = table.new_read_builder();
            builder.with_limit(limit);
            let limited = builder
                .new_read()
                .unwrap()
                .to_arrow(&[raw_split.clone(), merge_split.clone()])
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(collect_int_values(&limited, "id"), expected);
            assert!(limited.iter().all(|batch| batch.num_rows() <= 2));
        }
    }

    /// _ROW_ID + predicate, raw branch: surviving rows keep their ORIGINAL row
    /// ids (ids are attached before the residual filter), not renumbered ones.
    #[tokio::test]
    async fn test_evolution_read_row_id_with_predicate_raw_branch() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "data.parquet",
                100,
                4,
                1,
                parquet_path.metadata().unwrap().len() as i64,
                Some(vec!["id"]),
            )])
            .build()
            .unwrap();

        let pb = PredicateBuilder::new(table.schema().fields());
        let predicate = pb.greater_or_equal("id", Datum::Int(3)).unwrap();

        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id", crate::spec::ROW_ID_FIELD_NAME])
            .unwrap()
            .with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![3, 4]);
        // Original ids 102, 103 — NOT renumbered to 100, 101.
        assert_eq!(
            collect_long_values(&batches, crate::spec::ROW_ID_FIELD_NAME),
            vec![102, 103]
        );
    }

    #[tokio::test]
    async fn test_evolution_read_applies_row_id_residual_to_the_row_ids() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "data.parquet",
                100,
                4,
                1,
                parquet_path.metadata().unwrap().len() as i64,
                Some(vec!["id"]),
            )])
            .build()
            .unwrap();

        let predicate = crate::spec::row_id_leaf(
            crate::spec::PredicateOperator::NotEq,
            vec![Datum::Long(102)],
        );

        let mut builder = table.new_read_builder();
        builder.with_projection(&["id"]).unwrap();
        builder.with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![1, 2, 4]);
        assert_eq!(batches[0].num_columns(), 1);
    }

    #[test]
    fn test_row_id_filter_is_not_blob_dependent() {
        let table_fields = vec![
            DataField::new(0, "payload".to_string(), DataType::Blob(BlobType::new())),
            DataField::new(1, "v".to_string(), DataType::Int(IntType::new())),
        ];
        let blob_fields: HashSet<String> = ["payload".to_string()].into_iter().collect();
        let row_id = crate::spec::row_id_leaf(
            crate::spec::PredicateOperator::Between,
            vec![Datum::Long(10), Datum::Long(20)],
        );

        assert!(!predicate_references_any_field(
            &row_id,
            &blob_fields,
            &table_fields
        ));
        let on_blob = PredicateBuilder::new(&table_fields)
            .is_null("payload")
            .unwrap();
        assert!(predicate_references_any_field(
            &on_blob,
            &blob_fields,
            &table_fields
        ));
    }

    #[tokio::test]
    async fn test_evolution_read_enforces_a_row_id_leaf_nested_in_a_disjunction() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();
        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "data.parquet",
                100,
                4,
                1,
                parquet_path.metadata().unwrap().len() as i64,
                Some(vec!["id"]),
            )])
            .build()
            .unwrap();

        let pb = PredicateBuilder::new(table.schema().fields());
        let mut builder = table.new_read_builder();
        builder.with_projection(&["id"]).unwrap();
        let rid = |op, v| crate::spec::row_id_leaf(op, vec![Datum::Long(v)]);
        builder.with_filter(Predicate::and(vec![
            rid(crate::spec::PredicateOperator::GtEq, 100),
            Predicate::or(vec![
                Predicate::and(vec![
                    rid(crate::spec::PredicateOperator::Eq, 999),
                    pb.equal("id", Datum::Int(2)).unwrap(),
                ]),
                pb.equal("id", Datum::Int(4)).unwrap(),
            ]),
        ]));
        let batches = builder
            .new_read()
            .unwrap()
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![4]);
    }

    #[tokio::test]
    async fn test_row_id_filter_without_data_evolution_is_rejected() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();
        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2, 3, 4])], None);

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "plain_t"),
            table_path,
            table_schema,
            None,
        );
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "data.parquet",
                100,
                4,
                1,
                parquet_path.metadata().unwrap().len() as i64,
                Some(vec!["id"]),
            )])
            .build()
            .unwrap();

        let predicate = crate::spec::row_id_leaf(
            crate::spec::PredicateOperator::NotEq,
            vec![Datum::Long(102)],
        );
        let mut builder = table.new_read_builder();
        builder.with_projection(&["id"]).unwrap();
        builder.with_filter(predicate);
        let err = builder
            .new_read()
            .unwrap()
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();

        assert!(
            matches!(&err, crate::Error::Unsupported { message } if message.contains("_ROW_ID")),
            "unexpected error: {err:?}"
        );
    }

    /// _ROW_ID + predicate, merge branch: same guarantee across a column merge.
    #[tokio::test]
    async fn test_evolution_read_row_id_with_predicate_merge_branch() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let id_path = bucket_dir.join("id.parquet");
        write_int_parquet_file(&id_path, vec![("id", vec![1, 2, 3, 4])], None);
        let value_path = bucket_dir.join("value.parquet");
        write_int_parquet_file(&value_path, vec![("value", vec![5, 20, 30, 40])], None);

        let table = two_col_evolution_table(table_path);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "id.parquet",
                    100,
                    4,
                    1,
                    id_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "value.parquet",
                    100,
                    4,
                    2,
                    value_path.metadata().unwrap().len() as i64,
                    Some(vec!["value"]),
                ),
            ])
            .build()
            .unwrap();

        let pb = PredicateBuilder::new(table.schema().fields());
        let predicate = pb.equal("value", Datum::Int(40)).unwrap();

        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id", crate::spec::ROW_ID_FIELD_NAME])
            .unwrap()
            .with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_values(&batches, "id"), vec![4]);
        assert_eq!(
            collect_long_values(&batches, crate::spec::ROW_ID_FIELD_NAME),
            vec![103]
        );
    }

    /// A predicate on a column that one file group lacks (null-filled):
    /// comparisons drop those rows, IS NULL keeps exactly them.
    #[tokio::test]
    async fn test_evolution_read_null_filled_predicate_column_semantics() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        // Split 1 (merge group, rows 0-1): id + value.
        let id_path = bucket_dir.join("id.parquet");
        write_int_parquet_file(&id_path, vec![("id", vec![1, 2])], None);
        let value_path = bucket_dir.join("value.parquet");
        write_int_parquet_file(&value_path, vec![("value", vec![10, 20])], None);
        // Split 2 (raw, rows 2-3): id only -> value null-filled on read.
        let old_path = bucket_dir.join("old.parquet");
        write_int_parquet_file(&old_path, vec![("id", vec![3, 4])], None);

        let table = two_col_evolution_table(table_path);
        let split_merged = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![
                data_file_meta_with_path(
                    "id.parquet",
                    0,
                    2,
                    1,
                    id_path.metadata().unwrap().len() as i64,
                    Some(vec!["id"]),
                ),
                data_file_meta_with_path(
                    "value.parquet",
                    0,
                    2,
                    2,
                    value_path.metadata().unwrap().len() as i64,
                    Some(vec!["value"]),
                ),
            ])
            .build()
            .unwrap();
        let split_raw = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file_meta_with_path(
                "old.parquet",
                2,
                2,
                1,
                old_path.metadata().unwrap().len() as i64,
                Some(vec!["id"]),
            )])
            .build()
            .unwrap();
        let splits = [split_merged, split_raw];

        let pb = PredicateBuilder::new(table.schema().fields());

        // Comparison: value = 10 matches only row {id=1}; null-filled rows drop.
        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(pb.equal("value", Datum::Int(10)).unwrap());
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&splits)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![1]);

        // IS NULL: keeps exactly the null-filled rows {id=3, id=4}.
        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(pb.is_null("value").unwrap());
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&splits)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(collect_int_values(&batches, "id"), vec![3, 4]);
    }
}
