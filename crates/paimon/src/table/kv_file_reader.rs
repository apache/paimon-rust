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

//! Key-value file reader for primary-key tables using sort-merge with LoserTree.
//!
//! Data files with disjoint key ranges are concatenated into sorted runs. The
//! runs are merged by primary key using a LoserTree, and rows with the same key
//! are deduplicated by keeping the one with the highest `_SEQUENCE_NUMBER`.
//! Non-primary-key predicate conjuncts are enforced by an exact post-merge
//! residual filter; only primary-key conjuncts are pushed below the merge.
//!
//! Reference: Java Paimon `SortMergeReaderWithMinHeap`.

use super::data_file_reader::{file_index_selection_to_local_ranges, DataFileReader};
use super::sort_merge::{
    reduces_singletons, schema_with_level, with_level, AggregateMergeFunction,
    DeduplicateMergeFunction, FirstRowMergeFunction, LookupMergeFunction, MergeFunction,
    PartialUpdateMergeFunction, QueryReducerMergeFunction, SortMergeReaderBuilder,
    CHANGELOG_BATCH_METADATA_KEY,
};
use super::sparse_update::{storage_field, SparseUpdateMergeFunction};
use crate::arrow::format::MosaicPrefetchOptions;
use crate::arrow::shredding::variant::assemble_variant_extraction_array;
use crate::arrow::ReadBudget;
use crate::deletion_vector::DeletionVectorFactory;
use crate::file_index::evaluator::evaluate_file_index;
use crate::file_index::file_index_result::FileIndexResult;
use crate::io::FileIO;
use crate::spec::{
    is_variant_extraction_row, BigIntType, CoreOptions, DataField, DataFileMeta,
    DataType as PaimonDataType, MergeEngine, PartialUpdateConfig, Predicate, RowKind, TinyIntType,
    KEY_FIELD_ID_START, SEQUENCE_NUMBER_FIELD_ID, SEQUENCE_NUMBER_FIELD_NAME,
    SPARSE_UPDATE_FIELD_ID, VALUE_KIND_FIELD_ID, VALUE_KIND_FIELD_NAME,
};
use crate::table::schema_manager::SchemaManager;
use crate::table::ArrowRecordBatchStream;
use crate::{DataSplit, DeletionFile, Error};
use arrow_array::{Array, BooleanArray, Int8Array, RecordBatch, RecordBatchOptions};

use async_stream::try_stream;
use futures::StreamExt;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Reads primary-key table data files using sort-merge deduplication.
pub(crate) struct KeyValueFileReader {
    file_io: FileIO,
    config: KeyValueReadConfig,
    /// PK-only conjuncts pushed down to the per-file readers before merge.
    /// Non-PK conjuncts must not run pre-merge (they can change which version
    /// of a key survives); they are enforced by the post-merge residual
    /// filter using the full `config.predicates` instead.
    pushdown_predicates: Vec<Predicate>,
    include_file_levels: bool,
    retain_sort_keys: bool,
    lookup: Option<Arc<dyn super::sort_merge::LookupProvider>>,
    #[cfg(test)]
    input_batch_sizes: Option<std::sync::Arc<std::sync::Mutex<Vec<usize>>>>,
}

/// Configuration for [`KeyValueFileReader`], grouping table schema and
/// key/predicate parameters.
pub(crate) struct KeyValueReadConfig {
    pub table_name: String,
    pub table_options: HashMap<String, String>,
    pub schema_manager: SchemaManager,
    pub table_schema_id: i64,
    pub table_fields: Vec<DataField>,
    pub partition_fields: Vec<DataField>,
    pub read_type: Vec<DataField>,
    pub predicates: Vec<Predicate>,
    /// Physical key fields exclude partition columns for sort-merge.
    pub primary_keys: Vec<String>,
    /// Full table keys also protect partition-PK fields from aggregation.
    pub table_primary_keys: Vec<String>,
    pub delete_not_null_fields: Option<HashSet<String>>,
    pub merge_engine: MergeEngine,
    pub sequence_fields: Vec<String>,
    pub read_batch_size: usize,
    /// Merge files from all supplied splits into one globally key-sorted stream.
    pub merge_splits: bool,
    /// Optional cap on sorted-run inputs merged concurrently by one LoserTree.
    /// This limits merge fan-in, not files: files within a run are opened serially.
    pub max_merge_input_streams: Option<usize>,
    /// Scan-shared Parquet concurrency and projected-byte budget.
    pub parquet_read_budget: Option<Arc<ReadBudget>>,
    /// Per-file Mosaic row-group prefetch settings.
    pub mosaic_prefetch: MosaicPrefetchOptions,
}

/// Keep only the conjuncts of `predicates` that reference primary-key columns,
/// preserving table-schema field indices. Mixed `AND`s keep their PK children;
/// `OR`/`NOT` require every child to be PK-only (see
/// [`Predicate::project_field_index_inclusive`]).
///
/// Used for pre-merge pushdown in [`KeyValueFileReader`] and for per-file
/// stats pruning of primary-key tables in scan planning: a key's versions all
/// share the key columns, so key conjuncts can never drop one version of a
/// key while keeping another — non-key conjuncts can, which corrupts merge.
pub(super) fn retain_primary_key_conjuncts(
    predicates: &[Predicate],
    table_fields: &[DataField],
    primary_keys: &[String],
) -> Vec<Predicate> {
    let pk_set: std::collections::HashSet<&str> = primary_keys.iter().map(|s| s.as_str()).collect();
    let mapping: Vec<Option<usize>> = table_fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            if pk_set.contains(f.name()) {
                Some(i)
            } else {
                None
            }
        })
        .collect();
    predicates
        .iter()
        .filter_map(|p| p.project_field_index_inclusive(&mapping))
        .collect()
}

fn contains_variant_extraction(field: &DataField) -> bool {
    crate::spec::is_variant_extraction_row_type(field.data_type())
        || matches!(field.data_type(), PaimonDataType::Row(row) if row.fields().iter().any(contains_variant_extraction))
}

fn widen_partial_update_sequence_group_fields(
    merge_engine: MergeEngine,
    table_options: &HashMap<String, String>,
    table_fields: &[DataField],
    primary_keys: &[String],
    mut user_fields: Vec<DataField>,
) -> crate::Result<Vec<DataField>> {
    if merge_engine != MergeEngine::PartialUpdate {
        return Ok(user_fields);
    }

    let projected_fields = user_fields
        .iter()
        .map(|field| field.name().to_string())
        .collect::<Vec<_>>();
    let required_fields = PartialUpdateConfig::new(table_options).required_sequence_fields(
        table_fields,
        primary_keys,
        &projected_fields,
    )?;
    for field_name in required_fields {
        if user_fields.iter().any(|field| field.name() == field_name) {
            continue;
        }
        let field = table_fields
            .iter()
            .find(|field| field.name() == field_name)
            .cloned()
            .ok_or_else(|| Error::UnexpectedError {
                message: format!(
                    "Partial-update sequence field '{field_name}' not found in table schema"
                ),
                source: None,
            })?;
        user_fields.push(field);
    }
    Ok(user_fields)
}

fn ensure_merge_input_limit(input_stream_count: usize, limit: Option<usize>) -> crate::Result<()> {
    if let Some(limit) = limit {
        if input_stream_count <= limit {
            return Ok(());
        }
        return Err(Error::Unsupported {
            message: format!(
                "KeyValueFileReader refuses to merge {input_stream_count} overlapping sorted-run input streams in one sort-merge group; maximum is {limit}. Compact the table before reading this highly fragmented group"
            ),
        });
    }
    Ok(())
}

/// Handles retract rows of an unmerged single run the way the merge path
/// handles a lone version of a key: first-row without `ignore-delete` rejects
/// them, otherwise they are omitted.
fn drop_lone_retracts(
    batch: RecordBatch,
    value_kind_index: usize,
    reject: bool,
) -> crate::Result<RecordBatch> {
    // The merge cursor reads a missing or NULL `_VALUE_KIND` as INSERT.
    let Some(kinds) = batch
        .column(value_kind_index)
        .as_any()
        .downcast_ref::<Int8Array>()
    else {
        return Ok(batch);
    };
    if kinds.null_count() == 0 && kinds.values().iter().all(|&kind| kind == 0 || kind == 2) {
        return Ok(batch);
    }
    let mut keep = Vec::with_capacity(kinds.len());
    for kind in kinds.iter() {
        let is_add = RowKind::from_value(kind.unwrap_or(0))?.is_add();
        if !is_add && reject {
            return Err(Error::Unsupported {
                message: "merge-engine=first-row does not support DELETE or UPDATE_BEFORE rows; set ignore-delete=true to ignore them".to_string(),
            });
        }
        keep.push(is_add);
    }
    arrow_select::filter::filter_record_batch(&batch, &BooleanArray::from(keep)).map_err(|e| {
        Error::DataInvalid {
            message: format!("Failed to drop retract rows: {e}"),
            source: Some(Box::new(e)),
        }
    })
}

/// Whether `batch` repeats a primary key, either in two adjacent rows or in its
/// first row and the last row of `previous`. A key type the comparison kernel
/// does not support counts as repeated, so the caller merges.
fn repeats_a_key(
    previous: Option<&RecordBatch>,
    batch: &RecordBatch,
    key_indices: &[usize],
) -> bool {
    let rows = batch.num_rows();
    if rows == 0 {
        return false;
    }
    let previous = previous.filter(|previous| previous.num_rows() > 0);
    let mut at_boundary = previous.is_some();
    let mut adjacent: Option<BooleanArray> = None;
    for &index in key_indices {
        let column = batch.column(index);
        if let Some(previous) = previous.filter(|_| at_boundary) {
            let last = previous.column(index).slice(previous.num_rows() - 1, 1);
            match arrow_ord::cmp::not_distinct(&last, &column.slice(0, 1)) {
                Ok(equal) => at_boundary = equal.true_count() == 1,
                Err(_) => return true,
            }
        }
        if rows > 1 {
            let Ok(equal) = arrow_ord::cmp::not_distinct(
                &column.slice(0, rows - 1),
                &column.slice(1, rows - 1),
            ) else {
                return true;
            };
            adjacent = Some(match adjacent {
                None => equal,
                Some(so_far) => match arrow_arith::boolean::and(&so_far, &equal) {
                    Ok(both) => both,
                    Err(_) => return true,
                },
            });
        }
    }
    at_boundary || adjacent.is_some_and(|equal| equal.true_count() > 0)
}

/// Java's `KeyValueFieldsExtractor` builds the physical file layout from the
/// schema that wrote the file, including its historical key names and types.
pub(super) fn key_value_fields_extractor(
    table_fields: &[DataField],
    primary_keys: &[String],
    sparse_update: bool,
) -> impl Fn(&[DataField]) -> crate::Result<Vec<DataField>> + Send + Sync + 'static {
    let key_ids = primary_keys
        .iter()
        .map(|name| {
            table_fields
                .iter()
                .find(|field| field.name() == name)
                .map(DataField::id)
        })
        .collect::<Option<Vec<_>>>();
    move |file_fields| {
        let key_ids = key_ids.as_ref().ok_or_else(|| Error::DataInvalid {
            message: "KV key field is absent from the table schema".to_string(),
            source: None,
        })?;
        let names = key_ids
            .iter()
            .map(|id| {
                file_fields
                    .iter()
                    .find(|field| field.id() == *id)
                    .map(|field| field.name().to_string())
                    .ok_or_else(|| Error::DataInvalid {
                        message: format!("KV key field id {id} is absent from the file schema"),
                        source: None,
                    })
            })
            .collect::<crate::Result<Vec<_>>>()?;
        key_value_data_schema_fields(file_fields, &names, sparse_update)
    }
}

pub(super) fn use_kv_value_fields(
    fields: &mut [DataField],
    required: Option<&HashSet<String>>,
) -> crate::Result<()> {
    if let Some(required) = required {
        for field in fields {
            if !field.data_type().is_nullable() && !required.contains(field.name()) {
                *field = field
                    .clone()
                    .with_data_type(field.data_type().copy_with_nullable(true)?);
            }
        }
    }
    Ok(())
}

fn ltz_field_ids(fields: &[DataField]) -> impl Iterator<Item = i32> + '_ {
    fields
        .iter()
        .filter(|field| field.data_type().contains_ltz())
        .map(DataField::id)
}

fn stored_key_field(field: &DataField) -> DataField {
    field
        .clone()
        .with_name(format!("_KEY_{}", field.name()))
        .with_id(field.id() + KEY_FIELD_ID_START)
}

/// ORC and other formats can present the same stored instant differently.
pub(super) fn storage_primary_keys<'a>(
    fields: &[DataField],
    keys: &'a [String],
    options: CoreOptions<'_>,
) -> std::borrow::Cow<'a, [String]> {
    if options.orc_legacy_ltz_zone().is_none() {
        return std::borrow::Cow::Borrowed(keys);
    }
    std::borrow::Cow::Owned(
        keys.iter()
            .filter(|key| {
                !fields
                    .iter()
                    .any(|field| field.name() == key.as_str() && field.data_type().contains_ltz())
            })
            .cloned()
            .collect(),
    )
}

pub(super) fn key_value_data_schema_fields(
    file_fields: &[DataField],
    trimmed_primary_keys: &[String],
    sparse_update: bool,
) -> crate::Result<Vec<DataField>> {
    let mut physical = Vec::with_capacity(trimmed_primary_keys.len() + 2 + file_fields.len());
    for name in trimmed_primary_keys {
        let field = file_fields
            .iter()
            .find(|field| field.name() == name)
            .ok_or_else(|| Error::DataInvalid {
                message: format!("KV key field '{name}' is absent from the file schema"),
                source: None,
            })?;
        physical.push(stored_key_field(field));
    }
    physical.push(DataField::new(
        SEQUENCE_NUMBER_FIELD_ID,
        SEQUENCE_NUMBER_FIELD_NAME.to_string(),
        PaimonDataType::BigInt(BigIntType::new()),
    ));
    physical.push(DataField::new(
        VALUE_KIND_FIELD_ID,
        VALUE_KIND_FIELD_NAME.to_string(),
        PaimonDataType::TinyInt(TinyIntType::new()),
    ));
    physical.extend_from_slice(file_fields);
    if sparse_update {
        physical.push(storage_field());
    }
    Ok(physical)
}

struct MergeRun {
    files: Vec<MergeFile>,
}

struct MergeFile {
    split: Arc<DataSplit>,
    file: DataFileMeta,
}

fn plan_merge_groups(
    split_group: &[Arc<DataSplit>],
    comparator: Option<&super::merge_tree_split_generator::KeyComparator>,
    merge_splits: bool,
) -> Vec<Vec<MergeRun>> {
    let Some(comparator) = comparator else {
        let runs = split_group
            .iter()
            .flat_map(|split| {
                let files = split.data_files().to_vec();
                let split = Arc::clone(split);
                files.into_iter().map(move |file| MergeRun {
                    files: vec![MergeFile {
                        split: Arc::clone(&split),
                        file,
                    }],
                })
            })
            .collect::<Vec<_>>();
        return if runs.is_empty() {
            Vec::new()
        } else {
            vec![runs]
        };
    };

    if merge_splits {
        let files = split_group
            .iter()
            .flat_map(|split| {
                let files = split.data_files().to_vec();
                let split = Arc::clone(split);
                files.into_iter().map(move |file| MergeFile {
                    split: Arc::clone(&split),
                    file,
                })
            })
            .collect::<Vec<_>>();
        let runs = super::merge_tree_split_generator::pack_sorted_runs_by(
            files,
            comparator,
            |merge_file| &merge_file.file,
        )
        .into_iter()
        .map(|files| MergeRun { files })
        .collect::<Vec<_>>();
        return if runs.is_empty() {
            Vec::new()
        } else {
            vec![runs]
        };
    }

    let mut groups = Vec::new();
    for split in split_group {
        for section in super::merge_tree_split_generator::interval_partition(
            split.data_files().to_vec(),
            comparator,
        ) {
            let runs = super::merge_tree_split_generator::pack_sorted_runs(section, comparator)
                .into_iter()
                .map(|files| MergeRun {
                    files: files
                        .into_iter()
                        .map(|file| MergeFile {
                            split: Arc::clone(split),
                            file,
                        })
                        .collect(),
                })
                .collect::<Vec<_>>();
            if !runs.is_empty() {
                groups.push(runs);
            }
        }
    }
    groups
}

impl KeyValueFileReader {
    pub(crate) fn new(file_io: FileIO, config: KeyValueReadConfig) -> Self {
        let pushdown_predicates = retain_primary_key_conjuncts(
            &config.predicates,
            &config.table_fields,
            &storage_primary_keys(
                &config.table_fields,
                &config.primary_keys,
                CoreOptions::new(&config.table_options),
            ),
        );
        let include_file_levels = config.merge_engine == MergeEngine::FirstRow
            || config
                .table_options
                .get("changelog-producer")
                .is_some_and(|value| value.eq_ignore_ascii_case("lookup"))
            || (config.merge_engine == MergeEngine::SparseUpdate
                && super::sparse_update::uses_lookup(&config.table_options));
        Self {
            file_io,
            config,
            include_file_levels,
            retain_sort_keys: false,
            lookup: None,
            pushdown_predicates,
            #[cfg(test)]
            input_batch_sizes: None,
        }
    }

    pub(super) fn with_lookup(
        mut self,
        lookup: Option<Arc<dyn super::sort_merge::LookupProvider>>,
    ) -> Self {
        self.include_file_levels |= lookup.is_some();
        self.lookup = lookup;
        self
    }

    /// Diff merges two already sorted snapshots. Keep their comparison keys
    /// private to that reader until it has matched the two cursors.
    pub(super) fn with_sort_keys(mut self) -> Self {
        self.retain_sort_keys = true;
        self
    }

    pub(super) fn with_file_levels(mut self) -> Self {
        self.include_file_levels = true;
        self
    }

    /// Decode an immutable file without filtering or merging physical rows.
    /// Lookup files need these ordinals even when a snapshot deletes some rows.
    pub(super) fn read_physical_file(
        self,
        split: DataSplit,
        file: DataFileMeta,
    ) -> crate::Result<ArrowRecordBatchStream> {
        self.read_physical_file_with_ranges(split, file, None)
    }

    /// Select physical positions before decoding schema-evolution casts. The
    /// caller retains the selected ranges to reconstruct source ordinals.
    pub(super) fn read_physical_file_with_ranges(
        self,
        split: DataSplit,
        file: DataFileMeta,
        ranges: Option<Vec<super::RowRange>>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        Ok(Box::pin(try_stream! {
            let config = self.config;
            let old = if file.schema_id != config.table_schema_id {
                Some(config.schema_manager.schema(file.schema_id).await?)
            } else { None };
            let fields = old.as_ref().map_or(config.table_fields.as_slice(), |s| s.fields());
            let keys = old.as_ref().map(|s| s.trimmed_primary_keys());
            let data_schema = key_value_data_schema_fields(
                fields, keys.as_deref().unwrap_or(&config.primary_keys),
                config.merge_engine == MergeEngine::SparseUpdate,
            )?;
            let reader = DataFileReader::new(
                self.file_io, config.schema_manager.clone(), config.table_schema_id,
                config.table_fields.clone(),
                key_value_fields_extractor(
                    &config.table_fields, &config.primary_keys,
                    config.merge_engine == MergeEngine::SparseUpdate,
                ),
                config.read_type, vec![],
            )
            .with_partition_fields(config.partition_fields)
            .with_batch_size(Some(config.read_batch_size))
            .with_parquet_read_budget(config.parquet_read_budget)
            .with_table_options(config.table_options)
            .with_mosaic_prefetch(config.mosaic_prefetch);
            let expected = ranges.as_ref().map_or(file.row_count, |ranges| {
                ranges.iter().map(super::RowRange::count).sum()
            });
            let mut stream = reader.read_single_file_stream_with_schema_and_local_ranges(
                &split, file, old.map(|s| s.fields().to_vec()), data_schema, None, ranges,
            )?;
            let mut rows = 0i64;
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                rows += batch.num_rows() as i64;
                yield batch;
            }
            if rows != expected {
                Err(Error::DataInvalid { message: "Lookup physical row count differs from file metadata".into(), source: None })?;
            }
        }))
    }

    #[cfg(test)]
    fn with_input_batch_sizes(
        mut self,
        input_batch_sizes: std::sync::Arc<std::sync::Mutex<Vec<usize>>>,
    ) -> Self {
        self.input_batch_sizes = Some(input_batch_sizes);
        self
    }

    pub(super) fn new_merge_function(
        config: &KeyValueReadConfig,
        merge_output_fields: &[DataField],
    ) -> crate::Result<Box<dyn MergeFunction>> {
        let inner = Self::new_unwrapped_merge_function(config, merge_output_fields)?;
        Ok(
            if config.merge_engine != MergeEngine::FirstRow
                && (reduces_singletons(&config.table_options)
                    || (config.merge_engine == MergeEngine::SparseUpdate
                        && super::sparse_update::uses_lookup(&config.table_options)))
            {
                Box::new(QueryReducerMergeFunction(Box::new(LookupMergeFunction(
                    inner,
                ))))
            } else {
                inner
            },
        )
    }

    pub(super) fn new_unwrapped_merge_function(
        config: &KeyValueReadConfig,
        merge_output_fields: &[DataField],
    ) -> crate::Result<Box<dyn MergeFunction>> {
        match config.merge_engine {
            MergeEngine::Deduplicate => Ok(Box::new(DeduplicateMergeFunction)),
            MergeEngine::PartialUpdate => {
                Ok(Box::new(PartialUpdateMergeFunction::new_with_schema(
                    &config.table_options,
                    &config.table_name,
                    &config.table_fields,
                    merge_output_fields,
                    &config.table_primary_keys,
                )?))
            }
            MergeEngine::SparseUpdate => Ok(Box::new(SparseUpdateMergeFunction::new(
                merge_output_fields,
                super::sparse_update::uses_lookup(&config.table_options),
            ))),
            MergeEngine::FirstRow => Ok(Box::new(FirstRowMergeFunction {
                ignore_delete: CoreOptions::new(&config.table_options).ignore_delete(),
            })),
            MergeEngine::Aggregation => Ok(Box::new(AggregateMergeFunction::new(
                &config.table_options,
                &config.table_name,
                merge_output_fields,
                &config.table_primary_keys,
                &config.sequence_fields,
            )?)),
        }
    }

    pub fn read(self, data_splits: &[DataSplit]) -> crate::Result<ArrowRecordBatchStream> {
        self.read_merged(data_splits, Self::new_merge_function, true)
    }

    /// Always merges, so a custom merge function (e.g. the audit log, which
    /// keeps retract rows) sees every row.
    pub(super) fn read_with_merge_function(
        self,
        data_splits: &[DataSplit],
        merge_function: impl Fn(&KeyValueReadConfig, &[DataField]) -> crate::Result<Box<dyn MergeFunction>>
            + Send
            + 'static,
    ) -> crate::Result<ArrowRecordBatchStream> {
        self.read_merged(data_splits, merge_function, false)
    }

    fn read_merged(
        self,
        data_splits: &[DataSplit],
        merge_function: impl Fn(&KeyValueReadConfig, &[DataField]) -> crate::Result<Box<dyn MergeFunction>>
            + Send
            + 'static,
        skip_single_runs: bool,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let data_splits = data_splits
            .iter()
            .cloned()
            .map(Arc::new)
            .collect::<Vec<_>>();
        let mut stored_ids = HashSet::new();
        // Lookup compaction reads the same layout as its history provider.
        // Its rewrite guard already requires stored ordering keys or rejects
        // a conversion that would change their order.
        if self.lookup.is_none()
            && CoreOptions::new(&self.config.table_options)
                .orc_legacy_ltz_zone()
                .is_some()
        {
            let mut schemas = data_splits
                .iter()
                .flat_map(|split| split.data_files())
                .filter(|file| file.is_orc())
                .map(|file| file.schema_id)
                .collect::<HashSet<_>>();
            if schemas.remove(&self.config.table_schema_id) {
                stored_ids.extend(ltz_field_ids(&self.config.table_fields));
            }
            if !schemas.is_empty() {
                // Fix the merge layout before opening any run. The file
                // readers reuse these physical schemas through SchemaManager.
                return Ok(try_stream! {
                    for id in schemas {
                        let schema = self.config.schema_manager.schema(id).await?;
                        stored_ids.extend(ltz_field_ids(schema.fields()));
                    }
                    let mut stream = self.merge_runs(data_splits, merge_function, skip_single_runs, stored_ids)?;
                    while let Some(batch) = stream.next().await {
                        yield batch?;
                    }
                }.boxed());
            }
        }
        self.merge_runs(data_splits, merge_function, skip_single_runs, stored_ids)
    }

    fn merge_runs(
        self,
        data_splits: Vec<Arc<DataSplit>>,
        merge_function: impl Fn(&KeyValueReadConfig, &[DataField]) -> crate::Result<Box<dyn MergeFunction>>
            + Send
            + 'static,
        skip_single_runs: bool,
        stored_ids: HashSet<i32>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        // A projected `_ROW_ID` is synthesized as all-nulls here, so the residual
        // would silently drop every row rather than hit its missing-column guard.
        super::row_id_predicate::reject_row_id_filter(
            &self.config.predicates,
            "primary-key tables",
        )?;
        // Build the internal read type for thin-mode files.
        // Physical file schema: [_SEQUENCE_NUMBER, _VALUE_KIND, all_user_cols...]
        // We need: _SEQ + _VK + union(read_type, primary_keys)
        let seq_field = DataField::new(
            SEQUENCE_NUMBER_FIELD_ID,
            SEQUENCE_NUMBER_FIELD_NAME.to_string(),
            PaimonDataType::BigInt(BigIntType::new()),
        );
        let value_kind_field = DataField::new(
            VALUE_KIND_FIELD_ID,
            VALUE_KIND_FIELD_NAME.to_string(),
            PaimonDataType::TinyInt(TinyIntType::new()),
        );

        let key_names: std::collections::HashSet<&str> = self
            .config
            .primary_keys
            .iter()
            .map(|s| s.as_str())
            .collect();

        // File readers run before PK deduplication. Keep Variant values in their
        // logical storage type until the visible row has been selected: a strict
        // extraction must not fail on an older, overwritten version.
        let aggregate_fields = if self.config.merge_engine == MergeEngine::PartialUpdate {
            PartialUpdateConfig::new(&self.config.table_options).validated_aggregate_functions(
                &self.config.table_fields,
                &self.config.table_primary_keys,
            )?
        } else {
            HashMap::new()
        };
        let merge_read_type: Vec<DataField> = self
            .config
            .read_type
            .iter()
            .map(|field| {
                let source = self
                    .config
                    .table_fields
                    .iter()
                    .find(|source| source.id() == field.id());
                if let Some(source) = source {
                    let aggregate = self.config.merge_engine == MergeEngine::Aggregation
                        || aggregate_fields.contains_key(source.name());
                    let has_variant = contains_variant_extraction(field);
                    if field.data_type() != source.data_type() && (has_variant || aggregate) {
                        return Ok(source.clone());
                    }
                }
                Ok(field.clone())
            })
            .collect::<crate::Result<_>>()?;

        // Collect key fields from table schema.
        let key_fields: Vec<DataField> = self
            .config
            .primary_keys
            .iter()
            .map(|pk| {
                self.config
                    .table_fields
                    .iter()
                    .find(|f| f.name() == pk)
                    .cloned()
                    .ok_or_else(|| Error::UnexpectedError {
                        message: format!("Primary key column '{pk}' not found in table schema"),
                        source: None,
                    })
            })
            .collect::<crate::Result<Vec<_>>>()?;
        let key_comparator = if key_fields.is_empty() {
            None
        } else {
            Some(super::merge_tree_split_generator::KeyComparator::new(
                key_fields
                    .iter()
                    .map(|field| field.data_type().clone())
                    .collect(),
            ))
        };
        // User columns = read_type fields + any key fields not already in read_type
        //              + any sequence fields not already included. Physical system
        // fields are already the first two columns of every KV file.
        let read_type_names: std::collections::HashSet<&str> =
            merge_read_type.iter().map(|f| f.name()).collect();
        let mut user_fields: Vec<DataField> = merge_read_type
            .iter()
            .filter(|field| !matches!(field.id(), SEQUENCE_NUMBER_FIELD_ID | VALUE_KIND_FIELD_ID))
            .cloned()
            .collect();
        for kf in &key_fields {
            if !read_type_names.contains(kf.name()) {
                user_fields.push(kf.clone());
            }
        }
        // Add sequence fields if not already present.
        for sf_name in &self.config.sequence_fields {
            if user_fields.iter().all(|f| f.name() != sf_name.as_str()) {
                let sf = self
                    .config
                    .table_fields
                    .iter()
                    .find(|f| f.name() == sf_name.as_str())
                    .cloned()
                    .ok_or_else(|| Error::UnexpectedError {
                        message: format!("Sequence field '{sf_name}' not found in table schema"),
                        source: None,
                    })?;
                user_fields.push(sf);
            }
        }

        // Widen with predicate columns not already read so the post-merge
        // residual filter can evaluate every leaf (predicate leaf indices are
        // table-schema positions). Extras ride through the merge as ordinary
        // value columns — partial-update/aggregation apply their configured
        // per-field semantics to them, so the residual sees properly MERGED
        // values — and the read_type reorder below drops them from the output.
        let residual_file_predicates =
            (!self.config.predicates.is_empty()).then(|| crate::arrow::format::FilePredicates {
                predicates: self.config.predicates.clone(),
                row_filter_factory: None,
                file_fields: self.config.table_fields.clone(),
            });
        let user_fields = crate::arrow::residual::widen_scan_fields(
            &user_fields,
            residual_file_predicates.as_ref(),
        )
        .into_iter()
        .filter(|field| !matches!(field.id(), SEQUENCE_NUMBER_FIELD_ID | VALUE_KIND_FIELD_ID))
        .collect();
        let user_fields = widen_partial_update_sequence_group_fields(
            self.config.merge_engine,
            &self.config.table_options,
            &self.config.table_fields,
            &self.config.table_primary_keys,
            user_fields,
        )?;

        // Internal read type: [_SEQ, _VK, user_fields...]
        let mut internal_read_type: Vec<DataField> = Vec::new();
        internal_read_type.push(seq_field);
        internal_read_type.push(value_kind_field);
        internal_read_type.extend(user_fields.clone());
        // DELETE payloads can be absent until the merge selects a live row.
        // The output batch below still uses the requested table schema.
        use_kv_value_fields(
            &mut internal_read_type,
            self.config.delete_not_null_fields.as_ref(),
        )?;
        let sparse_update = self.config.merge_engine == MergeEngine::SparseUpdate;
        if sparse_update
            && !user_fields
                .iter()
                .any(|field| field.id() == SPARSE_UPDATE_FIELD_ID)
        {
            internal_read_type.push(storage_field());
        }

        // Indices within internal_schema (offset 2 for _SEQ and _VK).
        let seq_index = 0;
        let value_kind_index = 1;
        let mut predicate_refs = Vec::new();
        for predicate in &self.config.predicates {
            crate::arrow::residual::collect_predicate_leaf_refs(predicate, &mut predicate_refs);
        }
        let needs_sequence = predicate_refs
            .iter()
            .any(|(name, _)| *name == SEQUENCE_NUMBER_FIELD_NAME);
        let key_indices: Vec<usize> = self
            .config
            .primary_keys
            .iter()
            .map(|pk| {
                user_fields
                    .iter()
                    .position(|f| f.name() == pk)
                    .map(|p| p + 2)
                    .unwrap()
            })
            .collect();
        let (mut value_indices, mut value_fields): (Vec<_>, Vec<_>) = internal_read_type
            .iter()
            .enumerate()
            .filter(|(index, field)| {
                !key_names.contains(field.name())
                    && ((*index >= 2 && field.id() != SPARSE_UPDATE_FIELD_ID)
                        || (needs_sequence && field.id() == SEQUENCE_NUMBER_FIELD_ID)
                        || self
                            .config
                            .read_type
                            .iter()
                            .any(|requested| requested.id() == field.id()))
            })
            .map(|(index, field)| (index, field.clone()))
            .unzip();

        // If sequence.field is configured, find each field's index in the internal schema.
        let mut user_sequence_indices: Vec<usize> = self
            .config
            .sequence_fields
            .iter()
            .filter_map(|sf| {
                user_fields
                    .iter()
                    .position(|f| f.name() == sf.as_str())
                    .map(|p| p + 2)
            })
            .collect();

        // Compare primary keys and user sequence fields by their stored instant.
        // A legacy wall clock can repeat or reverse order during a DST overlap.
        let mut merge_fields = internal_read_type.clone();
        let mut stored_sources = Vec::new();
        let mut sort_key_indices = key_indices.clone();
        let mut diff_keys = Vec::new();
        if !stored_ids.is_empty() {
            let groups = if self.config.merge_engine == MergeEngine::PartialUpdate {
                PartialUpdateConfig::new(&self.config.table_options).sequence_groups()?
            } else {
                vec![]
            };
            for (index, field) in internal_read_type.iter().enumerate() {
                if !stored_ids.contains(&field.id()) {
                    continue;
                }
                let group_sequence = groups.iter().any(|group| {
                    group
                        .sequence_fields
                        .iter()
                        .any(|name| name == field.name())
                });
                if !group_sequence
                    && !key_indices.contains(&index)
                    && !user_sequence_indices.contains(&index)
                {
                    continue;
                }
                let stored = merge_fields.len();
                let stored_field = stored_key_field(field);
                for order in sort_key_indices
                    .iter_mut()
                    .chain(&mut user_sequence_indices)
                {
                    if *order == index {
                        *order = stored;
                    }
                }
                // Diff needs the complete sort tuple in primary-key order,
                // including any unconverted components of a composite key.
                let diff_key = if self.retain_sort_keys {
                    key_indices.iter().position(|&i| i == index)
                } else {
                    None
                };
                if let Some(position) = diff_key {
                    if diff_keys.is_empty() {
                        diff_keys.extend(0..key_indices.len());
                    }
                    diff_keys[position] = key_indices.len() + value_indices.len();
                }
                if group_sequence || diff_key.is_some() {
                    // Both the field-wise reducer and Diff need this column
                    // after the per-file merge.
                    value_indices.push(stored);
                    value_fields.push(stored_field.clone());
                }
                stored_sources.push(index);
                merge_fields.push(stored_field);
            }
        }
        let stored_field_ids: Vec<_> = stored_sources
            .iter()
            .map(|&i| internal_read_type[i].id())
            .collect();
        let run_schema = crate::arrow::build_target_arrow_schema(&merge_fields)?;
        let merge_input_schema = if self.include_file_levels {
            schema_with_level(run_schema.as_ref())?
        } else {
            run_schema.clone()
        };

        // Build the reorder mapping: merge output is [keys..., values...],
        // but user wants them in read_type order.
        let num_keys = key_fields.len();
        let mut reorder_map: Vec<usize> = vec![0; self.config.read_type.len()];
        for (out_idx, field) in self.config.read_type.iter().enumerate() {
            // Branch projections can retain a logical name for a renamed
            // field. Match keys by ID just like values.
            if let Some(key_pos) = key_fields.iter().position(|kf| kf.id() == field.id()) {
                reorder_map[out_idx] = key_pos;
            } else {
                let val_pos = value_fields
                    .iter()
                    .position(|vf| vf.id() == field.id())
                    .unwrap();
                reorder_map[out_idx] = num_keys + val_pos;
            }
        }

        let output_schema = if diff_keys.is_empty() {
            crate::arrow::build_target_arrow_schema(&self.config.read_type)?
        } else {
            let mut fields = self.config.read_type.clone();
            fields.extend(key_fields.iter().map(stored_key_field));
            crate::arrow::build_target_arrow_schema(&fields)?
        };
        let merge_splits = self.config.merge_splits;
        let split_groups: Vec<Vec<Arc<DataSplit>>> = if merge_splits {
            vec![data_splits]
        } else {
            data_splits.into_iter().map(|split| vec![split]).collect()
        };
        let file_io = self.file_io;
        let include_file_levels = self.include_file_levels;
        let lookup = self.lookup;
        let config = self.config;
        let table_schema_id = config.table_schema_id;
        let pushdown_predicates = self.pushdown_predicates;
        let options = CoreOptions::new(&config.table_options);
        let file_index_read_enabled = options.file_index_read_enabled();
        let orc_legacy_ltz = options.orc_legacy_ltz();
        #[cfg(test)]
        let input_batch_sizes = self.input_batch_sizes;

        // Build the merge output schema (keys + projected values).
        let mut merge_output_fields: Vec<DataField> = Vec::new();
        merge_output_fields.extend(key_fields);
        merge_output_fields.extend(value_fields);
        let merge_output_schema = crate::arrow::build_target_arrow_schema(&merge_output_fields)?;

        Ok(try_stream! {
            for split_group in &split_groups {
                // A deletion-vector merge-on-read split can mix compacted
                // sources carrying DVs with uncompacted level-0 files. Keep
                // only the small per-file metadata here; load each bitmap when
                // its sorted run reaches that physical file.
                let mut deletion_files_by_split =
                    HashMap::<usize, Arc<HashMap<String, DeletionFile>>>::new();
                for split in split_group {
                    let Some(deletion_files) = split.data_deletion_files() else {
                        continue;
                    };
                    let by_name = split
                        .data_files()
                        .iter()
                        .zip(deletion_files.iter())
                        .filter_map(|(data_file, deletion_file)| {
                            deletion_file
                                .as_ref()
                                .map(|file| (data_file.file_name.clone(), file.clone()))
                        })
                        .collect::<HashMap<_, _>>();
                    if !by_name.is_empty() {
                        deletion_files_by_split
                            .insert(Arc::as_ptr(split) as usize, Arc::new(by_name));
                    }
                }
                for merge_group in plan_merge_groups(
                    split_group,
                    key_comparator.as_ref(),
                    merge_splits,
                ) {
                    let input_stream_count = merge_group.len();
                    ensure_merge_input_limit(input_stream_count, config.max_merge_input_streams)?;
                    // Sort-merge must first obtain one batch from every input
                    // stream. Keep concurrent row-group reads disabled whenever
                    // multiple runs advance in lockstep; one run may still use
                    // the shared budget because its files are opened serially.
                    let group_parquet_read_budget = if input_stream_count == 1 {
                        config.parquet_read_budget.clone()
                    } else {
                        config.parquet_read_budget.as_ref()
                            .filter(|budget| budget.has_resources())
                            .map(|budget| Arc::new(budget.without_prefetch()))
                    };
                    let mut file_streams: Vec<ArrowRecordBatchStream> = Vec::new();
                    // One sorted run should not repeat a key, so under these
                    // engines every key is a lone version and needs no merge.
                    // Aggregation and partial-update return a lone version as
                    // is too, unless the lookup changelog producer makes them
                    // reduce singletons.
                    // Retract rows are still dropped per batch below: older Rust
                    // writers recorded `delete_row_count = 0` for files holding
                    // them.
                    let skip_merge = skip_single_runs
                        && lookup.is_none()
                        && input_stream_count == 1
                        && match config.merge_engine {
                            MergeEngine::Deduplicate | MergeEngine::FirstRow => true,
                            MergeEngine::Aggregation | MergeEngine::PartialUpdate => {
                                !reduces_singletons(&config.table_options)
                            }
                            MergeEngine::SparseUpdate => !super::sparse_update::uses_lookup(&config.table_options),
                        };
                    let reject_retracts = config.merge_engine == MergeEngine::FirstRow
                        && !CoreOptions::new(&config.table_options).ignore_delete();

                    for MergeRun { files } in merge_group {
                        let reader = DataFileReader::new(
                            file_io.clone(),
                            config.schema_manager.clone(),
                            table_schema_id,
                            config.table_fields.clone(),
                            key_value_fields_extractor(
                                &config.table_fields, &config.primary_keys, sparse_update,
                            ),
                            internal_read_type.clone(),
                            pushdown_predicates.clone(),
                        )
                        .with_partition_fields(config.partition_fields.clone())
                        .with_batch_size(Some(config.read_batch_size))
                        .with_parquet_read_budget(group_parquet_read_budget.clone())
                        .with_table_options(config.table_options.clone())
                        .with_mosaic_prefetch(config.mosaic_prefetch);
                        let stored_reader = (!stored_sources.is_empty())
                            .then(|| reader.clone().with_read_type(merge_fields.clone()));
                        let stored_sources = stored_sources.clone();
                        let stored_field_ids = stored_field_ids.clone();
                        let run_schema = run_schema.clone();
                        let run_schema_manager = config.schema_manager.clone();
                        let run_table_fields = config.table_fields.clone();
                        let run_primary_keys = config.primary_keys.clone();
                        let run_file_io = file_io.clone();
                        let run_index_predicates = pushdown_predicates.clone();
                        let deletion_files_by_split = deletion_files_by_split.clone();
                        let run_stream: ArrowRecordBatchStream = Box::pin(try_stream! {
                            for MergeFile { split, file: file_meta } in files {
                                let data_schema =
                                    if file_meta.schema_id != table_schema_id {
                                        Some(run_schema_manager.schema(file_meta.schema_id).await?)
                                    } else {
                                        None
                                    };
                                let data_fields = data_schema.as_ref().map(|schema| schema.fields().to_vec());
                                let file_fields = data_schema
                                    .as_ref()
                                    .map_or(run_table_fields.as_slice(), |schema| schema.fields());
                                let file_key_names = data_schema
                                    .as_ref()
                                    .map(|schema| schema.trimmed_primary_keys());
                                let key_names = file_key_names.as_deref().unwrap_or(&run_primary_keys);
                                let orc = file_meta.is_orc();
                                let mut data_schema_fields = key_value_data_schema_fields(file_fields, key_names, sparse_update)?;
                                if orc {
                                    // Expose raw sequence values under their file-schema IDs and names,
                                    // just like the raw key columns in a thin KV file.
                                    for field in file_fields.iter().filter(|f| stored_field_ids.contains(&f.id())) {
                                        if !key_names.iter().any(|key| key == field.name()) {
                                            data_schema_fields.push(stored_key_field(field));
                                        }
                                    }
                                }
                                // Only the PK-only predicate projection may run before
                                // sort-merge. A value index can match an old version of
                                // a key, so it must not prune merge inputs here.
                                let local_row_ranges = if file_index_read_enabled {
                                    match evaluate_file_index(
                                        &run_file_io,
                                        split.bucket_path(),
                                        &file_meta,
                                        &run_table_fields,
                                        file_fields,
                                        &run_index_predicates,
                                        orc_legacy_ltz,
                                    ).await? {
                                        FileIndexResult::Skip => continue,
                                        FileIndexResult::Selection(selection)
                                            if split.row_ranges().is_none()
                                                && file_meta.first_row_id.is_none() => {
                                            file_index_selection_to_local_ranges(
                                                &selection,
                                                file_meta.row_count,
                                            )?
                                        }
                                        _ => split.row_ranges().map(|ranges| ranges.to_vec()),
                                    }
                                } else {
                                    split.row_ranges().map(|ranges| ranges.to_vec())
                                };
                                let deletion_file = deletion_files_by_split
                                    .get(&(Arc::as_ptr(&split) as usize))
                                    .and_then(|files| files.get(&file_meta.file_name))
                                    .cloned();
                                let deletion_vector = match deletion_file {
                                    Some(file) => Some(Arc::new(
                                        DeletionVectorFactory::read(&run_file_io, &file).await?,
                                    )),
                                    None => None,
                                };
                                let file_level = file_meta.level;
                                let file_reader = if orc { stored_reader.as_ref().unwrap_or(&reader) } else { &reader };
                                let mut file_stream = file_reader.read_single_file_stream_with_schema_and_local_ranges(
                                    split.as_ref(),
                                    file_meta,
                                    data_fields,
                                    data_schema_fields,
                                    deletion_vector,
                                    local_row_ranges,
                                )?;
                                while let Some(batch) = file_stream.next().await {
                                    let mut batch = batch?;
                                    if !orc && !stored_sources.is_empty() {
                                        let mut columns = batch.columns().to_vec();
                                        columns.extend(stored_sources.iter().map(|&i| batch.column(i).clone()));
                                        batch = RecordBatch::try_new(run_schema.clone(), columns).map_err(|e| Error::UnexpectedError {
                                            message: format!("Failed to append stored merge keys: {e}"),
                                            source: Some(Box::new(e)),
                                        })?;
                                    }
                                    if include_file_levels {
                                        yield with_level(batch, file_level)?;
                                    } else { yield batch; }
                                }
                            }
                        });
                        #[cfg(test)]
                        let run_stream = if let Some(batch_sizes) = input_batch_sizes.clone() {
                            run_stream
                                .inspect(move |batch| {
                                    if let Ok(batch) = batch {
                                        batch_sizes.lock().unwrap().push(batch.num_rows());
                                    }
                                })
                                .boxed()
                        } else {
                            run_stream
                        };
                        file_streams.push(run_stream);
                    }

                    let mut merge_stream = if skip_merge {
                        let mut input = file_streams.pop().expect("one input stream");
                        let columns: Vec<usize> =
                            key_indices.iter().chain(&value_indices).copied().collect();
                        let schema = merge_output_schema.clone();
                        let project = move |batch: RecordBatch| -> crate::Result<RecordBatch> {
                            let batch =
                                drop_lone_retracts(batch, value_kind_index, reject_retracts)?;
                            let columns =
                                columns.iter().map(|&i| batch.column(i).clone()).collect();
                            RecordBatch::try_new(schema.clone(), columns).map_err(|e| {
                                Error::UnexpectedError {
                                    message: format!("Failed to project unmerged batch: {e}"),
                                    source: Some(Box::new(e)),
                                }
                            })
                        };
                        // Files written before #839 can repeat a key inside one
                        // run, whatever engine the schemas name now. Hold one
                        // batch back, and once a key repeats, merge from there.
                        let fallback = SortMergeReaderBuilder::new(
                            Vec::new(),
                            merge_input_schema.clone(),
                            key_indices.clone(),
                            seq_index,
                            value_kind_index,
                            user_sequence_indices.clone(),
                            value_indices.clone(),
                            merge_output_schema.clone(),
                            merge_function(&config, &merge_output_fields)?,
                        )
                        .with_sort_key_indices(sort_key_indices.clone())
                        .with_user_sequence_descending(
                            !CoreOptions::new(&config.table_options)
                                .sequence_field_sort_order_is_ascending(),
                        )
                        .with_batch_size(config.read_batch_size);
                        let key_indices = sort_key_indices.clone();
                        let stream: ArrowRecordBatchStream = try_stream! {
                            let mut held: Option<RecordBatch> = None;
                            let mut rest: Option<ArrowRecordBatchStream> = None;
                            while let Some(batch) = input.next().await {
                                let batch = batch?;
                                if repeats_a_key(held.as_ref(), &batch, &key_indices) {
                                    let pending: Vec<crate::Result<RecordBatch>> = held
                                        .take()
                                        .into_iter()
                                        .chain(std::iter::once(batch))
                                        .map(Ok)
                                        .collect();
                                    rest = Some(futures::stream::iter(pending).chain(input).boxed());
                                    break;
                                }
                                if let Some(previous) = held.replace(batch) {
                                    yield project(previous)?;
                                }
                            }
                            match rest {
                                Some(rest) => {
                                    let mut merged = fallback.with_streams(vec![rest]).build()?;
                                    while let Some(batch) = merged.next().await {
                                        yield batch?;
                                    }
                                }
                                None => {
                                    if let Some(previous) = held {
                                        yield project(previous)?;
                                    }
                                }
                            }
                        }
                        .boxed();
                        stream
                    } else {
                        SortMergeReaderBuilder::new(
                            file_streams,
                            merge_input_schema.clone(),
                            key_indices.clone(),
                            seq_index,
                            value_kind_index,
                            user_sequence_indices.clone(),
                            value_indices.clone(),
                            merge_output_schema.clone(),
                            merge_function(&config, &merge_output_fields)?,
                        )
                        .with_lookup(lookup.clone())
                        .with_lookup_sequence_order(sparse_update)
                        .with_sort_key_indices(sort_key_indices.clone())
                        .with_user_sequence_descending(
                            !CoreOptions::new(&config.table_options)
                                .sequence_field_sort_order_is_ascending(),
                        )
                        .with_batch_size(config.read_batch_size)
                        .build()?
                    };

                    while let Some(batch) = merge_stream.next().await {
                        let batch = batch?;
                        // The post-merge residual enforces the FULL data predicate
                        // on merged rows. PK conjuncts are also in this set (they
                        // were already pushed down pre-merge); re-evaluating them
                        // on already-matching rows is a no-op and keeps one shared
                        // evaluator instead of deriving a non-PK subset. Runs on
                        // the merge-output batch (keys + values, including widened
                        // predicate columns); the reorder below projects the output
                        // back to read_type.
                        let batch = if config.predicates.is_empty() {
                            batch
                        } else {
                            match crate::arrow::residual::evaluate_predicates_mask(
                                &batch,
                                &config.predicates,
                                &config.table_fields,
                                &merge_output_fields,
                            )? {
                                Some(mask) => arrow_select::filter::filter_record_batch(
                                    &batch, &mask,
                                )
                                .map_err(|e| Error::DataInvalid {
                                    message: format!(
                                        "Failed to filter merged batch by predicates: {e}"
                                    ),
                                    source: Some(Box::new(e)),
                                })?,
                                None => batch,
                            }
                        };
                        // Reorder columns from [keys..., values...] to read_type order.
                        let mut columns: Vec<_> = reorder_map
                            .iter()
                            .enumerate()
                            .map(|(out_idx, &src)| {
                                let column = batch.column(src);
                                match config.read_type[out_idx].data_type() {
                                    PaimonDataType::Row(row) if is_variant_extraction_row(row) =>
                                    {
                                        let assembled = assemble_variant_extraction_array(column.as_ref(), row)?;
                                        crate::arrow::nested_evolution::evolve_column(
                                            &assembled, config.read_type[out_idx].data_type(), config.read_type[out_idx].data_type(),
                                        )
                                    }
                                    _ => {
                                        let source = merge_read_type.iter().find(|field| field.id() == config.read_type[out_idx].id()).unwrap();
                                        crate::arrow::nested_evolution::evolve_field(column, source, &config.read_type[out_idx])
                                    },
                                }
                            })
                            .collect::<crate::Result<Vec<_>>>()?;
                        columns.extend(diff_keys.iter().map(|&i| batch.column(i).clone()));
                        // An explicit row count keeps empty projections working
                        // (e.g. COUNT(*) reads no columns).
                        let options =
                            RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                        let reordered = RecordBatch::try_new_with_options(
                            if batch.schema().metadata().contains_key(CHANGELOG_BATCH_METADATA_KEY) {
                                let mut metadata = output_schema.metadata().clone();
                                metadata.insert(CHANGELOG_BATCH_METADATA_KEY.into(), "true".into());
                                Arc::new(output_schema.as_ref().clone().with_metadata(metadata))
                            } else { output_schema.clone() },
                            columns,
                            &options,
                        )
                        .map_err(|e| Error::UnexpectedError {
                            message: format!("Failed to reorder merged RecordBatch: {e}"),
                            source: Some(Box::new(e)),
                        })?;
                        yield reordered;
                    }
                }
            }
        }
        .boxed())
    }
}

#[cfg(test)]
pub(super) use tests::{ltz_events, write_ltz_orc};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::format::create_format_writer;
    use crate::arrow::{build_target_arrow_schema, variant_arrow_type};
    use crate::catalog::Identifier;
    use crate::deletion_vector::DeletionVector;
    use crate::io::FileIOBuilder;
    use crate::spec::{
        stats::BinaryTableStats, variant_extraction_row, BinaryRow, DataFileMeta, DataType, Datum,
        FloatType, IntType, PredicateBuilder, Schema, TableSchema, VarCharType, VariantType,
    };
    use crate::table::source::{DataSplitBuilder, DeletionFile};
    use crate::table::table_commit::TableCommit;
    use crate::table::{Table, TableWrite};
    use arrow_array::{
        Array, BinaryArray, Float32Array, Int32Array, Int64Array, Int8Array, StringArray,
        StructArray,
    };
    use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
    use bytes::Bytes;
    use futures::TryStreamExt;
    use parquet::arrow::AsyncArrowWriter;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::WriterProperties;
    use roaring::RoaringBitmap;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[tokio::test]
    async fn kv_variant_projection_casts_only_visible_rows() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_variant_projection_visible_rows";
        setup_dirs(&file_io, table_path).await;
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", DataType::Variant(VariantType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .build()
            .unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "kv_variant_projection_visible_rows"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let batch = |id, json| {
            let variant = crate::variant::GenericVariant::parse_json(json).unwrap();
            let ArrowDataType::Struct(fields) = variant_arrow_type() else {
                unreachable!()
            };
            let payload = StructArray::try_new(
                fields,
                vec![
                    Arc::new(BinaryArray::from(vec![Some(variant.value())])),
                    Arc::new(BinaryArray::from(vec![Some(variant.metadata())])),
                ],
                None,
            )
            .unwrap();
            RecordBatch::try_new(
                build_target_arrow_schema(table.schema().fields()).unwrap(),
                vec![Arc::new(Int32Array::from(vec![id])), Arc::new(payload)],
            )
            .unwrap()
        };

        write_commit(&table, &batch(1, r#"{"x":"invalid"}"#)).await;
        write_commit(&table, &batch(1, r#"{"x":1.5}"#)).await;

        let mut read_builder = table.new_read_builder();
        read_builder.with_read_type(vec![
            table.schema().fields()[0].clone(),
            DataField::new(
                1,
                "payload".to_string(),
                DataType::Row(
                    variant_extraction_row(
                        true,
                        [(
                            DataType::Float(FloatType::new()),
                            "$.x".to_string(),
                            true,
                            "UTC".to_string(),
                        )],
                    )
                    .unwrap(),
                ),
            ),
        ]);
        let plan = read_builder.new_scan().plan().await.unwrap();
        let batches = read_builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(int_column(&batches, "id"), vec![1]);
        let payload = batches[0]
            .column_by_name("payload")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let x = payload
            .column(0)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(x.value(0), 1.5);

        // A bad value that survives the merge must still fail strict projection.
        write_commit(&table, &batch(1, r#"{"x":"still invalid"}"#)).await;
        let plan = read_builder.new_scan().plan().await.unwrap();
        let error = read_builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(matches!(error, Error::DataInvalid { ref message, .. }
            if message.contains("Cannot cast Variant value")));
    }

    #[tokio::test]
    async fn kv_variant_projection_preserves_requested_historical_field_name() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_variant_projection_renamed_field";
        setup_dirs(&file_io, table_path).await;
        let schema = |name: &str| {
            Schema::builder()
                .option("write-only", "true")
                .column("id", DataType::Int(IntType::new()))
                .column(name, DataType::Variant(VariantType::new()))
                .primary_key(["id"])
                .option("bucket", "1")
                .build()
                .unwrap()
        };
        let old_schema = TableSchema::new(0, &schema("payload"));
        let new_schema = TableSchema::new(1, &schema("renamed_payload"));
        let table = |schema: TableSchema| {
            Table::new(
                file_io.clone(),
                Identifier::new("default", "kv_variant_projection_renamed_field"),
                table_path.to_string(),
                schema,
                None,
            )
        };
        let old_table = table(old_schema.clone());
        let new_table = table(new_schema.clone());
        write_schema_file(&old_table, &old_schema).await;
        write_schema_file(&new_table, &new_schema).await;

        let batch = |table: &Table, json| {
            let variant = crate::variant::GenericVariant::parse_json(json).unwrap();
            let ArrowDataType::Struct(fields) = variant_arrow_type() else {
                unreachable!()
            };
            let payload = StructArray::try_new(
                fields,
                vec![
                    Arc::new(BinaryArray::from(vec![Some(variant.value())])),
                    Arc::new(BinaryArray::from(vec![Some(variant.metadata())])),
                ],
                None,
            )
            .unwrap();
            RecordBatch::try_new(
                build_target_arrow_schema(table.schema().fields()).unwrap(),
                vec![Arc::new(Int32Array::from(vec![1])), Arc::new(payload)],
            )
            .unwrap()
        };
        write_commit(&old_table, &batch(&old_table, r#"{"x":"invalid"}"#)).await;
        write_commit(&new_table, &batch(&new_table, r#"{"x":1.5}"#)).await;

        let mut read_builder = new_table.new_read_builder();
        read_builder.with_read_type(vec![
            new_table.schema().fields()[0].clone(),
            DataField::new(
                1,
                "payload".to_string(),
                DataType::Row(
                    variant_extraction_row(
                        true,
                        [(
                            DataType::Float(FloatType::new()),
                            "$.x".to_string(),
                            true,
                            "UTC".to_string(),
                        )],
                    )
                    .unwrap(),
                ),
            ),
        ]);
        let plan = read_builder.new_scan().plan().await.unwrap();
        let batches = read_builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(int_column(&batches, "id"), vec![1]);
        let payload = batches[0]
            .column_by_name("payload")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let x = payload
            .column(0)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!(!payload.is_null(0));
        assert!(!x.is_null(0));
        assert_eq!(x.value(0), 1.5);
    }

    #[test]
    fn kv_row_layout_preserves_file_schema_key_names_and_fields() {
        let fields = vec![
            DataField::new(0, "old_id".to_string(), DataType::Int(IntType::new()))
                .with_description(Some("sort key".to_string())),
            DataField::new(1, "value".to_string(), DataType::Int(IntType::new())),
        ];
        let physical =
            key_value_data_schema_fields(&fields, &["old_id".to_string()], false).unwrap();
        assert_eq!(
            physical.iter().map(DataField::name).collect::<Vec<_>>(),
            vec![
                "_KEY_old_id",
                "_SEQUENCE_NUMBER",
                "_VALUE_KIND",
                "old_id",
                "value"
            ]
        );
        assert_eq!(physical[0].id(), i32::MAX / 2);
        assert_eq!(physical[0].description(), Some("sort key"));
        assert_eq!(&physical[3..], fields);
        assert!(key_value_data_schema_fields(&fields, &["id".to_string()], false).is_err());
    }

    #[tokio::test]
    async fn kv_row_read_uses_historical_schema_for_renamed_key() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_row_renamed_key";
        setup_dirs(&file_io, table_path).await;
        let old_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("old_id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["old_id"])
                .option("bucket", "1")
                .build()
                .unwrap(),
        );
        let current_schema = TableSchema::new(
            1,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("bucket", "1")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "kv_row_renamed_key"),
            table_path.to_string(),
            current_schema,
            None,
        );
        write_schema_file(&table, &old_schema).await;

        let physical = key_value_data_schema_fields(
            old_schema.fields(),
            &old_schema.trimmed_primary_keys(),
            false,
        )
        .unwrap();
        let schema = build_target_arrow_schema(&physical).unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Int64Array::from(vec![0])),
                Arc::new(Int8Array::from(vec![0])),
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Int32Array::from(vec![42])),
            ],
        )
        .unwrap();
        let bucket_path = format!("{table_path}/bucket-0");
        let file_name = "part-0.row";
        let output = file_io
            .new_output(&format!("{bucket_path}/{file_name}"))
            .unwrap();
        let mut writer = create_format_writer(&output, schema, "zstd", 1, None, None, None)
            .await
            .unwrap();
        writer.write(&batch).await.unwrap();
        let file_size = writer.close().await.unwrap().file_size as i64;

        let mut file = dummy_data_file(file_name.to_string());
        file.file_size = file_size;
        file.min_key = int_key(7);
        file.max_key = int_key(7);
        file.delete_row_count = Some(0);
        for raw_convertible in [false, true] {
            let split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(bucket_path.clone())
                .with_total_buckets(1)
                .with_data_files(vec![file.clone()])
                .with_raw_convertible(raw_convertible)
                .build()
                .unwrap();
            let batches = table
                .new_read_builder()
                .new_read()
                .unwrap()
                .to_arrow(std::slice::from_ref(&split))
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(int_column(&batches, "id"), vec![7]);
            assert_eq!(int_column(&batches, "value"), vec![42]);

            let selected = DataFileReader::new(
                file_io.clone(),
                table.schema_manager().clone(),
                table.schema().id(),
                table.schema().fields().to_vec(),
                table.data_fields_extractor(),
                table.schema().fields().to_vec(),
                Vec::new(),
            )
            .read_single_file_stream_local(
                &split,
                file.clone(),
                Some(old_schema.fields().to_vec()),
                None,
                vec![0],
            )
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
            assert_eq!(int_column(&selected, "id"), vec![7]);
            assert_eq!(int_column(&selected, "value"), vec![42]);
        }
    }

    #[tokio::test]
    async fn kv_row_nested_predicate_preserves_high_user_field_ids() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_row_high_user_field_ids";
        setup_dirs(&file_io, table_path).await;
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "profile",
                DataType::Row(crate::spec::RowType::new(vec![
                    DataField::new(0, "score".into(), DataType::Int(IntType::new())),
                    DataField::new(1, "payload".into(), DataType::Variant(VariantType::new())),
                ])),
            )
            .primary_key(["id"])
            .option("bucket", "1")
            .option("file.format", "row")
            .build()
            .unwrap();
        // A resolved historical schema can have sparse field IDs after many
        // schema changes. This ID is valid user space, below Java's reserved
        // key/system range, and must not alias the duplicated key column.
        let mut json = serde_json::to_value(TableSchema::new(0, &schema)).unwrap();
        json["fields"][1]["id"] = serde_json::json!(1_000_000);
        json["highestFieldId"] = serde_json::json!(1_000_000);
        let schema: TableSchema = serde_json::from_value(json).unwrap();
        schema.validate_resolved_structure().unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "kv_row_high_user_field_ids"),
            table_path.to_string(),
            schema,
            None,
        );
        write_schema_file(&table, table.schema()).await;
        let variant = crate::variant::GenericVariant::parse_json(r#"{"x":7}"#).unwrap();
        let ArrowDataType::Struct(variant_fields) = variant_arrow_type() else {
            unreachable!()
        };
        let payload = StructArray::new(
            variant_fields,
            vec![
                Arc::new(BinaryArray::from(vec![variant.value(); 2])),
                Arc::new(BinaryArray::from(vec![variant.metadata(); 2])),
            ],
            None,
        );
        let arrow_schema = build_target_arrow_schema(table.schema().fields()).unwrap();
        let ArrowDataType::Struct(profile_fields) = arrow_schema.field(1).data_type() else {
            unreachable!()
        };
        let profile = StructArray::new(
            profile_fields.clone(),
            vec![Arc::new(Int32Array::from(vec![-5, 42])), Arc::new(payload)],
            None,
        );
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(Int32Array::from(vec![7, 8])), Arc::new(profile)],
        )
        .unwrap();
        write_commit(&table, &batch).await;

        let predicates = PredicateBuilder::new(table.schema().fields());
        let score = predicates.nested_field("profile", &["score"]).unwrap();
        let mut builder = table.new_read_builder();
        builder.with_filter(predicates.greater_than(&score, Datum::Int(0)).unwrap());
        let plan = builder.new_scan().plan().await.unwrap();
        assert!(!plan.splits().is_empty());
        assert!(plan.splits().iter().all(|split| split.raw_convertible()));
        let batches = builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(int_column(&batches, "id"), vec![8]);
    }

    #[tokio::test]
    async fn test_row_id_filter_on_a_primary_key_table_is_rejected() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_row_id_filter";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);

        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(11), Some(21), Some(31)]),
        )
        .await;

        let row_id = crate::spec::row_id_leaf(
            crate::spec::PredicateOperator::NotEq,
            vec![Datum::Long(102)],
        );
        let mut read_builder = table.new_read_builder();
        // Untracked PK tables do not advertise ROW_ID. A hand-built predicate
        // must still be rejected rather than binding its placeholder index.
        read_builder.with_projection(&["id", "value"]).unwrap();
        read_builder.with_filter(row_id);
        let plan = read_builder.new_scan().plan().await.unwrap();
        let err = read_builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .err()
            .expect("a _ROW_ID filter must be rejected");

        assert!(
            matches!(&err, Error::Unsupported { message } if message.contains("_ROW_ID")),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn test_row_id_conjunct_is_not_treated_as_a_primary_key_conjunct() {
        let fields = vec![
            DataField::new(0, "k".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "v".to_string(), DataType::Int(IntType::new())),
        ];
        let row_id =
            crate::spec::row_id_leaf(crate::spec::PredicateOperator::Eq, vec![Datum::Long(5)]);
        let on_key = PredicateBuilder::new(&fields)
            .equal("k", Datum::Int(1))
            .unwrap();

        assert_eq!(
            retain_primary_key_conjuncts(
                std::slice::from_ref(&row_id),
                &fields,
                &["k".to_string()]
            ),
            Vec::new()
        );
        assert_eq!(
            retain_primary_key_conjuncts(
                &[Predicate::and(vec![row_id, on_key.clone()])],
                &fields,
                &["k".to_string()],
            ),
            vec![on_key]
        );
    }

    fn test_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    fn pk_table(file_io: &FileIO, table_path: &str, options: &[(&str, &str)]) -> Table {
        let mut builder = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1");
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        Table::new(
            file_io.clone(),
            Identifier::new("default", "kv_residual_t"),
            table_path.to_string(),
            TableSchema::new(0, &builder.build().unwrap()),
            None,
        )
    }

    async fn setup_dirs(file_io: &FileIO, table_path: &str) {
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();
    }

    fn int_batch(ids: Vec<i32>, values: Vec<Option<i32>>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .unwrap()
    }

    fn evo_batch(ids: Vec<i32>, values: Vec<Option<i32>>, scores: Vec<Option<i32>>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
            ArrowField::new("score", ArrowDataType::Int32, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
                Arc::new(Int32Array::from(scores)),
            ],
        )
        .unwrap()
    }

    /// User schema for the evolution fixture: `id INT pk, value INT` at
    /// version 0, plus `score INT` (new field id 2) at version 1. Field ids
    /// line up across versions exactly as a real ADD COLUMN produces.
    fn evo_user_schema(with_score: bool) -> Schema {
        let mut builder = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()));
        if with_score {
            builder = builder.column("score", DataType::Int(IntType::new()));
        }
        builder
            .primary_key(["id"])
            .option("bucket", "1")
            .build()
            .unwrap()
    }

    /// Persist a schema version as `{table_path}/schema/schema-{id}` JSON so
    /// `SchemaManager::schema` can resolve old-file schemas at read time. The
    /// write path only stamps `DataFileMeta.schema_id`; schema files are
    /// normally written by the catalog, which these fixtures bypass. Follows
    /// the `write_schema_file` pattern from the table_scan tests.
    async fn write_schema_file(table: &Table, schema: &TableSchema) {
        let path = table.schema_manager().schema_path(schema.id());
        let dir = path.rsplit_once('/').map(|(dir, _)| dir).unwrap();
        table.file_io().mkdirs(dir).await.unwrap();
        let json = serde_json::to_vec(schema).unwrap();
        table
            .file_io()
            .new_output(&path)
            .unwrap()
            .write(bytes::Bytes::from(json))
            .await
            .unwrap();
    }

    async fn write_commit(table: &Table, batch: &RecordBatch) {
        let mut tw = TableWrite::new(table, "test-user".to_string()).unwrap();
        tw.write_arrow_batch(batch).await.unwrap();
        let msgs = tw.prepare_commit().await.unwrap();
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(msgs)
            .await
            .unwrap();
    }

    async fn write_deletion_file(
        file_io: &FileIO,
        table_path: &str,
        deleted_rows: &[u32],
    ) -> DeletionFile {
        let path = format!("{table_path}/index/dv");
        file_io
            .mkdirs(&format!("{table_path}/index/"))
            .await
            .unwrap();
        let bitmap = deleted_rows.iter().copied().collect::<RoaringBitmap>();
        let bytes = DeletionVector::from_bitmap(bitmap)
            .serialize_to_bytes()
            .unwrap();
        let bitmap_length = i32::from_be_bytes(bytes[0..4].try_into().unwrap());
        file_io
            .new_output(&path)
            .unwrap()
            .write(Bytes::from(bytes))
            .await
            .unwrap();
        DeletionFile::new(
            path,
            0,
            i64::from(bitmap_length),
            Some(deleted_rows.len() as i64),
        )
    }

    async fn read_rows(
        table: &Table,
        projection: Option<&[&str]>,
        filter: Option<Predicate>,
    ) -> Vec<RecordBatch> {
        let mut rb = table.new_read_builder();
        if let Some(cols) = projection {
            rb.with_projection(cols).unwrap();
        }
        if let Some(f) = filter {
            rb.with_filter(f);
        }
        let plan = rb.new_scan().plan().await.unwrap();
        let read = rb.new_read().unwrap();
        futures::TryStreamExt::try_collect(read.to_arrow(plan.splits()).unwrap())
            .await
            .unwrap()
    }

    fn int_column(batches: &[RecordBatch], name: &str) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|b| {
                let idx = b.schema().index_of(name).unwrap();
                let arr = b.column(idx).as_any().downcast_ref::<Int32Array>().unwrap();
                (0..arr.len()).map(|i| arr.value(i)).collect::<Vec<_>>()
            })
            .collect()
    }

    fn dummy_data_file(name: String) -> DataFileMeta {
        DataFileMeta {
            file_name: name,
            file_size: 128,
            row_count: 1,
            min_key: Vec::new(),
            max_key: Vec::new(),
            key_stats: BinaryTableStats::new(Vec::new(), Vec::new(), Vec::new()),
            value_stats: BinaryTableStats::new(Vec::new(), Vec::new(), Vec::new()),
            min_sequence_number: 0,
            max_sequence_number: 0,
            schema_id: 0,
            level: 0,
            extra_files: Vec::new(),
            creation_time: None,
            delete_row_count: Some(0),
            embedded_index: None,
            file_source: None,
            value_stats_cols: None,
            external_path: None,
            first_row_id: None,
            write_cols: None,
            column_max_sequence_numbers: None,
        }
    }

    /// Java-compatible DV merge-on-read is a batch visibility override: the
    /// default still hides uncompacted level-0 files, while a dynamic override
    /// includes them and merges overlapping key versions. A tiny split target
    /// makes this also catch planners that incorrectly separate overlapping
    /// files into independent raw splits.
    #[tokio::test]
    async fn dv_merge_on_read_exposes_and_merges_level_zero_files() {
        let file_io = test_file_io();
        let table_path = "memory:/dv_merge_on_read_level_zero";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("deletion-vectors.enabled", "true"),
                ("source.split.target-size", "1b"),
                ("source.split.open-file-cost", "1b"),
            ],
        );

        write_commit(&table, &int_batch(vec![1, 2], vec![Some(10), Some(20)])).await;
        write_commit(&table, &int_batch(vec![1, 3], vec![Some(11), Some(30)])).await;

        let hidden_plan = table.new_read_builder().new_scan().plan().await.unwrap();
        assert!(
            hidden_plan.splits().is_empty(),
            "DV batch reads must keep hiding level-0 files by default"
        );

        let merge_on_read = table.copy_with_options(HashMap::from([(
            "deletion-vectors.merge-on-read".to_string(),
            "true".to_string(),
        )]));
        let read_builder = merge_on_read.new_read_builder();
        let plan = read_builder.new_scan().plan().await.unwrap();
        assert_eq!(
            plan.splits().len(),
            1,
            "overlapping versions must share one split"
        );
        assert_eq!(plan.splits()[0].data_files().len(), 2);
        assert!(!plan.splits()[0].raw_convertible());

        let batches = read_builder
            .new_read()
            .unwrap()
            .to_arrow(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(int_column(&batches, "id"), vec![1, 2, 3]);
        assert_eq!(int_column(&batches, "value"), vec![11, 20, 30]);

        let stale_filter = PredicateBuilder::new(merge_on_read.schema().fields())
            .equal("value", Datum::Int(10))
            .unwrap();
        let stale_batches = read_rows(&merge_on_read, None, Some(stale_filter)).await;
        assert_eq!(
            stale_batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            0,
            "a predicate matching only the superseded L0 value must not resurrect it"
        );
    }

    #[tokio::test]
    async fn dv_merge_on_read_supports_partial_update_and_aggregation() {
        for (engine, options, second_value, expected) in [
            ("partial-update", vec![], None, 10),
            (
                "aggregation",
                vec![("fields.value.aggregate-function", "sum")],
                Some(5),
                15,
            ),
        ] {
            let file_io = test_file_io();
            let table_path = format!("memory:/dv_merge_on_read_{engine}");
            setup_dirs(&file_io, &table_path).await;
            let mut table_options = vec![
                ("merge-engine", engine),
                ("source.split.target-size", "1b"),
                ("source.split.open-file-cost", "1b"),
            ];
            table_options.extend(options);
            let table = pk_table(&file_io, &table_path, &table_options);

            write_commit(&table, &int_batch(vec![1, 2], vec![Some(10), Some(20)])).await;
            write_commit(&table, &int_batch(vec![1, 3], vec![second_value, Some(30)])).await;

            // The Rust writer does not yet support DV compaction for these
            // merge engines. Read the real L0 files through a DV-enabled view
            // of the same table, as a Java-written table would be read.
            let read_table = table.copy_with_options(HashMap::from([
                ("deletion-vectors.enabled".to_string(), "true".to_string()),
                (
                    "deletion-vectors.merge-on-read".to_string(),
                    "true".to_string(),
                ),
            ]));

            let plan = read_table
                .new_read_builder()
                .new_scan()
                .plan()
                .await
                .unwrap();
            assert_eq!(plan.splits().len(), 1, "overlapping L0 files must merge");
            assert!(!plan.splits()[0].raw_convertible());
            let batches = read_rows(&read_table, None, None).await;
            assert_eq!(int_column(&batches, "id"), vec![1, 2, 3]);
            assert_eq!(int_column(&batches, "value"), vec![expected, 20, 30]);

            let fields = read_table.schema().fields().to_vec();
            let merged_filter = PredicateBuilder::new(&fields)
                .equal("value", Datum::Int(expected))
                .unwrap();
            let filtered = read_rows(&read_table, Some(&["id"]), Some(merged_filter)).await;
            assert_eq!(int_column(&filtered, "id"), vec![1]);
            if engine == "aggregation" {
                let input_filter = PredicateBuilder::new(&fields)
                    .equal("value", Datum::Int(10))
                    .unwrap();
                let stale = read_rows(&read_table, None, Some(input_filter)).await;
                assert_eq!(
                    stale.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    0,
                    "an unmerged input value must not leak"
                );
            }
        }
    }

    /// A compacted file's DV must be applied before its surviving values are
    /// merged with an L0 file, while a materialized compacted-only split stays
    /// on the raw path. This exercises both routes for each merge function.
    #[tokio::test]
    async fn partial_update_and_aggregation_apply_dv_before_merge() {
        for (engine, options, second_value, expected) in [
            ("partial-update", vec![], None, 10),
            (
                "aggregation",
                vec![("fields.value.aggregate-function", "sum")],
                Some(5),
                15,
            ),
        ] {
            let file_io = test_file_io();
            let table_path = format!("memory:/dv_compacted_and_l0_{engine}");
            setup_dirs(&file_io, &table_path).await;
            let mut table_options = vec![("merge-engine", engine)];
            table_options.extend(options);
            let table = pk_table(&file_io, &table_path, &table_options);
            write_commit(&table, &int_batch(vec![1, 2], vec![Some(10), Some(20)])).await;
            write_commit(&table, &int_batch(vec![1, 3], vec![second_value, Some(30)])).await;
            write_commit(&table, &int_batch(vec![4], vec![Some(40)])).await;

            let all_files = table
                .new_read_builder()
                .new_scan()
                .with_scan_all_files()
                .plan()
                .await
                .unwrap();
            let mut files = all_files
                .splits()
                .iter()
                .flat_map(|split| split.data_files().iter().cloned())
                .collect::<Vec<_>>();
            files.sort_by_key(|file| file.min_sequence_number);
            assert_eq!(files.len(), 3);
            files[0].level = 1;
            files[2].level = 1;
            let deletion_file = write_deletion_file(&file_io, &table_path, &[1]).await;
            let split_builder = || {
                DataSplitBuilder::new()
                    .with_snapshot(2)
                    .with_partition(BinaryRow::new(0))
                    .with_bucket(0)
                    .with_bucket_path(format!("{table_path}/bucket-0"))
                    .with_total_buckets(1)
            };
            let read_table = table.copy_with_options(HashMap::from([(
                "deletion-vectors.enabled".to_string(),
                "true".to_string(),
            )]));
            let read = read_table.new_read_builder().new_read().unwrap();

            let raw_split = split_builder()
                .with_data_files(vec![files[0].clone()])
                .with_data_deletion_files(vec![Some(deletion_file.clone())])
                .with_raw_convertible(true)
                .build()
                .unwrap();
            let raw_batches = read
                .to_arrow(&[raw_split])
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(int_column(&raw_batches, "id"), vec![1]);
            assert_eq!(int_column(&raw_batches, "value"), vec![10]);

            let merge_split = split_builder()
                .with_data_files(files[..2].to_vec())
                .with_data_deletion_files(vec![Some(deletion_file), None])
                .with_raw_convertible(false)
                .build()
                .unwrap();
            let disjoint_raw_split = split_builder()
                .with_data_files(vec![files[2].clone()])
                .with_raw_convertible(true)
                .build()
                .unwrap();
            let merged_batches = read
                .to_arrow(&[merge_split, disjoint_raw_split])
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let mut rows = int_column(&merged_batches, "id")
                .into_iter()
                .zip(int_column(&merged_batches, "value"))
                .collect::<Vec<_>>();
            rows.sort_unstable_by_key(|row| row.0);
            assert_eq!(rows, vec![(1, expected), (3, 30), (4, 40)]);
        }
    }

    #[tokio::test]
    async fn dynamic_dv_merge_on_read_is_ignored_without_deletion_vectors() {
        let file_io = test_file_io();
        let table_path = "memory:/ignored_dynamic_dv_merge_on_read";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);
        write_commit(&table, &int_batch(vec![1, 2], vec![Some(10), Some(20)])).await;
        write_commit(&table, &int_batch(vec![1, 3], vec![Some(11), Some(30)])).await;

        let merge_on_read = table.copy_with_options(HashMap::from([(
            "deletion-vectors.merge-on-read".to_string(),
            "true".to_string(),
        )]));
        let batches = read_rows(&merge_on_read, None, None).await;
        assert_eq!(int_column(&batches, "id"), vec![1, 2, 3]);
        assert_eq!(int_column(&batches, "value"), vec![11, 20, 30]);
    }

    /// A MOR split can contain both uncompacted records and compacted source
    /// files with deletion vectors. DV filtering must happen per physical file
    /// before the surviving records enter the key merge; otherwise a deleted
    /// key with no replacement is resurrected.
    #[tokio::test]
    async fn dv_merge_on_read_applies_deletion_vectors_before_key_merge() {
        for (engine, expected) in [
            ("deduplicate", 11),
            ("partial-update", 11),
            ("aggregation", 21),
        ] {
            let file_io = test_file_io();
            let table_path = "memory:/dv_merge_on_read_with_dv";
            setup_dirs(&file_io, table_path).await;
            let table = pk_table(
                &file_io,
                table_path,
                &[
                    ("merge-engine", engine),
                    ("deletion-vectors.enabled", "true"),
                    ("deletion-vectors.merge-on-read", "true"),
                ],
            );
            let table = if engine == "aggregation" {
                table.copy_with_options(HashMap::from([(
                    "fields.value.aggregate-function".into(),
                    "sum".into(),
                )]))
            } else {
                table
            };

            write_commit(&table, &int_batch(vec![1, 2], vec![Some(10), Some(20)])).await;
            write_commit(&table, &int_batch(vec![1, 3], vec![Some(11), Some(30)])).await;

            let all_files = table
                .new_read_builder()
                .new_scan()
                .with_scan_all_files()
                .plan()
                .await
                .unwrap();
            let mut files = all_files
                .splits()
                .iter()
                .flat_map(|split| split.data_files().iter().cloned())
                .collect::<Vec<_>>();
            files.sort_by_key(|file| file.min_sequence_number);
            assert_eq!(files.len(), 2);
            files[0].level = 1;

            let deletion_file = write_deletion_file(&file_io, table_path, &[1]).await;
            let split = DataSplitBuilder::new()
                .with_snapshot(2)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{table_path}/bucket-0"))
                .with_total_buckets(1)
                .with_data_files(files)
                .with_data_deletion_files(vec![Some(deletion_file), None])
                .with_raw_convertible(false)
                .build()
                .unwrap();

            let batches = table
                .new_read_builder()
                .new_read()
                .unwrap()
                .to_arrow(&[split])
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(int_column(&batches, "id"), vec![1, 3]);
            assert_eq!(int_column(&batches, "value"), vec![expected, 30]);
        }
    }

    /// Disjoint files in one split are consumed as sequential merge groups. A
    /// DV attached to a late file must not be read before an earlier group can
    /// emit its output.
    #[tokio::test]
    async fn dv_merge_on_read_loads_deletion_vectors_per_file() {
        let file_io = test_file_io();
        let table_path = "memory:/dv_merge_on_read_lazy_dv";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("deletion-vectors.enabled", "true"),
                ("deletion-vectors.merge-on-read", "true"),
            ],
        );
        write_schema_file(&table, table.schema()).await;

        let mut files = Vec::new();
        for i in 0..10 {
            files.push(
                write_multi_row_group_kv_file(
                    &file_io,
                    table_path,
                    &format!("part-{i}.parquet"),
                    i * 1_000,
                    i64::from(i),
                    i,
                )
                .await,
            );
        }
        let mut deletion_files = vec![None; files.len()];
        deletion_files[9] = Some(DeletionFile::new(
            format!("{table_path}/index/not-yet-read.dv"),
            0,
            1,
            Some(1),
        ));
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(files)
            .with_data_deletion_files(deletion_files)
            .with_raw_convertible(false)
            .build()
            .unwrap();

        let mut stream = table
            .new_read_builder()
            .new_read()
            .unwrap()
            .to_arrow(&[split])
            .unwrap();
        let first = stream
            .next()
            .await
            .expect("the first output batch")
            .expect("a late deletion vector must be loaded lazily");
        // These delete-free files form one run, which streams without the
        // merge, so the first batch is one input batch.
        assert!(first.num_rows() > 0);

        let err = stream.try_collect::<Vec<_>>().await.unwrap_err();
        assert!(
            err.to_string().contains("not-yet-read.dv"),
            "the late file must still surface its missing DV when reached: {err:?}"
        );
    }

    fn int_key(value: i32) -> Vec<u8> {
        let mut builder = crate::spec::BinaryRowBuilder::new(1);
        builder.write_int(0, value);
        builder.build_serialized()
    }

    fn nullable_int_key(value: Option<i32>) -> Vec<u8> {
        match value {
            Some(value) => int_key(value),
            None => {
                let mut builder = crate::spec::BinaryRowBuilder::new(1);
                builder.set_null_at(0);
                builder.build_serialized()
            }
        }
    }

    async fn write_multi_row_group_kv_file(
        file_io: &FileIO,
        table_path: &str,
        file_name: &str,
        start_id: i32,
        sequence: i64,
        value: i32,
    ) -> DataFileMeta {
        let schema = crate::arrow::build_target_arrow_schema(&[
            DataField::new(
                SEQUENCE_NUMBER_FIELD_ID,
                SEQUENCE_NUMBER_FIELD_NAME.to_string(),
                DataType::BigInt(BigIntType::new()),
            ),
            DataField::new(
                VALUE_KIND_FIELD_ID,
                VALUE_KIND_FIELD_NAME.to_string(),
                DataType::TinyInt(TinyIntType::new()),
            ),
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "value".to_string(), DataType::Int(IntType::new())),
        ])
        .unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_value(sequence, 128)),
                Arc::new(Int8Array::from_value(0, 128)),
                Arc::new(Int32Array::from_iter_values(start_id..start_id + 128)),
                Arc::new(Int32Array::from_value(value, 128)),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(64))
            .set_dictionary_enabled(false)
            .build();
        let mut bytes = Vec::new();
        {
            let mut writer = AsyncArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
            writer.write(&batch).await.unwrap();
            writer.close().await.unwrap();
        }
        let parquet_bytes = bytes::Bytes::from(bytes);
        let metadata = ParquetMetaDataReader::new()
            .parse_and_finish(&parquet_bytes)
            .unwrap();
        assert_eq!(metadata.num_row_groups(), 2);

        let bucket_path = format!("{table_path}/bucket-0");
        file_io.mkdirs(&format!("{bucket_path}/")).await.unwrap();
        file_io
            .new_output(&format!("{bucket_path}/{file_name}"))
            .unwrap()
            .write(parquet_bytes.clone())
            .await
            .unwrap();

        let mut file = dummy_data_file(file_name.to_string());
        file.file_size = parquet_bytes.len() as i64;
        file.row_count = 128;
        file.min_key = int_key(start_id);
        file.max_key = int_key(start_id + 127);
        file
    }

    fn kv_reader_with_budget(table: &Table, budget: Arc<ReadBudget>) -> KeyValueFileReader {
        let core_options = table.schema().core_options();
        KeyValueFileReader::new(
            table.file_io().clone(),
            KeyValueReadConfig {
                table_name: table.identifier().full_name(),
                table_options: table.schema().options().clone(),
                schema_manager: table.schema_manager().clone(),
                table_schema_id: table.schema().id(),
                table_fields: table.schema().fields().to_vec(),
                read_type: table.schema().fields().to_vec(),
                predicates: Vec::new(),
                primary_keys: table.schema().trimmed_primary_keys(),
                partition_fields: table.schema().partition_fields(),
                table_primary_keys: table.schema().primary_keys().to_vec(),
                delete_not_null_fields: table.delete_not_null_fields().unwrap(),
                merge_engine: core_options.merge_engine().unwrap(),
                sequence_fields: Vec::new(),
                read_batch_size: core_options.read_batch_size().unwrap(),
                merge_splits: true,
                max_merge_input_streams: None,
                parquet_read_budget: Some(budget),
                mosaic_prefetch: MosaicPrefetchOptions::default(),
            },
        )
    }

    #[test]
    fn retain_primary_key_conjuncts_semantics() {
        let fields = vec![
            DataField::new(0, "id".to_string(), PaimonDataType::Int(IntType::new())),
            DataField::new(1, "value".to_string(), PaimonDataType::Int(IntType::new())),
        ];
        let pks = vec!["id".to_string()];
        let pb = PredicateBuilder::new(&fields);

        // Plain PK leaf: kept. Plain non-PK leaf: dropped.
        let kept =
            retain_primary_key_conjuncts(&[pb.equal("id", Datum::Int(1)).unwrap()], &fields, &pks);
        assert_eq!(kept.len(), 1);
        let dropped = retain_primary_key_conjuncts(
            &[pb.equal("value", Datum::Int(1)).unwrap()],
            &fields,
            &pks,
        );
        assert!(dropped.is_empty());

        // Mixed AND keeps the PK child only.
        let mixed = Predicate::and(vec![
            pb.equal("id", Datum::Int(1)).unwrap(),
            pb.equal("value", Datum::Int(2)).unwrap(),
        ]);
        let kept = retain_primary_key_conjuncts(&[mixed], &fields, &pks);
        assert_eq!(kept.len(), 1);
        assert!(matches!(&kept[0], Predicate::Leaf { index: 0, .. }));

        // OR with a non-PK child: dropped entirely (cannot be tightened).
        let or = Predicate::or(vec![
            pb.equal("id", Datum::Int(1)).unwrap(),
            pb.equal("value", Datum::Int(2)).unwrap(),
        ]);
        assert!(retain_primary_key_conjuncts(&[or], &fields, &pks).is_empty());

        // Constant predicates reference no columns and must survive the PK
        // trim verbatim. The post-merge residual (full predicate set) would
        // still mask every row to false if AlwaysFalse were dropped here, but
        // the scan/pushdown layers would lose their prune-everything fast
        // path (stats_filter treats any AlwaysFalse as prune-all).
        let kept = retain_primary_key_conjuncts(&[Predicate::AlwaysFalse], &fields, &pks);
        assert_eq!(kept.len(), 1);
        assert!(matches!(&kept[0], Predicate::AlwaysFalse));
        let kept = retain_primary_key_conjuncts(&[Predicate::AlwaysTrue], &fields, &pks);
        assert_eq!(kept.len(), 1);
        assert!(matches!(&kept[0], Predicate::AlwaysTrue));
    }

    #[test]
    fn widen_partial_update_projection_with_sequence_fields() {
        let table_fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "version".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "price".to_string(), DataType::Int(IntType::new())),
        ];
        let options = HashMap::from([
            ("merge-engine".to_string(), "partial-update".to_string()),
            (
                "fields.version.sequence-group".to_string(),
                "price".to_string(),
            ),
        ]);

        let widened = widen_partial_update_sequence_group_fields(
            MergeEngine::PartialUpdate,
            &options,
            &table_fields,
            &["id".to_string()],
            vec![table_fields[2].clone()],
        )
        .unwrap();

        assert_eq!(
            widened.iter().map(DataField::name).collect::<Vec<_>>(),
            vec!["price", "version"]
        );
    }

    #[tokio::test]
    async fn kv_merge_rejects_too_many_sorted_runs_on_read_path() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_merge_fan_in_limit";
        let table = pk_table(&file_io, table_path, &[]);
        let core_options = table.schema().core_options();
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(
                (0..257)
                    .map(|i| dummy_data_file(format!("file-{i}.parquet")))
                    .collect(),
            )
            .build()
            .unwrap();
        let reader = KeyValueFileReader::new(
            table.file_io().clone(),
            KeyValueReadConfig {
                table_name: table.identifier().full_name(),
                table_options: table.schema().options().clone(),
                schema_manager: table.schema_manager().clone(),
                table_schema_id: table.schema().id(),
                table_fields: table.schema().fields().to_vec(),
                read_type: table.schema().fields().to_vec(),
                predicates: Vec::new(),
                primary_keys: table.schema().trimmed_primary_keys(),
                partition_fields: table.schema().partition_fields(),
                table_primary_keys: table.schema().primary_keys().to_vec(),
                delete_not_null_fields: table.delete_not_null_fields().unwrap(),
                merge_engine: core_options.merge_engine().unwrap(),
                sequence_fields: Vec::new(),
                read_batch_size: core_options.read_batch_size().unwrap(),
                merge_splits: true,
                max_merge_input_streams: Some(256),
                parquet_read_budget: None,
                mosaic_prefetch: MosaicPrefetchOptions::default(),
            },
        );

        let err = reader
            .read(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Unsupported { message } if message.contains("sorted-run input streams")),
            "KV merge must fail before opening an unbounded number of sorted-run inputs"
        );
    }

    #[tokio::test]
    async fn dv_mor_table_read_bounds_merge_fan_in() {
        let file_io = test_file_io();
        let table_path = "memory:/dv_mor_merge_fan_in_limit";
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("deletion-vectors.enabled", "true"),
                ("deletion-vectors.merge-on-read", "true"),
            ],
        );
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(
                (0..257)
                    .map(|i| dummy_data_file(format!("file-{i}.parquet")))
                    .collect(),
            )
            .build()
            .unwrap();

        let err = table
            .new_read_builder()
            .new_read()
            .unwrap()
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err();
        assert!(
            matches!(err, Error::Unsupported { message } if message.contains("sorted-run input streams")),
            "DV merge-on-read must reject unbounded production merge fan-in"
        );
    }

    #[test]
    fn sorted_run_planning_limits_each_section_to_overlap_depth() {
        let file = |name: &str, min: i32, max: i32| {
            let mut file = dummy_data_file(name.to_string());
            file.min_key = int_key(min);
            file.max_key = int_key(max);
            file
        };
        let split = Arc::new(
            DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path("memory:/sorted-run-plan/bucket-0".to_string())
                .with_total_buckets(1)
                .with_data_files(vec![
                    file("a", 1, 10),
                    file("b", 5, 15),
                    file("c", 20, 30),
                    file("d", 25, 35),
                    file("e", 40, 50),
                    file("f", 45, 55),
                ])
                .build()
                .unwrap(),
        );
        let comparator =
            super::super::merge_tree_split_generator::KeyComparator::new(vec![DataType::Int(
                IntType::new(),
            )]);

        let grouped = plan_merge_groups(std::slice::from_ref(&split), Some(&comparator), false);
        assert_eq!(grouped.len(), 3);
        assert!(grouped.iter().all(|section| section.len() == 2));

        let fallback = plan_merge_groups(std::slice::from_ref(&split), None, false);
        assert_eq!(fallback.len(), 1);
        assert_eq!(fallback[0].len(), 6);
    }

    #[test]
    fn sorted_run_planning_merges_disjoint_sections_across_splits() {
        let file = |name: String, key: i32| {
            let mut file = dummy_data_file(name);
            file.min_key = int_key(key);
            file.max_key = int_key(key);
            file
        };
        let split = |path: &str, files| {
            Arc::new(
                DataSplitBuilder::new()
                    .with_snapshot(1)
                    .with_partition(BinaryRow::new(0))
                    .with_bucket(0)
                    .with_bucket_path(path.to_string())
                    .with_total_buckets(1)
                    .with_data_files(files)
                    .build()
                    .unwrap(),
            )
        };
        let first = split(
            "memory:/sorted-run-plan/first",
            (0..129)
                .map(|index| file(format!("first-{index}"), index * 4))
                .collect(),
        );
        let second = split(
            "memory:/sorted-run-plan/second",
            (0..128)
                .map(|index| file(format!("second-{index}"), index * 4 + 2))
                .collect(),
        );
        let comparator =
            super::super::merge_tree_split_generator::KeyComparator::new(vec![DataType::Int(
                IntType::new(),
            )]);

        let grouped = plan_merge_groups(&[first, second], Some(&comparator), true);
        assert_eq!(grouped.len(), 1);
        assert_eq!(grouped[0].len(), 1, "global overlap depth is one");
        ensure_merge_input_limit(grouped[0].len(), Some(256)).unwrap();
        let files = &grouped[0][0].files;
        assert_eq!(files.len(), 257);
        assert_eq!(
            files
                .iter()
                .take(4)
                .map(|file| file.file.file_name.as_str())
                .collect::<Vec<_>>(),
            vec!["first-0", "second-0", "first-1", "second-1"]
        );
        for file in files {
            let expected_path = if file.file.file_name.starts_with("first-") {
                "memory:/sorted-run-plan/first"
            } else {
                "memory:/sorted-run-plan/second"
            };
            assert_eq!(file.split.bucket_path(), expected_path);
        }
    }

    #[tokio::test]
    async fn kv_input_decode_and_merge_output_honor_read_batch_size() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_read_batch_size";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[("read.batch-size", "2")]);

        write_commit(
            &table,
            &int_batch(
                vec![1, 2, 3, 4, 5],
                vec![Some(10), Some(20), Some(30), Some(40), Some(50)],
            ),
        )
        .await;
        write_commit(
            &table,
            &int_batch(
                vec![1, 2, 3, 4, 5],
                vec![Some(11), Some(21), Some(31), Some(41), Some(51)],
            ),
        )
        .await;

        let read_builder = table.new_read_builder();
        let plan = read_builder.new_scan().plan().await.unwrap();
        let core_options = table.schema().core_options();
        let input_batch_sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let reader = KeyValueFileReader::new(
            table.file_io().clone(),
            KeyValueReadConfig {
                table_name: table.identifier().full_name(),
                table_options: table.schema().options().clone(),
                schema_manager: table.schema_manager().clone(),
                table_schema_id: table.schema().id(),
                table_fields: table.schema().fields().to_vec(),
                read_type: table.schema().fields().to_vec(),
                predicates: Vec::new(),
                primary_keys: table.schema().trimmed_primary_keys(),
                partition_fields: table.schema().partition_fields(),
                table_primary_keys: table.schema().primary_keys().to_vec(),
                delete_not_null_fields: table.delete_not_null_fields().unwrap(),
                merge_engine: core_options.merge_engine().unwrap(),
                sequence_fields: core_options
                    .sequence_fields()
                    .iter()
                    .map(|field| field.to_string())
                    .collect(),
                read_batch_size: core_options.read_batch_size().unwrap(),
                merge_splits: false,
                max_merge_input_streams: None,
                parquet_read_budget: None,
                mosaic_prefetch: MosaicPrefetchOptions::default(),
            },
        )
        .with_input_batch_sizes(input_batch_sizes.clone());
        let batches = reader
            .read(plan.splits())
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let mut decoded_batch_sizes = input_batch_sizes.lock().unwrap().clone();
        decoded_batch_sizes.sort_unstable();
        assert_eq!(decoded_batch_sizes, vec![1, 1, 2, 2, 2, 2]);
        let output_batch_sizes: Vec<usize> = batches.iter().map(|b| b.num_rows()).collect();
        assert_eq!(
            output_batch_sizes,
            vec![2, 2, 1],
            "merge output follows read.batch-size"
        );
        assert_eq!(int_column(&batches, "value"), vec![11, 21, 31, 41, 51]);
    }

    #[tokio::test]
    async fn kv_merge_with_multiple_runs_does_not_deadlock() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_shared_parquet_budget";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("read.batch-size", "1"),
                ("read.parquet.row-group.parallelism", "2"),
            ],
        );
        let first =
            write_multi_row_group_kv_file(&file_io, table_path, "first.parquet", 0, 0, 10).await;
        let second =
            write_multi_row_group_kv_file(&file_io, table_path, "second.parquet", 0, 1, 11).await;
        let split = Arc::new(
            DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{table_path}/bucket-0"))
                .with_total_buckets(1)
                .with_data_files(vec![first, second])
                .build()
                .unwrap(),
        );
        let comparator =
            super::super::merge_tree_split_generator::KeyComparator::new(vec![DataType::Int(
                IntType::new(),
            )]);
        let planned = plan_merge_groups(std::slice::from_ref(&split), Some(&comparator), false);
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].len(), 2);
        for limit in [None, Some(0), Some(1024 * 1024)] {
            let core_options = table.schema().core_options();
            let budget = ReadBudget::new(2, 256 << 20).unwrap();
            let resources = limit.map(|limit| {
                crate::resource::ResourceContext::builder()
                    .memory_limit(limit)
                    .build()
                    .unwrap()
            });
            let budget = match &resources {
                Some(resources) => budget.with_resources(resources.clone()),
                None => budget,
            };
            let reader = KeyValueFileReader::new(
                table.file_io().clone(),
                KeyValueReadConfig {
                    table_name: table.identifier().full_name(),
                    table_options: table.schema().options().clone(),
                    schema_manager: table.schema_manager().clone(),
                    table_schema_id: table.schema().id(),
                    table_fields: table.schema().fields().to_vec(),
                    read_type: table.schema().fields().to_vec(),
                    predicates: Vec::new(),
                    primary_keys: table.schema().trimmed_primary_keys(),
                    partition_fields: table.schema().partition_fields(),
                    table_primary_keys: table.schema().primary_keys().to_vec(),
                    delete_not_null_fields: table.delete_not_null_fields().unwrap(),
                    merge_engine: core_options.merge_engine().unwrap(),
                    sequence_fields: Vec::new(),
                    read_batch_size: core_options.read_batch_size().unwrap(),
                    merge_splits: false,
                    max_merge_input_streams: None,
                    parquet_read_budget: Some(Arc::new(budget)),
                    mosaic_prefetch: MosaicPrefetchOptions::default(),
                },
            );
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                reader
                    .read(std::slice::from_ref(split.as_ref()))
                    .unwrap()
                    .try_collect::<Vec<_>>(),
            )
            .await
            .expect("multiple sorted-run inputs must not deadlock on shared Parquet permits");
            if limit == Some(0) {
                assert!(matches!(
                    result,
                    Err(crate::Error::ResourceExhausted { .. })
                ));
            } else {
                let batches = result.unwrap();

                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    128
                );
                drop(batches);
                if let Some(resources) = &resources {
                    assert!(resources.metrics().peak_reserved_memory_bytes > 0);
                }
            }
            if let Some(resources) = resources {
                assert_eq!(resources.metrics().reserved_memory_bytes, 0);
            }
        }
    }

    #[tokio::test]
    async fn single_sorted_run_uses_shared_budget_across_files() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_single_run_shared_budget";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("read.batch-size", "1"),
                ("read.parquet.row-group.parallelism", "1"),
            ],
        );
        write_schema_file(&table, table.schema()).await;
        let low =
            write_multi_row_group_kv_file(&file_io, table_path, "low.parquet", 0, 0, 10).await;
        let high =
            write_multi_row_group_kv_file(&file_io, table_path, "high.parquet", 200, 0, 20).await;
        let split = Arc::new(
            DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{table_path}/bucket-0"))
                .with_total_buckets(1)
                .with_data_files(vec![high, low])
                .build()
                .unwrap(),
        );
        let comparator =
            super::super::merge_tree_split_generator::KeyComparator::new(vec![DataType::Int(
                IntType::new(),
            )]);
        let planned = plan_merge_groups(std::slice::from_ref(&split), Some(&comparator), true);
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].len(), 1);
        assert_eq!(planned[0][0].files.len(), 2);

        let reader =
            kv_reader_with_budget(&table, Arc::new(ReadBudget::new(1, 256 << 20).unwrap()));
        let batches = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            reader
                .read(std::slice::from_ref(split.as_ref()))
                .unwrap()
                .try_collect::<Vec<_>>(),
        )
        .await
        .expect("one sorted run must reuse a single shared Parquet permit across files")
        .unwrap();

        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            256
        );
    }

    #[tokio::test]
    async fn concurrent_single_runs_share_one_parquet_budget() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_concurrent_single_run_budget";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("read.batch-size", "1"),
                ("read.parquet.row-group.parallelism", "1"),
            ],
        );
        write_schema_file(&table, table.schema()).await;
        let first_low =
            write_multi_row_group_kv_file(&file_io, table_path, "first-low.parquet", 0, 0, 10)
                .await;
        let first_high =
            write_multi_row_group_kv_file(&file_io, table_path, "first-high.parquet", 200, 0, 20)
                .await;
        let second_low =
            write_multi_row_group_kv_file(&file_io, table_path, "second-low.parquet", 400, 0, 30)
                .await;
        let second_high =
            write_multi_row_group_kv_file(&file_io, table_path, "second-high.parquet", 600, 0, 40)
                .await;
        let split = |files| {
            DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{table_path}/bucket-0"))
                .with_total_buckets(1)
                .with_data_files(files)
                .build()
                .unwrap()
        };
        let first_split = split(vec![first_high, first_low]);
        let second_split = split(vec![second_high, second_low]);
        let budget = Arc::new(ReadBudget::new(1, 256 << 20).unwrap());
        let first_reader = kv_reader_with_budget(&table, budget.clone());
        let second_reader = kv_reader_with_budget(&table, budget);

        let (first_batches, second_batches) =
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::try_join!(
                    first_reader
                        .read(&[first_split])
                        .unwrap()
                        .try_collect::<Vec<_>>(),
                    second_reader
                        .read(&[second_split])
                        .unwrap()
                        .try_collect::<Vec<_>>()
                )
            })
            .await
            .expect("concurrent single-run readers must make progress with one shared permit")
            .unwrap();

        assert_eq!(
            first_batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            256
        );
        assert_eq!(
            second_batches
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            256
        );
    }

    /// Writes one KV file with the given keys and row kinds, recorded with
    /// `delete_row_count = Some(0)` as Rust writers did before #318.
    async fn write_legacy_kv_file(
        file_io: &FileIO,
        table_path: &str,
        file_name: &str,
        rows: &[(i32, i8)],
    ) -> DataFileMeta {
        let schema = crate::arrow::build_target_arrow_schema(&[
            DataField::new(
                SEQUENCE_NUMBER_FIELD_ID,
                SEQUENCE_NUMBER_FIELD_NAME.to_string(),
                DataType::BigInt(BigIntType::new()),
            ),
            DataField::new(
                VALUE_KIND_FIELD_ID,
                VALUE_KIND_FIELD_NAME.to_string(),
                DataType::TinyInt(TinyIntType::new()),
            ),
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "value".to_string(), DataType::Int(IntType::new())),
        ])
        .unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_value(0, rows.len())),
                Arc::new(Int8Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|row| row.0))),
                Arc::new(Int32Array::from_value(0, rows.len())),
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        {
            let mut writer = AsyncArrowWriter::try_new(&mut bytes, schema, None).unwrap();
            writer.write(&batch).await.unwrap();
            writer.close().await.unwrap();
        }
        let bucket_path = format!("{table_path}/bucket-0");
        file_io.mkdirs(&format!("{bucket_path}/")).await.unwrap();
        file_io
            .new_output(&format!("{bucket_path}/{file_name}"))
            .unwrap()
            .write(bytes::Bytes::from(bytes.clone()))
            .await
            .unwrap();

        let mut file = dummy_data_file(file_name.to_string());
        file.file_size = bytes.len() as i64;
        file.row_count = rows.len() as i64;
        file.min_key = int_key(rows[0].0);
        file.max_key = int_key(rows[rows.len() - 1].0);
        file
    }

    #[tokio::test]
    async fn single_run_read_drops_retracts_hidden_by_legacy_metadata() {
        let file_io = test_file_io();
        let adds = [(1, 0), (2, 0)];
        let retract = [(3, 3)];
        for (options, expected) in [
            (vec![], Some(vec![1, 2])),
            (vec![("merge-engine", "first-row")], None),
            (
                vec![("merge-engine", "first-row"), ("ignore-delete", "true")],
                Some(vec![1, 2]),
            ),
            (vec![("merge-engine", "aggregation")], Some(vec![1, 2])),
            (vec![("merge-engine", "partial-update")], Some(vec![1, 2])),
        ] {
            let table_path = "memory:/kv_legacy_retract";
            let table = pk_table(&file_io, table_path, &options);
            write_schema_file(&table, table.schema()).await;
            let a = write_legacy_kv_file(&file_io, table_path, "a.parquet", &adds).await;
            let b = write_legacy_kv_file(&file_io, table_path, "b.parquet", &retract).await;
            let split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{table_path}/bucket-0"))
                .with_total_buckets(1)
                .with_data_files(vec![a, b])
                .build()
                .unwrap();
            let core_options = table.schema().core_options();
            let result = KeyValueFileReader::new(
                table.file_io().clone(),
                KeyValueReadConfig {
                    table_name: table.identifier().full_name(),
                    table_options: table.schema().options().clone(),
                    schema_manager: table.schema_manager().clone(),
                    table_schema_id: table.schema().id(),
                    table_fields: table.schema().fields().to_vec(),
                    read_type: table.schema().fields().to_vec(),
                    predicates: Vec::new(),
                    primary_keys: table.schema().trimmed_primary_keys(),
                    partition_fields: table.schema().partition_fields(),
                    table_primary_keys: table.schema().primary_keys().to_vec(),
                    delete_not_null_fields: table.delete_not_null_fields().unwrap(),
                    merge_engine: core_options.merge_engine().unwrap(),
                    sequence_fields: Vec::new(),
                    read_batch_size: core_options.read_batch_size().unwrap(),
                    merge_splits: false,
                    max_merge_input_streams: None,
                    parquet_read_budget: None,
                    mosaic_prefetch: MosaicPrefetchOptions::default(),
                },
            )
            .read(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await;
            match expected {
                Some(ids) => assert_eq!(int_column(&result.unwrap(), "id"), ids, "{options:?}"),
                None => assert!(result.is_err(), "{options:?}"),
            }
        }
    }

    /// Writes one KV file with `(id, sequence, value)` rows, under schema 0.
    async fn write_kv_versions(
        file_io: &FileIO,
        table_path: &str,
        file_name: &str,
        rows: &[(i32, i64, i32)],
    ) -> DataFileMeta {
        let rows: Vec<_> = rows
            .iter()
            .map(|&(id, seq, value)| (Some(id), seq, value))
            .collect();
        write_kv_nullable_versions(file_io, table_path, file_name, &rows).await
    }

    /// Like `write_kv_versions`, with a nullable `id`.
    async fn write_kv_nullable_versions(
        file_io: &FileIO,
        table_path: &str,
        file_name: &str,
        rows: &[(Option<i32>, i64, i32)],
    ) -> DataFileMeta {
        let schema = crate::arrow::build_target_arrow_schema(&[
            DataField::new(
                SEQUENCE_NUMBER_FIELD_ID,
                SEQUENCE_NUMBER_FIELD_NAME.to_string(),
                DataType::BigInt(BigIntType::new()),
            ),
            DataField::new(
                VALUE_KIND_FIELD_ID,
                VALUE_KIND_FIELD_NAME.to_string(),
                DataType::TinyInt(TinyIntType::new()),
            ),
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "value".to_string(), DataType::Int(IntType::new())),
        ])
        .unwrap();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))),
                Arc::new(Int8Array::from_value(0, rows.len())),
                Arc::new(Int32Array::from_iter(rows.iter().map(|row| row.0))),
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|row| row.2))),
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        {
            let mut writer = AsyncArrowWriter::try_new(&mut bytes, schema, None).unwrap();
            writer.write(&batch).await.unwrap();
            writer.close().await.unwrap();
        }
        let bucket_path = format!("{table_path}/bucket-0");
        file_io.mkdirs(&format!("{bucket_path}/")).await.unwrap();
        file_io
            .new_output(&format!("{bucket_path}/{file_name}"))
            .unwrap()
            .write(bytes::Bytes::from(bytes.clone()))
            .await
            .unwrap();

        let mut file = dummy_data_file(file_name.to_string());
        file.file_size = bytes.len() as i64;
        file.row_count = rows.len() as i64;
        file.min_key = nullable_int_key(rows[0].0);
        file.max_key = nullable_int_key(rows[rows.len() - 1].0);
        file.min_sequence_number = rows.iter().map(|row| row.1).min().unwrap();
        file.max_sequence_number = rows.iter().map(|row| row.1).max().unwrap();
        file
    }

    async fn read_kv_split(table: &Table, split: DataSplit) -> Vec<RecordBatch> {
        let core_options = table.schema().core_options();
        KeyValueFileReader::new(
            table.file_io().clone(),
            KeyValueReadConfig {
                table_name: table.identifier().full_name(),
                table_options: table.schema().options().clone(),
                schema_manager: table.schema_manager().clone(),
                table_schema_id: table.schema().id(),
                table_fields: table.schema().fields().to_vec(),
                read_type: table.schema().fields().to_vec(),
                predicates: Vec::new(),
                primary_keys: table.schema().trimmed_primary_keys(),
                partition_fields: table.schema().partition_fields(),
                table_primary_keys: table.schema().primary_keys().to_vec(),
                delete_not_null_fields: table.delete_not_null_fields().unwrap(),
                merge_engine: core_options.merge_engine().unwrap(),
                sequence_fields: Vec::new(),
                read_batch_size: core_options.read_batch_size().unwrap(),
                merge_splits: false,
                max_merge_input_streams: None,
                parquet_read_budget: None,
                mosaic_prefetch: MosaicPrefetchOptions::default(),
            },
        )
        .read(&[split])
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
    }

    // Write a thin external KV file with system columns followed by the user row.
    // The table writer does not currently support writing LTZ columns to ORC.
    pub(in crate::table) async fn write_ltz_orc(
        table: &Table,
        name: &str,
        first_sequence: i64,
        values: &RecordBatch,
    ) -> DataFileMeta {
        let rows = values.num_rows();
        let mut fields = vec![
            Arc::new(ArrowField::new(
                SEQUENCE_NUMBER_FIELD_NAME,
                ArrowDataType::Int64,
                false,
            )),
            Arc::new(ArrowField::new(
                VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            )),
        ];
        fields.extend(values.schema().fields().iter().cloned());
        let mut columns: Vec<arrow_array::ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(
                first_sequence..first_sequence + rows as i64,
            )),
            Arc::new(Int8Array::from_value(0, rows)), // INSERT
        ];
        columns.extend_from_slice(values.columns());
        let physical = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        let mut bytes = Vec::new();
        let mut writer = orc_rust::ArrowWriterBuilder::new(&mut bytes, physical.schema())
            .try_build()
            .unwrap();
        writer.write(&physical).unwrap();
        writer.close().unwrap();

        let key = values
            .schema()
            .index_of(&table.schema().primary_keys()[0])
            .unwrap();
        let ty = table.schema().fields()[key].data_type();
        let bound = |row| {
            let datum = crate::spec::extract_datum_from_arrow(values, row, key, ty)
                .unwrap()
                .unwrap();
            let mut key = crate::spec::BinaryRowBuilder::new(1);
            key.write_datum(0, &datum, ty);
            key.build_serialized()
        };
        let file = DataFileMeta {
            file_size: bytes.len() as i64,
            row_count: rows as i64,
            min_key: bound(0),
            max_key: bound(rows - 1),
            key_stats: BinaryTableStats::empty(),
            value_stats: BinaryTableStats::empty(),
            min_sequence_number: first_sequence,
            max_sequence_number: first_sequence + rows as i64 - 1,
            value_stats_cols: Some(vec![]),
            ..dummy_data_file(name.into())
        };
        let bucket = format!("{}/bucket-0", table.location());
        table.file_io().mkdirs(&bucket).await.unwrap();
        table
            .file_io()
            .new_output(&file.data_file_path(&bucket))
            .unwrap()
            .write(bytes.into())
            .await
            .unwrap();
        file
    }

    async fn commit_ltz_orc(table: &Table, name: &str, first_sequence: i64, values: &RecordBatch) {
        let file = write_ltz_orc(table, name, first_sequence, values).await;
        table
            .new_write_builder()
            .new_commit()
            .commit(vec![crate::table::CommitMessage::new(
                crate::spec::EMPTY_SERIALIZED_ROW.clone(),
                0,
                vec![file],
            )])
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn merge_orc_ltz_primary_keys_across_dst_fall_back() {
        use crate::spec::LocalZonedTimestampType;
        use arrow_array::TimestampNanosecondArray;
        const SECOND: i64 = 1_000_000_000;
        // 05:00Z and 06:00Z both display as 01:00 in New York.
        let first = 1_730_610_000;
        for update_format in ["orc", "parquet"] {
            let io = test_file_io();
            let path = format!("memory:/fall-back-{update_format}");
            setup_dirs(&io, &path).await;
            let schema = Schema::builder()
                .column(
                    "ts",
                    DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
                )
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["ts"])
                .option("bucket", "1")
                .option("file.format", "orc")
                .option("write-only", "true")
                .option("read.batch-size", "1")
                .option("orc.timestamp-ltz.legacy.time-zone", "America/New_York")
                .build()
                .unwrap();
            let table = Table::new(
                io,
                Identifier::new("default", "fall_back"),
                path,
                TableSchema::new(0, &schema),
                None,
            );
            write_schema_file(&table, table.schema()).await;
            let arrow = build_target_arrow_schema(table.schema().fields()).unwrap();
            let batch = |seconds: &[i64], ids: Vec<i32>| {
                RecordBatch::try_new(
                    arrow.clone(),
                    vec![
                        Arc::new(
                            TimestampNanosecondArray::from_iter_values(
                                seconds.iter().map(|s| s * SECOND),
                            )
                            .with_timezone("UTC"),
                        ),
                        Arc::new(Int32Array::from(ids)),
                    ],
                )
                .unwrap()
            };
            commit_ltz_orc(
                &table,
                "base.orc",
                0,
                &batch(&[first, first + 3540, first + 3600], vec![5, 10, 20]),
            )
            .await;
            let update = table.copy_with_options(HashMap::from([(
                "file.format".into(),
                update_format.into(),
            )]));
            let later = batch(&[first + 3600], vec![99]);
            if update_format == "orc" {
                commit_ltz_orc(&update, "update.orc", 3, &later).await;
            } else {
                write_commit(&update, &later).await;
            }
            let reader = table.new_read_builder();
            let plan = reader.new_scan().plan().await.unwrap();
            let batches: Vec<_> = reader
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            assert_eq!(
                int_column(&batches, "id"),
                vec![5, 10, 99],
                "{update_format}"
            );
            let keys: Vec<_> = batches
                .iter()
                .flat_map(|batch| {
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap()
                        .values()
                        .iter()
                        .map(|value| value / SECOND)
                })
                .collect();
            let one_am = first - 4 * 3600;
            assert_eq!(
                keys,
                vec![
                    one_am,
                    one_am + 3540,
                    if update_format == "orc" {
                        one_am
                    } else {
                        first + 3600
                    }
                ]
            );
            let mut filtered = table.new_read_builder();
            filtered.with_filter(
                PredicateBuilder::new(table.schema().fields())
                    .equal(
                        "ts",
                        Datum::LocalZonedTimestamp {
                            millis: one_am * 1000,
                            nanos: 0,
                        },
                    )
                    .unwrap(),
            );
            let plan = filtered.new_scan().plan().await.unwrap();
            let batches = filtered
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(
                int_column(&batches, "id"),
                if update_format == "orc" {
                    vec![5, 99]
                } else {
                    vec![5]
                }
            );
        }
    }

    pub(in crate::table) async fn ltz_events(
        ordering: &[(&str, &str)],
        zone: Option<&str>,
        events: &[(i64, i32)],
    ) -> (crate::catalog::FileSystemCatalog, Table) {
        use crate::catalog::{Catalog, FileSystemCatalog};
        use crate::spec::LocalZonedTimestampType;

        let mut options = crate::Options::new();
        options.set(
            "warehouse",
            format!("memory:/ltz-events-{}", uuid::Uuid::new_v4()),
        );
        let catalog = FileSystemCatalog::new(options).unwrap();
        let id = Identifier::new("events", "updates");
        catalog
            .create_database("events", false, HashMap::new())
            .await
            .unwrap();
        let mut schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "event_time",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
            )
            .column("v", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("file.format", "orc")
            .option("file.compression", "none")
            .option("write-only", "true");
        if let Some(zone) = zone {
            schema = schema.option("orc.timestamp-ltz.legacy.time-zone", zone);
        }
        for &(key, value) in ordering {
            schema = schema.option(key, value);
        }
        catalog
            .create_table(&id, schema.build().unwrap(), false)
            .await
            .unwrap();
        let table = catalog.get_table(&id).await.unwrap();
        for (sequence, &(seconds, v)) in events.iter().enumerate() {
            let batch = ltz_event_batch(&table, seconds, v);
            commit_ltz_orc(
                &table,
                &format!("event-{sequence}.orc"),
                sequence as i64,
                &batch,
            )
            .await;
        }
        (catalog, table)
    }

    fn ltz_event_batch(table: &Table, seconds: i64, v: i32) -> RecordBatch {
        RecordBatch::try_new(
            build_target_arrow_schema(table.schema().fields()).unwrap(),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(
                    arrow_array::TimestampNanosecondArray::from(vec![seconds * 1_000_000_000])
                        .with_timezone("UTC"),
                ),
                Arc::new(Int32Array::from(vec![v])),
            ],
        )
        .unwrap()
    }

    async fn assert_ltz_event(table: &Table, expected_seconds: i64, expected_value: i32) {
        let projected = read_rows(table, Some(&["v"]), None).await;
        assert_eq!(int_column(&projected, "v"), [expected_value]);
        let rows = read_rows(table, None, None).await;
        assert_eq!(int_column(&rows, "v"), [expected_value]);
        let timestamp = rows
            .iter()
            .find(|b| b.num_rows() != 0)
            .unwrap()
            .column_by_name("event_time")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::TimestampNanosecondArray>()
            .unwrap()
            .value(0);
        assert_eq!(timestamp, expected_seconds * 1_000_000_000);
    }

    #[tokio::test]
    async fn compare_orc_ltz_sequence_instants_across_dst_fall_back() {
        // 06:00Z (01:00 EST) beats 05:59Z (01:59 EDT), even when the
        // older event was committed last and only the protected field is read.
        let latest = 1_730_613_600;
        for ordering in [
            vec![("sequence.field", "event_time")],
            vec![
                ("merge-engine", "partial-update"),
                ("fields.event_time.sequence-group", "v"),
            ],
        ] {
            let (_, table) = ltz_events(
                &ordering,
                Some("America/New_York"),
                &[(latest, 99), (latest - 60, 20)],
            )
            .await;
            assert_ltz_event(&table, latest - 5 * 3600, 99).await;
            let raw = table.copy_with_options(HashMap::from([(
                "orc.timestamp-ltz.legacy.type".into(),
                "false".into(),
            )]));
            assert_ltz_event(&raw, latest, 99).await;

            let parquet =
                table.copy_with_options(HashMap::from([("file.format".into(), "parquet".into())]));
            // A Parquet instant has no ORC offset. Compare it in the same
            // ordering domain, then keep the winning file's presentation.
            write_commit(&parquet, &ltz_event_batch(&table, latest - 30, 42)).await;
            assert_ltz_event(&table, latest - 5 * 3600, 99).await;
            write_commit(&parquet, &ltz_event_batch(&table, latest + 30, 100)).await;
            assert_ltz_event(&table, latest + 30, 100).await;
        }
    }

    #[tokio::test]
    async fn compact_orc_ltz_to_parquet_after_alter() {
        use crate::catalog::Catalog;
        use crate::spec::SchemaChange;

        let latest = 1_730_613_600;
        for ordering in [
            vec![],
            vec![("sequence.field", "event_time")],
            vec![
                ("merge-engine", "partial-update"),
                ("fields.event_time.sequence-group", "v"),
            ],
        ] {
            let (catalog, original) = ltz_events(
                &ordering,
                Some("America/New_York"),
                &[(latest - 60, 20), (latest, 99)],
            )
            .await;
            let id = original.identifier();
            catalog
                .alter_table(
                    id,
                    vec![SchemaChange::set_option(
                        "file.format".into(),
                        "parquet".into(),
                    )],
                    false,
                )
                .await
                .unwrap();
            let table = catalog.get_table(id).await.unwrap();
            assert_ltz_event(&table, latest - 5 * 3600, 99).await;
            let builder = table.new_compact_builder();
            let plan = builder.new_planner().unwrap().plan().await.unwrap();
            assert_eq!(plan.tasks().len(), 1);
            assert_eq!(plan.tasks()[0].files().len(), 2);
            let result = builder
                .new_executor()
                .unwrap()
                .execute(&plan.tasks()[0])
                .await;
            if ordering.is_empty() {
                let result = result.unwrap();
                assert!(!result.files().is_empty());
                assert!(result
                    .files()
                    .iter()
                    .all(|f| f.file_name.ends_with(".parquet")));
                builder
                    .new_commit()
                    .unwrap()
                    .commit_compact(vec![result])
                    .await
                    .unwrap();
            } else {
                assert!(
                    matches!(result, Err(Error::Unsupported { message }) if message.contains("event_time"))
                );
            }
            assert_ltz_event(&catalog.get_table(id).await.unwrap(), latest - 5 * 3600, 99).await;
        }
    }

    #[tokio::test]
    async fn historical_orc_sequence_uses_the_stored_value_after_alter() {
        use crate::catalog::Catalog;
        use crate::spec::{BigIntType, SchemaChange};
        let latest = 1_730_613_600;
        for ordering in [
            vec![],
            vec![("sequence.field", "event_time")],
            vec![
                ("merge-engine", "partial-update"),
                ("fields.event_time.sequence-group", "v"),
            ],
        ] {
            let events = if ordering.is_empty() {
                [(latest - 60, 20), (latest, 99)]
            } else {
                [(latest, 99), (latest - 60, 20)]
            };
            let (catalog, original) =
                ltz_events(&ordering, Some("America/New_York"), &events).await;
            let id = original.identifier();
            catalog
                .alter_table(
                    id,
                    vec![SchemaChange::update_column_type(
                        "event_time".into(),
                        DataType::BigInt(BigIntType::new()),
                    )],
                    false,
                )
                .await
                .unwrap();
            let table = catalog.get_table(id).await.unwrap();
            let assert_winner = async |source: &Table| {
                let rows = read_rows(source, None, None).await;
                assert_eq!(int_column(&rows, "v"), [99]);
                let seconds = rows
                    .iter()
                    .find(|b| b.num_rows() != 0)
                    .unwrap()
                    .column_by_name("event_time")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap()
                    .value(0);
                assert_eq!(seconds, latest - 5 * 3600);
                assert_eq!(
                    int_column(&read_rows(source, Some(&["v"]), None).await, "v"),
                    [99]
                );
            };
            assert_winner(&table).await;
            let builder = table.new_compact_builder();
            let plan = builder.new_planner().unwrap().plan().await.unwrap();
            let result = builder
                .new_executor()
                .unwrap()
                .execute(&plan.tasks()[0])
                .await;
            if ordering.is_empty() {
                builder
                    .new_commit()
                    .unwrap()
                    .commit_compact(vec![result.unwrap()])
                    .await
                    .unwrap();
            } else {
                assert!(
                    matches!(result,Err(Error::Unsupported{message}) if message.contains("event_time"))
                );
            }
            assert_winner(&catalog.get_table(id).await.unwrap()).await;
        }
    }

    #[tokio::test]
    async fn compact_checks_orc_ltz_before_casting_to_bigint() {
        use crate::catalog::Catalog;
        use crate::spec::{BigIntType, SchemaChange};

        let latest = 1_730_613_600;
        let (catalog, original) = ltz_events(&[], None, &[(latest - 60, 20), (latest, 99)]).await;
        let id = original.identifier();
        catalog
            .alter_table(
                id,
                vec![
                    SchemaChange::update_column_type(
                        "event_time".into(),
                        DataType::BigInt(BigIntType::new()),
                    ),
                    SchemaChange::set_option("file.format".into(), "parquet".into()),
                ],
                false,
            )
            .await
            .unwrap();
        let stored = catalog.get_table(id).await.unwrap();
        let temporary = stored.copy_with_options(HashMap::from([(
            "orc.timestamp-ltz.legacy.time-zone".into(),
            "America/New_York".into(),
        )]));
        for table in [&temporary, &stored] {
            let builder = table.new_compact_builder();
            let plan = builder.new_planner().unwrap().plan().await.unwrap();
            assert_eq!(plan.tasks().len(), 1);
            let result = builder
                .new_executor()
                .unwrap()
                .execute(&plan.tasks()[0])
                .await;
            if table
                .schema()
                .core_options()
                .orc_legacy_ltz_zone()
                .is_some()
            {
                assert!(
                    matches!(result, Err(Error::Unsupported { message }) if message.contains("temporary"))
                );
            } else {
                builder
                    .new_commit()
                    .unwrap()
                    .commit_compact(vec![result.unwrap()])
                    .await
                    .unwrap();
            }
            let reopened = catalog.get_table(id).await.unwrap();
            let rows = read_rows(&reopened, None, None).await;
            assert_eq!(int_column(&rows, "v"), [99]);
            let seconds = rows
                .iter()
                .find(|batch| batch.num_rows() > 0)
                .unwrap()
                .column_by_name("event_time")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0);
            assert_eq!(seconds, latest);
        }
    }

    fn ltz_aggregate_schema(items: DataType, function: &str) -> crate::spec::SchemaBuilder {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("items", items)
            .primary_key(["id"])
            .option("bucket", "1")
            .option("file.format", "orc")
            .option("file.compression", "none")
            .option("write-only", "true")
            .option("merge-engine", "aggregation")
            .option("fields.items.aggregate-function", function)
            .option("orc.timestamp-ltz.legacy.time-zone", "America/New_York")
    }

    fn ltz_aggregate_batch(table: &Table, row: serde_json::Value) -> RecordBatch {
        arrow_json::ReaderBuilder::new(build_target_arrow_schema(table.schema().fields()).unwrap())
            .build(std::io::Cursor::new(row.to_string()))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
    }

    fn modern_writer(table: &Table) -> Table {
        table.copy_with_options(HashMap::from([(
            "orc.timestamp-ltz.legacy.type".into(),
            "false".into(),
        )]))
    }

    async fn check_ltz_aggregate_compaction(
        catalog: &crate::catalog::FileSystemCatalog,
        table: &Table,
        reject: bool,
    ) {
        use crate::catalog::Catalog;

        let before = read_rows(table, None, None).await;
        let modern = modern_writer(table);
        for (view, reason) in [(&modern, "temporary"), (table, "compare LTZ")] {
            let builder = view.new_compact_builder();
            let plan = builder.new_planner().unwrap().plan().await.unwrap();
            assert_eq!(plan.tasks().len(), 1);
            let result = builder
                .new_executor()
                .unwrap()
                .execute(&plan.tasks()[0])
                .await;
            if reject {
                assert!(
                    matches!(result, Err(Error::Unsupported {message}) if message.contains(reason))
                );
            } else {
                builder
                    .new_commit()
                    .unwrap()
                    .commit_compact(vec![result.unwrap()])
                    .await
                    .unwrap();
            }
            let reopened = catalog.get_table(table.identifier()).await.unwrap();
            assert_eq!(read_rows(&reopened, None, None).await, before);
            if !reject {
                break;
            }
        }
    }

    #[tokio::test]
    async fn compact_orc_allows_fixed_zero_ltz_aliases_with_modern_writer() {
        let latest = 1_730_613_600;
        for zone in ["UTC", "Etc/UTC", "GMT", "GMT+00:00"] {
            let (catalog, table) = ltz_events(
                &[
                    ("merge-engine", "aggregation"),
                    ("fields.event_time.aggregate-function", "max"),
                ],
                Some(zone),
                &[(latest - 60, 20), (latest, 99)],
            )
            .await;
            assert_ltz_event(&table, latest, 99).await;
            check_ltz_aggregate_compaction(&catalog, &table, false).await;
        }
    }

    #[tokio::test]
    async fn compact_orc_preserves_visible_ltz_extrema_across_dst_fall_back() {
        let latest = 1_730_613_600;
        for (function, expected) in [("max", latest - 60 - 4 * 3600), ("min", latest - 5 * 3600)] {
            let (catalog, table) = ltz_events(
                &[
                    ("merge-engine", "aggregation"),
                    ("fields.event_time.aggregate-function", function),
                ],
                Some("America/New_York"),
                &[(latest - 60, 20), (latest, 99)],
            )
            .await;
            // 05:59Z and 06:00Z display as 01:59 and 01:00 respectively.
            assert_ltz_event(&table, expected, 99).await;
            check_ltz_aggregate_compaction(&catalog, &table, true).await;
        }
    }

    #[tokio::test]
    async fn compact_orc_preserves_partial_update_max_on_global_ltz_sequence() {
        let latest = 1_730_613_600;
        let (catalog, table) = ltz_events(
            &[
                ("merge-engine", "partial-update"),
                ("sequence.field", "event_time"),
                ("fields.v.sequence-group", "event_time"),
                ("fields.default-aggregate-function", "max"),
            ],
            Some("America/New_York"),
            &[(latest - 60, 20), (latest, 99)],
        )
        .await;
        // v controls the group. Its protected event_time still uses MAX
        // on visible times, where 01:59 EDT beats the later 01:00 EST.
        assert_ltz_event(&table, latest - 60 - 4 * 3600, 99).await;
        check_ltz_aggregate_compaction(&catalog, &table, true).await;
    }

    #[tokio::test]
    async fn compact_orc_preserves_the_nested_ltz_sequence_winner() {
        use crate::spec::{ArrayType, DataField, LocalZonedTimestampType, RowType};
        use arrow_array::cast::AsArray;

        async fn winner(table: &Table) -> i32 {
            let rows = read_rows(table, None, None).await;
            let item = rows[0]
                .column_by_name("items")
                .unwrap()
                .as_list::<i32>()
                .value(0);
            let v = item.as_struct().column_by_name("v").unwrap();
            v.as_primitive::<arrow_array::types::Int32Type>().value(0)
        }

        let items = DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
            DataField::new(2, "k".into(), DataType::Int(IntType::new())),
            DataField::new(
                3,
                "stamp".into(),
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
            ),
            DataField::new(4, "v".into(), DataType::Int(IntType::new())),
        ]))));
        let schema = ltz_aggregate_schema(items, "nested_update")
            .option("fields.items.nested-key", "k")
            .option("fields.items.nested-sequence-field", "stamp")
            .build()
            .unwrap();
        let (catalog, table) = crate::table::legacy_orc_tests::catalog_table(schema).await;
        let modern = modern_writer(&table);
        for (stamp, v) in [("2024-11-03T05:59:00Z", 20), ("2024-11-03T06:00:00Z", 99)] {
            let row = serde_json::json!({"id":1,"items":[{"k":1,"stamp":stamp,"v":v}]});
            write_commit(&modern, &ltz_aggregate_batch(&table, row)).await;
        }
        assert_eq!(winner(&modern).await, 99);
        assert_eq!(winner(&table).await, 20);
        check_ltz_aggregate_compaction(&catalog, &table, true).await;
    }

    #[tokio::test]
    async fn compact_orc_preserves_distinct_ltz_elements_before_count_limit() {
        use crate::spec::{ArrayType, LocalZonedTimestampType};
        use arrow_array::{cast::AsArray, types::TimestampNanosecondType};

        // The first two instants both display as 01:30 in New York. Only
        // a distinct collect can keep 02:30 under a two-element limit.
        let times = [
            "2024-11-03T05:30:00Z",
            "2024-11-03T06:30:00Z",
            "2024-11-03T07:30:00Z",
        ];
        let first = 1_730_597_400_000_000_000_i64;
        let second = first + 3_600_000_000_000;
        for (distinct, files, expected) in [
            (true, 2, vec![first]),
            (true, 3, vec![first, second]),
            (false, 3, vec![first, first]),
        ] {
            let stamp = DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap());
            let schema = ltz_aggregate_schema(DataType::Array(ArrayType::new(stamp)), "collect")
                .option("fields.items.distinct", distinct.to_string())
                .option("fields.items.count-limit", "2")
                .build()
                .unwrap();
            let (catalog, table) = crate::table::legacy_orc_tests::catalog_table(schema).await;
            let modern = modern_writer(&table);
            for stamp in &times[..files] {
                let row = serde_json::json!({"id":1, "items":[stamp]});
                write_commit(&modern, &ltz_aggregate_batch(&table, row)).await;
            }
            let rows = read_rows(&table, None, None).await;
            let items = rows[0]
                .column_by_name("items")
                .unwrap()
                .as_list::<i32>()
                .value(0);
            assert_eq!(
                items.as_primitive::<TimestampNanosecondType>().values(),
                &expected
            );
            check_ltz_aggregate_compaction(&catalog, &table, distinct).await;
        }
    }

    #[tokio::test]
    async fn compact_orc_distinguishes_ltz_map_keys_from_values() {
        use crate::spec::{LocalZonedTimestampType, MapType};
        use arrow_array::{
            cast::AsArray, types::Int32Type, ArrayRef, MapArray, TimestampNanosecondArray,
        };
        use arrow_buffer::OffsetBuffer;

        for timestamp_key in [true, false] {
            let stamp = DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap());
            let int = DataType::Int(IntType::new());
            let map = if timestamp_key {
                MapType::new(stamp, int)
            } else {
                MapType::new(int, stamp)
            };
            let schema = ltz_aggregate_schema(DataType::Map(map), "merge_map")
                .build()
                .unwrap();
            let (catalog, table) = crate::table::legacy_orc_tests::catalog_table(schema).await;
            let modern = modern_writer(&table);
            let arrow = build_target_arrow_schema(table.schema().fields()).unwrap();
            let ArrowDataType::Map(entries, sorted) = arrow.field(1).data_type() else {
                unreachable!()
            };
            let ArrowDataType::Struct(fields) = entries.data_type() else {
                unreachable!()
            };
            for (seconds, value) in [(1_730_611_800_i64, 20), (1_730_615_400, 99)] {
                let stamp: ArrayRef = Arc::new(
                    TimestampNanosecondArray::from(vec![seconds * 1_000_000_000])
                        .with_timezone("UTC"),
                );
                let int: ArrayRef = Arc::new(Int32Array::from(vec![value]));
                let columns = if timestamp_key {
                    vec![stamp, int]
                } else {
                    vec![int, stamp]
                };
                let map = MapArray::new(
                    entries.clone(),
                    OffsetBuffer::from_lengths([1]),
                    StructArray::new(fields.clone(), columns, None),
                    None,
                    *sorted,
                );
                let row = RecordBatch::try_new(
                    arrow.clone(),
                    vec![Arc::new(Int32Array::from(vec![1])), Arc::new(map)],
                )
                .unwrap();
                write_commit(&modern, &row).await;
            }
            let rows = read_rows(&table, None, None).await;
            let map = rows[0].column_by_name("items").unwrap().as_map();
            if timestamp_key {
                assert_eq!(map.values().as_primitive::<Int32Type>().values(), &[99]);
            } else {
                assert_eq!(map.keys().as_primitive::<Int32Type>().values(), &[20, 99]);
            }
            check_ltz_aggregate_compaction(&catalog, &table, timestamp_key).await;
        }
    }

    #[tokio::test]
    async fn compact_parquet_to_orc_rejects_a_temporary_modern_writer() {
        use crate::catalog::Catalog;

        let latest = 1_730_613_600;
        let (catalog, table) = ltz_events(&[], Some("America/New_York"), &[]).await;
        let parquet =
            table.copy_with_options(HashMap::from([("file.format".into(), "parquet".into())]));
        for (seconds, v) in [(latest - 60, 20), (latest, 99)] {
            write_commit(&parquet, &ltz_event_batch(&table, seconds, v)).await;
        }
        assert_ltz_event(&table, latest, 99).await;
        let temporary = table.copy_with_options(HashMap::from([(
            "orc.timestamp-ltz.legacy.type".into(),
            "false".into(),
        )]));
        let builder = temporary.new_compact_builder();
        let plan = builder.new_planner().unwrap().plan().await.unwrap();
        assert_eq!(plan.tasks().len(), 1);
        let result = builder
            .new_executor()
            .unwrap()
            .execute(&plan.tasks()[0])
            .await;
        assert!(
            matches!(result, Err(Error::Unsupported {message}) if message.contains("temporary"))
        );
        assert_ltz_event(
            &catalog.get_table(table.identifier()).await.unwrap(),
            latest,
            99,
        )
        .await;
    }

    async fn ltz_key_table() -> Table {
        use crate::spec::LocalZonedTimestampType;

        let schema = Schema::builder()
            .column(
                "ts",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(9).unwrap()),
            )
            .column("id", DataType::Int(IntType::new()))
            .primary_key(["ts"])
            .option("bucket", "1")
            .option("file.format", "orc")
            .option("write-only", "true")
            .option("read.batch-size", "1")
            .option("orc.timestamp-ltz.legacy.time-zone", "America/New_York")
            .build()
            .unwrap();
        crate::table::legacy_orc_tests::catalog_table(schema)
            .await
            .1
    }

    #[tokio::test]
    async fn diff_and_audit_report_a_visible_change_to_the_same_stored_ltz_key() {
        use crate::table::IncrementalScanMode;
        use arrow_array::{StringArray, TimestampNanosecondArray};

        let table = ltz_key_table().await;
        let stored = 1_730_613_600_000_000_000_i64;
        let batch = RecordBatch::try_new(
            build_target_arrow_schema(table.schema().fields()).unwrap(),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![stored]).with_timezone("UTC")),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();
        commit_ltz_orc(&table, "same-key.orc", 0, &batch).await;
        let parquet =
            table.copy_with_options(HashMap::from([("file.format".into(), "parquet".into())]));
        write_commit(&parquet, &batch).await;

        let builder = table.new_read_builder();
        let plan = builder
            .new_incremental_scan(IncrementalScanMode::Diff, 1, 2)
            .plan()
            .await
            .unwrap();
        let read = builder.new_read().unwrap();
        let diff: Vec<_> = read
            .to_incremental_arrow(&plan)
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let audit: Vec<_> = read
            .to_audit_log_arrow(&plan)
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let keys = |batches: &[RecordBatch]| {
            batches
                .iter()
                .flat_map(|b| {
                    b.column_by_name("ts")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(&diff), [stored]);
        assert_eq!(keys(&audit), [stored - 5 * 3_600_000_000_000, stored]);
        let kinds = audit[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!((kinds.value(0), kinds.value(1)), ("-U", "+U"));
    }

    #[tokio::test]
    async fn incremental_diff_matches_stored_ltz_keys_across_dst_fall_back() {
        use crate::table::IncrementalScanMode;
        use arrow_array::TimestampNanosecondArray;

        let table = ltz_key_table().await;
        // The new row sorts before the existing one but displays as 01:59 after 01:00.
        for (sequence, seconds, id) in [(0, 1_730_613_600_i64, 20), (1, 1_730_613_540, 10)] {
            let batch = RecordBatch::try_new(
                build_target_arrow_schema(table.schema().fields()).unwrap(),
                vec![
                    Arc::new(
                        TimestampNanosecondArray::from(vec![seconds * 1_000_000_000])
                            .with_timezone("UTC"),
                    ),
                    Arc::new(Int32Array::from(vec![id])),
                ],
            )
            .unwrap();
            commit_ltz_orc(&table, &format!("diff-{id}.orc"), sequence, &batch).await;
        }
        let builder = table.new_read_builder();
        let plan = builder
            .new_incremental_scan(IncrementalScanMode::Diff, 1, 2)
            .plan()
            .await
            .unwrap();
        let read = builder.new_read().unwrap();
        for stream in [
            read.to_incremental_arrow(&plan).unwrap(),
            read.to_audit_log_arrow(&plan).unwrap(),
        ] {
            let batches: Vec<_> = stream.try_collect().await.unwrap();
            assert_eq!(int_column(&batches, "id"), [10]);
            let ts = batches[0]
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .unwrap();
            assert_eq!(ts.value(0), (1_730_613_540_i64 - 4 * 3600) * 1_000_000_000);
            assert!(batches[0].column_by_name("_KEY_ts").is_none());
        }
    }

    #[tokio::test]
    async fn compact_orc_ltz_rejects_temporary_reader_overrides() {
        use crate::catalog::Catalog;
        use crate::spec::SchemaChange;

        let latest = 1_730_613_600;
        let zone = "orc.timestamp-ltz.legacy.time-zone";
        for (default_utc, key, value, temporary_offset, stored_offset) in [
            (true, zone, "America/New_York", -18000, 0),
            (false, zone, "Asia/Shanghai", 28800, -18000),
            (false, "orc.timestamp-ltz.legacy.type", "false", 0, -18000),
        ] {
            let stored_zone = (!default_utc).then_some("America/New_York");
            let (catalog, original) =
                ltz_events(&[], stored_zone, &[(latest - 60, 20), (latest, 99)]).await;
            let id = original.identifier();
            let changes = vec![SchemaChange::set_option(
                "file.format".into(),
                "parquet".into(),
            )];
            catalog.alter_table(id, changes, false).await.unwrap();
            let stored = catalog.get_table(id).await.unwrap();
            let temporary = stored.copy_with_options(HashMap::from([(key.into(), value.into())]));
            assert_ltz_event(&temporary, latest + temporary_offset, 99).await;
            let builder = temporary.new_compact_builder();
            let plan = builder.new_planner().unwrap().plan().await.unwrap();
            let result = builder
                .new_executor()
                .unwrap()
                .execute(&plan.tasks()[0])
                .await;
            assert!(
                matches!(result, Err(Error::Unsupported { message }) if message.contains("temporary"))
            );
            assert_ltz_event(
                &catalog.get_table(id).await.unwrap(),
                latest + stored_offset,
                99,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn single_run_read_merges_files_written_under_aggregation() {
        // Before #839 the aggregation writer kept several versions of a key in
        // one file. After ALTER to deduplicate, such a file still needs merging.
        let file_io = test_file_io();
        let table_path = "memory:/kv_engine_change";
        let old = pk_table(
            &file_io,
            table_path,
            &[
                ("merge-engine", "aggregation"),
                ("fields.value.aggregate-function", "sum"),
            ],
        );
        write_schema_file(&old, old.schema()).await;
        let mut json = serde_json::to_value(old.schema()).unwrap();
        json["id"] = 1.into();
        json["options"]["merge-engine"] = "deduplicate".into();
        let schema: TableSchema = serde_json::from_value(json).unwrap();
        write_schema_file(&old, &schema).await;
        let table = old.copy_with_resolved_schema(schema, "main").unwrap();
        let a =
            write_kv_versions(&file_io, table_path, "a.parquet", &[(1, 0, 10), (1, 1, 11)]).await;
        let b = write_kv_versions(&file_io, table_path, "b.parquet", &[(2, 2, 20)]).await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![a, b])
            .build()
            .unwrap();
        let batches = read_kv_split(&table, split).await;
        assert_eq!(int_column(&batches, "id"), vec![1, 2]);
        assert_eq!(int_column(&batches, "value"), vec![11, 20]);
    }

    #[tokio::test]
    async fn single_run_read_merges_repeated_keys_under_aggregation() {
        // A file from before #839 can repeat a key under aggregation.
        let file_io = test_file_io();
        let table_path = "memory:/kv_repeated_keys_aggregation";
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("merge-engine", "aggregation"),
                ("fields.value.aggregate-function", "sum"),
            ],
        );
        write_schema_file(&table, table.schema()).await;
        let a =
            write_kv_versions(&file_io, table_path, "a.parquet", &[(1, 0, 10), (1, 1, 11)]).await;
        let b = write_kv_versions(&file_io, table_path, "b.parquet", &[(2, 2, 20)]).await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![a, b])
            .build()
            .unwrap();
        let batches = read_kv_split(&table, split).await;
        assert_eq!(int_column(&batches, "id"), vec![1, 2]);
        assert_eq!(int_column(&batches, "value"), vec![21, 20]);
    }

    #[tokio::test]
    async fn single_run_read_merges_repeated_keys_under_partial_update() {
        // A file from before #839 can repeat a key under partial-update.
        let file_io = test_file_io();
        let table_path = "memory:/kv_repeated_keys_partial_update";
        let table = pk_table(&file_io, table_path, &[("merge-engine", "partial-update")]);
        write_schema_file(&table, table.schema()).await;
        let a =
            write_kv_versions(&file_io, table_path, "a.parquet", &[(1, 0, 10), (1, 1, 11)]).await;
        let b = write_kv_versions(&file_io, table_path, "b.parquet", &[(2, 2, 20)]).await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![a, b])
            .build()
            .unwrap();
        let batches = read_kv_split(&table, split).await;
        assert_eq!(int_column(&batches, "id"), vec![1, 2]);
        assert_eq!(int_column(&batches, "value"), vec![11, 20]);
    }

    #[tokio::test]
    async fn single_run_read_merges_repeated_keys_under_the_stored_engine() {
        // Before #839, copy_with_options could switch the writer to aggregation
        // under the same schema ID, so a file can repeat a key even though every
        // schema says deduplicate.
        let file_io = test_file_io();
        let table_path = "memory:/kv_repeated_keys";
        let table = pk_table(&file_io, table_path, &[]);
        write_schema_file(&table, table.schema()).await;
        let a =
            write_kv_versions(&file_io, table_path, "a.parquet", &[(1, 0, 10), (1, 1, 11)]).await;
        let b = write_kv_versions(&file_io, table_path, "b.parquet", &[(2, 2, 20)]).await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![a, b])
            .build()
            .unwrap();
        let batches = read_kv_split(&table, split).await;
        assert_eq!(int_column(&batches, "id"), vec![1, 2]);
        assert_eq!(int_column(&batches, "value"), vec![11, 20]);
    }

    #[tokio::test]
    async fn single_run_read_merges_a_key_repeated_across_batches() {
        // One-row batches: key 1 is emitted before key 2 repeats across a batch
        // boundary, and key 3 comes after the switch to merging.
        let file_io = test_file_io();
        let table_path = "memory:/kv_repeated_across_batches";
        let table = pk_table(&file_io, table_path, &[("read.batch-size", "1")]);
        write_schema_file(&table, table.schema()).await;
        let a = write_kv_versions(
            &file_io,
            table_path,
            "a.parquet",
            &[(1, 0, 10), (2, 1, 20), (2, 2, 21), (3, 3, 30)],
        )
        .await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![a])
            .build()
            .unwrap();
        let batches = read_kv_split(&table, split).await;
        assert_eq!(int_column(&batches, "id"), vec![1, 2, 3]);
        assert_eq!(int_column(&batches, "value"), vec![10, 21, 30]);
    }

    #[tokio::test]
    async fn single_run_read_merges_repeated_keys_under_first_row() {
        // First-row reads carry the file level next to the merge input, so the
        // switch to merging has to use that schema too. The first version wins.
        let file_io = test_file_io();
        let table_path = "memory:/kv_repeated_keys_first_row";
        let table = pk_table(&file_io, table_path, &[("merge-engine", "first-row")]);
        write_schema_file(&table, table.schema()).await;
        let a = write_kv_versions(
            &file_io,
            table_path,
            "a.parquet",
            &[(1, 0, 10), (2, 1, 20), (2, 2, 21), (3, 3, 30)],
        )
        .await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![a])
            .build()
            .unwrap();
        let batches = read_kv_split(&table, split).await;
        assert_eq!(int_column(&batches, "id"), vec![1, 2, 3]);
        assert_eq!(int_column(&batches, "value"), vec![10, 20, 30]);
    }

    #[tokio::test]
    async fn single_run_read_merges_repeated_null_keys() {
        // NULL == NULL is NULL under plain equality, so a repeated NULL key needs
        // the null-safe comparison. Batch size 64 repeats it inside one batch, 1
        // repeats it across a batch boundary.
        for batch_size in ["64", "1"] {
            let file_io = test_file_io();
            let table_path = format!("memory:/kv_repeated_null_keys_{batch_size}");
            let table = pk_table(
                &file_io,
                &table_path,
                &[
                    ("primary-key.nullable", "true"),
                    ("read.batch-size", batch_size),
                ],
            );
            write_schema_file(&table, table.schema()).await;
            let a = write_kv_nullable_versions(
                &file_io,
                &table_path,
                "a.parquet",
                &[(None, 0, 10), (None, 1, 11), (Some(2), 2, 20)],
            )
            .await;
            let split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{table_path}/bucket-0"))
                .with_total_buckets(1)
                .with_data_files(vec![a])
                .build()
                .unwrap();
            let batches = read_kv_split(&table, split).await;
            let ids: Vec<Option<i32>> = batches
                .iter()
                .flat_map(|batch| {
                    let column = batch.column(batch.schema().index_of("id").unwrap());
                    let ids = column.as_any().downcast_ref::<Int32Array>().unwrap();
                    ids.iter().collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(ids, vec![None, Some(2)], "batch size {batch_size}");
            assert_eq!(
                int_column(&batches, "value"),
                vec![11, 20],
                "batch size {batch_size}"
            );
        }
    }

    #[tokio::test]
    async fn single_run_read_merges_after_time_travel_past_an_engine_alter() {
        // aggregation (schema 0) -> ALTER to deduplicate (schema 1). Reading
        // snapshot 1 resolves schema 0 but keeps the current engine option.
        let file_io = test_file_io();
        let table_path = "memory:/kv_engine_time_travel";
        let old = pk_table(
            &file_io,
            table_path,
            &[
                ("merge-engine", "aggregation"),
                ("fields.value.aggregate-function", "sum"),
            ],
        );
        write_schema_file(&old, old.schema()).await;
        let mut json = serde_json::to_value(old.schema()).unwrap();
        json["id"] = 1.into();
        json["options"]["merge-engine"] = "deduplicate".into();
        let schema: TableSchema = serde_json::from_value(json).unwrap();
        write_schema_file(&old, &schema).await;
        let table = old.copy_with_resolved_schema(schema, "main").unwrap();
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        let snapshot = crate::spec::Snapshot::builder()
            .version(3)
            .id(1)
            .schema_id(0)
            .base_manifest_list("base-list".to_string())
            .delta_manifest_list("delta-list".to_string())
            .commit_user("test-user".to_string())
            .commit_identifier(0)
            .commit_kind(crate::spec::CommitKind::APPEND)
            .time_millis(1000)
            .build();
        assert!(table
            .snapshot_manager()
            .commit_snapshot(&snapshot)
            .await
            .unwrap());
        let historical = table
            .copy_with_time_travel_strict(HashMap::from([(
                "scan.version".to_string(),
                "1".to_string(),
            )]))
            .await
            .unwrap();
        assert_eq!(historical.schema().id(), 0);
        assert_eq!(
            historical.schema().core_options().merge_engine().unwrap(),
            MergeEngine::Deduplicate
        );

        let a =
            write_kv_versions(&file_io, table_path, "a.parquet", &[(1, 0, 10), (1, 1, 11)]).await;
        let b = write_kv_versions(&file_io, table_path, "b.parquet", &[(2, 2, 20)]).await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![a, b])
            .build()
            .unwrap();
        let batches = read_kv_split(&historical, split).await;
        assert_eq!(int_column(&batches, "id"), vec![1, 2]);
        assert_eq!(int_column(&batches, "value"), vec![11, 20]);
    }

    #[tokio::test]
    async fn single_run_read_merges_when_the_read_schema_names_another_engine() {
        // Dynamic options and time travel can give the read schema another
        // engine under the files' schema ID; the stored engine is aggregation.
        let file_io = test_file_io();
        let table_path = "memory:/kv_engine_override";
        let old = pk_table(
            &file_io,
            table_path,
            &[
                ("merge-engine", "aggregation"),
                ("fields.value.aggregate-function", "sum"),
            ],
        );
        write_schema_file(&old, old.schema()).await;
        let overridden = old.copy_with_options(HashMap::from([(
            "merge-engine".to_string(),
            "deduplicate".to_string(),
        )]));
        // Same read schema as a historical read after an ALTER to deduplicate.
        let rewrapped = old
            .copy_with_resolved_schema(overridden.schema().clone(), "main")
            .unwrap();
        let a =
            write_kv_versions(&file_io, table_path, "a.parquet", &[(1, 0, 10), (1, 1, 11)]).await;
        let b = write_kv_versions(&file_io, table_path, "b.parquet", &[(2, 2, 20)]).await;
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![a, b])
            .build()
            .unwrap();
        for table in [&overridden, &rewrapped] {
            assert_eq!(table.schema().id(), old.schema().id());
            assert_eq!(
                table.schema().core_options().merge_engine().unwrap(),
                MergeEngine::Deduplicate
            );
            let batches = read_kv_split(table, split.clone()).await;
            assert_eq!(int_column(&batches, "id"), vec![1, 2]);
            assert_eq!(int_column(&batches, "value"), vec![11, 20]);
        }
    }

    #[tokio::test]
    async fn sorted_run_read_matches_per_file_fan_out() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_sorted_run";
        let table = pk_table(&file_io, table_path, &[]);
        write_schema_file(&table, table.schema()).await;
        let low =
            write_multi_row_group_kv_file(&file_io, table_path, "low.parquet", 0, 0, 10).await;
        let high =
            write_multi_row_group_kv_file(&file_io, table_path, "high.parquet", 200, 0, 20).await;
        let split = |files| {
            DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(format!("{table_path}/bucket-0"))
                .with_total_buckets(1)
                .with_data_files(files)
                .build()
                .unwrap()
        };
        let grouped_split = split(vec![high.clone(), low.clone()]);
        let per_file_splits = vec![split(vec![high]), split(vec![low])];
        let core_options = table.schema().core_options();

        let read = |splits: &[DataSplit], merge_splits| {
            KeyValueFileReader::new(
                table.file_io().clone(),
                KeyValueReadConfig {
                    table_name: table.identifier().full_name(),
                    table_options: table.schema().options().clone(),
                    schema_manager: table.schema_manager().clone(),
                    table_schema_id: table.schema().id(),
                    table_fields: table.schema().fields().to_vec(),
                    read_type: table.schema().fields().to_vec(),
                    predicates: Vec::new(),
                    primary_keys: table.schema().trimmed_primary_keys(),
                    partition_fields: table.schema().partition_fields(),
                    table_primary_keys: table.schema().primary_keys().to_vec(),
                    delete_not_null_fields: table.delete_not_null_fields().unwrap(),
                    merge_engine: core_options.merge_engine().unwrap(),
                    sequence_fields: Vec::new(),
                    read_batch_size: core_options.read_batch_size().unwrap(),
                    merge_splits,
                    max_merge_input_streams: None,
                    parquet_read_budget: None,
                    mosaic_prefetch: MosaicPrefetchOptions::default(),
                },
            )
            .read(splits)
            .unwrap()
        };

        let grouped = read(std::slice::from_ref(&grouped_split), false)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let per_file = read(&per_file_splits, true)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let expected = (0..128).chain(200..328).collect::<Vec<_>>();
        assert_eq!(int_column(&grouped, "id"), expected);
        assert_eq!(int_column(&grouped, "id"), int_column(&per_file, "id"));
    }

    #[tokio::test]
    async fn sorted_runs_preserve_global_merge_across_splits() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_sorted_run_merge_splits";
        let table = pk_table(&file_io, table_path, &[]);
        let low =
            write_multi_row_group_kv_file(&file_io, table_path, "low.parquet", 0, 0, 10).await;
        let high =
            write_multi_row_group_kv_file(&file_io, table_path, "high.parquet", 300, 0, 20).await;
        let middle =
            write_multi_row_group_kv_file(&file_io, table_path, "middle.parquet", 100, 1, 30).await;
        let split_with_run = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![high, low])
            .build()
            .unwrap();
        let overlapping_split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(format!("{table_path}/bucket-0"))
            .with_total_buckets(1)
            .with_data_files(vec![middle])
            .build()
            .unwrap();
        let core_options = table.schema().core_options();
        let reader = KeyValueFileReader::new(
            table.file_io().clone(),
            KeyValueReadConfig {
                table_name: table.identifier().full_name(),
                table_options: table.schema().options().clone(),
                schema_manager: table.schema_manager().clone(),
                table_schema_id: table.schema().id(),
                table_fields: table.schema().fields().to_vec(),
                read_type: table.schema().fields().to_vec(),
                predicates: Vec::new(),
                primary_keys: table.schema().trimmed_primary_keys(),
                partition_fields: table.schema().partition_fields(),
                table_primary_keys: table.schema().primary_keys().to_vec(),
                delete_not_null_fields: table.delete_not_null_fields().unwrap(),
                merge_engine: core_options.merge_engine().unwrap(),
                sequence_fields: Vec::new(),
                read_batch_size: core_options.read_batch_size().unwrap(),
                merge_splits: true,
                max_merge_input_streams: Some(256),
                parquet_read_budget: None,
                mosaic_prefetch: MosaicPrefetchOptions::default(),
            },
        );
        let batches = reader
            .read(&[split_with_run, overlapping_split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let expected_ids = (0..228).chain(300..428).collect::<Vec<_>>();
        let expected_values = std::iter::repeat_n(10, 100)
            .chain(std::iter::repeat_n(30, 128))
            .chain(std::iter::repeat_n(20, 128))
            .collect::<Vec<_>>();
        assert_eq!(int_column(&batches, "id"), expected_ids);
        assert_eq!(int_column(&batches, "value"), expected_values);
    }

    /// Non-PK equality filter on a dedup PK table read through the sort-merge
    /// path must return only matching rows. Before the post-merge residual,
    /// the non-PK conjunct was silently dropped and all rows came back.
    #[tokio::test]
    async fn kv_read_applies_non_pk_filter_exactly() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_eq";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);

        // Overlapping keys across two commits -> split is not raw convertible
        // -> forced through KeyValueFileReader.
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(11), Some(21), Some(31)]),
        )
        .await;

        let fields = table.schema().fields().to_vec();
        let filter = PredicateBuilder::new(&fields)
            .equal("value", Datum::Int(21))
            .unwrap();
        let batches = read_rows(&table, None, Some(filter)).await;

        assert_eq!(int_column(&batches, "id"), vec![2]);
        assert_eq!(int_column(&batches, "value"), vec![21]);
    }

    /// Gap-A: the predicate column is NOT in the projection. The merge read
    /// must widen internally, filter, then project back — output schema must
    /// contain only the projected column.
    #[tokio::test]
    async fn kv_read_filters_on_unprojected_column() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_gap_a";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);

        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(11), Some(21), Some(31)]),
        )
        .await;

        let fields = table.schema().fields().to_vec();
        let filter = PredicateBuilder::new(&fields)
            .equal("value", Datum::Int(21))
            .unwrap();
        let batches = read_rows(&table, Some(&["id"]), Some(filter)).await;

        assert_eq!(int_column(&batches, "id"), vec![2]);
        for batch in &batches {
            assert_eq!(
                batch.num_columns(),
                1,
                "widened predicate column must not leak into the output"
            );
            assert_eq!(batch.schema().field(0).name(), "id");
        }
    }

    /// Regression: PK-column filters were already exact (pushed down pre-merge
    /// AND now re-checked in the residual). Must stay exact.
    #[tokio::test]
    async fn kv_read_pk_filter_still_exact() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_pk";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);

        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(11), Some(21), Some(31)]),
        )
        .await;

        let fields = table.schema().fields().to_vec();
        let filter = PredicateBuilder::new(&fields)
            .equal("id", Datum::Int(2))
            .unwrap();
        let batches = read_rows(&table, None, Some(filter)).await;

        assert_eq!(int_column(&batches, "id"), vec![2]);
        assert_eq!(int_column(&batches, "value"), vec![21]);
    }

    /// A filter matching only a superseded version must return nothing: the
    /// newer version wins the merge first, THEN the filter runs. If the full
    /// predicate leaked below the merge, the stale (2, 20) row would survive
    /// its file's scan, win against nothing, and leak into the output.
    #[tokio::test]
    async fn kv_read_filter_on_superseded_value_returns_nothing() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_superseded";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);

        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(11), Some(21), Some(31)]),
        )
        .await;

        let fields = table.schema().fields().to_vec();
        let filter = PredicateBuilder::new(&fields)
            .equal("value", Datum::Int(20))
            .unwrap();
        let batches = read_rows(&table, None, Some(filter)).await;

        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total, 0,
            "superseded value must not resurrect through the filter"
        );
    }

    /// Compound residual `value > 15 AND value < 25` on merged values.
    #[tokio::test]
    async fn kv_read_applies_compound_range_filter() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_range";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);

        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(11), Some(21), Some(31)]),
        )
        .await;

        let fields = table.schema().fields().to_vec();
        let pb = PredicateBuilder::new(&fields);
        let filter = Predicate::and(vec![
            pb.greater_than("value", Datum::Int(15)).unwrap(),
            pb.less_than("value", Datum::Int(25)).unwrap(),
        ]);
        let batches = read_rows(&table, None, Some(filter)).await;

        assert_eq!(int_column(&batches, "id"), vec![2]);
        assert_eq!(int_column(&batches, "value"), vec![21]);
    }

    /// COUNT(*)-style read: empty projection + non-PK filter. The residual
    /// runs on the pre-reorder merge batch (which still has columns), and the
    /// zero-column output batch must carry the filtered row count.
    #[tokio::test]
    async fn kv_read_empty_projection_with_filter_keeps_row_count() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_count";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);

        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(11), Some(21), Some(31)]),
        )
        .await;

        let fields = table.schema().fields().to_vec();
        let filter = PredicateBuilder::new(&fields)
            .greater_than("value", Datum::Int(15))
            .unwrap();
        let batches = read_rows(&table, Some(&[] as &[&str]), Some(filter)).await;

        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 2, "only merged rows with value > 15 (21, 31) count");
        for batch in &batches {
            assert_eq!(batch.num_columns(), 0);
        }
    }

    /// String residual op (starts_with) on a value column — exercises the
    /// residual string kernel on the KV path.
    #[tokio::test]
    async fn kv_read_applies_string_starts_with_filter() {
        use crate::spec::VarCharType;
        use arrow_array::StringArray;

        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_string";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("bucket", "1")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "kv_residual_string_t"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, true),
        ]));
        let make = |ids: Vec<i32>, names: Vec<&str>| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(StringArray::from(names)),
                ],
            )
            .unwrap()
        };

        write_commit(
            &table,
            &make(vec![1, 2, 3], vec!["apple", "banana", "apricot"]),
        )
        .await;
        write_commit(&table, &make(vec![2], vec!["avocado"])).await;

        let fields = table.schema().fields().to_vec();
        let filter = PredicateBuilder::new(&fields)
            .starts_with("name", Datum::String("a".to_string()))
            .unwrap();
        let batches = read_rows(&table, None, Some(filter)).await;

        // Merged rows: (1, apple), (2, avocado), (3, apricot) — all start with 'a'.
        // The overwritten (2, banana) must not resurrect; if the filter ran
        // pre-merge it would also be wrong the other way (banana dropped, but
        // then avocado wins anyway — so also assert the merged VALUE).
        let mut ids = int_column(&batches, "id");
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2, 3]);
        let names: Vec<String> = batches
            .iter()
            .flat_map(|b| {
                let idx = b.schema().index_of("name").unwrap();
                let arr = b
                    .column(idx)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..arr.len())
                    .map(|i| arr.value(i).to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert!(names.contains(&"avocado".to_string()));
        assert!(!names.contains(&"banana".to_string()));
    }

    /// Each flush aggregates its duplicate keys first (30 and 9); the read
    /// merges both files to 39. `value = 39` must match the merged row, while
    /// `value = 10` must not leak an input row.
    #[tokio::test]
    async fn kv_read_aggregation_filters_on_merged_value() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_agg";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("merge-engine", "aggregation"),
                ("fields.value.aggregate-function", "sum"),
            ],
        );

        write_commit(&table, &int_batch(vec![1, 1], vec![Some(10), Some(20)])).await;
        write_commit(&table, &int_batch(vec![1, 1], vec![Some(4), Some(5)])).await;

        let fields = table.schema().fields().to_vec();

        let match_merged = PredicateBuilder::new(&fields)
            .equal("value", Datum::Int(39))
            .unwrap();
        let batches = read_rows(&table, None, Some(match_merged)).await;
        assert_eq!(int_column(&batches, "id"), vec![1]);
        assert_eq!(int_column(&batches, "value"), vec![39]);

        let match_input = PredicateBuilder::new(&fields)
            .equal("value", Datum::Int(10))
            .unwrap();
        let batches = read_rows(&table, None, Some(match_input)).await;
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 0, "pre-merge input value must not leak through");
    }

    /// Aggregation + Gap-A: the aggregated predicate column is unprojected.
    /// The widened column must be aggregated with its configured function
    /// (sum), not treated as a plain latest-value column.
    #[tokio::test]
    async fn kv_read_aggregation_filters_merged_value_unprojected() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_agg_gap_a";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("merge-engine", "aggregation"),
                ("fields.value.aggregate-function", "sum"),
            ],
        );

        write_commit(&table, &int_batch(vec![1], vec![Some(10)])).await;
        write_commit(&table, &int_batch(vec![1], vec![Some(20)])).await;

        let fields = table.schema().fields().to_vec();
        let filter = PredicateBuilder::new(&fields)
            .equal("value", Datum::Int(30))
            .unwrap();
        let batches = read_rows(&table, Some(&["id"]), Some(filter)).await;
        assert_eq!(int_column(&batches, "id"), vec![1]);
    }

    /// Partial-update: (1, a=5, b=NULL) then (1, a=NULL, b=7) merge to
    /// (1, 5, 7). A conjunction over both columns only matches the MERGED row
    /// — no single input row satisfies it.
    #[tokio::test]
    async fn kv_read_partial_update_filters_on_merged_row() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_pu";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("merge-engine", "partial-update")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "kv_residual_pu_t"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("a", ArrowDataType::Int32, true),
            ArrowField::new("b", ArrowDataType::Int32, true),
        ]));
        let make = |ids: Vec<i32>, a: Vec<Option<i32>>, b: Vec<Option<i32>>| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(Int32Array::from(a)),
                    Arc::new(Int32Array::from(b)),
                ],
            )
            .unwrap()
        };

        write_commit(&table, &make(vec![1], vec![Some(5)], vec![None])).await;
        write_commit(&table, &make(vec![1], vec![None], vec![Some(7)])).await;

        let fields = table.schema().fields().to_vec();
        let pb = PredicateBuilder::new(&fields);
        let filter = Predicate::and(vec![
            pb.equal("a", Datum::Int(5)).unwrap(),
            pb.equal("b", Datum::Int(7)).unwrap(),
        ]);
        let batches = read_rows(&table, None, Some(filter)).await;

        assert_eq!(int_column(&batches, "id"), vec![1]);
        assert_eq!(int_column(&batches, "a"), vec![5]);
        assert_eq!(int_column(&batches, "b"), vec![7]);
    }

    #[tokio::test]
    async fn kv_read_partial_update_remove_record_on_delete() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_partial_update_remove_record_on_delete";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(
            &file_io,
            table_path,
            &[
                ("merge-engine", "partial-update"),
                ("partial-update.remove-record-on-delete", "true"),
            ],
        );
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
            ArrowField::new(
                crate::spec::VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            ),
        ]));
        let make = |value: Option<i32>, kind: i8| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(Int32Array::from(vec![value])),
                    Arc::new(Int8Array::from(vec![kind])),
                ],
            )
            .unwrap()
        };

        write_commit(&table, &make(Some(10), 0)).await;
        assert_eq!(
            int_column(&read_rows(&table, None, None).await, "value"),
            vec![10]
        );

        // Java PR 11178: a lone UPDATE_BEFORE removes the row.
        write_commit(&table, &make(Some(99), 1)).await;
        let rows = read_rows(&table, None, None).await;
        assert!(rows.iter().all(|batch| batch.num_rows() == 0), "{rows:?}");

        write_commit(&table, &make(Some(20), 2)).await;
        assert_eq!(
            int_column(&read_rows(&table, None, None).await, "value"),
            vec![20]
        );

        write_commit(&table, &make(None, 3)).await;
        let rows = read_rows(&table, None, None).await;
        assert!(rows.iter().all(|batch| batch.num_rows() == 0), "{rows:?}");

        write_commit(&table, &make(None, 0)).await;
        let rows = read_rows(&table, None, None).await;
        assert_eq!(int_column(&rows, "id"), vec![1]);
        let value = rows[0].column(rows[0].schema().index_of("value").unwrap());
        assert!(value.is_null(0));

        write_commit(&table, &make(Some(30), 3)).await;
        write_commit(&table, &make(None, 0)).await;
        let rows = read_rows(&table, None, None).await;
        assert_eq!(int_column(&rows, "id"), vec![1]);
        let value = rows[0].column(rows[0].schema().index_of("value").unwrap());
        assert!(value.is_null(0));

        let mut write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        write
            .write_arrow_batch(&int_batch(vec![1], vec![Some(40)]))
            .await
            .unwrap();
        write.write_arrow_batch(&make(None, 3)).await.unwrap();
        let messages = write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        assert_eq!(messages[0].new_files[0].delete_row_count, Some(1));
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();
        let rows = read_rows(&table, None, None).await;
        assert!(rows.iter().all(|batch| batch.num_rows() == 0), "{rows:?}");
    }

    #[tokio::test]
    async fn kv_read_partial_update_mixed_value_kind_schemas() {
        for (nullable, insert_kind) in [(true, None), (true, Some(0)), (false, Some(0))] {
            for kinds_first in [false, true] {
                let file_io = test_file_io();
                let table_path = format!(
                    "memory:/kv_partial_update_mixed_kinds_{nullable}_{insert_kind:?}_{kinds_first}"
                );
                setup_dirs(&file_io, &table_path).await;
                let table = pk_table(
                    &file_io,
                    &table_path,
                    &[
                        ("merge-engine", "partial-update"),
                        ("partial-update.remove-record-on-delete", "true"),
                    ],
                );
                let ordinary = int_batch(vec![1, 3, 4], vec![Some(10), Some(30), Some(40)]);
                let explicit_kinds = RecordBatch::try_new(
                    Arc::new(ArrowSchema::new(vec![
                        ArrowField::new("id", ArrowDataType::Int32, false),
                        ArrowField::new("value", ArrowDataType::Int32, true),
                        ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, nullable),
                    ])),
                    vec![
                        Arc::new(Int32Array::from(vec![2, 3, 4])),
                        Arc::new(Int32Array::from(vec![Some(20), None, Some(42)])),
                        Arc::new(Int8Array::from(vec![insert_kind, Some(3), Some(2)])),
                    ],
                )
                .unwrap();
                let batches = if kinds_first {
                    [&explicit_kinds, &ordinary]
                } else {
                    [&ordinary, &explicit_kinds]
                };
                let mut write = TableWrite::new(&table, "test-user".to_string()).unwrap();
                for batch in batches {
                    write.write_arrow_batch(batch).await.unwrap();
                }
                let messages = write.prepare_commit().await.unwrap();
                TableCommit::new(table.clone(), "test-user".to_string())
                    .commit(messages)
                    .await
                    .unwrap();

                let batches = read_rows(&table, None, None).await;
                let mut rows: Vec<_> = int_column(&batches, "id")
                    .into_iter()
                    .zip(int_column(&batches, "value"))
                    .collect();
                rows.sort_unstable();
                let expected = if kinds_first {
                    vec![(1, 10), (2, 20), (3, 30), (4, 40)]
                } else {
                    vec![(1, 10), (2, 20), (4, 42)]
                };
                assert_eq!(rows, expected, "{table_path}");
            }
        }
    }

    #[tokio::test]
    async fn kv_read_partial_update_sequence_groups_with_projection() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_partial_update_sequence_groups";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column("seq_a", DataType::Int(IntType::new()))
            .column("value_a", DataType::Int(IntType::new()))
            .column("seq_b", DataType::Int(IntType::new()))
            .column("value_b", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("merge-engine", "partial-update")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "kv_partial_update_sequence_groups_t"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("seq_a", ArrowDataType::Int32, true),
            ArrowField::new("value_a", ArrowDataType::Int32, true),
            ArrowField::new("seq_b", ArrowDataType::Int32, true),
            ArrowField::new("value_b", ArrowDataType::Int32, true),
        ]));
        let make = |seq_a, value_a, seq_b, value_b| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(Int32Array::from(vec![seq_a])),
                    Arc::new(Int32Array::from(vec![value_a])),
                    Arc::new(Int32Array::from(vec![seq_b])),
                    Arc::new(Int32Array::from(vec![value_b])),
                ],
            )
            .unwrap()
        };

        write_commit(&table, &make(10, 100, 10, 1000)).await;
        write_commit(&table, &make(9, 200, 11, 2000)).await;

        let sequence_group_schema = table.schema().copy_with_options(HashMap::from([
            (
                "fields.seq_a.sequence-group".to_string(),
                "value_a".to_string(),
            ),
            (
                "fields.seq_b.sequence-group".to_string(),
                "value_b".to_string(),
            ),
            (
                "partial-update.remove-record-on-sequence-group".to_string(),
                "seq_a".to_string(),
            ),
        ]));
        let sequence_group_table = Table::new(
            file_io,
            Identifier::new("default", "kv_partial_update_sequence_groups_t"),
            table_path.to_string(),
            sequence_group_schema,
            None,
        );

        let batches = read_rows(
            &sequence_group_table,
            Some(&["id", "value_a", "value_b"]),
            None,
        )
        .await;

        assert_eq!(int_column(&batches, "value_a"), vec![100]);
        assert_eq!(int_column(&batches, "value_b"), vec![2000]);
        for batch in batches {
            assert_eq!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                vec!["id", "value_a", "value_b"]
            );
        }

        // Whole-row deletion still needs seq_a when the user projects only
        // the primary key. The read path must widen and then trim the schema.
        let key_only = read_rows(&sequence_group_table, Some(&["id"]), None).await;
        assert_eq!(int_column(&key_only, "id"), vec![1]);
        assert!(key_only
            .iter()
            .all(|batch| batch.schema().fields().len() == 1));
    }

    #[tokio::test]
    async fn kv_read_partial_update_row_sequence_group_sort_order() {
        use crate::spec::RowType;
        use arrow_buffer::NullBuffer;

        // None is a top-level null; Some(None) is a non-null ROW(NULL).
        // The final two entries select the winning row for ascending/descending.
        let cases = [
            (Some(Some(5)), Some(None), 0, 1),
            (Some(None), Some(Some(5)), 1, 0),
            (None, Some(Some(5)), 1, 1),
            (Some(Some(5)), None, 0, 0),
            (None, Some(None), 1, 1),
            (Some(None), None, 0, 0),
            (Some(Some(5)), Some(Some(2)), 0, 1),
            (Some(None), Some(None), 1, 1),
            (Some(Some(5)), Some(Some(5)), 1, 1),
        ];
        for direction in ["ascending", "descending"] {
            for separate_commits in [false, true] {
                for (first, second, ascending_winner, descending_winner) in cases {
                    let file_io = test_file_io();
                    let table_path = "memory:/kv_partial_update_row_sequence_group";
                    setup_dirs(&file_io, table_path).await;
                    let schema = Schema::builder()
                        .column("id", DataType::Int(IntType::new()))
                        .column(
                            "seq",
                            DataType::Row(RowType::new(vec![DataField::new(
                                0,
                                "version".into(),
                                DataType::Int(IntType::new()),
                            )])),
                        )
                        .column("value", DataType::Int(IntType::new()))
                        .primary_key(["id"])
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("fields.seq.sequence-group", "value")
                        .option("fields.seq.sequence-group.sort-order", direction)
                        .build()
                        .unwrap();
                    let table = Table::new(
                        file_io,
                        Identifier::new("default", "kv_partial_update_row_sequence_group"),
                        table_path.to_string(),
                        TableSchema::new(0, &schema),
                        None,
                    );
                    let arrow_schema = build_target_arrow_schema(table.schema().fields()).unwrap();
                    let ArrowDataType::Struct(sequence_fields) = arrow_schema.field(1).data_type()
                    else {
                        panic!("expected a ROW sequence field");
                    };
                    let sequences = [first, second];
                    let sequence_array = StructArray::new(
                        sequence_fields.clone(),
                        vec![Arc::new(Int32Array::from(
                            sequences
                                .into_iter()
                                .map(Option::flatten)
                                .collect::<Vec<_>>(),
                        ))],
                        Some(NullBuffer::from(
                            sequences
                                .into_iter()
                                .map(|seq| seq.is_some())
                                .collect::<Vec<_>>(),
                        )),
                    );
                    // Equal ordering values must allow clearing the protected field.
                    let values = vec![Some(50), if first == second { None } else { Some(99) }];
                    let batch = RecordBatch::try_new(
                        arrow_schema,
                        vec![
                            Arc::new(Int32Array::from(vec![1, 1])),
                            Arc::new(sequence_array),
                            Arc::new(Int32Array::from(values)),
                        ],
                    )
                    .unwrap();
                    if separate_commits {
                        write_commit(&table, &batch.slice(0, 1)).await;
                        write_commit(&table, &batch.slice(1, 1)).await;
                    } else {
                        write_commit(&table, &batch).await;
                    }
                    let winner = if direction == "ascending" {
                        ascending_winner
                    } else {
                        descending_winner
                    };
                    for projection in [None, Some(["value"].as_slice())] {
                        let result = read_rows(&table, projection, None).await;
                        assert_eq!(result.len(), 1);
                        assert_eq!(result[0].num_rows(), 1);
                        for field in result[0].schema().fields() {
                            assert_eq!(
                                result[0].column_by_name(field.name()).unwrap().as_ref(),
                                batch.column_by_name(field.name()).unwrap().slice(winner, 1).as_ref(),
                                "direction={direction}, separate_commits={separate_commits}, sequences={sequences:?}, projection={projection:?}, field={}",
                                field.name(),
                            );
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn kv_read_partial_update_sequence_group_aggregation_with_projection() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_partial_update_sequence_group_aggregation";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column("version", DataType::Int(IntType::new()))
            .column("value", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("merge-engine", "partial-update")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "kv_partial_update_sequence_group_aggregation_t"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("version", ArrowDataType::Int32, true),
            ArrowField::new("value", ArrowDataType::Utf8, true),
        ]));
        let make = |id, version, value| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![id])),
                    Arc::new(Int32Array::from(vec![version])),
                    Arc::new(StringArray::from(vec![value])),
                ],
            )
            .unwrap()
        };

        write_commit(&table, &make(1, 10, "b")).await;
        write_commit(&table, &make(1, 9, "a")).await;
        write_commit(&table, &make(1, 11, "c")).await;
        write_commit(&table, &make(2, 5, "x")).await;
        write_commit(&table, &make(2, 6, "y")).await;

        let aggregation_schema = table.schema().copy_with_options(HashMap::from([
            (
                "fields.version.sequence-group".to_string(),
                "value".to_string(),
            ),
            (
                "fields.value.aggregate-function".to_string(),
                "listagg".to_string(),
            ),
        ]));
        let aggregation_table = Table::new(
            file_io,
            Identifier::new("default", "kv_partial_update_sequence_group_aggregation_t"),
            table_path.to_string(),
            aggregation_schema,
            None,
        );

        let batches = read_rows(&aggregation_table, Some(&["id", "value"]), None).await;

        let mut rows = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column(batch.schema().index_of("id").unwrap())
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let index = batch.schema().index_of("value").unwrap();
                let array = batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                (0..array.len())
                    .map(|row| (ids.value(row), array.value(row).to_string()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        rows.sort_by_key(|row| row.0);
        assert_eq!(rows, vec![(1, "a,b,c".to_string()), (2, "x,y".to_string())]);
        for batch in batches {
            assert_eq!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>(),
                vec!["id", "value"]
            );
        }
    }

    /// An AlwaysFalse filter on a PK table must return nothing, end to end.
    /// Two layers enforce it: scan-side stats pruning treats AlwaysFalse as
    /// prune-everything (plans no files), and the post-merge residual masks
    /// every row to false. This locks the composed contract regardless of
    /// which layer short-circuits first.
    #[tokio::test]
    async fn kv_read_always_false_filter_returns_nothing() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_always_false";
        setup_dirs(&file_io, table_path).await;
        let table = pk_table(&file_io, table_path, &[]);

        // Overlapping keys across two commits -> split is not raw convertible
        // -> forced through KeyValueFileReader.
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table,
            &int_batch(vec![1, 2, 3], vec![Some(11), Some(21), Some(31)]),
        )
        .await;

        let batches = read_rows(&table, None, Some(Predicate::AlwaysFalse)).await;

        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 0, "AlwaysFalse must return no rows on a PK table");
    }

    /// Schema evolution on the KV residual path: a predicate column that is
    /// MISSING from an old-schema file is null-filled pre-merge by
    /// DataFileReader; the post-merge residual must treat those NULLs as
    /// non-matching (comparison mask NULL -> false), and `is_null` must match
    /// exactly them. Locks the null-fill -> merge -> residual composition; the
    /// shared evaluator's semantics are already locked on the data-evolution
    /// path (`test_evolution_read_null_filled_predicate_column_semantics`).
    ///
    /// Setup: commit 1 goes through a Table at schema 0 (id, value), stamping
    /// schema_id 0 into its files; commit 2 goes through a Table at the same
    /// path at schema 1 (id, value, score — new field id). Both schema JSONs
    /// are persisted so `SchemaManager::schema(0)` resolves at read time. Keys
    /// overlap across commits so the split is not raw convertible and routes
    /// through the KV merge reader.
    #[tokio::test]
    async fn kv_read_schema_evolution_null_filled_predicate_semantics() {
        let file_io = test_file_io();
        let table_path = "memory:/kv_residual_schema_evolution";
        setup_dirs(&file_io, table_path).await;

        let schema0 = TableSchema::new(0, &evo_user_schema(false));
        let schema1 = TableSchema::new(1, &evo_user_schema(true));
        let table_v0 = Table::new(
            file_io.clone(),
            Identifier::new("default", "kv_residual_evo_t"),
            table_path.to_string(),
            schema0.clone(),
            None,
        );
        let table_v1 = Table::new(
            file_io.clone(),
            Identifier::new("default", "kv_residual_evo_t"),
            table_path.to_string(),
            schema1.clone(),
            None,
        );
        write_schema_file(&table_v1, &schema0).await;
        write_schema_file(&table_v1, &schema1).await;

        // Commit 1 at schema 0: files carry schema_id 0. Commit 2 at schema 1
        // overwrites key 3, so file_meta.schema_id != table_schema_id holds for
        // the old files when reading through table_v1, forcing the null-fill
        // remap in read() -> DataFileReader::read_single_file_stream.
        write_commit(
            &table_v0,
            &int_batch(vec![1, 2, 3], vec![Some(10), Some(20), Some(30)]),
        )
        .await;
        write_commit(
            &table_v1,
            &evo_batch(vec![3], vec![Some(31)], vec![Some(300)]),
        )
        .await;

        // Merged rows: (1, 10, NULL), (2, 20, NULL), (3, 31, 300).
        let fields = table_v1.schema().fields().to_vec();
        let pb = PredicateBuilder::new(&fields);

        // Comparison: score = 300 matches only id 3; old rows' null-filled
        // score must collapse to false, not match or error.
        let filter = pb.equal("score", Datum::Int(300)).unwrap();
        let batches = read_rows(&table_v1, None, Some(filter)).await;
        assert_eq!(int_column(&batches, "id"), vec![3]);
        assert_eq!(int_column(&batches, "value"), vec![31]);
        assert_eq!(int_column(&batches, "score"), vec![300]);

        // IS NULL: matches exactly the null-filled old rows (ids 1, 2).
        let filter = pb.is_null("score").unwrap();
        let batches = read_rows(&table_v1, None, Some(filter)).await;
        let mut ids = int_column(&batches, "id");
        ids.sort_unstable();
        assert_eq!(ids, vec![1, 2]);

        // Gap-A on an evolution column: score is filtered but not projected.
        // The merge read must widen internally (null-filling score for the old
        // files), filter, then project back to just "id".
        let filter = pb.equal("score", Datum::Int(300)).unwrap();
        let batches = read_rows(&table_v1, Some(&["id"]), Some(filter)).await;
        assert_eq!(int_column(&batches, "id"), vec![3]);
        for batch in &batches {
            assert_eq!(
                batch.num_columns(),
                1,
                "widened evolution column must not leak into the output"
            );
            assert_eq!(batch.schema().field(0).name(), "id");
        }
    }
}
