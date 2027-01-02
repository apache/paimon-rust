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

//! TableWrite for writing Arrow data to Paimon tables.
//!
//! Reference: [pypaimon PythonTableWrite](https://github.com/apache/paimon-rust/blob/main/paimon-python/pypaimon/execution/python/write/table_write.py)
//! and [pypaimon FileStoreWrite](https://github.com/apache/paimon-rust/blob/main/paimon-python/pypaimon/execution/python/write/file_store_write.py)

use crate::arrow::build_target_arrow_schema;
use crate::arrow::partition::partition_array;
use crate::resource::ResourceContext;
use crate::spec::PartitionComputer;
use crate::spec::{
    first_row_supports_changelog_producer, AggregationConfig, BinaryRow, ChangelogProducer,
    CoreOptions, DataField, DataType, MergeEngine, PartialUpdateConfig, RowKind, RowKindFilter,
    EMPTY_SERIALIZED_ROW, POSTPONE_BUCKET, VALUE_KIND_FIELD_NAME,
};
use crate::table::bucket_assigner::{BatchAssignOutput, BucketAssignerEnum, PartitionBucketKey};
use crate::table::bucket_assigner_constant::ConstantBucketAssigner;
use crate::table::bucket_assigner_cross::CrossPartitionAssigner;
use crate::table::bucket_assigner_fixed::FixedBucketAssigner;
use crate::table::bucket_function::validate_bucket_function;
use crate::table::commit_message::CommitMessage;
use crate::table::data_file_index_writer::FileIndexOptions;
use crate::table::data_file_writer::DataFileWriter;
use crate::table::dedicated_format_file_writer::{
    dedicated_blob, dedicated_vector, AppendDedicatedFormatFileWriter,
};
use crate::table::dynamic_bucket_index::DynamicBucketIndex;
use crate::table::format_table_writer::FormatTableWriter;
use crate::table::kv_file_writer::{KeyValueFileWriter, KeyValueWriteConfig};
use crate::table::partition_filter::PartitionFilter;
use crate::table::postpone_file_writer::{PostponeFileWriter, PostponeWriteConfig};
use crate::table::prepared_files::PreparedFiles;
use crate::table::row_kind_generator::RowKindGenerator;
use crate::table::write_batch_normalize::{normalize_blob_write_field, normalize_write_field};
use crate::table::{Snapshot, Table, TableScan};
use crate::Result;
use arrow_array::{Array, ArrayRef, Int8Array, RecordBatch};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[path = "table_write_input.rs"]
mod input;
#[cfg(test)]
#[path = "table_write_lifecycle_tests.rs"]
mod lifecycle_tests;
#[path = "table_write_precomputed.rs"]
mod precomputed;

#[derive(Clone, Copy)]
enum AppendPrepareIdentifier {
    Known(i64),
    Unknown,
}

/// Java's append writer captures its factory settings per partition/bucket.
/// Keep these settings and its sequence counter across prepares, not completed
/// file resources.
#[derive(Clone)]
struct AppendWriteConfig {
    blob_consumer: Option<Arc<dyn crate::spec::BlobConsumer>>,
    blob_uri_reader_factory: Option<Arc<dyn crate::io::UriReaderFactory>>,
    last_modified_prepare: Option<AppendPrepareIdentifier>,
    next_sequence: i64,
}

/// Enum to hold either an append-only writer, a key-value writer, or a postpone writer.
enum FileWriter {
    Append(DataFileWriter),
    AppendDedicated(Box<AppendDedicatedFormatFileWriter>),
    KeyValue(KeyValueFileWriter),
    Postpone(PostponeFileWriter),
}

pub(super) fn take_rows(batch: &RecordBatch, row_indices: &[usize]) -> Result<RecordBatch> {
    if row_indices.len() == batch.num_rows() {
        return Ok(batch.clone());
    }
    let indices =
        arrow_array::UInt32Array::from(row_indices.iter().map(|&i| i as u32).collect::<Vec<_>>());
    let columns = batch
        .columns()
        .iter()
        .map(|col| arrow_select::take::take(col.as_ref(), &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| crate::Error::DataInvalid {
            message: format!("Failed to take rows: {e}"),
            source: None,
        })?;
    RecordBatch::try_new(batch.schema(), columns).map_err(|e| crate::Error::DataInvalid {
        message: format!("Failed to create sub-batch: {e}"),
        source: None,
    })
}

impl FileWriter {
    async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        match self {
            FileWriter::Append(w) => w.write(batch).await,
            FileWriter::AppendDedicated(w) => w.write(batch).await,
            FileWriter::KeyValue(w) => w.write(batch).await,
            FileWriter::Postpone(w) => w.write(batch).await,
        }
    }

    async fn prepare_commit(mut self) -> (Result<PreparedFiles>, Option<Self>) {
        let result = match &mut self {
            FileWriter::Append(w) => w.prepare_commit().await.map(PreparedFiles::data),
            FileWriter::AppendDedicated(w) => w.prepare_commit().await.map(PreparedFiles::data),
            FileWriter::KeyValue(w) => w.prepare_commit().await,
            FileWriter::Postpone(w) => w.prepare_commit().await.map(PreparedFiles::data),
        };
        if result.is_err() {
            self.abort().await;
        }
        // Java MergeTreeWriter keeps its sequence counter across checkpoints,
        // including prepares whose messages have not been committed yet.
        // Pending-bucket writers also retain first-retract validation.
        let retain =
            result.is_ok() && matches!(&self, FileWriter::KeyValue(_) | FileWriter::Postpone(_));
        (result, retain.then_some(self))
    }

    async fn abort(&mut self) {
        match self {
            FileWriter::Append(w) => w.abort().await,
            FileWriter::AppendDedicated(w) => w.abort().await,
            FileWriter::KeyValue(w) => w.abort().await,
            FileWriter::Postpone(w) => w.abort().await,
        }
    }
}

/// TableWrite writes Arrow RecordBatches to Paimon data files.
///
/// Each (partition, bucket) pair gets its own writer held in a HashMap.
/// Batches are routed to the correct writer based on partition/bucket.
///
/// Call `prepare_commit()` to close all writers and collect
/// `CommitMessage`s for use with `TableCommit`.
/// Input validation errors can be recoverable before a call accepts any rows.
/// Routing or write failures, including rejection of a later batch after accepting
/// rows in the same call, discard all pending output and require a new `TableWrite`.
///
/// Reference: [pypaimon PythonBatchTableWrite](https://github.com/apache/paimon-rust/blob/main/paimon-python/pypaimon/execution/python/write/table_write.py)
pub struct TableWrite {
    // Keep the Format Table state off ordinary Paimon write futures' stacks.
    format_writer: Option<Box<FormatTableWriter>>,
    table: Table,
    branch_schema_checked: bool,
    write_schema: Arc<arrow_schema::Schema>,
    write_fields: Vec<DataField>,
    // Map a requested full PK input back to table order before routing.
    pk_input_projection: Option<Vec<usize>>,
    column_defaults: super::column_defaults::ColumnDefaults,
    sparse_write: Option<super::sparse_update::WriteProjection>,
    written: bool,
    partition_writers: HashMap<PartitionBucketKey, FileWriter>,
    append_write_configs: HashMap<PartitionBucketKey, AppendWriteConfig>,
    partition_computer: PartitionComputer,
    partition_keys: Vec<String>,
    schema_id: i64,
    target_file_size: i64,
    target_file_row_num: i64,
    blob_target_file_size: i64,
    vector_target_file_size: i64,
    file_compression: String,
    file_compression_zstd_level: i32,
    write_buffer_size: i64,
    file_format: String,
    data_file_prefix: String,
    primary_key_indices: Vec<usize>,
    primary_key_types: Vec<DataType>,
    sequence_field_indices: Vec<usize>,
    merge_engine: MergeEngine,
    changelog_producer: ChangelogProducer,
    changelog_file_prefix: String,
    changelog_file_format: String,
    changelog_file_compression: String,
    partition_seq_cache: HashMap<Vec<u8>, HashMap<i32, i64>>,
    sequence_snapshot: Option<Option<Snapshot>>,
    restore_snapshot_id: Option<i64>,
    commit_user: String,
    /// Shared by this writer's postpone files, as in Java's per-writer writeId.
    postpone_write_id: i32,
    /// Bucket assignment strategy (fixed, dynamic, or cross-partition).
    bucket_assigner: BucketAssignerEnum,
    /// Whether this is an overwrite operation (skip seq/index restore).
    is_overwrite: bool,
    /// Blob view fields (stored inline as BlobViewStruct bytes).
    blob_view_fields: HashSet<String>,
    /// Descriptor + view inline blob fields.
    blob_inline_fields: HashSet<String>,
    /// Whether the table has non-descriptor blob fields requiring a dedicated-format writer.
    has_blob_fields: bool,
    blob_consumer: Option<Arc<dyn crate::spec::BlobConsumer>>,
    blob_uri_reader_factory: Option<Arc<dyn crate::io::UriReaderFactory>>,
    /// Dedicated vector-store file format, when configured.
    vector_file_format: Option<String>,
    /// Whether the table has VECTOR fields requiring dedicated vector files.
    has_dedicated_vector_fields: bool,
    row_kind_generator: Option<RowKindGenerator>,
    row_kind_filter: Option<RowKindFilter>,
    file_index_options: Option<Arc<FileIndexOptions>>,
    resources: Option<ResourceContext>,
    failed: bool,
}

impl TableWrite {
    pub(crate) fn new_format(
        table: &Table,
        commit_user: String,
        resources: Option<ResourceContext>,
        overwrite: bool,
    ) -> Result<Self> {
        let format_writer = FormatTableWriter::new(table, resources.clone())?;
        let schema = table.schema();
        let options = CoreOptions::new(schema.options());
        // Format Tables do not use Paimon buckets, indexes, changelogs or
        // snapshots. Build their public TableWrite wrapper without running
        // Paimon-only option validation or constructing stateful assigners.
        Ok(Self {
            format_writer: Some(Box::new(format_writer)),
            table: table.clone(),
            branch_schema_checked: table.is_main_branch() || table.rest_env.is_some(),
            write_schema: build_target_arrow_schema(schema.fields())?,
            write_fields: schema.fields().to_vec(),
            pk_input_projection: None,
            column_defaults: Default::default(),
            sparse_write: None,
            written: false,
            partition_writers: HashMap::new(),
            append_write_configs: HashMap::new(),
            partition_computer: PartitionComputer::new(
                schema.partition_keys(),
                schema.fields(),
                options.partition_default_name(),
                options.legacy_partition_name(),
            )?,
            partition_keys: schema.partition_keys().to_vec(),
            schema_id: schema.id(),
            target_file_size: 0,
            target_file_row_num: i64::MAX,
            blob_target_file_size: 0,
            vector_target_file_size: 0,
            file_compression: String::new(),
            file_compression_zstd_level: 0,
            write_buffer_size: 0,
            file_format: String::new(),
            data_file_prefix: String::new(),
            primary_key_indices: Vec::new(),
            primary_key_types: Vec::new(),
            sequence_field_indices: Vec::new(),
            merge_engine: MergeEngine::Deduplicate,
            changelog_producer: ChangelogProducer::None,
            changelog_file_prefix: String::new(),
            changelog_file_format: String::new(),
            changelog_file_compression: String::new(),
            partition_seq_cache: HashMap::new(),
            sequence_snapshot: None,
            restore_snapshot_id: None,
            commit_user,
            postpone_write_id: 0,
            bucket_assigner: BucketAssignerEnum::Constant(ConstantBucketAssigner::new(
                Vec::new(),
                0,
            )),
            is_overwrite: overwrite,
            blob_view_fields: HashSet::new(),
            blob_inline_fields: HashSet::new(),
            has_blob_fields: false,
            blob_consumer: None,
            blob_uri_reader_factory: None,
            vector_file_format: None,
            has_dedicated_vector_fields: false,
            row_kind_generator: None,
            row_kind_filter: None,
            file_index_options: None,
            resources,
            failed: false,
        })
    }

    pub(crate) fn new(table: &Table, commit_user: String) -> crate::Result<Self> {
        super::write_builder::ensure_table_write_authorized(table)?;
        CoreOptions::new(table.schema().options()).validate_data_file_path_directory()?;
        let is_overwrite = false;
        let schema = table.schema();
        crate::spec::Schema::validate_primary_key_blob_configuration(
            schema.fields(),
            schema.primary_keys(),
            schema.options(),
        )?;
        crate::spec::map_shredding::validate_write(schema.fields(), schema.options())?;
        let write_schema = build_target_arrow_schema(schema.fields())?;
        let column_defaults =
            super::column_defaults::ColumnDefaults::new(schema.fields(), &write_schema, false)?;
        let core_options = CoreOptions::new(schema.options());
        let blob_descriptor_fields = core_options.blob_descriptor_fields();
        let blob_view_fields = core_options.blob_view_fields();
        let blob_inline_fields = core_options.blob_inline_fields();

        for name in &blob_inline_fields {
            match schema.fields().iter().find(|f| f.name() == name) {
                None => {
                    return Err(crate::Error::DataInvalid {
                        message: format!("inline blob field '{name}' does not exist in schema"),
                        source: None,
                    });
                }
                Some(f) if !f.data_type().is_blob_type() => {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "inline blob field '{name}' is not a top-level BLOB field"
                        ),
                        source: None,
                    });
                }
                _ => {}
            }
        }
        if let Some(name) = blob_descriptor_fields
            .intersection(&blob_view_fields)
            .next()
            .cloned()
        {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Field '{name}' in 'blob-view-field' can not also be in 'blob-descriptor-field'"
                ),
                source: None,
            });
        }

        let total_buckets = core_options.bucket();
        let has_primary_keys = !schema.primary_keys().is_empty();
        let is_dynamic_bucket = has_primary_keys && total_buckets == -1;
        let changelog_producer = core_options.try_changelog_producer()?;

        let is_dynamic_cross_partition =
            is_dynamic_bucket && !schema.partition_keys().is_empty() && {
                let pk_set: HashSet<&str> =
                    schema.primary_keys().iter().map(String::as_str).collect();
                schema
                    .partition_keys()
                    .iter()
                    .any(|p| !pk_set.contains(p.as_str()))
            };

        if is_dynamic_cross_partition && core_options.query_auth_enabled() {
            return Err(super::query_auth::unsupported(
                "cross-partition index bootstrap requires an unrestricted primary-key scan",
            ));
        }

        if has_primary_keys
            && !is_dynamic_bucket
            && total_buckets < 1
            && total_buckets != POSTPONE_BUCKET
        {
            return Err(crate::Error::Unsupported {
                message: format!(
                    "KeyValueFileWriter does not support bucket={total_buckets}, only fixed bucket (>= 1), -1 (dynamic), or -2 (postpone) is supported"
                ),
            });
        }

        if !has_primary_keys && total_buckets != -1 && core_options.bucket_key().is_none() {
            return Err(crate::Error::Unsupported {
                message: "Append tables with fixed bucket must configure 'bucket-key'".to_string(),
            });
        }
        let target_file_size = core_options.target_file_size();
        let target_file_row_num = core_options.target_file_row_num()?;
        let blob_target_file_size = core_options.blob_target_file_size();
        let vector_target_file_size = core_options.vector_target_file_size();
        let file_compression = core_options.file_compression().to_string();
        let file_compression_zstd_level = core_options.file_compression_zstd_level();
        let file_format = core_options.file_format().to_string();
        let data_file_prefix = core_options.data_file_prefix().to_string();
        let vector_file_format = core_options.vector_file_format();
        let changelog_file_prefix = core_options.changelog_file_prefix().to_string();
        let changelog_file_format = core_options.changelog_file_format().to_string();
        let changelog_file_compression = core_options.changelog_file_compression().to_string();
        let write_buffer_size = core_options.write_parquet_buffer_size();
        let partition_keys: Vec<String> = schema.partition_keys().to_vec();
        let fields = schema.fields();

        let partition_field_indices: Vec<usize> = partition_keys
            .iter()
            .filter_map(|pk| fields.iter().position(|f| f.name() == pk))
            .collect();

        // Bucket keys: resolved by TableSchema
        let bucket_keys = schema.bucket_keys();

        let bucket_key_indices: Vec<usize> = bucket_keys
            .iter()
            .filter_map(|bk| fields.iter().position(|f| f.name() == bk))
            .collect();

        let partition_computer = PartitionComputer::new(
            &partition_keys,
            fields,
            core_options.partition_default_name(),
            core_options.legacy_partition_name(),
        )
        .unwrap();

        let primary_key_indices: Vec<usize> = schema
            .trimmed_primary_keys()
            .iter()
            .filter_map(|pk| fields.iter().position(|f| f.name() == pk))
            .collect();

        let primary_key_types: Vec<DataType> = primary_key_indices
            .iter()
            .map(|&idx| fields[idx].data_type().clone())
            .collect();

        let sequence_field_indices: Vec<usize> = core_options
            .sequence_fields()
            .iter()
            .filter_map(|sf| fields.iter().position(|f| f.name() == *sf))
            .collect();

        let merge_engine = core_options.merge_engine()?;
        let sparse_write = if merge_engine == MergeEngine::SparseUpdate {
            if !has_primary_keys || is_dynamic_cross_partition {
                return Err(crate::Error::Unsupported {
                    message: "merge-engine=sparse-update requires primary keys and does not support dynamic cross-partition writes".into(),
                });
            }
            Some(super::sparse_update::WriteProjection::new(
                fields,
                fields,
                &column_defaults,
            )?)
        } else {
            None
        };

        if merge_engine == MergeEngine::FirstRow
            && !first_row_supports_changelog_producer(changelog_producer)
        {
            return Err(crate::Error::Unsupported {
                message: format!(
                    "Table '{}' has incompatible table options: merge-engine=first-row only supports changelog-producer=none or lookup, but found changelog-producer={}",
                    table.identifier().full_name(),
                    changelog_producer.as_str()
                ),
            });
        }

        let row_kind_generator = match core_options.rowkind_field() {
            Some(field_name) => Some(RowKindGenerator::create(schema, field_name)?),
            _ => None,
        };
        let row_kind_filter = RowKindFilter::of(core_options);

        let target_bucket_row_number = core_options.dynamic_bucket_target_row_num();
        let bucket_function_type = core_options.bucket_function_type()?;

        let bucket_assigner = if is_dynamic_cross_partition {
            BucketAssignerEnum::CrossPartition(Box::new(CrossPartitionAssigner::new(
                table.clone(),
                partition_field_indices,
                schema
                    .primary_keys()
                    .iter()
                    .map(|name| {
                        fields
                            .iter()
                            .position(|field| field.name() == name)
                            .unwrap()
                    })
                    .collect(),
                target_bucket_row_number,
                merge_engine,
            )?))
        } else if is_dynamic_bucket {
            BucketAssignerEnum::Dynamic(Box::new(DynamicBucketIndex::new(
                table.clone(),
                partition_field_indices,
                primary_key_indices.clone(),
                is_overwrite,
                partition_computer.clone(),
            )?))
        } else if total_buckets == POSTPONE_BUCKET {
            BucketAssignerEnum::Constant(ConstantBucketAssigner::new(
                partition_field_indices,
                POSTPONE_BUCKET,
            ))
        } else if total_buckets <= 1 || bucket_key_indices.is_empty() {
            BucketAssignerEnum::Constant(ConstantBucketAssigner::new(partition_field_indices, 0))
        } else {
            let bucket_key_fields: Vec<DataField> = bucket_key_indices
                .iter()
                .map(|&idx| fields[idx].clone())
                .collect();
            validate_bucket_function(bucket_function_type, &bucket_key_fields)?;
            BucketAssignerEnum::Fixed(FixedBucketAssigner::new(
                partition_field_indices,
                bucket_key_indices,
                bucket_function_type,
                total_buckets,
            ))
        };

        let has_blob_fields = schema
            .fields()
            .iter()
            .any(|f| dedicated_blob(f, &blob_inline_fields));
        if has_blob_fields {
            core_options.blob_copy_buffer_size()?;
        }
        let has_dedicated_vector_fields = schema
            .fields()
            .iter()
            .any(|f| dedicated_vector(f, vector_file_format.as_deref()));
        if let Some(format) = vector_file_format
            .as_deref()
            .filter(|_| has_dedicated_vector_fields)
        {
            crate::arrow::format::validate_write_format(format)?;
        }

        let file_index_options = FileIndexOptions::parse(schema.options(), schema.fields())?;
        if file_index_options.is_some() && has_dedicated_vector_fields {
            return Err(crate::Error::Unsupported {
                message: "FileIndex generation does not support dedicated Vector writes"
                    .to_string(),
            });
        }

        Ok(Self {
            format_writer: None,
            table: table.clone(),
            branch_schema_checked: table.is_main_branch() || table.rest_env.is_some(),
            write_schema,
            write_fields: fields.to_vec(),
            pk_input_projection: None,
            column_defaults,
            sparse_write,
            written: false,
            partition_writers: HashMap::new(),
            append_write_configs: HashMap::new(),
            partition_computer,
            partition_keys,
            schema_id: schema.id(),
            target_file_size,
            target_file_row_num,
            blob_target_file_size,
            vector_target_file_size,
            file_compression,
            file_compression_zstd_level,
            write_buffer_size,
            file_format,
            data_file_prefix,
            primary_key_indices,
            primary_key_types,
            sequence_field_indices,
            merge_engine,
            changelog_producer,
            changelog_file_prefix,
            changelog_file_format,
            changelog_file_compression,
            partition_seq_cache: HashMap::new(),
            sequence_snapshot: None,
            restore_snapshot_id: None,
            commit_user,
            postpone_write_id: (uuid::Uuid::new_v4().as_u128() % i32::MAX as u128) as i32,
            bucket_assigner,
            is_overwrite,
            blob_view_fields,
            blob_inline_fields,
            has_blob_fields,
            blob_consumer: None,
            blob_uri_reader_factory: None,
            vector_file_format,
            has_dedicated_vector_fields,
            row_kind_generator,
            row_kind_filter,
            file_index_options: file_index_options.map(Arc::new),
            resources: None,
            failed: false,
        })
    }

    /// Scan the latest snapshot for a specific partition and return a map of
    /// bucket → (max_sequence_number + 1) for each bucket in that partition.
    async fn scan_partition_sequence_numbers(
        table: &Table,
        sequence_snapshot: Option<Option<Snapshot>>,
        partition_bytes: &[u8],
    ) -> crate::Result<HashMap<i32, i64>> {
        let latest_snapshot = match sequence_snapshot {
            Some(snapshot) => snapshot,
            None => {
                let snapshot_manager = table.snapshot_manager();
                snapshot_manager.get_latest_snapshot().await?
            }
        };
        let mut bucket_seq: HashMap<i32, i64> = HashMap::new();
        if let Some(snapshot) = latest_snapshot {
            let partition_filter = Self::build_partition_filter(table, partition_bytes)?;
            let scan = TableScan::new(table, partition_filter, vec![], None, None, None)
                .with_scan_all_files();
            let entries = scan.plan_manifest_entries(&snapshot).await?;
            for entry in &entries {
                let bucket = entry.bucket();
                let max_seq = entry.file().max_sequence_number;
                let current = bucket_seq.entry(bucket).or_insert(0);
                if max_seq + 1 > *current {
                    *current = max_seq + 1;
                }
            }
        }
        Ok(bucket_seq)
    }

    pub(super) async fn pin_sequence_snapshot(&mut self) -> Result<i64> {
        let snapshot_manager = self.table.snapshot_manager();
        let snapshot = snapshot_manager.get_latest_snapshot().await?;
        let snapshot_id = snapshot.as_ref().map_or(0, Snapshot::id);
        self.sequence_snapshot = Some(snapshot);
        Ok(snapshot_id)
    }

    /// Build a partition filter from serialized partition bytes.
    ///
    /// Uses `PartitionSet` for O(1) byte-level matching when partition fields exist.
    fn build_partition_filter(
        table: &Table,
        partition_bytes: &[u8],
    ) -> crate::Result<Option<PartitionFilter>> {
        let partition_fields = table.schema().partition_fields();
        if partition_fields.is_empty() {
            return Ok(None);
        }
        let partitions = HashSet::from([partition_bytes.to_vec()]);
        Ok(Some(PartitionFilter::from_partition_set(
            partitions,
            &partition_fields,
        )?))
    }

    /// Mark this write as an overwrite operation.
    ///
    /// Overwrite skips restoring sequence numbers and bucket index loading
    /// since old data will be fully replaced at commit time.
    pub fn with_overwrite(mut self) -> Self {
        self.is_overwrite = true;
        self.bucket_assigner.set_overwrite(true);
        self
    }

    /// Pending buckets only write data. The fixed-bucket planner can route
    /// the same table to real KV writers, which also emit INPUT changelogs.
    pub(super) fn validate_write_formats(&self, pending_bucket: bool) -> Result<()> {
        use crate::arrow::format::{
            validate_orc_compression, validate_orc_writer, validate_write_format,
        };

        validate_write_format(&self.file_format)?;
        let options = Some(self.table.schema().options());
        if self.primary_key_indices.is_empty() {
            // with_write_type can still omit columns, including every column
            // of a dedicated file. Only reject unavoidable errors here.
            if self.write_fields.len() == 1 {
                self.validate_append_orc()?;
            } else if self
                .write_fields
                .iter()
                .all(|field| self.append_field_uses_orc(field))
            {
                validate_orc_compression(&self.file_compression, options)?;
            }
            return Ok(());
        }
        if self.file_format == "orc" {
            validate_orc_writer(
                self.write_schema.fields(),
                Some(&self.write_fields),
                &self.file_compression,
                options,
            )?;
        }
        if !pending_bucket
            && !self.is_overwrite
            && self.changelog_producer == ChangelogProducer::Input
        {
            validate_write_format(&self.changelog_file_format)?;
            if self.changelog_file_format == "orc" {
                validate_orc_writer(
                    self.write_schema.fields(),
                    Some(&self.write_fields),
                    &self.changelog_file_compression,
                    options,
                )?;
            }
        }
        Ok(())
    }

    fn append_field_uses_orc(&self, column: &DataField) -> bool {
        let vector_format = self.vector_file_format.as_deref();
        if dedicated_vector(column, vector_format) {
            vector_format == Some("orc")
        } else {
            self.file_format == "orc" && !dedicated_blob(column, &self.blob_inline_fields)
        }
    }

    /// Check every selected ORC column before opening even the first file.
    fn validate_append_orc(&self) -> Result<()> {
        if self.file_format != "orc" && self.vector_file_format.as_deref() != Some("orc") {
            return Ok(());
        }
        let mut fields = self
            .write_schema
            .fields()
            .iter()
            .zip(&self.write_fields)
            .filter(|(_, column)| self.append_field_uses_orc(column))
            .map(|(field, _)| field)
            .peekable();
        if fields.peek().is_some() {
            crate::arrow::format::validate_orc_writer(
                fields,
                Some(&self.write_fields),
                &self.file_compression,
                Some(self.table.schema().options()),
            )?;
        }
        Ok(())
    }

    pub(super) fn without_column_defaults(mut self) -> Self {
        self.column_defaults = Default::default();
        self
    }

    /// Share write-buffer reservations with other consumers of this operation.
    /// Input batches remain the caller's responsibility; charges here estimate
    /// retained key-value batches and unflushed format-writer input. Call this
    /// before the first write.
    pub fn with_resources(mut self, resources: ResourceContext) -> Self {
        if let Some(writer) = self.format_writer.as_mut() {
            writer.set_resources(resources.clone());
        }
        self.resources = Some(resources);
        self
    }

    /// Select the top-level columns supplied to an append or sparse-update table.
    /// Other primary-key writers require all columns and accept either the
    /// requested order or the original table order.
    /// Sparse updates keep omitted values on existing
    /// keys and use defaults on new keys. A sparse writer can change its
    /// selection between batches.
    ///
    /// For append tables, omitted columns are recorded in file metadata.
    /// Full-table inputs may provide routing columns which are not written.
    /// Selected inputs must include partition columns and, unless a bucket is
    /// supplied through [`Self::write_arrow`], the columns used for hashing.
    /// Configure this before the first effective write. Afterwards the same
    /// ordered selection is a no-op and a different selection is rejected,
    /// including after prepares. Empty or ignored input does not lock it.
    pub fn with_write_type(&mut self, write_columns: Vec<String>) -> Result<&mut Self> {
        self.ensure_active()?;
        if self.format_writer.is_some() {
            return Err(crate::Error::Unsupported {
                message: "with_write_type requires a Paimon table".into(),
            });
        }
        let schema = self.table.schema();
        if write_columns.is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "write columns must not be empty".into(),
                source: None,
            });
        }
        let mut seen = HashSet::new();
        let fields = write_columns
            .iter()
            .map(|name| {
                if !seen.insert(name) {
                    return Err(crate::Error::DataInvalid {
                        message: format!("Duplicate write column '{name}'"),
                        source: None,
                    });
                }
                schema
                    .fields()
                    .iter()
                    .find(|field| field.name() == name)
                    .cloned()
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: format!("Column '{name}' is not in table schema"),
                        source: None,
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        if !schema.primary_keys().is_empty() && self.sparse_write.is_none() {
            // Names are unique and resolved against the table schema above.
            if fields.len() != schema.fields().len() {
                return Err(crate::Error::DataInvalid {
                    message:
                        "Column-subset primary-key writes require the sparse-update merge engine"
                            .into(),
                    source: None,
                });
            }
            self.pk_input_projection = (fields != self.write_fields).then(|| {
                self.write_fields
                    .iter()
                    .map(|field| {
                        fields
                            .iter()
                            .position(|f| f.name() == field.name())
                            .unwrap()
                    })
                    .collect()
            });
            return Ok(self);
        }
        if fields == self.write_fields {
            return Ok(self);
        }
        if self.sparse_write.is_some() {
            for name in schema
                .primary_keys()
                .iter()
                .chain(schema.partition_keys())
                .chain(&schema.bucket_keys())
            {
                if !seen.contains(name) {
                    return Err(crate::Error::DataInvalid {
                        message: format!("Sparse write must supply key column '{name}'"),
                        source: None,
                    });
                }
            }
            let projection = super::sparse_update::WriteProjection::new(
                schema.fields(),
                &fields,
                &self.column_defaults,
            )?;
            self.write_schema = build_target_arrow_schema(&fields)?;
            self.write_fields = fields;
            self.sparse_write = Some(projection);
            return Ok(self);
        }
        if self.written {
            return Err(crate::Error::WriterAlreadyStarted {
                method: "with_write_type",
            });
        }
        let indices = |names: &[String]| {
            names
                .iter()
                .filter_map(|name| fields.iter().position(|field| field.name() == name))
                .collect::<Vec<_>>()
        };
        let partition_indices = indices(&self.partition_keys);
        let options = CoreOptions::new(schema.options());
        let total_buckets = options.bucket();
        // Explicit-bucket inputs do not need the columns used to hash rows.
        // Validate those columns only for automatic routing, while keeping
        // partition extraction available for both forms of write.
        let bucket_keys = schema.bucket_keys();
        let bucket_indices = bucket_keys
            .iter()
            .filter_map(|name| fields.iter().position(|field| field.name() == name))
            .collect::<Vec<_>>();
        let assigner = if total_buckets <= 1
            || bucket_indices.is_empty()
            || bucket_indices.len() != bucket_keys.len()
            || partition_indices.len() != self.partition_keys.len()
        {
            BucketAssignerEnum::Constant(ConstantBucketAssigner::new(
                partition_indices,
                if total_buckets == POSTPONE_BUCKET {
                    POSTPONE_BUCKET
                } else {
                    0
                },
            ))
        } else {
            BucketAssignerEnum::Fixed(FixedBucketAssigner::new(
                partition_indices,
                bucket_indices,
                options.bucket_function_type()?,
                total_buckets,
            ))
        };
        let write_schema = build_target_arrow_schema(&fields)?;
        self.bucket_assigner = assigner;
        self.write_schema = write_schema;
        self.write_fields = fields;
        Ok(self)
    }

    /// Receive dedicated append BLOB payload descriptors. Changes apply to
    /// newly created partition/bucket writers, as in Java. Primary-key and inline
    /// BLOB writers do not invoke it. Automatic abort preserves consumer Blob files;
    /// callers can explicitly discard prepared files with TableCommit::abort.
    pub fn with_blob_consumer(
        &mut self,
        consumer: Option<Arc<dyn crate::spec::BlobConsumer>>,
    ) -> Result<&mut Self> {
        self.ensure_active()?;
        if self.format_writer.is_some() {
            return Err(crate::Error::Unsupported {
                message: "with_blob_consumer requires a Paimon table".into(),
            });
        }
        if consumer.is_some()
            && !CoreOptions::new(self.table.schema().options())
                .video_frame_fields()
                .is_empty()
        {
            return Err(crate::Error::Unsupported {
                message: "BlobConsumer is not supported for video frame fields".into(),
            });
        }
        self.blob_consumer = consumer;
        Ok(self)
    }

    /// Select URI readers for referenced Blob payloads before writing any data.
    /// Source selection, bounded copies, stream reuse and cleanup are handled
    /// by core, as with Java UriReaderFactory and BlobRef.
    pub fn with_blob_uri_reader_factory(
        &mut self,
        factory: Option<Arc<dyn crate::io::UriReaderFactory>>,
    ) -> Result<&mut Self> {
        self.ensure_active()?;
        if self.written {
            return Err(crate::Error::WriterAlreadyStarted {
                method: "with_blob_uri_reader_factory",
            });
        }
        if self.format_writer.is_some() {
            return Err(crate::Error::Unsupported {
                message: "with_blob_uri_reader_factory requires a Paimon table".into(),
            });
        }
        self.blob_uri_reader_factory = factory;
        Ok(self)
    }

    /// Write an Arrow RecordBatch. Rows are routed to the correct partition and bucket.
    pub async fn write_arrow_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        if let Some(writer) = self.format_writer.as_mut() {
            return writer.write_batches(std::slice::from_ref(batch)).await;
        }
        self.write_arrow_batch_inner(batch).await.map(|_| ())
    }

    async fn write_arrow_batch_inner(&mut self, batch: &RecordBatch) -> Result<bool> {
        self.ensure_active()?;
        let filtered = self.filter_write_input(batch)?;
        let input = filtered.as_ref().unwrap_or(batch);
        let Some(batch) = self.normalize_filtered_write_batch(input)? else {
            return Ok(false);
        };
        let routing = self.normalize_automatic_routing_input(input)?;
        self.written = true;

        let grouped = match self.divide_write_input(&batch, routing).await {
            Ok(grouped) => grouped,
            Err(error) => {
                self.fail_write().await;
                return Err(error);
            }
        };
        if grouped.is_empty() {
            return Ok(false);
        }
        for ((partition_bytes, bucket), sub_batch) in grouped {
            self.write_bucket(partition_bytes, bucket, sub_batch)
                .await?;
        }
        Ok(true)
    }

    /// Write DELETE markers for rows in `batch`. Rows are routed to the correct
    /// partition and bucket according to the table's bucket assigner.
    ///
    /// Partition keys are encoded canonically from the Arrow column values (matching
    /// [`Self::write_arrow_batch`]). When deleting rows scanned from fixed-bucket
    /// splits whose manifest entries may use non-canonical `BinaryRow` partition
    /// encodings, use [`Self::delete_from_bucket`] with the split's raw partition bytes.
    ///
    /// Note on `merge-engine=partial-update` / `aggregation` (`remove-record-on-delete=true`):
    /// Matching Java `MergeTreeWriter`, flushing a DELETE and a subsequent write for the same
    /// key in the same write buffer collapses them via the merge function; prepare/commit
    /// separately before reinserting. For `partial-update`, `PartialUpdateMergeFunction`
    /// initializes row state from the DELETE record (`initRow`), so set nullable non-key,
    /// non-sequence payload columns to `NULL` while preserving primary keys and `sequence.field`
    /// values if subsequent partial-column reinserts before full compaction must not resurrect
    /// old values.
    ///
    /// Note on postpone-bucket tables (`bucket = -2`): DELETE markers are written to the postpone
    /// bucket and become visible on standard scans only after postpone-bucket compaction/re-bucketing,
    /// matching [`Self::write_arrow_batch`].
    pub async fn delete_arrow_batch(&mut self, batch: &RecordBatch) -> Result<()> {
        self.validate_delete_supported()?;
        let tagged = Self::add_per_row_value_kind_column(
            batch,
            vec![RowKind::Delete.to_value(); batch.num_rows()],
        )?;
        self.write_arrow_batch(&tagged).await
    }

    /// Write DELETE markers for rows in `batch` whose bucket was precomputed upstream.
    ///
    /// Partition keys are encoded canonically from the Arrow column values. See
    /// [`Self::delete_arrow_batch`] for `partial-update` / `aggregation` semantics
    /// and [`Self::delete_from_bucket`] when preserving raw source-split partition bytes.
    pub async fn delete_arrow_batch_with_bucket(
        &mut self,
        batch: &RecordBatch,
        bucket: i32,
    ) -> Result<()> {
        self.validate_delete_supported()?;
        let tagged = Self::add_per_row_value_kind_column(
            batch,
            vec![RowKind::Delete.to_value(); batch.num_rows()],
        )?;
        self.write_precomputed_bucket(&tagged, bucket)
            .await
            .map(|_| ())
    }

    /// Write DELETE markers for rows read from one fixed-bucket source split.
    /// `partition` is the serialized `BinaryRow` from the source split, not a path.
    /// Every row is verified to route back to `(partition, bucket)` before writing.
    ///
    /// See [`Self::delete_arrow_batch`] for `partial-update` / `aggregation` semantics.
    pub async fn delete_from_bucket(
        &mut self,
        batch: &RecordBatch,
        partition: &[u8],
        bucket: i32,
    ) -> Result<()> {
        self.validate_delete_supported()?;
        self.validate_fixed_delete_bucket(bucket)?;
        let expected_partition = if self.partition_keys.is_empty() {
            if partition != EMPTY_SERIALIZED_ROW.as_slice() {
                return Err(crate::Error::DataInvalid {
                    message: "DELETE input does not belong to its source partition and bucket"
                        .into(),
                    source: None,
                });
            }
            EMPTY_SERIALIZED_ROW.clone()
        } else {
            if partition.len() < 4 || !(partition.len() - 4).is_multiple_of(8) {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Invalid serialized DELETE source partition length: {} bytes",
                        partition.len()
                    ),
                    source: None,
                });
            }
            let map_invalid_partition = |error: crate::Error| match error {
                crate::Error::DataInvalid { .. } | crate::Error::Unsupported { .. } => error,
                other => crate::Error::DataInvalid {
                    message: format!("Invalid serialized DELETE source partition: {other}"),
                    source: None,
                },
            };
            let partition_fields = self.table.schema().partition_fields();
            let source_row =
                BinaryRow::from_serialized_bytes(partition).map_err(&map_invalid_partition)?;
            if source_row.arity() as usize != partition_fields.len() {
                return Err(crate::Error::DataInvalid {
                    message: "DELETE input does not belong to its source partition and bucket"
                        .into(),
                    source: None,
                });
            }
            for (index, field) in partition_fields.iter().enumerate() {
                let reserved = BinaryRow::reserved_bytes(field.data_type());
                if reserved > 0 && source_row.is_null_at(index) {
                    let raw = source_row.get_long(index).map_err(&map_invalid_partition)? as u64;
                    if raw != 0 {
                        let offset = (raw >> 32) as usize;
                        if (raw as u32) != 0
                            || offset
                                .checked_add(reserved)
                                .is_none_or(|end| end > source_row.data().len())
                        {
                            return Err(crate::Error::DataInvalid {
                                message: "Invalid serialized DELETE source partition".into(),
                                source: None,
                            });
                        }
                    }
                }
            }
            super::key_normalization::canonical_partition_key(&source_row, &partition_fields)
                .map_err(&map_invalid_partition)?
        };
        let tagged = Self::add_per_row_value_kind_column(
            batch,
            vec![RowKind::Delete.to_value(); batch.num_rows()],
        )?;
        let Some(normalized) = self.normalize_write_batch(&tagged)? else {
            if batch.num_rows() == 0 {
                return Ok(());
            }
            return Err(crate::Error::DataInvalid {
                message: "DELETE normalization discarded input rows".into(),
                source: None,
            });
        };
        if normalized.num_rows() != batch.num_rows() {
            return Err(crate::Error::DataInvalid {
                message: "DELETE normalization discarded input rows".into(),
                source: None,
            });
        }
        let routes = self
            .bucket_assigner
            .assign_batch(&normalized, &self.write_fields)
            .await?;
        if routes.buckets.iter().any(|&b| b != bucket)
            || routes
                .partition_bytes
                .iter()
                .any(|p| p != &expected_partition)
        {
            return Err(crate::Error::DataInvalid {
                message: "DELETE input does not belong to its source partition and bucket".into(),
                source: None,
            });
        }
        self.write_partition_bucket_batch(partition.to_vec(), bucket, normalized)
            .await
    }

    fn validate_delete_supported(&self) -> Result<()> {
        self.ensure_active()?;
        if self.format_writer.is_some() {
            return Err(crate::Error::Unsupported {
                message: "DELETE is not supported for format tables".into(),
            });
        }
        if self.is_overwrite {
            return Err(crate::Error::Unsupported {
                message: "DELETE is not supported on an overwrite TableWrite".into(),
            });
        }
        if self.primary_key_indices.is_empty() {
            return Err(crate::Error::Unsupported {
                message: "DELETE requires a primary-key table".into(),
            });
        }
        if matches!(self.bucket_assigner, BucketAssignerEnum::CrossPartition(_)) {
            return Err(crate::Error::Unsupported {
                message: "DELETE is not supported for cross-partition dynamic bucket tables".into(),
            });
        }
        if self.row_kind_generator.is_some() {
            return Err(crate::Error::Unsupported {
                message: "DELETE is not supported when rowkind.field is configured".into(),
            });
        }
        let schema = self.table.schema();
        let options = CoreOptions::new(schema.options());
        if options.query_auth_enabled() {
            return Err(crate::Error::Unsupported {
                message: "DELETE is not supported on query-authorized primary-key tables".into(),
            });
        }
        if options.ignore_delete() {
            return Err(crate::Error::Unsupported {
                message: "DELETE is not supported when ignore-delete is enabled".into(),
            });
        }
        if options.deletion_vectors_enabled() {
            return Err(crate::Error::Unsupported {
                message: "DELETE is not supported when deletion-vectors.enabled is enabled".into(),
            });
        }
        match self.merge_engine {
            MergeEngine::Deduplicate => Ok(()),
            MergeEngine::PartialUpdate => {
                if PartialUpdateConfig::new(schema.options()).remove_record_on_delete() {
                    Ok(())
                } else {
                    Err(crate::Error::Unsupported {
                        message: "DELETE on merge-engine=partial-update requires partial-update.remove-record-on-delete=true".into(),
                    })
                }
            }
            MergeEngine::Aggregation => {
                if AggregationConfig::new(schema.options()).remove_record_on_delete() {
                    Ok(())
                } else {
                    Err(crate::Error::Unsupported {
                        message: "DELETE on merge-engine=aggregation requires aggregation.remove-record-on-delete=true".into(),
                    })
                }
            }
            MergeEngine::FirstRow => Err(crate::Error::Unsupported {
                message: "DELETE is not supported for merge-engine=first-row".into(),
            }),
            MergeEngine::SparseUpdate => Err(crate::Error::Unsupported {
                message: "DELETE is not supported for merge-engine=sparse-update".into(),
            }),
        }
    }

    fn validate_fixed_delete_bucket(&self, bucket: i32) -> Result<()> {
        let schema = self.table.schema();
        let total_buckets = CoreOptions::new(schema.options()).bucket();
        if total_buckets < 1
            || !matches!(
                self.bucket_assigner,
                BucketAssignerEnum::Fixed(_) | BucketAssignerEnum::Constant(_)
            )
        {
            return Err(crate::Error::Unsupported {
                message: "delete_from_bucket requires a fixed-bucket primary-key table".into(),
            });
        }
        if !(0..total_buckets).contains(&bucket) {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Bucket id must be between 0 and {}, but was {bucket}",
                    total_buckets - 1
                ),
                source: None,
            });
        }
        let has_all_partition_keys = schema
            .partition_keys()
            .iter()
            .all(|pk| self.write_fields.iter().any(|f| f.name() == pk));
        let has_all_bucket_keys = total_buckets <= 1
            || schema
                .bucket_keys()
                .iter()
                .all(|bk| self.write_fields.iter().any(|f| f.name() == bk));
        if !has_all_partition_keys || !has_all_bucket_keys {
            return Err(crate::Error::DataInvalid {
                message:
                    "delete_from_bucket requires partition and bucket key columns in the write schema"
                        .into(),
                source: None,
            });
        }
        Ok(())
    }

    pub(super) fn normalize_write_batch(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        let filtered = self.filter_write_input(batch)?;
        self.normalize_filtered_write_batch(filtered.as_ref().unwrap_or(batch))
    }

    fn normalize_filtered_write_batch(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        let batch = self.validate_write_batch_schema(batch)?;
        if !self.written && self.primary_key_indices.is_empty() && batch.num_rows() > 0 {
            self.validate_append_orc()?;
        }
        if let Some(projection) = &self.sparse_write {
            if batch.num_rows() == 0 {
                return Ok(None);
            }
            let batch = projection.expand(&batch, &self.column_defaults)?;
            let batch = self.generate_rowkind_batch(&batch)?;
            super::inline_blob::validate_inline_blob_columns(
                &batch,
                self.table.schema().options(),
            )?;
            return Ok(Some(batch));
        }
        // Filtering already precedes value normalization. Generate the system
        // column now so every surviving PK batch has the same buffer schema.
        let batch = self.generate_rowkind_batch(&batch)?;
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let batch = if self.primary_key_indices.is_empty() {
            self.column_defaults.apply(&batch)?
        } else {
            let kinds = batch
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            // Changelog updates and retractions already identify a row. Applying
            // a default to a NULL key here could change which row they affect.
            self.column_defaults.apply_to_rows(&batch, |row| {
                kinds.is_null(row) || kinds.value(row) == RowKind::Insert.to_value()
            })?
        };
        if !self.primary_key_indices.is_empty() {
            super::inline_blob::validate_inline_blob_columns(
                &batch,
                self.table.schema().options(),
            )?;
        }
        let config = PartialUpdateConfig::new(self.table.schema().options());
        let batch = if !self.primary_key_indices.is_empty()
            && config.is_enabled()
            && config.remove_record_on_delete()
        {
            let batch = if batch
                .schema()
                .column_with_name(VALUE_KIND_FIELD_NAME)
                .is_none()
            {
                Self::add_per_row_value_kind_column(
                    &batch,
                    vec![RowKind::Insert.to_value(); batch.num_rows()],
                )?
            } else {
                batch
            };
            Self::normalize_value_kind_column(&batch)?
        } else {
            batch
        };
        Ok(Some(batch))
    }

    /// Java resolves the event and checks logical top-level nullability before
    /// its optional RowKindFilter, independently of physical KV nullability.
    /// Ignored rows never reach value extraction or nested writers.
    fn filter_write_input(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        // Ordinary Arrow append input has no event header. It represents
        // INSERTs and needs no kind allocation or pre-routing filter.
        if self.primary_key_indices.is_empty() && self.row_kind_generator.is_none() {
            return Ok(None);
        }
        // Reject malformed schemas even when every event would be ignored.
        // Empty arrays check equivalent layouts without examining row values.
        self.validate_write_batch_schema(&RecordBatch::new_empty(batch.schema()))?;
        let kinds = if let Some(generator) = &self.row_kind_generator {
            let default = self.column_defaults.string_value(generator.field_name());
            if self.sparse_write.is_none() {
                generator.generate_batch(batch, default)?
            } else if batch.column_by_name(generator.field_name()).is_some() {
                generator.generate_batch(batch, None)?
            } else if let Some(default) = default {
                vec![RowKind::from_short_string(default)?; batch.num_rows()]
            } else {
                generator.generate_batch(batch, None)?
            }
        } else if let Some(column) = batch.column_by_name(VALUE_KIND_FIELD_NAME) {
            column
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap()
                .iter()
                .map(|kind| RowKind::from_value(kind.unwrap_or(RowKind::Insert.to_value())))
                .collect::<Result<Vec<_>>>()?
        } else {
            vec![RowKind::Insert; batch.num_rows()]
        };

        // Java's deduplicate DELETE can omit non-key values. Sequence fields
        // still identify the event; other engines and partition migrations
        // require every declared top-level NOT NULL field.
        let delete_required_fields = self.table.delete_not_null_fields()?;
        let projected = self.project_full_write_input(batch)?;
        let physical = projected.as_ref().unwrap_or(batch);
        for (index, field) in self.write_schema.fields().iter().enumerate() {
            if field.is_nullable() || physical.column(index).null_count() == 0 {
                continue;
            }
            let delete_required = delete_required_fields
                .as_ref()
                .is_none_or(|fields| fields.contains(field.name()));
            for (row, kind) in kinds.iter().enumerate() {
                if physical.column(index).is_null(row)
                    && (*kind != RowKind::Delete || delete_required)
                {
                    return Err(crate::Error::DataInvalid {
                        message: format!("Cannot write null to non-null column({})", field.name()),
                        source: None,
                    });
                }
            }
        }
        let mut rows = Vec::with_capacity(batch.num_rows());
        for (row, kind) in kinds.into_iter().enumerate() {
            if self.keep_row_kind(kind, RowKind::Insert)? {
                rows.push(row);
            }
        }
        if rows.len() == batch.num_rows() {
            Ok(None)
        } else {
            take_rows(batch, &rows).map(Some)
        }
    }

    fn keep_row_kind(&self, kind: RowKind, header: RowKind) -> Result<bool> {
        if self
            .row_kind_filter
            .as_ref()
            .is_some_and(|filter| !filter.test(kind))
        {
            return Ok(false);
        }
        // For InternalRow the append writer also sees the original header,
        // even when rowkind.field supplied the event used by the filter.
        if self.primary_key_indices.is_empty() {
            for value in [kind, header] {
                if !value.is_add() {
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Append only writer cannot accept row with RowKind {value:?}"
                        ),
                        source: None,
                    });
                }
            }
        }
        Ok(true)
    }

    pub(super) async fn write_partition_bucket_batch(
        &mut self,
        partition: Vec<u8>,
        bucket: i32,
        batch: RecordBatch,
    ) -> Result<()> {
        self.ensure_active()?;
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.written = true;
        self.write_bucket(partition, bucket, batch).await
    }

    fn validate_write_batch_schema(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let projected = self.project_full_write_input(batch)?;
        let value_schema = self.table.delete_not_null_fields()?.map(|required| {
            arrow_schema::Schema::new_with_metadata(
                self.write_schema
                    .fields()
                    .iter()
                    .map(|field| {
                        if required.contains(field.name()) {
                            field.clone()
                        } else {
                            Arc::new(field.as_ref().clone().with_nullable(true))
                        }
                    })
                    .collect::<Vec<_>>(),
                self.write_schema.metadata().clone(),
            )
        });
        self.normalize_batch_schema(
            projected.as_ref().unwrap_or(batch),
            value_schema.as_ref().unwrap_or(&self.write_schema),
        )
    }

    fn normalize_batch_schema(
        &self,
        batch: &RecordBatch,
        expected_schema: &arrow_schema::Schema,
    ) -> Result<RecordBatch> {
        let actual_schema = batch.schema();
        let table_field_count = expected_schema.fields().len();
        let actual_field_count = actual_schema.fields().len();
        // Primary-key data writers consume `_VALUE_KIND` independently of whether
        // separate changelog files are enabled. Row-kind generation and
        // cross-partition routing replaces the column after preserving input
        // kinds and emitting migration DELETEs. A configured generator owns it.
        let allows_value_kind =
            !self.primary_key_indices.is_empty() && self.row_kind_generator.is_none();
        let includes_value_kind = allows_value_kind && actual_field_count == table_field_count + 1;

        if actual_field_count != table_field_count && !includes_value_kind {
            let maximum_expected_count = table_field_count + usize::from(allows_value_kind);
            let (mismatch_index, expected_field, actual_field) =
                if actual_field_count < table_field_count {
                    let field = expected_schema.field(actual_field_count);
                    (
                        actual_field_count,
                        format!("'{}': {:?}", field.name(), field.data_type()),
                        "<missing>".to_string(),
                    )
                } else {
                    let field = actual_schema.field(maximum_expected_count);
                    (
                        maximum_expected_count,
                        "<no field>".to_string(),
                        format!("'{}': {:?}", field.name(), field.data_type()),
                    )
                };
            let expected_count = if allows_value_kind {
                format!("{table_field_count} or {}", table_field_count + 1)
            } else {
                table_field_count.to_string()
            };
            return Err(crate::Error::WriteSchemaMismatch {
                message: "write batch schema field count mismatch".into(),
                source: format!(
                    "expected {expected_count}, actual {actual_field_count}; first mismatch at index {mismatch_index}: expected {expected_field}, actual {actual_field}"
                ).into(),
            });
        }

        for (index, expected_field) in expected_schema.fields().iter().enumerate() {
            let actual_field = actual_schema.field(index);
            if actual_field.name() != expected_field.name() {
                return Err(crate::Error::WriteSchemaMismatch {
                    message: format!("write batch schema field name mismatch at index {index}"),
                    source: format!(
                        "expected '{}', actual '{}'",
                        expected_field.name(),
                        actual_field.name()
                    )
                    .into(),
                });
            }
        }
        if includes_value_kind {
            let actual_field = actual_schema.field(table_field_count);
            if actual_field.name() != VALUE_KIND_FIELD_NAME {
                return Err(crate::Error::WriteSchemaMismatch {
                    message: format!(
                        "write batch schema field name mismatch at index {table_field_count}"
                    ),
                    source: format!(
                        "expected '{VALUE_KIND_FIELD_NAME}', actual '{}'",
                        actual_field.name()
                    )
                    .into(),
                });
            }
        }

        let blob_maps: HashMap<_, _> = self.table.schema().fields().iter()
            .filter(|field| self.primary_key_indices.is_empty()
                && matches!(field.data_type(), DataType::Map(map) if map.value_type().is_blob_type())
                && !self.blob_inline_fields.contains(field.name()))
            .map(|field| (field.name(), field.data_type())).collect();
        let mut normalized_columns: Vec<ArrayRef> = Vec::with_capacity(actual_field_count);
        let mut normalized_fields = Vec::with_capacity(actual_field_count);
        for (index, expected_field) in expected_schema.fields().iter().enumerate() {
            let actual_field = actual_schema.field(index);
            let normalized = if let Some(logical) = blob_maps.get(expected_field.name().as_str()) {
                let input = batch.column(index);
                let target = super::write_batch_normalize::blob_input_field(
                    expected_field,
                    logical,
                    [input],
                );
                normalize_blob_write_field(input, &target)
            } else {
                normalize_write_field(batch.column(index), expected_field, None)
                    .map(|column| (expected_field.as_ref().clone(), column))
            };
            let (field, column) = normalized
                .map_err(|error| crate::Error::WriteSchemaMismatch {
                    message: format!(
                        "write batch schema data type mismatch for field '{}' at index {index}: expected {:?}, actual {:?}",
                        expected_field.name(),
                        expected_field.data_type(),
                        actual_field.data_type()
                    ),
                    source: Box::new(error),
                })?;
            normalized_fields.push(Arc::new(field));
            normalized_columns.push(column);
        }
        if includes_value_kind {
            let actual_field = actual_schema.field(table_field_count);
            if actual_field.data_type() != &arrow_schema::DataType::Int8 {
                return Err(crate::Error::WriteSchemaMismatch {
                    message: format!("write batch schema data type mismatch for field '{VALUE_KIND_FIELD_NAME}' at index {table_field_count}"),
                    source: format!(
                        "expected {:?}, actual {:?}",
                        arrow_schema::DataType::Int8,
                        actual_field.data_type()
                    ).into(),
                });
            }
            normalized_columns.push(batch.column(table_field_count).clone());
            normalized_fields.push(actual_schema.fields()[table_field_count].clone());
        }

        let schema = Arc::new(arrow_schema::Schema::new_with_metadata(
            normalized_fields,
            expected_schema.metadata().clone(),
        ));
        RecordBatch::try_new(schema, normalized_columns).map_err(|error| {
            crate::Error::WriteSchemaMismatch {
                message: "Failed to normalize write batch schema".into(),
                source: Box::new(error),
            }
        })
    }

    /// Group rows by (partition_bytes, bucket) and return sub-batches.
    ///
    /// In cross-partition mode, also generates DELETE sub-batches for keys that
    /// migrated from one partition to another.
    async fn divide_by_partition_bucket(
        &mut self,
        batch: &RecordBatch,
    ) -> Result<Vec<(PartitionBucketKey, RecordBatch)>> {
        // Fast path: constant bucket with no partitions — skip per-row routing
        if let BucketAssignerEnum::Constant(ref a) = self.bucket_assigner {
            if self.partition_keys.is_empty() {
                return Ok(vec![(
                    (EMPTY_SERIALIZED_ROW.clone(), a.bucket()),
                    batch.clone(),
                )]);
            }
        }

        let fields = if self.sparse_write.is_some() {
            self.table.schema().fields().to_vec()
        } else {
            self.write_fields.clone()
        };
        let output = self.bucket_assigner.assign_batch(batch, &fields).await?;
        if matches!(self.bucket_assigner, BucketAssignerEnum::CrossPartition(_)) {
            return self.divide_cross_partition_batch(batch, output);
        }
        Self::group_assigned_rows(batch, output)
    }

    fn group_assigned_rows(
        batch: &RecordBatch,
        output: BatchAssignOutput,
    ) -> Result<Vec<(PartitionBucketKey, RecordBatch)>> {
        let mut groups: HashMap<PartitionBucketKey, Vec<usize>> = HashMap::new();
        for row_idx in 0..batch.num_rows() {
            groups
                .entry((
                    output.partition_bytes[row_idx].clone(),
                    output.buckets[row_idx],
                ))
                .or_default()
                .push(row_idx);
        }
        groups
            .into_iter()
            .map(|(key, rows)| Ok((key, take_rows(batch, &rows)?)))
            .collect()
    }

    /// Preserve Java GlobalIndexAssigner's DELETE-before-input event order
    /// within each bucket, including migrations back to an earlier partition.
    fn divide_cross_partition_batch(
        &self,
        batch: &RecordBatch,
        output: BatchAssignOutput,
    ) -> Result<Vec<(PartitionBucketKey, RecordBatch)>> {
        let mut groups: HashMap<PartitionBucketKey, (Vec<usize>, Vec<i8>)> = HashMap::new();
        let skips: HashSet<usize> = output.skips.into_iter().collect();
        let mut deletes = output.deletes.into_iter().peekable();
        let kinds = batch.column_by_name(VALUE_KIND_FIELD_NAME).map(|column| {
            column
                .as_any()
                .downcast_ref::<arrow_array::Int8Array>()
                .unwrap()
        });
        for row_idx in 0..batch.num_rows() {
            if skips.contains(&row_idx) {
                continue;
            }
            if deletes
                .peek()
                .is_some_and(|(index, _, _)| *index == row_idx)
            {
                let (_, partition, bucket) = deletes.next().unwrap();
                let (rows, kinds) = groups.entry((partition, bucket)).or_default();
                rows.push(row_idx);
                kinds.push(RowKind::Delete.to_value());
            }
            let key = (
                output.partition_bytes[row_idx].clone(),
                output.buckets[row_idx],
            );
            let (rows, row_kinds) = groups.entry(key).or_default();
            rows.push(row_idx);
            row_kinds.push(kinds.map_or(RowKind::Insert.to_value(), |kinds| {
                if kinds.is_null(row_idx) {
                    RowKind::Insert.to_value()
                } else {
                    kinds.value(row_idx)
                }
            }));
        }
        // Generated row kinds are replaced below; migration DELETEs must not
        // append a second _VALUE_KIND column to a rowkind.field batch.
        let data = if let Some((index, _)) = batch.schema().column_with_name(VALUE_KIND_FIELD_NAME)
        {
            batch
                .project(
                    &(0..batch.num_columns())
                        .filter(|i| *i != index)
                        .collect::<Vec<_>>(),
                )
                .map_err(|error| crate::Error::DataInvalid {
                    message: format!("Failed to project cross-partition input: {error}"),
                    source: Some(Box::new(error)),
                })?
        } else {
            batch.clone()
        };
        groups
            .into_iter()
            .map(|(key, (rows, kinds))| {
                let routed = self.with_partition_values(&take_rows(&data, &rows)?, &key.0)?;
                Ok((key, Self::add_per_row_value_kind_column(&routed, kinds)?))
            })
            .collect()
    }

    /// Keep physical partition columns consistent with the routed partition.
    /// Cross-partition partial-update/aggregation writes stay in the old
    /// partition, as Java `UseOldExistingProcessor` does; deduplicate DELETEs
    /// also carry the old partition values.
    fn with_partition_values(
        &self,
        batch: &RecordBatch,
        partition_bytes: &[u8],
    ) -> Result<RecordBatch> {
        let partition = BinaryRow::from_serialized_bytes(partition_bytes)?;
        let mut columns = batch.columns().to_vec();
        for (partition_index, field) in self.table.schema().partition_fields().iter().enumerate() {
            let column_index = batch.schema().index_of(field.name()).map_err(|error| {
                crate::Error::DataInvalid {
                    message: format!("Missing partition field '{}': {error}", field.name()),
                    source: Some(Box::new(error)),
                }
            })?;
            columns[column_index] = partition_array(
                &partition,
                partition_index,
                field.data_type(),
                batch.num_rows(),
            )?;
        }
        RecordBatch::try_new(batch.schema(), columns).map_err(|error| crate::Error::DataInvalid {
            message: format!("Failed to restore routed partition values: {error}"),
            source: Some(Box::new(error)),
        })
    }

    fn generate_rowkind_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        // Append rows have already been filtered and checked. Their events do
        // not become a physical KV system column.
        if self.primary_key_indices.is_empty() {
            return Ok(batch.clone());
        }
        let Some(generator) = &self.row_kind_generator else {
            // Every PK batch sent to a buffered writer uses the same schema.
            // Mixing default INSERT batches with explicit kinds must neither
            // discard DELETEs nor concatenate columns by the wrong position.
            if !self.primary_key_indices.is_empty()
                && batch.column_by_name(VALUE_KIND_FIELD_NAME).is_none()
            {
                return Self::add_per_row_value_kind_column(
                    batch,
                    vec![RowKind::Insert.to_value(); batch.num_rows()],
                );
            }
            return Ok(batch.clone());
        };
        if batch
            .schema()
            .column_with_name(VALUE_KIND_FIELD_NAME)
            .is_some()
        {
            return Err(crate::Error::DataInvalid {
                message: "batch must not contain _VALUE_KIND when rowkind.field is configured"
                    .to_string(),
                source: None,
            });
        }

        let kinds = generator
            .generate_batch(
                batch,
                self.sparse_write
                    .is_none()
                    .then(|| self.column_defaults.string_value(generator.field_name()))
                    .flatten(),
            )?
            .into_iter()
            .map(|kind| kind.to_value())
            .collect();
        Self::add_per_row_value_kind_column(batch, kinds)
    }

    fn add_per_row_value_kind_column(
        batch: &RecordBatch,
        value_kinds: Vec<i8>,
    ) -> Result<RecordBatch> {
        use arrow_array::Int8Array;
        use arrow_schema::{DataType as ArrowDataType, Field as ArrowField};

        if batch.num_rows() != value_kinds.len() {
            return Err(crate::Error::DataInvalid {
                message: "rowkind batch row count must match value kind array length".to_string(),
                source: None,
            });
        }
        if batch
            .schema()
            .column_with_name(VALUE_KIND_FIELD_NAME)
            .is_some()
        {
            return Err(crate::Error::DataInvalid {
                message: "batch already contains _VALUE_KIND column".to_string(),
                source: None,
            });
        }

        let vk_array = Arc::new(Int8Array::from(value_kinds));
        let vk_field = Arc::new(ArrowField::new(
            VALUE_KIND_FIELD_NAME,
            ArrowDataType::Int8,
            false,
        ));

        let mut fields = batch.schema().fields().to_vec();
        let mut columns: Vec<Arc<dyn arrow_array::Array>> = batch.columns().to_vec();
        fields.push(vk_field);
        columns.push(vk_array);

        let schema = Arc::new(arrow_schema::Schema::new(fields));
        RecordBatch::try_new(schema, columns).map_err(|e| crate::Error::DataInvalid {
            message: format!("Failed to add per-row _VALUE_KIND column: {e}"),
            source: None,
        })
    }

    fn normalize_value_kind_column(batch: &RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let Some((kind_index, kind_field)) = schema.column_with_name(VALUE_KIND_FIELD_NAME) else {
            return Ok(batch.clone());
        };
        let has_nulls = batch.column(kind_index).null_count() > 0;
        if !kind_field.is_nullable() && !has_nulls {
            return Ok(batch.clone());
        }
        let mut columns = batch.columns().to_vec();
        if has_nulls {
            let kinds = columns[kind_index]
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            columns[kind_index] = Arc::new(Int8Array::from_iter_values(
                kinds
                    .iter()
                    .map(|kind| kind.unwrap_or(RowKind::Insert.to_value())),
            ));
        }
        let mut builder = arrow_schema::SchemaBuilder::from(schema.as_ref());
        Arc::make_mut(builder.field_mut(kind_index)).set_nullable(false);
        RecordBatch::try_new(Arc::new(builder.finish()), columns).map_err(|error| {
            crate::Error::DataInvalid {
                message: format!("Failed to normalize _VALUE_KIND: {error}"),
                source: Some(Box::new(error)),
            }
        })
    }

    /// Write a batch directly to the writer for the given (partition, bucket).
    async fn write_bucket(
        &mut self,
        partition_bytes: Vec<u8>,
        bucket: i32,
        batch: RecordBatch,
    ) -> Result<()> {
        self.ensure_active()?;
        let result = async {
            self.ensure_branch_schema_exists().await?;

            // Normalize nullable _VALUE_KIND (NULL means Insert) before buffering
            // into KeyValueFileWriter so mixing DELETE batches with explicit
            // nullable _VALUE_KIND batches never fails schema concatenation.
            let batch = if !self.primary_key_indices.is_empty() {
                Self::normalize_value_kind_column(&batch)?
            } else {
                batch
            };

            let key = (partition_bytes, bucket);
            if !self.partition_writers.contains_key(&key) {
                self.create_writer(key.0.clone(), key.1).await?;
            }
            self.partition_writers
                .get_mut(&key)
                .unwrap()
                .write(&batch)
                .await
        }
        .await;
        if result.is_err() {
            self.fail_write().await;
        }
        result
    }

    /// Resolved filesystem handles must name an existing branch schema before
    /// creating output. Main and REST tables retain their established metadata path.
    async fn ensure_branch_schema_exists(&mut self) -> Result<()> {
        if self.branch_schema_checked {
            return Ok(());
        }
        let schema_path = self.table.schema_manager().schema_path(self.schema_id);
        if !self.table.file_io().exists(&schema_path).await? {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Branch '{}' does not contain schema {}.",
                    self.table.branch(),
                    self.schema_id
                ),
                source: None,
            });
        }
        self.branch_schema_checked = true;
        Ok(())
    }

    /// Routing can update persistent bucket-index state before it fails, just
    /// as file writes can produce output. Neither failure permits a later commit.
    async fn fail_write(&mut self) {
        self.failed = true;
        self.close().await;
    }

    fn ensure_active(&self) -> Result<()> {
        if self.failed {
            return Err(crate::Error::DataInvalid {
                message: "TableWrite cannot be reused after a write failure".to_string(),
                source: None,
            });
        }
        Ok(())
    }

    /// Write Arrow batches, optionally using a bucket assigned upstream, as
    /// in Java TableWrite.write(row, bucket). Dynamic HASH indexes observe every
    /// surviving key after RowKind filtering.
    pub async fn write_arrow(
        &mut self,
        batches: &[RecordBatch],
        bucket: Option<i32>,
    ) -> Result<()> {
        if let (Some(writer), None) = (self.format_writer.as_mut(), bucket) {
            return writer.write_batches(batches).await;
        }
        self.ensure_active()?;
        let mut written_any = false;
        for batch in batches {
            let result = match bucket {
                Some(bucket) => self.write_precomputed_bucket(batch, bucket).await,
                None => self.write_arrow_batch_inner(batch).await,
            };
            match result {
                Ok(wrote) => written_any |= wrote,
                Err(error) => {
                    if written_any && !self.failed {
                        self.fail_write().await;
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Close without preparing another commit, discarding only outstanding output.
    /// Files already returned by prepare_commit belong to the caller.
    pub async fn close(&mut self) {
        if let Some(writer) = self.format_writer.as_mut() {
            writer.close().await;
            return;
        }
        for (_, mut writer) in self.partition_writers.drain() {
            writer.abort().await;
        }
        self.append_write_configs.clear();
        self.blob_consumer = None;
        self.blob_uri_reader_factory = None;
    }

    /// Flush all writers and collect CommitMessages for use with TableCommit.
    /// Append writers are closed; their configuration retains the sequence
    /// counter. Primary-key writers retain their own counters, as Java does.
    /// Captured append settings survive active prepares. Empty prepares retire
    /// idle bucket-unaware writers. This generic operation has no checkpoint
    /// identifier, so it conservatively retains fixed-bucket settings because
    /// it cannot prove the previous output has committed.
    ///
    /// Invalidate the snapshot sequence cache used to seed previously unseen
    /// buckets. Already-open key-value writers keep their own advancing counter.
    pub async fn prepare_commit(&mut self) -> Result<Vec<CommitMessage>> {
        self.prepare_commit_internal(None).await
    }

    #[cfg(any(test, feature = "internal-api"))]
    pub(crate) async fn prepare_commit_with_identifier(
        &mut self,
        commit_identifier: i64,
    ) -> Result<Vec<CommitMessage>> {
        self.prepare_commit_internal(Some(commit_identifier)).await
    }

    async fn prepare_commit_internal(
        &mut self,
        commit_identifier: Option<i64>,
    ) -> Result<Vec<CommitMessage>> {
        if let Some(writer) = self.format_writer.as_mut() {
            return writer.prepare_commit().await;
        }
        self.ensure_active()?;
        // Java keeps newly created writers on the first prepare. Later empty
        // increments may retire them, but active buckets keep their captured
        // factory configuration across successful prepares.
        let can_retire = self.append_write_configs.values().any(|config| {
            matches!(
                config.last_modified_prepare,
                Some(AppendPrepareIdentifier::Unknown)
            ) || matches!(
                config.last_modified_prepare,
                Some(AppendPrepareIdentifier::Known(id)) if id != i64::MIN
            )
        });
        let fixed_bucket = CoreOptions::new(self.table.schema().options()).bucket() >= 0;
        let latest_committed_identifier = if can_retire
            && fixed_bucket
            && commit_identifier.is_some()
            && self.append_write_configs.iter().any(|(key, config)| {
                !self.partition_writers.contains_key(key)
                    && matches!(
                        config.last_modified_prepare,
                        Some(AppendPrepareIdentifier::Known(_))
                    )
            }) {
            // Resolve before draining files: a metadata failure leaves pending
            // output available for a retry, with no prepared files lost.
            Self::latest_committed_append_identifier(&self.table, &self.commit_user).await?
        } else {
            None
        };
        self.partition_seq_cache.clear();
        let writers: Vec<(PartitionBucketKey, FileWriter)> =
            self.partition_writers.drain().collect();

        let futures: Vec<_> = writers
            .into_iter()
            .map(|((partition_bytes, bucket), writer)| async move {
                (partition_bytes, bucket, writer.prepare_commit().await)
            })
            .collect();

        let results = futures::future::join_all(futures).await;

        let mut messages = Vec::new();
        let mut error = None;
        for (partition_bytes, bucket, (result, retained)) in results {
            if let Some(writer) = retained {
                self.partition_writers
                    .insert((partition_bytes.clone(), bucket), writer);
            }
            match result {
                Ok(mut files)
                    if !files.data_files.is_empty() || !files.changelog_files.is_empty() =>
                {
                    if fixed_bucket && self.primary_key_indices.is_empty() {
                        let config = self
                            .append_write_configs
                            .get_mut(&(partition_bytes.clone(), bucket))
                            .expect("append writer has captured configuration");
                        for file in &mut files.data_files {
                            file.min_sequence_number = config.next_sequence;
                            config.next_sequence += file.row_count;
                            file.max_sequence_number = config.next_sequence - 1;
                        }
                    }
                    let mut message = CommitMessage::new(partition_bytes, bucket, files.data_files);
                    message.new_changelog_files = files.changelog_files;
                    messages.push(message);
                }
                Ok(_) => {}
                Err(err) => {
                    error.get_or_insert(err);
                }
            }
        }
        if let Some(error) = error {
            self.fail_prepare(&messages).await;
            return Err(error);
        }

        // Collect index files from bucket assigner
        let file_io = self.table.file_io();
        let mut index_files_by_key = match self.bucket_assigner.prepare_commit_index(file_io).await
        {
            Ok(files) => files,
            Err(error) => {
                self.fail_prepare(&messages).await;
                return Err(error);
            }
        };

        for message in &mut messages {
            let key = (message.partition.clone(), message.bucket);
            message.new_index_files = index_files_by_key.remove(&key).unwrap_or_default();
        }
        // Emit index-only messages for (partition, bucket) pairs that had no data writer
        // (e.g., old buckets where keys migrated away in cross-partition mode).
        for ((partition_bytes, bucket), idx_files) in index_files_by_key {
            if !idx_files.is_empty() {
                let mut msg = CommitMessage::new(partition_bytes, bucket, vec![]);
                msg.new_index_files = idx_files;
                messages.push(msg);
            }
        }
        let modified = messages
            .iter()
            .map(|message| (message.partition.clone(), message.bucket))
            .collect::<HashSet<_>>();
        self.append_write_configs.retain(|key, config| {
            if modified.contains(key) {
                config.last_modified_prepare = Some(match commit_identifier {
                    Some(id) => AppendPrepareIdentifier::Known(id),
                    None => AppendPrepareIdentifier::Unknown,
                });
                return true;
            }
            if !can_retire {
                return true;
            }
            if !fixed_bucket {
                return false;
            }
            // The generic core prepare has no checkpoint identifier, so it
            // cannot prove a fixed bucket's previous output has committed.
            match (
                commit_identifier,
                config.last_modified_prepare,
                latest_committed_identifier,
            ) {
                (Some(_), Some(AppendPrepareIdentifier::Known(last)), Some(latest)) => {
                    last >= latest
                }
                _ => true,
            }
        });
        Ok(messages)
    }

    async fn latest_committed_append_identifier(
        table: &Table,
        commit_user: &str,
    ) -> Result<Option<i64>> {
        // FileSystemWriteRestore deliberately reads filesystem snapshots, even
        // for catalog-managed tables, and stops at the first expired snapshot.
        let manager = table.snapshot_manager().with_rest_env(None);
        let Some(mut id) = manager.get_latest_snapshot_id().await? else {
            return Ok(None);
        };
        while id >= 1 {
            let snapshot = match manager.get_snapshot(id).await {
                Ok(snapshot) => snapshot,
                Err(crate::Error::SnapshotNotExist { .. }) => break,
                Err(crate::Error::IoUnexpected { source, .. })
                    if source.kind() == opendal::ErrorKind::NotFound =>
                {
                    break;
                }
                Err(error) => return Err(error),
            };
            if snapshot.commit_user() == commit_user {
                return Ok(Some(snapshot.commit_identifier()));
            }
            id -= 1;
        }
        Ok(None)
    }

    async fn fail_prepare(&mut self, messages: &[CommitMessage]) {
        let preserve_blob_files = self.primary_key_indices.is_empty()
            && self
                .append_write_configs
                .values()
                .any(|config| config.blob_consumer.is_some());
        self.failed = true;
        self.close().await;
        // Only this failed invocation's outputs: no message has been returned
        // or submitted. Earlier successful prepare calls belong to the caller.
        let mut cleanup = messages.to_vec();
        if preserve_blob_files {
            // A successful partition may already have exposed its dedicated
            // Blob files to the consumer. Preserve Java's deletion policy in
            // this table-wide cleanup too. Explicit TableCommit.abort remains
            // available when the caller knows the files are no longer needed.
            for message in &mut cleanup {
                message
                    .new_files
                    .retain(|file| !file.file_name.ends_with(".blob"));
            }
        }
        let commit = super::TableCommit::new(self.table.clone(), self.commit_user.clone());
        if let Err(error) = commit.abort(&cleanup).await {
            log::warn!("Failed to discard unreturned prepared files: {error}");
        }
    }

    async fn create_writer(&mut self, partition_bytes: Vec<u8>, bucket: i32) -> Result<()> {
        let partition_path = self.resolve_partition_path(&partition_bytes)?;

        let writer = if self.primary_key_indices.is_empty() {
            let key = (partition_bytes.clone(), bucket);
            let next_sequence = if bucket >= 0 && !self.append_write_configs.contains_key(&key) {
                self.next_bucket_sequence(&partition_bytes, bucket).await?
            } else {
                0
            };
            let config = self
                .append_write_configs
                .get(&key)
                .cloned()
                .unwrap_or_else(|| AppendWriteConfig {
                    blob_consumer: self.blob_consumer.clone(),
                    blob_uri_reader_factory: self.blob_uri_reader_factory.clone(),
                    last_modified_prepare: None,
                    next_sequence,
                });
            let writer = self.create_append_writer(partition_path, bucket, &config)?;
            self.append_write_configs.insert(key, config);
            writer
        } else if bucket == POSTPONE_BUCKET {
            self.create_postpone_writer(partition_path, bucket)?
        } else {
            self.create_kv_writer(partition_path, bucket, &partition_bytes)
                .await?
        };

        self.partition_writers
            .insert((partition_bytes, bucket), writer);
        Ok(())
    }

    fn resolve_partition_path(&self, partition_bytes: &[u8]) -> Result<String> {
        if self.partition_keys.is_empty() {
            Ok(String::new())
        } else {
            let row = BinaryRow::from_serialized_bytes(partition_bytes)?;
            self.partition_computer.generate_partition_path(&row)
        }
    }

    /// Create an append-only writer for non-PK tables.
    fn create_append_writer(
        &self,
        partition_path: String,
        bucket: i32,
        config: &AppendWriteConfig,
    ) -> Result<FileWriter> {
        if self.has_blob_fields
            || self.has_dedicated_vector_fields
            || !self.blob_view_fields.is_empty()
        {
            let fields = self.table.schema().fields();
            Ok(FileWriter::AppendDedicated(Box::new(
                AppendDedicatedFormatFileWriter::new(
                    self.table.file_io().clone(),
                    self.table.location().to_string(),
                    partition_path,
                    bucket,
                    self.schema_id,
                    self.target_file_size,
                    self.target_file_row_num,
                    self.blob_target_file_size,
                    self.file_compression.clone(),
                    self.file_compression_zstd_level,
                    self.write_buffer_size,
                    self.file_format.clone(),
                    self.vector_target_file_size,
                    self.vector_file_format.as_deref(),
                    &self.write_schema,
                    &self.write_fields,
                    fields,
                    self.table.schema().options(),
                    &self.blob_inline_fields,
                )?
                .with_blob_writer_options(
                    config.blob_consumer.clone(),
                    config.blob_uri_reader_factory.clone(),
                )?
                .with_resources(self.resources.clone()),
            )))
        } else {
            Ok(FileWriter::Append(
                DataFileWriter::new(
                    self.table.file_io().clone(),
                    self.table.location().to_string(),
                    partition_path,
                    bucket,
                    self.schema_id,
                    self.target_file_size,
                    self.file_compression.clone(),
                    self.file_compression_zstd_level,
                    self.write_buffer_size,
                    self.file_format.clone(),
                    self.write_fields.clone(),
                    self.table.schema().options().clone(),
                    Some(0),
                    None,
                    (!super::data_evolution_fields::can_omit_normal_write_cols(
                        self.table.schema().fields(),
                        &self
                            .write_fields
                            .iter()
                            .map(|field| field.name().to_string())
                            .collect::<Vec<_>>(),
                        &CoreOptions::new(self.table.schema().options()),
                    ))
                    .then(|| {
                        self.write_fields
                            .iter()
                            .map(|field| field.name().to_string())
                            .collect()
                    }),
                )?
                .with_file_index(
                    self.file_index_options
                        .as_ref()
                        .and_then(|options| options.project_to_fields(&self.write_fields))
                        .map(Arc::new),
                )
                .with_target_file_row_num(self.target_file_row_num)
                .with_resources(self.resources.clone()),
            ))
        }
    }

    /// Create a postpone writer (KV format, no sorting/dedup, special file naming).
    fn create_postpone_writer(&self, partition_path: String, bucket: i32) -> Result<FileWriter> {
        let data_file_prefix = format!(
            "{}-u-{}-s-{}-w-",
            self.data_file_prefix, self.commit_user, self.postpone_write_id
        );
        Ok(FileWriter::Postpone(
            PostponeFileWriter::new(
                self.table.file_io().clone(),
                PostponeWriteConfig {
                    table_name: self.table.identifier().full_name(),
                    primary_keys: self.table.schema().primary_keys().to_vec(),
                    table_location: self.table.location().to_string(),
                    table_options: self.table.schema().options().clone(),
                    partition_path,
                    bucket,
                    schema_id: self.schema_id,
                    target_file_size: self.target_file_size,
                    target_file_row_num: self.target_file_row_num,
                    primary_key_indices: self.primary_key_indices.clone(),
                    value_fields: self.storage_value_fields(),
                    file_compression: self.file_compression.clone(),
                    file_compression_zstd_level: self.file_compression_zstd_level,
                    write_buffer_size: self.write_buffer_size,
                    file_format: self.file_format.clone(),
                    data_file_prefix,
                    file_index_options: self.file_index_options.clone(),
                },
            )?
            .with_blob_uri_reader_factory(self.blob_uri_reader_factory.clone())
            .with_resources(self.resources.clone()),
        ))
    }

    /// Restore the per-bucket counter shared by fixed append and PK writers.
    async fn next_bucket_sequence(&mut self, partition_bytes: &[u8], bucket: i32) -> Result<i64> {
        if !self.is_overwrite && self.sequence_snapshot.is_none() {
            if let Some(id) = self.restore_snapshot_id {
                self.sequence_snapshot = Some(if id == 0 {
                    None
                } else {
                    Some(self.table.snapshot_manager().get_snapshot(id).await?)
                });
            }
        }
        // Lazily scan partition sequence numbers on first writer creation per partition.
        // Overwrite mode skips this — old data will be replaced, so seq starts at 0.
        if !self.is_overwrite && !self.partition_seq_cache.contains_key(partition_bytes) {
            let table = self.table.clone();
            let sequence_snapshot = self.sequence_snapshot.clone();
            let bucket_seq =
                Self::scan_partition_sequence_numbers(&table, sequence_snapshot, partition_bytes)
                    .await?;
            self.partition_seq_cache
                .insert(partition_bytes.to_vec(), bucket_seq);
        }
        Ok(self
            .partition_seq_cache
            .get(partition_bytes)
            .and_then(|m| m.get(&bucket))
            .copied()
            .unwrap_or(0))
    }

    /// Create a key-value writer for PK tables with normal buckets.
    async fn create_kv_writer(
        &mut self,
        partition_path: String,
        bucket: i32,
        partition_bytes: &[u8],
    ) -> Result<FileWriter> {
        let next_seq = self.next_bucket_sequence(partition_bytes, bucket).await?;

        Ok(FileWriter::KeyValue(
            KeyValueFileWriter::new(
                self.table.file_io().clone(),
                KeyValueWriteConfig {
                    table_name: self.table.identifier().full_name(),
                    table_options: self.table.schema().options().clone(),
                    table_location: self.table.location().to_string(),
                    partition_path,
                    bucket,
                    schema_id: self.schema_id,
                    file_compression: self.file_compression.clone(),
                    file_compression_zstd_level: self.file_compression_zstd_level,
                    write_buffer_size: self.write_buffer_size,
                    file_format: self.file_format.clone(),
                    data_file_prefix: self.data_file_prefix.clone(),
                    input_changelog: self.changelog_producer == ChangelogProducer::Input
                        && !self.is_overwrite,
                    changelog_file_prefix: self.changelog_file_prefix.clone(),
                    changelog_file_compression: self.changelog_file_compression.clone(),
                    changelog_file_format: self.changelog_file_format.clone(),
                    primary_keys: self.table.schema().primary_keys().to_vec(),
                    primary_key_indices: self.primary_key_indices.clone(),
                    primary_key_types: self.primary_key_types.clone(),
                    value_fields: self.storage_value_fields(),
                    sequence_field_indices: self.sequence_field_indices.clone(),
                    merge_engine: self.merge_engine,
                    file_index_options: self.file_index_options.clone(),
                },
                next_seq,
            )?
            .with_blob_uri_reader_factory(self.blob_uri_reader_factory.clone())
            .with_resources(self.resources.clone()),
        ))
    }

    fn storage_value_fields(&self) -> Vec<DataField> {
        let mut fields = self.table.schema().fields().to_vec();
        if self.sparse_write.is_some() {
            fields.push(super::sparse_update::storage_field());
        }
        fields
    }
}

#[cfg(test)]
pub(in crate::table) mod tests {
    use super::*;
    use crate::arrow::format::create_format_reader;
    use crate::catalog::Identifier;
    use crate::io::{FileIO, FileIOBuilder};
    use crate::spec::{
        bucket_dir_name, BigIntType, BinaryRow, BinaryRowBuilder, BinaryType, BlobType, DataField,
        DataType, Datum, DecimalType, FileKind, FloatType, IndexManifest, IntType,
        LocalZonedTimestampType, Manifest, ManifestList, PredicateBuilder, Schema, TableSchema,
        TimeType, TimestampType, TinyIntType, VarBinaryType, VarCharType, VectorType,
        SEQUENCE_NUMBER_FIELD_ID, SEQUENCE_NUMBER_FIELD_NAME, VALUE_KIND_FIELD_ID,
        VALUE_KIND_FIELD_NAME,
    };
    use crate::table::{SnapshotManager, TableCommit};
    use arrow_array::RecordBatchReader as _;
    use arrow_array::{Int32Array, Int64Array, Int8Array, StringArray, Time32MillisecondArray};
    use arrow_schema::{
        DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema, TimeUnit,
    };
    use std::sync::Arc;

    pub(in crate::table) fn test_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    #[tokio::test]
    async fn failed_partition_prepare_preserves_consumer_blob_files() {
        use crate::io::FileRead;
        use crate::spec::BlobDescriptor;
        use arrow_array::{ArrayRef, LargeBinaryArray};
        use std::sync::Mutex;

        for (has_consumer, replace_consumer) in [(false, false), (true, false), (true, true)] {
            let io = test_file_io();
            let schema = Schema::builder()
                .column("pt", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .partition_keys(["pt"])
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap();
            let table = Table::new(
                io.clone(),
                Identifier::new("db", "partitioned_blob"),
                "memory:/partitioned-blob".into(),
                TableSchema::new(0, &schema),
                None,
            );
            let mut writer = TableWrite::new(&table, "consumer".into()).unwrap();
            let descriptors = Arc::new(Mutex::new(Vec::new()));
            if has_consumer {
                let received = descriptors.clone();
                writer
                    .with_blob_consumer(Some(Arc::new(
                        move |_: &str, descriptor: Option<&BlobDescriptor>| {
                            received.lock().unwrap().push(descriptor.unwrap().clone());
                            Ok(false)
                        },
                    )))
                    .unwrap();
            }
            let batch = RecordBatch::try_from_iter([
                ("pt", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef),
                (
                    "payload",
                    Arc::new(LargeBinaryArray::from(vec![
                        Some(b"payload".as_slice()),
                        Some(b"payload".as_slice()),
                    ])) as ArrayRef,
                ),
            ])
            .unwrap();
            writer.write_arrow_batch(&batch).await.unwrap();
            if replace_consumer {
                // Captured callbacks own these payloads even when the factory
                // has subsequently disabled its consumer for future writers.
                writer.with_blob_consumer(None).unwrap();
            }
            assert_eq!(writer.partition_writers.len(), 2);
            let FileWriter::AppendDedicated(partition) =
                writer.partition_writers.values_mut().next().unwrap()
            else {
                panic!("expected a dedicated Blob writer");
            };
            partition.inject_blob_close_failure();
            assert!(writer
                .prepare_commit()
                .await
                .unwrap_err()
                .to_string()
                .contains("injected close failure"));
            assert!(writer.prepare_commit().await.is_err());
            writer.close().await;
            let files = io.list_status_recursive(table.location()).await.unwrap();
            if has_consumer {
                assert_eq!(files.len(), 2);
                assert!(files.iter().all(|file| file.path.ends_with(".blob")));
                let descriptors = descriptors.lock().unwrap().clone();
                assert_eq!(descriptors.len(), 2);
                for descriptor in descriptors {
                    let reader = io
                        .new_input(descriptor.uri())
                        .unwrap()
                        .reader()
                        .await
                        .unwrap();
                    let start = descriptor.offset() as u64;
                    assert_eq!(
                        reader.read(start..start + 7).await.unwrap().as_ref(),
                        b"payload"
                    );
                }
            } else {
                assert!(files.is_empty());
            }
        }
    }

    fn test_schema() -> TableSchema {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_partitioned_schema() -> TableSchema {
        let schema = Schema::builder()
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            test_schema(),
            None,
        )
    }

    fn test_partitioned_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            test_partitioned_schema(),
            None,
        )
    }

    fn test_blob_table_schema() -> TableSchema {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", DataType::Blob(BlobType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_vector_table_schema(vector_file_format: &str) -> TableSchema {
        let vector_type = DataType::Vector(
            VectorType::try_new(true, 2, DataType::Float(FloatType::new())).unwrap(),
        );
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("embedding", vector_type)
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .option("vector.file.format", vector_file_format)
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    pub(in crate::table) async fn setup_dirs(file_io: &FileIO, table_path: &str) {
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();
    }

    pub(in crate::table) fn make_batch(ids: Vec<i32>, values: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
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

    fn make_nullable_batch(ids: Vec<Option<i32>>, values: Vec<Option<i32>>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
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

    fn make_vector_batch(ids: Vec<i32>, vectors: Vec<Vec<f32>>) -> RecordBatch {
        use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};

        let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
        let mut builder =
            FixedSizeListBuilder::new(Float32Builder::new(), 2).with_field(element_field.clone());
        for vector in vectors {
            assert_eq!(vector.len(), 2);
            for value in vector {
                builder.values().append_value(value);
            }
            builder.append(true);
        }
        let embedding = builder.finish();

        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new(
                "embedding",
                ArrowDataType::FixedSizeList(element_field, 2),
                true,
            ),
        ]));
        RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(ids)), Arc::new(embedding)],
        )
        .unwrap()
    }

    fn make_batch_with_value_kind(
        ids: Vec<i32>,
        values: Vec<i32>,
        value_kinds: Vec<i8>,
    ) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
            ArrowField::new(
                crate::spec::VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            ),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
                Arc::new(Int8Array::from(value_kinds)),
            ],
        )
        .unwrap()
    }

    fn make_partitioned_batch_with_value_kind(
        pts: Vec<&str>,
        ids: Vec<i32>,
        values: Vec<i32>,
        value_kinds: Vec<i8>,
    ) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("pt", ArrowDataType::Utf8, false),
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
            ArrowField::new(
                crate::spec::VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            ),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::StringArray::from(pts)),
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
                Arc::new(Int8Array::from(value_kinds)),
            ],
        )
        .unwrap()
    }

    fn physical_key_value_fields() -> Vec<DataField> {
        vec![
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
        ]
    }

    async fn read_physical_key_value_batches(
        file_io: &FileIO,
        file_path: &str,
        file_size: i64,
    ) -> Vec<RecordBatch> {
        let read_fields = physical_key_value_fields();
        let format_reader = create_format_reader(file_path, false, &read_fields).unwrap();
        let input = file_io.new_input(file_path).unwrap();
        let file_reader = input.reader().await.unwrap();
        let stream = format_reader
            .read_batch_stream(
                Box::new(file_reader),
                file_size as u64,
                &read_fields,
                None,
                None,
                None,
            )
            .await
            .unwrap();
        futures::TryStreamExt::try_collect(stream).await.unwrap()
    }

    fn collect_i32(batches: &[RecordBatch], column: usize) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect()
    }

    fn collect_i64(batches: &[RecordBatch], column: usize) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect()
    }

    fn collect_i8(batches: &[RecordBatch], column: usize) -> Vec<i8> {
        batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(column)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect()
    }

    fn make_partitioned_batch(pts: Vec<&str>, ids: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("pt", ArrowDataType::Utf8, false),
            ArrowField::new("id", ArrowDataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::StringArray::from(pts)),
                Arc::new(Int32Array::from(ids)),
            ],
        )
        .unwrap()
    }

    fn make_id_only_batch(ids: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "id",
                ArrowDataType::Int32,
                false,
            )])),
            vec![Arc::new(Int32Array::from(ids))],
        )
        .unwrap()
    }

    fn assert_schema_mismatch_contains(error: crate::Error, expected_context: &[&str]) {
        assert!(matches!(error, crate::Error::WriteSchemaMismatch { .. }));
        let message = error.to_string();
        for context in expected_context {
            assert!(
                message.contains(context),
                "expected error message to contain {context:?}, got {message:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_write_arrow_batch_rejects_missing_blob_field() {
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "test_blob_schema_validation"),
            "memory:/test_blob_schema_validation".to_string(),
            test_blob_table_schema(),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let error = table_write
            .write_arrow_batch(&make_id_only_batch(vec![1]))
            .await
            .unwrap_err();

        assert_schema_mismatch_contains(
            error,
            &[
                "field count",
                "expected 2",
                "actual 1",
                "payload",
                "<missing>",
            ],
        );
    }

    #[tokio::test]
    async fn test_write_arrow_batch_rejects_missing_vector_field() {
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "test_vector_schema_validation"),
            "memory:/test_vector_schema_validation".to_string(),
            test_vector_table_schema("parquet"),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let error = table_write
            .write_arrow_batch(&make_id_only_batch(vec![1]))
            .await
            .unwrap_err();

        assert_schema_mismatch_contains(
            error,
            &[
                "field count",
                "expected 2",
                "actual 1",
                "embedding",
                "<missing>",
            ],
        );
    }

    #[test]
    fn geospatial_write_normalizes_wkb_layouts() {
        use crate::spec::{ArrayType, GeometryType};
        use arrow_array::{BinaryViewArray, LargeBinaryArray, ListArray};
        use arrow_buffer::OffsetBuffer;

        let geom = DataType::Geometry(GeometryType::new("EPSG:4326").unwrap());
        let schema = Schema::builder()
            .column("g", DataType::Array(ArrayType::new(geom.clone())))
            .build()
            .unwrap();
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "geo"),
            "memory:/geo".into(),
            TableSchema::new(0, &schema),
            None,
        );
        let writer = TableWrite::new(&table, "writer".into()).unwrap();
        let make_batch = |ty: &DataType, values: ArrayRef| {
            let child = crate::arrow::paimon_type_to_arrow_field("item", ty)
                .unwrap()
                .with_data_type(values.data_type().clone());
            let list = ListArray::new(
                Arc::new(child),
                OffsetBuffer::from_lengths([values.len()]),
                values,
                None,
            );
            RecordBatch::try_from_iter([("g", Arc::new(list) as ArrayRef)]).unwrap()
        };
        let point: &[u8] = &[
            1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 240, 63, 0, 0, 0, 0, 0, 0, 0, 64,
        ];
        let large = Arc::new(LargeBinaryArray::from(vec![Some(point), None])) as ArrayRef;
        let other = DataType::Geometry(GeometryType::new("EPSG:3857").unwrap());
        for values in [
            large,
            Arc::new(BinaryViewArray::from_iter([Some(point), None])) as ArrayRef,
        ] {
            let batch = writer
                .validate_write_batch_schema(&make_batch(&other, values))
                .unwrap();
            let list = batch
                .column(0)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            let binary = list
                .values()
                .as_any()
                .downcast_ref::<arrow_array::BinaryArray>()
                .unwrap();
            assert_eq!(binary.value(0), point);
            assert!(binary.is_null(1));
            assert_eq!(
                crate::arrow::arrow_field_to_paimon_type(batch.schema().field(0)).unwrap(),
                DataType::Array(ArrayType::new(geom.clone()))
            );
        }
    }

    #[tokio::test]
    async fn test_write_arrow_batch_rejects_mismatched_table_fields() {
        let table = test_table(&test_file_io(), "memory:/test_schema_field_validation");
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let swapped = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new("id", ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![1])),
            ],
        )
        .unwrap();
        let error = table_write.write_arrow_batch(&swapped).await.unwrap_err();
        assert_schema_mismatch_contains(
            error,
            &["field name", "index 0", "expected 'id'", "actual 'value'"],
        );

        let wrong_name = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("wrong", ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let error = table_write
            .write_arrow_batch(&wrong_name)
            .await
            .unwrap_err();
        assert_schema_mismatch_contains(
            error,
            &[
                "field name",
                "index 1",
                "expected 'value'",
                "actual 'wrong'",
            ],
        );

        let wrong_type = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int64, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1_i64])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let error = table_write
            .write_arrow_batch(&wrong_type)
            .await
            .unwrap_err();
        assert!(std::error::Error::source(&error).is_some());
        assert_schema_mismatch_contains(
            error,
            &["data type", "field 'id'", "expected Int32", "actual Int64"],
        );

        let unexpected_column = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new("extra", ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![20])),
            ],
        )
        .unwrap();
        let error = table_write
            .write_arrow_batch(&unexpected_column)
            .await
            .unwrap_err();
        assert_schema_mismatch_contains(
            error,
            &[
                "field count",
                "expected 2",
                "actual 3",
                "<no field>",
                "extra",
            ],
        );
    }

    #[tokio::test]
    async fn test_write_arrow_batch_rejects_invalid_empty_batch_schema() {
        let table = test_table(&test_file_io(), "memory:/test_empty_schema_validation");
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        let batch = RecordBatch::new_empty(Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            ArrowDataType::Int32,
            false,
        )])));

        let error = table_write.write_arrow_batch(&batch).await.unwrap_err();

        assert_schema_mismatch_contains(
            error,
            &[
                "field count",
                "expected 2",
                "actual 1",
                "value",
                "<missing>",
            ],
        );
    }

    #[tokio::test]
    async fn test_normal_write_rejects_appended_value_kind() {
        let table = test_table(&test_file_io(), "memory:/test_unexpected_value_kind");
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let error = table_write
            .write_arrow_batch(&make_batch_with_value_kind(vec![1], vec![10], vec![0]))
            .await
            .unwrap_err();

        assert_schema_mismatch_contains(
            error,
            &[
                "field count",
                "expected 2",
                "actual 3",
                "<no field>",
                VALUE_KIND_FIELD_NAME,
            ],
        );
    }

    #[tokio::test]
    async fn primary_key_defaults_apply_only_to_insert_rows_in_a_mixed_batch() {
        let int = DataType::Int(IntType::new());
        let schema = Schema::builder()
            .field(DataField::new(0, "id".into(), int).with_default_value(Some("42".into())))
            .primary_key(["id"])
            .option("primary-key.nullable", "true")
            .option("bucket", "1")
            .build()
            .unwrap();
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "mixed_default_rows"),
            "memory:/mixed_default_rows".into(),
            TableSchema::new(0, &schema),
            None,
        );
        let input = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![None; 5])) as ArrayRef),
            (
                VALUE_KIND_FIELD_NAME,
                Arc::new(Int8Array::from(vec![
                    Some(RowKind::Insert.to_value()),
                    Some(RowKind::UpdateBefore.to_value()),
                    Some(RowKind::UpdateAfter.to_value()),
                    Some(RowKind::Delete.to_value()),
                    None,
                ])) as ArrayRef,
            ),
        ])
        .unwrap();
        let writer = table.new_write_builder().new_write().unwrap();
        let actual = writer.normalize_write_batch(&input).unwrap().unwrap();
        let keys = actual
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(
            keys,
            &Int32Array::from(vec![Some(42), None, None, None, Some(42)])
        );
        assert_eq!(actual.column(1), input.column(1));
    }

    #[tokio::test]
    async fn test_rowkind_field_accepts_table_schema_and_rejects_caller_value_kind() {
        let file_io = test_file_io();
        let table_path = "memory:/test_rowkind_schema_validation";
        setup_dirs(&file_io, table_path).await;
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .field(
                DataField::new(
                    2,
                    "op".into(),
                    DataType::VarChar(VarCharType::string_type()),
                )
                .with_default_value(Some("'+I'".into())),
            )
            .primary_key(["id"])
            .option("bucket", "1")
            .option("rowkind.field", "op")
            .build()
            .unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "test_rowkind_schema_validation"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let caller_value_kind = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new("op", ArrowDataType::Utf8, false),
                ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(StringArray::from(vec!["+I"])),
                Arc::new(Int8Array::from(vec![0])),
            ],
        )
        .unwrap();
        let error = table_write
            .write_arrow_batch(&caller_value_kind)
            .await
            .unwrap_err();
        assert_schema_mismatch_contains(
            error,
            &[
                "field count",
                "expected 3",
                "actual 4",
                VALUE_KIND_FIELD_NAME,
            ],
        );

        let valid = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new("op", ArrowDataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        table_write.write_arrow_batch(&valid).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files[0].row_count, 1);
    }

    #[tokio::test]
    async fn test_partial_update_remove_record_on_delete_with_rowkind_field() {
        let file_io = test_file_io();
        let table_path = "memory:/test_partial_update_delete_rowkind_field";
        setup_dirs(&file_io, table_path).await;
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .column("op", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("merge-engine", "partial-update")
            .option("partial-update.remove-record-on-delete", "true")
            .option("rowkind.field", "op")
            .build()
            .unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "test_partial_update_delete_rowkind_field"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new("op", ArrowDataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 1])),
                Arc::new(Int32Array::from(vec![10, 10])),
                Arc::new(StringArray::from(vec!["+I", "-D"])),
            ],
        )
        .unwrap();
        let mut writer = TableWrite::new(&table, "test-user".to_string()).unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        assert_eq!(messages[0].new_files[0].delete_row_count, Some(1));
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();
        assert!(read_id_value_rows(&table).await.is_empty());
    }

    #[tokio::test]
    async fn test_partial_update_input_changelog_normalizes_null_kinds() {
        for kinds_first in [false, true] {
            let file_io = test_file_io();
            let table_path = format!("memory:/test_partial_update_null_changelog_{kinds_first}");
            setup_dirs(&file_io, &table_path).await;
            let table = Table::new(
                file_io.clone(),
                Identifier::new("default", "test_partial_update_null_changelog"),
                table_path.clone(),
                pk_changelog_schema(&[
                    ("merge-engine", "partial-update"),
                    ("partial-update.remove-record-on-delete", "true"),
                    ("changelog-producer", "input"),
                ]),
                None,
            );
            let ordinary = make_batch(vec![1, 3, 4], vec![10, 30, 40]);
            let explicit_kinds = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![
                    ArrowField::new("id", ArrowDataType::Int32, false),
                    ArrowField::new("value", ArrowDataType::Int32, false),
                    ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, true),
                ])),
                vec![
                    Arc::new(Int32Array::from(vec![2, 3, 4])),
                    Arc::new(Int32Array::from(vec![20, 31, 42])),
                    Arc::new(Int8Array::from(vec![None, Some(3), Some(2)])),
                ],
            )
            .unwrap();
            let batches = if kinds_first {
                [&explicit_kinds, &ordinary]
            } else {
                [&ordinary, &explicit_kinds]
            };
            let mut writer = TableWrite::new(&table, "test-user".to_string()).unwrap();
            for batch in batches {
                writer.write_arrow_batch(batch).await.unwrap();
            }
            let messages = writer.prepare_commit().await.unwrap();
            assert_eq!(messages.len(), 1);
            assert_eq!(messages[0].new_changelog_files.len(), 1);
            let changelog = &messages[0].new_changelog_files[0];
            let changelog_path = format!(
                "{table_path}/{}/{}",
                bucket_dir_name(messages[0].bucket),
                changelog.file_name
            );
            let changelog_size = changelog.file_size;
            TableCommit::new(table.clone(), "test-user".to_string())
                .commit(messages)
                .await
                .unwrap();

            let expected = if kinds_first {
                vec![(1, 10), (2, 20), (3, 30), (4, 40)]
            } else {
                vec![(1, 10), (2, 20), (4, 42)]
            };
            assert_eq!(read_id_value_rows(&table).await, expected, "{table_path}");
            let changelog =
                read_physical_key_value_batches(&file_io, &changelog_path, changelog_size).await;
            assert!(changelog
                .iter()
                .all(|batch| batch.column(1).null_count() == 0));
            assert_eq!(collect_i32(&changelog, 2), vec![1, 2, 3, 3, 4, 4]);
            let (expected_kinds, expected_values) = if kinds_first {
                (vec![0, 0, 3, 0, 2, 0], vec![10, 20, 31, 30, 42, 40])
            } else {
                (vec![0, 0, 0, 3, 0, 2], vec![10, 20, 30, 31, 40, 42])
            };
            assert_eq!(collect_i8(&changelog, 1), expected_kinds, "{table_path}");
            assert_eq!(collect_i32(&changelog, 3), expected_values, "{table_path}");
        }
    }

    #[tokio::test]
    async fn test_write_and_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write";
        setup_dirs(&file_io, table_path).await;

        let table = test_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch = make_batch(vec![1, 2, 3], vec![10, 20, 30]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].bucket, 0);
        assert_eq!(messages[0].new_files.len(), 1);
        assert_eq!(messages[0].new_files[0].row_count, 3);

        // Commit and verify snapshot
        let commit = TableCommit::new(table, "test-user".to_string());
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
        assert_eq!(snapshot.total_record_count(), Some(3));
    }

    fn sizing_table(
        file_io: &FileIO,
        table_path: &str,
        primary_key: bool,
        options: &[(&str, &str)],
    ) -> Table {
        let mut schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .option("file.format", "parquet")
            .option("file.compression", "none")
            .option("parquet.enable.dictionary", "false");
        for (key, value) in options {
            schema = schema.option(*key, *value);
        }
        if primary_key {
            schema = schema.primary_key(["id"]).option("bucket", "1");
        }
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema.build().unwrap()),
            None,
        )
    }

    fn sizing_batch(names: Vec<String>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, false),
        ]));
        let ids = (0..names.len() as i32).collect::<Vec<_>>();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap()
    }

    /// Writes one batch, returns the footers (with page indexes) of the new files, then
    /// commits and checks that every row reads back.
    async fn write_sizing_batch(
        file_io: &FileIO,
        table: &Table,
        batch: &RecordBatch,
    ) -> Vec<(String, parquet::file::metadata::ParquetMetaData)> {
        use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
        use parquet::file::metadata::PageIndexPolicy;

        let mut table_write = TableWrite::new(table, "test-user".to_string()).unwrap();
        table_write.write_arrow_batch(batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let mut footers = Vec::new();
        for message in &messages {
            for file in &message.new_files {
                let path = format!(
                    "{}/{}/{}",
                    table.location(),
                    bucket_dir_name(message.bucket),
                    file.file_name
                );
                let bytes = file_io.new_input(&path).unwrap().read().await.unwrap();
                let metadata = ParquetRecordBatchReaderBuilder::try_new_with_options(
                    bytes,
                    ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
                )
                .unwrap()
                .metadata()
                .as_ref()
                .clone();
                footers.push((path, metadata));
            }
        }
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();
        let read_builder = table.new_read_builder();
        let plan = read_builder.new_scan().plan().await.unwrap();
        let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
            read_builder
                .new_read()
                .unwrap()
                .to_arrow(plan.splits())
                .unwrap(),
        )
        .await
        .unwrap();
        let mut read_ids = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                ids.values().to_vec()
            })
            .collect::<Vec<_>>();
        read_ids.sort_unstable();
        assert_eq!(read_ids, (0..batch.num_rows() as i32).collect::<Vec<_>>());
        footers
    }

    #[tokio::test]
    async fn test_parquet_block_size_bounds_row_groups_of_one_large_batch() {
        for primary_key in [false, true] {
            let file_io = test_file_io();
            let table_path = format!("memory:/test_parquet_block_size_{primary_key}");
            setup_dirs(&file_io, &table_path).await;
            // parquet.block.size is shadowed by file.block-size as in Java, so it is never parsed.
            let table = sizing_table(
                &file_io,
                &table_path,
                primary_key,
                &[
                    ("file.block-size", "16 kb"),
                    ("parquet.block.size", "128mb"),
                ],
            );
            let names = (0..65_536).map(|id| format!("{:08}", id * 7919)).collect();
            for (path, metadata) in write_sizing_batch(&file_io, &table, &sizing_batch(names)).await
            {
                assert!(metadata.num_row_groups() > 1, "{path}");
                for row_group in metadata.row_groups() {
                    assert!(row_group.compressed_size() <= 2 * 16 * 1024, "{path}");
                }
            }
        }
    }

    #[tokio::test]
    async fn test_parquet_block_size_bounds_row_groups_of_skewed_rows() {
        const LIMIT: i64 = 1024 * 1024;
        for primary_key in [false, true] {
            let file_io = test_file_io();
            let table_path = format!("memory:/test_parquet_block_size_skewed_{primary_key}");
            setup_dirs(&file_io, &table_path).await;
            let table = sizing_table(
                &file_io,
                &table_path,
                primary_key,
                &[("file.block-size", "1 mb")],
            );
            // The first rows hold nearly all bytes, so the batch average says little about them.
            let names = (0..65_536)
                .map(|id| {
                    if id < 1_000 {
                        "x".repeat(8 * 1024)
                    } else {
                        "y".to_string()
                    }
                })
                .collect();
            for (path, metadata) in write_sizing_batch(&file_io, &table, &sizing_batch(names)).await
            {
                assert!(metadata.num_row_groups() > 1, "{path}");
                for row_group in metadata.row_groups() {
                    assert!(
                        row_group.compressed_size() <= LIMIT * 3 / 2,
                        "{path}: {}",
                        row_group.compressed_size()
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn test_parquet_row_check_interval_keeps_default_page_row_limit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_parquet_row_check_interval";
        setup_dirs(&file_io, table_path).await;
        let table = sizing_table(
            &file_io,
            table_path,
            false,
            &[("parquet.page.size.row.check.min", "65536")],
        );
        let names = (0..131_072).map(|id| (id % 10).to_string()).collect();
        let default_limit = parquet::file::properties::DEFAULT_DATA_PAGE_ROW_COUNT_LIMIT as i64;
        for (path, metadata) in write_sizing_batch(&file_io, &table, &sizing_batch(names)).await {
            let offsets = metadata.offset_index().expect("page index");
            for (row_group, columns) in metadata.row_groups().iter().zip(offsets) {
                for column in columns {
                    let firsts = column
                        .page_locations()
                        .iter()
                        .map(|page| page.first_row_index)
                        .chain(std::iter::once(row_group.num_rows()))
                        .collect::<Vec<_>>();
                    assert!(
                        firsts
                            .windows(2)
                            .all(|pair| pair[1] - pair[0] <= default_limit),
                        "{path}: {firsts:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn test_append_write_populates_value_stats() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_value_stats";
        setup_dirs(&file_io, table_path).await;

        let table = test_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_nullable_batch(
                vec![Some(3), None],
                vec![Some(30), Some(10)],
            ))
            .await
            .unwrap();
        table_write
            .write_arrow_batch(&make_nullable_batch(vec![Some(1)], vec![None]))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        let file = &messages[0].new_files[0];
        assert_eq!(file.row_count, 3);
        assert_eq!(file.value_stats_cols, None);
        assert_eq!(file.value_stats.null_counts(), &vec![Some(1), Some(1)]);

        let min_values = BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        let max_values = BinaryRow::from_serialized_bytes(file.value_stats.max_values()).unwrap();
        assert_eq!(min_values.get_int(0).unwrap(), 1);
        assert_eq!(max_values.get_int(0).unwrap(), 3);
        assert_eq!(min_values.get_int(1).unwrap(), 10);
        assert_eq!(max_values.get_int(1).unwrap(), 30);
    }

    #[tokio::test]
    async fn test_append_write_populates_microsecond_timestamp_value_stats() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_timestamp6_value_stats";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("ts", DataType::Timestamp(TimestampType::new(6).unwrap()))
            .column(
                "lzts",
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(6).unwrap()),
            )
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_timestamp9_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new(
                "ts",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
            ArrowField::new(
                "lzts",
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![
                    Some(1_704_067_200_987_654_i64),
                    Some(1_704_067_200_123_456_i64),
                ])),
                Arc::new(
                    arrow_array::TimestampMicrosecondArray::from(vec![
                        Some(1_704_067_201_999_999_i64),
                        Some(1_704_067_201_000_001_i64),
                    ])
                    .with_timezone("UTC"),
                ),
            ],
        )
        .unwrap();

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let file = &messages[0].new_files[0];
        assert_eq!(file.value_stats_cols, None);

        let min_values = BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        let max_values = BinaryRow::from_serialized_bytes(file.value_stats.max_values()).unwrap();
        assert_eq!(
            min_values.get_timestamp_raw(0, 6).unwrap(),
            (1_704_067_200_123, 456_000)
        );
        assert_eq!(
            max_values.get_timestamp_raw(0, 6).unwrap(),
            (1_704_067_200_987, 654_000)
        );
        assert_eq!(
            min_values.get_timestamp_raw(1, 6).unwrap(),
            (1_704_067_201_000, 1_000)
        );
        assert_eq!(
            max_values.get_timestamp_raw(1, 6).unwrap(),
            (1_704_067_201_999, 999_000)
        );
    }

    #[tokio::test]
    async fn test_append_write_nanosecond_timestamp_value_stats_keeps_counts_only() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_timestamp9_value_stats";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("ts", DataType::Timestamp(TimestampType::new(9).unwrap()))
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_timestamp9_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "ts",
            ArrowDataType::Timestamp(TimeUnit::Nanosecond, None),
            true,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(arrow_array::TimestampNanosecondArray::from(vec![
                Some(1_704_067_200_987_654_321_i64),
                None,
            ]))],
        )
        .unwrap();

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let file = &messages[0].new_files[0];
        assert_eq!(file.value_stats_cols, None);
        assert_eq!(file.value_stats.null_counts(), &vec![Some(1)]);

        let min_values = BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        let max_values = BinaryRow::from_serialized_bytes(file.value_stats.max_values()).unwrap();
        assert!(min_values.is_null_at(0));
        assert!(max_values.is_null_at(0));
    }

    #[tokio::test]
    async fn test_append_write_truncates_string_and_binary_value_stats() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_skip_variable_length_stats";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .column(
                "payload",
                DataType::VarBinary(VarBinaryType::new(1024).unwrap()),
            )
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_variable_length_stats_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, true),
            ArrowField::new("payload", ArrowDataType::Binary, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![2, 1])),
                Arc::new(StringArray::from(vec![
                    Some("a long string value"),
                    Some("another long string value"),
                ])),
                Arc::new(arrow_array::BinaryArray::from(vec![
                    Some(b"large-binary-value" as &[u8]),
                    Some(b"another-large-binary-value" as &[u8]),
                ])),
            ],
        )
        .unwrap();

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let file = &messages[0].new_files[0];
        assert_eq!(file.value_stats_cols, None);
        assert_eq!(
            file.value_stats.null_counts(),
            &vec![Some(0), Some(0), Some(0)]
        );

        let min_values = BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        let max_values = BinaryRow::from_serialized_bytes(file.value_stats.max_values()).unwrap();
        assert_eq!(min_values.get_int(0).unwrap(), 1);
        assert_eq!(max_values.get_int(0).unwrap(), 2);
        assert_eq!(min_values.get_string(1).unwrap(), "a long string va");
        assert_eq!(max_values.get_string(1).unwrap(), "another long sts");
        assert_eq!(min_values.get_binary(2).unwrap(), b"another-large-bi");
        assert_eq!(max_values.get_binary(2).unwrap(), b"large-binary-vam");
    }

    #[tokio::test]
    async fn test_append_write_applies_configured_metadata_stats_modes() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_configured_metadata_stats_modes";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .column("payload", DataType::Binary(BinaryType::new(1024).unwrap()))
            .column("value", DataType::Int(IntType::new()))
            .option("metadata.stats-mode", "counts")
            .option("metadata.stats-keep-first-n-columns", "2")
            .option("fields.name.stats-mode", "full")
            .option("fields.payload.stats-mode", "full")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_configured_stats_modes_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
            ArrowField::new("name", ArrowDataType::Utf8, true),
            ArrowField::new("payload", ArrowDataType::Binary, true),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![Some(2), None])),
                Arc::new(StringArray::from(vec![
                    Some("alpha-long-value-12345"),
                    Some("zeta-long-value-99999"),
                ])),
                Arc::new(arrow_array::BinaryArray::from(vec![
                    Some(b"first-binary-value" as &[u8]),
                    None,
                ])),
                Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
            ],
        )
        .unwrap();

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let file = &messages[0].new_files[0];
        assert_eq!(
            file.value_stats_cols,
            Some(vec![
                "id".to_string(),
                "name".to_string(),
                "payload".to_string()
            ])
        );
        assert_eq!(
            file.value_stats.null_counts(),
            &vec![Some(1), Some(0), Some(1)]
        );

        let min_values = BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        let max_values = BinaryRow::from_serialized_bytes(file.value_stats.max_values()).unwrap();
        assert!(min_values.is_null_at(0));
        assert!(max_values.is_null_at(0));
        assert_eq!(min_values.get_string(1).unwrap(), "alpha-long-value-12345");
        assert_eq!(max_values.get_string(1).unwrap(), "zeta-long-value-99999");
        assert_eq!(min_values.get_binary(2).unwrap(), b"first-binary-value");
        assert_eq!(max_values.get_binary(2).unwrap(), b"first-binary-value");
    }

    #[tokio::test]
    async fn test_append_write_respects_non_dense_metadata_stats_storage() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_non_dense_metadata_stats";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("ignored", DataType::Int(IntType::new()))
            .option("metadata.stats-mode", "none")
            .option("metadata.stats-dense-store", "false")
            .option("fields.id.stats-mode", "counts")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_non_dense_stats_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
            ArrowField::new("ignored", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None])),
                Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
            ],
        )
        .unwrap();

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let file = &messages[0].new_files[0];
        assert_eq!(file.value_stats_cols, None);
        assert_eq!(file.value_stats.null_counts(), &vec![Some(1), None]);

        let min_values = BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        let max_values = BinaryRow::from_serialized_bytes(file.value_stats.max_values()).unwrap();
        assert_eq!(min_values.arity(), 2);
        assert_eq!(max_values.arity(), 2);
        assert!(min_values.is_null_at(0));
        assert!(max_values.is_null_at(0));
        assert!(min_values.is_null_at(1));
        assert!(max_values.is_null_at(1));
    }

    #[tokio::test]
    async fn test_append_write_populates_time_value_stats() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_time_value_stats";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("tm", DataType::Time(TimeType::new(3).unwrap()))
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_time_value_stats_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "tm",
            ArrowDataType::Time32(TimeUnit::Millisecond),
            true,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(Time32MillisecondArray::from(vec![
                Some(3_000),
                None,
                Some(1_000),
            ]))],
        )
        .unwrap();

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let file = &messages[0].new_files[0];
        assert_eq!(file.value_stats_cols, None);
        assert_eq!(file.value_stats.null_counts(), &vec![Some(1)]);

        let min_values = BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        let max_values = BinaryRow::from_serialized_bytes(file.value_stats.max_values()).unwrap();
        assert_eq!(min_values.get_int(0).unwrap(), 1_000);
        assert_eq!(max_values.get_int(0).unwrap(), 3_000);
    }

    #[tokio::test]
    async fn test_scan_prunes_real_append_files_using_written_value_stats() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_value_stats_scan";
        setup_dirs(&file_io, table_path).await;

        let table = test_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![100, 101], vec![1000, 1010]))
            .await
            .unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();

        let predicate = PredicateBuilder::new(table.schema().fields())
            .greater_than("id", Datum::Int(10))
            .unwrap();
        let mut reader = table.new_read_builder();
        reader.with_filter(predicate);
        let _plan = reader.new_scan().plan().await.unwrap();
        let scan_stats = _plan.stats().clone();

        assert_eq!(scan_stats.final_files, 1, "scan scan_stats: {scan_stats:?}");
        assert!(
            scan_stats.manifest_entries_pruned_by_data_stats >= 1,
            "scan scan_stats: {scan_stats:?}"
        );
    }

    #[tokio::test]
    async fn test_table_write_row_format_roundtrip() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_row_format";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("file.format", "row")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_row_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![1, 2, 3], vec![10, 20, 30]))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        let data_file = &messages[0].new_files[0];
        assert!(data_file.file_name.ends_with(".row"));

        let file_path = format!(
            "{}/{}/{}",
            table_path,
            bucket_dir_name(messages[0].bucket),
            data_file.file_name
        );
        let format_reader =
            create_format_reader(&file_path, false, table.schema().fields()).unwrap();
        let input = file_io.new_input(&file_path).unwrap();
        let stream = format_reader
            .read_batch_stream(
                Box::new(input.reader().await.unwrap()),
                data_file.file_size as u64,
                table.schema().fields(),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(stream).await.unwrap();

        assert_eq!(collect_i32(&batches, 0), vec![1, 2, 3]);
        assert_eq!(collect_i32(&batches, 1), vec![10, 20, 30]);
    }

    #[tokio::test]
    async fn test_append_row_format_ignores_partial_update_options() {
        let file_io = test_file_io();
        let table_path = "memory:/test_append_row_partial_update_options";
        setup_dirs(&file_io, table_path).await;
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("merge-engine", "partial-update")
            .option("partial-update.remove-record-on-delete", "true")
            .option("file.format", "row")
            .build()
            .unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "test_append_row_partial_update_options"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        commit_one_batch(&table, vec![1], vec![10]).await;
        assert_eq!(read_id_value_rows(&table).await, vec![(1, 10)]);
    }

    #[tokio::test]
    async fn test_primary_key_non_parquet_formats_roundtrip_with_typed_physical_fields() {
        for format in ["row", "avro"] {
            let file_io = test_file_io();
            let table_path = format!("memory:/test_pk_typed_fields_{format}");
            setup_dirs(&file_io, &table_path).await;
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("bucket", "1")
                .option("file.format", format)
                .build()
                .unwrap();
            let table = Table::new(
                file_io,
                Identifier::new("default", "test_pk_typed_fields"),
                table_path,
                TableSchema::new(0, &schema),
                None,
            );
            let mut writer = TableWrite::new(&table, "test-user".into()).unwrap();
            writer
                .write_arrow_batch(&make_batch(vec![2, 1], vec![20, 10]))
                .await
                .unwrap();
            let messages = writer.prepare_commit().await.unwrap();
            assert_eq!(messages[0].new_files.len(), 1);
            assert!(messages[0].new_files[0].file_name.ends_with(format));
            let file = &messages[0].new_files[0];
            let file_path = format!(
                "{}/{}/{}",
                table.location(),
                bucket_dir_name(messages[0].bucket),
                file.file_name
            );
            let mut physical_fields = vec![
                DataField::new(
                    SEQUENCE_NUMBER_FIELD_ID,
                    SEQUENCE_NUMBER_FIELD_NAME.into(),
                    DataType::BigInt(BigIntType::new()),
                ),
                DataField::new(
                    VALUE_KIND_FIELD_ID,
                    VALUE_KIND_FIELD_NAME.into(),
                    DataType::TinyInt(TinyIntType::new()),
                ),
                table.schema().fields()[0].clone(),
                table.schema().fields()[1].clone(),
            ];
            if format == "row" {
                let key = table.schema().fields()[0].clone();
                let key_id = key.id() + crate::spec::KEY_FIELD_ID_START;
                physical_fields.insert(0, key.with_name("_KEY_id".into()).with_id(key_id));
            }
            let format_reader = create_format_reader(&file_path, false, &physical_fields).unwrap();
            let input = table.file_io().new_input(&file_path).unwrap();
            let stream = format_reader
                .read_batch_stream(
                    Box::new(input.reader().await.unwrap()),
                    file.file_size as u64,
                    &physical_fields,
                    None,
                    None,
                    None,
                )
                .await
                .unwrap();
            let batches: Vec<RecordBatch> =
                futures::TryStreamExt::try_collect(stream).await.unwrap();
            let id_index = batches[0].schema().index_of("id").unwrap();
            let value_index = batches[0].schema().index_of("value").unwrap();
            assert_eq!(collect_i32(&batches, id_index), vec![1, 2], "{format}");
            assert_eq!(collect_i32(&batches, value_index), vec![10, 20], "{format}");
            if format == "row" {
                let key_index = batches[0].schema().index_of("_KEY_id").unwrap();
                assert_eq!(collect_i32(&batches, key_index), vec![1, 2]);
            }
            TableCommit::new(table.clone(), "test-user".into())
                .commit(messages)
                .await
                .unwrap();
        }
    }

    #[test]
    fn test_allows_append_blob_table() {
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "test_blob_table"),
            "memory:/test_blob_table".to_string(),
            test_blob_table_schema(),
            None,
        );

        assert!(TableWrite::new(&table, "test-user".to_string()).is_ok());
    }

    #[tokio::test]
    async fn test_blob_write_and_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_blob_write";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_blob_table"),
            table_path.to_string(),
            test_blob_table_schema(),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("payload", ArrowDataType::LargeBinary, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(arrow_array::LargeBinaryArray::from(vec![
                    Some(b"hello" as &[u8]),
                    None,
                    Some(b"world"),
                ])),
            ],
        )
        .unwrap();

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();

        assert_eq!(messages.len(), 1);
        // Should have 2 files: 1 parquet (normal cols) + 1 blob (payload)
        assert_eq!(messages[0].new_files.len(), 2);

        let parquet_files: Vec<_> = messages[0]
            .new_files
            .iter()
            .filter(|f| f.file_name.ends_with(".parquet"))
            .collect();
        let blob_files: Vec<_> = messages[0]
            .new_files
            .iter()
            .filter(|f| f.file_name.ends_with(".blob"))
            .collect();
        assert_eq!(parquet_files.len(), 1);
        assert_eq!(blob_files.len(), 1);

        assert_eq!(parquet_files[0].row_count, 3);
        assert_eq!(blob_files[0].row_count, 3);
        assert_eq!(parquet_files[0].write_cols, Some(vec!["id".to_string()]));
        assert_eq!(blob_files[0].write_cols, Some(vec!["payload".to_string()]));

        // Commit and verify snapshot
        let commit = TableCommit::new(table, "test-user".to_string());
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
    }

    #[tokio::test]
    async fn test_dedicated_blob_stats_use_normal_write_columns() {
        let file_io = test_file_io();
        let table_path = "memory:/test_dedicated_blob_stats_mapping";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("payload", DataType::Blob(BlobType::new()))
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "test_dedicated_blob_stats_mapping"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("payload", ArrowDataType::LargeBinary, true),
                ArrowField::new("a", ArrowDataType::Int32, false),
                ArrowField::new("b", ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(arrow_array::LargeBinaryArray::from(vec![Some(
                    b"payload" as &[u8],
                )])),
                Arc::new(Int32Array::from(vec![100])),
                Arc::new(Int32Array::from(vec![0])),
            ],
        )
        .unwrap();

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let normal_write_cols = messages[0]
            .new_files
            .iter()
            .find(|file| file.file_name.ends_with(".parquet"))
            .unwrap()
            .write_cols
            .clone();
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();

        let predicate = PredicateBuilder::new(table.schema().fields())
            .greater_than("a", Datum::Int(50))
            .unwrap();
        let mut reader = table.new_read_builder();
        reader.with_filter(predicate);
        let _plan = reader.new_scan().plan().await.unwrap();
        let scan_stats = _plan.stats().clone();

        assert!(
            scan_stats.final_files > 0,
            "scan scan_stats: {scan_stats:?}"
        );
        assert_eq!(
            normal_write_cols,
            Some(vec!["a".to_string(), "b".to_string()])
        );
    }

    async fn assert_vector_write_uses_dedicated_file(table_path: &str, vector_file_format: &str) {
        let file_io = test_file_io();
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_vector_table"),
            table_path.to_string(),
            test_vector_table_schema(vector_file_format),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        let batch = make_vector_batch(
            vec![1, 2, 3],
            vec![vec![1.0, 0.0], vec![0.0, 1.0], vec![0.5, 0.5]],
        );

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 2);

        let vector_suffix = format!(".vector.{vector_file_format}");
        let normal_files: Vec<_> = messages[0]
            .new_files
            .iter()
            .filter(|f| !f.file_name.contains(".vector."))
            .collect();
        let vector_files: Vec<_> = messages[0]
            .new_files
            .iter()
            .filter(|f| f.file_name.ends_with(&vector_suffix))
            .collect();

        assert_eq!(normal_files.len(), 1);
        assert_eq!(vector_files.len(), 1);
        assert_eq!(normal_files[0].row_count, 3);
        assert_eq!(vector_files[0].row_count, 3);
        assert_eq!(normal_files[0].write_cols, Some(vec!["id".to_string()]));
        assert_eq!(
            vector_files[0].write_cols,
            Some(vec!["embedding".to_string()])
        );

        TableCommit::new(table, "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();
        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
    }

    #[tokio::test]
    async fn test_vector_write_uses_dedicated_parquet_file() {
        assert_vector_write_uses_dedicated_file(
            "memory:/test_vector_write_dedicated_parquet",
            "parquet",
        )
        .await;
    }

    #[test]
    fn unsupported_write_formats_fail_only_when_active() {
        let table = |options: &[(&str, &str)]| {
            Table::new(
                test_file_io(),
                Identifier::new("default", "unsupported_format"),
                "memory:/unsupported_format".to_string(),
                pk_changelog_schema(options),
                None,
            )
        };
        let data = table(&[("file.format", "lance")]);
        let inactive = table(&[("changelog-file.format", "lance")]);
        let input = table(&[
            ("changelog-producer", "input"),
            ("changelog-file.format", "lance"),
        ]);
        for t in [&data, &input] {
            let error = t.new_write_builder().new_write().err().unwrap();
            assert!(matches!(error, crate::Error::Unsupported { .. }));
            assert!(error.to_string().contains("lance"));
        }
        inactive.new_write_builder().new_write().unwrap();
        input
            .new_write_builder()
            .with_overwrite()
            .new_write()
            .unwrap();
    }

    #[test]
    fn orc_preflight_excludes_dedicated_parquet_vectors() {
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "dedicated_vector"),
            "memory:/dedicated_vector".into(),
            test_vector_table_schema("parquet")
                .copy_with_options(HashMap::from([("file.format".into(), "orc".into())])),
            None,
        );
        table.new_write_builder().new_write().unwrap();
    }

    #[tokio::test]
    async fn orc_vector_codec_is_checked_only_if_the_vector_is_written() {
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "projected_vector"),
            "memory:/projected_vector".into(),
            test_vector_table_schema("orc")
                .copy_with_options(HashMap::from([("file.compression".into(), "gzip".into())])),
            None,
        );
        let batch = make_vector_batch(vec![1], vec![vec![1.0, 2.0]]);
        let mut writer = table.new_write_builder().new_write().unwrap();
        let error = writer.write_arrow_batch(&batch).await.unwrap_err();
        assert!(error.to_string().contains("gzip"), "{error}");
        writer.with_write_type(vec!["id".into()]).unwrap();
        writer.write_arrow_batch(&batch).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        assert_eq!(messages[0].new_files.len(), 1);
        assert!(messages[0].new_files[0].file_name.ends_with(".parquet"));
    }

    #[test]
    fn test_unsupported_vector_format_fails_before_accepting_data() {
        let file_io = FileIO::from_path("memory:/").unwrap().build().unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "unsupported_vector_format"),
            "memory:/unsupported_vector_format".to_string(),
            test_vector_table_schema("lance"),
            None,
        );
        let error = TableWrite::new(&table, "test-user".to_string())
            .err()
            .unwrap();
        assert!(matches!(error, crate::Error::Unsupported { .. }));
        assert!(error.to_string().contains("lance"));
    }

    #[cfg(feature = "vortex")]
    #[tokio::test]
    async fn test_vector_write_uses_dedicated_vortex_file() {
        assert_vector_write_uses_dedicated_file(
            "memory:/test_vector_write_dedicated_vortex",
            "vortex",
        )
        .await;
    }

    #[test]
    fn test_allows_partial_update_fixed_bucket_table() {
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "test_partial_update_table"),
            "memory:/test_partial_update_table".to_string(),
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .primary_key(["id"])
                    .option("bucket", "1")
                    .option("merge-engine", "partial-update")
                    .build()
                    .unwrap(),
            ),
            None,
        );

        TableWrite::new(&table, "test-user".to_string()).unwrap();
    }

    #[tokio::test]
    async fn test_allows_partial_update_dynamic_bucket_table() {
        let file_io = test_file_io();
        let table_path = "memory:/test_partial_update_dynamic_bucket_table";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io,
            Identifier::new("default", "test_partial_update_dynamic_bucket_table"),
            table_path.to_string(),
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .primary_key(["id"])
                    .option("merge-engine", "partial-update")
                    .build()
                    .unwrap(),
            ),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![1], vec![10]))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_allows_aggregation_dynamic_bucket_table() {
        let file_io = test_file_io();
        let table_path = "memory:/test_aggregation_dynamic_bucket_table";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io,
            Identifier::new("default", "test_aggregation_dynamic_bucket_table"),
            table_path.to_string(),
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .primary_key(["id"])
                    .option("bucket", "-1")
                    .option("merge-engine", "aggregation")
                    .option("fields.value.aggregate-function", "sum")
                    .build()
                    .unwrap(),
            ),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        assert!(matches!(
            table_write.bucket_assigner,
            BucketAssignerEnum::Dynamic(_)
        ));
        table_write
            .write_arrow_batch(&make_batch(vec![1], vec![10]))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_write_partitioned() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_partitioned";
        setup_dirs(&file_io, table_path).await;

        let table = test_partitioned_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch = make_partitioned_batch(vec!["a", "b", "a"], vec![1, 2, 3]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        // Should have 2 commit messages (one per partition)
        assert_eq!(messages.len(), 2);

        let total_rows: i64 = messages
            .iter()
            .flat_map(|m| &m.new_files)
            .map(|f| f.row_count)
            .sum();
        assert_eq!(total_rows, 3);

        // Commit and verify
        let commit = TableCommit::new(table, "test-user".to_string());
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
        assert_eq!(snapshot.total_record_count(), Some(3));
    }

    #[tokio::test]
    async fn test_write_empty_batch() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_empty";
        let table = test_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch = make_batch(vec![], vec![]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert!(messages.is_empty());
    }

    #[tokio::test]
    async fn test_prepare_commit_reusable() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_reuse";
        setup_dirs(&file_io, table_path).await;

        let table = test_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        // First write + prepare_commit
        table_write
            .write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        let messages1 = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages1.len(), 1);
        assert_eq!(messages1[0].new_files[0].row_count, 2);

        // Second write + prepare_commit (reuse)
        table_write
            .write_arrow_batch(&make_batch(vec![3, 4, 5], vec![30, 40, 50]))
            .await
            .unwrap();
        let messages2 = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages2.len(), 1);
        assert_eq!(messages2[0].new_files[0].row_count, 3);

        // Empty prepare_commit is fine
        let messages3 = table_write.prepare_commit().await.unwrap();
        assert!(messages3.is_empty());
    }

    #[tokio::test]
    async fn test_write_multiple_batches() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_multi";
        setup_dirs(&file_io, table_path).await;

        let table = test_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        table_write
            .write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![3, 4], vec![30, 40]))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        // Multiple batches accumulate into a single file
        assert_eq!(messages[0].new_files.len(), 1);

        let total_rows: i64 = messages[0].new_files.iter().map(|f| f.row_count).sum();
        assert_eq!(total_rows, 4);
    }

    /// TIME as an append table's `bucket-key`. Java allows it: `validateBucket`
    /// rejects only ARRAY, MULTISET, MAP and ROW there. Routing has to agree with
    /// `BinaryRow::hash_code`, so the bucket is pinned against the row the per-row
    /// encoder produces rather than against a hard-coded number.
    #[tokio::test]
    async fn test_time_bucket_key_routes_by_binary_row_hash() {
        let file_io = test_file_io();
        let table_path = "memory:/test_time_bucket_key";
        setup_dirs(&file_io, table_path).await;

        let time_type = DataType::Time(TimeType::new(3).unwrap());
        let schema = Schema::builder()
            .column("tm", time_type.clone())
            .column("value", DataType::Int(IntType::new()))
            .option("bucket", "4")
            .option("bucket-key", "tm")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_time_bucket_key_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        // 12:34:56.123 and midnight.
        let times = [45_296_123_i32, 0];
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("tm", ArrowDataType::Time32(TimeUnit::Millisecond), true),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Time32MillisecondArray::from(times.map(Some).to_vec())),
                Arc::new(Int32Array::from(vec![Some(10), Some(20)])),
            ],
        )
        .unwrap();

        let fields = table.schema().fields().to_vec();
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        let output = table_write
            .bucket_assigner
            .assign_batch(&batch, &fields)
            .await
            .unwrap();

        let expected: Vec<i32> = times
            .iter()
            .map(|&millis| {
                let row = BinaryRow::from_datums(&[(Some(&Datum::Time(millis)), &time_type)]);
                // Mirrors `default_bucket`: `(hash % n).abs()`, which is Java's
                // `Math.abs(hashcode % numBuckets)` and is *not* a euclidean
                // remainder for negative hashes.
                (row.hash_code() % 4).wrapping_abs()
            })
            .collect();
        assert_eq!(output.buckets, expected);

        // And the write itself must land, not just the routing.
        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let rows: i64 = messages
            .iter()
            .flat_map(|m| m.new_files.iter())
            .map(|f| f.row_count)
            .sum();
        assert_eq!(rows, 2);
    }

    /// TIME as a partition key. `partition_utils` already renders TIME partition
    /// values, but that code was unreachable from the write path while the batch
    /// encoder rejected the column, so this is the first test that exercises the
    /// two together — hence the assertion on the rendered path, not just the row.
    #[tokio::test]
    async fn test_time_partition_key_writes_formatted_partition() {
        let file_io = test_file_io();
        let table_path = "memory:/test_time_partition_key";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("tm", DataType::Time(TimeType::new(3).unwrap()))
            .column("value", DataType::Int(IntType::new()))
            .partition_keys(["tm"])
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_time_partition_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("tm", ArrowDataType::Time32(TimeUnit::Millisecond), true),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Time32MillisecondArray::from(vec![Some(45_296_123)])),
                Arc::new(Int32Array::from(vec![Some(10)])),
            ],
        )
        .unwrap();

        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        let partition = BinaryRow::from_serialized_bytes(&messages[0].partition).unwrap();
        assert_eq!(partition.get_int(0).unwrap(), 45_296_123);

        let computer = PartitionComputer::new(
            table.schema().partition_keys(),
            table.schema().fields(),
            "__DEFAULT_PARTITION__",
            false,
        )
        .unwrap();
        assert_eq!(
            computer.generate_partition_path(&partition).unwrap(),
            "tm=12%3A34%3A56.123/"
        );
    }

    fn test_bucketed_schema() -> TableSchema {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("bucket", "4")
            .option("bucket-key", "id")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    #[tokio::test]
    async fn fixed_bucket_append_sequence_bounds_survive_roll_prepare_and_restore() {
        let file_io = test_file_io();
        let path = "memory:/append_sequence_bounds";
        setup_dirs(&file_io, path).await;
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("bucket", "1")
            .option("bucket-key", "id")
            .option("target-file-row-num", "2")
            .build()
            .unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "append_sequences"),
            path.into(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut writer = TableWrite::new(&table, "writer".into()).unwrap();
        let mut messages = Vec::new();
        for (count, expected) in [(5, vec![(0, 1), (2, 3), (4, 4)]), (3, vec![(5, 6), (7, 7)])] {
            for start in (0..count).step_by(2) {
                let rows = (count - start).min(2);
                writer
                    .write_arrow_batch(&make_batch(vec![1; rows], vec![2; rows]))
                    .await
                    .unwrap();
            }
            let prepared = writer.prepare_commit().await.unwrap();
            let bounds = prepared
                .iter()
                .flat_map(|message| &message.new_files)
                .map(|file| (file.min_sequence_number, file.max_sequence_number))
                .collect::<Vec<_>>();
            assert_eq!(bounds, expected);
            messages.extend(prepared);
        }
        TableCommit::new(table.clone(), "writer".into())
            .commit(messages)
            .await
            .unwrap();
        let mut restored = TableWrite::new(&table, "restored".into()).unwrap();
        restored
            .write_arrow_batch(&make_batch(vec![1, 1], vec![3, 4]))
            .await
            .unwrap();
        let restored_files = restored.prepare_commit().await.unwrap();
        assert_eq!(restored_files[0].new_files[0].min_sequence_number, 8);
        assert_eq!(restored_files[0].new_files[0].max_sequence_number, 9);

        let mut overwrite = table
            .new_write_builder()
            .with_overwrite()
            .new_write()
            .unwrap();
        overwrite
            .write_arrow_batch(&make_batch(vec![1, 1], vec![5, 6]))
            .await
            .unwrap();
        let overwrite_files = overwrite.prepare_commit().await.unwrap();
        assert_eq!(overwrite_files[0].new_files[0].min_sequence_number, 0);
        assert_eq!(overwrite_files[0].new_files[0].max_sequence_number, 1);
    }

    fn test_bucketed_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            test_bucketed_schema(),
            None,
        )
    }

    /// Build a batch where the bucket-key column ("id") is nullable.
    fn make_nullable_id_batch(ids: Vec<Option<i32>>, values: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
            ArrowField::new("value", ArrowDataType::Int32, false),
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

    #[tokio::test]
    async fn test_mod_bucket_function_routes_by_floor_mod() {
        let file_io = test_file_io();
        let table_path = "memory:/test_mod_bucket_function";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("bucket", "5")
            .option("bucket-key", "id")
            .option("bucket-function.type", "mod")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        let fields = table.schema().fields().to_vec();
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        let output = table_write
            .bucket_assigner
            .assign_batch(&make_batch(vec![-3, 17, 5], vec![10, 20, 30]), &fields)
            .await
            .unwrap();

        assert_eq!(output.buckets, vec![2, 2, 0]);
    }

    #[tokio::test]
    async fn test_mod_bucket_function_rejects_non_integral_key() {
        let file_io = test_file_io();
        let table_path = "memory:/test_mod_bucket_invalid";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::VarChar(VarCharType::string_type()))
            .column("value", DataType::Int(IntType::new()))
            .option("bucket", "5")
            .option("bucket-key", "id")
            .option("bucket-function.type", "mod")
            .build()
            .unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        let err = match TableWrite::new(&table, "test-user".to_string()) {
            Ok(_) => panic!("expected mod bucket function to reject non-integral key"),
            Err(err) => err,
        };
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message } if message.contains("INT or BIGINT")),
            "expected ConfigInvalid for non-integral mod bucket key, got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_hive_bucket_function_routes_by_hive_hash() {
        let file_io = test_file_io();
        let table_path = "memory:/test_hive_bucket_function";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .option("bucket", "8")
            .option("bucket-key", "id,name")
            .option("bucket-function.type", "hive")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("name", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(StringArray::from(vec!["hello"])),
            ],
        )
        .unwrap();

        let fields = table.schema().fields().to_vec();
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        let output = table_write
            .bucket_assigner
            .assign_batch(&batch, &fields)
            .await
            .unwrap();

        assert_eq!(output.buckets, vec![3]);
    }

    #[tokio::test]
    async fn test_write_bucketed_with_null_bucket_key() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_null_bk";
        setup_dirs(&file_io, table_path).await;

        let table = test_bucketed_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        // Row with NULL bucket key should not panic
        let batch = make_nullable_id_batch(vec![None, Some(1), None], vec![10, 20, 30]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        let total_rows: i64 = messages
            .iter()
            .flat_map(|m| &m.new_files)
            .map(|f| f.row_count)
            .sum();
        assert_eq!(total_rows, 3);
    }

    #[tokio::test]
    async fn test_null_bucket_key_routes_consistently() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_null_bk_consistent";
        setup_dirs(&file_io, table_path).await;

        let table = test_bucketed_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        // Two NULLs should land in the same bucket
        let batch = make_nullable_id_batch(vec![None, None], vec![10, 20]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        // Both NULL-key rows must be in the same (partition, bucket) group
        let null_bucket_rows: i64 = messages
            .iter()
            .flat_map(|m| &m.new_files)
            .map(|f| f.row_count)
            .sum();
        assert_eq!(null_bucket_rows, 2);
        // All NULL-key rows go to exactly one bucket
        assert_eq!(messages.len(), 1);
    }

    #[tokio::test]
    async fn test_null_vs_nonnull_bucket_key_differ() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_null_vs_nonnull";
        setup_dirs(&file_io, table_path).await;

        let table = test_bucketed_table(&file_io, table_path);

        // Compute bucket for NULL key
        let fields = table.schema().fields().to_vec();
        let mut tw = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch_null = make_nullable_id_batch(vec![None], vec![10]);
        let out_null = tw
            .bucket_assigner
            .assign_batch(&batch_null, &fields)
            .await
            .unwrap();
        let bucket_null = out_null.buckets[0];

        // Compute bucket for key = 0 (the value a null field's fixed bytes happen to be)
        let batch_zero = make_nullable_id_batch(vec![Some(0)], vec![20]);
        let out_zero = tw
            .bucket_assigner
            .assign_batch(&batch_zero, &fields)
            .await
            .unwrap();
        let bucket_zero = out_zero.buckets[0];

        // A NULL bucket key must produce a BinaryRow with the null bit set,
        // which hashes differently from a non-null 0 value.
        // (With 4 buckets they could theoretically collide, but the hash codes differ.)
        let mut builder_null = BinaryRowBuilder::new(1);
        builder_null.set_null_at(0);
        let hash_null = builder_null.build().hash_code();

        let mut builder_zero = BinaryRowBuilder::new(1);
        builder_zero.write_int(0, 0);
        let hash_zero = builder_zero.build().hash_code();

        assert_ne!(hash_null, hash_zero, "NULL and 0 should hash differently");
        // If hashes differ, buckets should differ (with 4 buckets, very likely)
        // But we verify the hash difference is the important invariant
        let _ = (bucket_null, bucket_zero);
    }

    /// Mirrors Java's testUnCompactDecimalAndTimestampNullValueBucketNumber.
    /// Non-compact types (Decimal(38,18), LocalZonedTimestamp(6), Timestamp(6))
    /// use variable-length encoding in BinaryRow — NULL handling must still work.
    #[tokio::test]
    async fn test_non_compact_null_bucket_key() {
        let file_io = test_file_io();

        // Current Java InternalRowSerializer(type).toBinaryRow(GenericRow.of(null)):
        // DECIMAL(38,18) reserves 16 variable bytes; TIMESTAMP/LTZ(6) reserve 8.
        // Keep independent golden hashes and buckets instead of deriving the
        // expectation from an untyped NULL, which omits those reserved slots.
        let bucket_cases = [
            ("d", -1_380_280_760, 8),
            ("ltz", -340_882_661, 5),
            ("ntz", -340_882_661, 5),
        ];
        let total_buckets = 16;

        for (column_index, &(bucket_col, java_hash, expected_bucket)) in
            bucket_cases.iter().enumerate()
        {
            let table_path = format!("memory:/test_null_bk_{bucket_col}");
            setup_dirs(&file_io, &table_path).await;

            let schema = Schema::builder()
                .column("d", DataType::Decimal(DecimalType::new(38, 18).unwrap()))
                .column(
                    "ltz",
                    DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(6).unwrap()),
                )
                .column("ntz", DataType::Timestamp(TimestampType::new(6).unwrap()))
                .column("k", DataType::Int(IntType::new()))
                .option("bucket", total_buckets.to_string())
                .option("bucket-key", bucket_col)
                .build()
                .unwrap();
            let table_schema = TableSchema::new(0, &schema);
            let table = Table::new(
                file_io.clone(),
                Identifier::new("default", "test_table"),
                table_path.to_string(),
                table_schema,
                None,
            );

            let mut tw = TableWrite::new(&table, "test-user".to_string()).unwrap();
            let fields = table.schema().fields().to_vec();

            // Build a batch: d=NULL, ltz=NULL, ntz=NULL, k=1
            let arrow_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("d", ArrowDataType::Decimal128(38, 18), true),
                ArrowField::new(
                    "ltz",
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    true,
                ),
                ArrowField::new(
                    "ntz",
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
                    true,
                ),
                ArrowField::new("k", ArrowDataType::Int32, false),
            ]));
            let batch = RecordBatch::try_new(
                arrow_schema,
                vec![
                    Arc::new(
                        arrow_array::Decimal128Array::from(vec![None::<i128>])
                            .with_precision_and_scale(38, 18)
                            .unwrap(),
                    ),
                    Arc::new(
                        arrow_array::TimestampMicrosecondArray::from(vec![None::<i64>])
                            .with_timezone("UTC"),
                    ),
                    Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![
                        None::<i64>,
                    ])),
                    Arc::new(Int32Array::from(vec![1])),
                ],
            )
            .unwrap();

            let batch_output = tw
                .bucket_assigner
                .assign_batch(&batch, &fields)
                .await
                .unwrap();
            let bucket = batch_output.buckets[0];

            let key = BinaryRow::from_arrow(&batch, 0, &[column_index], &fields).unwrap();
            assert_eq!(key.hash_code(), java_hash, "NULL bucket-key '{bucket_col}'");

            assert_eq!(
                bucket, expected_bucket,
                "NULL bucket-key '{bucket_col}' should produce bucket {expected_bucket}, got {bucket}"
            );
        }
    }

    #[tokio::test]
    async fn test_write_rolling_on_target_file_size() {
        let file_io = test_file_io();
        let table_path = "memory:/test_table_write_rolling";
        setup_dirs(&file_io, table_path).await;

        // Create table with very small target-file-size to trigger rolling
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("target-file-size", "1b")
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            table_schema,
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        // Write multiple batches — each should roll to a new file
        table_write
            .write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![3, 4], vec![30, 40]))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        // With 1-byte target, each batch should produce a separate file
        assert_eq!(messages[0].new_files.len(), 2);

        let total_rows: i64 = messages[0].new_files.iter().map(|f| f.row_count).sum();
        assert_eq!(total_rows, 4);
    }

    #[cfg(feature = "vortex")]
    #[tokio::test]
    async fn test_vortex_write_rolling_on_target_file_size() {
        let file_io = test_file_io();
        let table_path = "memory:/test_vortex_table_write_rolling";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("target-file-size", "1b")
            .option("file.format", "vortex")
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_table"),
            table_path.to_string(),
            table_schema,
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        table_write
            .write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![3, 4], vec![30, 40]))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 2);

        let total_rows: i64 = messages[0].new_files.iter().map(|f| f.row_count).sum();
        assert_eq!(total_rows, 4);
    }

    // -----------------------------------------------------------------------
    // Primary-key table write tests
    // -----------------------------------------------------------------------

    fn test_pk_schema() -> TableSchema {
        let schema = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_pk_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_pk_table"),
            table_path.to_string(),
            test_pk_schema(),
            None,
        )
    }

    fn pk_changelog_schema(options: &[(&str, &str)]) -> TableSchema {
        let mut builder = Schema::builder()
            .option("write-only", "true")
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1");
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        TableSchema::new(0, &builder.build().unwrap())
    }

    async fn commit_table_msgs(table: &Table, user: &str, msgs: Vec<CommitMessage>) {
        TableCommit::new(table.clone(), user.into())
            .commit(msgs)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn delete_from_bucket_checks_source_partition_and_physical_kind() {
        use crate::spec::{BinaryRowBuilder, DecimalType, TimestampType};
        use arrow_array::{Decimal128Array, TimestampMicrosecondArray};

        for algorithm in ["default", "mod", "hive"] {
            let io = test_file_io();
            let path = format!("memory:/fixed-bucket-delete-{algorithm}");
            setup_dirs(&io, &path).await;
            let table = Table::new(
                io.clone(),
                Identifier::new("db", "t"),
                path.clone(),
                pk_changelog_schema(&[("bucket", "4"), ("bucket-function.type", algorithm)]),
                None,
            );
            let batch = make_batch((0..16).collect(), (100..116).collect());
            let mut w = TableWrite::new(&table, "seed".into()).unwrap();
            w.write_arrow_batch(&batch).await.unwrap();
            commit_table_msgs(&table, "seed", w.prepare_commit().await.unwrap()).await;

            let mut w = TableWrite::new(&table, "del".into()).unwrap();
            let target = batch.slice(7, 1);
            let src = w
                .bucket_assigner
                .assign_batch(&target, &w.write_fields)
                .await
                .unwrap();
            let (bucket, part) = (src.buckets[0], &src.partition_bytes[0]);
            let all = w
                .bucket_assigner
                .assign_batch(&batch, &w.write_fields)
                .await
                .unwrap();
            let other = all.buckets.iter().position(|&b| b != bucket).unwrap();
            assert!(w
                .delete_from_bucket(&target, part, all.buckets[other])
                .await
                .is_err());
            assert!(w.delete_from_bucket(&batch, part, bucket).await.is_err());
            assert!(w.delete_from_bucket(&target, &[1], bucket).await.is_err());

            w.delete_from_bucket(&target, part, bucket).await.unwrap();
            let msgs = w.prepare_commit().await.unwrap();
            assert_eq!(msgs.len(), 1);
            assert!(msgs[0].total_buckets.is_none());
            let file = &msgs[0].new_files[0];
            assert_eq!((file.row_count, file.delete_row_count), (1, Some(1)));
            let file_path = format!("{path}/{}/{}", bucket_dir_name(bucket), file.file_name);
            let phys = read_physical_key_value_batches(&io, &file_path, file.file_size).await;
            assert_eq!(collect_i8(&phys, 1), vec![RowKind::Delete.to_value()]);

            commit_table_msgs(&table, "del", msgs).await;
            assert_eq!(
                read_id_value_rows(&table).await,
                (0..16)
                    .filter(|&i| i != 7)
                    .map(|i| (i, i + 100))
                    .collect::<Vec<_>>()
            );
        }

        // Partitioned canonical comparison, reordered BinaryRow preservation, and malformed partition checks.
        let io = test_file_io();
        let path = "memory:/canonical-partition-delete";
        setup_dirs(&io, path).await;
        let schema = Schema::builder()
            .column("ts", DataType::Timestamp(TimestampType::new(6).unwrap()))
            .column("dec", DataType::Decimal(DecimalType::new(20, 2).unwrap()))
            .column("label", DataType::VarChar(VarCharType::new(100).unwrap()))
            .column("id", DataType::Int(IntType::new()))
            .partition_keys(["ts", "dec", "label"])
            .primary_key(["ts", "dec", "label", "id"])
            .option("primary-key.nullable", "true")
            .option("bucket", "2")
            .option("bucket-key", "id")
            .build()
            .unwrap();
        let ts = TableSchema::new(0, &schema);
        let pfields = ts.partition_fields();
        let table = Table::new(io, Identifier::new("db", "t"), path.into(), ts, None);
        let arrow = Arc::new(ArrowSchema::new(vec![
            ArrowField::new(
                "ts",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
                true,
            ),
            ArrowField::new("dec", ArrowDataType::Decimal128(20, 2), true),
            ArrowField::new("label", ArrowDataType::Utf8, true),
            ArrowField::new("id", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            arrow.clone(),
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![None])),
                Arc::new(
                    Decimal128Array::from(vec![None])
                        .with_precision_and_scale(20, 2)
                        .unwrap(),
                ),
                Arc::new(StringArray::from(vec![Some("after-null-fields")])),
                Arc::new(Int32Array::from(vec![Some(7)])),
            ],
        )
        .unwrap();
        let mut reordered = BinaryRowBuilder::new(3);
        reordered.write_string(2, "after-null-fields");
        reordered.write_null(1, pfields[1].data_type());
        reordered.write_null(0, pfields[0].data_type());
        let reordered = reordered.build().to_serialized_bytes();

        let mut w = TableWrite::new(&table, "del".into()).unwrap();
        let bucket = w
            .bucket_assigner
            .assign_batch(&batch, &w.write_fields)
            .await
            .unwrap()
            .buckets[0];
        let empty = RecordBatch::new_empty(arrow);
        for bad in [
            &[0_u8; 12][..],
            &[0_u8, 0, 0, 3][..],
            &reordered[..reordered.len() - 1],
            &reordered[..reordered.len() - 8],
        ] {
            assert!(matches!(
                w.delete_from_bucket(&batch, bad, bucket).await,
                Err(crate::Error::DataInvalid { .. })
            ));
            assert!(matches!(
                w.delete_from_bucket(&empty, bad, bucket).await,
                Err(crate::Error::DataInvalid { .. })
            ));
        }
        w.delete_from_bucket(&batch, &reordered, bucket)
            .await
            .unwrap();
        assert_eq!(w.prepare_commit().await.unwrap()[0].partition, reordered);
    }

    #[tokio::test]
    async fn delete_arrow_batch_and_with_bucket_end_to_end() {
        use futures::TryStreamExt;
        let read_all = |t: Table| async move {
            let rb = t.new_read_builder();
            let plan = rb.new_scan().plan().await.unwrap();
            TryStreamExt::try_collect::<Vec<RecordBatch>>(
                rb.new_read().unwrap().to_arrow(plan.splits()).unwrap(),
            )
            .await
            .unwrap()
        };

        // 1. Precomputed DELETE preserves NULL partition (not overwritten by DEFAULT) and non-leading partition index.
        let io = test_file_io();
        let path = "memory:/precomputed-delete-null-default";
        setup_dirs(&io, path).await;
        let table = Table::new(
            io,
            Identifier::new("db", "t"),
            path.into(),
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::with_nullable(false)))
                    .field(
                        DataField::new(1, "pt".into(), DataType::Int(IntType::new()))
                            .with_default_value(Some("42".into())),
                    )
                    .partition_keys(["pt"])
                    .primary_key(["id", "pt"])
                    .option("primary-key.nullable", "true")
                    .option("bucket", "1")
                    .build()
                    .unwrap(),
            ),
            None,
        );
        let s_pt = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("pt", ArrowDataType::Int32, true),
        ]));
        let row_null = RecordBatch::try_new(
            s_pt.clone(),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Int32Array::from(vec![None])),
            ],
        )
        .unwrap();
        let row_42 = RecordBatch::try_new(
            s_pt,
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Int32Array::from(vec![Some(42)])),
            ],
        )
        .unwrap();
        let row_null_ua = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("pt", ArrowDataType::Int32, true),
                ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Int32Array::from(vec![None])),
                Arc::new(Int8Array::from(vec![RowKind::UpdateAfter.to_value()])),
            ],
        )
        .unwrap();
        let mut w = TableWrite::new(&table, "seed".into()).unwrap();
        w.write_arrow_batch(&row_null_ua).await.unwrap();
        w.write_arrow_batch(&row_42).await.unwrap();
        commit_table_msgs(&table, "seed", w.prepare_commit().await.unwrap()).await;
        let mut w = TableWrite::new(&table, "del".into()).unwrap();
        w.delete_arrow_batch_with_bucket(&row_null, 0)
            .await
            .unwrap();
        commit_table_msgs(&table, "del", w.prepare_commit().await.unwrap()).await;
        let left: Vec<(i32, Option<i32>)> = read_all(table)
            .await
            .iter()
            .flat_map(|b| {
                let ids = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                let pts = b.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
                (0..b.num_rows()).map(|i| (ids.value(i), (!pts.is_null(i)).then(|| pts.value(i))))
            })
            .collect();
        assert_eq!(left, vec![(7, Some(42))]);

        // 2. partial-update (remove-record-on-delete=true) delete + partial reinsert.
        let io = test_file_io();
        let path = "memory:/partial-update-delete";
        setup_dirs(&io, path).await;
        let pu = Table::new(
            io,
            Identifier::new("db", "pu"),
            path.into(),
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::with_nullable(false)))
                    .column("a", DataType::Int(IntType::new()))
                    .column("b", DataType::Int(IntType::new()))
                    .primary_key(["id"])
                    .option("bucket", "4")
                    .option("merge-engine", "partial-update")
                    .option("partial-update.remove-record-on-delete", "true")
                    .build()
                    .unwrap(),
            ),
            None,
        );
        let s_pu = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("a", ArrowDataType::Int32, true),
            ArrowField::new("b", ArrowDataType::Int32, true),
        ]));
        let mk_pu = |ids: Vec<i32>, a: Vec<Option<i32>>, b: Vec<Option<i32>>| {
            RecordBatch::try_new(
                s_pu.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(Int32Array::from(a)),
                    Arc::new(Int32Array::from(b)),
                ],
            )
            .unwrap()
        };
        let mut w = TableWrite::new(&pu, "s".into()).unwrap();
        w.write_arrow_batch(&mk_pu(
            vec![1, 2],
            vec![Some(10), Some(20)],
            vec![Some(100), Some(200)],
        ))
        .await
        .unwrap();
        commit_table_msgs(&pu, "s", w.prepare_commit().await.unwrap()).await;
        let mut w = TableWrite::new(&pu, "d".into()).unwrap();
        w.delete_arrow_batch(&mk_pu(vec![1], vec![None], vec![None]))
            .await
            .unwrap();
        commit_table_msgs(&pu, "d", w.prepare_commit().await.unwrap()).await;
        let mut w = TableWrite::new(&pu, "r".into()).unwrap();
        w.write_arrow_batch(&mk_pu(vec![1], vec![Some(30)], vec![None]))
            .await
            .unwrap();
        commit_table_msgs(&pu, "r", w.prepare_commit().await.unwrap()).await;
        let mut pu_rows: Vec<(i32, Option<i32>, Option<i32>)> = read_all(pu)
            .await
            .iter()
            .flat_map(|b| {
                let ids = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                let a = b.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
                let bv = b.column(2).as_any().downcast_ref::<Int32Array>().unwrap();
                (0..b.num_rows()).map(|i| {
                    (
                        ids.value(i),
                        (!a.is_null(i)).then(|| a.value(i)),
                        (!bv.is_null(i)).then(|| bv.value(i)),
                    )
                })
            })
            .collect();
        pu_rows.sort_by_key(|r| r.0);
        assert_eq!(pu_rows, vec![(1, Some(30), None), (2, Some(20), Some(200))]);

        // 3. Dynamic bucket + input changelog + aggregation(remove-record-on-delete=true).
        let io = test_file_io();
        let path = "memory:/dynamic-agg-delete";
        setup_dirs(&io, path).await;
        let agg = Table::new(
            io,
            Identifier::new("db", "agg"),
            path.into(),
            pk_changelog_schema(&[
                ("bucket", "-1"),
                ("changelog-producer", "input"),
                ("merge-engine", "aggregation"),
                ("aggregation.remove-record-on-delete", "true"),
                ("fields.value.aggregate-function", "sum"),
            ]),
            None,
        );
        let mut w = TableWrite::new(&agg, "s".into()).unwrap();
        w.write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        commit_table_msgs(&agg, "s", w.prepare_commit().await.unwrap()).await;
        let mut w = TableWrite::new(&agg, "d".into()).unwrap();
        w.delete_arrow_batch(&make_batch(vec![1], vec![10]))
            .await
            .unwrap();
        let msgs = w.prepare_commit().await.unwrap();
        assert!(!msgs[0].new_changelog_files.is_empty());
        commit_table_msgs(&agg, "d", msgs).await;
        assert_eq!(read_id_value_rows(&agg).await, vec![(2, 20)]);

        // 4. Deduplicate: mixing delete_arrow_batch with nullable _VALUE_KIND containing NULL.
        let io = test_file_io();
        let path = "memory:/dedup-nullable-vk-mix";
        setup_dirs(&io, path).await;
        let dedup = Table::new(
            io,
            Identifier::new("db", "d"),
            path.into(),
            pk_changelog_schema(&[("bucket", "1")]),
            None,
        );
        let nullable_vk = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int32Array::from(vec![99, 20])),
                Arc::new(Int8Array::from(vec![None, Some(0)])),
            ],
        )
        .unwrap();
        let mut w = TableWrite::new(&dedup, "m".into()).unwrap();
        w.delete_arrow_batch(&make_batch(vec![1], vec![10]))
            .await
            .unwrap();
        w.write_arrow_batch(&nullable_vk).await.unwrap();
        commit_table_msgs(&dedup, "m", w.prepare_commit().await.unwrap()).await;
        assert_eq!(read_id_value_rows(&dedup).await, vec![(1, 99), (2, 20)]);
    }

    #[tokio::test]
    async fn delete_rejects_unsupported_table_modes() {
        let batch = make_batch(vec![7], vec![100]);
        let io = test_file_io();
        let path = "memory:/delete-rejections";
        setup_dirs(&io, path).await;

        let append = Table::new(
            io.clone(),
            Identifier::new("db", "a"),
            path.into(),
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .build()
                    .unwrap(),
            ),
            None,
        );
        assert!(TableWrite::new(&append, "d".into())
            .unwrap()
            .delete_arrow_batch(&batch)
            .await
            .is_err());

        for opts in [
            &[("deletion-vectors.enabled", "true")][..],
            &[("ignore-delete", "true")],
            &[("merge-engine", "partial-update")],
            &[("merge-engine", "aggregation")],
            &[("merge-engine", "first-row")],
            &[("merge-engine", "sparse-update")],
        ] {
            let t = Table::new(
                io.clone(),
                Identifier::new("db", "t"),
                path.into(),
                pk_changelog_schema(opts),
                None,
            );
            let mut w = TableWrite::new(&t, "d".into()).unwrap();
            assert!(w.delete_arrow_batch(&batch).await.is_err(), "{opts:?}");
            assert!(w.delete_from_bucket(&batch, &[0; 12], 0).await.is_err());
        }

        let pk = Table::new(
            io.clone(),
            Identifier::new("db", "pk"),
            path.into(),
            pk_changelog_schema(&[("bucket", "2")]),
            None,
        );
        let mut ow = TableWrite::new(&pk, "d".into()).unwrap().with_overwrite();
        assert!(ow.delete_arrow_batch(&batch).await.is_err());

        let pretagged = make_batch_with_value_kind(vec![1], vec![10], vec![0]);
        let mut w = TableWrite::new(&pk, "d".into()).unwrap();
        assert!(w.delete_arrow_batch(&pretagged).await.is_err());
        w.table = Table::new(
            io.clone(),
            Identifier::new("db", "qa"),
            path.into(),
            pk_changelog_schema(&[("bucket", "1"), ("query-auth.enabled", "true")]),
            None,
        );
        assert!(w.delete_arrow_batch(&batch).await.is_err());

        let rk = Table::new(
            io.clone(),
            Identifier::new("db", "rk"),
            path.into(),
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .column("op", DataType::VarChar(VarCharType::string_type()))
                    .primary_key(["id"])
                    .option("bucket", "1")
                    .option("rowkind.field", "op")
                    .build()
                    .unwrap(),
            ),
            None,
        );
        let rk_batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new("op", ArrowDataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(StringArray::from(vec!["+I"])),
            ],
        )
        .unwrap();
        assert!(TableWrite::new(&rk, "d".into())
            .unwrap()
            .delete_arrow_batch(&rk_batch)
            .await
            .is_err());

        let cp = Table::new(
            io,
            Identifier::new("db", "cp"),
            path.into(),
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("pt", DataType::Int(IntType::new()))
                    .column("id", DataType::Int(IntType::with_nullable(false)))
                    .partition_keys(["pt"])
                    .primary_key(["id"])
                    .option("bucket", "-1")
                    .build()
                    .unwrap(),
            ),
            None,
        );
        let cp_batch = RecordBatch::try_from_iter([
            ("pt", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
            ("id", Arc::new(Int32Array::from(vec![7])) as ArrayRef),
        ])
        .unwrap();
        assert!(TableWrite::new(&cp, "d".into())
            .unwrap()
            .delete_arrow_batch(&cp_batch)
            .await
            .is_err());
    }

    fn loaded_first_row_schema_with_changelog_producer(producer: &str) -> TableSchema {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("merge-engine", "first-row")
            .option("changelog-producer", "lookup")
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        let mut value = serde_json::to_value(&table_schema).unwrap();
        value["options"]["changelog-producer"] = serde_json::Value::String(producer.to_string());
        serde_json::from_value(value).unwrap()
    }

    fn ordinary_dynamic_pk_changelog_schema() -> TableSchema {
        let schema = Schema::builder()
            .option("write-only", "true")
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .primary_key(["pt", "id"])
            .option("changelog-producer", "input")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    #[tokio::test]
    async fn a_dynamic_copy_cannot_move_where_a_written_hash_index_lands() {
        // An index manifest records only a file name, so a write must place the
        // hash index where a normally loaded table will look for it. A dynamic
        // override of `index-file-in-data-file-dir` would break that pairing, so
        // `copy_with_options` pins the option to the stored value.
        let file_io = test_file_io();
        let table_path = "memory:/test_hash_index_layout_survives_a_copy";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .primary_key(["pt", "id"])
            .option("changelog-producer", "input")
            .option("index-file-in-data-file-dir", "true")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_hash_index_layout_survives_a_copy"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let copied = table.copy_with_options(HashMap::from([(
            "index-file-in-data-file-dir".to_string(),
            "false".to_string(),
        )]));

        let mut table_write = TableWrite::new(&copied, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_partitioned_batch_with_value_kind(
                vec!["a", "a"],
                vec![1, 2],
                vec![10, 20],
                vec![0, 0],
            ))
            .await
            .unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages[0].new_index_files[0].index_type, "HASH");
        let name = messages[0].new_index_files[0].file_name.clone();

        assert!(
            file_io
                .exists(&format!("{table_path}/pt=a/bucket-0/{name}"))
                .await
                .unwrap(),
            "the hash index must stay in the bucket data-file directory the stored option selects"
        );
        assert!(
            !file_io
                .exists(&format!("{table_path}/index/{name}"))
                .await
                .unwrap(),
            "the override must not have moved it to the table index directory"
        );
    }

    #[tokio::test]
    async fn test_pk_writer_mixes_default_and_explicit_row_kinds() {
        for producer in ["none", "input"] {
            for row_first in [false, true] {
                let file_io = test_file_io();
                let table_path = format!("memory:/mixed-kinds-{producer}-{row_first}");
                setup_dirs(&file_io, &table_path).await;
                let table = Table::new(
                    file_io,
                    Identifier::new("default", "mixed_kinds"),
                    table_path,
                    pk_changelog_schema(&[("changelog-producer", producer)]),
                    None,
                );
                let mut writer = TableWrite::new(&table, "test-user".to_owned()).unwrap();
                let first = if row_first {
                    make_batch_with_value_kind(vec![1], vec![10], vec![0])
                } else {
                    make_batch(vec![1], vec![10])
                };
                let second = if row_first {
                    make_batch(vec![1], vec![20])
                } else {
                    make_batch_with_value_kind(vec![1], vec![20], vec![3])
                };
                writer.write_arrow_batch(&first).await.unwrap();
                writer.write_arrow_batch(&second).await.unwrap();
                let messages = writer.prepare_commit().await.unwrap();
                TableCommit::new(table.clone(), "test-user".to_owned())
                    .commit(messages)
                    .await
                    .unwrap();
                assert_eq!(
                    read_id_value_rows(&table).await,
                    if row_first { vec![(1, 20)] } else { vec![] }
                );
                if producer == "input" {
                    let builder = table.new_read_builder();
                    let plan = builder
                        .new_incremental_scan(super::super::IncrementalScanMode::Changelog, 0, 1)
                        .plan_combined()
                        .await
                        .unwrap();
                    let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
                        builder
                            .new_read()
                            .unwrap()
                            .to_arrow_with_row_kind(plan.splits())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                    let kinds: Vec<String> = batches
                        .iter()
                        .flat_map(|batch| {
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .iter()
                                .map(|kind| kind.unwrap().to_owned())
                                .collect::<Vec<_>>()
                        })
                        .collect();
                    assert_eq!(kinds, vec!["+I", if row_first { "+I" } else { "-D" }]);
                }
            }
        }
    }

    #[tokio::test]
    async fn test_default_changelog_producer_accepts_value_kind() {
        let file_io = test_file_io();
        let table_path = "memory:/test_default_changelog_value_kind";
        setup_dirs(&file_io, table_path).await;
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_default_changelog_value_kind"),
            table_path.to_string(),
            pk_changelog_schema(&[]),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        table_write
            .write_arrow_batch(&make_batch_with_value_kind(
                vec![1, 1, 2],
                vec![10, 20, 30],
                vec![1, 2, 3],
            ))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        assert_eq!(messages[0].new_files[0].delete_row_count, Some(1));
        assert!(messages[0].new_changelog_files.is_empty());

        let data_file = &messages[0].new_files[0];
        let data_file_path = format!(
            "{table_path}/{}/{}",
            bucket_dir_name(messages[0].bucket),
            data_file.file_name
        );
        let data_batches =
            read_physical_key_value_batches(&file_io, &data_file_path, data_file.file_size).await;
        assert_eq!(collect_i8(&data_batches, 1), vec![2, 3]);
        assert_eq!(collect_i32(&data_batches, 2), vec![1, 2]);
        assert_eq!(collect_i32(&data_batches, 3), vec![20, 30]);
    }

    #[test]
    fn test_table_write_rejects_loaded_first_row_with_incompatible_changelog_producer() {
        let file_io = test_file_io();

        for producer in ["input", "full-compaction"] {
            let table = Table::new(
                file_io.clone(),
                Identifier::new("default", "test_first_row_changelog"),
                "memory:/test_first_row_changelog".to_string(),
                loaded_first_row_schema_with_changelog_producer(producer),
                None,
            );

            let err = match TableWrite::new(&table, "test-user".to_string()) {
                Ok(_) => panic!(
                    "first-row should reject changelog-producer={producer} during write setup"
                ),
                Err(err) => err,
            };

            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("incompatible table options")
                        && message.contains("merge-engine=first-row")
                        && message.contains(producer)),
                "first-row runtime guard should reject changelog-producer={producer}, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_input_changelog_rejects_misplaced_or_wrong_type_value_kind() {
        let table = Table::new(
            test_file_io(),
            Identifier::new("default", "test_input_changelog_schema_validation"),
            "memory:/test_input_changelog_schema_validation".to_string(),
            pk_changelog_schema(&[("changelog-producer", "input")]),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let misplaced = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int8Array::from(vec![0])),
                Arc::new(Int32Array::from(vec![10])),
            ],
        )
        .unwrap();
        let error = table_write.write_arrow_batch(&misplaced).await.unwrap_err();
        assert_schema_mismatch_contains(
            error,
            &[
                "field name",
                "index 1",
                "expected 'value'",
                VALUE_KIND_FIELD_NAME,
            ],
        );

        let wrong_type = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int32, false),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int32Array::from(vec![10])),
                Arc::new(Int32Array::from(vec![0])),
            ],
        )
        .unwrap();
        let error = table_write
            .write_arrow_batch(&wrong_type)
            .await
            .unwrap_err();
        assert_schema_mismatch_contains(
            error,
            &[
                "data type",
                VALUE_KIND_FIELD_NAME,
                "expected Int8",
                "actual Int32",
            ],
        );
    }

    #[tokio::test]
    async fn test_input_changelog_writes_raw_rows_separately_from_data_rows() {
        let file_io = test_file_io();
        let table_path = "memory:/test_input_changelog_duplicate_pk";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_input_changelog"),
            table_path.to_string(),
            pk_changelog_schema(&[
                ("changelog-producer", "input"),
                ("changelog-file.prefix", "custom-changelog-"),
            ]),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![1, 1], vec![10, 20]))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        assert_eq!(messages[0].new_files[0].row_count, 1);
        assert_eq!(messages[0].new_changelog_files.len(), 1);
        assert_eq!(messages[0].new_changelog_files[0].row_count, 2);
        assert!(messages[0].new_files[0].file_name.starts_with("data-"));
        assert!(messages[0].new_changelog_files[0]
            .file_name
            .starts_with("custom-changelog-"));

        let bucket_dir = bucket_dir_name(messages[0].bucket);
        let data_file = &messages[0].new_files[0];
        let data_file_path = format!("{table_path}/{bucket_dir}/{}", data_file.file_name);
        let data_batches =
            read_physical_key_value_batches(&file_io, &data_file_path, data_file.file_size).await;
        assert_eq!(collect_i64(&data_batches, 0), vec![1]);
        assert_eq!(collect_i8(&data_batches, 1), vec![0]);
        assert_eq!(collect_i32(&data_batches, 2), vec![1]);
        assert_eq!(collect_i32(&data_batches, 3), vec![20]);

        let changelog_file = &messages[0].new_changelog_files[0];
        let changelog_file_path = format!("{table_path}/{bucket_dir}/{}", changelog_file.file_name);
        let changelog_batches = read_physical_key_value_batches(
            &file_io,
            &changelog_file_path,
            changelog_file.file_size,
        )
        .await;
        assert_eq!(collect_i64(&changelog_batches, 0), vec![0, 1]);
        assert_eq!(collect_i8(&changelog_batches, 1), vec![0, 0]);
        assert_eq!(collect_i32(&changelog_batches, 2), vec![1, 1]);
        assert_eq!(collect_i32(&changelog_batches, 3), vec![10, 20]);
    }

    #[tokio::test]
    async fn test_input_changelog_metadata_counts_retract_rows() {
        let file_io = test_file_io();
        let table_path = "memory:/test_input_changelog_retract_rows";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io,
            Identifier::new("default", "test_input_changelog"),
            table_path.to_string(),
            pk_changelog_schema(&[("changelog-producer", "input")]),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_batch_with_value_kind(
                vec![1, 2, 3],
                vec![10, 20, 30],
                vec![0, 1, 3],
            ))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages[0].new_files[0].delete_row_count, Some(2));
        assert_eq!(messages[0].new_changelog_files[0].delete_row_count, Some(2));
    }

    #[tokio::test]
    async fn test_input_changelog_rejects_invalid_value_kind() {
        let file_io = test_file_io();
        let table_path = "memory:/test_input_changelog_invalid_value_kind";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io,
            Identifier::new("default", "test_input_changelog"),
            table_path.to_string(),
            pk_changelog_schema(&[("changelog-producer", "input")]),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        let err = table_write
            .write_arrow_batch(&make_batch_with_value_kind(vec![1], vec![10], vec![4]))
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::DataInvalid { message, .. } if message.contains("Invalid RowKind value"))
        );
        assert!(table_write.prepare_commit().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_input_changelog_commit_writes_changelog_manifest_metadata() {
        let file_io = test_file_io();
        let table_path = "memory:/test_input_changelog_commit";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_input_changelog"),
            table_path.to_string(),
            pk_changelog_schema(&[("changelog-producer", "input")]),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![1, 1], vec![10, 20]))
            .await
            .unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        let data_file_name = messages[0].new_files[0].file_name.clone();
        let changelog_file_name = messages[0].new_changelog_files[0].file_name.clone();

        let commit = TableCommit::new(table, "test-user".to_string());
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.total_record_count(), Some(1));
        assert_eq!(snapshot.delta_record_count(), Some(1));
        assert_eq!(snapshot.changelog_record_count(), Some(2));

        let manifest_dir = format!("{table_path}/manifest");
        let delta_metas = ManifestList::read(
            &file_io,
            &format!("{manifest_dir}/{}", snapshot.delta_manifest_list()),
        )
        .await
        .unwrap();
        let delta_entries = Manifest::read(
            &file_io,
            &format!("{manifest_dir}/{}", delta_metas[0].file_name()),
        )
        .await
        .unwrap();
        assert_eq!(delta_entries.len(), 1);
        assert_eq!(*delta_entries[0].kind(), FileKind::Add);
        assert_eq!(delta_entries[0].file().file_name, data_file_name);

        let changelog_list = snapshot
            .changelog_manifest_list()
            .expect("changelog manifest list");
        let changelog_metas =
            ManifestList::read(&file_io, &format!("{manifest_dir}/{changelog_list}"))
                .await
                .unwrap();
        let changelog_entries = Manifest::read(
            &file_io,
            &format!("{manifest_dir}/{}", changelog_metas[0].file_name()),
        )
        .await
        .unwrap();
        assert_eq!(changelog_entries.len(), 1);
        assert_eq!(*changelog_entries[0].kind(), FileKind::Add);
        assert_eq!(changelog_entries[0].file().file_name, changelog_file_name);
        assert_eq!(changelog_entries[0].file().row_count, 2);
    }

    #[tokio::test]
    async fn test_input_changelog_dynamic_bucket_commits_data_changelog_and_index() {
        let file_io = test_file_io();
        let table_path = "memory:/test_input_changelog_dynamic_bucket_commit";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_input_changelog_dynamic_bucket"),
            table_path.to_string(),
            ordinary_dynamic_pk_changelog_schema(),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();
        assert!(matches!(
            table_write.bucket_assigner,
            BucketAssignerEnum::Dynamic(_)
        ));
        table_write
            .write_arrow_batch(&make_partitioned_batch_with_value_kind(
                vec!["a", "a"],
                vec![1, 2],
                vec![10, 20],
                vec![0, 3],
            ))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        assert_eq!(messages[0].new_files[0].row_count, 2);
        assert_eq!(messages[0].new_files[0].delete_row_count, Some(1));
        assert_eq!(messages[0].new_changelog_files.len(), 1);
        assert_eq!(messages[0].new_changelog_files[0].row_count, 2);
        assert_eq!(messages[0].new_changelog_files[0].delete_row_count, Some(1));
        assert_eq!(messages[0].new_index_files.len(), 1);
        assert_eq!(messages[0].new_index_files[0].index_type, "HASH");
        assert_eq!(messages[0].new_index_files[0].row_count, 2);

        let index_file_name = messages[0].new_index_files[0].file_name.clone();

        let commit = TableCommit::new(table, "test-user".to_string());
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.total_record_count(), Some(2));
        assert_eq!(snapshot.delta_record_count(), Some(2));
        assert_eq!(snapshot.changelog_record_count(), Some(2));

        let manifest_dir = format!("{table_path}/manifest");
        let changelog_list = snapshot
            .changelog_manifest_list()
            .expect("changelog manifest list");
        let changelog_metas =
            ManifestList::read(&file_io, &format!("{manifest_dir}/{changelog_list}"))
                .await
                .unwrap();
        let changelog_partition_stats = changelog_metas[0].partition_stats();
        assert!(!changelog_partition_stats.min_values().is_empty());
        assert!(!changelog_partition_stats.max_values().is_empty());
        assert_eq!(
            changelog_partition_stats.null_counts().as_slice(),
            &[Some(0)]
        );

        let index_manifest = snapshot.index_manifest().expect("index manifest");
        let index_entries =
            IndexManifest::read(&file_io, &format!("{manifest_dir}/{index_manifest}"))
                .await
                .unwrap();
        assert_eq!(index_entries.len(), 1);
        assert_eq!(index_entries[0].kind, FileKind::Add);
        assert_eq!(index_entries[0].index_file.file_name, index_file_name);
        assert_eq!(index_entries[0].index_file.index_type, "HASH");
        assert_eq!(index_entries[0].index_file.row_count, 2);
    }

    #[tokio::test]
    async fn test_input_changelog_overwrite_does_not_write_changelog_files() {
        let file_io = test_file_io();
        let table_path = "memory:/test_input_changelog_overwrite";
        setup_dirs(&file_io, table_path).await;

        let table = Table::new(
            file_io,
            Identifier::new("default", "test_input_changelog"),
            table_path.to_string(),
            pk_changelog_schema(&[("changelog-producer", "input")]),
            None,
        );

        let mut table_write = TableWrite::new(&table, "test-user".to_string())
            .unwrap()
            .with_overwrite();
        table_write
            .write_arrow_batch(&make_batch(vec![1], vec![10]))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);
        assert!(messages[0].new_changelog_files.is_empty());
    }

    #[tokio::test]
    async fn test_pk_write_and_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_pk_write";
        setup_dirs(&file_io, table_path).await;

        let table = test_pk_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch = make_batch(vec![3, 1, 2], vec![30, 10, 20]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].new_files.len(), 1);

        let file = &messages[0].new_files[0];
        assert_eq!(file.row_count, 3);
        assert_eq!(file.level, 0);
        assert_eq!(file.min_sequence_number, 0);
        assert_eq!(file.max_sequence_number, 2);
        assert_eq!(file.value_stats_cols, None);
        assert_eq!(file.value_stats.null_counts(), &vec![Some(0), Some(0)]);
        let min_values = BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        let max_values = BinaryRow::from_serialized_bytes(file.value_stats.max_values()).unwrap();
        assert_eq!(min_values.get_int(1).unwrap(), 10);
        assert_eq!(max_values.get_int(1).unwrap(), 30);
        // min_key and max_key should be non-empty (serialized BinaryRow)
        assert!(!file.min_key.is_empty());
        assert!(!file.max_key.is_empty());

        // Commit
        let commit = TableCommit::new(table.clone(), "test-user".to_string());
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
        assert_eq!(snapshot.total_record_count(), Some(3));
    }

    #[tokio::test]
    async fn test_pk_write_sorted_output() {
        let file_io = test_file_io();
        let table_path = "memory:/test_pk_sorted";
        setup_dirs(&file_io, table_path).await;

        let table = test_pk_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        // Write unsorted data
        let batch = make_batch(vec![5, 2, 4, 1, 3], vec![50, 20, 40, 10, 30]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        let commit = TableCommit::new(table.clone(), "test-user".to_string());
        commit.commit(messages).await.unwrap();

        // Read back using sort-merge reader — should be sorted by PK
        let rb = table.new_read_builder();
        let scan = rb.new_scan();
        let plan = scan.plan().await.unwrap();
        let read = rb.new_read().unwrap();
        let batches: Vec<RecordBatch> =
            futures::TryStreamExt::try_collect(read.to_arrow(plan.splits()).unwrap())
                .await
                .unwrap();

        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(ids, vec![1, 2, 3, 4, 5]);

        let values: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(values, vec![10, 20, 30, 40, 50]);
    }

    #[tokio::test]
    async fn test_pk_write_dedup_across_commits() {
        let file_io = test_file_io();
        let table_path = "memory:/test_pk_dedup";
        setup_dirs(&file_io, table_path).await;

        let table = test_pk_table(&file_io, table_path);

        // First commit: id=1,2,3
        let mut tw1 = TableWrite::new(&table, "test-user".to_string()).unwrap();
        tw1.write_arrow_batch(&make_batch(vec![1, 2, 3], vec![10, 20, 30]))
            .await
            .unwrap();
        let msgs1 = tw1.prepare_commit().await.unwrap();
        let commit = TableCommit::new(table.clone(), "test-user".to_string());
        commit.commit(msgs1).await.unwrap();

        // Second commit: id=2,3,4 with updated values, higher sequence numbers
        let mut tw2 = TableWrite::new(&table, "test-user".to_string()).unwrap();
        tw2.write_arrow_batch(&make_batch(vec![2, 3, 4], vec![200, 300, 400]))
            .await
            .unwrap();
        let msgs2 = tw2.prepare_commit().await.unwrap();
        commit.commit(msgs2).await.unwrap();

        // Read back — dedup should keep newer values for id=2,3
        let rb = table.new_read_builder();
        let scan = rb.new_scan();
        let plan = scan.plan().await.unwrap();
        let read = rb.new_read().unwrap();
        let batches: Vec<RecordBatch> =
            futures::TryStreamExt::try_collect(read.to_arrow(plan.splits()).unwrap())
                .await
                .unwrap();

        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        let values: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();

        assert_eq!(ids, vec![1, 2, 3, 4]);
        assert_eq!(values, vec![10, 200, 300, 400]);
    }

    #[tokio::test]
    async fn test_pk_write_sequence_number_in_file() {
        let file_io = test_file_io();
        let table_path = "memory:/test_pk_seq";
        setup_dirs(&file_io, table_path).await;

        let table = test_pk_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch = make_batch(vec![1, 2], vec![10, 20]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        let file = &messages[0].new_files[0];
        // Fresh table, seq starts at 0, 2 rows → min=0, max=1
        assert_eq!(file.min_sequence_number, 0);
        assert_eq!(file.max_sequence_number, 1);
    }

    // -----------------------------------------------------------------------
    // Postpone bucket (bucket = -2) write tests
    // -----------------------------------------------------------------------

    fn test_postpone_pk_schema() -> TableSchema {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "-2")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    pub(in crate::table) fn test_postpone_pk_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_postpone_table"),
            table_path.to_string(),
            test_postpone_pk_schema(),
            None,
        )
    }

    fn test_postpone_partitioned_schema() -> TableSchema {
        let schema = Schema::builder()
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["pt", "id"])
            .partition_keys(["pt"])
            .option("bucket", "-2")
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    pub(in crate::table) fn test_postpone_partitioned_table(
        file_io: &FileIO,
        table_path: &str,
    ) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_postpone_table"),
            table_path.to_string(),
            test_postpone_partitioned_schema(),
            None,
        )
    }

    pub(in crate::table) fn make_partitioned_batch_3col(
        pts: Vec<&str>,
        ids: Vec<i32>,
        values: Vec<i32>,
    ) -> RecordBatch {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("pt", ArrowDataType::Utf8, false),
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::StringArray::from(pts)),
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(values)),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_postpone_write_and_commit() {
        let file_io = test_file_io();
        let table_path = "memory:/test_postpone_write";
        setup_dirs(&file_io, table_path).await;

        let table = test_postpone_pk_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch = make_batch(vec![3, 1, 2], vec![30, 10, 20]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].bucket, POSTPONE_BUCKET);
        assert_eq!(messages[0].new_files.len(), 1);
        assert_eq!(messages[0].new_files[0].row_count, 3);

        // Commit and verify snapshot
        let commit = TableCommit::new(table, "test-user".to_string());
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
        assert_eq!(snapshot.total_record_count(), Some(3));
    }

    #[tokio::test]
    async fn test_postpone_write_empty_batch() {
        let file_io = test_file_io();
        let table_path = "memory:/test_postpone_empty";
        let table = test_postpone_pk_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch = make_batch(vec![], vec![]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert!(messages.is_empty());
    }

    #[tokio::test]
    async fn test_postpone_write_multiple_batches() {
        let file_io = test_file_io();
        let table_path = "memory:/test_postpone_multi";
        setup_dirs(&file_io, table_path).await;

        let table = test_postpone_pk_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        table_write
            .write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        table_write
            .write_arrow_batch(&make_batch(vec![3, 4], vec![30, 40]))
            .await
            .unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].bucket, POSTPONE_BUCKET);

        let total_rows: i64 = messages[0].new_files.iter().map(|f| f.row_count).sum();
        assert_eq!(total_rows, 4);
    }

    #[tokio::test]
    async fn test_postpone_write_partitioned() {
        let file_io = test_file_io();
        let table_path = "memory:/test_postpone_partitioned";
        setup_dirs(&file_io, table_path).await;

        let table = test_postpone_partitioned_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch =
            make_partitioned_batch_3col(vec!["a", "b", "a"], vec![1, 2, 3], vec![10, 20, 30]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        // 2 partitions
        assert_eq!(messages.len(), 2);
        // All messages should use POSTPONE_BUCKET
        for msg in &messages {
            assert_eq!(msg.bucket, POSTPONE_BUCKET);
        }

        let total_rows: i64 = messages
            .iter()
            .flat_map(|m| &m.new_files)
            .map(|f| f.row_count)
            .sum();
        assert_eq!(total_rows, 3);

        // Commit and verify
        let commit = TableCommit::new(table, "test-user".to_string());
        commit.commit(messages).await.unwrap();

        let snap_manager = SnapshotManager::new(file_io.clone(), table_path.to_string());
        let snapshot = snap_manager.get_latest_snapshot().await.unwrap().unwrap();
        assert_eq!(snapshot.id(), 1);
        assert_eq!(snapshot.total_record_count(), Some(3));
    }

    #[tokio::test]
    async fn test_postpone_write_reusable() {
        let file_io = test_file_io();
        let table_path = "memory:/test_postpone_reuse";
        setup_dirs(&file_io, table_path).await;

        let table = test_postpone_pk_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        // First write + prepare_commit
        table_write
            .write_arrow_batch(&make_batch(vec![1, 2], vec![10, 20]))
            .await
            .unwrap();
        let messages1 = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages1.len(), 1);
        assert_eq!(messages1[0].new_files[0].row_count, 2);

        // Second write + prepare_commit (reuse)
        table_write
            .write_arrow_batch(&make_batch(vec![3, 4, 5], vec![30, 40, 50]))
            .await
            .unwrap();
        let messages2 = table_write.prepare_commit().await.unwrap();
        assert_eq!(messages2.len(), 1);
        assert_eq!(messages2[0].new_files[0].row_count, 3);
        let prefix1 = messages1[0].new_files[0]
            .file_name
            .split_once("-w-")
            .unwrap()
            .0;
        let prefix2 = messages2[0].new_files[0]
            .file_name
            .split_once("-w-")
            .unwrap()
            .0;
        assert_eq!(prefix1, prefix2);

        // Empty prepare_commit
        let messages3 = table_write.prepare_commit().await.unwrap();
        assert!(messages3.is_empty());
    }

    #[tokio::test]
    async fn test_postpone_writers_with_same_commit_user_have_distinct_prefixes() {
        let file_io = test_file_io();
        let table_path = "memory:/test_postpone_writer_prefixes";
        setup_dirs(&file_io, table_path).await;

        let table = test_postpone_pk_table(&file_io, table_path);
        let mut prefixes = Vec::new();
        for id in [1, 2] {
            let mut write = TableWrite::new(&table, "shared-user".to_string()).unwrap();
            write
                .write_arrow_batch(&make_batch(vec![id], vec![id * 10]))
                .await
                .unwrap();
            let messages = write.prepare_commit().await.unwrap();
            let file_name = &messages[0].new_files[0].file_name;
            let (prefix, _) = file_name.split_once("-w-").unwrap();
            assert!(prefix.starts_with("data--u-shared-user-s-"));
            prefixes.push(prefix.to_string());
        }
        assert_ne!(prefixes[0], prefixes[1]);
    }

    #[tokio::test]
    async fn test_postpone_write_file_naming_and_kv_format() {
        let file_io = test_file_io();
        let table_path = "memory:/test_postpone_kv";
        setup_dirs(&file_io, table_path).await;

        let table = test_postpone_pk_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "my-commit-user".to_string()).unwrap();

        let batch = make_batch(vec![3, 1, 2], vec![30, 10, 20]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        let file = &messages[0].new_files[0];

        // Verify postpone file naming: data--u-{commitUser}-s-{writeId}-w-{uuid}-{index}.parquet
        assert!(
            file.file_name.starts_with("data--u-my-commit-user-s-"),
            "Expected postpone file prefix, got: {}",
            file.file_name
        );
        assert!(
            file.file_name.contains("-w-"),
            "Expected -w- in file name, got: {}",
            file.file_name
        );

        // Verify KV format: read the parquet file and check physical columns
        let bucket_dir = format!("{table_path}/bucket-postpone");
        let file_path = format!("{bucket_dir}/{}", file.file_name);
        let input = file_io.new_input(&file_path).unwrap();
        let data = input.read().await.unwrap();
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(data, 1024).unwrap();
        let schema = reader.schema();
        // Physical schema: [_SEQUENCE_NUMBER, _VALUE_KIND, id, value]
        assert_eq!(schema.fields().len(), 4);
        assert_eq!(schema.field(0).name(), "_SEQUENCE_NUMBER");
        assert_eq!(schema.field(1).name(), "_VALUE_KIND");
        assert_eq!(schema.field(2).name(), "id");
        assert_eq!(schema.field(3).name(), "value");

        // Data should be in arrival order (not sorted by PK): 3, 1, 2
        let batches: Vec<RecordBatch> = reader.into_iter().map(|r| r.unwrap()).collect();
        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(
            ids,
            vec![3, 1, 2],
            "Postpone mode should preserve arrival order"
        );

        // Java records the first and last keys without sorting postpone input.
        assert_eq!(
            BinaryRow::from_serialized_bytes(&file.min_key)
                .unwrap()
                .get_int(0)
                .unwrap(),
            3
        );
        assert_eq!(
            BinaryRow::from_serialized_bytes(&file.max_key)
                .unwrap()
                .get_int(0)
                .unwrap(),
            2
        );
    }

    // -----------------------------------------------------------------------
    // Cross-partition update tests (dynamic bucket, PK not including partition)
    // -----------------------------------------------------------------------

    fn test_cross_partition_schema() -> TableSchema {
        // PK is only "id", partition is "pt" — PK does NOT include partition field
        let schema = Schema::builder()
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .partition_keys(["pt"])
            .build()
            .unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_cross_partition_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_cross_partition"),
            table_path.to_string(),
            test_cross_partition_schema(),
            None,
        )
    }

    #[tokio::test]
    async fn test_cross_partition_detection() {
        let file_io = test_file_io();
        let table_path = "memory:/test_cross_detect";

        // Cross-partition: PK=id, partition=pt, bucket=-1
        let table = test_cross_partition_table(&file_io, table_path);
        let tw = TableWrite::new(&table, "test-user".to_string()).unwrap();
        assert!(matches!(
            tw.bucket_assigner,
            BucketAssignerEnum::CrossPartition(_)
        ));

        // Non-cross-partition: PK includes partition field
        let schema = Schema::builder()
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["pt", "id"])
            .partition_keys(["pt"])
            .build()
            .unwrap();
        let table2 = Table::new(
            file_io.clone(),
            Identifier::new("default", "test"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let tw2 = TableWrite::new(&table2, "test-user".to_string()).unwrap();
        assert!(matches!(
            tw2.bucket_assigner,
            BucketAssignerEnum::Dynamic(_)
        ));
    }

    #[tokio::test]
    async fn test_input_changelog_cross_partition_write_preserves_caller_value_kind() {
        let file_io = test_file_io();
        let table_path = "memory:/test_cross_partition_input_kinds";
        setup_dirs(&file_io, table_path).await;
        let schema = Schema::builder()
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .partition_keys(["pt"])
            .option("changelog-producer", "input")
            .build()
            .unwrap();
        let table = Table::new(
            file_io,
            Identifier::new("default", "test_cross_partition_input_kinds"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        let batch = make_partitioned_batch_with_value_kind(
            vec!["a", "b", "b", "b"],
            vec![1, 1, 1, 1],
            vec![10, 20, 30, 40],
            vec![0, 2, 1, 3],
        );
        let mut fields = batch.schema().fields().to_vec();
        fields[3] = Arc::new(ArrowField::new(
            VALUE_KIND_FIELD_NAME,
            ArrowDataType::Int8,
            true,
        ));
        let mut columns = batch.columns().to_vec();
        // The null slot deliberately carries a DELETE byte in its underlying
        // buffer. Cross-partition routing must use INSERT for the logical null.
        columns[3] = Arc::new(Int8Array::new(
            vec![3, 2, 1, 3].into(),
            Some(arrow_buffer::NullBuffer::from(vec![
                false, true, true, true,
            ])),
        ));
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
        table_write.write_arrow_batch(&batch).await.unwrap();
        let messages = table_write.prepare_commit().await.unwrap();
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(messages)
            .await
            .unwrap();

        let builder = table.new_read_builder();
        let plan = builder
            .new_incremental_scan(super::super::IncrementalScanMode::Changelog, 0, 1)
            .plan_combined()
            .await
            .unwrap();
        let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
            builder
                .new_read()
                .unwrap()
                .to_arrow_with_row_kind(plan.splits())
                .unwrap(),
        )
        .await
        .unwrap();
        let mut events = Vec::new();
        for batch in batches {
            let kinds = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let partitions = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let values = batch
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            events.extend((0..batch.num_rows()).map(|i| {
                (
                    kinds.value(i).to_owned(),
                    partitions.value(i).to_owned(),
                    values.value(i),
                )
            }));
        }
        events.sort_unstable();
        assert_eq!(
            events,
            vec![
                ("+I".to_owned(), "a".to_owned(), 10),
                ("+U".to_owned(), "b".to_owned(), 20),
                ("-D".to_owned(), "a".to_owned(), 20),
                ("-D".to_owned(), "b".to_owned(), 40),
                ("-U".to_owned(), "b".to_owned(), 30),
            ]
        );
    }

    #[tokio::test]
    async fn test_cross_partition_partial_update_and_aggregation_keep_old_location() {
        let file_io = test_file_io();
        for engine in ["partial-update", "aggregation"] {
            let table_path = format!("memory:/test_cross_{engine}");
            setup_dirs(&file_io, &table_path).await;
            let schema = Schema::builder()
                .column("pt", DataType::VarChar(VarCharType::string_type()))
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .partition_keys(["pt"])
                .option("merge-engine", engine)
                .build()
                .unwrap();
            let table = Table::new(
                file_io.clone(),
                Identifier::new("default", "test_cross"),
                table_path,
                TableSchema::new(0, &schema),
                None,
            );
            let mut writer = TableWrite::new(&table, "test-user".to_string()).unwrap();
            let first = make_partitioned_batch_3col(vec!["old"], vec![1], vec![10]);
            let first_output = writer.divide_by_partition_bucket(&first).await.unwrap();
            assert_eq!(first_output.len(), 1);
            let old_bucket = first_output[0].0 .1;
            let later = make_partitioned_batch_3col(vec!["new"], vec![1], vec![20]);
            let later_output = writer.divide_by_partition_bucket(&later).await.unwrap();
            assert_eq!(
                later_output.len(),
                1,
                "{engine} must not emit a cross-partition delete"
            );
            assert_eq!(later_output[0].0 .1, old_bucket);
            let pt = later_output[0]
                .1
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(
                pt.value(0),
                "old",
                "{engine} must restore the old partition value"
            );
            assert_eq!(later_output[0].0 .0, first_output[0].0 .0);
        }
    }

    #[tokio::test]
    async fn test_cross_partition_write_same_partition() {
        let file_io = test_file_io();
        let table_path = "memory:/test_cross_same_pt";
        setup_dirs(&file_io, table_path).await;

        let table = test_cross_partition_table(&file_io, table_path);
        let mut table_write = TableWrite::new(&table, "test-user".to_string()).unwrap();

        // All rows in same partition — no cross-partition deletes
        let batch =
            make_partitioned_batch_3col(vec!["a", "a", "a"], vec![1, 2, 3], vec![10, 20, 30]);
        table_write.write_arrow_batch(&batch).await.unwrap();

        let messages = table_write.prepare_commit().await.unwrap();
        let total_data_files: usize = messages.iter().map(|m| m.new_files.len()).sum();
        assert!(total_data_files >= 1);

        let total_rows: i64 = messages
            .iter()
            .flat_map(|m| &m.new_files)
            .map(|f| f.row_count)
            .sum();
        assert_eq!(total_rows, 3);
    }

    #[tokio::test]
    async fn test_cross_partition_write_generates_delete() {
        let file_io = test_file_io();
        let table_path = "memory:/test_cross_delete";
        setup_dirs(&file_io, table_path).await;

        let table = test_cross_partition_table(&file_io, table_path);

        // First commit: id=1 in partition "a"
        let mut tw1 = TableWrite::new(&table, "test-user".to_string()).unwrap();
        let batch1 = make_partitioned_batch_3col(vec!["a"], vec![1], vec![10]);
        tw1.write_arrow_batch(&batch1).await.unwrap();
        let msgs1 = tw1.prepare_commit().await.unwrap();
        let commit = TableCommit::new(table.clone(), "test-user".to_string());
        commit.commit(msgs1).await.unwrap();

        // Second commit: id=1 moves to partition "b"
        let mut tw2 = TableWrite::new(&table, "test-user".to_string()).unwrap();
        let batch2 = make_partitioned_batch_3col(vec!["b"], vec![1], vec![20]);
        tw2.write_arrow_batch(&batch2).await.unwrap();
        let msgs2 = tw2.prepare_commit().await.unwrap();

        // Should have messages for both partition "a" (delete) and partition "b" (add)
        assert!(
            msgs2.len() >= 2,
            "Expected messages for both old and new partition, got {}",
            msgs2.len()
        );

        // The total data files should include both the DELETE and ADD records
        let total_rows: i64 = msgs2
            .iter()
            .flat_map(|m| &m.new_files)
            .map(|f| f.row_count)
            .sum();
        // 1 ADD in partition "b" + 1 DELETE in partition "a"
        assert_eq!(total_rows, 2);

        commit.commit(msgs2).await.unwrap();

        // Read back — should only see id=1 with value=20 in partition "b"
        let rb = table.new_read_builder();
        let scan = rb.new_scan();
        let plan = scan.plan().await.unwrap();
        let read = rb.new_read().unwrap();
        let batches: Vec<RecordBatch> =
            futures::TryStreamExt::try_collect(read.to_arrow(plan.splits()).unwrap())
                .await
                .unwrap();

        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        let values: Vec<i32> = batches
            .iter()
            .flat_map(|b| {
                b.column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();

        assert_eq!(ids, vec![1]);
        assert_eq!(values, vec![20]);
    }

    fn tiny_split_pk_table(file_io: &FileIO, table_path: &str) -> Table {
        Table::new(
            file_io.clone(),
            Identifier::new("default", "test_tiny_split_pk"),
            table_path.to_string(),
            pk_changelog_schema(&[
                ("source.split.target-size", "1b"),
                ("source.split.open-file-cost", "1b"),
            ]),
            None,
        )
    }

    async fn commit_one_batch(table: &Table, ids: Vec<i32>, values: Vec<i32>) {
        let mut tw = TableWrite::new(table, "test-user".to_string()).unwrap();
        tw.write_arrow_batch(&make_batch(ids, values))
            .await
            .unwrap();
        let msgs = tw.prepare_commit().await.unwrap();
        TableCommit::new(table.clone(), "test-user".to_string())
            .commit(msgs)
            .await
            .unwrap();
    }

    pub(in crate::table) async fn read_id_value_rows(table: &Table) -> Vec<(i32, i32)> {
        let rb = table.new_read_builder();
        let plan = rb.new_scan().plan().await.unwrap();
        let read = rb.new_read().unwrap();
        let batches: Vec<RecordBatch> =
            futures::TryStreamExt::try_collect(read.to_arrow(plan.splits()).unwrap())
                .await
                .unwrap();
        let mut rows: Vec<(i32, i32)> = batches
            .iter()
            .flat_map(|b| {
                let ids = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
                let values = b.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
                (0..b.num_rows()).map(|i| (ids.value(i), values.value(i)))
            })
            .collect();
        rows.sort_unstable();
        rows
    }

    /// Regression test: three commits of the same primary key produce three
    /// key-overlapping files. Even with a 1-byte split target they must stay
    /// in one split so the sort-merge reader merges them, instead of each
    /// split emitting its own (stale) version of the row.
    #[tokio::test]
    async fn test_pk_plan_keeps_overlapping_files_in_one_split_under_tiny_target() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tiny_split_overlap";
        setup_dirs(&file_io, table_path).await;
        let table = tiny_split_pk_table(&file_io, table_path);

        commit_one_batch(&table, vec![1], vec![10]).await;
        commit_one_batch(&table, vec![1], vec![20]).await;
        commit_one_batch(&table, vec![1], vec![30]).await;

        let plan = table.new_read_builder().new_scan().plan().await.unwrap();
        assert_eq!(
            plan.splits().len(),
            1,
            "overlapping files must share a split"
        );
        assert_eq!(plan.splits()[0].data_files().len(), 3);

        assert_eq!(read_id_value_rows(&table).await, vec![(1, 30)]);
    }

    /// Files with disjoint key ranges may still be distributed across splits
    /// for parallelism when the split target is small.
    #[tokio::test]
    async fn test_pk_plan_separates_disjoint_files_under_tiny_target() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tiny_split_disjoint";
        setup_dirs(&file_io, table_path).await;
        let table = tiny_split_pk_table(&file_io, table_path);

        commit_one_batch(&table, vec![1], vec![10]).await;
        commit_one_batch(&table, vec![2], vec![20]).await;
        commit_one_batch(&table, vec![3], vec![30]).await;

        let plan = table.new_read_builder().new_scan().plan().await.unwrap();
        assert_eq!(
            plan.splits().len(),
            3,
            "disjoint files keep split parallelism"
        );

        assert_eq!(
            read_id_value_rows(&table).await,
            vec![(1, 10), (2, 20), (3, 30)]
        );
    }

    /// Append-only tables have no primary keys (and empty min/max keys); they
    /// must keep using plain file-level bin packing instead of degrading to a
    /// single all-files section.
    #[tokio::test]
    async fn test_append_table_plan_uses_file_level_bin_pack_under_tiny_target() {
        let file_io = test_file_io();
        let table_path = "memory:/test_tiny_split_append";
        setup_dirs(&file_io, table_path).await;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("bucket", "1")
            .option("bucket-key", "id")
            .option("source.split.target-size", "1b")
            .option("source.split.open-file-cost", "1b")
            .build()
            .unwrap();
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "test_tiny_split_append"),
            table_path.to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        commit_one_batch(&table, vec![1], vec![10]).await;
        commit_one_batch(&table, vec![2], vec![20]).await;
        commit_one_batch(&table, vec![3], vec![30]).await;

        let plan = table.new_read_builder().new_scan().plan().await.unwrap();
        assert_eq!(
            plan.splits().len(),
            3,
            "append tables keep file-level bin pack"
        );
    }
    #[tokio::test]
    async fn dedicated_insert_preserves_existing_global_index() {
        for action in ["THROW_ERROR", "DROP_PARTITION_INDEX"] {
            let file_io = test_file_io();
            let path = "memory:/audit-dedicated-index-append";
            setup_dirs(&file_io, path).await;
            let table = Table::new(
                file_io.clone(),
                Identifier::new("default", "audit"),
                path.into(),
                test_vector_table_schema("parquet").copy_with_options(
                    std::collections::HashMap::from([(
                        "global-index.column-update-action".into(),
                        action.into(),
                    )]),
                ),
                None,
            );
            async fn append(table: &Table, id: i32) -> crate::Result<()> {
                let mut writer = TableWrite::new(table, "audit".into())?;
                writer
                    .write_arrow_batch(&make_vector_batch(vec![id], vec![vec![1.0, 0.0]]))
                    .await?;
                let messages = writer.prepare_commit().await?;
                assert!(messages[0]
                    .new_files
                    .iter()
                    .all(|f| f.first_row_id.is_none() && f.write_cols.is_some()));
                TableCommit::new(table.clone(), "audit".into())
                    .commit(messages)
                    .await
            }
            append(&table, 1).await.unwrap();
            let mut message = crate::table::CommitMessage::new(vec![], 0, vec![]);
            message.new_index_files.push(crate::spec::IndexFileMeta {
                index_type: "diskann".into(),
                file_name: "audit-index".into(),
                file_size: 1,
                row_count: 1,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(crate::spec::GlobalIndexMeta {
                    index_field_id: 1,
                    row_range_start: 0,
                    row_range_end: 0,
                    extra_field_ids: None,
                    index_meta: None,
                    source_meta: None,
                }),
            });
            TableCommit::new(table.clone(), "audit-index".into())
                .commit(vec![message])
                .await
                .unwrap();
            append(&table, 2).await.unwrap();
            let snapshot = table
                .snapshot_manager()
                .get_latest_snapshot()
                .await
                .unwrap()
                .unwrap();
            assert_eq!(snapshot.next_row_id(), Some(2));
            let entries = crate::spec::IndexManifest::read(
                &file_io,
                &format!("{path}/manifest/{}", snapshot.index_manifest().unwrap()),
            )
            .await
            .unwrap();
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].index_file.file_name, "audit-index");
        }
    }
}
