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

//! Key-value file writer for primary-key tables.
//!
//! Buffers data in memory, sorts by primary key on flush, and prepends
//! `_SEQUENCE_NUMBER` and `_VALUE_KIND` columns.
//!
//! Columnar files use thin-mode: `[_SEQUENCE_NUMBER, _VALUE_KIND, all_user_cols...]`.
//! Positional ROW files prepend duplicated `_KEY_*` columns, matching Java's
//! key-value file schema. Internal merge, index and statistics batches stay thin.
//!
//! Reference: [org.apache.paimon.io.KeyValueDataFileWriterImpl](https://github.com/apache/paimon/blob/release-1.3/paimon-core/src/main/java/org/apache/paimon/io/KeyValueDataFileWriterImpl.java)

use super::kv_data_file_writer::{KeyValueFileOptions, KeyValueRollingWriter};
use super::sparse_update::SparseUpdateMergeFunction;
use crate::arrow::arrow_fields_to_paimon;
use crate::io::FileIO;
use crate::resource::{MemoryReservation, ResourceContext};
use crate::spec::{
    AggregationConfig, CoreOptions, DataField, DataFileMeta, DataType, MergeEngine,
    PartialUpdateConfig, RowKind, TinyIntType, SEQUENCE_NUMBER_FIELD_NAME, VALUE_KIND_FIELD_ID,
    VALUE_KIND_FIELD_NAME,
};
use crate::table::data_file_index_writer::FileIndexOptions;
use crate::table::managed_blob_writer::ManagedBlobWriteState;
use crate::table::prepared_files::PreparedFiles;
use crate::table::sort_merge::{
    AggregateMergeFunction, BufferedBatch, FirstRowMergeFunction, MergeFunction, MergeResult,
    MergeRow, PartialUpdateMergeFunction,
};
use crate::Result;
use arrow_array::{Array, BooleanArray, Int64Array, Int8Array, RecordBatch, UInt32Array};
use arrow_ord::sort::{lexsort_to_indices, SortColumn, SortOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use std::collections::HashMap;
use std::sync::Arc;

mod sequence_group;
pub(super) use sequence_group::check_run_count;
use sequence_group::History;

/// Output row indices, one list per sorted run.
type SeparateRuns = Vec<Vec<u32>>;

/// Internal writer for primary-key tables that buffers data in memory,
/// sorts by primary key on flush, and prepends `_SEQUENCE_NUMBER` and `_VALUE_KIND` columns.
pub(crate) struct KeyValueFileWriter {
    paths: super::data_file_path_factory::DataFilePathFactory,
    file_io: FileIO,
    config: KeyValueWriteConfig,
    target_file_size: i64,
    target_file_row_num: i64,
    ignore_delete: bool,
    preserve_first_value_resets: bool,
    history: Option<Box<History>>,
    /// Next sequence number to assign (bucket-local, always auto-incremented).
    next_sequence_number: i64,
    /// Buffered batches (user schema).
    buffer: Vec<RecordBatch>,
    /// Approximate buffered bytes.
    buffer_bytes: usize,
    resources: Option<ResourceContext>,
    buffer_reservation: Option<MemoryReservation>,
    /// Completed file metadata.
    written_files: Vec<DataFileMeta>,
    /// Completed changelog file metadata.
    written_changelog_files: Vec<DataFileMeta>,
    managed_blob_writer: ManagedBlobWriteState,
}

/// Configuration for [`KeyValueFileWriter`], grouping file-location, schema,
/// and key/merge parameters.
pub(crate) struct KeyValueWriteConfig {
    pub table_name: String,
    pub table_options: HashMap<String, String>,
    pub table_location: String,
    pub partition_path: String,
    pub bucket: i32,
    pub schema_id: i64,
    pub file_compression: String,
    pub file_compression_zstd_level: i32,
    pub write_buffer_size: i64,
    pub file_format: String,
    pub data_file_prefix: String,
    pub input_changelog: bool,
    pub changelog_file_prefix: String,
    pub changelog_file_compression: String,
    pub changelog_file_format: String,
    /// Full primary keys, including partition columns which must not be aggregated.
    pub primary_keys: Vec<String>,
    /// Trimmed primary key column indices in the user schema.
    pub primary_key_indices: Vec<usize>,
    /// Paimon DataTypes for each primary key column (same order as primary_key_indices).
    pub primary_key_types: Vec<DataType>,
    /// Logical value fields, used for footer statistics and to retain Paimon
    /// types when building the physical file schema.
    pub value_fields: Vec<DataField>,
    /// Sequence field column indices in the user schema (empty if not configured).
    pub sequence_field_indices: Vec<usize>,
    /// Merge engine for deduplication.
    pub merge_engine: MergeEngine,
    /// File indexes follow the sorted, merged data rows and never changelog rows.
    pub file_index_options: Option<Arc<FileIndexOptions>>,
}

impl KeyValueFileWriter {
    pub(crate) fn new(
        file_io: FileIO,
        config: KeyValueWriteConfig,
        next_sequence_number: i64,
    ) -> Result<Self> {
        let core_options = CoreOptions::new(&config.table_options);
        let target_file_size = core_options.target_file_size();
        let target_file_row_num = core_options.target_file_row_num()?;
        let ignore_delete =
            config.merge_engine == MergeEngine::PartialUpdate && core_options.ignore_delete();
        let preserve_first_value_resets = if config.merge_engine == MergeEngine::PartialUpdate {
            let partial_update = PartialUpdateConfig::new(&config.table_options);
            partial_update.validate_write_mode(true, &config.table_name)?;
            partial_update.has_first_value_resets(&config.value_fields, &config.primary_keys)?
        } else {
            false
        };

        if config.merge_engine == MergeEngine::Aggregation {
            AggregationConfig::new(&config.table_options)
                .validate_runtime_mode(true, &config.table_name)?;
        }

        let paths = super::data_file_path_factory::DataFilePathFactory::new(
            &config.table_location,
            &config.partition_path,
            config.bucket,
            &config.table_options,
        )?;
        let managed_blob_writer = ManagedBlobWriteState::new(
            &file_io,
            paths.bucket_path(),
            &config.data_file_prefix,
            &config.value_fields,
            &core_options,
        )?;

        Ok(Self {
            paths,
            file_io,
            config,
            target_file_size,
            target_file_row_num,
            ignore_delete,
            preserve_first_value_resets,
            history: None,
            next_sequence_number,
            buffer: Vec::new(),
            buffer_bytes: 0,
            resources: None,
            buffer_reservation: None,
            written_files: Vec::new(),
            written_changelog_files: Vec::new(),
            managed_blob_writer,
        })
    }

    pub(super) fn with_blob_uri_reader_factory(
        mut self,
        factory: Option<Arc<dyn crate::io::UriReaderFactory>>,
    ) -> Self {
        self.managed_blob_writer.set_uri_reader_factory(factory);
        self
    }

    fn file_options(&self, is_changelog: bool) -> KeyValueFileOptions<'_> {
        KeyValueFileOptions {
            file_io: &self.file_io,
            paths: &self.paths,
            table_options: &self.config.table_options,
            value_fields: &self.config.value_fields,
            primary_key_indices: &self.config.primary_key_indices,
            primary_key_types: &self.config.primary_key_types,
            schema_id: self.config.schema_id,
            file_format: if is_changelog {
                &self.config.changelog_file_format
            } else {
                &self.config.file_format
            },
            file_prefix: if is_changelog {
                &self.config.changelog_file_prefix
            } else {
                &self.config.data_file_prefix
            },
            file_compression: if is_changelog {
                &self.config.changelog_file_compression
            } else {
                &self.config.file_compression
            },
            file_compression_zstd_level: self.config.file_compression_zstd_level,
            write_buffer_size: self.config.write_buffer_size,
            level: 0,
            file_source: 0,
            is_changelog,
            index_options: self.config.file_index_options.as_deref(),
            managed_blob_enabled: self.managed_blob_writer.enabled(),
            resources: self.resources.as_ref(),
        }
    }

    pub(crate) fn with_resources(mut self, resources: Option<ResourceContext>) -> Self {
        self.buffer_reservation = resources.as_ref().map(ResourceContext::reservation);
        self.resources = resources;
        self
    }

    /// Buffer a RecordBatch. Flushes when buffer exceeds write_buffer_size.
    /// Sequence numbers are assigned per-bucket on flush, matching Java Paimon behavior.
    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        // Filter before byte accounting and buffering so ignored retracts do
        // not consume write-buffer memory or automatic sequence numbers.
        let batch = if self.ignore_delete {
            Self::filter_retract_rows(batch)?
        } else {
            batch.clone()
        };
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = self.managed_blob_writer.externalize(batch).await?;
        let batch_bytes: usize = batch
            .columns()
            .iter()
            .map(|c| c.get_buffer_memory_size())
            .sum();
        if let Some(reservation) = &mut self.buffer_reservation {
            reservation.try_grow(batch_bytes)?;
        }
        self.buffer.push(batch);
        self.buffer_bytes += batch_bytes;

        if self.buffer_bytes as i64 >= self.config.write_buffer_size {
            self.flush().await?;
        }
        Ok(())
    }

    /// Number of rows per chunk when writing sorted data to parquet.
    const FLUSH_CHUNK_ROWS: usize = 4096;

    /// Sort buffered data by primary key + sequence fields + auto-seq, deduplicate
    /// by merge engine, prepend _SEQUENCE_NUMBER/_VALUE_KIND, and write to a parquet file.
    ///
    /// Uses chunked writing: after sorting and dedup, data is materialized and written
    /// in small chunks so that only `combined`(1x) + one chunk lives in memory at a time.
    pub(crate) async fn flush(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        let batches = std::mem::take(&mut self.buffer);
        self.buffer_bytes = 0;
        let _buffer_reservation = self.buffer_reservation.take();
        self.buffer_reservation = self.resources.as_ref().map(ResourceContext::reservation);

        // Concatenate all buffered batches, then immediately free the originals.
        let user_schema = batches[0].schema();
        let combined =
            arrow_select::concat::concat_batches(&user_schema, &batches).map_err(|e| {
                crate::Error::DataInvalid {
                    message: format!("Failed to concat batches: {e}"),
                    source: None,
                }
            })?;
        drop(batches);

        let num_rows = combined.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        // Assign auto-incremented sequence numbers BEFORE sorting (arrival order).
        let start_seq = self.next_sequence_number;
        let end_seq = start_seq + num_rows as i64 - 1;
        self.next_sequence_number = end_seq + 1;
        let seq_array = Arc::new(Int64Array::from_iter_values(start_seq..=end_seq));

        // Sort by: primary key columns + sequence field columns + auto-increment seq.
        let mut sort_columns: Vec<SortColumn> = Vec::new();
        for &idx in &self.config.primary_key_indices {
            sort_columns.push(SortColumn {
                values: combined.column(idx).clone(),
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            });
        }
        let user_sequence_descending =
            !CoreOptions::new(&self.config.table_options).sequence_field_sort_order_is_ascending();
        for &idx in &self.config.sequence_field_indices {
            sort_columns.push(SortColumn {
                values: combined.column(idx).clone(),
                options: Some(SortOptions {
                    descending: user_sequence_descending,
                    nulls_first: true,
                }),
            });
        }
        sort_columns.push(SortColumn {
            values: seq_array.clone(),
            options: Some(SortOptions {
                descending: false,
                nulls_first: true,
            }),
        });
        let sorted_indices =
            lexsort_to_indices(&sort_columns, None).map_err(|e| crate::Error::DataInvalid {
                message: format!("Failed to sort by primary key: {e}"),
                source: None,
            })?;

        // After sorting by PK + configured user sequence + auto-seq, merge
        // each key group down to one row, mirroring Java's
        // MergeTreeWriter#flushWriteBuffer (the write buffer runs the merge
        // function before any file is written, so a flushed file never holds
        // two rows of one key):
        //   Deduplicate   → keep last row per key group (highest seq)
        //   FirstRow      → keep first row per key group (lowest seq)
        //   PartialUpdate → per column, keep the latest non-null value
        //   SparseUpdate  → per column, keep the latest supplied value
        //   Aggregation   → apply per-field aggregators in sequence order
        let (data_batch, data_seq, data_indices): (_, Arc<dyn Array>, _) = match self
            .config
            .merge_engine
        {
            MergeEngine::PartialUpdate => {
                let (merged, merged_seq, runs) = self
                    .merge_partial_update_rows(&combined, seq_array.as_ref(), &sorted_indices)
                    .await?;
                check_run_count(runs.len())?;
                if let Some(history) = &mut self.history {
                    history.reduced |= merged.num_rows() < num_rows;
                }
                let mut runs = runs.into_iter();
                let last = runs.next_back().map(UInt32Array::from).unwrap_or_else(|| {
                    UInt32Array::from_iter_values(0..u32::try_from(merged.num_rows()).unwrap())
                });
                for run in runs {
                    let files = self
                        .write_indexed_files(
                            &merged,
                            merged_seq.as_ref(),
                            &UInt32Array::from(run),
                            false,
                        )
                        .await?;
                    self.written_files.extend(files);
                }
                (merged, merged_seq, last)
            }
            MergeEngine::Aggregation => {
                let (merged, merged_seq) =
                    self.merge_aggregation_rows(&combined, seq_array.as_ref(), &sorted_indices)?;
                let identity =
                    UInt32Array::from_iter_values(0..u32::try_from(merged.num_rows()).unwrap());
                (merged, merged_seq, identity)
            }
            MergeEngine::SparseUpdate => {
                let (merged, merged_seq) =
                    self.merge_sparse_update_rows(&combined, &seq_array, &sorted_indices)?;
                let identity =
                    UInt32Array::from_iter_values(0..u32::try_from(merged.num_rows()).unwrap());
                (merged, Arc::new(merged_seq), identity)
            }
            MergeEngine::Deduplicate | MergeEngine::FirstRow => {
                let selected = self.select_flush_indices(&combined, &sorted_indices)?;
                (
                    combined.clone(),
                    seq_array.clone(),
                    UInt32Array::from(selected),
                )
            }
        };

        // Each flush owns independent format factories; rolled files share
        // format history only within that flush.
        let files = self
            .write_indexed_files(&data_batch, data_seq.as_ref(), &data_indices, false)
            .await?;
        self.written_files.extend(files);

        if self.config.input_changelog {
            let files = self
                .write_indexed_files(&combined, seq_array.as_ref(), &sorted_indices, true)
                .await?;
            self.written_changelog_files.extend(files);
        }
        Ok(())
    }

    fn filter_retract_rows(batch: &RecordBatch) -> Result<RecordBatch> {
        let Some(vk_idx) = batch
            .schema()
            .fields()
            .iter()
            .position(|field| field.name() == VALUE_KIND_FIELD_NAME)
        else {
            return Ok(batch.clone());
        };
        let value_kinds = batch
            .column(vk_idx)
            .as_any()
            .downcast_ref::<Int8Array>()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "_VALUE_KIND column must be Int8".to_string(),
                source: None,
            })?;
        let keep = BooleanArray::from(
            (0..batch.num_rows())
                .map(|row| {
                    let value = if value_kinds.is_null(row) {
                        RowKind::Insert.to_value()
                    } else {
                        value_kinds.value(row)
                    };
                    RowKind::from_value(value).map(|kind| kind.is_add())
                })
                .collect::<Result<Vec<_>>>()?,
        );

        arrow_select::filter::filter_record_batch(batch, &keep).map_err(|e| {
            crate::Error::DataInvalid {
                message: format!("Failed to filter ignored retract rows: {e}"),
                source: None,
            }
        })
    }

    /// Materialize sorted selections into thin KV chunks. Physical file metadata,
    /// rolling, format encoding, indexes and cleanup are owned by KeyValueRollingWriter.
    async fn write_indexed_files(
        &self,
        batch: &RecordBatch,
        seq_array: &dyn Array,
        indices: &UInt32Array,
        is_changelog: bool,
    ) -> Result<Vec<DataFileMeta>> {
        let physical_schema = build_physical_schema(&batch.schema());
        let mut writer = KeyValueRollingWriter::new(
            self.file_options(is_changelog),
            self.target_file_size,
            self.target_file_row_num,
        )
        .with_first_file_ordinal(if is_changelog {
            self.written_changelog_files.len()
        } else {
            self.written_files.len()
        });
        let result = async {
            let vk_idx = batch
                .schema()
                .fields()
                .iter()
                .position(|f| f.name() == crate::spec::VALUE_KIND_FIELD_NAME);

            let mut chunk_start = 0;
            while chunk_start < indices.len() {
                let chunk_len = Self::FLUSH_CHUNK_ROWS
                    .min(writer.remaining_rows())
                    .min(indices.len() - chunk_start);
                let chunk_indices = indices.slice(chunk_start, chunk_len);

                let mut physical_columns: Vec<Arc<dyn Array>> = Vec::new();
                physical_columns.push(
                    arrow_select::take::take(seq_array, &chunk_indices, None).map_err(|e| {
                        crate::Error::DataInvalid {
                            message: format!("Failed to reorder sequence numbers: {e}"),
                            source: None,
                        }
                    })?,
                );

                match vk_idx {
                    Some(vk_idx) => {
                        physical_columns.push(
                            arrow_select::take::take(
                                batch.column(vk_idx).as_ref(),
                                &chunk_indices,
                                None,
                            )
                            .map_err(|e| {
                                crate::Error::DataInvalid {
                                    message: format!("Failed to reorder value kind column: {e}"),
                                    source: None,
                                }
                            })?,
                        );
                    }
                    None => {
                        physical_columns.push(Arc::new(Int8Array::from(vec![0i8; chunk_len])));
                    }
                }

                for idx in 0..batch.num_columns() {
                    if Some(idx) == vk_idx {
                        continue;
                    }
                    physical_columns.push(
                        arrow_select::take::take(batch.column(idx).as_ref(), &chunk_indices, None)
                            .map_err(|e| crate::Error::DataInvalid {
                                message: format!("Failed to reorder by sort indices: {e}"),
                                source: None,
                            })?,
                    );
                }

                let chunk_batch = RecordBatch::try_new(physical_schema.clone(), physical_columns)
                    .map_err(|e| crate::Error::DataInvalid {
                    message: format!("Failed to create physical batch: {e}"),
                    source: None,
                })?;
                writer.write(&chunk_batch).await?;
                chunk_start += chunk_len;
            }
            writer.prepare_commit().await
        }
        .await;
        if result.is_err() {
            writer.abort().await;
        }
        result
    }

    /// Select output row indices from sorted inputs according to merge engine.
    ///
    /// Input: `sorted_indices` ordered by PK + seq fields + auto-seq (all ascending).
    /// Output: row indices to write in sorted PK order.
    fn select_flush_indices(
        &self,
        batch: &RecordBatch,
        sorted_indices: &arrow_array::UInt32Array,
    ) -> Result<Vec<u32>> {
        match self.config.merge_engine {
            MergeEngine::Deduplicate | MergeEngine::FirstRow => {
                self.dedup_sorted_indices(batch, sorted_indices)
            }
            MergeEngine::PartialUpdate | MergeEngine::Aggregation | MergeEngine::SparseUpdate => {
                unreachable!("field-wise engines merge rows at flush")
            }
        }
    }

    fn merge_sparse_update_rows(
        &self,
        batch: &RecordBatch,
        sequences: &Int64Array,
        indices: &UInt32Array,
    ) -> Result<(RecordBatch, Int64Array)> {
        let schema = batch.schema();
        let kinds = batch
            .column_by_name(VALUE_KIND_FIELD_NAME)
            .and_then(|column| column.as_any().downcast_ref::<Int8Array>())
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "Sparse write requires _VALUE_KIND".into(),
                source: None,
            })?;
        let mut fields = self.config.value_fields.clone();
        fields.push(DataField::new(
            VALUE_KIND_FIELD_ID,
            VALUE_KIND_FIELD_NAME.into(),
            DataType::TinyInt(TinyIntType::new()),
        ));
        let columns = (0..batch.num_columns()).collect::<Vec<_>>();
        let buffers = [BufferedBatch::Source(batch.clone())];
        let merge = SparseUpdateMergeFunction::new(&fields, true);
        let keys = self.convert_key_rows(batch)?;
        let mut merged = MergedRows::default();
        let mut merged_sequences = Vec::new();
        let mut rows = Vec::new();
        for group in indices
            .values()
            .chunk_by(|&left, &right| keys.row(left as usize) == keys.row(right as usize))
        {
            if let &[index] = group {
                merged.keep(index as usize);
                merged_sequences.push(sequences.value(index as usize));
                continue;
            }
            rows.clear();
            rows.extend(group.iter().map(|&index| MergeRow {
                batch_idx: 0,
                row_idx: index as usize,
                sequence_number: sequences.value(index as usize),
                value_kind: kinds.value(index as usize),
                user_sequence: None,
            }));
            let MergeResult::MaterializedRow(row) =
                merge.merge(&rows, &buffers, &columns, &schema)?
            else {
                unreachable!("Sparse update of multiple rows always produces an INSERT");
            };
            merged.push(row);
            merged_sequences.push(rows.iter().map(|row| row.sequence_number).max().unwrap());
        }
        let batch = merged.finish(batch, &columns, &schema).map_err(|source| {
            crate::Error::DataInvalid {
                message: "Cannot assemble merged sparse update batch".into(),
                source: Some(Box::new(source)),
            }
        })?;
        Ok((batch, Int64Array::from(merged_sequences)))
    }

    fn merge_aggregation_rows(
        &self,
        batch: &RecordBatch,
        seq_array: &dyn Array,
        sorted_indices: &UInt32Array,
    ) -> Result<(RecordBatch, Arc<dyn Array>)> {
        let schema = batch.schema();
        let value_kind_idx = schema
            .fields()
            .iter()
            .position(|field| field.name() == VALUE_KIND_FIELD_NAME);
        let value_kinds = value_kind_idx
            .map(|idx| {
                batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: "_VALUE_KIND column must be Int8".into(),
                        source: None,
                    })
            })
            .transpose()?;
        let output_indices: Vec<_> = (0..batch.num_columns())
            .filter(|idx| Some(*idx) != value_kind_idx)
            .collect();
        let output_fields: Vec<_> = output_indices
            .iter()
            .map(|&idx| schema.field(idx).clone())
            .collect();
        let output_schema = Arc::new(ArrowSchema::new(output_fields.clone()));
        let sequence_fields: Vec<_> = self
            .config
            .sequence_field_indices
            .iter()
            .map(|&idx| schema.field(idx).name().clone())
            .collect();
        let merge = AggregateMergeFunction::new(
            &self.config.table_options,
            &self.config.table_name,
            &arrow_fields_to_paimon(&output_fields)?,
            &self.config.primary_keys,
            &sequence_fields,
        )?;
        let rows: Vec<_> = sorted_indices
            .values()
            .iter()
            .map(|&idx| MergeRow {
                batch_idx: 0,
                row_idx: idx as usize,
                // Ordering is already established by the write buffer's Arrow sort.
                sequence_number: 0,
                user_sequence: None,
                value_kind: value_kinds
                    .filter(|kinds| kinds.is_valid(idx as usize))
                    .map_or(0, |kinds| kinds.value(idx as usize)),
            })
            .collect();
        let key_rows = self.convert_key_rows(batch)?;
        let buffers = [BufferedBatch::Source(batch.clone())];
        let mut merged = MergedRows::default();
        let mut merged_kinds = Vec::new();
        let mut last_indices = Vec::new();
        let mut start = 0;
        while start < rows.len() {
            let mut end = start + 1;
            while end < rows.len()
                && key_rows.row(rows[end].row_idx) == key_rows.row(rows[start].row_idx)
            {
                end += 1;
            }
            if end - start == 1 {
                merged.keep(rows[start].row_idx);
                merged_kinds.push(rows[start].value_kind);
            } else {
                let group = rows[start..end].iter().collect::<Vec<_>>();
                let (row, delete) =
                    merge.merge_ordered(&group, &buffers, &output_indices, &output_schema)?;
                merged.push(row);
                merged_kinds.push(if delete {
                    RowKind::Delete as i8
                } else {
                    RowKind::Insert as i8
                });
            }
            // Java retains the last row in sequence-field order, which need not
            // have the largest arrival sequence number.
            last_indices.push(sorted_indices.value(end - 1));
            start = end;
        }
        let arrow_error = |e: arrow_schema::ArrowError| crate::Error::DataInvalid {
            message: format!("Failed to build merged aggregation batch: {e}"),
            source: Some(Box::new(e)),
        };
        let merged = merged
            .finish(batch, &output_indices, &output_schema)
            .map_err(arrow_error)?;
        let merged = if let Some(idx) = value_kind_idx {
            let mut columns = merged.columns().to_vec();
            columns.insert(idx, Arc::new(Int8Array::from(merged_kinds)));
            RecordBatch::try_new(schema, columns).map_err(arrow_error)?
        } else {
            merged
        };
        let merged_seq =
            arrow_select::take::take(seq_array, &UInt32Array::from(last_indices), None)
                .map_err(arrow_error)?;
        Ok((merged, merged_seq))
    }

    /// Merge each independently reducible range. Each run contains at most
    /// one row per key, including when the physical writer rolls files.
    async fn merge_partial_update_rows(
        &mut self,
        batch: &RecordBatch,
        seq_array: &Int64Array,
        sorted_indices: &UInt32Array,
    ) -> Result<(RecordBatch, Arc<dyn Array>, SeparateRuns)> {
        let schema = batch.schema();
        let value_kind_idx = schema
            .fields()
            .iter()
            .position(|field| field.name() == VALUE_KIND_FIELD_NAME);
        let value_kinds = value_kind_idx
            .map(|idx| {
                batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: "_VALUE_KIND column must be Int8".into(),
                        source: None,
                    })
            })
            .transpose()?;
        let output_indices: Vec<_> = (0..batch.num_columns())
            .filter(|idx| Some(*idx) != value_kind_idx)
            .collect();
        let output_fields: Vec<_> = output_indices
            .iter()
            .map(|&idx| schema.field(idx).clone())
            .collect();
        let output_schema = Arc::new(ArrowSchema::new(output_fields.clone()));
        let merge = PartialUpdateMergeFunction::new_with_schema(
            &self.config.table_options,
            &self.config.table_name,
            &self.config.value_fields,
            &arrow_fields_to_paimon(&output_fields)?,
            &self.config.primary_keys,
        )?;
        let rows: Vec<_> = sorted_indices
            .values()
            .iter()
            .enumerate()
            .map(|(sorted_rank, &idx)| MergeRow {
                batch_idx: 0,
                row_idx: idx as usize,
                // The write buffer has already sorted by user sequence and
                // arrival sequence. Preserve that order when the shared merge
                // function sorts MergeRows again.
                sequence_number: sorted_rank as i64,
                user_sequence: None,
                value_kind: value_kinds
                    .filter(|kinds| kinds.is_valid(idx as usize))
                    .map_or(0, |kinds| kinds.value(idx as usize)),
            })
            .collect();
        let key_rows = self.convert_key_rows(batch)?;
        let plan = self
            .plan_first_values(batch, &rows, &key_rows, seq_array.value(0))
            .await?;
        let buffers = [BufferedBatch::Source(batch.clone())];
        let mut merged = MergedRows::default();
        let mut merged_kinds = Vec::new();
        let mut last_indices = Vec::new();
        let mut runs = SeparateRuns::new();
        let mut last_run = Vec::new();
        let mut start = 0;
        while start < rows.len() {
            let mut end = start + 1;
            while end < rows.len()
                && key_rows.row(rows[end].row_idx) == key_rows.row(rows[start].row_idx)
            {
                end += 1;
            }
            let whole = start..end;
            let ranges = if let Some(ranges) = plan.get(&start) {
                // Validate retractions even when the rows are written separately.
                merge.merge(&rows[start..end], &buffers, &output_indices, &output_schema)?;
                ranges.as_slice()
            } else {
                std::slice::from_ref(&whole)
            };
            for (run, range) in ranges.iter().enumerate() {
                let group = &rows[range.clone()];
                if let [row] = group {
                    merged.keep(row.row_idx);
                    merged_kinds.push(row.value_kind);
                } else {
                    match merge.merge(group, &buffers, &output_indices, &output_schema)? {
                        MergeResult::MaterializedRow(row) => {
                            merged.push(row);
                            merged_kinds.push(RowKind::Insert as i8);
                        }
                        MergeResult::MaterializedRetractRow(row, kind) => {
                            merged.push(row);
                            merged_kinds.push(kind as i8);
                        }
                        MergeResult::Omit => continue,
                        MergeResult::SourceRow { .. } => {
                            unreachable!("multi-row partial updates are materialized")
                        }
                    }
                }
                if !plan.is_empty() {
                    let index = last_indices.len() as u32;
                    if run + 1 == ranges.len() {
                        last_run.push(index);
                    } else {
                        if runs.len() == run {
                            runs.push(Vec::new());
                        }
                        runs[run].push(index);
                    }
                }
                last_indices.push(sorted_indices.value(range.end - 1));
            }
            start = end;
        }
        if !last_run.is_empty() {
            runs.push(last_run);
        }
        let arrow_error = |e: arrow_schema::ArrowError| crate::Error::DataInvalid {
            message: format!("Failed to build merged partial-update batch: {e}"),
            source: Some(Box::new(e)),
        };
        let merged = merged
            .finish(batch, &output_indices, &output_schema)
            .map_err(arrow_error)?;
        let merged = if let Some(idx) = value_kind_idx {
            let mut columns = merged.columns().to_vec();
            columns.insert(idx, Arc::new(Int8Array::from(merged_kinds)));
            RecordBatch::try_new(schema, columns).map_err(arrow_error)?
        } else {
            merged
        };
        let merged_seq =
            arrow_select::take::take(seq_array, &UInt32Array::from(last_indices), None)
                .map_err(arrow_error)?;
        Ok((merged, merged_seq, runs))
    }

    /// Convert the primary-key columns into arrow-row `Rows` so same-key rows
    /// can be compared cheaply.
    fn convert_key_rows(&self, batch: &RecordBatch) -> Result<arrow_row::Rows> {
        let sort_fields: Vec<SortField> = self
            .config
            .primary_key_indices
            .iter()
            .map(|&idx| SortField::new(batch.schema().field(idx).data_type().clone()))
            .collect();
        let converter =
            RowConverter::new(sort_fields).map_err(|e| crate::Error::UnexpectedError {
                message: format!("Failed to create RowConverter for key grouping: {e}"),
                source: Some(Box::new(e)),
            })?;
        let key_columns: Vec<Arc<dyn arrow_array::Array>> = self
            .config
            .primary_key_indices
            .iter()
            .map(|&idx| batch.column(idx).clone())
            .collect();
        converter
            .convert_columns(&key_columns)
            .map_err(|e| crate::Error::UnexpectedError {
                message: format!("Failed to convert key columns for key grouping: {e}"),
                source: Some(Box::new(e)),
            })
    }

    /// Deduplicate sorted indices by primary key for Deduplicate / FirstRow engines.
    ///
    /// Input: `sorted_indices` ordered by PK + seq fields + auto-seq (all ascending).
    /// Output: a Vec<u32> of original row indices to keep, in sorted PK order.
    fn dedup_sorted_indices(
        &self,
        batch: &RecordBatch,
        sorted_indices: &arrow_array::UInt32Array,
    ) -> Result<Vec<u32>> {
        if sorted_indices.is_empty() {
            return Ok(Vec::new());
        }

        let schema = batch.schema();
        let value_kinds = if self.config.merge_engine == MergeEngine::FirstRow {
            batch
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .map(|column| {
                    column.as_any().downcast_ref::<Int8Array>().ok_or_else(|| {
                        crate::Error::DataInvalid {
                            message: "_VALUE_KIND column must be Int8".into(),
                            source: None,
                        }
                    })
                })
                .transpose()?
        } else {
            None
        };
        let first_row_merge = FirstRowMergeFunction {
            ignore_delete: CoreOptions::new(&self.config.table_options).ignore_delete(),
        };
        let key_rows = self.convert_key_rows(batch)?;
        let mut result = Vec::with_capacity(sorted_indices.len());
        let mut start = 0;
        while start < sorted_indices.len() {
            let first = sorted_indices.value(start);
            let mut end = start + 1;
            while end < sorted_indices.len()
                && key_rows.row(first as usize) == key_rows.row(sorted_indices.value(end) as usize)
            {
                end += 1;
            }
            match self.config.merge_engine {
                MergeEngine::Deduplicate => result.push(sorted_indices.value(end - 1)),
                // Java's ReducerMergeFunctionWrapper bypasses the merge function
                // for singleton groups. Insert-only batches need no kind validation.
                MergeEngine::FirstRow if end - start == 1 || value_kinds.is_none() => {
                    result.push(first);
                }
                MergeEngine::FirstRow => {
                    let kinds = value_kinds.unwrap();
                    let rows = sorted_indices.values()[start..end]
                        .iter()
                        .map(|&idx| MergeRow {
                            batch_idx: 0,
                            row_idx: idx as usize,
                            // Keep the established user-sequence and arrival order.
                            sequence_number: 0,
                            user_sequence: None,
                            value_kind: if kinds.is_null(idx as usize) {
                                RowKind::Insert as i8
                            } else {
                                kinds.value(idx as usize)
                            },
                        })
                        .collect::<Vec<_>>();
                    // First-row returns a source index without reading/materializing values.
                    match first_row_merge.merge(&rows, &[], &[], &schema)? {
                        MergeResult::SourceRow { row_idx, .. } => result.push(row_idx as u32),
                        MergeResult::Omit => {}
                        MergeResult::MaterializedRow(_)
                        | MergeResult::MaterializedRetractRow(..) => {
                            unreachable!("first-row merge must return an input row")
                        }
                    }
                }
                MergeEngine::PartialUpdate
                | MergeEngine::Aggregation
                | MergeEngine::SparseUpdate => unreachable!(
                    "{:?} should use select_flush_indices and skip dedup",
                    self.config.merge_engine
                ),
            }
            start = end;
        }
        Ok(result)
    }

    pub(crate) async fn abort(&mut self) {
        self.buffer.clear();
        self.buffer_bytes = 0;
        if let Some(reservation) = &mut self.buffer_reservation {
            let _ = reservation.try_resize(0);
        }
        let bucket_path = self.paths.bucket_path();
        for file in self
            .written_files
            .drain(..)
            .chain(self.written_changelog_files.drain(..))
        {
            for path in file.collect_files(bucket_path) {
                let _ = self.file_io.delete_file(&path).await;
            }
        }
        self.managed_blob_writer.abort().await;
    }

    /// Flush remaining buffer and return all written file metadata.
    pub(crate) async fn prepare_commit(&mut self) -> Result<PreparedFiles> {
        self.flush().await?;
        let check_from_snapshot = self
            .history
            .as_mut()
            .and_then(|history| history.prepare(&self.written_files, self.next_sequence_number));
        self.managed_blob_writer.prepare_commit().await?;
        Ok(PreparedFiles {
            check_from_snapshot,
            data_files: std::mem::take(&mut self.written_files),
            changelog_files: std::mem::take(&mut self.written_changelog_files),
        })
    }
}

/// Build the physical schema: [_SEQUENCE_NUMBER, _VALUE_KIND, user_cols (excluding _VALUE_KIND)...]
pub(crate) fn build_physical_schema(user_schema: &ArrowSchema) -> Arc<ArrowSchema> {
    let mut physical_fields: Vec<Arc<ArrowField>> = Vec::new();
    physical_fields.push(Arc::new(ArrowField::new(
        SEQUENCE_NUMBER_FIELD_NAME,
        ArrowDataType::Int64,
        false,
    )));
    physical_fields.push(Arc::new(ArrowField::new(
        VALUE_KIND_FIELD_NAME,
        ArrowDataType::Int8,
        false,
    )));
    for field in user_schema.fields().iter() {
        if field.name() != VALUE_KIND_FIELD_NAME {
            physical_fields.push(field.clone());
        }
    }
    Arc::new(ArrowSchema::new(physical_fields))
}

/// Rows of a flushed key-value buffer after merging: a lone version of a key is
/// picked from the sorted buffer as is, the way Java's reducer wrapper keeps a
/// one-row key group byte-for-byte (a lone retract keeps its kind and payload
/// instead of being aggregated against an empty state). A merged key adds its
/// one-row result. The output is assembled once, in pick order.
#[derive(Default)]
struct MergedRows {
    /// `(0, row)` picks buffer row `row`; `(i, 0)` picks `materialized[i - 1]`.
    picks: Vec<(usize, usize)>,
    materialized: Vec<RecordBatch>,
}

impl MergedRows {
    fn keep(&mut self, row: usize) {
        self.picks.push((0, row));
    }

    fn push(&mut self, row: RecordBatch) {
        self.materialized.push(row);
        self.picks.push((self.materialized.len(), 0));
    }

    fn finish(
        self,
        batch: &RecordBatch,
        output_indices: &[usize],
        output_schema: &Arc<ArrowSchema>,
    ) -> std::result::Result<RecordBatch, arrow_schema::ArrowError> {
        if self.picks.is_empty() {
            return Ok(RecordBatch::new_empty(output_schema.clone()));
        }
        let columns = if self.materialized.is_empty() {
            let rows = UInt32Array::from_iter_values(self.picks.iter().map(|&(_, row)| row as u32));
            output_indices
                .iter()
                .map(|&index| arrow_select::take::take(batch.column(index).as_ref(), &rows, None))
                .collect::<std::result::Result<Vec<_>, _>>()?
        } else {
            output_indices
                .iter()
                .enumerate()
                .map(|(column, &index)| {
                    let mut sources: Vec<&dyn Array> =
                        Vec::with_capacity(self.materialized.len() + 1);
                    sources.push(batch.column(index).as_ref());
                    sources.extend(
                        self.materialized
                            .iter()
                            .map(|row| row.column(column).as_ref()),
                    );
                    arrow_select::interleave::interleave(&sources, &self.picks)
                })
                .collect::<std::result::Result<Vec<_>, _>>()?
        };
        RecordBatch::try_new(output_schema.clone(), columns)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;
    use crate::spec::{
        BigIntType, IntType, TinyIntType, KEY_FIELD_ID_START, SEQUENCE_NUMBER_FIELD_ID,
        VALUE_KIND_FIELD_ID,
    };
    use arrow_array::{Int32Array, RecordBatchReader, StringArray, UInt32Array};
    use std::collections::HashMap;

    fn test_write_config(merge_engine: MergeEngine) -> KeyValueWriteConfig {
        let mut table_options = HashMap::new();
        match merge_engine {
            MergeEngine::PartialUpdate => {
                table_options.insert("merge-engine".to_string(), "partial-update".to_string());
            }
            MergeEngine::Aggregation => {
                table_options.insert("merge-engine".to_string(), "aggregation".to_string());
            }
            MergeEngine::SparseUpdate => {
                table_options.insert("merge-engine".to_string(), "sparse-update".to_string());
            }
            MergeEngine::Deduplicate | MergeEngine::FirstRow => {}
        }

        KeyValueWriteConfig {
            table_name: "default.test_table".to_string(),
            table_options,
            table_location: "memory:/kv-test".to_string(),
            partition_path: String::new(),
            bucket: 0,
            schema_id: 0,
            file_compression: "none".to_string(),
            file_compression_zstd_level: 0,
            write_buffer_size: 1024,
            file_format: "parquet".to_string(),
            data_file_prefix: "data-".to_string(),
            input_changelog: false,
            changelog_file_prefix: "changelog-".to_string(),
            changelog_file_compression: "none".to_string(),
            changelog_file_format: "parquet".to_string(),
            primary_keys: vec!["id".into()],
            primary_key_indices: vec![0],
            primary_key_types: vec![DataType::Int(IntType::new())],
            value_fields: vec![
                DataField::new(0, "id".into(), DataType::Int(IntType::new())),
                DataField::new(
                    1,
                    "seq".into(),
                    DataType::BigInt(crate::spec::BigIntType::new()),
                ),
                DataField::new(2, "value".into(), DataType::Int(IntType::new())),
            ],
            sequence_field_indices: vec![1],
            merge_engine,
            file_index_options: None,
        }
    }

    fn first_row_writer() -> KeyValueFileWriter {
        KeyValueFileWriter::new(
            FileIOBuilder::new("memory").build().unwrap(),
            test_write_config(MergeEngine::FirstRow),
            0,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn empty_indexed_output_creates_no_files() {
        let io = FileIOBuilder::new("memory").build().unwrap();
        let writer =
            KeyValueFileWriter::new(io.clone(), test_write_config(MergeEngine::Deduplicate), 0)
                .unwrap();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![1])) as Arc<dyn Array>),
            (
                "seq",
                Arc::new(Int64Array::from(vec![10])) as Arc<dyn Array>,
            ),
            (
                "value",
                Arc::new(Int32Array::from(vec![20])) as Arc<dyn Array>,
            ),
        ])
        .unwrap();
        for is_changelog in [false, true] {
            let files = writer
                .write_indexed_files(
                    &batch,
                    &Int64Array::from(vec![0]),
                    &UInt32Array::from(Vec::<u32>::new()),
                    is_changelog,
                )
                .await
                .unwrap();
            assert!(files.is_empty());
        }
        assert!(io
            .list_status(writer.paths.bucket_path())
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn remaining_rows_tracks_partial_writes_and_rolls() {
        let writer = first_row_writer();
        let mut rolling = KeyValueRollingWriter::new(writer.file_options(false), i64::MAX, 3);
        let batch = RecordBatch::try_from_iter([
            (
                SEQUENCE_NUMBER_FIELD_NAME,
                Arc::new(Int64Array::from(vec![0, 1, 2, 3])) as Arc<dyn Array>,
            ),
            (
                VALUE_KIND_FIELD_NAME,
                Arc::new(Int8Array::from(vec![0; 4])) as Arc<dyn Array>,
            ),
            (
                "id",
                Arc::new(Int32Array::from(vec![1, 2, 3, 4])) as Arc<dyn Array>,
            ),
            (
                "seq",
                Arc::new(Int64Array::from(vec![10; 4])) as Arc<dyn Array>,
            ),
            (
                "value",
                Arc::new(Int32Array::from(vec![20; 4])) as Arc<dyn Array>,
            ),
        ])
        .unwrap();
        assert_eq!(rolling.remaining_rows(), 3);
        rolling.write(&batch.slice(0, 2)).await.unwrap();
        assert_eq!(rolling.remaining_rows(), 1);
        rolling.write(&batch.slice(2, 1)).await.unwrap();
        assert_eq!(rolling.remaining_rows(), 3);
        rolling.write(&batch.slice(3, 1)).await.unwrap();
        assert_eq!(rolling.remaining_rows(), 2);
        let files = rolling.prepare_commit().await.unwrap();
        assert_eq!(rolling.remaining_rows(), 3);
        assert_eq!(
            files.iter().map(|file| file.row_count).collect::<Vec<_>>(),
            vec![3, 1]
        );
    }

    #[tokio::test]
    async fn target_file_row_num_rolls_data_and_changelog_with_local_metadata() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("seq", ArrowDataType::Int64, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![5, 1, 4, 2, 3])),
                Arc::new(Int64Array::from(vec![50, 10, 40, 20, 30])),
                Arc::new(Int32Array::from(vec![50, 10, 40, 20, 30])),
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::Deduplicate);
        config.input_changelog = true;
        config.write_buffer_size = i64::MAX;
        config
            .table_options
            .insert("target-file-row-num".into(), "2".into());
        let mut writer =
            KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                .unwrap();
        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();

        for files in [&prepared.data_files, &prepared.changelog_files] {
            assert_eq!(
                files.iter().map(|file| file.row_count).collect::<Vec<_>>(),
                vec![2, 2, 1]
            );
            assert_eq!(
                files
                    .iter()
                    .map(|file| (file.min_sequence_number, file.max_sequence_number))
                    .collect::<Vec<_>>(),
                vec![(1, 3), (2, 4), (0, 0)]
            );
        }
    }

    #[tokio::test]
    async fn target_file_size_rolls_flush_data_and_changelog() {
        let rows = KeyValueFileWriter::FLUSH_CHUNK_ROWS * 2 + 1;
        let batch = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int32Array::from_iter_values((0..rows as i32).rev())) as Arc<dyn Array>,
            ),
            (
                "seq",
                Arc::new(Int64Array::from_iter_values(0..rows as i64)) as Arc<dyn Array>,
            ),
            (
                "value",
                Arc::new(Int32Array::from_iter_values(0..rows as i32)) as Arc<dyn Array>,
            ),
        ])
        .unwrap();
        let mut config = test_write_config(MergeEngine::Deduplicate);
        config.input_changelog = true;
        config.write_buffer_size = i64::MAX;
        config
            .table_options
            .insert("target-file-size".into(), "1b".into());
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut writer = KeyValueFileWriter::new(io.clone(), config, 0).unwrap();
        for _ in 0..2 {
            writer.write(&batch).await.unwrap();
            writer.flush().await.unwrap();
        }
        let prepared = writer.prepare_commit().await.unwrap();
        for files in [&prepared.data_files, &prepared.changelog_files] {
            assert_eq!(
                files.iter().map(|file| file.row_count).collect::<Vec<_>>(),
                vec![4096, 4096, 1, 4096, 4096, 1]
            );
            let mut ids = Vec::new();
            for (ordinal, file) in files.iter().enumerate() {
                assert!(file.file_name.ends_with(&format!("-{ordinal}.parquet")));
                let stored = read_kv_file(&io, file).await;
                assert_eq!(stored.num_rows() as i64, file.row_count);
                ids.extend(
                    stored
                        .column_by_name("id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .values()
                        .iter()
                        .copied(),
                );
            }
            assert_eq!(
                ids,
                (0..rows as i32).cycle().take(rows * 2).collect::<Vec<_>>()
            );
        }
    }

    #[tokio::test]
    async fn row_key_prefix_is_applied_independently_to_data_and_changelog() {
        use crate::arrow::format::create_format_reader;
        use crate::arrow::{build_target_arrow_schema, variant_arrow_type};
        use crate::spec::{BinaryRow, VariantType};
        use crate::variant::GenericVariant;
        use arrow_array::{BinaryArray, StructArray};
        use arrow_buffer::NullBuffer;
        use futures::TryStreamExt;

        for (data_format, changelog_format) in
            [("row", "row"), ("row", "parquet"), ("parquet", "row")]
        {
            let io = FileIOBuilder::new("memory").build().unwrap();
            let mut config = test_write_config(MergeEngine::Deduplicate);
            config.file_format = data_format.into();
            config.changelog_file_format = changelog_format.into();
            config.input_changelog = true;
            config.write_buffer_size = i64::MAX;
            // The full PK includes the partition column, but only the trimmed
            // `id` key belongs in the physical key prefix.
            config.primary_keys.push("seq".into());
            config.value_fields[2] =
                DataField::new(2, "value".into(), DataType::Variant(VariantType::new()));
            let value_fields = config.value_fields.clone();
            let variants = [Some("[1,2]"), Some("null"), Some(r#"{"x":7}"#), None]
                .into_iter()
                .map(|json| json.map(|json| GenericVariant::parse_json(json).unwrap()))
                .collect::<Vec<_>>();
            let ArrowDataType::Struct(children) = variant_arrow_type() else {
                unreachable!()
            };
            let values = StructArray::new(
                children,
                vec![
                    Arc::new(BinaryArray::from_iter_values(variants.iter().map(
                        |value| value.as_ref().map_or(&[][..], GenericVariant::value),
                    ))),
                    Arc::new(BinaryArray::from_iter_values(variants.iter().map(
                        |value| value.as_ref().map_or(&[][..], GenericVariant::metadata),
                    ))),
                ],
                Some(NullBuffer::from(
                    variants.iter().map(Option::is_some).collect::<Vec<_>>(),
                )),
            );
            let batch = RecordBatch::try_new(
                build_target_arrow_schema(&value_fields).unwrap(),
                vec![
                    Arc::new(Int32Array::from(vec![3, 2, 1, 4])),
                    Arc::new(Int64Array::from(vec![7; 4])),
                    Arc::new(values),
                ],
            )
            .unwrap();
            let mut writer = KeyValueFileWriter::new(io.clone(), config, 0).unwrap();
            writer.write(&batch).await.unwrap();
            let prepared = writer.prepare_commit().await.unwrap();
            for (files, format) in [
                (&prepared.data_files, data_format),
                (&prepared.changelog_files, changelog_format),
            ] {
                assert_eq!(files.len(), 1);
                let file = &files[0];
                let path = file.data_file_path(writer.paths.bucket_path());
                let mut physical = vec![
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
                ];
                physical.extend(value_fields.clone());
                if format == "row" {
                    physical.insert(
                        0,
                        value_fields[0]
                            .clone()
                            .with_name("_KEY_id".into())
                            .with_id(KEY_FIELD_ID_START),
                    );
                    let bytes = io.new_input(&path).unwrap().read().await.unwrap();
                    assert_eq!(bytes[bytes.len() - 8], 1);
                } else {
                    // Dense Parquet stats omit Variant values and identify the
                    // remaining logical columns, independently of KV metadata.
                    assert_eq!(file.value_stats_cols, Some(vec!["id".into(), "seq".into()]));
                    assert_eq!(file.value_stats.null_counts(), &vec![Some(0), Some(0)]);
                }
                assert_eq!(file.key_stats.null_counts().len(), 1);
                let min = BinaryRow::from_serialized_bytes(&file.min_key).unwrap();
                let max = BinaryRow::from_serialized_bytes(&file.max_key).unwrap();
                assert_eq!(min.get_int(0).unwrap(), 1);
                assert_eq!(max.get_int(0).unwrap(), 4);

                let input = io.new_input(&path).unwrap();
                let batches = create_format_reader(&path, false, &physical)
                    .unwrap()
                    .read_batch_stream(
                        Box::new(input.reader().await.unwrap()),
                        file.file_size as u64,
                        &physical,
                        None,
                        None,
                        None,
                    )
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap();
                assert_eq!(batches.len(), 1);
                let stored = &batches[0];
                assert_eq!(stored.num_columns(), if format == "row" { 6 } else { 5 });
                if format == "row" {
                    assert_eq!(
                        stored.column_by_name("_KEY_id").unwrap().to_data(),
                        stored.column_by_name("id").unwrap().to_data(),
                    );
                    assert!(stored.column_by_name("_KEY_seq").is_none());
                }
                let values = stored
                    .column_by_name("value")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap();
                let value_bytes = values
                    .column(0)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                let metadata = values
                    .column(1)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                for (row, original) in [2, 1, 0, 3].into_iter().enumerate() {
                    if let Some(expected) = &variants[original] {
                        assert!(values.is_valid(row));
                        assert_eq!(value_bytes.value(row), expected.value());
                        assert_eq!(metadata.value(row), expected.metadata());
                    } else {
                        assert!(values.is_null(row));
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn variant_noop_plans_preserve_pk_schema_and_changelog() {
        use crate::arrow::{build_target_arrow_schema, variant_arrow_type};
        use crate::spec::VariantType;
        use crate::variant::GenericVariant;
        use arrow_array::{BinaryArray, StructArray};

        for mode in ["per-file", "adaptive", "configured"] {
            for json in [["null", "null"], ["1", "\"text\""]] {
                let io = FileIOBuilder::new("memory").build().unwrap();
                let mut config = test_write_config(MergeEngine::Deduplicate);
                config.input_changelog = true;
                config.write_buffer_size = i64::MAX;
                config.value_fields[2] =
                    DataField::new(2, "value".into(), DataType::Variant(VariantType::new()));
                config
                    .table_options
                    .insert("variant.inferShreddingSchema".into(), "true".into());
                if mode == "configured" {
                    config.table_options.insert(
                        "variant.shreddingSchema".into(),
                        r#"{"type":"ROW","fields":[]}"#.into(),
                    );
                } else {
                    config
                        .table_options
                        .insert("variant.shredding.inferenceMode".into(), mode.into());
                }
                let variants = json
                    .iter()
                    .map(|value| GenericVariant::parse_json(value).unwrap())
                    .collect::<Vec<_>>();
                let ArrowDataType::Struct(fields) = variant_arrow_type() else {
                    unreachable!()
                };
                let values = StructArray::new(
                    fields,
                    vec![
                        Arc::new(BinaryArray::from_iter_values(
                            variants.iter().map(GenericVariant::value),
                        )),
                        Arc::new(BinaryArray::from_iter_values(
                            variants.iter().map(GenericVariant::metadata),
                        )),
                    ],
                    None,
                );
                let batch = RecordBatch::try_new(
                    build_target_arrow_schema(&config.value_fields).unwrap(),
                    vec![
                        Arc::new(Int32Array::from(vec![1, 2])),
                        Arc::new(Int64Array::from(vec![10, 20])),
                        Arc::new(values),
                    ],
                )
                .unwrap();
                let mut writer = KeyValueFileWriter::new(io.clone(), config, 0).unwrap();
                writer.write(&batch).await.unwrap();
                let prepared = writer.prepare_commit().await.unwrap();
                for files in [&prepared.data_files, &prepared.changelog_files] {
                    assert_eq!(files.len(), 1);
                    let physical = read_kv_file(&io, &files[0]).await;
                    assert!(!physical
                        .schema()
                        .field_with_name(SEQUENCE_NUMBER_FIELD_NAME)
                        .unwrap()
                        .is_nullable());
                    assert!(!physical
                        .schema()
                        .field_with_name(VALUE_KIND_FIELD_NAME)
                        .unwrap()
                        .is_nullable());
                    let array = physical
                        .column_by_name("value")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .unwrap();
                    assert!(array.column_by_name("typed_value").is_none());
                    let bytes = array
                        .column_by_name("value")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .unwrap();
                    for (row, variant) in variants.iter().enumerate() {
                        assert_eq!(bytes.value(row), variant.value());
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_pk_value_stats_use_emitted_rows_and_logical_columns() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("seq", ArrowDataType::Int64, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 1])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(Int32Array::from(vec![Some(100), None, Some(300)])),
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::Deduplicate);
        config.input_changelog = true;
        config.write_buffer_size = i64::MAX;
        config
            .table_options
            .insert("metadata.stats-dense-store".to_string(), "true".to_string());
        let mut writer =
            KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                .unwrap();
        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();

        let data = &prepared.data_files[0];
        assert_eq!(data.row_count, 2);
        assert_eq!(data.value_stats_cols, None);
        assert_eq!(
            data.value_stats.null_counts(),
            &vec![Some(0), Some(0), Some(1)]
        );
        let min =
            crate::spec::BinaryRow::from_serialized_bytes(data.value_stats.min_values()).unwrap();
        let max =
            crate::spec::BinaryRow::from_serialized_bytes(data.value_stats.max_values()).unwrap();
        assert_eq!(min.arity(), 3);
        assert_eq!(min.get_int(0).unwrap(), 1);
        assert_eq!(max.get_int(0).unwrap(), 2);
        assert_eq!(min.get_long(1).unwrap(), 20);
        assert_eq!(max.get_long(1).unwrap(), 30);
        assert_eq!(min.get_int(2).unwrap(), 300);
        assert_eq!(max.get_int(2).unwrap(), 300);

        let changelog = &prepared.changelog_files[0];
        assert_eq!(changelog.row_count, 3);
        assert_eq!(
            changelog.value_stats.null_counts(),
            &vec![Some(0), Some(0), Some(1)]
        );
        let min = crate::spec::BinaryRow::from_serialized_bytes(changelog.value_stats.min_values())
            .unwrap();
        assert_eq!(min.get_int(2).unwrap(), 100);
    }

    #[tokio::test]
    async fn test_pk_value_stats_respect_dense_column_modes() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("seq", ArrowDataType::Int64, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(Int32Array::from(vec![Some(100), None])),
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::Deduplicate);
        config.write_buffer_size = i64::MAX;
        config.table_options.extend([
            ("metadata.stats-mode".to_string(), "none".to_string()),
            ("metadata.stats-dense-store".to_string(), "true".to_string()),
            ("fields.id.stats-mode".to_string(), "full".to_string()),
            ("fields.value.stats-mode".to_string(), "counts".to_string()),
        ]);
        let mut writer =
            KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                .unwrap();
        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        let file = &prepared.data_files[0];

        assert_eq!(
            file.value_stats_cols,
            Some(vec!["id".into(), "value".into()])
        );
        assert_eq!(file.value_stats.null_counts(), &vec![Some(0), Some(1)]);
        let min =
            crate::spec::BinaryRow::from_serialized_bytes(file.value_stats.min_values()).unwrap();
        assert_eq!(min.arity(), 2);
        assert_eq!(min.get_int(0).unwrap(), 1);
        assert!(min.is_null_at(1));
    }

    #[tokio::test]
    async fn test_pk_binary_value_stats_match_full_and_truncate_modes() {
        use crate::spec::{BinaryType, VarBinaryType};
        use arrow_array::BinaryArray;

        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("payload", ArrowDataType::Binary, false),
            ArrowField::new("raw", ArrowDataType::Binary, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(BinaryArray::from_iter_values([b"ab1", b"ac0"])),
                Arc::new(BinaryArray::from_iter_values([
                    b"\xfe\x01".as_slice(),
                    b"\xff\x01".as_slice(),
                ])),
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::Deduplicate);
        config.value_fields = vec![
            DataField::new(0, "id".into(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "payload".into(),
                DataType::Binary(BinaryType::new(4).unwrap()),
            ),
            DataField::new(
                2,
                "raw".into(),
                DataType::VarBinary(VarBinaryType::new(8).unwrap()),
            ),
        ];
        config.write_buffer_size = i64::MAX;
        config.table_options.extend([
            ("metadata.stats-mode".to_string(), "full".to_string()),
            (
                "fields.payload.stats-mode".to_string(),
                "truncate(2)".to_string(),
            ),
        ]);
        let mut writer =
            KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                .unwrap();
        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        let stats = &prepared.data_files[0].value_stats;
        assert_eq!(stats.null_counts(), &vec![Some(0); 3]);
        let min = crate::spec::BinaryRow::from_serialized_bytes(stats.min_values()).unwrap();
        let max = crate::spec::BinaryRow::from_serialized_bytes(stats.max_values()).unwrap();
        assert_eq!(min.get_binary(1).unwrap(), b"ab");
        assert_eq!(max.get_binary(1).unwrap(), b"ad");
        assert_eq!(min.get_binary(2).unwrap(), b"\xfe\x01");
        assert_eq!(max.get_binary(2).unwrap(), b"\xff\x01");
    }

    #[tokio::test]
    async fn test_pk_value_stats_choose_level_and_changelog_modes() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("seq", ArrowDataType::Int64, false),
            ArrowField::new("value", ArrowDataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(Int32Array::from(vec![100, 200])),
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::Deduplicate);
        config.input_changelog = true;
        config.write_buffer_size = i64::MAX;
        config.table_options.extend([
            ("metadata.stats-mode".to_string(), "none".to_string()),
            (
                "metadata.stats-mode.per.level".to_string(),
                "0:counts".to_string(),
            ),
            ("changelog-file.stats-mode".to_string(), "full".to_string()),
        ]);
        let mut writer =
            KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                .unwrap();
        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        let data = &prepared.data_files[0].value_stats;
        assert_eq!(data.null_counts(), &vec![Some(0); 3]);
        let data_min = crate::spec::BinaryRow::from_serialized_bytes(data.min_values()).unwrap();
        assert!(data_min.is_null_at(0));
        assert!(data_min.is_null_at(2));

        let changelog = &prepared.changelog_files[0].value_stats;
        assert_eq!(changelog.null_counts(), &vec![Some(0); 3]);
        let changelog_min =
            crate::spec::BinaryRow::from_serialized_bytes(changelog.min_values()).unwrap();
        assert_eq!(changelog_min.get_int(0).unwrap(), 1);
        assert_eq!(changelog_min.get_int(2).unwrap(), 100);
    }

    #[test]
    fn test_dedup_sorted_indices_keeps_first_row_for_first_row_engine() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Arc::new(ArrowField::new("id", ArrowDataType::Int32, false)),
            Arc::new(ArrowField::new("seq", ArrowDataType::Int64, false)),
            Arc::new(ArrowField::new("value", ArrowDataType::Int32, false)),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 2, 2])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int64Array::from(vec![10, 20, 5, 6])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int32Array::from(vec![100, 200, 300, 400])) as Arc<dyn arrow_array::Array>,
            ],
        )
        .unwrap();
        let sorted_indices = UInt32Array::from(vec![0, 1, 2, 3]);

        let deduped = first_row_writer()
            .dedup_sorted_indices(&batch, &sorted_indices)
            .unwrap();

        assert_eq!(deduped, vec![0, 2]);
    }

    fn first_row_kind_batch(ids: Vec<i32>, kinds: Vec<i8>) -> RecordBatch {
        let len = ids.len();
        RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("seq", ArrowDataType::Int64, false),
                ArrowField::new("value", ArrowDataType::Int32, false),
                ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
            ])),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int64Array::from_iter_values(0..len as i64)),
                Arc::new(Int32Array::from_iter_values(10..10 + len as i32)),
                Arc::new(Int8Array::from(kinds)),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_first_row_flush_rejects_every_retract_in_a_multi_row_group() {
        for retract in [RowKind::Delete, RowKind::UpdateBefore] {
            for position in 1..=3 {
                let mut kinds = vec![RowKind::Insert as i8; 5];
                kinds[position] = retract as i8;
                let batch = first_row_kind_batch(vec![0, 1, 1, 1, 2], kinds);
                let mut config = test_write_config(MergeEngine::FirstRow);
                config.write_buffer_size = i64::MAX;
                config.input_changelog = true;
                let mut writer = KeyValueFileWriter::new(
                    FileIOBuilder::new("memory").build().unwrap(),
                    config,
                    0,
                )
                .unwrap();
                // The invalid group spans batches and follows a valid key group.
                writer.write(&batch.slice(0, 3)).await.unwrap();
                writer.write(&batch.slice(3, 2)).await.unwrap();
                let error = writer
                    .prepare_commit()
                    .await
                    .err()
                    .expect("retract must be rejected");
                assert!(
                    error
                        .to_string()
                        .contains("does not support DELETE or UPDATE_BEFORE"),
                    "{retract:?} at {position}: {error}"
                );
                assert!(writer.written_files.is_empty());
                assert!(writer.written_changelog_files.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn test_first_row_flush_preserves_singleton_retracts_like_java_reducer() {
        let batch = first_row_kind_batch(vec![1, 2, 3], vec![1, 3, 2]);
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut writer =
            KeyValueFileWriter::new(io.clone(), test_write_config(MergeEngine::FirstRow), 0)
                .unwrap();
        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        let stored = read_kv_file(&io, &prepared.data_files[0]).await;
        assert_eq!(prepared.data_files[0].delete_row_count, Some(2));
        assert_eq!(
            stored
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .unwrap()
                .as_ref(),
            batch
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .unwrap()
                .as_ref()
        );
        assert_eq!(
            stored.column_by_name("value").unwrap().as_ref(),
            batch.column_by_name("value").unwrap().as_ref()
        );
    }

    #[tokio::test]
    async fn test_first_row_flush_ignore_delete_uses_first_add_and_omits_retract_group() {
        let batch = first_row_kind_batch(vec![1, 1, 1, 1, 2, 2], vec![3, 2, 0, 1, 1, 3]);
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut config = test_write_config(MergeEngine::FirstRow);
        config
            .table_options
            .insert("ignore-delete".into(), "true".into());
        let mut writer = KeyValueFileWriter::new(io.clone(), config, 0).unwrap();
        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        assert_eq!(prepared.data_files[0].row_count, 1);
        assert_eq!(prepared.data_files[0].delete_row_count, Some(0));
        let stored = read_kv_file(&io, &prepared.data_files[0]).await;
        assert_eq!(
            stored.column_by_name("value").unwrap().as_ref(),
            &Int32Array::from(vec![11]) as &dyn Array
        );
        assert_eq!(
            stored
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .unwrap()
                .as_ref(),
            &Int8Array::from(vec![RowKind::UpdateAfter as i8]) as &dyn Array
        );
    }

    fn partial_update_writer() -> KeyValueFileWriter {
        KeyValueFileWriter::new(
            FileIOBuilder::new("memory").build().unwrap(),
            test_write_config(MergeEngine::PartialUpdate),
            0,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_flush_merge_engines_preserve_delete_tombstones() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("seq", ArrowDataType::Int64, false),
            ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 2])),
                Arc::new(Int64Array::from(vec![10, 20, 5])),
                Arc::new(Int8Array::from(vec![0, 3, 0])),
                Arc::new(Int32Array::from(vec![Some(100), Some(200), Some(50)])),
            ],
        )
        .unwrap();
        let sorted = UInt32Array::from(vec![0, 1, 2]);
        let sequence = Int64Array::from(vec![0, 1, 2]);
        for engine in [MergeEngine::PartialUpdate, MergeEngine::Aggregation] {
            let mut config = test_write_config(engine);
            config.table_options.insert(
                match engine {
                    MergeEngine::PartialUpdate => "partial-update.remove-record-on-delete",
                    MergeEngine::Aggregation => "aggregation.remove-record-on-delete",
                    _ => unreachable!(),
                }
                .into(),
                "true".into(),
            );
            let mut writer =
                KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                    .unwrap();
            let (merged, _) = match engine {
                MergeEngine::PartialUpdate => writer
                    .merge_partial_update_rows(&batch, &sequence, &sorted)
                    .await
                    .map(|(batch, seq, deletes)| {
                        assert!(deletes.is_empty());
                        (batch, seq)
                    }),
                MergeEngine::Aggregation => {
                    writer.merge_aggregation_rows(&batch, &sequence, &sorted)
                }
                _ => unreachable!(),
            }
            .unwrap();
            assert_eq!(merged.num_rows(), 2);
            let kinds = merged
                .column(2)
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            let values = merged
                .column(3)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(kinds.values().as_ref(), &[3, 0]);
            assert_eq!(values.values().as_ref(), &[200, 50]);
        }
    }

    #[tokio::test]
    async fn test_flush_merge_engines_keep_lone_rows_around_merged_keys() {
        // Unsorted input with a merged key between lone keys, and a string column,
        // so the output picks rows from the buffer and from the merged results.
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("seq", ArrowDataType::Int64, false),
            ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
            ArrowField::new("name", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![3, 1, 2, 1])),
                Arc::new(Int64Array::from(vec![40, 10, 30, 20])),
                Arc::new(Int8Array::from(vec![0, 0, 0, 0])),
                Arc::new(Int32Array::from(vec![
                    Some(30),
                    Some(10),
                    Some(20),
                    Some(11),
                ])),
                Arc::new(StringArray::from(vec![
                    Some("c"),
                    Some("a"),
                    Some("b"),
                    Some("a2"),
                ])),
            ],
        )
        .unwrap();
        let sorted = UInt32Array::from(vec![1, 3, 2, 0]);
        let sequence = Int64Array::from(vec![0, 1, 2, 3]);
        for engine in [MergeEngine::PartialUpdate, MergeEngine::Aggregation] {
            let mut writer = KeyValueFileWriter::new(
                FileIOBuilder::new("memory").build().unwrap(),
                test_write_config(engine),
                0,
            )
            .unwrap();
            let (merged, merged_seq) = match engine {
                MergeEngine::PartialUpdate => writer
                    .merge_partial_update_rows(&batch, &sequence, &sorted)
                    .await
                    .map(|(batch, seq, deletes)| {
                        assert!(deletes.is_empty());
                        (batch, seq)
                    }),
                MergeEngine::Aggregation => {
                    writer.merge_aggregation_rows(&batch, &sequence, &sorted)
                }
                _ => unreachable!(),
            }
            .unwrap();
            let column = |index: usize| merged.column(index).clone();
            assert_eq!(
                column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                &[1, 2, 3],
                "{engine:?}"
            );
            assert_eq!(
                column(3)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                &[11, 20, 30],
                "{engine:?}"
            );
            assert_eq!(
                column(4)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                vec![Some("a2"), Some("b"), Some("c")],
                "{engine:?}"
            );
            assert_eq!(
                merged_seq
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .as_ref(),
                &[3, 2, 0],
                "{engine:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_flush_partial_update_sequence_group_delete_preserves_tombstone() {
        for (direction, sequences, expected_kind) in [
            ("ascending", vec![10, 20], 3),
            ("descending", vec![20, 10], 3),
            ("descending", vec![10, 20], 0),
            ("descending", vec![10, 10], 3),
        ] {
            let schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("seq", ArrowDataType::Int64, false),
                ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
                ArrowField::new("value", ArrowDataType::Int32, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![1, 1])),
                    Arc::new(Int64Array::from(sequences)),
                    Arc::new(Int8Array::from(vec![0, 3])),
                    Arc::new(Int32Array::from(vec![Some(100), Some(100)])),
                ],
            )
            .unwrap();
            let mut config = test_write_config(MergeEngine::PartialUpdate);
            config
                .table_options
                .insert("fields.seq.sequence-group".into(), "value".into());
            config.table_options.insert(
                "fields.seq.sequence-group.sort-order".into(),
                direction.into(),
            );
            config.table_options.insert(
                "partial-update.remove-record-on-sequence-group".into(),
                "seq".into(),
            );
            let mut writer =
                KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                    .unwrap();
            let (merged, _, deletes) = writer
                .merge_partial_update_rows(
                    &batch,
                    &Int64Array::from(vec![0, 1]),
                    &UInt32Array::from(vec![0, 1]),
                )
                .await
                .unwrap();
            assert!(deletes.is_empty());
            assert_eq!(merged.num_rows(), 1);
            assert_eq!(
                merged
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .unwrap()
                    .value(0),
                expected_kind
            );
        }
    }

    fn first_value_config() -> KeyValueWriteConfig {
        let mut config = test_write_config(MergeEngine::PartialUpdate);
        config.write_buffer_size = i64::MAX;
        config.input_changelog = true;
        config.table_options.extend([
            ("fields.seq.sequence-group".into(), "value".into()),
            (
                "partial-update.remove-record-on-sequence-group".into(),
                "seq".into(),
            ),
            (
                "fields.value.aggregate-function".into(),
                "first_value".into(),
            ),
        ]);
        config
    }

    #[tokio::test]
    async fn initial_first_value_adds_merge_into_one_row() {
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut writer = KeyValueFileWriter::new(io.clone(), first_value_config(), 0).unwrap();
        let batch = first_row_kind_batch(vec![1, 1], vec![0, 0]);
        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        assert_eq!(prepared.data_files.len(), 1);
        let values = read_kv_file(&io, &prepared.data_files[0]).await;
        assert_eq!(
            values.column_by_name("value").unwrap().as_ref(),
            &Int32Array::from(vec![10]) as &dyn Array
        );
    }

    #[tokio::test]
    async fn first_value_inputs_share_sorted_runs_across_buffered_batches() {
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut writer = KeyValueFileWriter::new(io.clone(), first_value_config(), 100).unwrap();
        // Keys 2 and 1 restart, key 3 is untouched, and key 4 stays deleted.
        let batch = first_row_kind_batch(vec![2, 1, 3, 1, 2, 1, 4], vec![3, 3, 0, 2, 0, 0, 3]);
        writer.write(&batch.slice(0, 3)).await.unwrap();
        writer.write(&batch.slice(3, 4)).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        assert_eq!(prepared.data_files.len(), 3);
        // Input positions in each file, sorted by key. Key 1's UPDATE_AFTER
        // and INSERT must retain their own kinds, sequences and values.
        let runs = [(vec![1, 0], 2), (vec![3], 0), (vec![5, 4, 2, 6], 1)];
        for (file, (positions, deletes)) in prepared.data_files.iter().zip(runs) {
            assert_eq!(file.delete_row_count, Some(deletes));
            let actual = read_kv_file(&io, file).await;
            let sequences =
                Int64Array::from_iter_values(positions.iter().map(|&i| 100 + i64::from(i)));
            assert_eq!(
                actual
                    .column_by_name(SEQUENCE_NUMBER_FIELD_NAME)
                    .unwrap()
                    .as_ref(),
                &sequences as &dyn Array
            );
            let expected =
                arrow_select::take::take_record_batch(&batch, &UInt32Array::from(positions))
                    .unwrap();
            for (field, column) in expected.schema().fields().iter().zip(expected.columns()) {
                assert_eq!(actual.column_by_name(field.name()).unwrap(), column);
            }
        }
        assert_eq!(prepared.changelog_files.len(), 1);
        assert_eq!(prepared.changelog_files[0].row_count, 7);
        assert_eq!(prepared.changelog_files[0].delete_row_count, Some(3));
    }

    #[tokio::test]
    async fn test_partial_update_sequence_group_retracts_aggregate_or_ignores_it_by_option() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("seq", ArrowDataType::Int64, false),
            ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 1])),
                Arc::new(Int64Array::from(vec![10, 11, 11])),
                Arc::new(Int8Array::from(vec![0, 0, 3])),
                Arc::new(Int32Array::from(vec![Some(100), Some(20), Some(20)])),
            ],
        )
        .unwrap();
        for (ignore_retract, expected) in [(false, 100), (true, 120)] {
            let mut config = test_write_config(MergeEngine::PartialUpdate);
            config
                .table_options
                .insert("fields.seq.sequence-group".into(), "value".into());
            config
                .table_options
                .insert("fields.value.aggregate-function".into(), "sum".into());
            if ignore_retract {
                config
                    .table_options
                    .insert("fields.value.ignore-retract".into(), "true".into());
            }
            let mut writer =
                KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                    .unwrap();
            let (merged, _, deletes) = writer
                .merge_partial_update_rows(
                    &batch,
                    &Int64Array::from(vec![0, 1, 2]),
                    &UInt32Array::from(vec![0, 1, 2]),
                )
                .await
                .unwrap();
            assert!(deletes.is_empty());
            assert_eq!(merged.num_rows(), 1);
            assert_eq!(
                merged
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .unwrap()
                    .value(0),
                0
            );
            assert_eq!(
                merged
                    .column(3)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                expected
            );
        }
    }

    #[tokio::test]
    async fn test_flush_partial_update_ignore_delete_skips_retract_only_batch() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Arc::new(ArrowField::new("id", ArrowDataType::Int32, false)),
            Arc::new(ArrowField::new("seq", ArrowDataType::Int64, false)),
            Arc::new(ArrowField::new(
                VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            )),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int64Array::from(vec![10, 20])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int8Array::from(vec![1, 3])) as Arc<dyn arrow_array::Array>,
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::PartialUpdate);
        config
            .table_options
            .insert("ignore-delete".to_string(), "true".to_string());
        let mut writer =
            KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 7)
                .unwrap();

        writer.write(&batch).await.unwrap();
        assert!(writer.buffer.is_empty());
        assert_eq!(writer.buffer_bytes, 0);
        assert_eq!(writer.next_sequence_number, 7);

        let prepared = writer.prepare_commit().await.unwrap();

        assert!(prepared.data_files.is_empty());
        assert!(prepared.changelog_files.is_empty());
        assert_eq!(writer.next_sequence_number, 7);
    }

    #[tokio::test]
    async fn test_flush_partial_update_ignore_delete_filters_data_and_changelog() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Arc::new(ArrowField::new("id", ArrowDataType::Int32, false)),
            Arc::new(ArrowField::new("seq", ArrowDataType::Int64, false)),
            Arc::new(ArrowField::new(
                VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            )),
            Arc::new(ArrowField::new("value", ArrowDataType::Int32, true)),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 2])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int64Array::from(vec![10, 20, 30])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int8Array::from(vec![0, 3, 1])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int32Array::from(vec![Some(100), None, None]))
                    as Arc<dyn arrow_array::Array>,
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::PartialUpdate);
        config.input_changelog = true;
        config.table_options.insert(
            "partial-update.ignore-delete".to_string(),
            "true".to_string(),
        );
        let mut writer =
            KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 7)
                .unwrap();

        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();

        assert_eq!(prepared.data_files.len(), 1);
        assert_eq!(prepared.changelog_files.len(), 1);
        for file in prepared
            .data_files
            .iter()
            .chain(prepared.changelog_files.iter())
        {
            assert_eq!(file.row_count, 1);
            assert_eq!(file.min_sequence_number, 7);
            assert_eq!(file.max_sequence_number, 7);
            assert_eq!(file.delete_row_count, Some(0));
        }
        assert_eq!(writer.next_sequence_number, 8);
    }

    #[tokio::test]
    async fn test_flush_partial_update_explicit_false_preserves_singleton_retract() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Arc::new(ArrowField::new("id", ArrowDataType::Int32, false)),
            Arc::new(ArrowField::new("seq", ArrowDataType::Int64, false)),
            Arc::new(ArrowField::new(
                VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            )),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int64Array::from(vec![10])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int8Array::from(vec![3])) as Arc<dyn arrow_array::Array>,
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::PartialUpdate);
        config
            .table_options
            .insert("ignore-delete".to_string(), "false".to_string());
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut writer = KeyValueFileWriter::new(io.clone(), config, 0).unwrap();

        writer.write(&batch).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        let stored = read_kv_file(&io, &prepared.data_files[0]).await;
        assert_eq!(
            stored
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap()
                .value(0),
            RowKind::Delete as i8
        );
    }

    /// Partial-update merges each key group down to one row at flush: every
    /// column keeps its latest non-null value (different columns may come
    /// from different source rows) and the merged row carries the group's
    /// highest sequence number.
    #[tokio::test]
    async fn test_merge_partial_update_rows_latest_non_null_per_column() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Arc::new(ArrowField::new("id", ArrowDataType::Int32, false)),
            Arc::new(ArrowField::new("seq", ArrowDataType::Int64, false)),
            Arc::new(ArrowField::new("v1", ArrowDataType::Int32, true)),
            Arc::new(ArrowField::new("v2", ArrowDataType::Int32, true)),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 1, 1, 2])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int64Array::from(vec![10, 20, 30, 5])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int32Array::from(vec![Some(100), None, None, Some(9)]))
                    as Arc<dyn arrow_array::Array>,
                Arc::new(Int32Array::from(vec![None, Some(200), None, None]))
                    as Arc<dyn arrow_array::Array>,
            ],
        )
        .unwrap();
        let sorted_indices = UInt32Array::from(vec![0, 1, 2, 3]);
        let seq_array = Int64Array::from(vec![1000, 1001, 1002, 1003]);

        let (merged, merged_seq, _) = partial_update_writer()
            .merge_partial_update_rows(&batch, &seq_array, &sorted_indices)
            .await
            .unwrap();

        assert_eq!(merged.num_rows(), 2);
        let ids = merged
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let seqs = merged
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let v1 = merged
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let v2 = merged
            .column(3)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        // Key 1: v1 from the first row (only non-null), v2 from the second,
        // user seq column from the third (latest non-null).
        assert_eq!((ids.value(0), seqs.value(0)), (1, 30));
        assert_eq!((v1.value(0), v2.value(0)), (100, 200));
        // v2 of key 2 is null in every row and stays null.
        assert_eq!((ids.value(1), v1.value(1)), (2, 9));
        assert!(v2.is_null(1));

        // The merged _SEQUENCE_NUMBER is the highest of each group.
        let merged_seq = merged_seq
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec();
        assert_eq!(merged_seq, vec![1002, 1003]);
    }

    #[tokio::test]
    async fn test_flush_partial_update_sequence_group_and_aggregates() {
        for (direction, version, price, tags) in [
            ("ascending", 20, 200, "b,a,c"),
            ("descending", 5, 50, "c,a,b"),
        ] {
            let mut config = test_write_config(MergeEngine::PartialUpdate);
            config.table_options.extend([
                (
                    "fields.version.sequence-group".into(),
                    "price,total,tag".into(),
                ),
                (
                    "fields.version.sequence-group.sort-order".into(),
                    direction.into(),
                ),
                ("fields.total.aggregate-function".into(), "sum".into()),
                ("fields.tag.aggregate-function".into(), "listagg".into()),
            ]);
            config.value_fields = vec![
                DataField::new(0, "id".into(), DataType::Int(IntType::new())),
                DataField::new(1, "arrival".into(), DataType::BigInt(BigIntType::new())),
                DataField::new(2, "version".into(), DataType::BigInt(BigIntType::new())),
                DataField::new(3, "price".into(), DataType::Int(IntType::new())),
                DataField::new(4, "total".into(), DataType::Int(IntType::new())),
                DataField::new(
                    5,
                    "tag".into(),
                    DataType::VarChar(crate::spec::VarCharType::string_type()),
                ),
            ];
            let mut writer =
                KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
                    .unwrap();
            let schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("arrival", ArrowDataType::Int64, false),
                ArrowField::new("version", ArrowDataType::Int64, true),
                ArrowField::new("price", ArrowDataType::Int32, true),
                ArrowField::new("total", ArrowDataType::Int32, true),
                ArrowField::new("tag", ArrowDataType::Utf8, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![1, 1, 1])),
                    Arc::new(Int64Array::from(vec![1, 2, 3])),
                    Arc::new(Int64Array::from(vec![10, 5, 20])),
                    Arc::new(Int32Array::from(vec![100, 50, 200])),
                    Arc::new(Int32Array::from(vec![3, 7, 11])),
                    Arc::new(StringArray::from(vec!["a", "b", "c"])),
                ],
            )
            .unwrap();
            let (merged, merged_seq, _) = writer
                .merge_partial_update_rows(
                    &batch,
                    &Int64Array::from(vec![100, 101, 102]),
                    &UInt32Array::from(vec![0, 1, 2]),
                )
                .await
                .unwrap();
            assert_eq!(merged.num_rows(), 1);
            assert_eq!(
                merged
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                version,
            );
            assert_eq!(
                merged
                    .column(3)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                price,
            );
            assert_eq!(
                merged
                    .column(4)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                21,
            );
            assert_eq!(
                merged
                    .column(5)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0),
                tags,
            );
            assert_eq!(
                merged_seq
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                102,
            );
        }
    }

    /// Lock the flush-time merge to the read-side `PartialUpdateMergeFunction`.
    ///
    /// Java uses one `MergeFunction` for write flush, compaction, and reads,
    /// so engine semantics have a single source of truth. The Rust write side
    /// is a vectorized re-implementation (per-column take) of the read side's
    /// streaming merge; this test feeds the same key groups through both and
    /// asserts identical output, so the two implementations cannot drift.
    #[tokio::test]
    async fn test_flush_merge_matches_read_side_partial_update_merge() {
        use crate::table::sort_merge::{
            BufferedBatch, MergeFunction, MergeResult, MergeRow, PartialUpdateMergeFunction,
        };
        use arrow_array::StringArray;

        // Arrival order; auto-seq = 1000 + row index. The `seq` column is the
        // user sequence field (test_write_config: sequence_field_indices=[1]).
        //
        // Key 1 ordering by (user seq, auto-seq): r2(10) < r0(20,@1000) < r3(20,@1003)
        //   v1: latest non-null = r3 (7); v2: latest non-null = r0 ("b").
        // Key 2 ordering: r1(5,@1001) < r4(5,@1004)
        //   v1: latest non-null = r1 (9); v2: null in every row.
        let schema = Arc::new(ArrowSchema::new(vec![
            Arc::new(ArrowField::new("id", ArrowDataType::Int32, false)),
            Arc::new(ArrowField::new("seq", ArrowDataType::Int64, false)),
            Arc::new(ArrowField::new("v1", ArrowDataType::Int32, true)),
            Arc::new(ArrowField::new("v2", ArrowDataType::Utf8, true)),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 1, 1, 2])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int64Array::from(vec![20, 5, 10, 20, 5])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int32Array::from(vec![
                    None,
                    Some(9),
                    Some(100),
                    Some(7),
                    None,
                ])) as Arc<dyn arrow_array::Array>,
                Arc::new(StringArray::from(vec![
                    Some("b"),
                    None,
                    Some("a"),
                    None,
                    None,
                ])) as Arc<dyn arrow_array::Array>,
            ],
        )
        .unwrap();
        let seq_values: Vec<i64> = (1000..1005).collect();
        let seq_array = Int64Array::from(seq_values.clone());

        // Write side: replicate the flush sort (PK + sequence field + auto-seq).
        let sort_columns = vec![
            SortColumn {
                values: batch.column(0).clone(),
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            },
            SortColumn {
                values: batch.column(1).clone(),
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            },
            SortColumn {
                values: Arc::new(seq_array.clone()),
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            },
        ];
        let sorted_indices = lexsort_to_indices(&sort_columns, None).unwrap();
        let (merged, merged_seq, _) = partial_update_writer()
            .merge_partial_update_rows(&batch, &seq_array, &sorted_indices)
            .await
            .unwrap();
        assert_eq!(merged.num_rows(), 2, "two keys, one merged row each");
        assert_eq!(
            merged_seq
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec(),
            vec![1003, 1004],
            "merged rows carry each group's highest sequence number"
        );

        // Read side: feed the same key groups (in arrival order — the merge
        // function orders rows itself) through PartialUpdateMergeFunction.
        let table_options =
            HashMap::from([("merge-engine".to_string(), "partial-update".to_string())]);
        let merge_fn =
            PartialUpdateMergeFunction::new(&table_options, "default.test_table").unwrap();
        let buffer = [BufferedBatch::Source(batch.clone())];
        let identity: Vec<usize> = (0..batch.num_columns()).collect();
        let seq_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let user_converter = RowConverter::new(vec![SortField::new(ArrowDataType::Int64)]).unwrap();
        let user_sequences = user_converter
            .convert_columns(&[Arc::new(seq_col.clone())])
            .unwrap();

        for (group_idx, group_rows) in [vec![0usize, 2, 3], vec![1usize, 4]].iter().enumerate() {
            let rows: Vec<MergeRow> = group_rows
                .iter()
                .map(|&row_idx| MergeRow {
                    batch_idx: 0,
                    row_idx,
                    sequence_number: seq_values[row_idx],
                    value_kind: 0,
                    user_sequence: Some(user_sequences.row(row_idx).owned()),
                })
                .collect();
            let result = merge_fn.merge(&rows, &buffer, &identity, &schema).unwrap();
            let MergeResult::MaterializedRow(read_row) = result else {
                panic!("partial-update merge must materialize a row");
            };
            assert_eq!(
                merged.slice(group_idx, 1),
                read_row,
                "flush merge and read-side merge must agree for group {group_idx}"
            );
        }
    }

    /// Java's reducer preserves a singleton retract row and its sequence.
    #[tokio::test]
    async fn test_merge_partial_update_rows_preserves_singleton_retract() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Arc::new(ArrowField::new("id", ArrowDataType::Int32, false)),
            Arc::new(ArrowField::new("seq", ArrowDataType::Int64, false)),
            Arc::new(ArrowField::new(
                VALUE_KIND_FIELD_NAME,
                ArrowDataType::Int8,
                false,
            )),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1])) as Arc<dyn arrow_array::Array>,
                Arc::new(Int64Array::from(vec![10])) as Arc<dyn arrow_array::Array>,
                // RowKind::Delete
                Arc::new(Int8Array::from(vec![3])) as Arc<dyn arrow_array::Array>,
            ],
        )
        .unwrap();
        let sorted_indices = UInt32Array::from(vec![0]);
        let seq_array = Int64Array::from(vec![1000]);

        let (merged, sequence, _) = partial_update_writer()
            .merge_partial_update_rows(&batch, &seq_array, &sorted_indices)
            .await
            .unwrap();
        assert_eq!(merged, batch);
        assert_eq!(
            sequence
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            1000
        );
    }

    #[tokio::test]
    async fn test_flush_rejects_invalid_value_kind() {
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int32Array::from(vec![1])) as Arc<dyn Array>),
            (
                "value",
                Arc::new(Int32Array::from(vec![10])) as Arc<dyn Array>,
            ),
            (
                VALUE_KIND_FIELD_NAME,
                Arc::new(Int8Array::from(vec![4])) as Arc<dyn Array>,
            ),
        ])
        .unwrap();
        let mut writer = KeyValueFileWriter::new(
            FileIOBuilder::new("memory").build().unwrap(),
            test_write_config(MergeEngine::Deduplicate),
            0,
        )
        .unwrap();
        writer.write(&batch).await.unwrap();
        let error = writer.flush().await.unwrap_err();
        assert!(
            matches!(error, crate::Error::DataInvalid { message, .. } if message.contains("Invalid RowKind value"))
        );
    }

    #[test]
    fn test_new_rejects_unsupported_partial_update_options() {
        let mut config = test_write_config(MergeEngine::PartialUpdate);
        config.table_options = HashMap::from([
            ("merge-engine".to_string(), "partial-update".to_string()),
            ("fields.price.ignore-delete".to_string(), "true".to_string()),
        ]);

        let err = KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
            .err()
            .unwrap();

        assert!(matches!(
            err,
            crate::Error::Unsupported { message }
            if message.contains("fields.price.ignore-delete")
        ));
    }

    #[tokio::test]
    async fn test_flush_aggregation_merges_same_key_across_buffered_batches() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("value", ArrowDataType::Int32, true),
        ]));
        let mut config = test_write_config(MergeEngine::Aggregation);
        config.sequence_field_indices.clear();
        config.write_buffer_size = i64::MAX;
        config
            .table_options
            .insert("fields.value.aggregate-function".into(), "sum".into());
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut writer = KeyValueFileWriter::new(io.clone(), config, 7).unwrap();
        for value in [10, 20] {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![1])),
                    Arc::new(Int32Array::from(vec![value])),
                ],
            )
            .unwrap();
            writer.write(&batch).await.unwrap();
        }
        let prepared = writer.prepare_commit().await.unwrap();
        assert_eq!(prepared.data_files.len(), 1);
        let file = &prepared.data_files[0];
        assert_eq!(file.row_count, 1);
        assert_eq!((file.min_sequence_number, file.max_sequence_number), (8, 8));
        let physical = read_kv_file(&io, file).await;
        assert_eq!(physical.num_rows(), 1);
        assert_eq!(
            physical
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values(),
            &[30]
        );
    }

    #[tokio::test]
    async fn test_flush_aggregation_sequence_partition_keys_and_input_changelog() {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, false),
            ArrowField::new("p", ArrowDataType::Int32, false),
            ArrowField::new("seq", ArrowDataType::Int64, true),
            ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
            ArrowField::new("amount", ArrowDataType::Int32, true),
            ArrowField::new("label", ArrowDataType::Utf8, true),
            ArrowField::new("note", ArrowDataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![2, 1, 1, 1, 2])),
                Arc::new(Int32Array::from(vec![7; 5])),
                Arc::new(Int64Array::from(vec![
                    Some(30),
                    Some(20),
                    Some(10),
                    Some(20),
                    None,
                ])),
                Arc::new(Int8Array::from(vec![0, 2, 0, 2, 0])),
                Arc::new(Int32Array::from(vec![None, Some(10), Some(20), None, None])),
                Arc::new(StringArray::from(vec![
                    "two", "later", "early", "tie", "low",
                ])),
                Arc::new(StringArray::from(vec![
                    None,
                    Some("kept"),
                    None,
                    None,
                    None,
                ])),
            ],
        )
        .unwrap();
        let mut config = test_write_config(MergeEngine::Aggregation);
        config.value_fields = crate::arrow::arrow_fields_to_paimon(
            &batch
                .schema()
                .fields()
                .iter()
                .filter(|field| field.name() != VALUE_KIND_FIELD_NAME)
                .map(|field| field.as_ref().clone())
                .collect::<Vec<_>>(),
        )
        .unwrap();
        // Only id participates in within-partition grouping, but p is also a
        // primary key and must not be summed by the default aggregator.
        config.primary_keys = vec!["id".into(), "p".into()];
        config.sequence_field_indices = vec![2];
        config.write_buffer_size = i64::MAX;
        config.input_changelog = true;
        for (key, value) in [
            ("fields.default-aggregate-function", "sum"),
            ("fields.label.aggregate-function", "listagg"),
            ("fields.note.aggregate-function", "last_non_null_value"),
        ] {
            config.table_options.insert(key.into(), value.into());
        }
        let io = FileIOBuilder::new("memory").build().unwrap();
        let mut writer = KeyValueFileWriter::new(io.clone(), config, 7).unwrap();
        writer.write(&batch.slice(0, 2)).await.unwrap();
        writer.write(&batch.slice(2, 3)).await.unwrap();
        let prepared = writer.prepare_commit().await.unwrap();
        let file = &prepared.data_files[0];
        assert_eq!(file.row_count, 2);
        assert_eq!(
            (file.min_sequence_number, file.max_sequence_number),
            (7, 10)
        );
        assert_eq!(file.delete_row_count, Some(0));
        let physical = read_kv_file(&io, file).await;
        let i32_values = |name| {
            physical
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        };
        let i64_values = |name| {
            physical
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        };
        assert_eq!(i32_values("id"), vec![Some(1), Some(2)]);
        assert_eq!(i32_values("p"), vec![Some(7), Some(7)]);
        assert_eq!(i32_values("amount"), vec![Some(30), None]);
        assert_eq!(i64_values("seq"), vec![Some(20), Some(30)]);
        assert_eq!(
            i64_values(SEQUENCE_NUMBER_FIELD_NAME),
            vec![Some(10), Some(7)]
        );
        let labels = physical
            .column_by_name("label")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            labels.iter().collect::<Vec<_>>(),
            vec![Some("early,later,tie"), Some("low,two")]
        );
        let notes = physical
            .column_by_name("note")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(notes.iter().collect::<Vec<_>>(), vec![Some("kept"), None]);
        assert_eq!(
            physical
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap()
                .values(),
            &[0, 0]
        );
        let changelog = &prepared.changelog_files[0];
        assert_eq!(changelog.row_count, 5);
        let changelog = read_kv_file(&io, changelog).await;
        assert_eq!(
            changelog
                .column_by_name("amount")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(20), Some(10), None, None, None]
        );
        assert_eq!(
            changelog
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap()
                .values(),
            &[0, 2, 2, 0, 0]
        );
        // Sequence allocation advances over all consumed input, not output rows.
        writer.write(&batch.slice(1, 1)).await.unwrap();
        let next = writer.prepare_commit().await.unwrap();
        assert_eq!(
            (
                next.data_files[0].min_sequence_number,
                next.data_files[0].max_sequence_number
            ),
            (12, 12)
        );
    }

    #[tokio::test]
    async fn test_flush_aggregation_preserves_non_nullable_singleton_retract() {
        for kind in [1, 3] {
            let schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", ArrowDataType::Int32, false),
                ArrowField::new("seq", ArrowDataType::Int64, false),
                ArrowField::new(VALUE_KIND_FIELD_NAME, ArrowDataType::Int8, false),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![1, 2])),
                    Arc::new(Int64Array::from(vec![10, 20])),
                    Arc::new(Int8Array::from(vec![0, kind])),
                ],
            )
            .unwrap();
            let io = FileIOBuilder::new("memory").build().unwrap();
            let mut writer =
                KeyValueFileWriter::new(io.clone(), test_write_config(MergeEngine::Aggregation), 0)
                    .unwrap();
            writer.write(&batch).await.unwrap();
            let prepared = writer.prepare_commit().await.unwrap();
            let stored = read_kv_file(&io, &prepared.data_files[0]).await;
            let kinds = stored
                .column_by_name(VALUE_KIND_FIELD_NAME)
                .unwrap()
                .as_any()
                .downcast_ref::<Int8Array>()
                .unwrap();
            assert_eq!(kinds.values(), &[0, kind]);
            let seq = stored
                .column_by_name("seq")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(seq.values(), &[10, 20]);
        }
    }

    async fn read_kv_file(io: &FileIO, file: &DataFileMeta) -> RecordBatch {
        let path = format!("memory:/kv-test/bucket-0/{}", file.file_name);
        let data = io.new_input(&path).unwrap().read().await.unwrap();
        let reader =
            parquet::arrow::arrow_reader::ParquetRecordBatchReader::try_new(data, 1024).unwrap();
        let schema = reader.schema();
        let batches = reader.map(|batch| batch.unwrap()).collect::<Vec<_>>();
        arrow_select::concat::concat_batches(&schema, &batches).unwrap()
    }

    #[test]
    fn test_new_rejects_unsupported_aggregation_options() {
        let mut config = test_write_config(MergeEngine::Aggregation);
        config
            .table_options
            .insert("fields.price.ignore-delete".to_string(), "true".to_string());

        let err = KeyValueFileWriter::new(FileIOBuilder::new("memory").build().unwrap(), config, 0)
            .err()
            .unwrap();

        assert!(matches!(
            err,
            crate::Error::Unsupported { message }
            if message.contains("fields.price.ignore-delete")
        ));
    }
}
