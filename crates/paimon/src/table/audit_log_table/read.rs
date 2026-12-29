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

//! Current-state audit reads, including winning retract rows.

use super::{
    audit_sequence_number_enabled, rowkind_array_from_column, PaimonTableRead, TableRead,
    TableReadKind, MAX_MERGE_INPUT_STREAMS,
};
use crate::spec::{
    DataField, DataType, MergeEngine, TinyIntType, ROW_KIND_FIELD_ID, SEQUENCE_NUMBER_FIELD_ID,
    VALUE_KIND_FIELD_ID, VALUE_KIND_FIELD_NAME,
};
use crate::table::data_file_reader::DataFileReader;
use crate::table::kv_file_reader::{KeyValueFileReader, KeyValueReadConfig};
use crate::table::table_read::configured_mosaic_prefetch;
use crate::table::ArrowRecordBatchStream;
use crate::DataSplit;
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, StringArray};
use futures::{stream, StreamExt};
use std::sync::Arc;

/// Reads current-state audit rows using the supplied read's exact projection,
/// predicates and Parquet budget. Include `rowkind` in the projection to expose it.
#[derive(Debug, Clone)]
pub struct AuditLogRead<'a> {
    read: PaimonTableRead<'a>,
}

impl<'a> AuditLogRead<'a> {
    pub fn new(read: TableRead<'a>) -> crate::Result<Self> {
        // Query-auth is decided per split in `to_arrow`; only the type is known here.
        crate::spec::CoreOptions::new(read.table().schema().options())
            .ensure_type_paimon_served(&read.table().identifier().full_name())?;
        match read.kind {
            TableReadKind::Paimon(read) => Ok(Self { read }),
            TableReadKind::Format(_) => Err(crate::Error::Unsupported {
                message: "Format tables do not support audit log batch read".to_string(),
            }),
            TableReadKind::Object(_) => Err(crate::Error::Unsupported {
                message: "Object tables do not support audit log batch read".into(),
            }),
        }
    }

    /// Reads splits planned by an audit scan, retaining winning retract rows.
    pub fn to_arrow(&self, data_splits: &[DataSplit]) -> crate::Result<ArrowRecordBatchStream> {
        // The primary-key path below builds its readers directly, so decide here.
        let restricted = self
            .read
            .ensure_authorized_by_splits(&self.read.table.schema.core_options(), data_splits)?
            .is_some();
        let has_primary_keys = !self.read.table.schema().primary_keys().is_empty();
        if restricted && has_primary_keys {
            return Err(crate::table::query_auth::unsupported(
                "a primary-key audit log read cannot apply a row filter or column masking",
            ));
        }
        if data_splits.iter().any(|split| split.diff_before.is_some()) {
            return Err(crate::Error::Unsupported {
                message: "Audit log reads cannot consume primary-key DIFF splits".into(),
            });
        }
        self.read.with_blob_view_names(|read| {
            if has_primary_keys && read.resolves_inline_views() {
                return read.read_inline_views(|inner| Self::read_splits(inner, data_splits));
            }
            Self::read_splits(read, data_splits)
        })
    }

    /// Read the batch binlog view, wrapping each projected data value in a singleton list.
    pub fn to_binlog_arrow(&self, splits: &[DataSplit]) -> crate::Result<ArrowRecordBatchStream> {
        if splits.iter().any(DataSplit::is_streaming) {
            return Err(crate::Error::Unsupported {
                message: "Streaming binlog update pairs require a changelog reader".into(),
            });
        }
        crate::table::system_table::binlog_stream(
            self.to_arrow(splits)?,
            self.read.read_type.clone(),
        )
    }

    fn read_splits(
        read: &PaimonTableRead<'_>,
        data_splits: &[DataSplit],
    ) -> crate::Result<ArrowRecordBatchStream> {
        let has_primary_keys = !read.table.schema().primary_keys().is_empty();
        let output_read_type = read.read_type.clone();
        if output_read_type
            .iter()
            .any(|field| field.id() == SEQUENCE_NUMBER_FIELD_ID)
            && !audit_sequence_number_enabled(read.table)
        {
            return Err(crate::Error::DataInvalid {
                message: "Audit read requested _SEQUENCE_NUMBER but table-read.sequence-number.enabled is false".to_string(),
                source: None,
            });
        }
        let audit_schema = crate::arrow::build_target_arrow_schema(&output_read_type)?;
        let mut read_type: Vec<_> = output_read_type
            .iter()
            .filter(|field| field.id() != ROW_KIND_FIELD_ID)
            .cloned()
            .collect();
        if has_primary_keys
            && output_read_type
                .iter()
                .any(|field| field.id() == ROW_KIND_FIELD_ID)
        {
            read_type.push(DataField::new(
                VALUE_KIND_FIELD_ID,
                VALUE_KIND_FIELD_NAME.to_string(),
                DataType::TinyInt(TinyIntType::new()),
            ));
        }

        let physical_stream = if has_primary_keys {
            let core_options = read.table.schema().core_options();
            let merge_engine = core_options.merge_engine()?;
            let data_splits = read.matching_splits(data_splits)?;
            let (raw_splits, merge_splits): (Vec<_>, Vec<_>) =
                data_splits.iter().cloned().partition(|split| {
                    split.is_streaming() || audit_raw_convertible(split, merge_engine)
                });
            let parquet_read_budget = read.parquet_read_budget()?;
            let raw_stream = DataFileReader::new(
                read.table.file_io.clone(),
                read.table.schema_manager().clone(),
                read.table.schema().id(),
                read.table.schema.fields().to_vec(),
                read.table.data_fields_extractor(),
                read_type.clone(),
                read.data_predicates.clone(),
            )
            .with_partition_fields(read.table.schema().partition_fields())
            .with_file_index_read_enabled(core_options.file_index_read_enabled())
            .with_batch_size(Some(core_options.read_batch_size()?))
            .with_parquet_read_budget(Some(Arc::clone(&parquet_read_budget)))
            .with_table_options(read.table.schema().options().clone())
            .read(&raw_splits)?;
            let merge_stream = KeyValueFileReader::new(
                read.table.file_io.clone(),
                KeyValueReadConfig {
                    table_name: read.table.identifier().full_name(),
                    table_options: read.table.schema().options().clone(),
                    schema_manager: read.table.schema_manager().clone(),
                    table_schema_id: read.table.schema().id(),
                    table_fields: read.table.schema.fields().to_vec(),
                    read_type,
                    predicates: read.data_predicates.clone(),
                    primary_keys: read.table.schema.trimmed_primary_keys(),
                    partition_fields: read.table.schema.partition_fields(),
                    table_primary_keys: read.table.schema.primary_keys().to_vec(),
                    delete_not_null_fields: read.table.delete_not_null_fields()?,
                    merge_engine,
                    sequence_fields: core_options
                        .sequence_fields()
                        .iter()
                        .map(|field| field.to_string())
                        .collect(),
                    read_batch_size: core_options.read_batch_size()?,
                    merge_splits: false,
                    max_merge_input_streams: Some(MAX_MERGE_INPUT_STREAMS),
                    parquet_read_budget: Some(parquet_read_budget),
                    mosaic_prefetch: configured_mosaic_prefetch(read.table)?,
                },
            )
            .read_with_merge_function(
                &merge_splits,
                crate::table::audit_log_table::merge::new_merge_function,
            )?;
            Box::pin(stream::select_all([raw_stream, merge_stream]))
        } else {
            let mut read = read.clone();
            read.read_type = read_type;
            read.to_arrow(data_splits)?
        };

        Ok(Box::pin(async_stream::try_stream! {
            futures::pin_mut!(physical_stream);
            let mut projection = None;
            while let Some(batch) = physical_stream.next().await {
                let batch = batch?;
                if projection.is_none() {
                    projection = Some(output_read_type.iter().map(|field| {
                        let name = if field.id() == ROW_KIND_FIELD_ID {
                            if !has_primary_keys {
                                return Ok(None);
                            }
                            VALUE_KIND_FIELD_NAME
                        } else {
                            field.name()
                        };
                        batch.schema().index_of(name).map(Some).map_err(|error| crate::Error::DataInvalid {
                            message: format!("Audit read missing column '{name}': {error}"),
                            source: None,
                        })
                    }).collect::<crate::Result<Vec<_>>>()?);
                }
                let columns = output_read_type.iter().zip(projection.as_ref().unwrap())
                    .map(|(field, index)| {
                        let column: ArrayRef = match index {
                            None => Arc::new(StringArray::from(vec!["+I"; batch.num_rows()])),
                            Some(index) if field.id() == ROW_KIND_FIELD_ID =>
                                Arc::new(rowkind_array_from_column(batch.column(*index).as_ref())?),
                            Some(index) => batch.column(*index).clone(),
                        };
                        Ok(column)
                    }).collect::<crate::Result<Vec<_>>>()?;
                let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
                yield RecordBatch::try_new_with_options(audit_schema.clone(), columns, &options)
                    .map_err(|error| crate::Error::UnexpectedError {
                        message: format!("Failed to build audit log batch: {error}"),
                        source: Some(Box::new(error)),
                    })?;
            }
        }))
    }
}

// Legacy unknown delete counts and first-row level-0 files stay on the merge path.
fn audit_raw_convertible(split: &DataSplit, merge_engine: MergeEngine) -> bool {
    split.raw_convertible()
        && split.data_files().iter().all(|file| {
            file.delete_row_count == Some(0)
                && (merge_engine != MergeEngine::FirstRow || file.level != 0)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::table_read::tests::{file, split};

    #[test]
    fn test_audit_split_routing() {
        let raw = split(vec![file("a", 5, Some(0))], true);
        let merge = split(vec![file("a", 5, Some(0))], false);
        let legacy = split(vec![file("a", 5, None)], true);
        assert!(audit_raw_convertible(&raw, MergeEngine::Deduplicate));
        assert!(audit_raw_convertible(&raw, MergeEngine::FirstRow));
        assert!(!audit_raw_convertible(&merge, MergeEngine::Deduplicate));
        assert!(!audit_raw_convertible(&legacy, MergeEngine::Deduplicate));
        let level_zero = split(vec![file("a", 0, Some(0))], true);
        assert!(audit_raw_convertible(&level_zero, MergeEngine::Deduplicate));
        assert!(!audit_raw_convertible(&level_zero, MergeEngine::FirstRow));
    }
}
