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

use std::sync::Arc;

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, RecordBatchOptions, StringArray, StringViewArray,
};
use arrow_schema::{DataType as ArrowType, SchemaRef};
use futures::StreamExt;

use super::{ArrowRecordBatchStream, ObjectEntry, ObjectTable, Table};
use crate::arrow::format::FilePredicates;
use crate::arrow::residual::filter_record_batch_by_predicates;
use crate::spec::{DataField, Predicate};
use crate::{DataSplit, Error, Result};

#[derive(Debug, Clone)]
pub(super) struct ObjectTableRead<'a> {
    pub(super) table: &'a Table,
    pub(super) fields: Vec<DataField>,
    pub(super) predicates: Vec<Predicate>,
    pub(super) limit: Option<usize>,
}

impl ObjectTableRead<'_> {
    pub(super) fn to_arrow(&self, splits: &[DataSplit]) -> Result<ArrowRecordBatchStream> {
        let object = self.table.object_table_for_read()?.clone();
        if splits.iter().any(|split| {
            split.object_location() != Some(object.location()) || split.query_auth_required()
        }) {
            return Err(Error::DataInvalid {
                message: "Expected splits for this object table directory".into(),
                source: None,
            });
        }
        super::row_id_predicate::reject_row_id_filter(&self.predicates, "object tables")?;
        let fields = self.table.schema().fields();
        let projection = self
            .fields
            .iter()
            .map(|field| {
                fields
                    .iter()
                    .position(|source| {
                        source.name() == field.name()
                            && crate::spec::matches_read_nullability(
                                source.data_type(),
                                field.data_type(),
                            )
                    })
                    .ok_or_else(|| Error::DataInvalid {
                        message: format!("Unknown object table field '{}'", field.name()),
                        source: None,
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let needs_filter = !self.predicates.is_empty();
        let output_schema = crate::arrow::build_target_arrow_schema(&self.fields)?;
        let (scan_fields, scan_projection, schema) = if needs_filter {
            (
                fields.to_vec(),
                (0..fields.len()).collect(),
                crate::arrow::build_target_arrow_schema(fields)?,
            )
        } else {
            (
                self.fields.clone(),
                projection.clone(),
                output_schema.clone(),
            )
        };
        let filters = FilePredicates {
            predicates: self.predicates.clone(),
            row_filter_factory: None,
            file_fields: fields.to_vec(),
        };
        let split_count = splits.len();
        let batch_size = self.table.schema().core_options().read_batch_size()?;
        let mut remaining = self.limit;
        Ok(async_stream::try_stream! {
            for _ in 0..split_count {
                if remaining == Some(0) {
                    break;
                }
                let listing_limit = if needs_filter { None } else { remaining };
                let mut batches = object.stream_objects(listing_limit).await?.chunks(batch_size);
                while let Some(chunk) = batches.next().await {
                    let entries = chunk.into_iter().collect::<Result<Vec<_>>>()?;
                    let mut batch = ObjectTable::entries_to_batch(&entries, &scan_projection, &schema)?;
                    if needs_filter {
                        batch = filter_record_batch_by_predicates(batch, &filters, &scan_fields)?;
                        // Filtering uses the source schema. Restore the requested nullability.
                        batch = batch.project(&projection)
                            .and_then(|batch| batch.with_schema(output_schema.clone()))
                            .map_err(arrow_error)?;
                    }
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    if let Some(rows) = &mut remaining {
                        if batch.num_rows() > *rows {
                            batch = batch.slice(0, *rows);
                        }
                        *rows -= batch.num_rows();
                    }
                    yield batch;
                    if remaining == Some(0) {
                        break;
                    }
                }
            }
        }.boxed())
    }
}

fn arrow_error(source: arrow_schema::ArrowError) -> Error {
    Error::DataInvalid {
        message: format!("Failed to project object metadata: {source}"),
        source: Some(Box::new(source)),
    }
}

impl ObjectTable {
    /// Materialize projected object metadata using the caller's Arrow schema.
    pub fn entries_to_batch(
        entries: &[ObjectEntry],
        projection: &[usize],
        schema: &SchemaRef,
    ) -> Result<RecordBatch> {
        if projection.len() != schema.fields().len() {
            return Err(Error::DataInvalid {
                message: "Object metadata projection does not match the Arrow schema".into(),
                source: None,
            });
        }
        let columns = projection
            .iter()
            .zip(schema.fields())
            .map(|(&source, field)| -> Result<ArrayRef> {
                let data_type = field.data_type();
                Ok(match source {
                    0 => object_string_array(
                        entries.iter().map(|entry| Some(entry.path())),
                        data_type,
                    ),
                    1 => object_string_array(
                        entries.iter().map(|entry| Some(entry.name())),
                        data_type,
                    ),
                    2 => Arc::new(Int64Array::from_iter_values(
                        entries.iter().map(ObjectEntry::length),
                    )),
                    3 => Arc::new(Int64Array::from_iter_values(
                        entries.iter().map(ObjectEntry::mtime),
                    )),
                    4 => Arc::new(Int64Array::from_iter_values(
                        entries.iter().map(ObjectEntry::atime),
                    )),
                    5 => object_string_array(entries.iter().map(ObjectEntry::owner), data_type),
                    index => {
                        return Err(Error::DataInvalid {
                            message: format!(
                                "Object table projection index {index} is out of range"
                            ),
                            source: None,
                        })
                    }
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(entries.len()));
        RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options).map_err(|source| {
            Error::DataInvalid {
                message: format!("Failed to build object metadata batch: {source}"),
                source: Some(Box::new(source)),
            }
        })
    }
}

fn object_string_array<'a>(
    values: impl Iterator<Item = Option<&'a str>>,
    data_type: &ArrowType,
) -> ArrayRef {
    if *data_type == ArrowType::Utf8View {
        Arc::new(values.collect::<StringViewArray>())
    } else {
        Arc::new(values.collect::<StringArray>())
    }
}
