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

//! Current-state log views and split-local streaming binlog packing.

use super::{arrow_error, invalid, SystemRead};
use crate::spec::{ArrayType, DataField, DataType, ROW_KIND_FIELD_ID, SEQUENCE_NUMBER_FIELD_ID};
use crate::table::{ArrowRecordBatchStream, AuditLogRead, AuditLogTable, Table};
use crate::Result;
use arrow_array::{Array, ListArray, RecordBatch, RecordBatchOptions, StringArray, UInt32Array};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType as ArrowType, SchemaRef};
use futures::TryStreamExt;
use std::sync::Arc;

pub(super) fn schema(table: &Table, binlog: bool) -> Result<(Vec<DataField>, SchemaRef)> {
    // Reject event windows before the audit planner merges versions of a key.
    if binlog && table.schema().core_options().has_incremental_scan() {
        return Err(crate::Error::Unsupported {
            message: "Streaming binlog update pairs require a changelog reader".into(),
        });
    }
    let mut fields = AuditLogTable::new(table.clone()).fields()?;
    if binlog {
        wrap_data_fields(&mut fields)?;
    }
    let schema = crate::arrow::build_target_arrow_schema(&fields)?;
    Ok((fields, schema))
}

fn is_data_field(field: &DataField) -> bool {
    !matches!(field.id(), ROW_KIND_FIELD_ID | SEQUENCE_NUMBER_FIELD_ID)
}

pub(in crate::table) fn wrap_data_fields(fields: &mut [DataField]) -> Result<()> {
    for field in fields {
        if is_data_field(field) {
            let element = field.data_type().copy_with_nullable(true)?;
            *field = field
                .clone()
                .with_data_type(DataType::Array(ArrayType::new(element)));
        }
    }
    Ok(())
}

impl SystemRead {
    pub(super) async fn read_log(&self, needed: Option<Vec<usize>>) -> Result<RecordBatch> {
        let mut fields = AuditLogTable::new(self.table.table.as_ref().clone()).fields()?;
        // Read each projected or filtered column once. Restore duplicates and
        // caller order after the residual has consumed its extra columns.
        let projection = needed.map(|mut indices| {
            indices.sort_unstable();
            indices.dedup();
            fields = indices.iter().map(|&i| fields[i].clone()).collect();
            self.projection
                .iter()
                .flatten()
                .map(|i| indices.binary_search(i).unwrap())
                .collect::<Vec<_>>()
        });
        let mut builder = self.table.new_read_builder();
        builder.with_read_type(
            fields
                .iter()
                .filter(|f| is_data_field(f))
                .cloned()
                .collect(),
        );
        let scan = builder.new_audit_scan();
        let plans = scan.plan_branches().await?;
        let mut remaining = self.limit;
        let mut batches = Vec::new();
        for (table, plan) in plans {
            if remaining == Some(0) || plan.splits().is_empty() {
                continue;
            }
            let mut builder = table.new_read_builder();
            builder.with_read_type(scan.branch_read_type(&table, &fields));
            if let Some(limit) = remaining.filter(|_| self.predicate.is_none()) {
                builder.with_limit(limit);
            }
            let read = AuditLogRead::new(builder.new_read()?)?;
            let mut stream = if self.name == "binlog" {
                read.to_binlog_arrow(plan.splits())?
            } else {
                read.to_arrow(plan.splits())?
            };
            while let Some(batch) = stream.try_next().await? {
                let batch = self.finish_batch(batch, projection.as_deref(), remaining)?;
                remaining = remaining.map(|limit| limit - batch.num_rows());
                if batch.num_rows() > 0 {
                    batches.push(batch);
                }
                if remaining == Some(0) {
                    break;
                }
            }
        }
        arrow_select::concat::concat_batches(&self.schema(), &batches).map_err(arrow_error)
    }
}

// Java BinlogTable wraps each data value (even null) in a singleton array.
pub(in crate::table) fn binlog_stream(
    stream: ArrowRecordBatchStream,
    mut fields: Vec<DataField>,
) -> Result<ArrowRecordBatchStream> {
    wrap_data_fields(&mut fields)?;
    let schema = crate::arrow::build_target_arrow_schema(&fields)?;
    Ok(Box::pin(stream.and_then(move |batch| {
        let schema = schema.clone();
        async move {
            let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(1, batch.num_rows()));
            binlog_batch(&batch, schema, offsets)
        }
    })))
}

// Java PackChangelogReader consumes the next row after -U, regardless of
// its kind or key. Only the end of this split can complete a lone -U.
pub(in crate::table) fn pack_binlog_split(
    mut stream: ArrowRecordBatchStream,
    schema: SchemaRef,
) -> ArrowRecordBatchStream {
    Box::pin(async_stream::try_stream! {
        let mut pending: Option<RecordBatch> = None;
        while let Some(mut batch) = stream.try_next().await? {
            if batch.num_rows() == 0 {
                continue;
            }
            if let Some(before) = pending.take() {
                // Only copy the two boundary rows, not the entire next batch.
                let pair = arrow_select::concat::concat_batches(
                    &batch.schema(), &[before, batch.slice(0, 1)],
                ).map_err(arrow_error)?;
                yield binlog_batch(&pair, schema.clone(), OffsetBuffer::from_lengths([2]))?;
                batch = batch.slice(1, batch.num_rows() - 1);
            }
            let kinds = batch.column(0).as_any().downcast_ref::<StringArray>()
                .ok_or_else(|| invalid("Expected UTF-8 audit rowkind"))?;
            let mut offsets = Vec::with_capacity(batch.num_rows() + 1);
            offsets.push(0);
            let mut row = 0;
            while row < batch.num_rows() {
                let before = kinds.value(row) == "-U";
                if before && row + 1 == batch.num_rows() {
                    // A slice would pin all input buffers until the next batch.
                    pending = Some(arrow_select::take::take_record_batch(
                        &batch, &UInt32Array::from(vec![row as u32]),
                    ).map_err(arrow_error)?);
                    break;
                }
                row += if before { 2 } else { 1 };
                offsets.push(i32::try_from(row).map_err(|_| invalid("Binlog list offset overflow"))?);
            }
            if row > 0 {
                yield binlog_batch(&batch.slice(0, row), schema.clone(), OffsetBuffer::new(offsets.into()))?;
            }
        }
        if let Some(last) = pending {
            yield binlog_batch(&last, schema, OffsetBuffer::from_lengths([1]))?;
        }
    })
}

fn binlog_batch(
    batch: &RecordBatch,
    schema: SchemaRef,
    offsets: OffsetBuffer<i32>,
) -> Result<RecordBatch> {
    let rows = offsets.len() - 1;
    let mut columns = batch.columns().to_vec();
    for (field, column) in schema.fields().iter().zip(&mut columns) {
        if let ArrowType::List(element) = field.data_type() {
            *column = Arc::new(
                ListArray::try_new(element.clone(), offsets.clone(), column.clone(), None)
                    .map_err(arrow_error)?,
            );
        } else if rows != batch.num_rows() {
            // The last image supplies rowkind and the first supplies the sequence.
            let rowkind = field.name() == crate::spec::ROW_KIND_FIELD_NAME;
            let indices = UInt32Array::from_iter_values(offsets.windows(2).map(|range| {
                if rowkind {
                    (range[1] - 1) as u32
                } else {
                    range[0] as u32
                }
            }));
            *column =
                arrow_select::take::take(column.as_ref(), &indices, None).map_err(arrow_error)?;
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(arrow_error)
}
