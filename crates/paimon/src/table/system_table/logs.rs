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

//! Current-state audit and binlog views share the audit scan and its merge semantics.

use super::{arrow_error, invalid, SystemRead};
use crate::spec::{ArrayType, DataField, DataType};
use crate::table::{AuditLogTable, Table};
use crate::Result;
use arrow_array::{ListArray, RecordBatch};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType as ArrowType, SchemaRef};
use futures::TryStreamExt;
use std::sync::Arc;

pub(super) fn schema(table: &Table, binlog: bool) -> Result<(Vec<DataField>, SchemaRef)> {
    let mut fields = AuditLogTable::new(table.clone()).fields()?;
    if binlog {
        let special = fields.len() - table.schema().fields().len();
        for field in &mut fields[special..] {
            let element = field.data_type().copy_with_nullable(true)?;
            *field = field
                .clone()
                .with_data_type(DataType::Array(ArrayType::new(element)));
        }
    }
    let schema = crate::arrow::build_target_arrow_schema(&fields)?;
    Ok((fields, schema))
}

impl SystemRead {
    pub(super) async fn read_log(&self) -> Result<RecordBatch> {
        let audit = AuditLogTable::new(self.table.clone());
        let plan = audit.new_scan().plan().await?;
        if self.name == "binlog" && plan.splits().iter().any(|split| split.is_streaming()) {
            return Err(crate::Error::Unsupported {
                message: "Streaming binlog update pairs require a changelog reader".into(),
            });
        }
        let mut stream = audit.new_read()?.to_arrow(plan.splits())?;
        let mut remaining = self.limit;
        let mut batches = Vec::new();
        while let Some(mut batch) = stream.try_next().await? {
            if self.name == "binlog" {
                batch = self.binlog_batch(batch)?;
            }
            let batch = self.finish_batch(batch, remaining)?;
            remaining = remaining.map(|limit| limit - batch.num_rows());
            if batch.num_rows() > 0 {
                batches.push(batch);
            }
            if remaining == Some(0) {
                break;
            }
        }
        arrow_select::concat::concat_batches(&self.schema(), &batches).map_err(arrow_error)
    }

    // Java BinlogTable wraps each data value (even null) in a singleton array
    // for batch splits. The row kind and optional sequence number stay scalar.
    fn binlog_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let mut columns = batch.columns().to_vec();
        let special = self.fields.len() - self.table.schema().fields().len();
        let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(1, batch.num_rows()));
        for (index, column) in columns.iter_mut().enumerate().skip(special) {
            let ArrowType::List(element) = self.full_schema.field(index).data_type() else {
                return Err(invalid("Expected binlog array field"));
            };
            *column = Arc::new(
                ListArray::try_new(element.clone(), offsets.clone(), column.clone(), None)
                    .map_err(arrow_error)?,
            );
        }
        RecordBatch::try_new(self.full_schema.clone(), columns).map_err(arrow_error)
    }
}
