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

//! Stream CoW DML candidates with positions in the writer's captured file index.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    ArrayRef, Int32Array, RecordBatch, RecordBatchOptions, UInt32Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::ExecutionPlan;
use futures::{stream, StreamExt, TryStreamExt};
use paimon::resource::ResourceContext;
use paimon::spec::DataField;
use paimon::table::{FileInfo, Table};

use crate::error::to_datafusion_error;
use crate::filter_pushdown::{analyze_filters, classify_filter_pushdown};

pub(crate) const FILE: &str = "__paimon_file_idx";
pub(crate) const OFFSET: &str = "__paimon_row_offset";

#[derive(Debug)]
pub(crate) struct CowTargetTable {
    table: Table,
    files: Arc<[FileInfo]>,
    schema: SchemaRef,
    partition_fields: Vec<DataField>,
}

impl CowTargetTable {
    pub(crate) fn try_new(table: &Table, files: Arc<[FileInfo]>) -> DFResult<Self> {
        let read_schema = paimon::arrow::build_read_arrow_schema(table.schema().fields())
            .map_err(to_datafusion_error)?;
        let fields = read_schema.fields().iter().cloned().chain([
            Arc::new(Field::new(FILE, DataType::Int32, false)),
            Arc::new(Field::new(OFFSET, DataType::UInt32, false)),
        ]);
        // Read-time grants may change the partition values visible to SQL.
        let partition_fields = if table.schema().core_options().query_auth_enabled() {
            vec![]
        } else {
            table.schema().partition_fields()
        };
        Ok(Self {
            table: table.clone(),
            files,
            schema: Arc::new(Schema::new(fields.collect::<Vec<_>>())),
            partition_fields,
        })
    }
}

#[async_trait]
impl TableProvider for CowTargetTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|filter| classify_filter_pushdown(filter, &self.partition_fields, true, |_| false))
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let projection = projection
            .cloned()
            .unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&projection)?);
        let predicate = analyze_filters(filters, &self.partition_fields, true).pushed_predicate;
        let file_indices: Vec<_> = self
            .files
            .iter()
            .enumerate()
            .filter(|(_, file)| {
                predicate.as_ref().is_none_or(|predicate| {
                    file.partition_may_match(predicate, self.partition_fields.len())
                })
            })
            .map(|(idx, _)| idx)
            .collect();

        if file_indices.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }

        let data_fields = self.table.schema().fields();
        let read_fields: Arc<[_]> = projection
            .iter()
            .filter_map(|&idx| data_fields.get(idx).cloned())
            .collect();
        let projection: Arc<[_]> = projection.into();
        let files_per_partition = file_indices
            .len()
            .div_ceil(state.config().target_partitions().max(1));
        let partitions = file_indices
            .chunks(files_per_partition)
            .enumerate()
            .map(|(partition, file_indices)| {
                Arc::new(CowTargetPartition {
                    table: self.table.clone(),
                    files: Arc::clone(&self.files),
                    partition,
                    file_indices: file_indices.into(),
                    read_fields: Arc::clone(&read_fields),
                    projection: Arc::clone(&projection),
                    schema: Arc::clone(&schema),
                }) as Arc<dyn PartitionStream>
            })
            .collect();
        Ok(Arc::new(StreamingTableExec::try_new(
            schema,
            partitions,
            None,
            std::iter::empty(),
            false,
            None,
        )?))
    }
}

#[derive(Debug, Clone)]
struct CowTargetPartition {
    table: Table,
    files: Arc<[FileInfo]>,
    partition: usize,
    file_indices: Arc<[usize]>,
    read_fields: Arc<[DataField]>,
    projection: Arc<[usize]>,
    schema: SchemaRef,
}

impl PartitionStream for CowTargetPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let partition = self.clone();
        let batches = stream::once(async move {
            let resources = crate::memory::reader_resources(&ctx, partition.partition)
                .map_err(to_datafusion_error)?;
            Ok::<_, DataFusionError>(
                stream::iter(0..partition.file_indices.len())
                    .map(move |index| {
                        partition.read_file(partition.file_indices[index], &resources)
                    })
                    .try_flatten(),
            )
        })
        .try_flatten();
        Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        ))
    }
}

impl CowTargetPartition {
    fn read_file(
        &self,
        file_idx: usize,
        resources: &ResourceContext,
    ) -> DFResult<SendableRecordBatchStream> {
        let split = self.files[file_idx]
            .to_split()
            .map_err(to_datafusion_error)?;
        let read = self
            .table
            .new_read_builder()
            .with_read_type(self.read_fields.to_vec())
            .with_resources(resources.clone())
            .new_read()
            .map_err(to_datafusion_error)?;
        // Keep every physical row in the reader. SQL applies WHERE above this scan after
        // offsets have been attached. Partition pruning can only skip whole files.
        let input = read.to_arrow(&[split]).map_err(to_datafusion_error)?;
        let data_len = self.table.schema().fields().len();
        let schema = Arc::clone(&self.schema);
        let projection = Arc::clone(&self.projection);
        let file_idx = i32::try_from(file_idx).map_err(|_| {
            DataFusionError::Internal(format!("file index {file_idx} exceeds i32 range"))
        })?;
        let mut offset = 0u32;
        let batches = input.map(move |batch| {
            let batch = batch.map_err(to_datafusion_error)?;
            let num_rows = batch.num_rows();
            let end = u32::try_from(num_rows)
                .ok()
                .and_then(|rows| offset.checked_add(rows))
                .ok_or_else(|| {
                    DataFusionError::Internal("CoW row offset exceeds u32 range".into())
                })?;
            let mut data = batch.columns().iter().cloned();
            let columns = projection
                .iter()
                .map(|&idx| -> DFResult<ArrayRef> {
                    if idx == data_len {
                        Ok(Arc::new(Int32Array::from(vec![file_idx; num_rows])))
                    } else if idx == data_len + 1 {
                        Ok(Arc::new(UInt32Array::from_iter_values(offset..end)))
                    } else {
                        data.next().ok_or_else(|| {
                            DataFusionError::Internal(
                                "CoW reader returned fewer columns than projected".into(),
                            )
                        })
                    }
                })
                .collect::<DFResult<Vec<_>>>()?;
            offset = end;
            let options = RecordBatchOptions::new().with_row_count(Some(num_rows));
            Ok(RecordBatch::try_new_with_options(
                Arc::clone(&schema),
                columns,
                &options,
            )?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            batches,
        )))
    }
}
