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

use super::record_batch;
use crate::table::referenced_files::collect_physical_files_summary_with_options;
use crate::table::Table;
use crate::Result;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::sync::{Arc, OnceLock};

pub(super) fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("manifest_file_count", DataType::Int64, false),
                Field::new("manifest_file_size", DataType::Int64, false),
                Field::new("data_file_count", DataType::Int64, false),
                Field::new("data_file_size", DataType::Int64, false),
                Field::new("index_file_count", DataType::Int64, false),
                Field::new("index_file_size", DataType::Int64, false),
            ]))
        })
        .clone()
}

pub(super) async fn read(table: &Table) -> Result<RecordBatch> {
    let s = collect_physical_files_summary_with_options(
        table.file_io(),
        table.location(),
        table.schema().partition_keys().len(),
        &table.schema().core_options(),
    )
    .await?;
    record_batch(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![s.manifest_file_count])),
            Arc::new(Int64Array::from(vec![s.manifest_file_size])),
            Arc::new(Int64Array::from(vec![s.data_file_count])),
            Arc::new(Int64Array::from(vec![s.data_file_size])),
            Arc::new(Int64Array::from(vec![s.index_file_count])),
            Arc::new(Int64Array::from(vec![s.index_file_size])),
        ],
    )
}
