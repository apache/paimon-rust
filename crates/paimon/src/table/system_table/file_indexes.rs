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

//! Java FileIndexesTable exposes one row per column index on each live file.

use std::sync::{Arc, OnceLock};

use arrow_array::builder::{BooleanBuilder, Int32Builder, Int64Builder, StringBuilder};
use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use crate::file_index::evaluator::{index_source, IndexSource};
use crate::file_index::FileIndexReadMode;
use crate::spec::{DataField, Predicate};
use crate::table::Table;
use crate::{Error, Result};

use super::{files, invalid, record_batch};

pub(super) fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("partition", DataType::Utf8, true),
                Field::new("bucket", DataType::Int32, false),
                Field::new("file_path", DataType::Utf8, false),
                Field::new("file_size_in_bytes", DataType::Int64, false),
                Field::new("record_count", DataType::Int64, false),
                Field::new("schema_id", DataType::Int64, false),
                Field::new("column_name", DataType::Utf8, false),
                Field::new("index_type", DataType::Utf8, false),
                Field::new("storage_type", DataType::Utf8, false),
                Field::new("index_file_path", DataType::Utf8, true),
                Field::new("index_size_in_bytes", DataType::Int64, false),
                Field::new("index_container_size_in_bytes", DataType::Int64, false),
                Field::new("is_empty", DataType::Boolean, false),
            ]))
        })
        .clone()
}

pub(super) async fn read(
    table: &Table,
    predicate: Option<&Predicate>,
    fields: &[DataField],
    roots: Option<&files::FilePathRoots>,
) -> Result<RecordBatch> {
    // Evaluate whole file-only conjuncts before opening an index. A mixed OR
    // must still see every file. SystemRead applies the complete predicate.
    let file_filters: Vec<_> = predicate
        .cloned()
        .into_iter()
        .flat_map(Predicate::split_and)
        .filter(|p| p.references_only_mapped_fields(&[Some(0), Some(1), Some(2)]))
        .collect();
    let file_schema = Arc::new(Schema::new(schema().fields()[..3].to_vec()));
    let partition_fields = table.schema().partition_fields();
    let mut partitions = StringBuilder::new();
    let mut buckets = Int32Builder::new();
    let mut paths = StringBuilder::new();
    let mut sizes = Int64Builder::new();
    let mut counts = Int64Builder::new();
    let mut schemas = Int64Builder::new();
    let mut columns = StringBuilder::new();
    let mut kinds = StringBuilder::new();
    let mut storage = StringBuilder::new();
    let mut index_paths = StringBuilder::new();
    let mut index_sizes = Int64Builder::new();
    let mut container_sizes = Int64Builder::new();
    let mut empty = BooleanBuilder::new();

    let plan = files::plan_files(table).await?;
    for split in plan.splits() {
        let partition = files::format_partition(split.partition(), &partition_fields)?;
        let files = split.data_files();
        let file_paths: Vec<_> = files
            .iter()
            .map(|file| files::file_path(split, file, roots))
            .collect();
        let mask = if file_filters.is_empty() {
            None
        } else {
            let batch = record_batch(
                file_schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![partition.as_deref(); files.len()])),
                    Arc::new(Int32Array::from(vec![split.bucket(); files.len()])),
                    Arc::new(StringArray::from_iter_values(&file_paths)),
                ],
            )?;
            crate::arrow::residual::evaluate_predicates_mask(
                &batch,
                &file_filters,
                &fields[..3],
                &fields[..3],
            )?
        };
        for (i, (file, path)) in files.iter().zip(file_paths).enumerate() {
            if mask.as_ref().is_some_and(|m| m.is_null(i) || !m.value(i)) {
                continue;
            }
            let Some(source) = index_source(split.bucket_path(), file)? else {
                continue;
            };
            let index_path = match &source {
                IndexSource::Embedded(_) => None,
                IndexSource::File(p) if file.external_path.is_some() => Some(p.clone()),
                IndexSource::File(p) => Some(files::display_path(p, roots)),
            };
            let index = source
                .read(table.file_io(), FileIndexReadMode::MetadataOnly)
                .await
                .map_err(|error| Error::FileIndexFormatInvalid {
                    message: format!(
                        "Failed to read file index metadata from {}: {error}",
                        index_path.as_deref().unwrap_or(&path)
                    ),
                })?;
            let container_size = i64::try_from(index.file_size)
                .map_err(|_| invalid("File index size exceeds BIGINT"))?;
            for (column, kind, length, is_empty) in index.index_metas() {
                partitions.append_option(partition.as_deref());
                buckets.append_value(split.bucket());
                paths.append_value(&path);
                sizes.append_value(file.file_size);
                counts.append_value(file.row_count);
                schemas.append_value(file.schema_id);
                columns.append_value(column);
                kinds.append_value(kind);
                storage.append_value(if index_path.is_some() {
                    "FILE"
                } else {
                    "EMBEDDED"
                });
                index_paths.append_option(index_path.as_deref());
                index_sizes.append_value(length);
                container_sizes.append_value(container_size);
                empty.append_value(is_empty);
            }
        }
    }

    record_batch(
        schema(),
        vec![
            Arc::new(partitions.finish()),
            Arc::new(buckets.finish()),
            Arc::new(paths.finish()),
            Arc::new(sizes.finish()),
            Arc::new(counts.finish()),
            Arc::new(schemas.finish()),
            Arc::new(columns.finish()),
            Arc::new(kinds.finish()),
            Arc::new(storage.finish()),
            Arc::new(index_paths.finish()),
            Arc::new(index_sizes.finish()),
            Arc::new(container_sizes.finish()),
            Arc::new(empty.finish()),
        ],
    )
}
