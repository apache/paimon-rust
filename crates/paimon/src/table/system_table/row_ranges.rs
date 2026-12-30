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

//! Independently rewritable Data Evolution ranges, as in Java RowRangesTable.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::{record_batch, row_string_cast::format_row_as_java_cast_string};
use crate::table::source::merge_file_ranges;
use crate::table::SnapshotRead;
use crate::Result;

pub(super) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("partition", DataType::Utf8, false),
        Field::new("start_row_id", DataType::Int64, false),
        Field::new("end_row_id", DataType::Int64, false),
        Field::new("file_count", DataType::Int64, false),
        Field::new("file_size_in_bytes", DataType::Int64, false),
        Field::new("snapshot_id", DataType::Int64, false),
    ]))
}

pub(super) async fn read(table: &SnapshotRead) -> Result<RecordBatch> {
    let (plan, snapshot) = table
        .new_read_builder()
        .new_scan()
        .with_scan_all_files()
        .plan_full_snapshot()
        .await?;
    let Some(snapshot) = snapshot else {
        return Ok(RecordBatch::new_empty(schema()));
    };

    // A partition can span several splits. Group by its binary identity before
    // rendering it, since two different partitions can have the same display text.
    let mut partitions = BTreeMap::new();
    for split in plan.splits() {
        let (_, files) = partitions
            .entry(split.partition().to_serialized_bytes())
            .or_insert_with(|| (split.partition(), Vec::new()));
        files.extend(split.data_files());
    }

    let fields = table.schema().partition_fields();
    let mut names = Vec::new();
    let mut starts = Vec::new();
    let mut ends = Vec::new();
    let mut counts = Vec::new();
    let mut sizes = Vec::new();
    for (partition, files) in partitions.into_values() {
        let name = format_row_as_java_cast_string(partition, &fields)?;
        for (start, end, count, size) in merge_file_ranges(files)? {
            names.push(name.clone());
            starts.push(start);
            ends.push(end);
            counts.push(count);
            sizes.push(size);
        }
    }
    let ids = vec![snapshot.id(); names.len()];
    record_batch(
        schema(),
        vec![
            Arc::new(StringArray::from(names)),
            Arc::new(Int64Array::from(starts)),
            Arc::new(Int64Array::from(ends)),
            Arc::new(Int64Array::from(counts)),
            Arc::new(Int64Array::from(sizes)),
            Arc::new(Int64Array::from(ids)),
        ],
    )
}
