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

//! Mirrors Java [StatisticTable](https://github.com/apache/paimon/blob/release-2.1/paimon-core/src/main/java/org/apache/paimon/table/system/StatisticTable.java).

use std::io::{self, Write};
use std::sync::{Arc, OnceLock};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::ser::{Formatter, PrettyFormatter, Serializer};

use crate::table::SnapshotRead;
use crate::Result;

pub(super) fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("snapshot_id", DataType::Int64, false),
                Field::new("schema_id", DataType::Int64, false),
                Field::new("mergedRecordCount", DataType::Int64, true),
                Field::new("mergedRecordSize", DataType::Int64, true),
                Field::new("colstat", DataType::Utf8, true),
            ]))
        })
        .clone()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Statistics {
    snapshot_id: i64,
    schema_id: i64,
    // Java declares both fields nullable but calls getAsLong() on both when reading a row.
    merged_record_count: i64,
    merged_record_size: i64,
    col_stats: Option<IndexMap<String, ColStats>>,
}

// Java serializes the original string representations of min and max in colstat.
#[serde_with::skip_serializing_none]
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ColStats {
    col_id: i32,
    distinct_count: Option<i64>,
    min: Option<String>,
    max: Option<String>,
    null_count: Option<i64>,
    avg_len: Option<i64>,
    max_len: Option<i64>,
}

pub(super) async fn read(table: &SnapshotRead) -> Result<RecordBatch> {
    let snapshot = table.resolve_read_snapshot().await?;
    let Some(name) = snapshot.as_ref().and_then(|s| s.statistics()) else {
        return Ok(RecordBatch::new_empty(schema()));
    };

    // Statistics can be inherited. Their IDs describe the analyzed data, not the referring snapshot.
    let stats: Statistics = table.read_statistics_file(name).await?;
    let colstat = column_json(&stats.col_stats)?;
    super::record_batch(
        schema(),
        vec![
            Arc::new(Int64Array::from(vec![stats.snapshot_id])),
            Arc::new(Int64Array::from(vec![stats.schema_id])),
            Arc::new(Int64Array::from(vec![stats.merged_record_count])),
            Arc::new(Int64Array::from(vec![stats.merged_record_size])),
            Arc::new(StringArray::from(vec![colstat])),
        ],
    )
}

// colstat is a string column, so Java's JsonSerdeUtil whitespace is observable.
fn column_json(columns: &Option<IndexMap<String, ColStats>>) -> Result<String> {
    if columns.as_ref().is_some_and(IndexMap::is_empty) {
        return Ok("{ }".into());
    }
    let mut serializer =
        Serializer::with_formatter(Vec::new(), ColStatsFormatter(PrettyFormatter::new()));
    columns
        .serialize(&mut serializer)
        .map_err(|e| super::invalid(e.to_string()))?;
    String::from_utf8(serializer.into_inner()).map_err(|e| super::invalid(e.to_string()))
}

struct ColStatsFormatter(PrettyFormatter<'static>);

impl Formatter for ColStatsFormatter {
    fn begin_object<W: ?Sized + Write>(&mut self, writer: &mut W) -> io::Result<()> {
        self.0.begin_object(writer)
    }

    fn end_object<W: ?Sized + Write>(&mut self, writer: &mut W) -> io::Result<()> {
        self.0.end_object(writer)
    }

    fn begin_object_key<W: ?Sized + Write>(
        &mut self,
        writer: &mut W,
        first: bool,
    ) -> io::Result<()> {
        self.0.begin_object_key(writer, first)
    }

    fn begin_object_value<W: ?Sized + Write>(&mut self, writer: &mut W) -> io::Result<()> {
        writer.write_all(b" : ")
    }

    fn end_object_value<W: ?Sized + Write>(&mut self, writer: &mut W) -> io::Result<()> {
        self.0.end_object_value(writer)
    }
}
