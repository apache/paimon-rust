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

//! Mirrors Java [AggregationFieldsTable](https://github.com/apache/paimon/blob/release-1.4/paimon-core/src/main/java/org/apache/paimon/table/system/AggregationFieldsTable.java).

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use crate::table::Table;
use crate::Result;
use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

pub(super) fn schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("field_name", DataType::Utf8, false),
                Field::new("field_type", DataType::Utf8, false),
                Field::new("function", DataType::Utf8, true),
                Field::new("function_options", DataType::Utf8, true),
                Field::new("comment", DataType::Utf8, true),
            ]))
        })
        .clone()
}

pub(super) fn read(table: &Table) -> Result<RecordBatch> {
    let table_schema = table.schema();
    let options = table_schema.options();
    let n = table_schema.fields().len();
    let mut field_names = Vec::with_capacity(n);
    let mut field_types = Vec::with_capacity(n);
    let mut functions = Vec::with_capacity(n);
    let mut function_options = Vec::with_capacity(n);
    let mut comments = Vec::with_capacity(n);
    for field in table_schema.fields() {
        field_names.push(field.name());
        field_types.push(field.data_type().to_string());
        let (keys, values) = field_scoped_options(options, field.name());
        functions.push(format!("[{}]", values.join(", ")));
        function_options.push(format!("[{}]", keys.join(", ")));
        comments.push(field.description());
    }

    super::record_batch(
        schema(),
        vec![
            Arc::new(StringArray::from(field_names)),
            Arc::new(StringArray::from(field_types)),
            Arc::new(StringArray::from(functions)),
            Arc::new(StringArray::from(function_options)),
            Arc::new(StringArray::from(comments)),
        ],
    )
}

/// Keys and values of the options scoped to `fields.<field_name>.*`, mirroring
/// Java `AggregationFieldsTable.extractFieldMultimap`. Java renders each as a
/// collection `toString` (`[a, b]`); we sort by key so the output is stable
/// (Java iterates its options map in unspecified order — single-option fields,
/// the common case, render identically either way).
fn field_scoped_options(
    options: &HashMap<String, String>,
    field_name: &str,
) -> (Vec<String>, Vec<String>) {
    let mut pairs: Vec<(&String, &String)> = options
        .iter()
        .filter(|(key, _)| {
            let parts: Vec<&str> = key.split('.').collect();
            parts.len() > 2 && parts[0] == "fields" && parts[1] == field_name
        })
        .collect();
    pairs.sort_by(|a, b| a.0.cmp(b.0));
    let keys = pairs.iter().map(|(k, _)| (*k).clone()).collect();
    let values = pairs.iter().map(|(_, v)| (*v).clone()).collect();
    (keys, values)
}
