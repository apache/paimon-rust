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

//! Raw column-file selection for readers which bind by physical column name.

use super::super::source::is_data_evolution_normal_file;
use super::super::DataSplit;
use crate::spec::{DataField, DataFileMeta, DataType, TableSchema};

fn compatible_fields<'a>(
    old: impl Iterator<Item = &'a DataField> + Clone,
    fields: &[&DataField],
) -> bool {
    fields.iter().all(|field| {
        match old.clone().find(|f| f.id() == field.id()) {
            Some(f) => {
                f.name() == field.name() && compatible_type(f.data_type(), field.data_type())
            }
            // A newly added field can be filled with nulls. A reused physical name cannot.
            None => {
                field.data_type().is_nullable()
                    && field.default_value().is_none()
                    && !old.clone().any(|f| f.name() == field.name())
            }
        }
    })
}

fn compatible_type(old: &DataType, new: &DataType) -> bool {
    if old.is_nullable() && !new.is_nullable() {
        return false;
    }
    match (old, new) {
        (DataType::Row(a), DataType::Row(b)) => {
            compatible_fields(a.fields().iter(), &b.fields().iter().collect::<Vec<_>>())
        }
        (DataType::Array(a), DataType::Array(b)) => {
            compatible_type(a.element_type(), b.element_type())
        }
        (DataType::Map(a), DataType::Map(b)) => {
            compatible_type(a.key_type(), b.key_type())
                && compatible_type(a.value_type(), b.value_type())
        }
        (DataType::Vector(a), DataType::Vector(b)) => {
            a.length() == b.length() && compatible_type(a.element_type(), b.element_type())
        }
        (DataType::Int(_), DataType::BigInt(_)) => true,
        (DataType::Time(_), _) => false,
        _ => old.equals_ignore_nullable(new),
    }
}

/// Select complete files that can be read by name without Paimon row processing.
/// The consumer must still support each returned file's physical format.
pub fn convert_to_raw_files<'a>(
    split: &'a DataSplit,
    schema: &TableSchema,
    columns: Option<&[String]>,
) -> Option<Vec<&'a DataFileMeta>> {
    if split.query_auth_required()
        || split.row_ranges().is_some()
        || split.scores().is_some()
        || split.is_streaming()
        || split
            .data_deletion_files()
            .is_some_and(|ds| ds.iter().any(Option::is_some))
    {
        return None;
    }
    let fields: Vec<_> = match columns {
        Some(names) => names
            .iter()
            .map(|n| schema.fields().iter().find(|f| f.name() == n))
            .collect::<Option<_>>()?,
        None => schema.fields().iter().collect(),
    };
    if fields.iter().any(|f| f.data_type().is_blob_file_field()) {
        return None;
    }
    // Projection pruning can leave a raw-convertible DE split containing
    // only normal files. Each file still has its own physical write columns.
    let column_files =
        schema.primary_keys().is_empty() && schema.core_options().data_evolution_enabled();
    if !column_files && !split.raw_convertible() {
        return None;
    }
    let projected = fields
        .iter()
        .filter(|f| !schema.partition_keys().iter().any(|k| k == f.name()))
        .map(|f| f.name())
        .collect::<Vec<_>>();
    let mut selected = Vec::new();
    let mut checked = std::collections::HashSet::new();
    for (file, meta) in super::split_data_files(split) {
        let meta = meta.as_deref()?;
        let names = meta.values.as_ref()?;
        if column_files {
            let written = file.write_cols.as_ref().unwrap_or(names);
            let covered = projected
                .iter()
                .filter(|name| written.iter().any(|n| n == **name))
                .count();
            if !is_data_evolution_normal_file(file) || covered != projected.len() {
                if covered > 0 {
                    return None;
                }
                continue;
            }
        }
        if checked.insert(file.schema_id) && !compatible_fields(meta.fields.values(), &fields) {
            return None;
        }
        selected.push(file);
    }
    if selected.is_empty() || (column_files && !covers_split(&selected, split.data_files())) {
        return None;
    }
    Some(selected)
}

// Covering files may roll at different boundaries from BLOB and vector files.
// Require disjoint coverage of every row in the split, including old schema ranges.
fn covers_split(selected: &[&DataFileMeta], files: &[DataFileMeta]) -> bool {
    let Some(mut ranges) = selected
        .iter()
        .map(|f| f.row_id_range())
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    ranges.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::new();
    for (start, end) in ranges {
        if let Some((_, prior)) = merged.last_mut() {
            if start <= *prior {
                return false;
            }
            if prior.checked_add(1) == Some(start) {
                *prior = end;
                continue;
            }
        }
        merged.push((start, end));
    }
    files.iter().all(|file| {
        file.row_id_range().is_some_and(|(start, end)| {
            let i = merged.partition_point(|&(_, to)| to < start);
            merged
                .get(i)
                .is_some_and(|&(from, to)| from <= start && end <= to)
        })
    })
}
