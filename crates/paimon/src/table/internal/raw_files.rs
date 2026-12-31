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

use std::collections::{HashMap, HashSet};

use super::super::source::is_data_evolution_normal_file;
use super::super::DataSplit;
use crate::spec::{DataField, DataFileMeta, DataType, TableSchema};

fn compatible_fields<'a>(old: impl Iterator<Item = &'a DataField>, fields: &[DataField]) -> bool {
    let mut by_id = HashMap::new();
    let mut names = HashSet::new();
    for field in old {
        by_id.insert(field.id(), field);
        names.insert(field.name());
    }
    fields.iter().all(|field| match by_id.get(&field.id()) {
        Some(f) => f.name() == field.name() && compatible_type(f.data_type(), field.data_type()),
        // A nullable addition can be filled with nulls. A reused physical name cannot.
        None => {
            field.data_type().is_nullable()
                && field.default_value().is_none()
                && !names.contains(field.name())
        }
    })
}

fn compatible_type(old: &DataType, new: &DataType) -> bool {
    if old.is_nullable() && !new.is_nullable() {
        return false;
    }
    match (old, new) {
        (DataType::Row(a), DataType::Row(b)) => compatible_fields(a.fields().iter(), b.fields()),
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

/// One name-based external read. Only schema compatibility is shared across
/// splits. Partial writes and row coverage are properties of individual files.
pub struct RawFileProjection {
    fields: Vec<DataField>,
    projected: HashSet<String>,
    column_files: bool,
    compatible: HashMap<i64, bool>,
    supported: bool,
}

impl RawFileProjection {
    pub fn new(schema: &TableSchema, fields: &[DataField]) -> Self {
        let ids: HashSet<_> = schema.fields().iter().map(DataField::id).collect();
        let supported = fields
            .iter()
            .all(|field| ids.contains(&field.id()) && !field.data_type().is_blob_file_field());
        let projected = fields
            .iter()
            .filter(|f| !schema.partition_keys().iter().any(|k| k == f.name()))
            .map(|f| f.name().to_owned())
            .collect();
        Self {
            fields: fields.to_vec(),
            projected,
            column_files: schema.primary_keys().is_empty()
                && schema.core_options().data_evolution_enabled(),
            compatible: HashMap::new(),
            supported,
        }
    }

    /// Return files that independently cover the entire projection in scan order.
    pub fn files<'a>(&mut self, split: &'a DataSplit) -> Option<Vec<&'a DataFileMeta>> {
        if !self.supported
            || split.query_auth_required()
            || split.row_ranges().is_some()
            || split.scores().is_some()
            || split.is_streaming()
            || split
                .data_deletion_files()
                .is_some_and(|ds| ds.iter().any(Option::is_some))
            || (!self.column_files && split.convert_to_raw_files().is_none())
        {
            return None;
        }
        let mut selected = Vec::new();
        for (file, meta) in super::split_data_files(split) {
            let meta = meta.as_deref()?;
            let names = meta.values.as_ref()?;
            if self.column_files {
                let written = file.write_cols.as_ref().unwrap_or(names);
                let covered = written
                    .iter()
                    .filter(|name| self.projected.contains(*name))
                    .count();
                if !is_data_evolution_normal_file(file) || covered != self.projected.len() {
                    if covered > 0 {
                        return None;
                    }
                    continue;
                }
            }
            if !*self
                .compatible
                .entry(file.schema_id)
                .or_insert_with(|| compatible_fields(meta.fields.values(), &self.fields))
            {
                return None;
            }
            selected.push(file);
        }
        if selected.is_empty()
            || (self.column_files && !covers_split(&selected, split.data_files()))
        {
            return None;
        }
        Some(selected)
    }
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
