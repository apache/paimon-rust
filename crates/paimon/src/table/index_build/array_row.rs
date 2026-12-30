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

use super::fields::is_btree_supported_data_type;
use super::scalar::SortedIndexKeyRow;
use crate::spec::{extract_datum_from_array, CoreOptions, DataField, DataType, RowType};
use crate::table::bitmap_global_index_format::serialize_bitmap_datum;
use crate::{Error, Result};
use arrow_array::{Array, StructArray};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Clone)]
pub(in crate::table) struct ArrayRowKeys(Arc<[(usize, DataField)]>);

impl ArrayRowKeys {
    pub(super) fn metadata(&self, bounds: Vec<u8>) -> Vec<u8> {
        let mut meta = Vec::with_capacity(8 + self.0.len() * 4 + bounds.len());
        meta.extend(1i32.to_be_bytes());
        meta.extend((self.0.len() as i32).to_be_bytes());
        for (_, field) in self.0.iter() {
            meta.extend(field.id().to_be_bytes());
        }
        meta.extend(bounds);
        meta
    }

    pub(super) fn emit(
        &self,
        values: &StructArray,
        element: usize,
        row_id: i64,
        emit: &mut dyn FnMut(SortedIndexKeyRow) -> Result<()>,
    ) -> Result<()> {
        if values.is_null(element) {
            return Ok(());
        }
        for (position, field) in self.0.iter() {
            if let Some(datum) = extract_datum_from_array(
                values.column(*position),
                element,
                *position,
                field.data_type(),
            )? {
                // Java sorts the binary key including its big-endian field ID.
                let mut key = field.id().to_be_bytes().to_vec();
                key.extend(serialize_bitmap_datum(&datum, field.data_type()));
                emit((Some(key), row_id))?;
            }
        }
        Ok(())
    }
}

pub(in crate::table) fn array_row_keys(
    column: &DataField,
    options: &HashMap<String, String>,
) -> Result<Option<ArrayRowKeys>> {
    let Some(row) = row_element(column) else {
        return Ok(None);
    };
    let Some(mut fields) = selected_fields(column, row, options)? else {
        return Err(Error::ConfigInvalid {
            message: format!(
                "fields.{}.index-options must select fields for ARRAY<ROW>",
                column.name()
            ),
        });
    };
    fields.sort_unstable_by_key(|(_, field)| field.id());
    Ok(Some(ArrayRowKeys(fields.into())))
}

pub(crate) fn validate_array_row_index_options(
    fields: &[DataField],
    primary_keys: &[String],
    options: &HashMap<String, String>,
) -> Result<()> {
    let declared = CoreOptions::new(options).global_index_columns("multivalue");
    for column in fields {
        let Some(row) = row_element(column) else {
            continue;
        };
        if !primary_keys.is_empty() && declared.iter().any(|name| name == column.name()) {
            return Err(Error::ConfigInvalid {
                message: format!(
                    "Multivalue indexes on ARRAY<ROW> are not supported for primary-key tables: {}",
                    column.name()
                ),
            });
        }
        selected_fields(column, row, options)?;
    }
    Ok(())
}

pub(in crate::table) fn row_element(column: &DataField) -> Option<&RowType> {
    let DataType::Array(array) = column.data_type() else {
        return None;
    };
    match array.element_type() {
        DataType::Row(row) => Some(row),
        _ => None,
    }
}

fn selected_fields(
    column: &DataField,
    row: &RowType,
    options: &HashMap<String, String>,
) -> Result<Option<Vec<(usize, DataField)>>> {
    let key = format!("fields.{}.index-options", column.name());
    let Some(raw) = options.get(&key) else {
        return Ok(None);
    };
    // Selection is column-scoped. Options from another column or the table
    // default must never define the child coverage of this file.
    let scoped = HashMap::from([(key.clone(), raw.clone())]);
    let scoped = CoreOptions::new(&scoped).global_index_options("multivalue", column.name())?;
    let Some(names) = scoped.get("multivalue-index.fields") else {
        return Ok(None);
    };
    let mut ids = HashSet::new();
    let invalid = |message| Error::ConfigInvalid { message };
    let fields = names
        .split(',')
        .map(|name| {
            let name = name.trim();
            let (position, field) = row
                .fields()
                .iter()
                .enumerate()
                .find(|(_, field)| field.name() == name)
                .ok_or_else(|| invalid(format!("Unknown multivalue field '{name}' in {key}")))?;
            if !ids.insert(field.id()) {
                return Err(invalid(format!(
                    "Duplicate multivalue field '{name}' in {key}"
                )));
            }
            let ty = field.data_type();
            if !is_btree_supported_data_type(ty)
                && !matches!(ty, DataType::Binary(_) | DataType::VarBinary(_))
            {
                return Err(invalid(format!(
                    "Unsupported multivalue field '{name}' in {key}: {ty}"
                )));
            }
            Ok((position, field.clone()))
        })
        .collect::<Result<_>>()?;
    Ok(Some(fields))
}
