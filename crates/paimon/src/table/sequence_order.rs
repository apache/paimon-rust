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

//! Shared sort keys for user-defined sequence fields at flush and merge time.

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BinaryArray, Int32Array, ListArray, StructArray};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{ArrowError, DataType, Field};
use std::sync::Arc;

pub(super) fn key_type(data_type: &DataType) -> DataType {
    if data_type.is_nested() {
        DataType::Binary
    } else {
        data_type.clone()
    }
}

/// Java reverses the ordering of the whole non-null value for DESC. Arrow
/// applies the requested null order to children as well. Encode nested values
/// in ascending order first, keeping top-level nulls out of the encoded key.
pub(super) fn key(column: &ArrayRef) -> crate::Result<ArrayRef> {
    if !column.data_type().is_nested() {
        return Ok(column.clone());
    }
    encode_nested(column).map_err(|e| crate::Error::DataInvalid {
        message: format!("Cannot order nested sequence field: {e}"),
        source: Some(Box::new(e)),
    })
}

fn encode_nested(column: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let values = normalize_maps(column)?;
    let encoder = RowConverter::new(vec![SortField::new(values.data_type().clone())])?;
    let bytes = encoder.convert_columns(&[values])?.try_into_binary()?;
    let (offsets, data, _) = bytes.into_parts();
    Ok(Arc::new(BinaryArray::new(
        offsets,
        data,
        column.nulls().cloned(),
    )))
}

fn field(name: &str, column: &ArrayRef) -> Arc<Field> {
    Arc::new(Field::new(name, column.data_type().clone(), true))
}

/// GenerateUtils.generateMapDataCompare compares size, then the entire key
/// array, then the value array. Keep entry order, including in nested maps.
fn normalize_maps(column: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    match column.data_type() {
        DataType::Map(..) => {
            let map = column.as_map();
            let list = |values: &ArrayRef| -> Result<ArrayRef, ArrowError> {
                let child = normalize_maps(values)?;
                Ok(Arc::new(ListArray::try_new(
                    field("item", &child),
                    map.offsets().clone(),
                    child,
                    None,
                )?))
            };
            let lengths: ArrayRef = Arc::new(Int32Array::from_iter_values(
                map.offsets().lengths().map(|n| n as i32),
            ));
            let keys = list(map.keys())?;
            let values = list(map.values())?;
            let fields = vec![
                field("size", &lengths),
                field("keys", &keys),
                field("values", &values),
            ];
            Ok(Arc::new(StructArray::try_new(
                fields.into(),
                vec![lengths, keys, values],
                map.nulls().cloned(),
            )?))
        }
        DataType::List(_) => {
            let list = column.as_list::<i32>();
            let values = normalize_maps(list.values())?;
            Ok(Arc::new(ListArray::try_new(
                field("item", &values),
                list.offsets().clone(),
                values,
                list.nulls().cloned(),
            )?))
        }
        DataType::Struct(fields) => {
            let row = column.as_struct();
            let children = row
                .columns()
                .iter()
                .map(normalize_maps)
                .collect::<Result<Vec<_>, _>>()?;
            let fields = fields
                .iter()
                .zip(&children)
                .map(|(f, c)| field(f.name(), c))
                .collect();
            Ok(Arc::new(StructArray::try_new(
                fields,
                children,
                row.nulls().cloned(),
            )?))
        }
        _ => Ok(column.clone()),
    }
}
