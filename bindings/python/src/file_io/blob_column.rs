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

use std::ops::Range;

use arrow::array::{
    Array, ArrayRef, AsArray, GenericListViewArray, OffsetSizeTrait, StructArray, UInt64Array,
};
use arrow::compute::{cast, take};
use arrow::datatypes::DataType;
use arrow::pyarrow::ToPyArrow;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList};

/// A BLOB column has either one value per row or one value per visible
/// ARRAY element / MAP entry. Keep the row boundaries out of the I/O path.
pub(super) struct BlobColumn {
    pub values: ArrayRef,
    sizes: Option<Vec<Option<usize>>>,
    keys: Option<StructArray>,
}

fn list_ranges<O: OffsetSizeTrait>(offsets: &[O]) -> Vec<Range<usize>> {
    offsets
        .windows(2)
        .map(|p| p[0].as_usize()..p[1].as_usize())
        .collect()
}

fn view_ranges<O: OffsetSizeTrait>(list: &GenericListViewArray<O>) -> Vec<Range<usize>> {
    (0..list.len())
        .map(|i| {
            let start = list.value_offset(i).as_usize();
            start..start + list.value_size(i).as_usize()
        })
        .collect()
}

impl BlobColumn {
    pub fn new(array: &ArrayRef) -> PyResult<Self> {
        let (values, map, ranges) = match array.data_type() {
            DataType::List(_) => {
                let list = array.as_list::<i32>();
                (list.values(), None, list_ranges(list.value_offsets()))
            }
            DataType::LargeList(_) => {
                let list = array.as_list::<i64>();
                (list.values(), None, list_ranges(list.value_offsets()))
            }
            DataType::ListView(_) => {
                let list = array.as_list_view::<i32>();
                (list.values(), None, view_ranges(list))
            }
            DataType::LargeListView(_) => {
                let list = array.as_list_view::<i64>();
                (list.values(), None, view_ranges(list))
            }
            DataType::FixedSizeList(_, width) => {
                let list = array.as_fixed_size_list();
                let width = *width as usize;
                let ranges = (0..list.len())
                    .map(|i| i * width..(i + 1) * width)
                    .collect();
                (list.values(), None, ranges)
            }
            DataType::Map(_, _) => {
                let map = array.as_map();
                (map.values(), Some(map), list_ranges(map.value_offsets()))
            }
            _ => {
                return Ok(Self {
                    values: binary_or_locations(array.clone())?,
                    sizes: None,
                    keys: None,
                })
            }
        };
        // Slices can start at a nonzero offset. Views can overlap or reorder
        // children, and null rows can own invisible physical values.
        let mut start = 0;
        let mut len = 0;
        let mut contiguous = true;
        let sizes = ranges
            .iter()
            .enumerate()
            .map(|(i, range)| {
                if array.is_null(i) {
                    return None;
                }
                if !range.is_empty() {
                    if len == 0 {
                        start = range.start;
                    }
                    contiguous &= range.start == start + len;
                    len += range.len();
                }
                Some(range.len())
            })
            .collect();
        let indices = (!contiguous).then(|| {
            UInt64Array::from_iter_values(
                ranges
                    .into_iter()
                    .enumerate()
                    .filter(|(i, _)| array.is_valid(*i))
                    .flat_map(|(_, range)| range.start as u64..range.end as u64),
            )
        });
        let visible = |child: &ArrayRef| match &indices {
            Some(indices) => {
                take(child, indices, None).map_err(|e| PyValueError::new_err(e.to_string()))
            }
            None => Ok(child.slice(start, len)),
        };
        // Extension types (e.g. UUID) live on the key field, not its storage
        // array. Keep that field through the Arrow C Data round trip.
        let keys = match map {
            Some(map) => Some(StructArray::from(vec![(
                map.entries().fields()[0].clone(),
                visible(map.keys())?,
            )])),
            None => None,
        };
        Ok(Self {
            values: binary_or_locations(visible(values)?)?,
            sizes: Some(sizes),
            keys,
        })
    }

    pub fn append<'py>(
        &self,
        out: &Bound<'py, PyList>,
        bodies: &mut impl Iterator<Item = Option<Bound<'py, PyBytes>>>,
    ) -> PyResult<()> {
        let Some(sizes) = &self.sizes else {
            for value in bodies.take(self.values.len()) {
                out.append(value)?;
            }
            return Ok(());
        };
        let py = out.py();
        let keys = self
            .keys
            .as_ref()
            .map(|keys| {
                keys.to_data()
                    .to_pyarrow(py)?
                    .call_method1("field", (0,))?
                    .call_method0("to_pylist")
            })
            .transpose()?;
        let mut index = 0;
        for size in sizes {
            let Some(size) = size else {
                out.append(py.None())?;
                continue;
            };
            let row = PyList::empty(py);
            for body in bodies.take(*size) {
                if let Some(keys) = &keys {
                    row.append((keys.get_item(index)?, body))?;
                } else {
                    row.append(body)?;
                }
                index += 1;
            }
            out.append(row)?;
        }
        Ok(())
    }

    pub fn is_flat(&self) -> bool {
        self.sizes.is_none()
    }
}

fn binary_or_locations(values: ArrayRef) -> PyResult<ArrayRef> {
    match values.data_type() {
        DataType::Dictionary(_, _)
        | DataType::Null
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => {
            cast(&values, &DataType::LargeBinary).map_err(|e| PyValueError::new_err(e.to_string()))
        }
        _ => Ok(values),
    }
}
