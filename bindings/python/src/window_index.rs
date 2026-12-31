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

use std::collections::HashMap;

use arrow::array::{Array, BooleanBuilder, FixedSizeListBuilder, Int64Array, Int64Builder};
use arrow::pyarrow::ToPyArrow;
use pyo3::exceptions::{PyIndexError, PyValueError};
use pyo3::prelude::*;

use crate::arrow_input::array_from_pyarrow;

/// The two arrays are shared across all batches of a contiguous-window dataset.
#[pyclass(module = "pypaimon_rust.data", frozen)]
pub(crate) struct WindowIndex {
    row_ids: Int64Array,
    group_starts: Int64Array,
}

#[pyclass(module = "pypaimon_rust.data", frozen, get_all)]
pub(crate) struct WindowSelection {
    row_ids: Py<PyAny>,
    indices: Py<PyAny>,
    is_pad: Py<PyAny>,
}

fn int64_array(value: &Bound<'_, PyAny>) -> PyResult<Int64Array> {
    array_from_pyarrow(value)?
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|a| a.null_count() == 0)
        .cloned()
        .ok_or_else(|| PyValueError::new_err("Expected a non-null int64 array"))
}

#[pymethods]
impl WindowIndex {
    #[new]
    fn new(row_ids: &Bound<'_, PyAny>, group_starts: &Bound<'_, PyAny>) -> PyResult<Self> {
        let row_ids = int64_array(row_ids)?;
        let group_starts = int64_array(group_starts)?;
        let starts = group_starts.values();
        if row_ids.is_empty() != starts.is_empty()
            || starts.first().is_some_and(|&first| first != 0)
            || starts
                .last()
                .is_some_and(|&last| last >= row_ids.len() as i64)
            || starts.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(PyValueError::new_err(
                "Group starts must increase from zero and lie within the row IDs",
            ));
        }
        Ok(Self {
            row_ids,
            group_starts,
        })
    }

    /// Anchors are absolute positions in row_ids, not row IDs or group-relative offsets.
    #[pyo3(signature = (anchors, offsets, *, padding="edge"))]
    fn select(
        &self,
        py: Python<'_>,
        anchors: Vec<i64>,
        offsets: Vec<i64>,
        padding: &str,
    ) -> PyResult<WindowSelection> {
        let constant = match padding {
            "edge" => false,
            "constant" => true,
            _ => {
                return Err(PyValueError::new_err(
                    "Expected 'edge' or 'constant' padding",
                ))
            }
        };
        let width = i32::try_from(offsets.len())
            .ok()
            .filter(|&n| n > 0)
            .ok_or_else(|| {
                PyValueError::new_err(
                    "Expected a nonempty list of offsets that fits an Arrow fixed-size list",
                )
            })?;
        let (row_ids, indices, is_pad) = py.detach(|| {
            let ids = self.row_ids.values();
            let starts = self.group_starts.values();
            let mut distinct = Vec::new();
            let mut positions = HashMap::new();
            let mut indices = FixedSizeListBuilder::new(Int64Builder::new(), width);
            let mut is_pad = FixedSizeListBuilder::new(BooleanBuilder::new(), width);
            for anchor in anchors {
                if !(0..ids.len() as i64).contains(&anchor) {
                    return Err(PyIndexError::new_err("Window anchor out of range"));
                }
                let next = starts.partition_point(|&start| start <= anchor);
                let first = starts[next - 1];
                let last = starts.get(next).copied().unwrap_or(ids.len() as i64) - 1;
                for &delta in &offsets {
                    let pos = anchor.saturating_add(delta);
                    let clipped = pos.clamp(first, last);
                    is_pad.values().append_value(pos != clipped);
                    if constant && pos != clipped {
                        indices.values().append_null();
                    } else {
                        let id = ids[clipped as usize];
                        let index = positions.entry(id).or_insert_with(|| {
                            distinct.push(id);
                            distinct.len() as i64 - 1
                        });
                        indices.values().append_value(*index);
                    }
                }
                indices.append(true);
                is_pad.append(true);
            }
            Ok((
                Int64Array::from(distinct),
                indices.finish(),
                is_pad.finish(),
            ))
        })?;
        Ok(WindowSelection {
            row_ids: row_ids.to_data().to_pyarrow(py)?.unbind(),
            indices: indices.to_data().to_pyarrow(py)?.unbind(),
            is_pad: is_pad.to_data().to_pyarrow(py)?.unbind(),
        })
    }
}
