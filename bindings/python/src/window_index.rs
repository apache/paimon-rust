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
use arrow::array::{ArrayRef, AsArray};
use arrow::datatypes::{Int64Type, UInt64Type};
use arrow::pyarrow::ToPyArrow;
use arrow::record_batch::RecordBatch;
use pyo3::exceptions::{PyIndexError, PyValueError};
use pyo3::prelude::*;
use std::sync::Arc;

use crate::arrow_input::{array_from_pyarrow, batch_from_pyarrow};

/// The two arrays are shared across all batches of a contiguous-window dataset.
#[pyclass(module = "pypaimon_rust.data", frozen)]
pub(crate) struct WindowIndex {
    row_ids: Int64Array,
    group_starts: Int64Array,
    #[pyo3(get)]
    groups: Option<Py<PyAny>>,
    #[pyo3(get)]
    anchors: Option<Py<PyAny>>,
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

fn invalid(error: impl ToString) -> PyErr {
    PyValueError::new_err(error.to_string())
}

// Arrow lexsort produces UInt32 indices. Check before inspecting or sorting columns.
fn check_sort_size(rows: usize) -> PyResult<()> {
    u32::try_from(rows)
        .map(|_| ())
        .map_err(|_| invalid("Too many rows for Arrow window sorting"))
}

fn plan_windows(
    input: RecordBatch,
    bounds: (i64, i64),
    stride: usize,
    boundary: &str,
    selected: Option<Int64Array>,
) -> PyResult<(ArrayRef, RecordBatch, RecordBatch)> {
    use arrow::compute::{cast, lexsort_to_indices, partition, take, SortColumn};
    use arrow::datatypes::DataType;
    use arrow::util::display::array_value_to_string;
    use std::collections::HashSet;

    check_sort_size(input.num_rows())?;
    if input.num_columns() != 3
        || input.columns().iter().any(|a| a.logical_null_count() != 0)
        || !input.column(1).data_type().is_integer()
        || input.column(2).data_type() != &DataType::Int64
    {
        return Err(invalid(
            "Expected non-null group, integer order and int64 row ID columns",
        ));
    }
    if stride == 0 || bounds.0 > bounds.1 || !matches!(boundary, "pad" | "drop" | "error") {
        return Err(invalid("Invalid window stride, bounds or boundary"));
    }
    let indices = lexsort_to_indices(
        &[0, 1].map(|i| SortColumn {
            values: input.column(i).clone(),
            options: None,
        }),
        None,
    )
    .map_err(invalid)?;
    let sorted = |i| take(input.column(i), &indices, None).map_err(invalid);
    let keys = sorted(0)?;
    let orders = sorted(1)?;
    let ids = sorted(2)?;
    let row_ids = ids.as_primitive::<Int64Type>();
    let wanted = selected
        .as_ref()
        .map(|a| a.values().iter().copied().collect::<HashSet<_>>());
    if let (Some(ids), Some(selection)) = (&wanted, &selected) {
        let mut missing = ids.clone();
        for id in row_ids.values() {
            missing.remove(id);
            if missing.is_empty() {
                break;
            }
        }
        if !missing.is_empty() {
            let missing: Vec<_> = selection
                .values()
                .iter()
                .filter(|id| missing.contains(id))
                .take(10)
                .collect();
            return Err(invalid(format!(
                "anchor_row_ids contains IDs outside the context query: {missing:?}"
            )));
        }
    }
    // The checkpoint identity includes the physical width of the first order.
    // Preserve UInt64 and normalize all other integer types to Int64.
    let orders = if orders.data_type() == &DataType::UInt64 {
        orders
    } else {
        cast(&orders, &DataType::Int64).map_err(invalid)?
    };
    let order = |i| match orders.data_type() {
        DataType::UInt64 => i128::from(orders.as_primitive::<UInt64Type>().value(i)),
        _ => i128::from(orders.as_primitive::<Int64Type>().value(i)),
    };
    let partitions = partition(std::slice::from_ref(&keys)).map_err(invalid)?;
    let mut starts = Vec::new();
    let mut lengths = Vec::new();
    let mut groups = Vec::new();
    let mut anchors = Vec::new();
    for (group, range) in partitions.ranges().into_iter().enumerate() {
        let key = || array_value_to_string(&keys, range.start).map_err(invalid);
        for i in range.start + 1..range.end {
            let pair = [order(i - 1), order(i)];
            if pair[0] == pair[1] {
                return Err(invalid(format!(
                    "Group {} has duplicate order value {} in {}",
                    key()?,
                    pair[0],
                    input.schema().field(1).name()
                )));
            }
            if pair[0] + 1 != pair[1] {
                return Err(invalid(format!(
                    "Group {} is not contiguous in {}: {} followed by {}",
                    key()?,
                    input.schema().field(1).name(),
                    pair[0],
                    pair[1]
                )));
            }
        }
        starts.push(range.start as i64);
        lengths.push(range.len() as i64);
        for pos in (0..range.len()).step_by(stride) {
            let i = range.start + pos;
            if wanted
                .as_ref()
                .is_some_and(|ids| !ids.contains(&row_ids.value(i)))
            {
                continue;
            }
            if pos as i128 + i128::from(bounds.0) < 0
                || pos as i128 + i128::from(bounds.1) >= range.len() as i128
            {
                match boundary {
                    "drop" => continue,
                    "error" => {
                        return Err(invalid(format!(
                            "Group {} has an incomplete window at {}: offset bounds=[{}, {}].",
                            key()?,
                            order(i),
                            bounds.0,
                            bounds.1
                        )));
                    }
                    _ => {}
                }
            }
            groups.push(group as i64);
            anchors.push(pos as i64);
        }
    }
    let starts = Int64Array::from(starts);
    let column = |v| Arc::new(Int64Array::from(v)) as ArrayRef;
    let metadata = RecordBatch::try_from_iter([
        ("key", take(&keys, &starts, None).map_err(invalid)?),
        ("order", take(&orders, &starts, None).map_err(invalid)?),
        ("start", Arc::new(starts)),
        ("length", column(lengths)),
    ])
    .map_err(invalid)?;
    let schedule =
        RecordBatch::try_from_iter([("group", column(groups)), ("start", column(anchors))])
            .map_err(invalid)?;
    Ok((ids, metadata, schedule))
}

#[pymethods]
impl WindowIndex {
    /// Plan a batch of (group key, order key, row ID) in group and order key order.
    #[staticmethod]
    #[pyo3(signature = (index, bounds, *, stride=1, boundary="pad", anchor_row_ids=None))]
    fn plan(
        py: Python<'_>,
        index: &Bound<'_, PyAny>,
        bounds: (i64, i64),
        stride: usize,
        boundary: &str,
        anchor_row_ids: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let batch = batch_from_pyarrow(index)?;
        let selected = anchor_row_ids.map(int64_array).transpose()?;
        let (ids, groups, anchors) =
            py.detach(|| plan_windows(batch, bounds, stride, boundary, selected))?;
        Ok(Self {
            row_ids: ids.as_primitive::<Int64Type>().clone(),
            group_starts: groups.column(2).as_primitive::<Int64Type>().clone(),
            groups: Some(groups.to_pyarrow(py)?.unbind()),
            anchors: Some(anchors.to_pyarrow(py)?.unbind()),
        })
    }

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
            groups: None,
            anchors: None,
        })
    }

    #[getter]
    fn row_ids(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.row_ids.to_data().to_pyarrow(py).map(Bound::unbind)
    }

    #[staticmethod]
    fn _restore(
        row_ids: &Bound<'_, PyAny>,
        groups: &Bound<'_, PyAny>,
        anchors: Py<PyAny>,
    ) -> PyResult<Self> {
        let mut index = Self::new(row_ids, &groups.get_item("start")?)?;
        index.groups = Some(groups.clone().unbind());
        index.anchors = Some(anchors);
        Ok(index)
    }

    fn __reduce__<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let index = slf.borrow();
        let ids = index.row_ids(py)?;
        let cls = slf.get_type();
        if let (Some(groups), Some(anchors)) = (&index.groups, &index.anchors) {
            Ok((cls.getattr("_restore")?, (ids, groups, anchors))
                .into_pyobject(py)?
                .into_any())
        } else {
            let starts = index.group_starts.to_data().to_pyarrow(py)?;
            Ok((cls, (ids, starts)).into_pyobject(py)?.into_any())
        }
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

#[cfg(all(test, target_pointer_width = "64"))]
mod tests {
    #[test]
    fn check_arrow_sort_index_width() {
        let max = u32::MAX as usize;
        assert!(super::check_sort_size(max).is_ok());
        assert!(super::check_sort_size(max + 1).is_err());
    }
}
