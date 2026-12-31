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

//! Batch temporal matching over sorted, non-null integer or floating-point keys.

mod groups;
pub use groups::{TemporalGroups, TemporalWindows};

use arrow::array::{Array, ArrayData, ArrayRef, Int64Array, PrimitiveArray};
use arrow::compute::{concat_batches, take, TakeOptions};
use arrow::datatypes::{ArrowPrimitiveType, DataType, Float32Type, Float64Type, Int64Type};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyInt;
use std::ops::{Add, Sub};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Mode {
    Nearest,
    Backward,
    Forward,
    Interpolate,
    Window,
}

struct Options<D> {
    mode: Mode,
    exact: bool,
    tolerance: Option<D>,
    preceding: D,
    following: D,
    left_closed: bool,
    right_closed: bool,
}

impl<D> Options<D>
where
    D: Copy + PartialOrd + Add<Output = D> + Sub<Output = D> + Default + Sync,
{
    fn run<T: ArrowPrimitiveType>(
        &self,
        py: Python<'_>,
        times: ArrayData,
        targets: ArrayData,
        starts: &[i64],
        ends: &[i64],
    ) -> PyResult<(Vec<i64>, Vec<i64>)>
    where
        T::Native: Into<D>,
    {
        let times = PrimitiveArray::<T>::from(times);
        let targets = PrimitiveArray::<T>::from(targets);
        let zero = D::default();
        if self.tolerance.is_some_and(|v| v < zero)
            || self.preceding < zero
            || self.following < zero
        {
            return Err(PyValueError::new_err(
                "Temporal distances must be non-negative",
            ));
        }
        Ok(py.detach(|| {
            targets
                .values()
                .iter()
                .zip(starts)
                .zip(ends)
                .map(|((&target, &start), &end)| {
                    match_one(times.values(), target, start as usize, end as usize, self)
                })
                .unzip()
        }))
    }
}

fn match_one<T: Copy + Into<D>, D>(
    times: &[T],
    target: T,
    start: usize,
    end: usize,
    options: &Options<D>,
) -> (i64, i64)
where
    D: Copy + PartialOrd + Add<Output = D> + Sub<Output = D>,
{
    if start == end {
        return (-1, -1);
    }
    let target = target.into();
    let group = &times[start..end];
    let lower = |x| start + group.partition_point(|&v| v.into() < x);
    let upper = |x| start + group.partition_point(|&v| v.into() <= x);
    if matches!(options.mode, Mode::Window) {
        let left = target - options.preceding;
        let right = target + options.following;
        let first = if options.left_closed {
            lower(left)
        } else {
            upper(left)
        };
        let last = if options.right_closed {
            upper(right)
        } else {
            lower(right)
        };
        return if last > first {
            (first as i64, last as i64)
        } else {
            (0, 0)
        };
    }
    let left = lower(target);
    let right = upper(target);
    if matches!(options.mode, Mode::Interpolate) {
        if left < end && times[left].into() == target {
            return ((right - 1) as i64, (right - 1) as i64);
        }
        if left > start
            && left < end
            && options.tolerance.is_none_or(|tolerance| {
                target - times[left - 1].into() <= tolerance
                    && times[left].into() - target <= tolerance
            })
        {
            return ((left - 1) as i64, left as i64);
        }
        return (-1, -1);
    }
    let before = if options.exact { right } else { left };
    let after = if options.exact { left } else { right };
    let position = match options.mode {
        Mode::Backward => (before > start).then(|| before - 1),
        Mode::Forward => (after < end).then_some(after),
        _ if options.exact && left < end && times[left].into() == target => Some(right - 1),
        _ if left == start => (after < end).then_some(after),
        _ if after == end || target - times[left - 1].into() <= times[after].into() - target => {
            Some(left - 1)
        }
        _ => Some(after),
    };
    match position {
        Some(position)
            if options.tolerance.is_none_or(|tolerance| {
                let time = times[position].into();
                if time < target {
                    target - time <= tolerance
                } else {
                    time - target <= tolerance
                }
            }) =>
        {
            (position as i64, -1)
        }
        _ => (-1, -1),
    }
}

fn array(value: &Bound<'_, PyAny>) -> PyResult<ArrayData> {
    let mut data = ArrayData::from_pyarrow_bound(value)?;
    if data.null_count() != 0 {
        return Err(PyValueError::new_err("Expected a non-null Arrow array"));
    }
    data.align_buffers();
    Ok(data)
}

// An open fractional endpoint includes the last whole tick. Preserve exact
// ratios (e.g. a timedelta expressed in seconds) without converting to f64.
fn ticks(value: &Bound<'_, PyAny>) -> PyResult<(i128, bool)> {
    let (whole, fractional) = if let Ok(integer) = value.extract::<i128>() {
        (integer, false)
    } else {
        if value.lt(0)? {
            return Err(PyValueError::new_err(
                "Temporal distances must be non-negative",
            ));
        }
        // Python 3.10 Fraction supports int(value) through __trunc__.
        let integer = value.py().get_type::<PyInt>().call1((value,))?;
        (integer.extract::<i128>()?, value.ne(&integer)?)
    };
    // A larger window already includes every int64 key, even with open bounds.
    Ok((whole.min(1_i128 << 64), fractional))
}

/// Match each target within its [start, end) group of sorted times.
/// Time arrays must have the same int64, float32 or float64 type. Floating
/// distances and window boundaries use float64 arithmetic.
/// Returns indices, not row IDs; -1 denotes a missing match. Window end indices
/// are exclusive. Equal nearest/interpolation keys select the last duplicate;
/// nearest ties select the earlier key. Arithmetic uses i128 at int64 limits.
#[pyfunction]
#[pyo3(signature = (times, targets, starts, ends, mode, exact=true, tolerance=None, preceding=None, following=None, left_closed=true, right_closed=true))]
#[allow(clippy::too_many_arguments)]
pub fn temporal_match(
    py: Python<'_>,
    times: &Bound<'_, PyAny>,
    targets: &Bound<'_, PyAny>,
    starts: &Bound<'_, PyAny>,
    ends: &Bound<'_, PyAny>,
    mode: &str,
    exact: bool,
    tolerance: Option<&Bound<'_, PyAny>>,
    preceding: Option<&Bound<'_, PyAny>>,
    following: Option<&Bound<'_, PyAny>>,
    left_closed: bool,
    right_closed: bool,
) -> PyResult<Py<PyAny>> {
    let times = array(times)?;
    let targets = array(targets)?;
    let starts = array(starts)?;
    let ends = array(ends)?;
    if times.data_type() != targets.data_type()
        || starts.data_type() != &DataType::Int64
        || ends.data_type() != &DataType::Int64
    {
        return Err(PyValueError::new_err(
            "Expected matching time types and int64 group bounds",
        ));
    }
    match_indices(
        py,
        times,
        targets,
        Int64Array::from(starts),
        Int64Array::from(ends),
        mode,
        exact,
        tolerance,
        preceding,
        following,
        left_closed,
        right_closed,
    )
}

/// The source permutation, group boundaries and lookup coordinates share one order.
#[pyclass(frozen, module = "pypaimon_rust")]
pub struct TemporalIndex {
    groups: TemporalGroups,
    times: ArrayData,
    row_ids: ArrayData,
}

#[pymethods]
impl TemporalIndex {
    #[new]
    fn new(
        py: Python<'_>,
        keys: &Bound<'_, PyAny>,
        times: &Bound<'_, PyAny>,
        row_ids: &Bound<'_, PyAny>,
    ) -> PyResult<Self> {
        use arrow::compute::{lexsort_to_indices, SortColumn};
        let keys = RecordBatch::from_pyarrow_bound(keys)?;
        let times = arrow::array::make_array(array(times)?);
        let ids = int64_array(row_ids)?;
        if keys.num_rows() != times.len() || ids.len() != times.len() {
            return Err(invalid(
                "Temporal keys, times and row IDs must have equal lengths",
            ));
        }
        let (sorted, times, row_ids) = py.detach(|| {
            let columns = keys
                .columns()
                .iter()
                .cloned()
                .chain([times.clone(), Arc::new(ids.clone()) as ArrayRef])
                .map(|values| SortColumn {
                    values,
                    options: None,
                })
                .collect::<Vec<_>>();
            let indices = lexsort_to_indices(&columns, None).map_err(invalid)?;
            let sorted = arrow::compute::take_record_batch(&keys, &indices).map_err(invalid)?;
            let times = take(&times, &indices, None).map_err(invalid)?.to_data();
            let ids = take(&ids, &indices, None).map_err(invalid)?.to_data();
            Ok::<_, PyErr>((sorted, times, ids))
        })?;
        Ok(Self {
            groups: TemporalGroups::build(py, sorted)?,
            times,
            row_ids,
        })
    }

    #[getter]
    fn row_ids(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.row_ids.to_pyarrow(py).map(Bound::unbind)
    }

    #[getter]
    fn times(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.times.to_pyarrow(py).map(Bound::unbind)
    }

    #[pyo3(signature = (keys, targets, mode, *, exact=true, tolerance=None, preceding=None, following=None, closed="both"))]
    #[allow(clippy::too_many_arguments)]
    fn match_indices(
        &self,
        py: Python<'_>,
        keys: &Bound<'_, PyAny>,
        targets: &Bound<'_, PyAny>,
        mode: &str,
        exact: bool,
        tolerance: Option<&Bound<'_, PyAny>>,
        preceding: Option<&Bound<'_, PyAny>>,
        following: Option<&Bound<'_, PyAny>>,
        closed: &str,
    ) -> PyResult<Py<PyAny>> {
        if !matches!(closed, "left" | "right" | "both" | "neither") {
            return Err(invalid("Invalid window closure"));
        }
        let (starts, ends) = self.groups.lookup(py, keys)?;
        match_indices(
            py,
            self.times.clone(),
            array(targets)?,
            starts,
            ends,
            mode,
            exact,
            tolerance,
            preceding,
            following,
            matches!(closed, "left" | "both"),
            matches!(closed, "right" | "both"),
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn match_indices(
    py: Python<'_>,
    times: ArrayData,
    targets: ArrayData,
    starts: Int64Array,
    ends: Int64Array,
    mode: &str,
    exact: bool,
    tolerance: Option<&Bound<'_, PyAny>>,
    preceding: Option<&Bound<'_, PyAny>>,
    following: Option<&Bound<'_, PyAny>>,
    left_closed: bool,
    right_closed: bool,
) -> PyResult<Py<PyAny>> {
    if times.data_type() != targets.data_type() {
        return Err(invalid("Expected matching time types"));
    }
    let mode = match mode {
        "nearest" => Mode::Nearest,
        "backward" => Mode::Backward,
        "forward" => Mode::Forward,
        "interpolate" => Mode::Interpolate,
        "window" => Mode::Window,
        _ => return Err(PyValueError::new_err("Unknown temporal match mode")),
    };
    if targets.len() != starts.len() || targets.len() != ends.len() {
        return Err(PyValueError::new_err(
            "Target and group-bound arrays must have equal lengths",
        ));
    }
    for (&start, &end) in starts.values().iter().zip(ends.values()) {
        if start < 0 || end < start || end as u64 > times.len() as u64 {
            return Err(PyValueError::new_err("Invalid temporal group bounds"));
        }
    }
    let starts = starts.values();
    let ends = ends.values();
    let (first, second) = match times.data_type() {
        DataType::Int64 => {
            let (preceding, left_fraction) = preceding.map(ticks).transpose()?.unwrap_or_default();
            let (following, right_fraction) = following.map(ticks).transpose()?.unwrap_or_default();
            Options {
                mode,
                exact,
                preceding,
                following,
                tolerance: tolerance.map(ticks).transpose()?.map(|(whole, _)| whole),
                left_closed: left_closed || left_fraction,
                right_closed: right_closed || right_fraction,
            }
            .run::<Int64Type>(py, times, targets, starts, ends)?
        }
        DataType::Float32 | DataType::Float64 => {
            let options = Options::<f64> {
                mode,
                exact,
                left_closed,
                right_closed,
                tolerance: tolerance.map(|v| v.extract()).transpose()?,
                preceding: preceding
                    .map(|v| v.extract())
                    .transpose()?
                    .unwrap_or_default(),
                following: following
                    .map(|v| v.extract())
                    .transpose()?
                    .unwrap_or_default(),
            };
            if times.data_type() == &DataType::Float32 {
                options.run::<Float32Type>(py, times, targets, starts, ends)?
            } else {
                options.run::<Float64Type>(py, times, targets, starts, ends)?
            }
        }
        _ => {
            return Err(PyValueError::new_err(
                "Expected int64, float32 or float64 time keys",
            ))
        }
    };
    let batch = RecordBatch::try_from_iter(vec![
        ("first", Arc::new(Int64Array::from(first)) as Arc<dyn Array>),
        (
            "second",
            Arc::new(Int64Array::from(second)) as Arc<dyn Array>,
        ),
    ])
    .map_err(|error| PyValueError::new_err(error.to_string()))?;
    Ok(batch.to_pyarrow(py)?.unbind())
}

fn invalid(error: impl ToString) -> PyErr {
    PyValueError::new_err(error.to_string())
}

// A fetch returns one table in distinct-row order. Import all its columns
// together, retaining the buffers of the usual single-batch result.
fn payload(values: &Bound<'_, PyAny>, rows: usize) -> PyResult<RecordBatch> {
    let (mut batches, schema) = arrow::pyarrow::Table::from_pyarrow_bound(values)?.into_inner();
    let batch = if batches.len() == 1 {
        batches.pop().unwrap()
    } else {
        values
            .py()
            .detach(|| concat_batches(&schema, &batches))
            .map_err(invalid)?
    };
    if batch.num_rows() != rows {
        return Err(invalid("Expected one payload row per gathered row"));
    }
    Ok(batch)
}

fn gather_column(values: &ArrayRef, indices: &Int64Array) -> PyResult<ArrayRef> {
    take(
        values.as_ref(),
        indices,
        Some(TakeOptions { check_bounds: true }),
    )
    .map_err(invalid)
}

/// Collect the distinct endpoints of an as-of or interpolation batch once.
/// Source positions address the time axis, while take indices address the
/// fetched payload. Missing matches are null in both coordinate systems.
#[pyclass(module = "pypaimon_rust", frozen)]
pub struct TemporalGather {
    ids: Int64Array,
    positions: Vec<Int64Array>,
    indices: Vec<Int64Array>,
}

fn int64_array(source: &Bound<'_, PyAny>) -> PyResult<Int64Array> {
    let data = array(source)?;
    if data.data_type() != &DataType::Int64 {
        return Err(PyValueError::new_err("Expected int64 row ids or positions"));
    }
    Ok(Int64Array::from(data))
}

#[pymethods]
impl TemporalGather {
    #[new]
    fn new(ids: &Bound<'_, PyAny>, matches: Vec<Bound<'_, PyAny>>) -> PyResult<Self> {
        let ids = int64_array(ids)?;
        let mut distinct = Vec::new();
        let mut offsets = std::collections::HashMap::new();
        let mut positions = Vec::new();
        let mut indices = Vec::new();
        for matched in matches {
            let matched = int64_array(&matched)?;
            let mut source = Vec::with_capacity(matched.len());
            let mut take = Vec::with_capacity(matched.len());
            for &pos in matched.values() {
                if pos < 0 {
                    source.push(None);
                    take.push(None);
                    continue;
                }
                let &id = ids
                    .values()
                    .get(pos as usize)
                    .ok_or_else(|| PyValueError::new_err("Temporal position outside source"))?;
                let offset = offsets.entry(id).or_insert_with(|| {
                    distinct.push(id);
                    (distinct.len() - 1) as i64
                });
                source.push(Some(pos));
                take.push(Some(*offset));
            }
            positions.push(Int64Array::from(source));
            indices.push(Int64Array::from(take));
        }
        Ok(Self {
            ids: Int64Array::from(distinct),
            positions,
            indices,
        })
    }

    fn row_ids(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(self.ids.to_data().to_pyarrow(py)?.unbind())
    }

    fn take(&self, py: Python<'_>, values: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let [indices] = self.indices.as_slice() else {
            return Err(invalid("As-of reads require one endpoint"));
        };
        let batch = payload(values, self.ids.len())?;
        let result = py.detach(|| {
            project(&batch, indices.len(), |column| {
                gather_column(column, indices)
            })
        })?;
        Ok(result.to_pyarrow(py)?.unbind())
    }

    fn interpolate(
        &self,
        py: Python<'_>,
        values: &Bound<'_, PyAny>,
        times: &Bound<'_, PyAny>,
        targets: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let [left, right] = self.indices.as_slice() else {
            return Err(invalid("Interpolation requires two endpoints"));
        };
        let batch = payload(values, self.ids.len())?;
        let times = crate::arrow_input::array_from_pyarrow(times)?;
        let targets = crate::arrow_input::array_from_pyarrow(targets)?;
        let result = py.detach(|| {
            let axis = crate::temporal_interpolation::Times::new(
                gather_column(&times, &self.positions[0])?,
                gather_column(&times, &self.positions[1])?,
                targets,
            )?;
            project(&batch, left.len(), |column| {
                axis.interpolate(
                    &gather_column(column, left)?,
                    &gather_column(column, right)?,
                    1,
                )
            })
        })?;
        Ok(result.to_pyarrow(py)?.unbind())
    }

    #[pyo3(signature = (endpoint=0))]
    fn take_indices(&self, py: Python<'_>, endpoint: usize) -> PyResult<Py<PyAny>> {
        endpoint_array(py, &self.indices, endpoint)
    }

    #[pyo3(signature = (endpoint=0))]
    fn source_positions(&self, py: Python<'_>, endpoint: usize) -> PyResult<Py<PyAny>> {
        endpoint_array(py, &self.positions, endpoint)
    }
}

fn project(
    batch: &RecordBatch,
    rows: usize,
    transform: impl Fn(&ArrayRef) -> PyResult<ArrayRef>,
) -> PyResult<RecordBatch> {
    let schema = batch.schema();
    let columns = batch
        .columns()
        .iter()
        .map(transform)
        .collect::<PyResult<Vec<_>>>()?;
    let fields = schema
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, column)| {
            field
                .as_ref()
                .clone()
                .with_nullable(true)
                .with_data_type(column.data_type().clone())
        })
        .collect::<Vec<_>>();
    let schema = arrow::datatypes::Schema::new_with_metadata(fields, schema.metadata().clone());
    output_batch(schema, columns, rows)
}

// The target axis determines cardinality even when the payload has no columns.
fn output_batch(
    schema: arrow::datatypes::Schema,
    columns: Vec<ArrayRef>,
    rows: usize,
) -> PyResult<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::new(schema), columns, &options).map_err(invalid)
}

fn endpoint_array(py: Python<'_>, arrays: &[Int64Array], endpoint: usize) -> PyResult<Py<PyAny>> {
    let indices = arrays
        .get(endpoint)
        .ok_or_else(|| PyValueError::new_err("Invalid temporal endpoint"))?;
    Ok(indices.to_data().to_pyarrow(py)?.unbind())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn options(mode: Mode) -> Options<i128> {
        Options {
            mode,
            exact: true,
            tolerance: None,
            preceding: 0,
            following: 0,
            left_closed: true,
            right_closed: true,
        }
    }
    #[test]
    fn duplicate_and_tie_policy() {
        let times = [0_i64, 10, 10, 20];
        assert_eq!(
            match_one(&times, 10, 0, 4, &options(Mode::Nearest)),
            (2, -1)
        );
        assert_eq!(
            match_one(&times, 10, 0, 4, &options(Mode::Forward)),
            (1, -1)
        );
        assert_eq!(
            match_one(&times, 15, 0, 4, &options(Mode::Nearest)),
            (2, -1)
        );
        assert_eq!(
            match_one(&times, 10, 0, 4, &options(Mode::Interpolate)),
            (2, 2)
        );
        let mut option = options(Mode::Nearest);
        option.exact = false;
        assert_eq!(match_one(&times, 10, 0, 4, &option), (0, -1));
    }
    #[test]
    fn limits_and_tolerance() {
        let times = [i64::MIN, i64::MAX];
        assert_eq!(match_one(&times, 0, 0, 2, &options(Mode::Nearest)), (1, -1));
        let mut option = options(Mode::Interpolate);
        option.tolerance = Some(i64::MAX.into());
        assert_eq!(match_one(&times, 0, 0, 2, &option), (-1, -1));
        assert_eq!(match_one(&times, 0, 1, 1, &option), (-1, -1));
        let mut option = options(Mode::Window);
        option.preceding = i64::MAX.into();
        option.following = i64::MAX.into();
        assert_eq!(match_one(&times, i64::MIN, 0, 2, &option), (0, 1));
        assert_eq!(match_one(&times, i64::MAX, 0, 2, &option), (1, 2));
    }
    #[test]
    fn window_closure_and_groups() {
        let times = [0_i64, 10, 10, 20, 0, 5];
        let mut option = options(Mode::Window);
        assert_eq!(match_one(&times, 10, 0, 4, &option), (1, 3));
        option.left_closed = false;
        assert_eq!(match_one(&times, 10, 0, 4, &option), (0, 0));
        assert_eq!(match_one(&times, 4, 4, 6, &options(Mode::Nearest)), (5, -1));
    }
}
