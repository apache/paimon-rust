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

use super::array;
use arrow::array::{
    make_array, Array, ArrayData, ArrayRef, ArrowNativeTypeOp, Decimal128Array, Float64Array,
    Int64Array, PrimitiveArray, UInt64Array,
};
use arrow::compute::{cast, take};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Field, Float32Type, Float64Type, Int64Type, Schema,
};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use arrow::record_batch::RecordBatch;
use arrow_row::{RowConverter, SortField};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString};
use std::collections::HashMap;
use std::sync::Arc;

fn invalid(error: impl ToString) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn positions(value: &Bound<'_, PyAny>) -> PyResult<Int64Array> {
    let data = array(value)?;
    if data.data_type() != &DataType::Int64 {
        return Err(invalid("Expected int64 positions"));
    }
    Ok(Int64Array::from(data))
}

/// Index the contiguous runs of a source sorted by group keys and time.
pub(super) struct TemporalGroups {
    converter: RowConverter,
    ranges: HashMap<Vec<u8>, (i64, i64)>,
}

impl TemporalGroups {
    // Encode each group once. Keep row positions 64-bit through the final gather.
    pub(super) fn build(
        keys: &RecordBatch,
        times: &ArrayData,
        ids: &Int64Array,
    ) -> PyResult<(Self, UInt64Array)> {
        match times.data_type() {
            DataType::Int64 => Self::sorted::<Int64Type>(keys, times, ids),
            DataType::Float32 => Self::sorted::<Float32Type>(keys, times, ids),
            DataType::Float64 => Self::sorted::<Float64Type>(keys, times, ids),
            _ => Err(invalid("Expected int64, float32 or float64 time keys")),
        }
    }

    fn sorted<T: ArrowPrimitiveType>(
        keys: &RecordBatch,
        times: &ArrayData,
        ids: &Int64Array,
    ) -> PyResult<(Self, UInt64Array)>
    where
        T::Native: ArrowNativeTypeOp,
    {
        let times = PrimitiveArray::<T>::from(times.clone());
        if keys.num_columns() == 0 {
            return Err(invalid("Expected at least one temporal key column"));
        }
        let fields = keys
            .columns()
            .iter()
            .map(|a| SortField::new(a.data_type().clone()))
            .collect();
        let converter = RowConverter::new(fields).map_err(invalid)?;
        let rows = converter.convert_columns(keys.columns()).map_err(invalid)?;
        let mut groups = HashMap::<_, Vec<u64>>::new();
        // Hash each consecutive run only once, including already sorted inputs.
        let mut start = 0;
        while start < rows.num_rows() {
            let key = rows.row(start);
            let mut end = start + 1;
            while end < rows.num_rows() && rows.row(end) == key {
                end += 1;
            }
            groups
                .entry(key.data())
                .or_default()
                .extend(start as u64..end as u64);
            start = end;
        }
        let mut groups: Vec<_> = groups.into_iter().collect();
        groups.sort_unstable_by_key(|(key, _)| *key);
        let mut ranges = HashMap::with_capacity(groups.len());
        let mut order = Vec::with_capacity(keys.num_rows());
        for (key, mut group) in groups {
            group.sort_unstable_by(|&i, &j| {
                let (i, j) = (i as usize, j as usize);
                times
                    .value(i)
                    .compare(times.value(j))
                    .then_with(|| ids.value(i).cmp(&ids.value(j)))
            });
            let start = order.len() as i64;
            order.append(&mut group);
            ranges.insert(key.to_vec(), (start, order.len() as i64));
        }
        Ok((Self { converter, ranges }, order.into()))
    }

    pub(super) fn lookup(
        &self,
        py: Python<'_>,
        keys: &Bound<'_, PyAny>,
    ) -> PyResult<(Int64Array, Int64Array)> {
        let keys = RecordBatch::from_pyarrow_bound(keys)?;
        let (starts, ends): (Vec<_>, Vec<_>) = py.detach(|| {
            let rows = self
                .converter
                .convert_columns(keys.columns())
                .map_err(invalid)?;
            Ok::<_, PyErr>(
                rows.iter()
                    .map(|key| self.ranges.get(key.as_ref()).copied().unwrap_or_default())
                    .unzip(),
            )
        })?;
        Ok((starts.into(), ends.into()))
    }
}

/// Compact overlapping source windows into a single gather and retain the
/// slices in anchor order. Memory is linear in matches plus distinct rows.
#[pyclass(frozen, module = "pypaimon_rust")]
pub struct TemporalWindows {
    indices: Int64Array,
    ranges: Vec<std::ops::Range<usize>>,
}

#[pymethods]
impl TemporalWindows {
    #[new]
    fn new(
        py: Python<'_>,
        starts: &Bound<'_, PyAny>,
        ends: &Bound<'_, PyAny>,
        source_len: usize,
    ) -> PyResult<Self> {
        let (starts, ends) = (positions(starts)?, positions(ends)?);
        if starts.len() != ends.len() {
            return Err(invalid("Mismatched temporal windows"));
        }
        py.detach(move || {
            let mut windows = Vec::with_capacity(starts.len());
            for (i, (&start, &end)) in starts.values().iter().zip(ends.values()).enumerate() {
                if (start, end) == (-1, -1) {
                    continue;
                }
                if start < 0 || start > end || end as usize > source_len {
                    return Err(invalid("Invalid temporal window"));
                }
                if start < end {
                    windows.push((start, end, i));
                }
            }
            windows.sort_unstable();
            let mut ranges = vec![0..0; starts.len()];
            let mut indices = Vec::new();
            let mut covered = 0;
            for (start, end, i) in windows {
                let first = indices.len() - (covered - start).max(0) as usize;
                indices.extend(covered.max(start)..end);
                ranges[i] = first..first + (end - start) as usize;
                covered = covered.max(end);
            }
            Ok(Self {
                indices: Int64Array::from(indices),
                ranges,
            })
        })
    }

    fn indices(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(self.indices.to_data().to_pyarrow(py)?.unbind())
    }

    fn aggregate_batch(
        &self,
        py: Python<'_>,
        values: &Bound<'_, PyAny>,
        aggregations: &Bound<'_, PyDict>,
    ) -> PyResult<Py<PyAny>> {
        let batch = super::payload(values, self.indices.len())?;
        let schema = batch.schema();
        let mut requests = Vec::with_capacity(aggregations.len());
        for (alias, spec) in aggregations.iter() {
            let alias = alias.extract::<String>()?;
            let (name, op) = if spec.is_instance_of::<PyString>() {
                (alias.clone(), spec.extract::<String>()?)
            } else {
                spec.extract::<(String, String)>()?
            };
            let index = schema
                .index_of(&name)
                .map_err(|_| invalid(format!("Unknown payload column {name}")))?;
            requests.push((alias, index, op));
        }
        let result = py.detach(|| {
            let mut fields = Vec::with_capacity(requests.len());
            let mut columns = Vec::with_capacity(requests.len());
            for (alias, index, op) in requests {
                let values = self.reduce(batch.column(index), &op)?;
                // First and last preserve the input logical type, including extensions.
                let field = match op.as_str() {
                    "first" | "last" => schema
                        .field(index)
                        .clone()
                        .with_name(alias)
                        .with_nullable(true),
                    _ => Field::new(alias, values.data_type().clone(), op != "count"),
                };
                fields.push(field);
                columns.push(values);
            }
            super::output_batch(Schema::new(fields), columns, self.ranges.len())
        })?;
        Ok(result.to_pyarrow(py)?.unbind())
    }

    fn aggregate(
        &self,
        py: Python<'_>,
        values: &Bound<'_, PyAny>,
        operation: &str,
    ) -> PyResult<Py<PyAny>> {
        let mut data = ArrayData::from_pyarrow_bound(values)?;
        data.align_buffers();
        let values = make_array(data);
        if values.len() != self.indices.len() {
            return Err(invalid("Expected one value per gathered row"));
        }
        let out = py.detach(|| self.reduce(&values, operation))?;
        Ok(out.to_data().to_pyarrow(py)?.unbind())
    }
}

impl TemporalWindows {
    fn reduce(&self, values: &ArrayRef, op: &str) -> PyResult<ArrayRef> {
        if op == "count" {
            // NullArray has no validity bitmap. For dictionaries count valid keys.
            if values.data_type() == &DataType::Null {
                return Ok(Arc::new(Int64Array::from(vec![0; self.ranges.len()])));
            }
            let mut counts = Vec::with_capacity(values.len() + 1);
            counts.push(0_i64);
            for i in 0..values.len() {
                counts.push(counts[i] + i64::from(values.is_valid(i)));
            }
            return Ok(Arc::new(Int64Array::from_iter_values(
                self.ranges.iter().map(|r| counts[r.end] - counts[r.start]),
            )));
        }
        let indices = match op {
            "first" | "last" => {
                let valid = values.logical_nulls();
                let present = |i: &usize| valid.as_ref().is_none_or(|nulls| nulls.is_valid(*i));
                Int64Array::from_iter(self.ranges.iter().cloned().map(|mut r| {
                    if op == "first" {
                        r.find(present)
                    } else {
                        r.rfind(present)
                    }
                    .map(|i| i as i64)
                }))
            }
            "mean" | "min" | "max" => {
                let integer = values.data_type().is_integer();
                let ty = if integer {
                    DataType::Decimal128(38, 0)
                } else if values.data_type().is_floating() {
                    DataType::Float64
                } else {
                    return Err(invalid(format!(
                        "{op} requires integer or floating-point values"
                    )));
                };
                let numeric = cast(values, &ty).map_err(invalid)?;
                if integer {
                    return self.numeric(
                        numeric.as_any().downcast_ref::<Decimal128Array>().unwrap(),
                        values,
                        op,
                        integer_mean,
                    );
                }
                return self.numeric(
                    numeric.as_any().downcast_ref::<Float64Array>().unwrap(),
                    values,
                    op,
                    float_mean,
                );
            }
            _ => return Err(invalid("Unknown temporal aggregation")),
        };
        take(values, &indices, None).map_err(invalid)
    }

    fn numeric<T: arrow::datatypes::ArrowPrimitiveType>(
        &self,
        data: &arrow::array::PrimitiveArray<T>,
        values: &ArrayRef,
        op: &str,
        mean: fn(&arrow::array::PrimitiveArray<T>, std::ops::Range<usize>) -> Option<f64>,
    ) -> PyResult<ArrayRef>
    where
        T::Native: PartialOrd,
    {
        if op == "mean" {
            return Ok(Arc::new(Float64Array::from_iter(
                self.ranges.iter().cloned().map(|r| mean(data, r)),
            )));
        }
        let indices = Int64Array::from_iter(self.ranges.iter().cloned().map(|r| {
            r.filter(|&i| data.is_valid(i))
                .reduce(|a, b| {
                    if (op == "min" && data.value(b) < data.value(a))
                        || (op == "max" && data.value(b) > data.value(a))
                    {
                        b
                    } else {
                        a
                    }
                })
                .map(|i| i as i64)
        }));
        take(values, &indices, None).map_err(invalid)
    }
}

fn integer_mean(data: &Decimal128Array, range: std::ops::Range<usize>) -> Option<f64> {
    let mut sum = 0_i128;
    let mut count = 0_i128;
    for i in range {
        if data.is_valid(i) {
            sum += data.value(i);
            count += 1;
        }
    }
    if count == 0 {
        return None;
    }
    if sum as f64 as i128 == sum {
        return Some(sum as f64 / count as f64);
    }
    // Divide before rounding the sum. Include any rounding of the quotient in the remainder.
    let quotient = (sum / count) as f64;
    let remainder = sum - quotient as i128 * count;
    Some(quotient + remainder as f64 / count as f64)
}

fn float_mean(data: &Float64Array, range: std::ops::Range<usize>) -> Option<f64> {
    fn add_with_error(a: f64, b: f64) -> (f64, f64) {
        let sum = a + b;
        let error = if a.abs() >= b.abs() {
            (a - sum) + b
        } else {
            (b - sum) + a
        };
        (sum, error)
    }

    let items = range.filter(|&i| data.is_valid(i)).map(|i| data.value(i));
    let count = items.clone().count();
    if count == 0 {
        return None;
    }
    // Compensate cancellation and scale only if the intermediate sum overflows.
    let mean = |scale: f64| {
        let mut sum = 0.0_f64;
        let mut correction = 0.0;
        for value in items.clone() {
            let (next, error) = add_with_error(sum, value / scale);
            correction += error;
            sum = next;
        }
        // Carry any low bits lost in the final addition through the division.
        let (total, error) = add_with_error(sum, correction);
        let count = count as f64;
        let quotient = total / count;
        let remainder = (-quotient).mul_add(count, total) + error;
        (quotient + remainder / count) * scale
    };
    let result = mean(1.);
    Some(if result.is_finite() {
        result
    } else {
        let scale = items.clone().map(f64::abs).fold(0., f64::max);
        if scale.is_finite() {
            mean(scale)
        } else {
            items.sum::<f64>() / count as f64
        }
    })
}
