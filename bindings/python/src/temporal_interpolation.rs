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

use arrow::array::{
    make_array, Array, ArrayData, ArrayRef, Decimal128Array, FixedSizeListArray, Float64Array,
    Int64Array,
};
use arrow::buffer::NullBuffer;
use arrow::compute::cast;
use arrow::datatypes::{DataType, Field};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use num_rational::BigRational;
use num_traits::{One, ToPrimitive, Zero};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::sync::Arc;

fn invalid(error: impl ToString) -> PyErr {
    PyValueError::new_err(error.to_string())
}

fn aligned(value: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    let mut data = ArrayData::from_pyarrow_bound(value)?;
    data.align_buffers();
    Ok(make_array(data))
}

pub(crate) struct Times {
    before: ArrayRef,
    after: ArrayRef,
    targets: ArrayRef,
}

impl Times {
    pub(crate) fn new(before: ArrayRef, after: ArrayRef, targets: ArrayRef) -> PyResult<Self> {
        if [&before, &after]
            .iter()
            .any(|a| a.len() != targets.len() || a.data_type() != targets.data_type())
        {
            return Err(invalid("Mismatched interpolation arrays"));
        }
        let axis = |values: ArrayRef| match values.data_type() {
            DataType::Int64 | DataType::Float64 => Ok(values),
            DataType::Float32 => cast(&values, &DataType::Float64).map_err(invalid),
            _ => Err(invalid("Expected int64, float32 or float64 time keys")),
        };
        Ok(Self {
            before: axis(before)?,
            after: axis(after)?,
            targets: axis(targets)?,
        })
    }

    // Subtract on the integer time axis before converting to a float. Keep
    // ratios exact for integer payloads, even with a floating time axis.
    fn ratio(&self, i: usize) -> PyResult<BigRational> {
        let value = |a: &ArrayRef| {
            if let Some(ints) = a.as_any().downcast_ref::<Int64Array>() {
                Ok(BigRational::from_integer(ints.value(i).into()))
            } else {
                let f = a.as_any().downcast_ref::<Float64Array>().unwrap().value(i);
                BigRational::from_float(f).ok_or_else(|| invalid("Invalid temporal key"))
            }
        };
        let start = value(&self.before)?;
        let end = value(&self.after)?;
        if start == end {
            return Ok(BigRational::zero());
        }
        Ok((value(&self.targets)? - &start) / (end - start))
    }

    fn weight(&self, i: usize) -> PyResult<f64> {
        if let Some(targets) = self.targets.as_any().downcast_ref::<Int64Array>() {
            let a = self
                .before
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(i) as i128;
            let b = self
                .after
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(i) as i128;
            let span = b - a;
            if span == 0 {
                return Ok(0.);
            }
            // For wider spans, round the ratio only after division.
            if span.abs() <= 1 << f64::MANTISSA_DIGITS {
                return Ok((targets.value(i) as i128 - a) as f64 / span as f64);
            }
        }
        self.ratio(i)?
            .to_f64()
            .ok_or_else(|| invalid("Invalid interpolation weight"))
    }

    pub(crate) fn interpolate(
        &self,
        left: &ArrayRef,
        right: &ArrayRef,
        stride: usize,
    ) -> PyResult<ArrayRef> {
        if let DataType::FixedSizeList(_, size) = left.data_type() {
            let a = left.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            let b = right.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            let next = stride
                .checked_mul(*size as usize)
                .ok_or_else(|| invalid("Invalid list width"))?;
            let items = self.interpolate(a.values(), b.values(), next)?;
            let field = Arc::new(Field::new("item", items.data_type().clone(), true));
            let nulls = NullBuffer::union(a.nulls(), b.nulls());
            return Ok(Arc::new(
                FixedSizeListArray::try_new(field, *size, items, nulls).map_err(invalid)?,
            ));
        }
        let integer = left.data_type().is_integer();
        if !integer && !left.data_type().is_floating() {
            return Err(invalid("Expected numeric interpolation values"));
        }
        let ty = if integer {
            DataType::Decimal128(38, 0)
        } else {
            DataType::Float64
        };
        let a = cast(left, &ty).map_err(invalid)?;
        let b = cast(right, &ty).map_err(invalid)?;
        let mut result = Float64Array::builder(a.len());
        for k in 0..self.targets.len() {
            if self.targets.is_null(k) || self.before.is_null(k) || self.after.is_null(k) {
                result.append_nulls(stride);
                continue;
            }
            let row = k * stride..(k + 1) * stride;
            if integer {
                let x = a.as_any().downcast_ref::<Decimal128Array>().unwrap();
                let y = b.as_any().downcast_ref::<Decimal128Array>().unwrap();
                let ratio = self.ratio(k)?;
                let complement = BigRational::one() - &ratio;
                for i in row {
                    if x.is_null(i) || y.is_null(i) {
                        result.append_null();
                        continue;
                    }
                    let weighted = &complement * BigRational::from_integer(x.value(i).into())
                        + &ratio * BigRational::from_integer(y.value(i).into());
                    result.append_value(
                        weighted
                            .to_f64()
                            .ok_or_else(|| invalid("Invalid interpolation result"))?,
                    );
                }
            } else {
                let x = a.as_any().downcast_ref::<Float64Array>().unwrap();
                let y = b.as_any().downcast_ref::<Float64Array>().unwrap();
                let weight = self.weight(k)?;
                for i in row {
                    if x.is_null(i) || y.is_null(i) {
                        result.append_null();
                        continue;
                    }
                    let (x, y) = (x.value(i), y.value(i));
                    result.append_value(if weight == 0. || x == y {
                        x
                    } else {
                        x * (1. - weight) + y * weight
                    });
                }
            }
        }
        let result = Arc::new(result.finish()) as ArrayRef;
        if integer {
            Ok(result)
        } else {
            cast(&result, left.data_type()).map_err(invalid)
        }
    }
}

/// Interpolate two gathered Arrow columns at the supplied target times.
/// The caller gathers endpoints using the positions returned by TemporalIndex.match_indices.
#[pyfunction]
pub fn temporal_interpolate(
    py: Python<'_>,
    before: &Bound<'_, PyAny>,
    after: &Bound<'_, PyAny>,
    targets: &Bound<'_, PyAny>,
    left: &Bound<'_, PyAny>,
    right: &Bound<'_, PyAny>,
) -> PyResult<Py<PyAny>> {
    let (before, after, targets, left, right) = (
        aligned(before)?,
        aligned(after)?,
        aligned(targets)?,
        aligned(left)?,
        aligned(right)?,
    );
    let result = py.detach(move || {
        if left.len() != targets.len()
            || right.len() != targets.len()
            || left.data_type() != right.data_type()
        {
            return Err(invalid("Mismatched interpolation arrays"));
        }
        let times = Times::new(before, after, targets)?;
        times.interpolate(&left, &right, 1)
    })?;
    Ok(result.to_data().to_pyarrow(py)?.unbind())
}
