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

use arrow::array::{Array, BinaryArray, LargeBinaryArray, StructArray};
use paimon::variant::{VariantKind, VariantProjection, VariantRef};
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};
use pyo3::IntoPyObjectExt;

fn invalid(err: paimon::Error) -> PyErr {
    PyValueError::new_err(format!("MALFORMED_VARIANT: {err}"))
}

fn to_python(py: Python<'_>, value: VariantRef<'_>) -> PyResult<Py<PyAny>> {
    use VariantKind as K;
    let kind = value.kind().map_err(invalid)?;
    let obj = match kind {
        K::Object => {
            let obj = PyDict::new(py);
            for (name, field) in value.fields().map_err(invalid)? {
                obj.set_item(name, to_python(py, field)?)?;
            }
            obj.into_any()
        }
        K::Array => {
            let items = PyList::empty(py);
            for element in value.array_elements().map_err(invalid)? {
                items.append(to_python(py, element)?)?;
            }
            items.into_any()
        }
        K::Null => return Ok(py.None()),
        K::Boolean => value
            .get_boolean()
            .map_err(invalid)?
            .into_bound_py_any(py)?,
        K::String => value.get_string().map_err(invalid)?.into_bound_py_any(py)?,
        K::Long => value.get_long().map_err(invalid)?.into_bound_py_any(py)?,
        K::Double => value.get_double().map_err(invalid)?.into_bound_py_any(py)?,
        K::Float => value.get_float().map_err(invalid)?.into_bound_py_any(py)?,
        K::Decimal => {
            let decimal = value.get_decimal().map_err(invalid)?;
            let exact = format!("{}e{}", decimal.unscaled, -i32::from(decimal.scale));
            py.import("decimal")?.getattr("Decimal")?.call1((exact,))?
        }
        K::Binary => PyBytes::new(py, value.get_binary().map_err(invalid)?).into_any(),
        K::Uuid => py
            .import("uuid")?
            .getattr("UUID")?
            .call1((value.get_uuid().map_err(invalid)?.to_string(),))?,
        K::Date | K::Timestamp | K::TimestampNtz => {
            let pa = py.import("pyarrow")?;
            let ty = match kind {
                K::Date => pa.call_method0("date32")?,
                K::Timestamp => pa.call_method1("timestamp", ("us", "UTC"))?,
                _ => pa.call_method1("timestamp", ("us",))?,
            };
            pa.call_method1("scalar", (value.get_long().map_err(invalid)?, ty))?
                .call_method0("as_py")?
        }
    };
    Ok(obj.unbind())
}

fn bytes(array: &dyn Array, row: usize) -> PyResult<&[u8]> {
    if array.is_null(row) {
        return Err(PyValueError::new_err("MALFORMED_VARIANT: null child"));
    }
    if let Some(a) = array.as_any().downcast_ref::<BinaryArray>() {
        Ok(a.value(row))
    } else if let Some(a) = array.as_any().downcast_ref::<LargeBinaryArray>() {
        Ok(a.value(row))
    } else {
        Err(PyTypeError::new_err(
            "Expected binary VARIANT value and metadata",
        ))
    }
}

#[pyfunction]
pub(super) fn variant_to_pylist(
    py: Python<'_>,
    column: &Bound<'_, PyAny>,
    fields: Vec<String>,
) -> PyResult<Py<PyList>> {
    let pa = py.import("pyarrow")?;
    let input = super::import_variant_array(&pa, &pa.getattr("types")?, column)?;
    input
        .validate_full()
        .map_err(|e| PyValueError::new_err(e.to_string()))?;
    let input = StructArray::from(input);
    let result = PyList::empty(py);
    let mut projection = VariantProjection::new(&fields);
    for row in 0..input.len() {
        if input.is_null(row) {
            result.append(py.None())?;
            continue;
        }
        let selected = projection
            .project(
                bytes(input.column(0).as_ref(), row)?,
                bytes(input.column(1).as_ref(), row)?,
            )
            .map_err(invalid)?
            .ok_or_else(|| PyTypeError::new_err("VARIANT root must be an object"))?;
        let item = PyDict::new(py);
        for (key, field) in fields.iter().zip(selected.iter().copied()) {
            if let Some(child) = field {
                item.set_item(key, to_python(py, child)?)?;
            }
        }
        result.append(item)?;
    }
    Ok(result.unbind())
}
