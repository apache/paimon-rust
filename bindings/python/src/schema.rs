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

use paimon::spec::{DataField, TableSchema};
use pyo3::prelude::*;

#[pyclass(name = "TableSchema", module = "pypaimon_rust")]
pub struct PyTableSchema {
    pub(crate) inner: TableSchema,
}

impl PyTableSchema {
    pub fn new(inner: TableSchema) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyTableSchema {
    /// Apply options to the supplied schema without opening the table's storage.
    #[staticmethod]
    fn copy_with_options(
        schema_json: &str,
        options: HashMap<String, Option<String>>,
    ) -> PyResult<Self> {
        let schema: TableSchema = serde_json::from_str(schema_json)
            .map_err(|err| pyo3::exceptions::PyValueError::new_err(err.to_string()))?;
        paimon::table::internal::copy_schema_with_options(&schema, options)
            .map(Self::new)
            .map_err(crate::table::copy_error)
    }

    fn to_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner)
            .map_err(|err| pyo3::exceptions::PyValueError::new_err(err.to_string()))
    }

    fn fields(&self) -> Vec<PyDataField> {
        self.inner
            .fields()
            .iter()
            .cloned()
            .map(PyDataField::new)
            .collect()
    }

    fn partition_keys(&self) -> Vec<String> {
        self.inner.partition_keys().to_vec()
    }

    fn primary_keys(&self) -> Vec<String> {
        self.inner.primary_keys().to_vec()
    }

    fn options(&self) -> HashMap<String, String> {
        self.inner.options().clone()
    }

    fn comment(&self) -> Option<String> {
        self.inner.comment().map(str::to_string)
    }
}

#[pyclass(name = "DataField", module = "pypaimon_rust", from_py_object)]
#[derive(Clone)]
pub struct PyDataField {
    pub(crate) inner: DataField,
}

impl PyDataField {
    pub fn new(inner: DataField) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl PyDataField {
    /// Use the schema representation to preserve nested field IDs and nullability.
    #[staticmethod]
    fn from_json(field: &str) -> PyResult<Self> {
        crate::catalog::decode(field).map(Self::new)
    }

    fn to_json(&self) -> PyResult<String> {
        crate::catalog::encode(&self.inner)
    }

    fn id(&self) -> i32 {
        self.inner.id()
    }

    fn name(&self) -> String {
        self.inner.name().to_string()
    }

    fn field_type(&self) -> String {
        // Java `DataField.type().asSQLString()`, which is what
        // `Display for DataType` renders.
        self.inner.data_type().to_string()
    }

    fn is_nullable(&self) -> bool {
        self.inner.data_type().is_nullable()
    }

    fn description(&self) -> Option<String> {
        self.inner.description().map(str::to_string)
    }

    fn generation_expression(&self) -> Option<String> {
        self.inner.generation_expression().map(str::to_string)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_column_metadata_is_exposed() -> PyResult<()> {
        let schema = PyTableSchema::new(
            serde_json::from_str(include_str!(
                "../../../crates/paimon/tests/fixtures/generated_column_schema.json"
            ))
            .unwrap(),
        );
        Python::attach(|py| {
            let fields = Bound::new(py, schema)?.call_method0("fields")?;
            let expressions = fields
                .try_iter()?
                .map(|field| {
                    field?
                        .call_method0("generation_expression")?
                        .extract::<Option<String>>()
                })
                .collect::<PyResult<Vec<_>>>()?;
            assert_eq!(expressions, [None, Some("YEAR(event_time)".into()), None]);
            Ok(())
        })
    }
}
