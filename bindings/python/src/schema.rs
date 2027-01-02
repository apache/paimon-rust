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
use std::ops::Deref;
use std::sync::Arc;

use arrow::pyarrow::ToPyArrow;
use paimon::spec::{ArrayType, DataField, DataType, MapType, RowType, TableSchema};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::PyDict;

use crate::table::TableSource;

// A schema can outlive the handle it came from. Share its immutable Rust
// owner while keeping the mutable Python options local to each view.
#[derive(Clone)]
pub(crate) enum SchemaSource {
    Table(TableSource),
    Stored(Arc<TableSchema>),
}

impl Deref for SchemaSource {
    type Target = TableSchema;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Table(table) => table.schema(),
            Self::Stored(schema) => schema,
        }
    }
}

#[pyclass(name = "TableSchema", module = "pypaimon_rust")]
pub struct PyTableSchema {
    pub(crate) inner: SchemaSource,
    options: PyOnceLock<Py<PyDict>>,
}

impl From<TableSource> for PyTableSchema {
    fn from(table: TableSource) -> Self {
        Self {
            inner: SchemaSource::Table(table),
            options: PyOnceLock::new(),
        }
    }
}

impl From<Arc<TableSchema>> for PyTableSchema {
    fn from(schema: Arc<TableSchema>) -> Self {
        Self {
            inner: SchemaSource::Stored(schema),
            options: PyOnceLock::new(),
        }
    }
}

impl PyTableSchema {
    pub fn new(inner: TableSchema) -> Self {
        Self::from(Arc::new(inner))
    }

    fn resolved(&self, py: Python<'_>) -> PyResult<TableSchema> {
        match self.options.get(py) {
            Some(options) => Ok(self.inner.copy_with_replaced_options(options.extract(py)?)),
            None => Ok(TableSchema::clone(&self.inner)),
        }
    }
}

#[pymethods]
impl PyTableSchema {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, (String,))> {
        Ok((
            slf.get_type().getattr("_restore")?.unbind(),
            (slf.borrow().to_json(slf.py())?,),
        ))
    }

    #[staticmethod]
    fn _restore(json: &str) -> PyResult<Self> {
        serde_json::from_str(json)
            .map(Self::new)
            .map_err(|err| pyo3::exceptions::PyValueError::new_err(err.to_string()))
    }

    fn __eq__(&self, py: Python<'_>, other: &Self) -> PyResult<bool> {
        Ok(self.resolved(py)? == other.resolved(py)?)
    }

    fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, &self.resolved(py)?)?)
    }

    /// Convert the declared fields directly, without materializing Python field objects.
    fn to_arrow_schema(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let schema = paimon::arrow::build_declared_arrow_schema(self.inner.fields())
            .map_err(crate::error::to_py_err)?;
        Ok(schema.to_pyarrow(py)?.unbind())
    }

    fn to_schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, &self.resolved(py)?.to_schema())?)
    }

    #[pyo3(signature = (new_options=None))]
    fn copy(&self, py: Python<'_>, new_options: Option<HashMap<String, String>>) -> PyResult<Self> {
        Ok(Self::new(match new_options {
            Some(options) => self.inner.copy_with_replaced_options(options),
            None => self.resolved(py)?,
        }))
    }

    #[getter]
    fn version(&self) -> i32 {
        self.inner.version()
    }

    #[getter]
    fn id(&self) -> i64 {
        self.inner.id()
    }

    #[getter]
    fn highest_field_id(&self) -> i32 {
        self.inner.highest_field_id()
    }

    #[getter]
    fn time_millis(&self) -> i64 {
        self.inner.time_millis()
    }

    #[getter]
    fn field_names(&self) -> Vec<&str> {
        self.inner
            .fields()
            .iter()
            .map(|field| field.name())
            .collect()
    }

    #[getter]
    fn trimmed_primary_keys(&self) -> Vec<String> {
        self.inner.trimmed_primary_keys()
    }

    #[getter]
    fn bucket_keys(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        Ok(self.resolved(py)?.bucket_keys())
    }

    fn cross_partition_update(&self) -> bool {
        let keys = self.inner.primary_keys();
        !keys.is_empty()
            && self
                .inner
                .partition_keys()
                .iter()
                .any(|k| !keys.contains(k))
    }

    fn to_json(&self, py: Python<'_>) -> PyResult<String> {
        serde_json::to_string(&self.resolved(py)?)
            .map_err(|err| pyo3::exceptions::PyValueError::new_err(err.to_string()))
    }

    #[getter]
    fn fields(&self) -> Vec<PyDataField> {
        (0..self.inner.fields().len())
            .map(|index| PyDataField(FieldSource::Schema(self.inner.clone(), index)))
            .collect()
    }

    #[getter]
    fn partition_keys(&self) -> Vec<String> {
        self.inner.partition_keys().to_vec()
    }

    #[getter]
    fn primary_keys(&self) -> Vec<String> {
        self.inner.primary_keys().to_vec()
    }

    #[getter]
    fn options(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
        let options = self.options.get_or_try_init(py, || {
            self.inner.options().into_pyobject(py).map(Bound::unbind)
        })?;
        Ok(options.clone_ref(py))
    }

    #[getter]
    fn comment(&self) -> Option<String> {
        self.inner.comment().map(str::to_string)
    }
}

/// Read fields directly from the SDK or from an object exposing the Paimon
/// field representation. Only the latter crosses the Python object boundary.
pub(crate) fn fields_from_python(fields: &Bound<'_, PyAny>) -> PyResult<Vec<DataField>> {
    fields
        .try_iter()?
        .map(|item| {
            let item = item?;
            if let Ok(field) = item.cast::<PyDataField>() {
                return Ok(field.borrow().as_ref().clone());
            }
            let value = if item.is_instance_of::<PyDict>() {
                item
            } else {
                item.call_method0("to_dict")?
            };
            Ok(pythonize::depythonize(&value)?)
        })
        .collect()
}

// Missing columns and casts can produce NULL even for required fields.
// Arrow map keys keep their declared nullability.
fn runtime_type(ty: &DataType, nullable: bool) -> paimon::Result<DataType> {
    Ok(match ty {
        DataType::Row(row) => DataType::Row(RowType::with_nullable(
            nullable,
            runtime_fields(row.fields())?,
        )),
        DataType::Array(array) => DataType::Array(ArrayType::with_nullable(
            nullable,
            runtime_type(array.element_type(), true)?,
        )),
        DataType::Map(map) => DataType::Map(MapType::with_nullable(
            nullable,
            runtime_type(map.key_type(), map.key_type().is_nullable())?,
            runtime_type(map.value_type(), true)?,
        )),
        _ => ty.copy_with_nullable(nullable)?,
    })
}

pub(crate) fn runtime_field(field: &DataField) -> paimon::Result<DataField> {
    Ok(field
        .clone()
        .with_data_type(runtime_type(field.data_type(), true)?))
}

pub(crate) fn runtime_fields(fields: &[DataField]) -> paimon::Result<Vec<DataField>> {
    fields.iter().map(runtime_field).collect()
}

pub(crate) fn read_fields(value: &Bound<'_, PyAny>) -> PyResult<Vec<DataField>> {
    if let Ok(json) = value.extract::<String>() {
        return serde_json::from_str::<RowType>(&json)
            .map(|row| row.fields().to_vec())
            .map_err(|err| {
                pyo3::exceptions::PyValueError::new_err(format!("invalid Paimon read type: {err}"))
            });
    }
    runtime_fields(&fields_from_python(value)?).map_err(crate::error::to_py_err)
}

// Keep the immutable schema alive without cloning each column's type tree.
// Standalone fields (including unpickled fields) own only their own value.
#[derive(Clone)]
enum FieldSource {
    Schema(SchemaSource, usize),
    Owned(Arc<DataField>),
}

#[pyclass(
    name = "DataField",
    module = "pypaimon_rust",
    from_py_object,
    frozen,
    eq,
    hash
)]
#[derive(Clone)]
pub struct PyDataField(FieldSource);

impl PyDataField {
    pub fn new(inner: DataField) -> Self {
        Self(FieldSource::Owned(Arc::new(inner)))
    }
}

impl AsRef<DataField> for PyDataField {
    fn as_ref(&self) -> &DataField {
        match &self.0 {
            FieldSource::Schema(schema, index) => &schema.fields()[*index],
            FieldSource::Owned(field) => field,
        }
    }
}

impl PartialEq for PyDataField {
    fn eq(&self, other: &Self) -> bool {
        self.as_ref() == other.as_ref()
    }
}

impl std::hash::Hash for PyDataField {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.as_ref().hash(state)
    }
}

#[pymethods]
impl PyDataField {
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, (String,))> {
        Ok((
            slf.get_type().getattr("_restore")?.unbind(),
            (crate::catalog::encode(slf.borrow().as_ref())?,),
        ))
    }

    #[staticmethod]
    fn _restore(json: &str) -> PyResult<Self> {
        crate::catalog::decode(json).map(Self::new)
    }

    #[new]
    #[pyo3(signature = (id, name, data_type, description=None, default_value=None))]
    fn py_new(
        id: i32,
        name: String,
        data_type: &Bound<'_, PyAny>,
        description: Option<String>,
        default_value: Option<String>,
    ) -> PyResult<Self> {
        let typ = pythonize::depythonize(data_type)?;
        Ok(Self::new(
            DataField::new(id, name, typ)
                .with_description(description)
                .with_default_value(default_value),
        ))
    }

    fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, self.as_ref())?)
    }

    /// Structured schema type, including nested field IDs and nullability.
    fn data_type<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, self.as_ref().data_type())?)
    }

    #[getter]
    fn default_value(&self) -> Option<&str> {
        self.as_ref().default_value()
    }

    #[getter]
    fn id(&self) -> i32 {
        self.as_ref().id()
    }

    #[getter]
    fn name(&self) -> &str {
        self.as_ref().name()
    }

    fn field_type(&self) -> String {
        // Java `DataField.type().asSQLString()`, which is what
        // `Display for DataType` renders.
        self.as_ref().data_type().to_string()
    }

    fn is_nullable(&self) -> bool {
        self.as_ref().data_type().is_nullable()
    }

    #[getter]
    fn description(&self) -> Option<String> {
        self.as_ref().description().map(str::to_string)
    }

    fn generation_expression(&self) -> Option<String> {
        self.as_ref().generation_expression().map(str::to_string)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_fields_share_the_original_storage() {
        let schema = PyTableSchema::new(
            serde_json::from_str(include_str!(
                "../../../crates/paimon/tests/fixtures/generated_column_schema.json"
            ))
            .unwrap(),
        );
        let fields = schema.fields();
        for (index, field) in fields.iter().enumerate() {
            assert!(std::ptr::eq(field.as_ref(), &schema.inner.fields()[index]));
        }
        drop(schema);
        assert_eq!(
            fields[1].as_ref().generation_expression(),
            Some("YEAR(event_time)")
        );
    }

    #[test]
    fn generated_column_metadata_is_exposed() -> PyResult<()> {
        let schema = PyTableSchema::new(
            serde_json::from_str(include_str!(
                "../../../crates/paimon/tests/fixtures/generated_column_schema.json"
            ))
            .unwrap(),
        );
        Python::attach(|py| {
            let fields = Bound::new(py, schema)?.getattr("fields")?;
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
