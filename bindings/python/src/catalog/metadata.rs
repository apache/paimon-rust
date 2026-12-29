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

use paimon::api::model::{Model, ModelDefinition, ModelField};
use paimon::api::rest_api::{GetSemanticViewResponse, SemanticViewDefinition};
use paimon::catalog::Identifier;
use paimon::spec::Partition;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{IntoPyDict, PyDict};

use super::Properties;

#[pyclass(
    name = "Identifier",
    module = "pypaimon_rust",
    frozen,
    eq,
    hash,
    skip_from_py_object
)]
#[derive(Clone, PartialEq, Hash)]
pub(super) struct PyIdentifier(pub Identifier);

// Keep shorthand strings and pairs at the Python boundary. Catalog methods
// always receive a qualified identifier, even when names contain dots.
impl FromPyObject<'_, '_> for PyIdentifier {
    type Error = PyErr;

    fn extract(value: Borrowed<'_, '_, PyAny>) -> PyResult<Self> {
        if let Ok(id) = value.cast::<Self>() {
            return Ok(id.get().clone());
        }
        let (database, object_name) = if let Ok(name) = value.extract::<String>() {
            let (database, object) = name.split_once('.').ok_or_else(|| {
                PyValueError::new_err(format!(
                    "expected identifier in 'db.table' format, got '{name}'"
                ))
            })?;
            (database.to_string(), object.to_string())
        } else {
            value.extract::<(String, String)>()?
        };
        Self::new(database, object_name)
    }
}

#[pymethods]
impl PyIdentifier {
    #[new]
    fn new(database: String, object_name: String) -> PyResult<Self> {
        if database.is_empty() || object_name.is_empty() {
            return Err(PyValueError::new_err(
                "database and table names must not be empty",
            ));
        }
        Ok(Self(Identifier::new(database, object_name)))
    }

    #[getter]
    fn database(&self) -> &str {
        self.0.database()
    }

    #[getter]
    fn object_name(&self) -> &str {
        self.0.object()
    }

    fn __str__(&self) -> String {
        self.0.full_name()
    }
}

/// Catalog metadata, including completion and audit information absent from scan entries.
#[pyclass(name = "Partition", module = "pypaimon_rust", frozen, get_all)]
pub(super) struct PyPartition {
    spec: Py<PyDict>,
    record_count: i64,
    file_size_in_bytes: i64,
    file_count: i64,
    last_file_creation_time: i64,
    total_buckets: i32,
    done: bool,
    created_at: Option<i64>,
    created_by: Option<String>,
    updated_at: Option<i64>,
    updated_by: Option<String>,
    options: Option<Properties>,
}

impl PyPartition {
    pub(super) fn collect<S: IntoIterator<Item = (String, String)>>(
        py: Python<'_>,
        rows: Vec<Partition<S>>,
    ) -> PyResult<Vec<Self>> {
        rows.into_iter()
            .map(|p| {
                Ok(Self {
                    // Preserve the schema order of filesystem partitions.
                    spec: p.spec.into_py_dict(py)?.unbind(),
                    record_count: p.record_count,
                    file_size_in_bytes: p.file_size_in_bytes,
                    file_count: p.file_count,
                    last_file_creation_time: p.last_file_creation_time,
                    total_buckets: p.total_buckets,
                    done: p.done,
                    created_at: p.created_at,
                    created_by: p.created_by,
                    updated_at: p.updated_at,
                    updated_by: p.updated_by,
                    options: p.options,
                })
            })
            .collect()
    }
}

#[pyclass(
    name = "ModelField",
    module = "pypaimon_rust",
    frozen,
    eq,
    from_py_object
)]
#[derive(Clone, PartialEq)]
pub(super) struct PyModelField(ModelField);

#[pymethods]
impl PyModelField {
    #[new]
    #[pyo3(signature = (name, data_type, modality=None))]
    fn new(name: String, data_type: String, modality: Option<String>) -> Self {
        Self(ModelField {
            name,
            data_type,
            modality,
        })
    }

    #[getter]
    fn name(&self) -> &str {
        &self.0.name
    }

    #[getter]
    fn data_type(&self) -> &str {
        &self.0.data_type
    }

    #[getter]
    fn modality(&self) -> Option<&str> {
        self.0.modality.as_deref()
    }
}

#[pyclass(
    name = "ProviderModelDefinition",
    module = "pypaimon_rust",
    frozen,
    eq,
    get_all,
    from_py_object
)]
#[derive(Clone, PartialEq)]
pub(super) struct PyProviderModelDefinition {
    provider: String,
    provider_model: String,
    inputs: Vec<PyModelField>,
    outputs: Option<Vec<PyModelField>>,
    options: Properties,
}

#[pymethods]
impl PyProviderModelDefinition {
    #[new]
    #[pyo3(signature = (provider, provider_model, inputs, outputs=None, options=None))]
    fn new(
        provider: String,
        provider_model: String,
        inputs: Vec<PyModelField>,
        outputs: Option<Vec<PyModelField>>,
        options: Option<Properties>,
    ) -> Self {
        Self {
            provider,
            provider_model,
            inputs,
            outputs,
            options: options.unwrap_or_default(),
        }
    }
}

#[pyclass(name = "Model", module = "pypaimon_rust", frozen, eq)]
#[derive(PartialEq)]
pub(super) struct PyModel {
    pub identifier: Identifier,
    pub inner: Model,
}

impl PyModel {
    pub(super) fn from_model(database: &str, inner: Model) -> Self {
        Self {
            identifier: Identifier::new(database, &inner.name),
            inner,
        }
    }
}

#[pymethods]
impl PyModel {
    #[new]
    #[pyo3(signature = (identifier, definition, comment=None))]
    fn new(
        identifier: PyIdentifier,
        definition: PyProviderModelDefinition,
        comment: Option<String>,
    ) -> Self {
        let fields = |values: Vec<PyModelField>| values.into_iter().map(|f| f.0).collect();
        let inner = Model {
            name: identifier.0.object().to_owned(),
            comment,
            definition: ModelDefinition::Provider {
                provider: definition.provider,
                provider_model: definition.provider_model,
                inputs: fields(definition.inputs),
                outputs: definition.outputs.map(fields),
                options: definition.options,
            },
        };
        Self {
            identifier: identifier.0,
            inner,
        }
    }

    #[getter]
    fn identifier(&self) -> PyIdentifier {
        PyIdentifier(self.identifier.clone())
    }

    #[getter]
    fn comment(&self) -> Option<&str> {
        self.inner.comment.as_deref()
    }

    #[getter]
    fn definition(&self) -> PyProviderModelDefinition {
        let ModelDefinition::Provider {
            provider,
            provider_model,
            inputs,
            outputs,
            options,
        } = &self.inner.definition;
        let fields = |values: &Vec<ModelField>| values.iter().cloned().map(PyModelField).collect();
        PyProviderModelDefinition {
            provider: provider.clone(),
            provider_model: provider_model.clone(),
            inputs: fields(inputs),
            outputs: outputs.as_ref().map(fields),
            options: options.clone(),
        }
    }
}

#[pyclass(name = "SemanticViewDefinition", module = "pypaimon_rust", frozen, eq)]
#[derive(PartialEq)]
pub(super) struct PySemanticViewDefinition(pub SemanticViewDefinition);

#[pymethods]
impl PySemanticViewDefinition {
    #[new]
    fn new(format: String, content: String) -> Self {
        Self(SemanticViewDefinition { format, content })
    }

    #[getter]
    fn format(&self) -> &str {
        &self.0.format
    }

    #[getter]
    fn content(&self) -> &str {
        &self.0.content
    }
}

#[pyclass(name = "SemanticView", module = "pypaimon_rust", frozen, eq)]
#[derive(PartialEq)]
pub(super) struct PySemanticView(pub GetSemanticViewResponse);

#[pymethods]
impl PySemanticView {
    #[getter]
    fn name(&self) -> &str {
        &self.0.name
    }

    #[getter]
    fn definition(&self) -> PySemanticViewDefinition {
        PySemanticViewDefinition(self.0.definition.clone())
    }
}
