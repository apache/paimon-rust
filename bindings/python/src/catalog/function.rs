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

use paimon::catalog::{Function, FunctionChange, FunctionDefinition, FunctionFileResource};
use paimon::spec::DataField;
use pyo3::prelude::*;
use std::collections::HashMap;

use super::metadata::PyIdentifier;
use super::Properties;
use crate::schema::PyDataField;

#[pyclass(
    name = "FunctionFileResource",
    module = "pypaimon_rust",
    frozen,
    eq,
    from_py_object
)]
#[derive(Clone, PartialEq)]
pub(super) struct PyFunctionFileResource(FunctionFileResource);

#[pymethods]
impl PyFunctionFileResource {
    #[new]
    fn new(resource_type: String, uri: String) -> Self {
        Self(FunctionFileResource::new(resource_type, uri))
    }

    #[getter]
    fn resource_type(&self) -> &str {
        self.0.resource_type()
    }

    #[getter]
    fn uri(&self) -> &str {
        self.0.uri()
    }
}

#[pyclass(
    name = "FunctionDefinition",
    module = "pypaimon_rust",
    eq,
    from_py_object
)]
#[derive(Clone, PartialEq)]
pub(super) enum PyFunctionDefinition {
    Sql {
        definition: String,
    },
    Lambda {
        definition: String,
        language: String,
    },
    File {
        file_resources: Vec<PyFunctionFileResource>,
        language: String,
        class_name: String,
        function_name: String,
    },
}

impl From<PyFunctionDefinition> for FunctionDefinition {
    fn from(def: PyFunctionDefinition) -> Self {
        match def {
            PyFunctionDefinition::Sql { definition } => Self::Sql { definition },
            PyFunctionDefinition::Lambda {
                definition,
                language,
            } => Self::Lambda {
                definition,
                language,
            },
            PyFunctionDefinition::File {
                file_resources,
                language,
                class_name,
                function_name,
            } => Self::File {
                file_resources: file_resources.into_iter().map(|f| f.0).collect(),
                language,
                class_name,
                function_name,
            },
        }
    }
}

impl From<FunctionDefinition> for PyFunctionDefinition {
    fn from(def: FunctionDefinition) -> Self {
        match def {
            FunctionDefinition::Sql { definition } => Self::Sql { definition },
            FunctionDefinition::Lambda {
                definition,
                language,
            } => Self::Lambda {
                definition,
                language,
            },
            FunctionDefinition::File {
                file_resources,
                language,
                class_name,
                function_name,
            } => Self::File {
                file_resources: file_resources
                    .into_iter()
                    .map(PyFunctionFileResource)
                    .collect(),
                language,
                class_name,
                function_name,
            },
        }
    }
}

#[pyclass(name = "Function", module = "pypaimon_rust", frozen, eq)]
#[derive(PartialEq)]
pub(super) struct PyFunction(pub Function);

#[pymethods]
impl PyFunction {
    #[new]
    #[pyo3(signature = (identifier, input_params=None, return_params=None, deterministic=false, definitions=None, comment=None, options=None))]
    fn new(
        identifier: PyIdentifier,
        input_params: Option<Vec<PyDataField>>,
        return_params: Option<Vec<PyDataField>>,
        deterministic: bool,
        definitions: Option<HashMap<String, PyFunctionDefinition>>,
        comment: Option<String>,
        options: Option<Properties>,
    ) -> Self {
        let fields = |fields: Vec<PyDataField>| fields.into_iter().map(|f| f.inner).collect();
        Self(Function::new(
            identifier.0,
            input_params.map(fields),
            return_params.map(fields),
            deterministic,
            definitions
                .unwrap_or_default()
                .into_iter()
                .map(|(name, def)| (name, def.into()))
                .collect(),
            comment,
            options.unwrap_or_default(),
        ))
    }

    #[getter]
    fn identifier(&self) -> PyIdentifier {
        PyIdentifier(self.0.identifier().clone())
    }

    #[getter]
    fn input_params(&self) -> Option<Vec<PyDataField>> {
        self.0.input_params().map(fields)
    }

    #[getter]
    fn return_params(&self) -> Option<Vec<PyDataField>> {
        self.0.return_params().map(fields)
    }

    #[getter]
    fn deterministic(&self) -> bool {
        self.0.is_deterministic()
    }

    #[getter]
    fn definitions(&self) -> HashMap<String, PyFunctionDefinition> {
        self.0
            .definitions()
            .iter()
            .map(|(name, def)| (name.clone(), def.clone().into()))
            .collect()
    }

    #[getter]
    fn comment(&self) -> Option<&str> {
        self.0.comment()
    }

    #[getter]
    fn options(&self) -> &Properties {
        self.0.options()
    }
}

fn fields(values: &[DataField]) -> Vec<PyDataField> {
    values.iter().cloned().map(PyDataField::new).collect()
}

#[pyclass(
    name = "FunctionChange",
    module = "pypaimon_rust",
    frozen,
    from_py_object
)]
#[derive(Clone)]
pub(super) struct PyFunctionChange(pub FunctionChange);

#[pymethods]
impl PyFunctionChange {
    #[staticmethod]
    fn set_option(key: String, value: String) -> Self {
        Self(FunctionChange::SetOption { key, value })
    }

    #[staticmethod]
    fn remove_option(key: String) -> Self {
        Self(FunctionChange::RemoveOption { key })
    }

    #[staticmethod]
    fn update_comment(comment: Option<String>) -> Self {
        Self(FunctionChange::UpdateComment { comment })
    }

    #[staticmethod]
    fn add_definition(name: String, definition: PyFunctionDefinition) -> Self {
        Self(FunctionChange::AddDefinition {
            name,
            definition: definition.into(),
        })
    }

    #[staticmethod]
    fn update_definition(name: String, definition: PyFunctionDefinition) -> Self {
        Self(FunctionChange::UpdateDefinition {
            name,
            definition: definition.into(),
        })
    }

    #[staticmethod]
    fn drop_definition(name: String) -> Self {
        Self(FunctionChange::DropDefinition { name })
    }
}
