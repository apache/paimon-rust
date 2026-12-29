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

use paimon::api::{
    ColumnMask, DataPolicy, ListPermissionsRequest, ListPoliciesRequest, PermissionAssignment,
    PermissionColumns, PermissionResource, PolicyType, ResourceType, RowFilter,
};
use pyo3::prelude::*;

use crate::error::to_catalog_py_err;

#[pyclass(
    name = "ResourceType",
    module = "pypaimon_rust",
    frozen,
    eq,
    hash,
    from_py_object
)]
#[derive(Clone, PartialEq, Hash)]
pub(super) struct PyResourceType(pub ResourceType);

#[pymethods]
impl PyResourceType {
    #[new]
    fn new(name: &str) -> PyResult<Self> {
        name.parse().map(Self).map_err(to_catalog_py_err)
    }

    #[classattr]
    const CATALOG: Self = Self(ResourceType::Catalog);
    #[classattr]
    const CATALOG_ALL: Self = Self(ResourceType::CatalogAll);
    #[classattr]
    const DATABASE: Self = Self(ResourceType::Database);
    #[classattr]
    const DATABASE_ALL: Self = Self(ResourceType::DatabaseAll);
    #[classattr]
    const TABLE: Self = Self(ResourceType::Table);
    #[classattr]
    const COLUMN: Self = Self(ResourceType::Column);
    #[classattr]
    const VIEW: Self = Self(ResourceType::View);
    #[classattr]
    const FUNCTION: Self = Self(ResourceType::Function);

    #[getter]
    fn name(&self) -> &'static str {
        self.0.as_str()
    }
}

#[pyclass(
    name = "PolicyType",
    module = "pypaimon_rust",
    frozen,
    eq,
    hash,
    from_py_object
)]
#[derive(Clone, PartialEq, Hash)]
pub(super) struct PyPolicyType(pub PolicyType);

#[pymethods]
impl PyPolicyType {
    #[new]
    fn new(name: &str) -> PyResult<Self> {
        name.parse().map(Self).map_err(to_catalog_py_err)
    }

    #[classattr]
    const ROW_FILTER: Self = Self(PolicyType::RowFilter);
    #[classattr]
    const COLUMN_MASKING: Self = Self(PolicyType::ColumnMasking);

    #[getter]
    fn name(&self) -> &'static str {
        self.0.as_str()
    }
}

#[pyclass(
    name = "PermissionResource",
    module = "pypaimon_rust",
    frozen,
    eq,
    from_py_object
)]
#[derive(Clone, PartialEq)]
pub(super) struct PyPermissionResource(pub PermissionResource);

#[pymethods]
impl PyPermissionResource {
    #[new]
    #[pyo3(signature = (resource_type, database=None, table=None, function=None, view=None))]
    fn new(
        resource_type: &PyResourceType,
        database: Option<&str>,
        table: Option<&str>,
        function: Option<&str>,
        view: Option<&str>,
    ) -> PyResult<Self> {
        PermissionResource::new(resource_type.0, database, table, function, view)
            .map(Self)
            .map_err(to_catalog_py_err)
    }

    #[getter]
    fn resource_type(&self) -> PyResourceType {
        PyResourceType(self.0.resource_type())
    }

    #[getter]
    fn database(&self) -> Option<&str> {
        self.0.database_name()
    }

    #[getter]
    fn table(&self) -> Option<&str> {
        self.0.table_name()
    }

    #[getter]
    fn function(&self) -> Option<&str> {
        self.0.function_name()
    }

    #[getter]
    fn view(&self) -> Option<&str> {
        self.0.view_name()
    }
}

#[pyclass(
    name = "PermissionColumns",
    module = "pypaimon_rust",
    frozen,
    eq,
    from_py_object
)]
#[derive(Clone, PartialEq)]
pub(super) struct PyPermissionColumns(PermissionColumns);

#[pymethods]
impl PyPermissionColumns {
    #[staticmethod]
    fn names(column_names: Vec<String>) -> PyResult<Self> {
        PermissionColumns::names(column_names)
            .map(Self)
            .map_err(to_catalog_py_err)
    }

    #[staticmethod]
    fn excluded(excluded_column_names: Vec<String>) -> PyResult<Self> {
        PermissionColumns::excluded(excluded_column_names)
            .map(Self)
            .map_err(to_catalog_py_err)
    }

    #[getter]
    fn column_names(&self) -> Option<Vec<String>> {
        self.0.column_names().map(<[_]>::to_vec)
    }

    #[getter]
    fn excluded_column_names(&self) -> Option<Vec<String>> {
        self.0.excluded_column_names().map(<[_]>::to_vec)
    }
}

#[pyclass(name = "PermissionAssignment", module = "pypaimon_rust", frozen, eq)]
#[derive(PartialEq)]
pub(super) struct PyPermissionAssignment(pub PermissionAssignment);

#[pymethods]
impl PyPermissionAssignment {
    #[new]
    #[pyo3(signature = (resource, access, principal, columns=None, expire_time=None))]
    fn new(
        resource: PyPermissionResource,
        access: &str,
        principal: &str,
        columns: Option<PyPermissionColumns>,
        expire_time: Option<&str>,
    ) -> PyResult<Self> {
        PermissionAssignment::new(
            resource.0,
            access,
            principal,
            columns.map(|c| c.0),
            expire_time,
        )
        .map(Self)
        .map_err(to_catalog_py_err)
    }

    #[getter]
    fn resource(&self) -> PyPermissionResource {
        PyPermissionResource(self.0.resource().clone())
    }

    #[getter]
    fn access(&self) -> &str {
        self.0.access()
    }

    #[getter]
    fn principal(&self) -> &str {
        self.0.principal()
    }

    #[getter]
    fn columns(&self) -> Option<PyPermissionColumns> {
        self.0.columns().cloned().map(PyPermissionColumns)
    }

    #[getter]
    fn expire_time(&self) -> Option<&str> {
        self.0.expire_time()
    }
}

#[pyclass(name = "ListPermissionsRequest", module = "pypaimon_rust", frozen)]
pub(super) struct PyListPermissionsRequest(pub ListPermissionsRequest);

#[pymethods]
impl PyListPermissionsRequest {
    #[new]
    #[pyo3(signature = (resource, principal=None, access=None, max_results=None, page_token=None))]
    fn new(
        resource: PyPermissionResource,
        principal: Option<String>,
        access: Option<String>,
        max_results: Option<u32>,
        page_token: Option<String>,
    ) -> Self {
        Self(ListPermissionsRequest {
            resource: resource.0,
            principal,
            access,
            max_results,
            page_token,
        })
    }
}

#[pyclass(
    name = "RowFilter",
    module = "pypaimon_rust",
    frozen,
    eq,
    from_py_object
)]
#[derive(Clone, PartialEq)]
pub(super) struct PyRowFilter(RowFilter);

#[pymethods]
impl PyRowFilter {
    #[new]
    fn new(predicate: String) -> PyResult<Self> {
        RowFilter::new(predicate)
            .map(Self)
            .map_err(to_catalog_py_err)
    }

    #[getter]
    fn predicate(&self) -> &str {
        self.0.predicate()
    }
}

#[pyclass(
    name = "ColumnMask",
    module = "pypaimon_rust",
    frozen,
    eq,
    from_py_object
)]
#[derive(Clone, PartialEq)]
pub(super) struct PyColumnMask(ColumnMask);

#[pymethods]
impl PyColumnMask {
    #[new]
    fn new(on_column: String, transform: String) -> PyResult<Self> {
        ColumnMask::new(on_column, transform)
            .map(Self)
            .map_err(to_catalog_py_err)
    }

    #[getter]
    fn on_column(&self) -> &str {
        self.0.on_column()
    }

    #[getter]
    fn transform(&self) -> &str {
        self.0.transform()
    }
}

#[pyclass(name = "DataPolicy", module = "pypaimon_rust", frozen, eq)]
#[derive(PartialEq)]
pub(super) struct PyDataPolicy(pub DataPolicy);

#[pymethods]
impl PyDataPolicy {
    #[new]
    #[pyo3(signature = (resource, principal, *, row_filter=None, column_mask=None))]
    fn new(
        resource: PyPermissionResource,
        principal: &str,
        row_filter: Option<PyRowFilter>,
        column_mask: Option<PyColumnMask>,
    ) -> PyResult<Self> {
        DataPolicy::new(
            resource.0,
            row_filter.map(|f| f.0),
            column_mask.map(|m| m.0),
            principal,
        )
        .map(Self)
        .map_err(to_catalog_py_err)
    }

    #[getter]
    fn resource(&self) -> PyPermissionResource {
        PyPermissionResource(self.0.resource().clone())
    }

    #[getter]
    fn principal(&self) -> &str {
        self.0.principal()
    }

    #[getter]
    fn policy_type(&self) -> PyPolicyType {
        PyPolicyType(self.0.policy_type())
    }

    #[getter]
    fn row_filter(&self) -> Option<PyRowFilter> {
        self.0.row_filter().cloned().map(PyRowFilter)
    }

    #[getter]
    fn column_mask(&self) -> Option<PyColumnMask> {
        self.0.column_mask().cloned().map(PyColumnMask)
    }
}

#[pyclass(name = "ListPoliciesRequest", module = "pypaimon_rust", frozen)]
pub(super) struct PyListPoliciesRequest(pub ListPoliciesRequest);

#[pymethods]
impl PyListPoliciesRequest {
    #[new]
    #[pyo3(signature = (resource, policy_type=None, principal=None, column=None, max_results=None, page_token=None))]
    fn new(
        resource: PyPermissionResource,
        policy_type: Option<&PyPolicyType>,
        principal: Option<String>,
        column: Option<String>,
        max_results: Option<u32>,
        page_token: Option<String>,
    ) -> Self {
        Self(ListPoliciesRequest {
            resource: resource.0,
            policy_type: policy_type.map(|t| t.0),
            principal,
            column,
            max_results,
            page_token,
        })
    }
}
