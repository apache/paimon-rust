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

//! Pickle frozen requests together with the SDK table, never runtime handles.
use crate::table::{Origin, PyTable};
use paimon::table::Table;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyType};
use std::sync::Arc;

pub(crate) struct SearchSource<C> {
    pub table: Arc<Table>,
    pub origin: Arc<Origin>,
    pub config: C,
}

pub(crate) type SearchPickle = (Py<PyAny>, (PyTable, Py<PyBytes>));

impl<C: serde::Serialize + serde::de::DeserializeOwned> SearchSource<C> {
    pub fn new(table: &Arc<Table>, origin: &Arc<Origin>, config: C) -> Self {
        Self {
            table: table.clone(),
            origin: origin.clone(),
            config,
        }
    }

    pub fn py_table(&self) -> PyTable {
        PyTable::from_native(self.table.clone(), self.origin.clone())
    }

    pub fn reduce(&self, ty: Bound<'_, PyType>) -> PyResult<SearchPickle> {
        let bytes = serde_json::to_vec(&self.config)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        let table = self.py_table();
        Ok((
            ty.getattr("_restore")?.unbind(),
            (table, PyBytes::new(ty.py(), &bytes).unbind()),
        ))
    }

    pub fn restore(table: &PyTable, state: &[u8]) -> PyResult<Self> {
        let config = serde_json::from_slice(state)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        Ok(Self::new(table.native()?, &table.origin, config))
    }

    pub fn snapshot(
        &self,
        py: Python<'_>,
        captured: Option<&paimon::table::ReadSnapshot>,
    ) -> PyResult<Option<crate::snapshot::PySnapshot>> {
        if let Some(view) = captured {
            return Ok(view
                .snapshot()
                .cloned()
                .map(crate::snapshot::PySnapshot::new));
        }
        // Physical file positions belong to the scan that produced them.
        // Resolving the head here could silently switch snapshots after a write.
        if !self.table.schema().primary_keys().is_empty() {
            return Ok(None);
        }
        let snapshot =
            crate::catalog::execute(py, paimon::table::internal::resolve_snapshot(&self.table))?;
        Ok(snapshot.map(crate::snapshot::PySnapshot::new))
    }
}
