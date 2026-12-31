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

//! Typed views of core commit notifications. Wire conversion is private to the
//! PyPaimon adapter; callback users receive domain objects.

use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use paimon::spec::{BinaryTableStats, DataFileMeta, FileKind, ManifestEntry};
use paimon::table::{internal::FileColumns, Table};
use paimon::table::{CommitCallbackContext, CommitMessage};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::snapshot::PySnapshot;
use crate::write::PyCommitMessage;

/// Retain the shared notification and materialize only the requested fields.
#[pyclass(name = "CommitCallbackContext", module = "pypaimon_rust", frozen, dict)]
pub struct PyCommitCallbackContext {
    inner: Arc<CommitCallbackContext>,
    keys: Option<Arc<FileColumns>>,
    table: Arc<Table>,
}

impl PyCommitCallbackContext {
    pub(crate) fn new(
        inner: Arc<CommitCallbackContext>,
        keys: Option<Arc<FileColumns>>,
        table: Arc<Table>,
    ) -> Self {
        Self { inner, keys, table }
    }
}

#[pymethods]
impl PyCommitCallbackContext {
    #[getter]
    fn snapshot_id(&self) -> i64 {
        self.inner.snapshot.id()
    }

    #[getter]
    fn snapshot(&self) -> PySnapshot {
        PySnapshot::new(self.inner.snapshot.clone())
    }

    #[getter]
    fn commit_entries(&self) -> PyResult<Vec<PyManifestEntry>> {
        let entries = &self.inner.commit_entries;
        let paths = self
            .table
            .data_file_paths(entries.iter())
            .map_err(crate::error::to_py_err)?;
        Ok(entries
            .iter()
            .cloned()
            .zip(paths)
            .map(|(inner, path)| PyManifestEntry {
                inner,
                columns: self.keys.clone(),
                location: Some((self.table.clone(), path)),
            })
            .collect())
    }

    #[getter]
    fn identifier(&self) -> i64 {
        self.inner.identifier
    }
}

#[pyclass(
    name = "ManifestEntry",
    module = "pypaimon_rust",
    frozen,
    skip_from_py_object
)]
#[derive(Clone)]
pub struct PyManifestEntry {
    pub(crate) inner: ManifestEntry,
    location: Option<(Arc<Table>, String)>,
    columns: Option<Arc<FileColumns>>,
}

pub(crate) async fn manifest_entries(
    table: &Table,
    entries: Vec<ManifestEntry>,
) -> paimon::Result<Vec<PyManifestEntry>> {
    let mut schemas = HashMap::new();
    let mut result = Vec::with_capacity(entries.len());
    for inner in entries {
        let columns = FileColumns::resolve(table, inner.file().schema_id, &mut schemas).await?;
        result.push(PyManifestEntry {
            inner,
            columns,
            location: None,
        });
    }
    Ok(result)
}

#[pymethods]
impl PyManifestEntry {
    #[getter]
    fn kind(&self) -> i32 {
        match self.inner.kind() {
            FileKind::Add => 0,
            FileKind::Delete => 1,
        }
    }

    /// Core BinaryRow bytes; callers can inspect metadata without decoding them.
    #[getter]
    fn partition<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.partition())
    }

    #[getter]
    fn partition_spec(&self) -> PyResult<Option<HashMap<String, String>>> {
        self.location
            .as_ref()
            .map(|(table, _)| {
                paimon::table::internal::partition_spec(table, self.inner.partition())
                    .map(|pairs| pairs.into_iter().collect())
                    .map_err(crate::error::to_py_err)
            })
            .transpose()
    }

    #[getter]
    fn bucket(&self) -> i32 {
        self.inner.bucket()
    }

    #[getter]
    fn total_buckets(&self) -> i32 {
        self.inner.total_buckets()
    }

    #[getter]
    fn file(&self) -> PyDataFileMeta {
        PyDataFileMeta {
            inner: self.inner.file().clone(),
            path: self.location.as_ref().map(|(_, path)| path.clone()),
            columns: self.columns.clone(),
        }
    }

    /// Internal v14 bridge preserves the complete file metadata for PyPaimon.
    fn _to_commit_message(&self) -> PyCommitMessage {
        PyCommitMessage::new(CommitMessage::new(
            self.inner.partition().to_vec(),
            self.inner.bucket(),
            vec![self.inner.file().clone()],
        ))
    }
}

#[pyclass(name = "DataFileMeta", module = "pypaimon_rust", frozen)]
pub struct PyDataFileMeta {
    pub(crate) inner: DataFileMeta,
    pub(crate) path: Option<String>,
    pub(crate) columns: Option<Arc<FileColumns>>,
}

#[pymethods]
impl PyDataFileMeta {
    #[getter]
    fn file_path(&self) -> Option<&str> {
        let path = self.path.as_deref()?;
        // Escaped partition values are literal directory names. Passing them
        // through a file URI parser a second time would turn %2F into a slash.
        if path.contains(['%', '?', '#']) {
            if let Some(local) = path.strip_prefix("file:") {
                return Some(
                    local
                        .strip_prefix("//localhost")
                        .or_else(|| local.strip_prefix("//").filter(|p| p.starts_with('/')))
                        .unwrap_or(local),
                );
            }
        }
        Some(path)
    }

    #[getter]
    fn file_name(&self) -> String {
        self.inner.file_name.clone()
    }

    #[getter]
    fn file_size(&self) -> i64 {
        self.inner.file_size
    }

    #[getter]
    fn row_count(&self) -> i64 {
        self.inner.row_count
    }

    #[getter]
    fn min_sequence_number(&self) -> i64 {
        self.inner.min_sequence_number
    }

    #[getter]
    fn max_sequence_number(&self) -> i64 {
        self.inner.max_sequence_number
    }

    #[getter]
    fn schema_id(&self) -> i64 {
        self.inner.schema_id
    }

    #[getter]
    fn level(&self) -> i32 {
        self.inner.level
    }

    #[getter]
    fn extra_files(&self) -> Vec<String> {
        self.inner.extra_files.clone()
    }

    #[getter]
    fn creation_time(&self) -> Option<DateTime<Utc>> {
        self.inner.creation_time
    }

    #[getter]
    fn delete_row_count(&self) -> Option<i64> {
        self.inner.delete_row_count
    }

    #[getter]
    fn file_source(&self) -> Option<i32> {
        self.inner.file_source
    }

    #[getter]
    fn value_stats_cols(&self) -> Option<Vec<String>> {
        self.inner.value_stats_cols.clone()
    }

    #[getter]
    fn external_path(&self) -> Option<String> {
        self.inner.external_path.clone()
    }

    #[getter]
    fn first_row_id(&self) -> Option<i64> {
        self.inner.first_row_id
    }

    /// Ordered physical columns, even when the manifest omits write_cols.
    #[getter]
    fn physical_columns(&self) -> Option<Vec<String>> {
        self.inner
            .write_cols
            .clone()
            .or_else(|| self.columns.as_ref()?.values.clone())
    }

    #[getter]
    fn write_cols(&self) -> Option<Vec<String>> {
        self.inner.write_cols.clone()
    }

    #[getter]
    fn column_max_sequence_numbers(&self) -> Option<Vec<i64>> {
        self.inner.column_max_sequence_numbers.clone()
    }

    #[getter]
    fn min_key<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.min_key)
    }

    #[getter]
    fn max_key<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.max_key)
    }

    #[getter]
    fn embedded_index<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.inner
            .embedded_index
            .as_ref()
            .map(|bytes| PyBytes::new(py, bytes))
    }

    #[getter]
    fn key_stats(&self) -> PyBinaryTableStats {
        PyBinaryTableStats {
            inner: self.inner.key_stats.clone(),
            fields: self.columns.as_ref().map(|c| c.keys.clone()),
        }
    }

    #[getter]
    fn value_stats(&self) -> PyResult<PyBinaryTableStats> {
        let fields = if let Some(columns) = self
            .columns
            .as_ref()
            .filter(|columns| columns.values.is_some())
        {
            let stats = self.inner.value_stats_cols.as_deref();
            let projected = columns.project(stats.or(self.inner.write_cols.as_deref()));
            if stats.is_some_and(|names| names.len() != projected.len()) {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "Unknown value statistics column in file schema",
                ));
            }
            Some(projected.into_iter().cloned().collect())
        } else {
            None
        };
        Ok(PyBinaryTableStats {
            inner: self.inner.value_stats.clone(),
            fields,
        })
    }
}

#[pyclass(name = "BinaryTableStats", module = "pypaimon_rust", frozen)]
pub struct PyBinaryTableStats {
    inner: BinaryTableStats,
    fields: Option<Vec<paimon::spec::DataField>>,
}

#[pymethods]
impl PyBinaryTableStats {
    /// Field descriptors in the same order as the binary statistics.
    #[getter]
    fn fields<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, &self.fields)?)
    }

    #[getter]
    fn min_values<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.min_values())
    }

    #[getter]
    fn max_values<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, self.inner.max_values())
    }

    #[getter]
    fn null_counts(&self) -> Vec<Option<i64>> {
        self.inner.null_counts().clone()
    }
}
