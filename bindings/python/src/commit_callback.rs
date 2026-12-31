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

use std::collections::{hash_map::Entry, HashMap};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use paimon::spec::{BinaryTableStats, DataFileMeta, FileKind, ManifestEntry};
use paimon::table::internal::{BucketPaths, FileColumns};
use paimon::table::{CommitCallbackContext, CommitMessage, Table};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::error::to_py_err;
use crate::snapshot::PySnapshot;
use crate::write::PyCommitMessage;

/// Retain the shared notification and materialize only the requested fields.
#[pyclass(name = "CommitCallbackContext", module = "pypaimon_rust", frozen)]
pub struct PyCommitCallbackContext {
    inner: Arc<CommitCallbackContext>,
    paths: Arc<BucketPaths>,
    keys: Option<Arc<FileColumns>>,
}

impl PyCommitCallbackContext {
    pub(crate) fn new(
        inner: Arc<CommitCallbackContext>,
        paths: Arc<BucketPaths>,
        keys: Option<Arc<FileColumns>>,
    ) -> Self {
        Self { inner, paths, keys }
    }

    fn entry(&self, entry: &ManifestEntry) -> PyManifestEntry {
        PyManifestEntry {
            inner: entry.clone(),
            columns: self.keys.clone(),
        }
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
    fn commit_entries(&self) -> Vec<PyManifestEntry> {
        self.inner
            .commit_entries
            .iter()
            .map(|entry| self.entry(entry))
            .collect()
    }

    /// PyPaimon needs logical paths only when a listener inspects the file delta.
    fn _commit_entries_with_paths(
        &self,
        py: Python<'_>,
    ) -> PyResult<Vec<(PyManifestEntry, String)>> {
        py.detach(|| {
            let mut parents = HashMap::new();
            let mut result = Vec::with_capacity(self.inner.commit_entries.len());
            for entry in &self.inner.commit_entries {
                let file = entry.file();
                let path = if let Some(path) = &file.external_path {
                    path.clone()
                } else {
                    let key = (entry.partition(), entry.bucket());
                    let parent = match parents.entry(key) {
                        Entry::Occupied(e) => e.into_mut(),
                        Entry::Vacant(e) => {
                            e.insert(self.paths.resolve(key.0, key.1).map_err(to_py_err)?)
                        }
                    };
                    file.data_file_path(parent)
                };
                result.push((self.entry(entry), path));
            }
            Ok(result)
        })
    }

    #[getter]
    fn identifier(&self) -> i64 {
        self.inner.identifier
    }

    /// Internal lossless Snapshot conversion for the PyPaimon adapter.
    fn _snapshot_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner.snapshot).map_err(|error| {
            pyo3::exceptions::PyValueError::new_err(format!(
                "Cannot serialize callback snapshot: {error}"
            ))
        })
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
    inner: ManifestEntry,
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
        result.push(PyManifestEntry { inner, columns });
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
    pub(crate) columns: Option<Arc<FileColumns>>,
}

#[pymethods]
impl PyDataFileMeta {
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
