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

//! File-store paths bound to the table's selected schema and partition order.

use std::borrow::Cow;

use paimon::spec::BinaryRow;
use paimon::table::internal::{BucketPaths, IndexFileLocation};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};

use crate::error::to_py_err;
use crate::predicate::py_to_datum;
use crate::search_plan::PyIndexFileMeta;

/// Keep escaped partition values literal when a local path passes through FileIO.
pub(crate) fn file_io_path(path: &str) -> &str {
    if path.contains(['%', '?', '#']) {
        if let Some(local) = path.strip_prefix("file:") {
            return local
                .strip_prefix("//localhost")
                .filter(|p| p.starts_with('/'))
                .or_else(|| local.strip_prefix("//").filter(|p| p.starts_with('/')))
                .unwrap_or(local);
        }
    }
    path
}

#[pyclass(name = "FileStorePathFactory", module = "pypaimon_rust", frozen)]
pub struct PyFileStorePathFactory {
    root: String,
    buckets: BucketPaths,
    #[pyo3(get)]
    data_file_path_directory: Option<String>,
    #[pyo3(get)]
    index_file_in_data_file_dir: bool,
}

impl PyFileStorePathFactory {
    pub(crate) fn new(table: &paimon::table::Table) -> PyResult<Self> {
        let options = table.schema().core_options();
        let directory = options.data_file_path_directory();
        if directory == Some("") {
            return Err(PyValueError::new_err(
                "data-file.path-directory must not be empty",
            ));
        }
        Ok(Self {
            root: table.location().trim_end_matches('/').to_owned(),
            buckets: BucketPaths::for_schema(table.location(), table.schema())
                .map_err(to_py_err)?,
            data_file_path_directory: directory.map(str::to_owned),
            index_file_in_data_file_dir: options.index_file_in_data_file_dir(),
        })
    }

    fn partition<'a>(&self, values: &'a Bound<'_, PyAny>) -> PyResult<Cow<'a, [u8]>> {
        if let Ok(bytes) = values.cast::<PyBytes>() {
            return Ok(bytes.as_bytes().into());
        }
        let fields = self.buckets.partition_fields();
        if fields.len() != values.len()? {
            return Err(PyValueError::new_err(
                "partition arity does not match partition fields",
            ));
        }
        let values = fields
            .iter()
            .enumerate()
            .map(|(pos, field)| {
                let value = values.get_item(pos)?;
                (!value.is_none())
                    .then(|| py_to_datum(&value, field.data_type()))
                    .transpose()
            })
            .collect::<PyResult<Vec<_>>>()?;
        let datums = values
            .iter()
            .zip(fields)
            .map(|(value, field)| (value.as_ref(), field.data_type()))
            .collect::<Vec<_>>();
        Ok(BinaryRow::from_datums(&datums).to_serialized_bytes().into())
    }

    pub(crate) fn values(&self, partition: &Bound<'_, PyAny>) -> PyResult<Vec<(String, String)>> {
        self.buckets
            .values(&self.partition(partition)?)
            .map_err(to_py_err)
    }

    pub(crate) fn logical_bucket_path(
        &self,
        partition: &Bound<'_, PyAny>,
        bucket: i32,
    ) -> PyResult<String> {
        self.buckets
            .resolve(&self.partition(partition)?, bucket)
            .map_err(to_py_err)
    }

    fn global(&self) -> IndexFileLocation<'_> {
        IndexFileLocation::Global {
            table_path: &self.root,
        }
    }
}

fn index_parts(file: &Bound<'_, PyAny>) -> PyResult<(String, Option<String>)> {
    if let Ok(meta) = file.cast::<PyIndexFileMeta>() {
        let meta = meta.borrow();
        return Ok((
            meta.inner.file_name.clone(),
            meta.inner.external_path.clone(),
        ));
    }
    Ok((
        file.getattr("file_name")?.extract()?,
        file.getattr("external_path")?.extract()?,
    ))
}

#[pymethods]
impl PyFileStorePathFactory {
    fn root(&self) -> &str {
        &self.root
    }

    fn manifest_path(&self) -> String {
        format!("{}/manifest", self.root)
    }

    fn index_path(&self) -> String {
        self.global().directory()
    }

    fn statistics_path(&self) -> String {
        format!("{}/statistics", self.root)
    }

    fn data_file_path(&self) -> &str {
        if self.data_file_path_directory.is_some() {
            file_io_path(self.buckets.location())
        } else {
            &self.root
        }
    }

    fn partition_spec<'py>(
        &self,
        py: Python<'py>,
        partition: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, PyDict>> {
        let result = PyDict::new(py);
        for (name, value) in self.values(partition)? {
            result.set_item(name, value)?;
        }
        Ok(result)
    }

    pub(crate) fn relative_bucket_path(
        &self,
        partition: &Bound<'_, PyAny>,
        bucket: i32,
    ) -> PyResult<String> {
        self.buckets
            .relative(
                &self.partition(partition)?,
                bucket,
                self.data_file_path_directory.as_deref(),
            )
            .map_err(to_py_err)
    }

    fn bucket_path(&self, partition: &Bound<'_, PyAny>, bucket: i32) -> PyResult<String> {
        let path = self.logical_bucket_path(partition, bucket)?;
        if self.data_file_path_directory.is_some() {
            Ok(file_io_path(&path).to_owned())
        } else {
            Ok(path)
        }
    }

    fn index_file_path(&self, index_file: &Bound<'_, PyAny>) -> PyResult<String> {
        let (name, external) = index_parts(index_file)?;
        Ok(self.global().resolve(&name, external.as_deref()))
    }

    fn bucket_index_directory(
        &self,
        partition: &Bound<'_, PyAny>,
        bucket: i32,
    ) -> PyResult<String> {
        if !self.index_file_in_data_file_dir {
            return Ok(self.index_path());
        }
        Ok(file_io_path(&self.logical_bucket_path(partition, bucket)?).to_owned())
    }

    fn bucket_index_path(
        &self,
        partition: &Bound<'_, PyAny>,
        bucket: i32,
        index_file: &Bound<'_, PyAny>,
    ) -> PyResult<String> {
        let (name, external) = index_parts(index_file)?;
        let parent = if self.index_file_in_data_file_dir && external.is_none() {
            self.logical_bucket_path(partition, bucket)?
        } else {
            String::new()
        };
        let path = IndexFileLocation::BucketLocal {
            table_path: &self.root,
            bucket_path: &parent,
            index_file_in_data_file_dir: self.index_file_in_data_file_dir,
        }
        .resolve(&name, external.as_deref());
        if self.index_file_in_data_file_dir {
            Ok(file_io_path(&path).to_owned())
        } else {
            Ok(path)
        }
    }
}
