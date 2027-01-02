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

mod blob_column;

use blob_column::BlobColumn;
use std::borrow::Cow;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use arrow::array::{Array, ArrayRef, AsArray, StructArray};
use bytes::Bytes;
use paimon::io::{FileIO, FileStatus, FileWrite, PresignedBlob};
use paimon::spec::{BlobDescriptor, BlobViewStruct};
use paimon_datafusion::runtime::runtime;
use percent_encoding::{percent_decode, percent_decode_str};
use pyo3::exceptions::{PyFileExistsError, PyFileNotFoundError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyList, PyMemoryView};

use crate::arrow_input::array_from_pyarrow;
use crate::blob::{is_serialized_descriptor, PyBlobInputStream};
use crate::blob_batch::PyBlobBatchReader;
use crate::catalog::execute;
use crate::context::complete_storage_options;
use crate::error::{to_catalog_py_err, to_py_err};
use crate::read::blob_descriptors::binary_values;
use crate::table::file_uri_path;

#[pyclass(name = "FileStatus", module = "pypaimon_rust", frozen)]
pub(crate) struct PyFileStatus(FileStatus);

#[pymethods]
impl PyFileStatus {
    #[getter]
    fn path(&self) -> &str {
        &self.0.path
    }

    #[getter]
    fn original_path(&self) -> &str {
        self.path()
    }

    #[getter]
    fn base_name(&self) -> &str {
        self.path()
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or_default()
    }

    #[getter]
    fn is_dir(&self) -> bool {
        self.0.is_dir
    }

    #[getter]
    fn r#type<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        py.import("pyarrow.fs")?
            .getattr("FileType")?
            .getattr(if self.is_dir() { "Directory" } else { "File" })
    }

    #[getter]
    fn size(&self) -> Option<u64> {
        (!self.is_dir()).then_some(self.0.size)
    }

    #[getter]
    fn mtime_ns(&self) -> Option<i64> {
        self.0
            .last_modified
            .and_then(|time| time.timestamp_nanos_opt())
    }

    #[getter]
    fn mtime(&self) -> Option<f64> {
        self.mtime_ns().map(|ns| ns as f64 / 1e9)
    }
}

// File ranges use a negative length for reads to EOF. Serialized BLOB
// descriptors keep their stricter -1 sentinel.
fn file_range(path: String, offset: i64, length: i64) -> BlobDescriptor {
    BlobDescriptor::new(path, offset, length.max(-1))
}

/// Extract physical ranges while keeping null rows in the original index space.
fn append_blob_locations(
    rows: &StructArray,
    descriptor: impl Fn(String, i64, i64) -> BlobDescriptor,
    ranges: &mut Vec<Option<BlobDescriptor>>,
) -> PyResult<()> {
    use arrow::datatypes::{Int32Type, Int64Type};
    let invalid =
        || pyo3::exceptions::PyTypeError::new_err("Expected BLOB locations (file, offset, length)");
    let column = |name| rows.column_by_name(name).ok_or_else(invalid);
    let files = column("file")?
        .as_dictionary_opt::<Int32Type>()
        .ok_or_else(invalid)?;
    let paths = files.values().as_string_opt::<i32>().ok_or_else(invalid)?;
    let offsets = column("offset")?
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(invalid)?;
    let lengths = column("length")?
        .as_primitive_opt::<Int64Type>()
        .ok_or_else(invalid)?;
    for i in 0..rows.len() {
        if rows.is_null(i) {
            ranges.push(None);
            continue;
        }
        let key = files.key(i).ok_or_else(invalid)?;
        if key >= paths.len() || paths.is_null(key) || offsets.is_null(i) || lengths.is_null(i) {
            return Err(invalid());
        }
        ranges.push(Some(descriptor(
            paths.value(key).to_owned(),
            offsets.value(i),
            lengths.value(i),
        )));
    }
    Ok(())
}

/// Keep inline values borrowed from Arrow until the final Python bytes conversion.
/// A single request across columns lets the reader coalesce ranges from the same file.
fn read_blob_arrays<'py>(
    py: Python<'py>,
    reader: paimon::table::BlobReader,
    arrays: &[ArrayRef],
    descriptor_columns: &[usize],
) -> PyResult<Bound<'py, PyList>> {
    if descriptor_columns.iter().any(|&i| i >= arrays.len()) {
        return Err(PyValueError::new_err("BLOB column index out of bounds"));
    }
    let columns = py.detach(|| {
        arrays
            .iter()
            .map(BlobColumn::new)
            .collect::<PyResult<Vec<_>>>()
    })?;
    let (bodies, inline) = py.detach(|| -> PyResult<_> {
        let count = columns.iter().map(|c| c.values.len()).sum();
        let mut ranges = Vec::with_capacity(count);
        let mut inline = vec![None; count];
        for (i, column) in columns.iter().enumerate() {
            let array = &column.values;
            let declared = descriptor_columns.contains(&i);
            if let Some(rows) = array.as_struct_opt() {
                append_blob_locations(rows, BlobDescriptor::new, &mut ranges)?;
                continue;
            }
            for value in binary_values(array)? {
                let range = match value {
                    Some(raw) if declared || is_serialized_descriptor(raw) => {
                        Some(BlobDescriptor::deserialize_payload(raw).map_err(to_py_err)?)
                    }
                    Some(raw) if BlobViewStruct::is_blob_view_struct(raw) => {
                        return Err(PyValueError::new_err(
                            "read_blobs does not support unresolved blob-view columns",
                        ));
                    }
                    other => {
                        inline[ranges.len()] = other;
                        None
                    }
                };
                ranges.push(range);
            }
        }
        if ranges.iter().all(Option::is_none) {
            return Ok((Vec::new(), inline));
        }
        let bodies = runtime()
            .block_on(paimon::table::internal::read_blob_descriptors(
                reader, ranges,
            ))
            .map_err(to_py_err)?;
        Ok((bodies, inline))
    })?;
    let mut values = inline.into_iter().enumerate().map(|(index, raw)| {
        raw.or_else(|| bodies.get(index)?.as_deref())
            .map(|bytes| PyBytes::new(py, bytes))
    });
    if columns.iter().all(BlobColumn::is_flat) {
        return PyList::new(py, values);
    }
    let out = PyList::empty(py);
    for column in &columns {
        column.append(&out, &mut values)?;
    }
    Ok(out)
}

// Strip only the local scheme and authority. Core paths already contain
// literal names, including percent signs, question marks and hashes.
pub(crate) fn local_path(path: &str) -> &str {
    let path = if let Some(rest) = path.strip_prefix("file://") {
        let (host, local) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        if !host.is_empty() && !host.eq_ignore_ascii_case("localhost") {
            return path;
        }
        if local.is_empty() {
            return "/";
        }
        local
    } else if let Some(local) = path.strip_prefix("file:") {
        local
    } else {
        return path;
    };
    // file:///C:/... has an extra slash before the Windows drive.
    #[cfg(windows)]
    if let Some(drive) = path
        .strip_prefix('/')
        .filter(|p| Path::new(p).is_absolute())
    {
        return drive;
    }
    path
}

// Skip redundant separators and "." only while matching a prefix. Path::iter
// would also trim the unconsumed suffix, including a file's trailing slash.
fn split_component(mut path: &str) -> (&str, &str) {
    while let Some((part, rest)) = path.split_once(std::path::is_separator) {
        if !matches!(part, "" | ".") {
            return (part, rest);
        }
        path = rest;
    }
    (path, "")
}

// Use the same URI decoding as catalog and table construction. Bare paths
// already name physical files, so percent escapes in them stay literal.
fn local_root(path: &str) -> Option<Cow<'_, str>> {
    if path.starts_with("file:") && path.contains('%') {
        return file_uri_path(path.to_owned()).ok().map(Cow::Owned);
    }
    Some(Cow::Borrowed(local_path(path)))
}

// Match FileSystemCatalog's lexical normalization before resolving against a
// working directory. Leading parents must not cancel each other.
fn root_path(path: &str) -> Cow<'_, Path> {
    let path = Path::new(path);
    let path = path.strip_prefix(".").unwrap_or(path);
    if path.is_absolute() || !path.components().any(|c| c == Component::ParentDir) {
        return Cow::Borrowed(path);
    }
    let mut root = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir if root.file_name().is_some() => {
                root.pop();
            }
            _ => root.push(part),
        }
    }
    Cow::Owned(root)
}

// After normpath removes the scheme, both spellings still contain URI escapes.
// Compare components separately so an escaped separator cannot create a new one.
fn matches_root(path: &str, root: &Path, escaped: bool) -> bool {
    let Some(local) = local_root(path) else {
        return false;
    };
    let local = root_path(&local);
    if escaped {
        fn component(part: &std::ffi::OsStr) -> Cow<'_, [u8]> {
            percent_decode(part.as_encoded_bytes()).into()
        }
        return local.iter().map(component).eq(root.iter().map(component));
    }
    local == root
}

// Decode only candidate prefixes. Once a root matches, partition and file
// names in the remaining path must keep their literal percent escapes.
fn root_suffixes<'a>(
    path: &'a str,
    root: &'a Path,
    escaped: bool,
) -> impl Iterator<Item = &'a str> {
    let mut suffix = local_path(path);
    suffix
        .split_inclusive(std::path::is_separator)
        .filter_map(move |part| {
            suffix = &suffix[part.len()..];
            let name = part.trim_end_matches(std::path::is_separator);
            if let Some(last) = root.file_name() {
                if !escaped && name != last && !name.contains('%') && name != ".." {
                    return None;
                }
            }
            let prefix = &path[..path.len() - suffix.len()];
            if !matches_root(prefix, root, escaped)
                || (!path.starts_with("file:/")
                    && Path::new(suffix)
                        .components()
                        .any(|c| c == Component::ParentDir))
            {
                return None;
            }
            Some(suffix)
        })
}

// A configured URI like wh/tmp/%2e%2e reaches wh before its spelling ends.
// Only consume those extra components when the bound warehouse declares them.
fn strip_warehouse_tail<'a>(mut suffix: &'a str, tail: &str) -> Option<&'a str> {
    for expected in tail
        .split(std::path::is_separator)
        .filter(|part| !matches!(*part, "" | "."))
    {
        let (part, rest) = split_component(suffix);
        if !percent_decode_str(part).eq(percent_decode_str(expected)) {
            return None;
        }
        suffix = rest;
    }
    Some(suffix)
}

fn relative_display<'a>(path: &str, display: &'a str) -> Option<(Cow<'a, str>, bool)> {
    // A URI scheme or authority must never be cancelled by a parent segment.
    let uri = path.starts_with("file:");
    if path.starts_with("file:/") || (!uri && url::Url::parse(path).is_ok()) {
        return None;
    }
    if uri == display.starts_with("file:") {
        return Some((local_root(display)?, false));
    }
    // normpath("file:stage/../wh") removes the entire first component.
    // In that case the remaining display path still contains URI escapes.
    if display.starts_with("file:") && !root_path(display).to_str()?.starts_with("file:") {
        return Some((Cow::Borrowed(display), true));
    }
    None
}

pub(crate) fn same_relative_path(path: &str, display: &str) -> bool {
    relative_display(path, display)
        .is_some_and(|(root, escaped)| matches_root(path, &root_path(&root), escaped))
}

/// A clone of the bound FileIO shares its operator, caches and REST provider.
#[pyclass(name = "FileIO", module = "pypaimon_rust", frozen)]
pub(crate) struct PyFileIO {
    io: FileIO,
    root: String,
    // Catalog paths use the configured spelling, which may differ from the physical root.
    warehouse: Option<String>,
}

impl PyFileIO {
    pub(crate) fn for_catalog(io: &FileIO, root: &str, warehouse: &str) -> Self {
        Self {
            io: io.clone(),
            root: local_path(root).to_owned(),
            warehouse: Some(warehouse.to_owned()),
        }
    }

    pub(crate) fn for_table(table: &paimon::table::Table) -> Self {
        Self {
            io: paimon::table::internal::data_file_io(table).clone(),
            root: local_path(table.location()).to_owned(),
            warehouse: None,
        }
    }

    fn resolve_path<'a>(&self, path: &'a str) -> PyResult<Cow<'a, str>> {
        if !Path::new(&self.root).is_absolute() || Path::new(path).is_absolute() {
            return Ok(Cow::Borrowed(path));
        }
        let warehouse = self.warehouse.as_deref();
        let absolute = path.starts_with("file:/");
        let (display, escaped) = if absolute {
            (Cow::Borrowed(self.root.as_str()), false)
        } else if let Some(display) = warehouse.and_then(|w| relative_display(path, w)) {
            display
        } else {
            return Ok(Cow::Borrowed(path));
        };

        let root = root_path(&display);
        let mut matches = root_suffixes(path, &root, escaped);
        let Some(first) = matches.next() else {
            return Ok(Cow::Borrowed(path));
        };
        let decode_names = warehouse.is_some_and(|w| absolute || w.starts_with("file:"));
        let configured = warehouse
            .filter(|w| w.starts_with("file:") && w.contains('%'))
            .and_then(|w| root_suffixes(w, &root, false).next())
            .filter(|tail| !tail.is_empty())
            .and_then(|tail| strip_warehouse_tail(first, tail));
        if let Some(suffix) = configured {
            return self.resolve_suffix(suffix, decode_names).map(Cow::Owned);
        }

        // The first valid interpretation wins. For example, tmp.db/%2e%2e
        // cannot name a table, so it can still be part of a warehouse alias.
        let mut resolved = self.resolve_suffix(first, decode_names);
        while resolved.is_err() {
            let Some(suffix) = matches.next() else { break };
            resolved = self.resolve_suffix(suffix, decode_names);
        }
        resolved.map(Cow::Owned)
    }

    fn resolve_suffix(&self, mut relative: &str, decode_names: bool) -> PyResult<String> {
        if relative.is_empty() {
            return Ok(self.root.clone());
        }
        let mut local = self.root.trim_end_matches('/').to_owned();
        let (database, rest) = split_component(relative);
        if decode_names && database.ends_with(paimon::catalog::DB_SUFFIX) {
            let (table, suffix) = split_component(rest);
            relative = suffix;
            for part in [database, table]
                .into_iter()
                .filter(|part| !part.is_empty())
            {
                let name = percent_decode_str(part)
                    .decode_utf8()
                    .map_err(|_| PyValueError::new_err("Invalid UTF-8 in catalog URI"))?;
                if matches!(name.as_ref(), "." | "..") || name.contains(['/', '\\']) {
                    return Err(PyValueError::new_err("Invalid catalog URI component"));
                }
                local.push('/');
                local.push_str(&name);
            }
        }
        // Partition values and file names are physical, even in a display URI.
        if !relative.is_empty() {
            local.push('/');
            local.push_str(relative);
        }
        Ok(local)
    }
}

pub(crate) fn path_file_io(
    location: &str,
    options: &std::collections::HashMap<String, String>,
) -> PyResult<FileIO> {
    FileIO::from_path(location)
        .and_then(|builder| {
            builder
                .with_props(complete_storage_options(options.clone()))
                .build()
        })
        .map_err(to_py_err)
}

#[pymethods]
impl PyFileIO {
    /// Open storage independently of a catalog or table, using only source options.
    #[staticmethod]
    #[pyo3(signature = (path, *, options=None))]
    fn from_path(
        path: &str,
        options: Option<std::collections::HashMap<String, String>>,
    ) -> PyResult<Self> {
        Ok(Self {
            io: path_file_io(path, &options.unwrap_or_default())?,
            root: String::new(),
            warehouse: None,
        })
    }

    /// Open a seekable stream over a serialized BLOB range using this FileIO.
    fn open_blob(&self, descriptor: &[u8]) -> PyResult<PyBlobInputStream> {
        PyBlobInputStream::new(
            self.io.clone(),
            BlobDescriptor::deserialize_payload(descriptor).map_err(to_py_err)?,
        )
    }

    /// Read serialized descriptors, mixed binary columns or decoded Arrow locations in input order.
    #[pyo3(signature = (descriptors, *, parallelism=None, descriptor_columns=None))]
    fn read_blobs<'py>(
        &self,
        py: Python<'py>,
        descriptors: &Bound<'py, PyAny>,
        parallelism: Option<usize>,
        descriptor_columns: Option<Vec<usize>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let descriptor_columns = descriptor_columns.unwrap_or_default();
        let mut reader = paimon::table::BlobReader::from_file_io(self.io.clone());
        if let Some(parallelism) = parallelism {
            reader = reader.with_parallelism(parallelism).map_err(to_py_err)?;
        }
        if descriptors.hasattr("__arrow_c_array__")? {
            return read_blob_arrays(
                py,
                reader,
                &[array_from_pyarrow(descriptors)?],
                &descriptor_columns,
            );
        }
        let items = descriptors.extract::<Vec<Bound<'_, PyAny>>>()?;
        if let Some(first) = items.first() {
            if first.hasattr("__arrow_c_array__")? {
                let arrays = items
                    .iter()
                    .map(array_from_pyarrow)
                    .collect::<PyResult<Vec<_>>>()?;
                return read_blob_arrays(py, reader, &arrays, &descriptor_columns);
            }
        }
        let inputs = items
            .iter()
            .map(|d| Ok(d.cast::<PyBytes>()?.as_bytes().to_vec()))
            .collect::<PyResult<Vec<_>>>()?;
        let bodies = py
            .detach(|| runtime().block_on(reader.read_blobs(&inputs)))
            .map_err(to_py_err)?;
        PyList::new(py, crate::blob_batch::into_bytes(py, bodies))
    }

    /// Yield (indices, payloads) as reads complete. Indices refer to the input descriptors.
    #[pyo3(signature = (descriptors, *, max_buffered_bytes=None, parallelism=None))]
    fn stream_blobs(
        &self,
        py: Python<'_>,
        descriptors: Vec<Bound<'_, pyo3::types::PyBytes>>,
        max_buffered_bytes: Option<u64>,
        parallelism: Option<usize>,
    ) -> PyResult<PyBlobBatchReader> {
        let inputs: Vec<_> = descriptors.iter().map(|d| d.as_bytes()).collect();
        let io = self.io.clone();
        py.detach(|| PyBlobBatchReader::new(io, inputs, max_buffered_bytes, parallelism))
    }

    /// Read physical paths verbatim, including percent escapes in BLOB descriptors.
    /// Arrow locations return a binary array and tuples return memoryviews.
    /// Only memoryviews can retain unselected bytes from a shared buffer.
    #[pyo3(signature = (ranges, *, parallelism=None, max_retained_amplification=None))]
    fn read_ranges<'py>(
        &self,
        py: Python<'py>,
        ranges: &Bound<'py, PyAny>,
        parallelism: Option<usize>,
        max_retained_amplification: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        use arrow::array::{Array, BinaryBuilder, UInt8Array};
        use arrow::pyarrow::ToPyArrow;
        use pyo3::types::PySlice;
        let mut reader = paimon::table::BlobReader::from_file_io(self.io.clone());
        if let Some(n) = parallelism {
            reader = reader.with_parallelism(n).map_err(to_py_err)?;
        }
        if ranges.hasattr("__arrow_c_array__")? {
            if max_retained_amplification.is_some() {
                return Err(pyo3::exceptions::PyTypeError::new_err(
                    "max_retained_amplification applies only to tuple ranges",
                ));
            }
            let array = array_from_pyarrow(ranges)?;
            let rows = array.as_struct_opt().ok_or_else(|| {
                pyo3::exceptions::PyTypeError::new_err("Expected a struct array of BLOB locations")
            })?;
            let output = py.detach(|| {
                let mut inputs = Vec::with_capacity(rows.len());
                append_blob_locations(rows, file_range, &mut inputs)?;
                let bodies = runtime()
                    .block_on(paimon::table::internal::read_blob_descriptors(
                        reader, inputs,
                    ))
                    .map_err(to_py_err)?;
                let mut size = 0usize;
                for body in bodies.iter().flatten() {
                    size = size.saturating_add(body.len());
                    if size > i32::MAX as usize {
                        return Err(PyValueError::new_err(
                            "Binary output exceeds 32-bit offsets",
                        ));
                    }
                }
                let mut output = BinaryBuilder::with_capacity(bodies.len(), size);
                for body in bodies {
                    output.append_option(body.as_deref());
                }
                Ok(output.finish())
            })?;
            return output.to_data().to_pyarrow(py);
        }
        let max_retained_amplification = max_retained_amplification.unwrap_or(2.0);
        let ranges = ranges.extract::<Vec<(String, i64, i64)>>()?;
        let count = ranges.len();
        let ranges = ranges
            .into_iter()
            .map(|(uri, offset, len)| file_range(uri, offset, len))
            .collect();
        let spans = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::read_range_views(reader, ranges))
            })
            .map_err(to_py_err)?;
        let empty = PyMemoryView::from(&PyBytes::new(py, &[]))?.into_any();
        let mut result = vec![empty; count];
        for span in spans {
            if max_retained_amplification > 0.0
                && span.data.len() as f64 > span.selected_bytes as f64 * max_retained_amplification
            {
                for (row, range) in span.slices {
                    result[row] =
                        PyMemoryView::from(&PyBytes::new(py, &span.data[range]))?.into_any();
                }
            } else {
                // Arrow's C data interface keeps the owner of this Bytes allocation alive.
                let array = UInt8Array::new(arrow::buffer::Buffer::from(span.data).into(), None);
                let buffer = array
                    .to_data()
                    .to_pyarrow(py)?
                    .call_method0("buffers")?
                    .get_item(1)?;
                let view = PyMemoryView::from(&buffer)?.call_method1("cast", ("B",))?;
                for (row, range) in span.slices {
                    result[row] = view.get_item(PySlice::new(
                        py,
                        range.start as isize,
                        range.end as isize,
                        1,
                    ))?;
                }
            }
        }
        Ok(PyList::new(py, result)?.into_any())
    }

    fn get_file_status(&self, py: Python<'_>, path: &str) -> PyResult<PyFileStatus> {
        let local = self.resolve_path(path)?;
        py.detach(|| runtime().block_on(self.io.get_file_or_dir_status(&local)))
            .map(PyFileStatus)
            .map_err(|e| {
                if e.is_file_not_found() {
                    PyFileNotFoundError::new_err(path.to_owned())
                } else {
                    to_py_err(e)
                }
            })
    }

    fn list_status(&self, py: Python<'_>, path: &str) -> PyResult<Vec<PyFileStatus>> {
        let local = self.resolve_path(path)?;
        let entries = py
            .detach(|| runtime().block_on(self.io.list_status_verbatim(&local)))
            .map_err(|e| {
                if e.is_file_not_found() {
                    PyFileNotFoundError::new_err(path.to_owned())
                } else {
                    to_catalog_py_err(e)
                }
            })?;
        Ok(entries.into_iter().map(PyFileStatus).collect())
    }

    fn exists(&self, py: Python<'_>, path: &str) -> PyResult<bool> {
        match self.get_file_status(py, path) {
            Ok(_) => Ok(true),
            Err(e) if e.is_instance_of::<PyFileNotFoundError>(py) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// A listed file's full size lets each cursor open without another metadata request.
    #[pyo3(signature = (path, *, file_size=None))]
    fn new_input_stream(
        &self,
        py: Python<'_>,
        path: &str,
        file_size: Option<u64>,
    ) -> PyResult<PyBlobInputStream> {
        if path.ends_with(char::is_whitespace) {
            return Err(PyValueError::new_err("File path ends with whitespace"));
        }
        let status = match file_size {
            Some(size) => FileStatus {
                size,
                path: self.resolve_path(path)?.into_owned(),
                is_dir: false,
                last_modified: None,
            },
            None => self.get_file_status(py, path)?.0,
        };
        if status.is_dir {
            return Err(pyo3::exceptions::PyIsADirectoryError::new_err(status.path));
        }
        Ok(PyBlobInputStream::from_stream(
            paimon::table::BlobStream::from_file(self.io.clone(), status),
        ))
    }

    fn new_output_stream(&self, py: Python<'_>, path: &str) -> PyResult<PyOutputStream> {
        let output = self
            .io
            .new_output(&self.resolve_path(path)?)
            .map_err(to_py_err)?;
        let writer = execute(py, output.flushable_writer())?;
        Ok(PyOutputStream {
            writer: Mutex::new(Some(writer)),
            position: 0,
        })
    }

    fn mkdirs(&self, py: Python<'_>, path: &str) -> PyResult<bool> {
        execute(py, self.io.mkdirs(&self.resolve_path(path)?))?;
        Ok(true)
    }

    #[pyo3(signature = (path, recursive=false))]
    fn delete(&self, py: Python<'_>, path: &str, recursive: bool) -> PyResult<bool> {
        execute(
            py,
            self.io
                .delete_if_exists(&self.resolve_path(path)?, recursive),
        )
    }

    fn try_to_write_atomic(&self, py: Python<'_>, path: &str, content: &str) -> PyResult<bool> {
        execute(
            py,
            self.io.try_to_write_atomic(
                &self.resolve_path(path)?,
                Bytes::copy_from_slice(content.as_bytes()),
            ),
        )
    }

    fn rename(&self, py: Python<'_>, src: &str, dst: &str) -> PyResult<bool> {
        execute(
            py,
            self.io
                .rename_if_not_exists(&self.resolve_path(src)?, &self.resolve_path(dst)?),
        )
    }

    #[pyo3(signature = (src, dst, overwrite=false))]
    /// Conditional OSS copies require a bucket that has never enabled versioning.
    fn copy_file(&self, py: Python<'_>, src: &str, dst: &str, overwrite: bool) -> PyResult<()> {
        let src = self.resolve_path(src)?;
        let dst = self.resolve_path(dst)?;
        if overwrite {
            return execute(py, self.io.copy_file(&src, &dst));
        }
        if !execute(py, self.io.copy_file_if_not_exists(&src, &dst))? {
            return Err(PyFileExistsError::new_err(dst.into_owned()));
        }
        Ok(())
    }

    #[pyo3(signature = (table_root, descriptor, validity, *, endpoint=None))]
    fn create_blob_presigned_url(
        &self,
        py: Python<'_>,
        table_root: &str,
        descriptor: &[u8],
        validity: Duration,
        endpoint: Option<&str>,
    ) -> PyResult<String> {
        let descriptor = BlobDescriptor::deserialize_payload(descriptor).map_err(to_py_err)?;
        execute(
            py,
            self.io
                .create_blob_presigned_url(table_root, &descriptor, validity, endpoint),
        )
    }

    /// Copy the descriptor range into a private object. Close the result to remove it.
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (table_root, descriptor, validity, *, header=b"".as_slice(), content_type="application/octet-stream", staging_prefix=None, endpoint=None))]
    fn create_temporary_presigned_blob(
        &self,
        py: Python<'_>,
        table_root: &str,
        descriptor: &[u8],
        validity: Duration,
        header: &[u8],
        content_type: &str,
        staging_prefix: Option<&str>,
        endpoint: Option<&str>,
    ) -> PyResult<PyPresignedBlob> {
        let descriptor = BlobDescriptor::deserialize_payload(descriptor).map_err(to_py_err)?;
        let blob = execute(
            py,
            self.io.create_temporary_presigned_blob(
                table_root,
                &descriptor,
                validity,
                header,
                content_type,
                staging_prefix,
                endpoint,
            ),
        )?;
        Ok(PyPresignedBlob {
            url: blob.url.clone(),
            blob: Some(blob),
        })
    }
}

#[pyclass(name = "PresignedBlob", module = "pypaimon_rust")]
pub(crate) struct PyPresignedBlob {
    #[pyo3(get)]
    url: String,
    blob: Option<PresignedBlob>,
}

#[pymethods]
impl PyPresignedBlob {
    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        if let Some(blob) = &self.blob {
            execute(py, blob.close())?;
            self.blob = None;
        }
        Ok(())
    }
}

#[pyclass(module = "pypaimon_rust", name = "OutputStream")]
struct PyOutputStream {
    writer: Mutex<Option<Box<dyn FileWrite>>>,
    position: u64,
}

impl PyOutputStream {
    fn writer(&mut self) -> PyResult<&mut Box<dyn FileWrite>> {
        self.writer
            .get_mut()
            .unwrap()
            .as_mut()
            .ok_or_else(|| PyValueError::new_err("I/O operation on closed file."))
    }
}

#[pymethods]
impl PyOutputStream {
    #[getter]
    fn closed(&mut self) -> bool {
        self.writer.get_mut().unwrap().is_none()
    }

    fn writable(&mut self) -> bool {
        !self.closed()
    }

    fn readable(&self) -> bool {
        false
    }

    fn seekable(&self) -> bool {
        false
    }

    fn tell(&mut self) -> PyResult<u64> {
        self.writer()?;
        Ok(self.position)
    }

    fn write(&mut self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<usize> {
        let writer = self.writer()?;
        // Snapshot mutable buffers before detaching. BufferedWriter also
        // supplies memoryviews, which PyO3's bytes extractor does not accept.
        let data = match data.extract::<PyBackedBytes>() {
            Ok(bytes) => bytes,
            Err(_) => PyMemoryView::from(data)?
                .call_method0("tobytes")?
                .extract()?,
        };
        let len = data.len();
        execute(py, writer.write(Bytes::from_owner(data)))?;
        self.position += len as u64;
        Ok(len)
    }

    fn flush(&mut self, py: Python<'_>) -> PyResult<()> {
        execute(py, self.writer()?.flush())
    }

    fn close(&mut self, py: Python<'_>) -> PyResult<()> {
        if let Some(mut writer) = self.writer.get_mut().unwrap().take() {
            execute(py, writer.close())?;
        }
        Ok(())
    }

    fn __enter__(mut slf: PyRefMut<'_, Self>) -> PyResult<PyRefMut<'_, Self>> {
        slf.writer()?;
        Ok(slf)
    }

    fn __exit__(
        &mut self,
        py: Python<'_>,
        _ty: &Bound<'_, PyAny>,
        _value: &Bound<'_, PyAny>,
        _tb: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.close(py)
    }
}
