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

use std::future::Future;
use std::io::SeekFrom;

use paimon::io::FileIO;
use paimon::spec::BlobDescriptor;
use paimon::table::{BlobReader, BlobStream};
use paimon_datafusion::runtime::runtime;
use paimon_datafusion::BlobReaderRegistry;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::error::to_py_err;

fn block_on_runtime<F>(future: F, panic_error: &'static str) -> F::Output
where
    F: Future + Send,
    F::Output: Send,
{
    if tokio::runtime::Handle::try_current().is_ok() {
        let handle = runtime();
        std::thread::scope(|scope| {
            scope
                .spawn(move || handle.block_on(future))
                .join()
                .expect(panic_error)
        })
    } else {
        runtime().block_on(future)
    }
}

#[pyclass(name = "BlobReaderRegistry", skip_from_py_object)]
#[derive(Clone)]
pub(crate) struct PyBlobReaderRegistry {
    inner: BlobReaderRegistry,
}

impl PyBlobReaderRegistry {
    pub(crate) fn new(inner: BlobReaderRegistry) -> Self {
        Self { inner }
    }
}

/// Like Java BlobDescriptor.isSerializedDescriptor, this only checks the header.
/// In particular a headerless v1 value is only decoded in a known descriptor field.
pub(crate) fn is_serialized_descriptor(value: &[u8]) -> bool {
    BlobDescriptor::is_blob_descriptor(value)
        || paimon::spec::VideoFrameDescriptor::is_video_frame_descriptor(value)
}

#[pymethods]
impl PyBlobReaderRegistry {
    fn open_blob_descriptor_stream(&self, raw_value: &[u8]) -> PyResult<Option<PyBlobInputStream>> {
        if !is_serialized_descriptor(raw_value) {
            return Ok(None);
        }

        let descriptor = BlobDescriptor::deserialize_payload(raw_value).map_err(to_py_err)?;
        let Some(file_io) = self.inner.resolve(descriptor.uri()) else {
            return Ok(None);
        };

        Ok(Some(PyBlobInputStream::new(file_io, descriptor)?))
    }
}

#[pyclass(name = "BlobInputStream", dict)]
pub(crate) struct PyBlobInputStream {
    stream: Option<BlobStream>,
}

impl PyBlobInputStream {
    pub(crate) fn new(file_io: FileIO, descriptor: BlobDescriptor) -> PyResult<Self> {
        let stream = BlobReader::from_file_io(file_io)
            .open_descriptor(&descriptor)
            .map_err(to_py_err)?;
        Ok(Self::from_stream(stream))
    }

    pub(crate) fn from_stream(stream: BlobStream) -> Self {
        Self {
            stream: Some(stream),
        }
    }

    fn closed_error() -> PyErr {
        PyValueError::new_err("I/O operation on closed file.")
    }

    fn ensure_open(&self) -> PyResult<()> {
        self.stream
            .as_ref()
            .map(|_| ())
            .ok_or_else(Self::closed_error)
    }

    fn read_bytes(&mut self, py: Python<'_>, size: isize) -> PyResult<Vec<u8>> {
        let stream = self.stream.as_mut().ok_or_else(Self::closed_error)?;
        let size = usize::try_from(size).unwrap_or(usize::MAX);
        py.detach(|| block_on_runtime(stream.read(size), "paimon blob read thread panicked"))
            .map_err(to_py_err)
    }
}

#[pymethods]
impl PyBlobInputStream {
    fn readable(&self) -> bool {
        true
    }

    fn seekable(&self) -> bool {
        true
    }

    fn tell(&self) -> PyResult<u64> {
        self.stream
            .as_ref()
            .map(BlobStream::position)
            .ok_or_else(Self::closed_error)
    }

    #[getter]
    fn closed(&self) -> bool {
        self.stream.is_none()
    }

    fn __enter__(slf: PyRefMut<'_, Self>) -> PyResult<PyRefMut<'_, Self>> {
        slf.ensure_open()?;
        Ok(slf)
    }

    fn __exit__(
        &mut self,
        _exc_type: &Bound<'_, PyAny>,
        _exc: &Bound<'_, PyAny>,
        _traceback: &Bound<'_, PyAny>,
    ) -> bool {
        self.close();
        false
    }

    fn writable(&self) -> bool {
        false
    }

    fn flush(&self) -> PyResult<()> {
        self.ensure_open()
    }

    #[pyo3(signature = (size = None))]
    fn read<'py>(&mut self, py: Python<'py>, size: Option<isize>) -> PyResult<Bound<'py, PyBytes>> {
        let bytes = self.read_bytes(py, size.unwrap_or(-1))?;
        Ok(PyBytes::new(py, &bytes))
    }

    fn readinto(&mut self, py: Python<'_>, buffer: &Bound<'_, PyAny>) -> PyResult<usize> {
        use pyo3::types::{PyMemoryView, PySlice};

        self.ensure_open()?;
        // Cast before reading so a bad destination never advances the cursor.
        let view = PyMemoryView::from(buffer)?.call_method1("cast", ("B",))?;
        if view.getattr("readonly")?.is_truthy()? {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "readinto requires a writable buffer",
            ));
        }
        let data = self.read_bytes(py, view.len()? as isize)?;
        view.set_item(
            PySlice::new(py, 0, data.len() as isize, 1),
            PyBytes::new(py, &data),
        )?;
        Ok(data.len())
    }

    #[pyo3(signature = (size = None))]
    fn readline<'py>(
        &mut self,
        py: Python<'py>,
        size: Option<isize>,
    ) -> PyResult<Bound<'py, PyBytes>> {
        self.ensure_open()?;
        let limit = size
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(usize::MAX);
        let mut line = Vec::new();
        while line.len() < limit {
            let chunk = self.read_bytes(py, (limit - line.len()).min(8192) as isize)?;
            if chunk.is_empty() {
                break;
            }
            if let Some(index) = chunk.iter().position(|&b| b == b'\n') {
                line.extend_from_slice(&chunk[..=index]);
                self.seek(py, (index + 1) as i64 - chunk.len() as i64, 1)?;
                break;
            }
            line.extend_from_slice(&chunk);
        }
        Ok(PyBytes::new(py, &line))
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyBytes>>> {
        let line = self.readline(py, None)?;
        Ok((!line.as_bytes().is_empty()).then_some(line))
    }

    #[pyo3(signature = (pos, whence = 0))]
    fn seek(&mut self, py: Python<'_>, pos: i64, whence: i32) -> PyResult<u64> {
        let stream = self.stream.as_mut().ok_or_else(Self::closed_error)?;
        let from = match whence {
            0 => SeekFrom::Start(
                u64::try_from(pos)
                    .map_err(|_| PyValueError::new_err(format!("Negative seek position: {pos}")))?,
            ),
            1 => SeekFrom::Current(pos),
            2 => SeekFrom::End(pos),
            other => return Err(PyValueError::new_err(format!("Invalid whence: {other}"))),
        };
        py.detach(|| block_on_runtime(stream.seek(from), "paimon blob seek thread panicked"))
            .map_err(to_py_err)
    }

    fn close(&mut self) {
        self.stream = None;
    }
}
