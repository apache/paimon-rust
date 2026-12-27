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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use futures::TryStreamExt;
use paimon::io::FileIO;
use paimon::spec::{BlobDescriptor, BlobViewStruct, VideoFrameDescriptor};
use paimon::table::internal::{stream_blobs, BlobBatchStream};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use tokio::sync::Notify;

use crate::error::to_py_err;

type Bodies = Vec<Vec<u8>>;
type Batch<T> = (Vec<usize>, T);
type PyBodies<'py> = Vec<Bound<'py, PyBytes>>;

pub(crate) fn into_bytes(py: Python<'_>, bodies: Bodies) -> PyBodies<'_> {
    bodies
        .into_iter()
        .map(|body| PyBytes::new(py, &body))
        .collect()
}

// Store the result slot only for external references. Inline values and NULLs
// are already in their final positions when the first I/O request is issued.
struct BlobSlot<'py> {
    output: Bound<'py, PyList>,
    index: usize,
    key: Option<Bound<'py, PyAny>>,
}

impl<'py> BlobSlot<'py> {
    fn set(&self, value: &Bound<'py, PyAny>) -> PyResult<()> {
        if let Some(key) = &self.key {
            self.output.set_item(self.index, (key, value))
        } else {
            self.output.set_item(self.index, value)
        }
    }
}

/// Resolve projected columns together, preserving ARRAY order and duplicate MAP keys.
pub(crate) fn read_blob_columns<'py>(
    py: Python<'py>,
    io: FileIO,
    columns: &Bound<'py, PyDict>,
    map_columns: &[String],
    parallelism: Option<usize>,
) -> PyResult<Bound<'py, PyDict>> {
    let result = PyDict::new(py);
    let mut descriptors = Vec::new();
    let mut slots = Vec::new();
    let mut append = |output: &Bound<'py, PyList>, key, value: Bound<'py, PyAny>| -> PyResult<()> {
        let slot = BlobSlot {
            output: output.clone(),
            index: output.len(),
            key,
        };
        output.append(py.None())?;
        if value.is_none() {
            return slot.set(&value);
        }
        let raw = if value.is_instance_of::<PyBytes>() {
            value
        } else {
            PyBytes::new(py, &value.extract::<Vec<u8>>()?).into_any()
        };
        let bytes = raw.cast::<PyBytes>()?.as_bytes();
        if BlobViewStruct::is_blob_view_struct(bytes) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "read_blobs does not support unresolved blob-view columns",
            ));
        }
        if BlobDescriptor::is_blob_descriptor(bytes)
            || VideoFrameDescriptor::is_video_frame_descriptor(bytes)
        {
            descriptors.push(bytes.to_vec());
            slots.push(slot);
            Ok(())
        } else {
            slot.set(&raw)
        }
    };
    for (name, column) in columns.iter() {
        let is_map = map_columns.contains(&name.extract::<String>()?);
        let values = PyList::empty(py);
        for cell in column.try_iter()? {
            let cell = cell?;
            if cell.is_none() {
                values.append(py.None())?;
            } else if is_map {
                let items = PyList::empty(py);
                if let Ok(dict) = cell.cast::<PyDict>() {
                    for (key, value) in dict.iter() {
                        append(&items, Some(key), value)?;
                    }
                } else {
                    for pair in cell.try_iter()? {
                        let pair = pair?;
                        append(&items, Some(pair.get_item(0)?), pair.get_item(1)?)?;
                    }
                }
                values.append(items)?;
            } else if cell.is_instance_of::<PyList>() || cell.is_instance_of::<PyTuple>() {
                let items = PyList::empty(py);
                for item in cell.try_iter()? {
                    append(&items, None, item?)?;
                }
                values.append(items)?;
            } else {
                append(&values, None, cell)?;
            }
        }
        result.set_item(name, values)?;
    }
    if !descriptors.is_empty() {
        let mut stream = py
            .detach(|| stream_blobs(io, descriptors, None, parallelism))
            .map_err(to_py_err)?;
        while let Some((indices, bodies)) = py
            .detach(|| runtime().block_on(stream.try_next()))
            .map_err(to_py_err)?
        {
            for (index, body) in indices.into_iter().zip(bodies) {
                slots[index].set(&PyBytes::new(py, &body))?;
            }
        }
    }
    Ok(result)
}

/// Single-consumer iterator over prefetched BLOB batches.
#[pyclass(name = "BlobBatchReader", module = "pypaimon_rust")]
pub(crate) struct PyBlobBatchReader {
    process_id: u32,
    state: Mutex<Option<BlobBatchStream>>,
    closed: AtomicBool,
    cancel: Notify,
}

impl PyBlobBatchReader {
    pub(crate) fn new(
        io: FileIO,
        descriptors: Vec<&[u8]>,
        max_buffered_bytes: Option<u64>,
        parallelism: Option<usize>,
    ) -> PyResult<Self> {
        let stream =
            stream_blobs(io, descriptors, max_buffered_bytes, parallelism).map_err(to_py_err)?;
        Ok(Self {
            process_id: std::process::id(),
            state: Mutex::new(Some(stream)),
            closed: AtomicBool::new(false),
            cancel: Notify::new(),
        })
    }

    fn ensure_process(&self) -> PyResult<()> {
        if self.process_id != std::process::id() {
            return Err(to_py_err(paimon::Error::ProcessForkUnsupported {
                message: "Create a new BLOB reader in the child process after fork".into(),
            }));
        }
        Ok(())
    }

    fn next_batch(&self) -> PyResult<Option<Batch<Bodies>>> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(None);
        }
        let mut guard = match self.state.try_lock() {
            Ok(guard) => guard,
            Err(_) if self.closed.load(Ordering::Acquire) => return Ok(None),
            Err(_) => return Err(PyRuntimeError::new_err("concurrent BLOB iteration")),
        };
        let Some(state) = guard.as_mut() else {
            return Ok(None);
        };
        let result = runtime().block_on(async {
            tokio::select! {
                biased;
                _ = self.cancel.notified() => Ok(None),
                batch = state.try_next() => batch.map_err(to_py_err),
            }
        });
        if self.closed.load(Ordering::Acquire) {
            return Ok(None);
        }
        if !matches!(result, Ok(Some(_))) {
            guard.take();
        }
        result
    }
}

impl Drop for PyBlobBatchReader {
    fn drop(&mut self) {
        if self.process_id != std::process::id() {
            // Never abort inherited tasks on the parent's runtime in a forked child.
            let stream = self.state.get_mut().unwrap_or_else(|e| e.into_inner());
            std::mem::forget(stream.take());
        }
    }
}

#[pymethods]
impl PyBlobBatchReader {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Batch<PyBodies<'py>>>> {
        self.ensure_process()?;
        let result = py.detach(|| self.next_batch())?;
        Ok(result.map(|(indices, bodies)| (indices, into_bytes(py, bodies))))
    }

    /// Cancel pending reads and discard queued batches.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.ensure_process()?;
        self.closed.store(true, Ordering::Release);
        self.cancel.notify_one();
        // Wait for an in-flight next() to release the stream, without holding the GIL.
        py.detach(|| {
            self.state.lock().unwrap_or_else(|e| e.into_inner()).take();
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_releases_stream_even_when_next_is_finishing() {
        let reader = PyBlobBatchReader {
            process_id: std::process::id(),
            state: Mutex::new(Some(Box::pin(futures::stream::pending()))),
            closed: AtomicBool::new(false),
            cancel: Notify::new(),
        };
        std::thread::scope(|scope| {
            // Simulate next() still holding the lock after selecting a ready batch.
            let guard = reader.state.lock().unwrap();
            scope.spawn(|| Python::attach(|py| reader.close(py).unwrap()));
            runtime().block_on(async {
                tokio::time::timeout(std::time::Duration::from_secs(10), reader.cancel.notified())
                    .await
                    .unwrap();
            });
            assert!(reader.next_batch().unwrap().is_none());
            drop(guard);
        });
        // No further next() or iterator drop should be needed.
        assert!(reader.state.lock().unwrap().is_none());
    }
}
