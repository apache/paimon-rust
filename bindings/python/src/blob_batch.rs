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

use std::sync::Mutex;

use futures::TryStreamExt;
use paimon::io::FileIO;
use paimon::table::internal::{stream_blobs, BlobBatchStream};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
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

/// Single-consumer iterator over prefetched BLOB batches.
#[pyclass(name = "_BlobBatchReader", module = "pypaimon_rust")]
pub(crate) struct PyBlobBatchReader {
    state: Mutex<Option<BlobBatchStream>>,
    cancel: Notify,
}

impl PyBlobBatchReader {
    pub(crate) fn new(
        io: FileIO,
        descriptors: Vec<&[u8]>,
        max_buffered_bytes: Option<u64>,
    ) -> PyResult<Self> {
        let stream = stream_blobs(io, descriptors, max_buffered_bytes).map_err(to_py_err)?;
        Ok(Self {
            state: Mutex::new(Some(stream)),
            cancel: Notify::new(),
        })
    }

    fn next_batch(&self) -> PyResult<Option<Batch<Bodies>>> {
        let mut guard = self
            .state
            .try_lock()
            .map_err(|_| PyRuntimeError::new_err("concurrent BLOB iteration"))?;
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
        if !matches!(result, Ok(Some(_))) {
            guard.take();
        }
        result
    }
}

#[pymethods]
impl PyBlobBatchReader {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<Batch<PyBodies<'py>>>> {
        let result = py.detach(|| self.next_batch())?;
        Ok(result.map(|(indices, bodies)| (indices, into_bytes(py, bodies))))
    }

    /// Cancel pending reads and discard queued batches.
    fn close(&self, py: Python<'_>) {
        self.cancel.notify_one();
        // Wait for an in-flight next() to release the stream, without holding the GIL.
        py.detach(|| {
            self.state.lock().unwrap_or_else(|e| e.into_inner()).take();
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_releases_stream_even_when_next_is_finishing() {
        let reader = PyBlobBatchReader {
            state: Mutex::new(Some(Box::pin(futures::stream::pending()))),
            cancel: Notify::new(),
        };
        std::thread::scope(|scope| {
            // Simulate next() still holding the lock after selecting a ready batch.
            let guard = reader.state.lock().unwrap();
            scope.spawn(|| Python::attach(|py| reader.close(py)));
            runtime().block_on(async {
                tokio::time::timeout(std::time::Duration::from_secs(10), reader.cancel.notified())
                    .await
                    .unwrap();
            });
            drop(guard);
        });
        // No further next() or iterator drop should be needed.
        assert!(reader.state.lock().unwrap().is_none());
    }
}
