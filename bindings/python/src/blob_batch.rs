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

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use paimon::io::FileIO;
use paimon::spec::BlobDescriptor;
use paimon::table::BlobReader;
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use tokio::sync::Notify;
use tokio::task::JoinSet;

use crate::error::to_py_err;

type Bodies = Vec<Vec<u8>>;
type PyBodies<'py> = Vec<Bound<'py, PyBytes>>;

pub(crate) fn into_bytes(py: Python<'_>, bodies: Bodies) -> PyBodies<'_> {
    bodies
        .into_iter()
        .map(|body| PyBytes::new(py, &body))
        .collect()
}

struct Batch {
    start: usize,
    charge: u64,
    inputs: Vec<Vec<u8>>,
}

struct State {
    io: FileIO,
    pending: VecDeque<Batch>,
    running: JoinSet<(usize, u64, paimon::Result<Bodies>)>,
    prefetch: usize,
    available: u64,
}

impl State {
    // A completed task stays charged until its output is handed to the caller.
    fn fill(&mut self) {
        while self.running.len() < self.prefetch {
            let Some(batch) = self.pending.front() else {
                break;
            };
            if batch.charge > self.available {
                break;
            }
            let batch = self.pending.pop_front().unwrap();
            self.available -= batch.charge;
            let reader = BlobReader::from_file_io(self.io.clone());
            self.running.spawn(async move {
                let bodies = reader.read_blobs(&batch.inputs).await;
                (batch.start, batch.charge, bodies)
            });
        }
    }

    async fn next(&mut self) -> PyResult<Option<(usize, Bodies)>> {
        self.fill();
        let Some(result) = self.running.join_next().await else {
            return Ok(None);
        };
        let (start, charge, bodies) =
            result.map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
        let bodies = bodies.map_err(to_py_err)?;
        self.available += charge;
        self.fill();
        Ok(Some((start, bodies)))
    }
}

/// A single-consumer, bounded stream of BLOB batches in completion order.
#[pyclass(name = "BlobBatchReader", module = "pypaimon_rust")]
pub(crate) struct PyBlobBatchReader {
    state: Mutex<Option<State>>,
    closed: AtomicBool,
    cancel: Notify,
}

impl PyBlobBatchReader {
    pub(crate) fn new(
        io: FileIO,
        descriptors: Vec<Bound<'_, PyBytes>>,
        batch_size: usize,
        prefetch: usize,
        max_buffered_bytes: u64,
    ) -> PyResult<Self> {
        if batch_size == 0 || !(1..=8).contains(&prefetch) || max_buffered_bytes == 0 {
            return Err(PyValueError::new_err(
                "batch_size and max_buffered_bytes must be positive and prefetch must be in 1..=8",
            ));
        }
        let mut pending = VecDeque::<Batch>::new();
        for (start, input) in descriptors.into_iter().enumerate() {
            let bytes = input.as_bytes();
            let desc = BlobDescriptor::deserialize(bytes).map_err(to_py_err)?;
            desc.validate().map_err(to_py_err)?;
            // Unknown and oversized values get the full budget and run alone.
            let charge = u64::try_from(desc.length())
                .unwrap_or(u64::MAX)
                .clamp(1, max_buffered_bytes);
            if let Some(batch) = pending.back_mut() {
                if batch.inputs.len() < batch_size && charge <= max_buffered_bytes - batch.charge {
                    batch.inputs.push(bytes.to_vec());
                    batch.charge += charge;
                    continue;
                }
            }
            pending.push_back(Batch {
                start,
                charge,
                inputs: vec![bytes.to_vec()],
            });
        }
        Ok(Self {
            state: Mutex::new(Some(State {
                io,
                pending,
                running: JoinSet::new(),
                prefetch,
                available: max_buffered_bytes,
            })),
            closed: AtomicBool::new(false),
            cancel: Notify::new(),
        })
    }

    fn next_batch(&self) -> PyResult<Option<(usize, Bodies)>> {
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
                batch = state.next() => batch,
            }
        });
        if self.closed.load(Ordering::Acquire) || !matches!(result, Ok(Some(_))) {
            // Dropping the JoinSet aborts outstanding requests, including on error.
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

    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Option<(usize, PyBodies<'py>)>> {
        let result = py.detach(|| self.next_batch())?;
        Ok(result.map(|(start, bodies)| (start, into_bytes(py, bodies))))
    }

    /// Cancel outstanding work and discard any queued batches.
    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.cancel.notify_one();
        if let Ok(mut state) = self.state.try_lock() {
            state.take();
        }
    }
}
