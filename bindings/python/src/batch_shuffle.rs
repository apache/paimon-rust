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

use arrow::array::{ArrayData, RecordBatch, RecordBatchOptions};
use arrow::compute::{concat_batches, interleave_record_batch};
use arrow::datatypes::DataType;
use arrow::error::ArrowError;
use arrow::pyarrow::ToPyArrow;
use paimon::table::internal::PythonRandom;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyInt, PyIterator};

use crate::arrow_input::batch_from_pyarrow;
use crate::error::to_py_err;

/// Rebatch an ordered stream without reading beyond the next output batch.
/// The caller owns the source and may close it after early termination.
#[pyclass(module = "pypaimon_rust.data")]
pub(crate) struct OrderedBatches {
    source: Py<PyIterator>,
    size: usize,
    pending: Option<RecordBatch>,
}

#[pyfunction]
pub(crate) fn rebatch(batches: &Bound<'_, PyAny>, batch_size: usize) -> PyResult<OrderedBatches> {
    if batch_size == 0 {
        return Err(PyValueError::new_err("batch_size must be positive"));
    }
    Ok(OrderedBatches {
        source: batches.try_iter()?.unbind(),
        size: batch_size,
        pending: None,
    })
}

#[pymethods]
impl OrderedBatches {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let mut parts: Vec<RecordBatch> = Vec::new();
        let mut remaining = self.size;
        let mut offsets = 0;
        while remaining > 0 {
            let batch = if let Some(batch) = self.pending.take() {
                batch
            } else if let Some(item) = self.source.bind(py).clone().next() {
                batch_from_pyarrow(&item?)?
            } else {
                break;
            };
            if batch.num_rows() == 0 {
                continue;
            }
            if parts
                .first()
                .is_some_and(|first| first.schema_ref().fields() != batch.schema_ref().fields())
            {
                return Err(PyValueError::new_err("Input batch schemas differ"));
            }
            let take = remaining.min(batch.num_rows());
            let part = batch.slice(0, take);
            if !parts.is_empty() || take < remaining {
                offsets += part
                    .columns()
                    .iter()
                    .map(|c| offset_bound(&c.to_data()))
                    .max()
                    .unwrap_or(0);
                if offsets > i32::MAX as usize {
                    self.pending = Some(batch);
                    break;
                }
            }
            if take < batch.num_rows() {
                self.pending = Some(batch.slice(take, batch.num_rows() - take));
            }
            parts.push(part);
            remaining -= take;
        }
        let batch = match parts.len() {
            0 => return Ok(None),
            1 => parts.pop().unwrap(),
            _ => py
                .detach(|| concat_batches(parts[0].schema_ref(), &parts))
                .map_err(|e| PyValueError::new_err(e.to_string()))?,
        };
        Ok(Some(batch.to_pyarrow(py)?.unbind()))
    }
}

// Bound the growth of any 32-bit offset buffer before concatenating. Nested
// lists and maps can overflow even when their child values occupy no bytes.
fn offset_bound(data: &ArrayData) -> usize {
    if data.is_empty() {
        return 0;
    }
    let own = match data.data_type() {
        DataType::Utf8 | DataType::Binary | DataType::List(_) | DataType::Map(_, _) => {
            let offsets = data.buffer::<i32>(0);
            (offsets[data.len()] - offsets[0]) as usize
        }
        _ => 0,
    };
    data.child_data()
        .iter()
        .map(offset_bound)
        .fold(own, usize::max)
}

/// Both iterators share the scan RNG. The caller owns the input and closes it
/// when abandoning a read, including when conversion of an output row fails.
struct Input {
    source: Option<Py<PyIterator>>,
    size: usize,
    rng: PythonRandom,
}

impl Input {
    fn new(values: &Bound<'_, PyAny>, size: usize, seed: &Bound<'_, PyAny>) -> PyResult<Self> {
        if size == 0 {
            return Err(PyValueError::new_err("buffer_size must be positive"));
        }
        let rng = if let Ok(seed) = seed.extract::<String>() {
            PythonRandom::from_string_seed(&seed)
        } else {
            let seed = seed.cast::<PyInt>()?.str()?;
            PythonRandom::from_decimal_seed(seed.to_str()?).map_err(to_py_err)?
        };
        Ok(Self {
            source: Some(values.try_iter()?.unbind()),
            size,
            rng,
        })
    }

    fn next<'py>(&mut self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        let Some(source) = &self.source else {
            return Ok(None);
        };
        let item = source.bind(py).clone().next().transpose();
        if !matches!(item, Ok(Some(_))) {
            self.source = None;
        }
        item
    }
}

#[pyclass(module = "pypaimon_rust.data")]
pub(crate) struct ShuffledRows {
    input: Input,
    buffer: Vec<Py<PyAny>>,
}

#[pyfunction]
pub(crate) fn shuffle_rows(
    rows: &Bound<'_, PyAny>,
    buffer_size: usize,
    seed: &Bound<'_, PyAny>,
) -> PyResult<ShuffledRows> {
    Ok(ShuffledRows {
        input: Input::new(rows, buffer_size, seed)?,
        buffer: Vec::new(),
    })
}

#[pymethods]
impl ShuffledRows {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        if self.input.source.is_some() {
            while let Some(row) = self.input.next(py).inspect_err(|_| self.buffer.clear())? {
                let mut row = row.unbind();
                if self.buffer.len() == self.input.size {
                    self.input.rng.exchange(&mut self.buffer, &mut row);
                    return Ok(Some(row));
                }
                self.buffer.push(row);
            }
            self.input.rng.shuffle(&mut self.buffer);
            self.buffer.reverse();
        }
        Ok(self.buffer.pop())
    }
}

#[pyclass(module = "pypaimon_rust.data")]
pub(crate) struct ShuffledBatches {
    input: Input,
    batch_size: Option<usize>,
    pending: Option<RecordBatch>,
    buffer: Vec<RecordBatch>,
    output: VecDeque<RecordBatch>,
}

#[pyfunction]
#[pyo3(signature = (batches, buffer_size, seed, *, batch_size=None))]
pub(crate) fn shuffle_batches(
    batches: &Bound<'_, PyAny>,
    buffer_size: usize,
    seed: &Bound<'_, PyAny>,
    batch_size: Option<usize>,
) -> PyResult<ShuffledBatches> {
    if batch_size == Some(0) {
        return Err(PyValueError::new_err("batch_size must be positive"));
    }
    Ok(ShuffledBatches {
        input: Input::new(batches, buffer_size, seed)?,
        batch_size,
        pending: None,
        buffer: Vec::new(),
        output: VecDeque::new(),
    })
}

#[pymethods]
impl ShuffledBatches {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&mut self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        if self.output.is_empty() {
            // Exchange whole output batches in one pass. Read ahead by at most
            // one reservoir of rows, or one output batch when it is larger.
            let size = self.batch_size.unwrap_or(self.input.size);
            let incoming = (self.input.size / size).max(1) * size;
            let limit = self.input.size.saturating_add(incoming);
            let mut parts = std::mem::take(&mut self.buffer);
            let mut rows = parts.iter().map(RecordBatch::num_rows).sum::<usize>();
            while rows < limit {
                let batch = if let Some(batch) = self.pending.take() {
                    batch
                } else if let Some(value) = self.input.next(py)? {
                    batch_from_pyarrow(&value)?
                } else {
                    break;
                };
                if batch.num_rows() == 0 {
                    continue;
                }
                if parts
                    .first()
                    .is_some_and(|p| p.schema_ref().fields() != batch.schema_ref().fields())
                {
                    self.input.source = None;
                    return Err(PyValueError::new_err("Shuffle input schemas differ"));
                }
                let take = batch.num_rows().min(limit - rows);
                if take < batch.num_rows() {
                    self.pending = Some(batch.slice(take, batch.num_rows() - take));
                }
                parts.push(batch.slice(0, take));
                rows += take;
            }
            if rows == 0 {
                return Ok(None);
            }
            py.detach(|| self.mix(&parts))
                .map_err(|e| PyValueError::new_err(e.to_string()))?;
        }
        let Some(mut batch) = self.output.pop_front() else {
            return Ok(None);
        };
        if let Some(size) = self.batch_size.filter(|&n| n < batch.num_rows()) {
            self.output
                .push_front(batch.slice(size, batch.num_rows() - size));
            batch = batch.slice(0, size);
        }
        Ok(Some(batch.to_pyarrow(py)?.unbind()))
    }
}

impl ShuffledBatches {
    fn mix(&mut self, parts: &[RecordBatch]) -> Result<(), ArrowError> {
        let batches = parts.iter().collect::<Vec<_>>();
        let mut indices: Vec<_> = batches
            .iter()
            .enumerate()
            .flat_map(|(i, batch)| (0..batch.num_rows()).map(move |row| (i, row)))
            .collect();
        let retained = self.input.size.min(indices.len());
        let (buffer, outgoing) = indices.split_at_mut(retained);
        for row in outgoing.iter_mut() {
            self.input.rng.exchange(buffer, row);
        }
        if outgoing.is_empty() || (self.batch_size.is_some() && self.input.source.is_none()) {
            // The final partial exchange and the shuffled reservoir share a
            // batch boundary. Join their indices before gathering any values.
            self.input.rng.shuffle(buffer);
            indices.rotate_left(retained);
            return gather(&batches, &indices, &mut self.output, self.batch_size);
        }
        gather(&batches, buffer, &mut self.buffer, None)?;
        gather(&batches, outgoing, &mut self.output, self.batch_size)
    }
}

// Interleave directly from source buffers. A selected variable-width column
// can exceed Arrow's 32-bit offset limit even when each input fits separately.
pub(crate) fn gather(
    batches: &[&RecordBatch],
    indices: &[(usize, usize)],
    target: &mut impl Extend<RecordBatch>,
    batch_size: Option<usize>,
) -> Result<(), ArrowError> {
    let batch = if batches[0].num_columns() == 0 {
        let options = RecordBatchOptions::new().with_row_count(Some(indices.len()));
        RecordBatch::try_new_with_options(batches[0].schema(), vec![], &options)?
    } else {
        match interleave_record_batch(batches, indices) {
            Err(ArrowError::OffsetOverflowError(_)) if indices.len() > 1 => {
                // Preserve batch boundaries unless a single batch itself overflows.
                let half = indices.len() / 2;
                let cut = match batch_size {
                    Some(size) if size < indices.len() => (half / size).max(1) * size,
                    _ => half,
                };
                let (first, rest) = indices.split_at(cut);
                gather(batches, first, target, batch_size)?;
                return gather(batches, rest, target, batch_size);
            }
            result => result?,
        }
    };
    target.extend([batch]);
    Ok(())
}

type WindowSelection = (Vec<i64>, Vec<(Vec<Option<usize>>, Vec<bool>)>);

/// Stable unique IDs and inverse positions for (group start, group length, anchor)
/// windows. The row-ID buffer is borrowed, even for a small batch in a large dataset.
#[pyfunction]
pub(crate) fn window_indices(
    py: Python<'_>,
    row_ids: &Bound<'_, PyAny>,
    windows: Vec<(usize, usize, usize)>,
    offsets: Vec<i64>,
    constant_pad: bool,
) -> PyResult<WindowSelection> {
    use arrow::array::{Array, Int64Array};
    let ids = crate::arrow_input::array_from_pyarrow(row_ids)?;
    let ids = ids
        .as_any()
        .downcast_ref::<Int64Array>()
        .filter(|x| x.null_count() == 0)
        .ok_or_else(|| {
            pyo3::exceptions::PyValueError::new_err("Expected non-null int64 row IDs")
        })?;
    py.detach(|| {
        let mut ids_out = Vec::new();
        let mut positions = std::collections::HashMap::new();
        let mut plans = Vec::with_capacity(windows.len());
        for (start, len, anchor) in windows {
            if anchor >= len || start > ids.len() || len > ids.len() - start {
                return Err(pyo3::exceptions::PyIndexError::new_err(
                    "Invalid window anchor or group",
                ));
            }
            let mut indices = Vec::with_capacity(offsets.len());
            let mut padding = Vec::with_capacity(offsets.len());
            for &delta in &offsets {
                let pos = (anchor as i64).saturating_add(delta);
                let clipped = pos.clamp(0, len as i64 - 1);
                let padded = pos != clipped;
                padding.push(padded);
                indices.push(if padded && constant_pad {
                    None
                } else {
                    let id = ids.value(start + clipped as usize);
                    Some(*positions.entry(id).or_insert_with(|| {
                        ids_out.push(id);
                        ids_out.len() - 1
                    }))
                });
            }
            plans.push((indices, padding));
        }
        Ok((ids_out, plans))
    })
}
