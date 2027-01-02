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

//! Arrow transport for pure Core input routing and bucket planning.

use crate::arrow_input::array_from_pyarrow;
use crate::error::{to_catalog_py_err, to_py_err};
use crate::schema::{PyTableSchema, SchemaSource};
use crate::table::PyTable;
use crate::write::routing_batches;
use arrow::array::{Array, Int32Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use arrow::record_batch::RecordBatch;
use paimon::spec::TableSchema;
use paimon::table::{
    BucketRouter, DynamicBucketAssigner, DynamicBucketAssignerRouter, PostponeBucketPlan,
    PostponeBucketPlanner,
};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use std::sync::Arc;

// Routing outputs are non-null Int32 columns. Keep the single-batch path
// zero-copy and concatenate only the small result columns for chunked input.
fn join_ids(mut parts: Vec<Int32Array>) -> Int32Array {
    if parts.len() == 1 {
        return parts.remove(0);
    }
    let mut ids = Vec::with_capacity(parts.iter().map(Array::len).sum());
    for part in parts {
        ids.extend_from_slice(part.values());
    }
    Int32Array::from(ids)
}

#[pyclass(name = "BucketRouter", module = "pypaimon_rust")]
pub struct PyBucketRouter {
    schema: SchemaSource,
    inner: BucketRouter,
    plan: Option<PostponeBucketPlan>,
}

#[pymethods]
impl PyBucketRouter {
    #[new]
    fn new(schema: &PyTableSchema) -> PyResult<Self> {
        let inner = BucketRouter::new(&schema.inner).map_err(to_py_err)?;
        Ok(Self {
            schema: schema.inner.clone(),
            inner,
            plan: None,
        })
    }

    fn __getnewargs__(&self) -> (PyTableSchema,) {
        (PyTableSchema::new(TableSchema::clone(&self.schema)),)
    }

    fn __getstate__(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.plan
            .as_ref()
            .map(|plan| {
                plan.to_arrow(&self.schema)
                    .map_err(to_py_err)?
                    .to_pyarrow(py)
                    .map(Bound::unbind)
            })
            .transpose()
    }

    fn __setstate__(slf: PyRefMut<'_, Self>, plan: &Bound<'_, PyAny>) -> PyResult<()> {
        Self::with_bucket_plan(slf, plan).map(drop)
    }

    fn with_bucket_plan<'py>(
        mut slf: PyRefMut<'py, Self>,
        plan: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let batch = RecordBatch::from_pyarrow_bound(plan)?;
        let plan = PostponeBucketPlan::from_arrow(&slf.schema, &batch).map_err(to_py_err)?;
        slf.inner = slf
            .inner
            .clone()
            .with_bucket_plan(plan.clone())
            .map_err(to_py_err)?;
        slf.plan = Some(plan);
        Ok(slf)
    }

    fn route(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let batches = routing_batches(batch)?;
        let buckets = py
            .detach(|| {
                batches
                    .iter()
                    .map(|batch| self.inner.route(batch))
                    .collect::<paimon::Result<Vec<_>>>()
                    .map(join_ids)
            })
            .map_err(to_py_err)?;
        buckets.to_data().to_pyarrow(py).map(Bound::unbind)
    }
}

#[pyclass(name = "DynamicBucketAssignerRouter", module = "pypaimon_rust")]
pub struct PyDynamicBucketAssignerRouter {
    schema: Py<PyTableSchema>,
    num_channels: i32,
    num_assigners: i32,
    inner: DynamicBucketAssignerRouter,
}

#[pymethods]
impl PyDynamicBucketAssignerRouter {
    #[new]
    fn new(
        schema: &Bound<'_, PyTableSchema>,
        num_channels: i32,
        num_assigners: i32,
    ) -> PyResult<Self> {
        Ok(Self {
            schema: schema.clone().unbind(),
            num_channels,
            num_assigners,
            inner: DynamicBucketAssignerRouter::new(
                &schema.borrow().inner,
                num_channels,
                num_assigners,
            )
            .map_err(to_py_err)?,
        })
    }

    fn __getnewargs__(&self, py: Python<'_>) -> (Py<PyTableSchema>, i32, i32) {
        (
            self.schema.clone_ref(py),
            self.num_channels,
            self.num_assigners,
        )
    }

    fn route(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let batches = routing_batches(batch)?;
        let (assigners, hashes) = py
            .detach(|| {
                let mut assigners = Vec::with_capacity(batches.len());
                let mut hashes = Vec::with_capacity(batches.len());
                for batch in &batches {
                    let routing = self.inner.route(batch)?;
                    assigners.push(routing.assigners);
                    hashes.push(routing.key_hashes);
                }
                paimon::Result::Ok((join_ids(assigners), join_ids(hashes)))
            })
            .map_err(to_py_err)?;
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("assigner", DataType::Int32, false),
                Field::new("key_hash", DataType::Int32, false),
            ])),
            vec![Arc::new(assigners), Arc::new(hashes)],
        )
        .map_err(|error| PyTypeError::new_err(error.to_string()))?
        .to_pyarrow(py)
        .map(Bound::unbind)
    }
}

#[pyclass(name = "DynamicBucketAssigner", module = "pypaimon_rust")]
pub struct PyDynamicBucketAssigner {
    inner: DynamicBucketAssigner,
}

#[pymethods]
impl PyDynamicBucketAssigner {
    #[new]
    #[pyo3(signature = (table, num_channels, num_assigners, assign_id, *, restore_snapshot_id=None, overwrite=false))]
    fn new(
        py: Python<'_>,
        table: &PyTable,
        num_channels: i32,
        num_assigners: i32,
        assign_id: i32,
        restore_snapshot_id: Option<i64>,
        overwrite: bool,
    ) -> PyResult<Self> {
        let builder = DynamicBucketAssigner::builder(
            table.write_table(py)?,
            num_channels,
            num_assigners,
            assign_id,
        );
        let builder = match restore_snapshot_id {
            Some(id) => builder
                .with_restore_snapshot(id)
                .map_err(to_catalog_py_err)?,
            None => builder,
        };
        let builder = if overwrite {
            builder.with_overwrite()
        } else {
            builder
        };
        let inner = py
            .detach(|| runtime().block_on(builder.build()))
            .map_err(to_catalog_py_err)?;
        Ok(Self { inner })
    }

    #[getter]
    fn restore_snapshot_id(&self) -> i64 {
        self.inner.restore_snapshot_id()
    }

    #[pyo3(signature = (batch, key_hashes=None))]
    fn assign(
        &mut self,
        py: Python<'_>,
        batch: &Bound<'_, PyAny>,
        key_hashes: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let batches = routing_batches(batch)?;
        let hashes = key_hashes
            .map(|value| {
                if value.hasattr("combine_chunks")? {
                    array_from_pyarrow(&value.call_method0("combine_chunks")?)
                } else {
                    array_from_pyarrow(value)
                }
            })
            .transpose()?;
        let hashes = hashes
            .as_ref()
            .map(|hashes| {
                hashes
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .ok_or_else(|| PyTypeError::new_err("key_hashes must be an Int32Array"))
            })
            .transpose()?;
        // Reject a bad hash in any chunk before assigning the first key.
        if let Some(hashes) = hashes {
            if hashes.len() != batches.iter().map(RecordBatch::num_rows).sum::<usize>()
                || hashes.null_count() != 0
            {
                return Err(PyValueError::new_err(
                    "Dynamic key hashes must be non-null and match the input row count",
                ));
            }
        }
        let buckets = py
            .detach(|| {
                runtime().block_on(async {
                    let mut offset = 0;
                    let mut buckets = Vec::with_capacity(batches.len());
                    for batch in &batches {
                        let slice = hashes.map(|hashes| hashes.slice(offset, batch.num_rows()));
                        buckets.push(self.inner.assign(batch, slice.as_ref()).await?);
                        offset += batch.num_rows();
                    }
                    paimon::Result::Ok(join_ids(buckets))
                })
            })
            .map_err(to_catalog_py_err)?;
        buckets.to_data().to_pyarrow(py).map(Bound::unbind)
    }
}

#[pyclass(name = "PostponeBucketPlanner", module = "pypaimon_rust")]
pub struct PyPostponeBucketPlanner {
    schema: TableSchema,
    inner: PostponeBucketPlanner,
}

impl PyPostponeBucketPlanner {
    pub(crate) fn from_plan(schema: &TableSchema, known: PostponeBucketPlan) -> PyResult<Self> {
        let inner = PostponeBucketPlanner::new(schema, known).map_err(to_py_err)?;
        Ok(Self {
            schema: schema.clone(),
            inner,
        })
    }
}

#[pymethods]
impl PyPostponeBucketPlanner {
    #[new]
    #[pyo3(signature = (schema, known_plan=None))]
    fn new(schema: &PyTableSchema, known_plan: Option<&Bound<'_, PyAny>>) -> PyResult<Self> {
        let known = match known_plan {
            Some(plan) => {
                let batch = RecordBatch::from_pyarrow_bound(plan)?;
                PostponeBucketPlan::from_arrow(&schema.inner, &batch).map_err(to_py_err)?
            }
            None => PostponeBucketPlan::default(),
        };
        Self::from_plan(&schema.inner, known)
    }

    fn __getnewargs__(&self, py: Python<'_>) -> PyResult<(PyTableSchema, Py<PyAny>)> {
        Ok((
            PyTableSchema::new(self.schema.clone()),
            self.current_plan(py)?,
        ))
    }

    fn current_plan(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.inner
            .current_plan()
            .to_arrow(&self.schema)
            .map_err(to_py_err)?
            .to_pyarrow(py)
            .map(Bound::unbind)
    }

    /// Canonical positional schema for a stream of worker statistics.
    fn statistics_schema(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.inner
            .statistics_schema()
            .map_err(to_py_err)?
            .as_ref()
            .to_pyarrow(py)
            .map(Bound::unbind)
    }

    fn input_statistics(&self, py: Python<'_>, batch: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let batches = routing_batches(batch)?;
        py.detach(|| paimon::table::internal::postpone_input_statistics(&self.inner, &batches))
            .map_err(to_py_err)?
            .to_pyarrow(py)
            .map(Bound::unbind)
    }

    fn plan(slf: &Bound<'_, Self>, statistics: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        let plan = if statistics.hasattr("__arrow_c_stream__")?
            && !statistics.hasattr("__arrow_c_array__")?
        {
            let batches =
                arrow::ffi_stream::ArrowArrayStreamReader::from_pyarrow_bound(statistics)?;
            // A lazy Ray stream pickles its worker planner on the first poll.
            // Keep the original readable until the complete stream succeeds.
            let current = slf.try_borrow()?;
            let mut staged = current.inner.clone();
            let plan = py
                .detach(|| staged.plan_batches(batches))
                .map_err(to_py_err)?;
            drop(current);
            slf.try_borrow_mut()?.inner = staged;
            plan
        } else {
            let statistics = RecordBatch::from_pyarrow_bound(statistics)?;
            let mut current = slf.try_borrow_mut()?;
            let planner = &mut current.inner;
            py.detach(|| planner.plan(&statistics)).map_err(to_py_err)?
        };
        plan.to_arrow(&slf.try_borrow()?.schema)
            .map_err(to_py_err)?
            .to_pyarrow(py)
            .map(Bound::unbind)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use paimon::spec::{DataType, IntType, Schema, VarCharType};
    use pyo3::ffi::c_str;
    use pyo3::types::{PyDict, PyModule};

    #[test]
    fn dynamic_routing_and_assignment_preserve_arrow_rows_and_write_baseline() {
        use paimon::catalog::Identifier;
        use paimon::io::FileIOBuilder;
        use paimon::table::Table;

        Python::attach(|py| {
            let schema = Schema::builder()
                .column("pt", DataType::VarChar(VarCharType::string_type()))
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::VarChar(VarCharType::string_type()))
                .partition_keys(["pt"])
                .primary_key(["pt", "id"])
                .option("bucket", "-1")
                .option("dynamic-bucket.target-row-num", "1")
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "dynamic_arrow_binding"),
                "memory:/dynamic_arrow_binding".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let locals = PyDict::new(py);
            locals
                .set_item(
                    "table",
                    Py::new(py, crate::table::PyTable::new(table)).unwrap(),
                )
                .unwrap();
            locals
                .set_item(
                    "DynamicBucketAssignerRouter",
                    py.get_type::<PyDynamicBucketAssignerRouter>(),
                )
                .unwrap();
            locals
                .set_item(
                    "DynamicBucketAssigner",
                    py.get_type::<PyDynamicBucketAssigner>(),
                )
                .unwrap();
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
router = DynamicBucketAssignerRouter(table.schema(), 1, 1)
batch = pa.record_batch([
    pa.array(['unused', 'a', 'a', 'a', 'unused']),
    pa.array([0, 10, 20, 10, 0], type=pa.int32()),
    pa.array(['x', 'v1', 'v2', 'v3', 'x']),
], names=['pt', 'id', 'payload']).slice(1, 3)
routing = router.route(batch)
assert routing.schema.names == ['assigner', 'key_hash']
assert routing.column(0).to_pylist() == [0, 0, 0]
hashes = routing.column(1)
assert hashes.type == pa.int32() and hashes.null_count == 0
assert hashes[0] == hashes[2] and hashes[0] != hashes[1]

builder = table.new_batch_write_builder().with_restore_snapshot(0)
assert not hasattr(builder, 'new_dynamic_bucket_assigner')
assigner = DynamicBucketAssigner(table, 1, 1, 0, restore_snapshot_id=0)
assert assigner.restore_snapshot_id == 0
try:
    DynamicBucketAssigner(table, 1, 1, 0, restore_snapshot_id=-1)
except ValueError:
    pass
else:
    raise AssertionError('negative restore snapshots must be rejected')
for invalid in [pa.array([None, 1, 2], type=pa.int32()), hashes.slice(0, 2),
                pa.array([1, 2, 3], type=pa.int64())]:
    try:
        assigner.assign(batch, invalid)
    except (ValueError, TypeError):
        pass
    else:
        raise AssertionError('invalid hash transport must fail before assignment')
buckets = assigner.assign(batch, hashes)
assert buckets.to_pylist() == [0, 1, 0]
assert assigner.assign(batch.slice(1), hashes.slice(1)).to_pylist() == [1, 0]
assert DynamicBucketAssigner(table, 1, 1, 0, restore_snapshot_id=0).assign(batch).equals(buckets)

writer = builder.new_write()
writer.write_arrow(batch.take(pa.array([0, 2])), bucket=0)
writer.write_arrow(batch.slice(1, 1), bucket=1)
messages = writer.prepare_commit()
builder.new_commit().commit(messages)

restored = DynamicBucketAssigner(table, 1, 1, 0)
assert restored.restore_snapshot_id == 1
assert restored.assign(batch, hashes).equals(buckets)
# A captured empty base stays empty after publication of a newer snapshot.
assert assigner.restore_snapshot_id == 0
empty = DynamicBucketAssigner(table, 1, 1, 0, restore_snapshot_id=0)
assert empty.restore_snapshot_id == 0
assert empty.assign(batch.slice(1, 1)).to_pylist() == [0]
overwritten = DynamicBucketAssigner(table, 1, 1, 0, overwrite=True)
assert overwritten.restore_snapshot_id == 0
assert overwritten.assign(batch.slice(1, 1)).to_pylist() == [0]
"#
                ),
                Some(&locals),
                Some(&locals),
            )
            .unwrap();
        });
    }

    #[test]
    fn routing_and_planning_use_typed_arrow_inputs_without_table_access() {
        Python::attach(|py| {
            let package = PyModule::new(py, "pypaimon_rust").unwrap();
            crate::pypaimon_rust(py, &package).unwrap();
            py.import("sys")
                .unwrap()
                .getattr("modules")
                .unwrap()
                .set_item("pypaimon_rust", &package)
                .unwrap();
            let locals = PyDict::new(py);
            locals.set_item("sdk", package).unwrap();
            for (name, bucket, function) in [("fixed", "5", "mod"), ("postpone", "-2", "default")] {
                let schema = Schema::builder()
                    .column("pt", DataType::VarChar(VarCharType::string_type()))
                    .column("id", DataType::Int(IntType::new()))
                    .column("payload", DataType::VarChar(VarCharType::string_type()))
                    .partition_keys(["pt"])
                    .primary_key(["pt", "id"])
                    .option("bucket", bucket)
                    .option("bucket-key", "id")
                    .option("bucket-function.type", function)
                    .option("postpone.target-row-num-per-bucket", "2")
                    .option("postpone.batch-write-fixed-bucket.max-parallelism", "8")
                    .build()
                    .unwrap();
                locals
                    .set_item(
                        name,
                        Py::new(py, PyTableSchema::new(TableSchema::new(0, &schema))).unwrap(),
                    )
                    .unwrap();
            }
            py.run(
                c_str!(r#"
import pyarrow as pa
batch = pa.RecordBatch.from_arrays([
    pa.array([-17, -1, 0, 17], type=pa.int32()),
    pa.array(['a', 'a', 'a', 'b']),
], names=['id', 'pt'])
router = sdk.BucketRouter(fixed)
buckets = router.route(batch)
assert isinstance(buckets, pa.Int32Array)
assert buckets.to_pylist() == [3, 4, 0, 2]
assert buckets.null_count == 0

planner = sdk.PostponeBucketPlanner(postpone)
assert planner.current_plan().schema.names == ['pt', 'total_buckets']
assert planner.current_plan().num_rows == 0
statistics = planner.input_statistics(batch)
assert statistics.schema == planner.statistics_schema()
assert statistics.schema.names == ['pt', 'row_count', 'data_size']
rows = dict(zip(statistics.column(0).to_pylist(), statistics.column(1).to_pylist()))
assert rows == {'a': 3, 'b': 1}
assert statistics.column(2).to_pylist() == [0] * statistics.num_rows
plan = planner.plan(statistics)
assert dict(zip(plan.column(0).to_pylist(), plan.column(1).to_pylist())) == {'a': 2, 'b': 1}
postpone_router = sdk.BucketRouter(postpone)
assert postpone_router.with_bucket_plan(plan) is postpone_router
assert all(0 <= bucket < (2 if partition == 'a' else 1)
           for partition, bucket in zip(batch.column(1).to_pylist(), postpone_router.route(batch).to_pylist()))
known = sdk.PostponeBucketPlanner(postpone, plan)
assert known.input_statistics(batch).num_rows == 0
bad = pa.RecordBatch.from_arrays([pa.array(['c']), pa.array([-1], type=pa.int64()),
                                  pa.array([0], type=pa.int64())], names=['pt', 'row_count', 'data_size'])
try:
    planner.plan(bad)
except ValueError:
    pass
else:
    raise AssertionError('negative statistics must be rejected')
assert planner.current_plan().equals(plan)
"#),
                Some(&locals),
                Some(&locals),
            ).unwrap();
        });
    }
}
