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

use crate::error::to_py_err;
use crate::table::PyTable;
use paimon::table::internal::{SearchTask, SearchTaskExecutor, SearchTaskResult};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use std::sync::{Arc, OnceLock};

/// A local scheduler runs the original tasks. Only serialization needs the
/// shared wire context and individual frames, built once for the entire map.
struct TaskBatch {
    table: Py<PyTable>,
    tasks: Vec<SearchTask>,
    encoded: PyOnceLock<(Py<PyTuple>, Vec<Vec<u8>>)>,
}

#[pyclass(name = "SearchTask", module = "pypaimon_rust", frozen)]
pub(crate) struct PySearchTask {
    batch: Arc<TaskBatch>,
    index: usize,
}

#[pymethods]
impl PySearchTask {
    #[getter]
    fn dependencies<'py>(&self, py: Python<'py>) -> Bound<'py, PyTuple> {
        PyTuple::empty(py)
    }

    fn execute(&self, py: Python<'_>) -> PyResult<PySearchTaskResult> {
        let table = self.batch.table.borrow(py);
        let native = table.native()?;
        let task = &self.batch.tasks[self.index];
        py.detach(|| runtime().block_on(task.execute(native)))
            .map(PySearchTaskResult)
            .map_err(to_py_err)
    }

    /// Return a task constructor, shared batch context and per-task payload.
    /// The scheduler can send the context once without inspecting the data.
    fn worker_args<'py>(
        slf: &Bound<'py, Self>,
    ) -> PyResult<(Bound<'py, PyAny>, Bound<'py, PyTuple>, Bound<'py, PyBytes>)> {
        let py = slf.py();
        let task = slf.get();
        let batch = &task.batch;
        let (context, frames) = batch.encoded.get_or_try_init(py, || {
            let (shared, frames) = py
                .detach(|| SearchTask::serialize_batch(&batch.tasks))
                .map_err(to_py_err)?;
            let context = (batch.table.bind(py), PyBytes::new(py, &shared)).into_pyobject(py)?;
            Ok::<_, PyErr>((context.unbind(), frames))
        })?;
        Ok((
            slf.get_type().getattr("_restore")?,
            context.bind(py).clone(),
            PyBytes::new(py, &frames[task.index]),
        ))
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let (restore, context, frame) = Self::worker_args(slf)?;
        let args = (context, frame).into_pyobject(slf.py())?;
        Ok((restore.unbind(), args.unbind()))
    }

    #[staticmethod]
    fn _restore(context: (Py<PyTable>, Bound<'_, PyBytes>), frame: &[u8]) -> PyResult<Self> {
        let (table, shared) = context;
        let task =
            SearchTask::deserialize_with_context(frame, shared.as_bytes()).map_err(to_py_err)?;
        Ok(Self {
            batch: Arc::new(TaskBatch {
                table,
                tasks: vec![task],
                encoded: PyOnceLock::new(),
            }),
            index: 0,
        })
    }
}

#[pyclass(name = "SearchTaskResult", module = "pypaimon_rust", frozen)]
pub(crate) struct PySearchTaskResult(SearchTaskResult);

#[pymethods]
impl PySearchTaskResult {
    fn __reduce__<'py>(
        slf: &Bound<'py, Self>,
    ) -> PyResult<(Bound<'py, PyAny>, (Bound<'py, PyBytes>,))> {
        let bytes = slf.get().0.serialize().map_err(to_py_err)?;
        Ok((
            slf.get_type().getattr("_restore")?,
            (PyBytes::new(slf.py(), &bytes),),
        ))
    }

    #[staticmethod]
    fn _restore(bytes: &[u8]) -> PyResult<Self> {
        SearchTaskResult::deserialize(bytes)
            .map(Self)
            .map_err(to_py_err)
    }
}

pub(crate) fn run_search<T: Send>(
    py: Python<'_>,
    scheduler: Option<Py<PyAny>>,
    table: impl FnOnce() -> PyTable,
    run: impl FnOnce(Option<&PythonSearchTaskExecutor>) -> paimon::Result<T> + Send,
) -> PyResult<T> {
    let Some(scheduler) = scheduler else {
        return py.detach(|| run(None)).map_err(crate::error::to_py_err);
    };
    let executor = PythonSearchTaskExecutor::new(py, scheduler, table)?;
    let result = py.detach(|| run(Some(&executor)));
    // Core may have returned while a sibling route is still waiting in map().
    executor.finish(py, None);
    if let Some(err) = executor.error(py) {
        return Err(err);
    }
    result.map_err(crate::error::to_py_err)
}

struct Scheduler {
    executor: Py<PyAny>,
    table: Py<PyTable>,
    cancelled: Py<PyAny>,
}

/// Each search owns one scheduler view. Blocking route callbacks can outlive
/// their futures, so they share the first terminal outcome with the driver.
#[derive(Clone)]
pub(crate) struct PythonSearchTaskExecutor {
    scheduler: Arc<Scheduler>,
    outcome: Arc<OnceLock<Option<PyErr>>>,
}

impl PythonSearchTaskExecutor {
    fn new(
        py: Python<'_>,
        scheduler: Py<PyAny>,
        table: impl FnOnce() -> PyTable,
    ) -> PyResult<Self> {
        if !scheduler.bind(py).hasattr("map")? {
            return Err(PyTypeError::new_err(
                "Search executor must implement map(tasks, ordered=True)",
            ));
        }
        let executor = if scheduler.bind(py).hasattr("with_concurrency")? {
            let limit = scheduler.getattr(py, "concurrency")?;
            scheduler.call_method1(py, "with_concurrency", (limit,))?
        } else {
            scheduler
        };
        Ok(Self {
            scheduler: Arc::new(Scheduler {
                executor,
                table: Py::new(py, table())?,
                cancelled: py.import("threading")?.getattr("Event")?.call0()?.unbind(),
            }),
            outcome: Arc::new(OnceLock::new()),
        })
    }

    fn error(&self, py: Python<'_>) -> Option<PyErr> {
        self.outcome.get()?.as_ref().map(|err| err.clone_ref(py))
    }

    fn finish(&self, py: Python<'_>, failure: Option<&PyErr>) {
        // Publish the actual failure before waking siblings or closing an
        // iterator that may block or raise its own exception.
        let error = failure.map(|err| err.clone_ref(py));
        if self.outcome.set(error).is_err() {
            return;
        }
        let _ = self.scheduler.cancelled.call_method0(py, "set");
    }

    fn check_active(&self) -> PyResult<()> {
        if self.outcome.get().is_some() {
            return Err(PyRuntimeError::new_err("Search query cancelled"));
        }
        Ok(())
    }

    fn with_cleanup<T>(
        &self,
        py: Python<'_>,
        result: PyResult<T>,
        cleanup: impl FnOnce(Option<&PyErr>) -> PyResult<()>,
    ) -> PyResult<T> {
        if let Err(err) = &result {
            self.finish(py, Some(err));
        }
        let closed = cleanup(result.as_ref().err());
        let value = result?;
        closed?;
        Ok(value)
    }

    fn collect(&self, output: &Bound<'_, PyAny>) -> PyResult<Vec<SearchTaskResult>> {
        let py = output.py();
        let result = (|| {
            let mut results = Vec::new();
            for item in output.try_iter()? {
                self.check_active()?;
                let (ordinal, result): (usize, Py<PySearchTaskResult>) = item?.extract()?;
                if ordinal != results.len() {
                    return Err(PyValueError::new_err(
                        "Search task executor did not preserve task order",
                    ));
                }
                results.push(result.get().0.clone());
            }
            Ok(results)
        })();
        self.with_cleanup(py, result, |_| {
            if let Ok(close) = output.getattr("close") {
                close.call0()?;
            }
            Ok(())
        })
    }

    fn dispatch(&self, py: Python<'_>, tasks: Vec<SearchTask>) -> PyResult<Vec<SearchTaskResult>> {
        self.check_active()?;
        let batch = Arc::new(TaskBatch {
            table: self.scheduler.table.clone_ref(py),
            tasks,
            encoded: PyOnceLock::new(),
        });
        let tasks = PyList::new(
            py,
            (0..batch.tasks.len()).map(|index| PySearchTask {
                batch: batch.clone(),
                index,
            }),
        )?;
        let executor = self.scheduler.executor.bind(py);
        let kwargs = PyDict::new(py);
        kwargs.set_item("ordered", true)?;
        let scope = if executor.hasattr("cancellation_scope")? {
            let scope = executor
                .call_method1("cancellation_scope", (self.scheduler.cancelled.bind(py),))?;
            scope.call_method0("__enter__")?;
            Some(scope)
        } else {
            None
        };
        let result = self
            .check_active()
            .and_then(|_| executor.call_method("map", (tasks,), Some(&kwargs)))
            .and_then(|output| self.collect(&output));
        self.with_cleanup(py, result, |failure| {
            if let Some(scope) = scope {
                match failure {
                    Some(err) => scope.call_method1(
                        "__exit__",
                        (err.get_type(py), err.value(py), err.traceback(py)),
                    )?,
                    None => scope.call_method1("__exit__", (py.None(), py.None(), py.None()))?,
                };
            }
            Ok(())
        })
    }
}

#[async_trait::async_trait]
impl SearchTaskExecutor for PythonSearchTaskExecutor {
    async fn execute(&self, tasks: Vec<SearchTask>) -> paimon::Result<Vec<SearchTaskResult>> {
        let executor = self.clone();
        // A callback may wait for remote workers. Yield this route's future so
        // the hybrid driver can poll and dispatch its other routes as well.
        tokio::task::spawn_blocking(move || {
            Python::attach(|py| {
                executor.dispatch(py, tasks).map_err(|err| {
                    executor.finish(py, Some(&err));
                    paimon::Error::UnexpectedError {
                        message: "Search task executor failed".into(),
                        source: None,
                    }
                })
            })
        })
        .await
        .map_err(|error| paimon::Error::UnexpectedError {
            message: "Search task scheduler join failed".into(),
            source: Some(Box::new(error)),
        })?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn test_executor(map: Py<PyAny>) -> PythonSearchTaskExecutor {
        use paimon::catalog::Identifier;
        use paimon::io::FileIOBuilder;
        use paimon::spec::{DataType, IntType, Schema, TableSchema};
        use paimon::table::Table;

        Python::attach(|py| {
            let scheduler = py
                .import("types")
                .unwrap()
                .getattr("SimpleNamespace")
                .unwrap()
                .call0()
                .unwrap();
            scheduler.setattr("map", map).unwrap();
            PythonSearchTaskExecutor::new(py, scheduler.unbind(), || {
                let schema = Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .build()
                    .unwrap();
                PyTable::new(Arc::new(Table::new(
                    FileIOBuilder::new("memory").build().unwrap(),
                    Identifier::new("default", "search"),
                    "memory:/search".into(),
                    TableSchema::new(0, &schema),
                    None,
                )))
            })
            .unwrap()
        })
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scheduled_python_callbacks_yield_for_other_routes() {
        let callback = Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"
import threading
barrier = threading.Barrier(2)
def execute(tasks, *, ordered):
    barrier.wait(timeout=5)
    return []
",
                Some(&globals),
                None,
            )
            .unwrap();
            globals.get_item("execute").unwrap().unwrap().unbind()
        });
        let executor = test_executor(callback);
        // Both routes must dispatch before either finishes, even with only one
        // async runtime thread. A blocking inline callback breaks the barrier.
        let (left, right) =
            futures::join!(executor.execute(Vec::new()), executor.execute(Vec::new()));
        assert!(left.unwrap().is_empty());
        assert!(right.unwrap().is_empty());
        assert!(Python::attach(|py| executor.error(py)).is_none());
    }

    #[tokio::test]
    async fn scheduled_python_executor_preserves_cancellation_exception_identity() {
        let (callback, failure) = Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"
failure = KeyboardInterrupt('cancelled search')
def execute(tasks, *, ordered):
    raise failure
",
                Some(&globals),
                None,
            )
            .unwrap();
            (
                globals.get_item("execute").unwrap().unwrap().unbind(),
                globals.get_item("failure").unwrap().unwrap().unbind(),
            )
        });
        let executor = test_executor(callback);
        assert!(executor.execute(Vec::new()).await.is_err());
        let error = Python::attach(|py| executor.error(py)).unwrap();
        Python::attach(|py| assert!(error.value(py).is(failure.bind(py))));
    }

    #[tokio::test]
    async fn scheduled_python_executor_closes_result_iterator_after_invalid_result() {
        let (callback, globals) = Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"
closed = []
def execute(tasks, *, ordered):
    try:
        yield 0, b'invalid task result'
    finally:
        closed.append(True)
",
                Some(&globals),
                None,
            )
            .unwrap();
            (
                globals.get_item("execute").unwrap().unwrap().unbind(),
                globals.unbind(),
            )
        });
        let executor = test_executor(callback);
        assert!(executor.execute(Vec::new()).await.is_err());
        Python::attach(|py| {
            let closed: Vec<bool> = globals
                .bind(py)
                .get_item("closed")
                .unwrap()
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(closed, vec![true]);
        });
    }
}
