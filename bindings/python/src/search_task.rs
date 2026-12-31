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

use crate::table::PyTable;
use paimon::table::internal::{SearchTask, SearchTaskExecutor, SearchTaskResult};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList, PyTuple};
use std::sync::{Arc, OnceLock};

/// One opaque unit of work. Ray can store the shared table and context once
/// per batch and send only the individual item to each worker.
#[pyclass(name = "SearchTask", module = "pypaimon_rust", frozen, get_all)]
pub(crate) struct PySearchTask {
    context: Py<PyTuple>,
    item: Py<PyBytes>,
}

#[pymethods]
impl PySearchTask {
    #[new]
    fn new(context: Py<PyTuple>, item: Py<PyBytes>) -> Self {
        Self { context, item }
    }

    #[getter]
    fn dependencies<'py>(&self, py: Python<'py>) -> Bound<'py, PyTuple> {
        PyTuple::empty(py)
    }

    #[staticmethod]
    fn operation<'py>(
        py: Python<'py>,
        context: &Bound<'py, PyTuple>,
        item: &[u8],
    ) -> PyResult<Bound<'py, PyBytes>> {
        let (table, shared): (PyRef<'_, PyTable>, Bound<'_, PyBytes>) = context.extract()?;
        table.execute_search_task(py, item, shared.as_bytes())
    }

    fn execute<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        Self::operation(py, self.context.bind(py), self.item.bind(py).as_bytes())
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, Py<PyTuple>)> {
        let py = slf.py();
        let task = slf.get();
        let args = (task.context.bind(py), task.item.bind(py)).into_pyobject(py)?;
        Ok((slf.get_type().unbind().into_any(), args.unbind()))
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

enum Scheduler {
    Callback(Py<PyAny>),
    Map {
        executor: Py<PyAny>,
        table: Py<PyTable>,
        cancelled: Py<PyAny>,
    },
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
        let scheduler = if scheduler.bind(py).hasattr("map")? {
            let executor = if scheduler.bind(py).hasattr("with_concurrency")? {
                let limit = scheduler.getattr(py, "concurrency")?;
                scheduler.call_method1(py, "with_concurrency", (limit,))?
            } else {
                scheduler
            };
            Scheduler::Map {
                executor,
                table: Py::new(py, table())?,
                cancelled: py.import("threading")?.getattr("Event")?.call0()?.unbind(),
            }
        } else {
            Scheduler::Callback(scheduler)
        };
        Ok(Self {
            scheduler: Arc::new(scheduler),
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
        if let Scheduler::Map { cancelled, .. } = self.scheduler.as_ref() {
            let _ = cancelled.call_method0(py, "set");
        }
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

    fn collect(&self, output: &Bound<'_, PyAny>, ordered: bool) -> PyResult<Vec<SearchTaskResult>> {
        let py = output.py();
        let result = (|| {
            let mut results = Vec::new();
            for item in output.try_iter()? {
                self.check_active()?;
                let item = item?;
                let bytes = if ordered {
                    let (ordinal, bytes): (usize, Bound<'_, PyBytes>) = item.extract()?;
                    if ordinal != results.len() {
                        return Err(PyValueError::new_err(
                            "Search task executor did not preserve task order",
                        ));
                    }
                    bytes
                } else {
                    item.cast_into::<PyBytes>()?
                };
                results.push(
                    SearchTaskResult::deserialize(bytes.as_bytes())
                        .map_err(crate::error::to_py_err)?,
                );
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

    fn dispatch(
        &self,
        py: Python<'_>,
        context: &[u8],
        items: &[Vec<u8>],
    ) -> PyResult<Vec<SearchTaskResult>> {
        self.check_active()?;
        let shared = PyBytes::new(py, context);
        match self.scheduler.as_ref() {
            Scheduler::Callback(callback) => {
                let input = PyList::new(py, items.iter().map(|item| PyBytes::new(py, item)))?;
                let output = callback.bind(py).call1((shared, input))?;
                self.collect(&output, false)
            }
            Scheduler::Map {
                executor,
                table,
                cancelled,
            } => {
                let shared = (table.bind(py), shared).into_pyobject(py)?;
                let tasks = PyList::new(
                    py,
                    items.iter().map(|item| {
                        PySearchTask::new(shared.clone().unbind(), PyBytes::new(py, item).unbind())
                    }),
                )?;
                let executor = executor.bind(py);
                let kwargs = PyDict::new(py);
                kwargs.set_item("ordered", true)?;
                let scope = if executor.hasattr("cancellation_scope")? {
                    let scope =
                        executor.call_method1("cancellation_scope", (cancelled.bind(py),))?;
                    scope.call_method0("__enter__")?;
                    Some(scope)
                } else {
                    None
                };
                let result = self
                    .check_active()
                    .and_then(|_| executor.call_method("map", (tasks,), Some(&kwargs)))
                    .and_then(|output| self.collect(&output, true));
                self.with_cleanup(py, result, |failure| {
                    if let Some(scope) = scope {
                        match failure {
                            Some(err) => scope.call_method1(
                                "__exit__",
                                (err.get_type(py), err.value(py), err.traceback(py)),
                            )?,
                            None => {
                                scope.call_method1("__exit__", (py.None(), py.None(), py.None()))?
                            }
                        };
                    }
                    Ok(())
                })
            }
        }
    }
}

#[async_trait::async_trait]
impl SearchTaskExecutor for PythonSearchTaskExecutor {
    async fn execute(&self, tasks: Vec<SearchTask>) -> paimon::Result<Vec<SearchTaskResult>> {
        let (context, items) = SearchTask::serialize_batch(&tasks)?;
        let executor = self.clone();
        // A callback may wait for remote workers. Yield this route's future so
        // the hybrid driver can poll and dispatch its other routes as well.
        tokio::task::spawn_blocking(move || {
            Python::attach(|py| {
                executor.dispatch(py, &context, &items).map_err(|err| {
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
            message: "Search task callback join failed".into(),
            source: Some(Box::new(error)),
        })?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn callback_executor(callback: Py<PyAny>) -> PythonSearchTaskExecutor {
        Python::attach(|py| PythonSearchTaskExecutor::new(py, callback, || unreachable!()).unwrap())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scheduled_python_callbacks_yield_for_other_routes() {
        let callback = Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"
import threading
barrier = threading.Barrier(2)
def execute(context, tasks):
    barrier.wait(timeout=5)
    return []
",
                Some(&globals),
                None,
            )
            .unwrap();
            globals.get_item("execute").unwrap().unwrap().unbind()
        });
        let executor = callback_executor(callback);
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
def execute(context, tasks):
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
        let executor = callback_executor(callback);
        assert!(executor.execute(Vec::new()).await.is_err());
        let error = Python::attach(|py| executor.error(py)).unwrap();
        Python::attach(|py| assert!(error.value(py).is(failure.bind(py))));
    }

    #[tokio::test]
    async fn scheduled_python_executor_closes_result_iterator_after_decode_error() {
        let (callback, globals) = Python::attach(|py| {
            let globals = PyDict::new(py);
            py.run(
                c"
closed = []
def execute(context, tasks):
    try:
        yield b'invalid task result'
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
        let executor = callback_executor(callback);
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
