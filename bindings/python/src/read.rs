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

use crate::global_index_result::PyGlobalIndexResult;
use crate::table::{Origin, PyTable};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{Array, Int64Array};
use arrow::datatypes::SchemaRef;
use arrow::pyarrow::{FromPyArrow, ToPyArrow};
use arrow::record_batch::RecordBatch;
use futures::stream::BoxStream;
use futures::TryStreamExt;
use paimon::spec::{is_variant_extraction_row, DataField, DataType, Predicate, TableType};
use paimon::table::internal::{
    blob_read_layout, split_output_requirements, BlobReadLayout, SplitOutputRequirements,
};
use paimon::table::{
    ArrowRecordBatchStream, DataSplit, GlobalIndexResult, IncrementalScanMode, ReadSnapshot,
    RowRange, StreamTableScan, Table, TableRead,
};
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::{PyBaseException, PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use pyo3::{PyTraverseError, PyVisit};
use tokio::sync::Notify;

use crate::error::to_py_err;
use crate::output_projection::{project_batch, project_schema, projection_columns};
use crate::predicate::table_predicate;
use crate::snapshot::PySnapshot;

pub(crate) mod blob_descriptors;
mod plan_distribution;
pub(crate) mod plan_summary;
mod range_distribution;
pub(crate) use range_distribution::PyRangeGroup;

struct PyReadProjection<'a> {
    columns: &'a Option<Vec<String>>,
    read_type: &'a Option<Vec<DataField>>,
}

/// Time-travel selector option names, in the core's resolution priority order.
const TIME_TRAVEL_SELECTORS: [&str; 6] = [
    "scan.timestamp-millis",
    "scan.timestamp",
    "scan.watermark",
    "scan.version",
    "scan.snapshot-id",
    "scan.tag-name",
];

/// Extract a Python dict of scan options into a String->String map, requiring
/// string keys and values (non-string → TypeError) so option semantics stay
/// unambiguous.
pub(crate) fn extract_options(options: &Bound<'_, PyDict>) -> PyResult<HashMap<String, String>> {
    let mut out = HashMap::with_capacity(options.len());
    for (k, v) in options.iter() {
        let key: String = k
            .extract()
            .map_err(|_| PyTypeError::new_err("scan option keys must be strings"))?;
        let val: String = v.extract().map_err(|_| {
            PyTypeError::new_err(format!("scan option '{key}' value must be a string"))
        })?;
        out.insert(key, val);
    }
    Ok(out)
}

/// Return the first configured time-travel selector as (name, value), if any.
fn find_time_travel_selector(opts: &HashMap<String, String>) -> Option<(&str, &str)> {
    TIME_TRAVEL_SELECTORS
        .iter()
        .find_map(|&name| opts.get(name).map(|v| (name, v.as_str())))
}

/// Apply common scan/read config onto a core ReadBuilder.
fn apply_read_config(
    builder: &mut paimon::table::ReadBuilder<'_>,
    projection: PyReadProjection<'_>,
    limit: Option<usize>,
    filter: &Option<Predicate>,
    case_sensitive: bool,
) -> PyResult<()> {
    builder.with_case_sensitive(case_sensitive);
    if let Some(read_type) = projection.read_type {
        builder.with_read_type(read_type.clone());
    } else if let Some(columns) = projection.columns {
        let cols: Vec<&str> = columns.iter().map(String::as_str).collect();
        builder.with_projection(&cols).map_err(to_py_err)?;
    }
    if let Some(limit) = limit {
        builder.with_limit(limit);
    }
    if let Some(filter) = filter {
        builder.with_filter(filter.clone());
    }
    Ok(())
}

/// Extract a sequence of Python `Split` objects into core `DataSplit`s. Accepts
/// any iterable (list/tuple/generator). Runs under the GIL since it touches
/// Python objects. A non-iterable argument or a non-`Split` element raises
/// `TypeError`.
pub(crate) fn extract_splits(splits: &Bound<'_, PyAny>) -> PyResult<Vec<DataSplit>> {
    let iter = splits
        .try_iter()
        .map_err(|_| PyTypeError::new_err("read() expects a sequence of Split objects"))?;
    let mut out = Vec::new();
    for item in iter {
        let item = item?;
        let split: PyRef<PySplit> = item
            .extract()
            .map_err(|_| PyTypeError::new_err("read() expects a sequence of Split objects"))?;
        out.push(split.inner.clone());
    }
    Ok(out)
}

type LookupPickle = (Py<PyAny>, (Py<PyTable>, Py<PyBytes>));

#[pyclass(name = "IndexedLookup", module = "pypaimon_rust")]
pub struct PyIndexedLookup {
    inner: paimon::table::IndexedLookup,
    table: Py<PyTable>,
}

#[pymethods]
impl PyIndexedLookup {
    #[staticmethod]
    fn _restore(py: Python<'_>, table: Py<PyTable>, state: &[u8]) -> PyResult<Self> {
        let source = table.borrow(py).native()?.clone();
        let inner = crate::catalog::execute(
            py,
            paimon::table::IndexedLookup::deserialize(&source, state),
        )?;
        Ok(Self { inner, table })
    }

    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<LookupPickle> {
        let lookup = slf.borrow();
        let bytes = lookup.inner.serialize().map_err(to_py_err)?;
        Ok((
            slf.get_type().getattr("_restore")?.unbind(),
            (
                lookup.table.clone_ref(slf.py()),
                PyBytes::new(slf.py(), &bytes).unbind(),
            ),
        ))
    }

    fn snapshot(&self) -> PySnapshot {
        PySnapshot::new(self.inner.snapshot().clone())
    }

    fn plan(&self, py: Python<'_>, keys: &Bound<'_, PyAny>) -> PyResult<PyPlan> {
        let data_type = self.inner.field().data_type();
        let values = if keys.hasattr("__arrow_c_array__")? {
            let array = crate::arrow_input::array_from_pyarrow(keys)?;
            let batch = RecordBatch::try_from_iter([("key", array)])
                .map_err(|err| PyValueError::new_err(err.to_string()))?;
            py.detach(|| {
                (0..batch.num_rows())
                    .map(|row| {
                        paimon::spec::extract_datum_from_arrow(&batch, row, 0, data_type)
                            .map_err(to_py_err)?
                            .ok_or_else(|| {
                                PyValueError::new_err("Lookup keys cannot contain nulls")
                            })
                    })
                    .collect::<PyResult<Vec<_>>>()
            })?
        } else {
            keys.try_iter()?
                .map(|key| crate::predicate::py_to_datum(&key?, data_type))
                .collect::<PyResult<Vec<_>>>()?
        };
        let table = self.table.borrow(py).native()?.clone();
        crate::catalog::execute(py, async {
            let plan = self.inner.plan(values).await?;
            PyPlan::capture(&table, plan).await
        })
    }
}

#[pyclass(name = "ReadBuilder", module = "pypaimon_rust")]
pub struct PyReadBuilder {
    origin: Arc<Origin>,
    update_read: bool,
    full_scan: bool,
    snapshot: Option<ReadSnapshot>,
    table: Arc<Table>,
    projection: Option<Vec<String>>,
    read_type: Option<Vec<DataField>>,
    limit: Option<usize>,
    filter: Option<Predicate>,
    partition_filter: Option<Predicate>,
    row_ranges: Option<Vec<RowRange>>,
    case_sensitive: bool,
    blob_parallelism: Option<usize>,
    include_row_kind: bool,
}

impl PyReadBuilder {
    #[cfg(test)]
    fn new(table: Arc<Table>) -> Self {
        Self::with_origin(table, Arc::new(Origin::Path(HashMap::new())))
    }

    pub(crate) fn with_origin(table: Arc<Table>, origin: Arc<Origin>) -> Self {
        Self {
            table,
            origin,
            snapshot: None,
            full_scan: false,
            update_read: false,
            projection: None,
            read_type: None,
            limit: None,
            filter: None,
            partition_filter: None,
            row_ranges: None,
            case_sensitive: true,
            blob_parallelism: None,
            include_row_kind: false,
        }
    }

    fn ensure_snapshot_only(&self) -> PyResult<()> {
        if self.projection.is_some()
            || self.read_type.is_some()
            || self.filter.is_some()
            || self.partition_filter.is_some()
            || self.row_ranges.is_some()
            || self.limit.is_some()
            || self.include_row_kind
            || self.blob_parallelism.is_some()
            || !self.case_sensitive
        {
            return Err(PyValueError::new_err(
                "This operation accepts table options and a snapshot only",
            ));
        }
        Ok(())
    }

    pub(crate) fn merge_source(&self) -> PyResult<paimon::table::MergeSource> {
        self.ensure_snapshot_only()?;
        Ok(paimon::table::MergeSource::Table {
            table: Arc::clone(&self.table),
            snapshot: self.snapshot.clone(),
            full_scan: self.full_scan,
        })
    }

    /// Build on a table copy resolved from scan options. Resolves time travel
    /// (may do IO) so `with_filter` later validates against the travelled
    /// schema. A selector that resolves to no snapshot raises from batch scans
    /// only; stream scans resolve their start from `scan.mode`.
    pub(crate) fn from_options(
        table: Arc<Table>,
        origin: Arc<Origin>,
        opts: HashMap<String, String>,
    ) -> PyResult<Self> {
        // Reject conflicting time-travel selectors here. The core swallows the
        // conflict error via its Java-parity silent fallback, so the batch scan
        // check would otherwise misattribute the failure to a single selector.
        // Surface the real conflict, listing the keys the user set.
        // scan.version must first be adapted by the core: Java allows it to
        // overwrite a selector of the same kind after resolving tag precedence.
        let present: Vec<&str> = TIME_TRAVEL_SELECTORS
            .iter()
            .copied()
            .filter(|name| opts.contains_key(*name))
            .collect();
        if present.len() > 1 && !opts.contains_key("scan.version") {
            return Err(PyValueError::new_err(format!(
                "Only one time-travel selector may be set, found: {}",
                present.join(", ")
            )));
        }
        let rt = runtime();
        let traveled = rt
            .block_on(async { table.copy_with_time_travel(opts).await })
            .map_err(to_py_err)?;
        Ok(Self::with_origin(Arc::new(traveled), origin))
    }

    /// Raise if the table's time-travel selector resolves to no snapshot. A
    /// selector the table has not resolved, e.g. one in a resolved schema, is
    /// resolved here as its plan would.
    fn ensure_time_travel_resolved(&self, py: Python<'_>) -> PyResult<()> {
        let Some((name, value)) = find_time_travel_selector(self.table.schema().options()) else {
            return Ok(());
        };
        if self.snapshot.is_some() || self.table.has_resolved_travel_snapshot() {
            return Ok(());
        }
        py.detach(|| runtime().block_on(self.table.resolve_read_snapshot()))
            .map(|_| ())
            .map_err(|e| {
                PyValueError::new_err(format!(
                    "time-travel selector {name}={value} did not resolve to any snapshot: {e}"
                ))
            })
    }

    /// Build a scan without checking the time-travel selector, which stream
    /// scans resolve themselves.
    fn table_scan(&self) -> PyTableScan {
        PyTableScan {
            context: None,
            update_read: self.update_read,
            full_scan: self.full_scan,
            table: Arc::clone(&self.table),
            snapshot: self.snapshot.clone(),
            projection: self.projection.clone(),
            read_type: self.read_type.clone(),
            limit: self.limit,
            filter: self.filter.clone(),
            partition_filter: self.partition_filter.clone(),
            row_ranges: self.row_ranges.clone(),
            case_sensitive: self.case_sensitive,
            incremental_scan: None,
            global_index_result: None,
            row_position_slice: None,
            chunk_shuffle: None,
            shard: None,
        }
    }
}

#[pymethods]
impl PyReadBuilder {
    /// Read all live files at the selected snapshot, ignoring startup windows.
    fn with_full_scan(mut slf: PyRefMut<'_, Self>) -> PyRefMut<'_, Self> {
        slf.full_scan = true;
        slf
    }

    /// Bound batch planning and worker-side split validation by the same head.
    #[pyo3(signature = (snapshot))]
    fn with_snapshot<'py>(
        mut slf: PyRefMut<'py, Self>,
        py: Python<'_>,
        snapshot: Option<PyRef<'_, crate::snapshot::PySnapshot>>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let table = Arc::clone(&slf.table);
        py.detach(|| runtime().block_on(paimon::table::internal::validate_read_snapshot(&table)))
            .map_err(|err| PyValueError::new_err(err.to_string()))?;
        slf.snapshot = Some(match snapshot {
            Some(snapshot) => snapshot.read_snapshot(),
            None => ReadSnapshot::new(None),
        });
        Ok(slf)
    }

    /// Validate coverage once and capture the index for local or distributed reads.
    fn new_indexed_lookup(&self, py: Python<'_>, key: &str) -> PyResult<PyIndexedLookup> {
        self.ensure_snapshot_only()?;
        let mut builder = self.table.new_read_builder();
        if let Some(head) = &self.snapshot {
            builder.with_snapshot(head.clone());
        }
        Ok(PyIndexedLookup {
            inner: crate::catalog::execute(py, builder.new_indexed_lookup(key))?,
            table: Py::new(
                py,
                PyTable::from_native(self.table.clone(), self.origin.clone()),
            )?,
        })
    }

    /// Project top-level columns by name.
    fn with_projection(mut slf: PyRefMut<'_, Self>, columns: Vec<String>) -> PyRefMut<'_, Self> {
        slf.projection = Some(columns);
        slf.read_type = None;
        slf
    }

    /// Project a sequence of logical fields, or an explicit Paimon ROW JSON type.
    /// A default read widens the table fields without converting them in Python.
    #[pyo3(signature = (read_type_json))]
    fn with_read_type<'py>(
        mut slf: PyRefMut<'py, Self>,
        read_type_json: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let fields = if read_type_json.is_none() {
            crate::schema::runtime_fields(slf.table.schema().fields()).map_err(to_py_err)?
        } else {
            crate::schema::read_fields(read_type_json)?
        };
        let schema = slf.table.schema();
        let sources: HashMap<_, _> = schema.fields().iter().map(|f| (f.id(), f)).collect();
        if !read_type_json.is_instance_of::<pyo3::types::PyString>() {
            // Object tables expose a fixed, required metadata schema. A plain
            // projection also suffices for unchanged top-level fields.
            let object =
                schema.core_options().table_type().map_err(to_py_err)? == TableType::ObjectTable;
            let mut names = std::collections::HashSet::new();
            let plain = !fields.is_empty()
                && fields.iter().all(|f| {
                    names.insert(f.name())
                        && !matches!(
                            f.data_type(),
                            DataType::Row(_) | DataType::Map(_) | DataType::Array(_)
                        )
                        && sources.get(&f.id()) == Some(&f)
                });
            if object || plain {
                slf.projection = (!read_type_json.is_none() || object)
                    .then(|| fields.iter().map(|field| field.name().to_owned()).collect());
                slf.read_type = None;
                return Ok(slf);
            }
        }
        for field in &fields {
            let source = sources.get(&field.id());
            if let (Some(source), DataType::Row(row)) = (source, field.data_type()) {
                if matches!(source.data_type(), DataType::Variant(_))
                    && is_variant_extraction_row(row)
                    && row
                        .fields()
                        .iter()
                        .any(|child| !matches!(child.data_type(), DataType::Float(_)))
                {
                    return Err(PyValueError::new_err(
                        "Variant extraction target type must be float32",
                    ));
                }
            }
        }
        slf.read_type = Some(fields);
        slf.projection = None;
        Ok(slf)
    }

    /// Limit the number of visible rows.
    fn with_limit(mut slf: PyRefMut<'_, Self>, limit: usize) -> PyRefMut<'_, Self> {
        slf.limit = Some(limit);
        slf
    }

    /// Include a leading `rowkind` string column. Streaming primary-key
    /// splits preserve their physical change kinds; snapshot rows are `+I`.
    fn with_include_row_kind(mut slf: PyRefMut<'_, Self>, include: bool) -> PyRefMut<'_, Self> {
        slf.include_row_kind = include;
        slf
    }

    /// Set the maximum number of concurrent BLOB range reads for this read.
    fn with_blob_parallelism(
        mut slf: PyRefMut<'_, Self>,
        blob_parallelism: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        if blob_parallelism == 0 {
            return Err(PyValueError::new_err(
                "blob_parallelism must be greater than zero",
            ));
        }
        slf.blob_parallelism = Some(blob_parallelism);
        Ok(slf)
    }

    /// Set whether column-name matching (projection and predicate resolution) is
    /// case-sensitive. Defaults to `true` (exact match); pass `false` to match
    /// column names case-insensitively (ASCII case-folding).
    fn with_case_sensitive(
        mut slf: PyRefMut<'_, Self>,
        case_sensitive: bool,
    ) -> PyRefMut<'_, Self> {
        slf.case_sensitive = case_sensitive;
        slf
    }

    /// Convert a lightweight dict predicate into a Rust [`Predicate`] and store
    /// it for pushdown. Conversion happens immediately, so conversion errors
    /// (unknown field, type mismatch, unsupported operator/type) surface at call
    /// time. Repeated calls overwrite the previously stored filter.
    fn with_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let filter = table_predicate(predicate, slf.table.schema(), slf.case_sensitive)?;
        slf.filter = Some(filter);
        Ok(slf)
    }

    /// Set a scan-only partition predicate or a map of partition values.
    /// None clears the selector. In a spec, None and the default name match NULL.
    #[pyo3(signature = (predicate=None, *, spec=None))]
    fn with_partition_filter<'py>(
        mut slf: PyRefMut<'py, Self>,
        predicate: Option<&Bound<'_, PyAny>>,
        spec: Option<crate::write::PythonPartitionSpec>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let filter = match (predicate, spec) {
            (Some(_), Some(_)) => {
                return Err(PyValueError::new_err("Specify either predicate or spec"));
            }
            (Some(predicate), None) => Some(table_predicate(
                predicate,
                slf.table.schema(),
                slf.case_sensitive,
            )?),
            (None, Some(spec)) if !spec.is_empty() => {
                let values = crate::write::partition_spec(slf.py(), &slf.table, spec)?;
                let fields = values
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.clone()))
                    .collect::<Vec<_>>();
                let pb = paimon::spec::PredicateBuilder::new(slf.table.schema().fields());
                Some(pb.partition_predicate(&fields).map_err(to_py_err)?)
            }
            (None, _) => None,
        };
        slf.table
            .new_read_builder()
            .with_partition_filter(filter.clone())
            .map_err(to_py_err)?;
        slf.partition_filter = filter;
        Ok(slf)
    }

    /// Set inclusive ranges or Arrow row IDs without combining Arrow chunks.
    fn with_row_ranges<'py>(
        mut slf: PyRefMut<'py, Self>,
        py: Python<'py>,
        ranges: &Bound<'py, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let ranges = parse_row_ranges(py, ranges)?;
        slf.row_ranges = Some(ranges);
        Ok(slf)
    }

    /// Apply mutation semantics to both the snapshot scan and its reader.
    fn for_update(mut slf: PyRefMut<'_, Self>) -> PyRefMut<'_, Self> {
        slf.update_read = true;
        slf
    }

    /// Raises if a time-travel selector resolves to no snapshot.
    #[pyo3(signature = (*, context=None))]
    fn new_scan(&self, py: Python<'_>, context: Option<Py<PyAny>>) -> PyResult<PyTableScan> {
        self.ensure_time_travel_resolved(py)?;
        let mut scan = self.table_scan();
        scan.context = context;
        Ok(scan)
    }

    /// Create a stateful Java-compatible stream scan. Its first plan resolves
    /// the start from `scan.mode`, so selectors need not resolve here.
    pub(crate) fn new_stream_scan(&self) -> PyResult<PyStreamTableScan> {
        // The Python streaming API rejects batch-only scans at construction,
        // even when a later restore would skip startup option resolution.
        if self.table.schema().core_options().latest_delta() {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "scan.mode 'latest-delta' is only supported for batch reads.",
            ));
        }
        Ok(PyStreamTableScan {
            scan: self
                .table_scan()
                .read_builder(false)?
                .new_stream_scan()
                .map_err(to_py_err)?,
            table: self.table.clone(),
            bucket_filter: Arc::new(Mutex::new(PyBucketFilterState::default())),
            poll_interval: 1.0,
            _pending: None,
            closed: false,
            planning: false,
            generation: 0,
        })
    }

    /// Plan physical changes in (start_snapshot_id, end_snapshot_id] as one
    /// ordinary split plan. Mode is `delta` by default; `changelog` reads
    /// changelog manifest files and `auto` follows the table's producer.
    /// On Data Evolution tables, `diff` returns inserted and changed end rows.
    #[pyo3(signature = (start_snapshot_id, end_snapshot_id, mode = "delta"))]
    fn new_incremental_scan(
        &self,
        py: Python<'_>,
        start_snapshot_id: i64,
        end_snapshot_id: i64,
        mode: &str,
    ) -> PyResult<PyTableScan> {
        if self.update_read {
            return Err(PyValueError::new_err(
                "Update reads require a snapshot scan",
            ));
        }
        let mut scan = self.new_scan(py, None)?;
        scan.incremental_scan = Some(PyIncrementalScan {
            start_snapshot_id,
            end_snapshot_id,
            mode: parse_incremental_scan_mode(
                mode,
                self.table.schema().core_options().data_evolution_enabled(),
            )?,
        });
        Ok(scan)
    }

    #[pyo3(signature = (*, context=None, columns=None))]
    fn new_read(
        &self,
        context: Option<Py<PyAny>>,
        columns: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<PyTableRead> {
        Ok(PyTableRead {
            context,
            columns: columns.map(projection_columns).transpose()?,
            raw_projection: Mutex::new(None),
            update_read: self.update_read,
            full_scan: self.full_scan,
            table: Arc::clone(&self.table),
            snapshot: self.snapshot.clone(),
            projection: self.projection.clone(),
            read_type: self.read_type.clone(),
            limit: self.limit,
            filter: self.filter.clone(),
            case_sensitive: self.case_sensitive,
            blob_parallelism: self.blob_parallelism,
            include_row_kind: self.include_row_kind,
        })
    }
}

type PySplitMinMax<'py> = Vec<Option<(Bound<'py, PyAny>, Bound<'py, PyAny>)>>;

#[pyclass(name = "TableScan", module = "pypaimon_rust")]
pub struct PyTableScan {
    // Optional integration metadata for Python result types and worker reconstruction.
    context: Option<Py<PyAny>>,
    update_read: bool,
    full_scan: bool,
    snapshot: Option<ReadSnapshot>,
    table: Arc<Table>,
    projection: Option<Vec<String>>,
    read_type: Option<Vec<DataField>>,
    limit: Option<usize>,
    filter: Option<Predicate>,
    partition_filter: Option<Predicate>,
    row_ranges: Option<Vec<RowRange>>,
    case_sensitive: bool,
    incremental_scan: Option<PyIncrementalScan>,
    global_index_result: Option<GlobalIndexResult>,
    row_position_slice: Option<(u64, u64)>,
    chunk_shuffle: Option<PyChunkShuffle>,
    shard: Option<PyShard>,
}

#[derive(Clone, Copy)]
enum PyShard {
    Standard(usize, usize),
    RowPosition(u64, u64),
}

#[derive(Clone)]
struct PyChunkShuffle {
    seed: String,
    chunk_size: u64,
}

#[derive(Clone, Copy)]
struct PyIncrementalScan {
    start_snapshot_id: i64,
    end_snapshot_id: i64,
    mode: IncrementalScanMode,
}

fn parse_incremental_scan_mode(mode: &str, data_evolution: bool) -> PyResult<IncrementalScanMode> {
    match mode.to_ascii_lowercase().as_str() {
        "delta" => Ok(IncrementalScanMode::Delta),
        "changelog" => Ok(IncrementalScanMode::Changelog),
        "auto" => Ok(IncrementalScanMode::Auto),
        "diff" if data_evolution => Ok(IncrementalScanMode::Diff),
        "diff" => Err(PyValueError::new_err(
            "incremental mode 'diff' requires before/after split pairs and is not supported by TableScan.plan()",
        )),
        _ => Err(PyValueError::new_err(format!(
            "unsupported incremental scan mode '{mode}'; expected delta, changelog or auto"
        ))),
    }
}

impl PyTableScan {
    fn core_scan(&self) -> PyResult<paimon::table::TableScan<'_>> {
        self.configured_scan(self.chunk_shuffle.as_ref(), self.shard)
    }

    fn configured_scan(
        &self,
        shuffle: Option<&PyChunkShuffle>,
        shard: Option<PyShard>,
    ) -> PyResult<paimon::table::TableScan<'_>> {
        let mut scan = self.read_builder(shuffle.is_some())?.new_scan();
        if let Some(result) = &self.global_index_result {
            scan = scan
                .with_global_index_result(result.clone())
                .map_err(to_py_err)?;
        }
        if let Some((start, end)) = self.row_position_slice {
            scan = scan
                .with_row_position_slice(start, end)
                .map_err(to_py_err)?;
        }
        if let Some(chunk_shuffle) = shuffle {
            scan = scan
                .with_chunk_shuffle(&chunk_shuffle.seed, chunk_shuffle.chunk_size)
                .map_err(|error| {
                    if self.context.is_some() {
                        PyValueError::new_err(error.to_string())
                    } else {
                        to_py_err(error)
                    }
                })?;
        }
        match shard {
            Some(PyShard::Standard(index, count)) => scan.with_shard(index, count),
            Some(PyShard::RowPosition(index, count)) => scan.with_row_position_shard(index, count),
            None => Ok(scan),
        }
        .map_err(to_py_err)
    }

    fn core_incremental_scan(
        &self,
        start: i64,
        end: i64,
        mode: IncrementalScanMode,
    ) -> PyResult<paimon::table::IncrementalScan<'_>> {
        let mut scan = self
            .read_builder(self.chunk_shuffle.is_some())?
            .new_incremental_scan(mode, start, end);
        if let Some(result) = &self.global_index_result {
            scan = scan
                .with_global_index_result(result.clone())
                .map_err(to_py_err)?;
        }
        if let Some((start, end)) = self.row_position_slice {
            scan = scan
                .with_row_position_slice(start, end)
                .map_err(to_py_err)?;
        }
        if let Some(chunk_shuffle) = &self.chunk_shuffle {
            scan = scan
                .with_chunk_shuffle(&chunk_shuffle.seed, chunk_shuffle.chunk_size)
                .map_err(to_py_err)?;
        }
        match self.shard {
            Some(PyShard::Standard(index, count)) => scan.with_shard(index, count),
            Some(PyShard::RowPosition(index, count)) => scan.with_row_position_shard(index, count),
            None => Ok(scan),
        }
        .map_err(to_py_err)
    }

    fn read_builder(&self, shuffled: bool) -> PyResult<paimon::table::ReadBuilder<'_>> {
        let mut builder = self.table.new_read_builder();
        if self.update_read {
            builder.for_update();
        }
        if self.full_scan {
            builder.with_full_scan();
        }
        if let Some(head) = &self.snapshot {
            builder.with_snapshot(head.clone());
        }
        apply_read_config(
            &mut builder,
            PyReadProjection {
                columns: if shuffled && self.context.is_some() {
                    &None
                } else {
                    &self.projection
                },
                read_type: &self.read_type,
            },
            self.limit,
            &self.filter,
            self.case_sensitive,
        )?;
        if let Some(filter) = &self.partition_filter {
            builder
                .with_partition_filter(Some(filter.clone()))
                .map_err(to_py_err)?;
        }
        if let Some(row_ranges) = &self.row_ranges {
            builder.with_row_ranges(row_ranges.clone());
        }
        Ok(builder)
    }
}

/// Continuous scan with explicit planning or automatic polling and acknowledgement.
#[pyclass(name = "StreamTableScan", module = "pypaimon_rust")]
pub struct PyStreamTableScan {
    scan: StreamTableScan,
    table: Arc<Table>,
    bucket_filter: Arc<Mutex<PyBucketFilterState>>,
    /// Delay in seconds between empty polls.
    #[pyo3(get, set)]
    poll_interval: f64,
    // (iterator owner, next snapshot) survives a failed consumer write.
    #[pyo3(get, set)]
    _pending: Option<(Py<PyAny>, i64)>,
    closed: bool,
    planning: bool,
    generation: u64,
}

// The wrapper and core closure share one Python reference per object, so GC
// can traverse every retained reference exactly once through the wrapper.
#[derive(Default)]
struct PyBucketFilterState {
    filter: Option<Py<PyAny>>,
    error: Option<Py<PyBaseException>>,
}

impl PyStreamTableScan {
    fn require_open(&self) -> PyResult<()> {
        if self.closed {
            return Err(PyRuntimeError::new_err("stream scan is closed"));
        }
        Ok(())
    }

    fn require_idle(&self) -> PyResult<()> {
        self.require_open()?;
        if self.planning {
            return Err(PyRuntimeError::new_err("stream scan is already planning"));
        }
        Ok(())
    }

    fn install_bucket_filter(&mut self) {
        if self.bucket_filter.lock().unwrap().filter.is_none() {
            self.scan.with_bucket_filter(|_| Ok(true));
            return;
        }
        let state = Arc::clone(&self.bucket_filter);
        self.scan.with_bucket_filter(move |bucket| {
            Python::attach(|py| {
                // Release the lock before invoking Python: callbacks may run
                // GC, which traverses this same state.
                let filter = state
                    .lock()
                    .unwrap()
                    .filter
                    .as_ref()
                    .map(|filter| filter.clone_ref(py));
                let Some(filter) = filter else {
                    return Ok(true);
                };
                filter
                    .call1(py, (bucket,))
                    .and_then(|result| result.is_truthy(py))
                    .map_err(|error| {
                        let error = error.into_value(py);
                        let previous_error = state.lock().unwrap().error.replace(error);
                        drop(previous_error);
                        paimon::Error::UnexpectedError {
                            message: "Python bucket filter failed".into(),
                            source: None,
                        }
                    })
            })
        });
    }
}

#[pymethods]
impl PyStreamTableScan {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Some((owner, _)) = &self._pending {
            visit.call(owner)?;
        }
        let state = self.bucket_filter.lock().unwrap();
        visit.call(&state.filter)?;
        visit.call(&state.error)
    }

    fn __clear__(&mut self) {
        self._pending = None;
        let references = {
            let mut state = self.bucket_filter.lock().unwrap();
            (state.filter.take(), state.error.take())
        };
        // Drop Python references outside the lock: destructors may re-enter
        // Python. The core closure sees an empty filter and retains no cycle.
        drop(references);
    }

    /// Copy scan progress with independently owned Python callback references.
    fn __copy__(&self, py: Python<'_>) -> Self {
        let filter = self
            .bucket_filter
            .lock()
            .unwrap()
            .filter
            .as_ref()
            .map(|filter| filter.clone_ref(py));
        let mut copy = Self {
            scan: self.scan.clone(),
            table: self.table.clone(),
            poll_interval: self.poll_interval,
            _pending: None,
            closed: self.closed,
            planning: false,
            generation: 0,
            bucket_filter: Arc::new(Mutex::new(PyBucketFilterState {
                filter,
                error: None,
            })),
        };
        // Each wrapper owns one Python reference and its core callback captures
        // that wrapper's state. Sharing the Arc would duplicate GC traversal.
        copy.install_bucket_filter();
        copy
    }

    #[pyo3(signature = (filter = None))]
    fn with_bucket_filter(
        mut slf: PyRefMut<'_, Self>,
        filter: Option<Py<PyAny>>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.require_idle()?;
        if filter
            .as_ref()
            .is_some_and(|filter| !filter.bind(slf.py()).is_callable())
        {
            return Err(PyTypeError::new_err("bucket filter must be callable"));
        }
        let previous_filter =
            std::mem::replace(&mut slf.bucket_filter.lock().unwrap().filter, filter);
        drop(previous_filter);
        slf.install_bucket_filter();
        Ok(slf)
    }

    fn with_consumer_id(
        mut slf: PyRefMut<'_, Self>,
        consumer_id: String,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.require_idle()?;
        slf.scan.with_consumer_id(consumer_id).map_err(to_py_err)?;
        Ok(slf)
    }

    fn with_shard(
        mut slf: PyRefMut<'_, Self>,
        index: usize,
        count: usize,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.require_idle()?;
        slf.scan.with_shard(index, count).map_err(to_py_err)?;
        Ok(slf)
    }

    fn checkpoint(&self) -> Option<i64> {
        self.scan.checkpoint()
    }

    fn watermark(&self) -> Option<i64> {
        self.scan.watermark()
    }

    #[getter]
    fn next_snapshot_id(&self) -> Option<i64> {
        self.checkpoint()
    }

    #[setter]
    fn set_next_snapshot_id(&mut self, next_snapshot_id: Option<i64>) -> PyResult<()> {
        self.restore(next_snapshot_id)
    }

    #[pyo3(signature = (next_snapshot_id = None))]
    fn restore(&mut self, next_snapshot_id: Option<i64>) -> PyResult<()> {
        self.require_open()?;
        self.scan.restore(next_snapshot_id).map_err(to_py_err)?;
        self.generation += 1;
        self._pending = None;
        Ok(())
    }

    /// Stop polling without acknowledging a yielded plan.
    fn close(&mut self) {
        self.closed = true;
        self._pending = None;
    }

    /// Poll asynchronously and acknowledge each plan when the iterator resumes.
    fn stream<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        slf.py()
            .import("pypaimon_rust.streaming")?
            .call_method1("stream", (slf,))
    }

    /// Poll synchronously with the same consumer semantics as stream().
    fn stream_sync<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        slf.py()
            .import("pypaimon_rust.streaming")?
            .call_method1("stream_sync", (slf,))
    }

    fn notify_checkpoint_complete(
        &self,
        py: Python<'_>,
        next_snapshot: Option<i64>,
    ) -> PyResult<()> {
        self.require_idle()?;
        py.detach(|| runtime().block_on(self.scan.notify_checkpoint_complete(next_snapshot)))
            .map_err(to_py_err)
    }

    fn plan(slf: &Bound<'_, Self>) -> PyResult<Option<PyPlan>> {
        let py = slf.py();
        // Release the Python borrow during I/O and bucket callbacks. A concurrent
        // restore or close wins over any progress made by the in-flight scan.
        let (mut scan, table, generation) = {
            let mut state = slf.try_borrow_mut()?;
            state.require_idle()?;
            state.planning = true;
            (state.scan.clone(), state.table.clone(), state.generation)
        };
        let plan = py.detach(|| {
            runtime().block_on(async {
                match scan.plan().await? {
                    Some(plan) => PyPlan::capture(&table, plan).await.map(Some),
                    None => Ok(None),
                }
            })
        });
        let mut state = slf.try_borrow_mut()?;
        state.planning = false;
        let error = state.bucket_filter.lock().unwrap().error.take();
        state.require_open()?;
        if state.generation != generation {
            return Err(PyRuntimeError::new_err(
                "stream scan was restored during planning",
            ));
        }
        if let Some(error) = error {
            return Err(PyErr::from_value(error.into_bound(py).into_any()));
        }
        let plan = plan.map_err(to_py_err)?;
        state.scan = scan;
        Ok(plan)
    }
}

#[pymethods]
impl PyTableScan {
    /// Supply an evaluated selection; validation and authorization stay in core.
    fn with_global_index_result<'py>(
        mut slf: PyRefMut<'py, Self>,
        result: &Bound<'py, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        if slf.row_ranges.is_some() {
            return Err(PyValueError::new_err(
                "with_global_index_result and with_row_ranges are mutually exclusive",
            ));
        }
        let converted;
        let result = match &slf.context {
            Some(context) if !result.is_instance_of::<PyGlobalIndexResult>() => {
                converted = context
                    .bind(slf.py())
                    .call_method1("index_result", (result,))?;
                &converted
            }
            _ => result,
        };
        let result = result
            .extract::<PyRef<'_, PyGlobalIndexResult>>()?
            .current(None)?
            .into_owned();
        if let Some(incremental) = slf.incremental_scan {
            slf.core_incremental_scan(
                incremental.start_snapshot_id,
                incremental.end_snapshot_id,
                incremental.mode,
            )?
            .with_global_index_result(result.clone())
            .map_err(to_py_err)?;
        } else {
            slf.core_scan()?
                .with_global_index_result(result.clone())
                .map_err(to_py_err)?;
        }
        slf.global_index_result = Some(result);
        Ok(slf)
    }

    /// Select a half-open range of append-table row positions.
    fn with_row_position_slice(
        mut slf: PyRefMut<'_, Self>,
        start: u64,
        end: u64,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.core_scan()?
            .with_row_position_slice(start, end)
            .map_err(to_py_err)?;
        slf.row_position_slice = Some((start, end));
        Ok(slf)
    }

    /// Shuffle fixed-live-row chunks with a Python integer or SDK decimal seed.
    fn with_chunk_shuffle<'py>(
        mut slf: PyRefMut<'py, Self>,
        seed: &Bound<'_, PyAny>,
        chunk_size: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        use pyo3::types::{PyBool, PyInt};
        let seed = if seed.is_instance_of::<PyInt>() && !seed.is_instance_of::<PyBool>() {
            // Decimal converts the integer value exactly, bypassing both the
            // CPython digit limit and an int subclass's string formatting.
            match seed.extract::<i128>() {
                Ok(n) => n.to_string(),
                Err(_) => seed
                    .py()
                    .import("decimal")?
                    .getattr("Decimal")?
                    .call1((seed,))?
                    .str()?
                    .to_string(),
            }
        } else if slf.context.is_none() && seed.is_instance_of::<pyo3::types::PyString>() {
            seed.extract::<String>()?
        } else {
            return Err(PyValueError::new_err("chunk_shuffle seed must be an int"));
        };
        let chunk_size = chunk_size
            .extract::<u64>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| {
                PyValueError::new_err("chunk_shuffle chunk_size must be a positive int")
            })?;
        // Validate the whole candidate before replacing a usable selection.
        let shard = match slf.shard {
            Some(PyShard::RowPosition(i, n)) => Some(PyShard::Standard(i as usize, n as usize)),
            shard => shard,
        };
        let shuffle = PyChunkShuffle { seed, chunk_size };
        slf.configured_scan(Some(&shuffle), shard)?;
        slf.shard = shard;
        slf.chunk_shuffle = Some(shuffle);
        Ok(slf)
    }

    /// Select a file or bucket shard. With balanced=True, append tables use
    /// contiguous row positions. Shuffled scans always distribute whole chunks.
    #[pyo3(signature = (index, count, *, balanced=None))]
    fn with_shard<'py>(
        mut slf: PyRefMut<'py, Self>,
        index: &Bound<'_, PyAny>,
        count: &Bound<'_, PyAny>,
        balanced: Option<bool>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let count = count
            .extract::<usize>()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| {
                PyValueError::new_err(if slf.context.is_some() {
                    "number_of_para_subtasks must be a positive integer"
                } else {
                    "shard count must be positive"
                })
            })?;
        let index = index.extract::<usize>().map_err(|_| {
            PyValueError::new_err("idx_of_this_subtask must be a non-negative integer")
        })?;
        if index >= count {
            return Err(PyValueError::new_err(if slf.context.is_some() {
                "idx_of_this_subtask must be less than number_of_para_subtasks"
            } else {
                "shard index out of range"
            }));
        }
        if slf.context.is_some() && slf.row_position_slice.is_some() {
            return Err(PyValueError::new_err(
                "with_shard and with_slice cannot be used simultaneously",
            ));
        }
        let shard = if balanced.unwrap_or(slf.context.is_some())
            && slf.chunk_shuffle.is_none()
            && slf.table.schema().primary_keys().is_empty()
        {
            let (index, count) = (index as u64, count as u64);
            PyShard::RowPosition(index, count)
        } else {
            PyShard::Standard(index, count)
        };
        slf.configured_scan(slf.chunk_shuffle.as_ref(), Some(shard))?;
        slf.shard = Some(shard);
        Ok(slf)
    }

    /// Restrict a data evolution scan to inclusive row ID ranges or Arrow int64 IDs.
    fn with_row_ranges<'py>(
        mut slf: PyRefMut<'py, Self>,
        row_ranges: &Bound<'py, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        if !slf.table.schema().core_options().data_evolution_enabled() {
            return Err(PyValueError::new_err(
                "Row ranges are only supported for data evolution tables",
            ));
        }
        if row_ranges.is_none() {
            return Err(PyValueError::new_err("row_ranges cannot be None"));
        }
        if slf.global_index_result.is_some() {
            return Err(PyValueError::new_err(
                "with_row_ranges and with_global_index_result are mutually exclusive",
            ));
        }
        if slf.chunk_shuffle.is_some() {
            return Err(PyValueError::new_err(
                "chunk_shuffle cannot combine with row ranges",
            ));
        }
        let ranges = parse_row_ranges(slf.py(), row_ranges)?;
        slf.row_ranges = Some(ranges);
        Ok(slf)
    }

    /// Select a half-open range of append-table positions.
    fn with_slice<'py>(
        mut slf: PyRefMut<'py, Self>,
        start_pos: &Bound<'_, PyAny>,
        end_pos: &Bound<'_, PyAny>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let bounds = start_pos
            .extract::<u64>()
            .ok()
            .zip(end_pos.extract::<u64>().ok())
            .filter(|(start, end)| start < end)
            .ok_or_else(|| {
                PyValueError::new_err(
                    "start_pos must be non-negative and less than end_pos; both must be integers",
                )
            })?;
        if !slf.table.schema().primary_keys().is_empty() {
            return Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "Primary key tables do not support with_slice(); use with_shard instead",
            ));
        }
        if slf.shard.is_some() {
            return Err(PyValueError::new_err(
                "with_shard and with_slice cannot be used simultaneously",
            ));
        }
        if slf.chunk_shuffle.is_some() {
            return Err(PyValueError::new_err(
                "chunk_shuffle and with_slice cannot be used simultaneously",
            ));
        }
        slf.row_position_slice = Some(bounds);
        Ok(slf)
    }

    fn group_by_bucket(&self, py: Python<'_>) -> PyResult<HashMap<i32, PyPlan>> {
        self.plan(py, false)?.group_by_bucket(py)
    }

    fn group_by_range(
        &self,
        py: Python<'_>,
        other: &Self,
        key: &str,
        other_key: &str,
        count: Option<usize>,
        maximum: usize,
    ) -> PyResult<Vec<PyRangeGroup>> {
        let left = self.plan(py, false)?;
        let right = other.plan(py, false)?;
        let (l, r) = (left.inner.splits().len(), right.inner.splits().len());
        if l == 0 || r == 0 {
            return Ok(Vec::new());
        }
        left.group_by_range(
            py,
            &right,
            key,
            other_key,
            maximum.min(count.filter(|n| *n != 0).unwrap_or(l.max(r))),
        )
    }

    fn scan_with_stats(&self, py: Python<'_>) -> PyResult<(PyPlan, Py<PyAny>)> {
        let plan = self.plan(py, false)?;
        let stats = Py::new(py, plan.stats())?;
        let stats = match &self.context {
            Some(context) => context
                .bind(py)
                .call_method1("scan_stats", (stats,))?
                .unbind(),
            None => stats.into_any(),
        };
        Ok((plan, stats))
    }

    fn explain(&self, py: Python<'_>) -> PyResult<(PyPlan, Py<PyAny>)> {
        let plan = self.plan(py, false)?;
        let summary = Py::new(py, plan.summary(py)?)?
            .bind(py)
            .call_method0("to_dict")?;
        summary.set_item("native_planned", true)?;
        summary.set_item("planning_counters", plan.stats().to_dict(py)?)?;
        Ok((plan, summary.unbind()))
    }

    #[getter]
    fn table(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.context
            .as_ref()
            .ok_or_else(|| PyTypeError::new_err("No Python table context"))?
            .getattr(py, "table")
    }

    #[getter]
    fn update_read(&self) -> bool {
        self.update_read
    }

    #[getter]
    fn shard(&self) -> Option<(usize, usize)> {
        self.shard.map(|s| match s {
            PyShard::Standard(i, n) => (i, n),
            PyShard::RowPosition(i, n) => (i as usize, n as usize),
        })
    }

    #[getter]
    fn row_slice(&self) -> Option<(u64, u64)> {
        self.row_position_slice
    }

    #[getter]
    fn row_ranges(&self) -> Option<Vec<(i64, i64)>> {
        self.row_ranges
            .as_ref()
            .map(|rs| rs.iter().map(|r| (r.from(), r.to())).collect())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.context)
    }
    fn __clear__(&mut self) {
        self.context = None;
    }

    fn __reduce__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let context = self
            .context
            .as_ref()
            .ok_or_else(|| PyTypeError::new_err("Scan has no worker context"))?;
        let shuffle = self.chunk_shuffle.as_ref().map(|c| (&c.seed, c.chunk_size));
        let result = self
            .global_index_result
            .clone()
            .map(PyGlobalIndexResult::new);
        context.bind(py).call_method1(
            "reduce_scan",
            (
                self.row_ranges(),
                result,
                shuffle,
                self.shard()
                    .map(|(i, n)| (i, n, matches!(self.shard, Some(PyShard::RowPosition(..))))),
                self.row_slice(),
            ),
        )
    }

    /// Plan a read. With all_files=True, include level-zero files, pending buckets
    /// and all matching Data Evolution column files. Filters and limits still apply.
    /// This mode requires unrestricted access.
    #[pyo3(signature = (*, all_files=false))]
    fn plan(&self, py: Python<'_>, all_files: bool) -> PyResult<PyPlan> {
        py.detach(|| {
            runtime().block_on(async {
                let plan = match self.incremental_scan {
                    // A batch scan would discard the explicit incremental range.
                    Some(_) if all_files => return Err(PyValueError::new_err(
                        "all_files=True is unsupported for new_incremental_scan(). Use plan() for the selected range",
                    )),
                    Some(incremental) => {
                        self.core_incremental_scan(
                            incremental.start_snapshot_id,
                            incremental.end_snapshot_id,
                            incremental.mode,
                        )?
                        .plan_combined()
                        .await
                    }
                    None if all_files => self.core_scan()?.plan_all().await,
                    None => self.core_scan()?.plan().await,
                }
                .map_err(to_py_err)?;
                PyPlan::capture(&self.table, plan).await.map_err(to_py_err)
            })
        })
    }
}

#[pyclass(name = "ScanStats", module = "pypaimon_rust", frozen)]
pub struct PyScanStats {
    inner: paimon::table::ScanStats,
}

#[pymethods]
impl PyScanStats {
    /// Export the planning counters together, including an unset limit as None.
    fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, &self.inner)?)
    }

    #[getter]
    fn base_manifest_files(&self) -> usize {
        self.inner.base_manifest_files
    }
    #[getter]
    fn delta_manifest_files(&self) -> usize {
        self.inner.delta_manifest_files
    }
    #[getter]
    fn manifest_files_before_partition_pruning(&self) -> usize {
        self.inner.manifest_files_before_partition_pruning
    }
    #[getter]
    fn manifest_files_after_partition_pruning(&self) -> usize {
        self.inner.manifest_files_after_partition_pruning
    }
    #[getter]
    fn manifest_files_pruned_by_row_ranges(&self) -> usize {
        self.inner.manifest_files_pruned_by_row_ranges
    }
    #[getter]
    fn manifest_entries_read(&self) -> usize {
        self.inner.manifest_entries_read
    }
    #[getter]
    fn manifest_entries_pruned_by_bucket(&self) -> usize {
        self.inner.manifest_entries_pruned_by_bucket
    }
    #[getter]
    fn manifest_entries_pruned_by_partition(&self) -> usize {
        self.inner.manifest_entries_pruned_by_partition
    }
    #[getter]
    fn manifest_entries_after_entry_pruning(&self) -> usize {
        self.inner.manifest_entries_after_entry_pruning
    }
    #[getter]
    fn manifest_entries_pruned_by_level(&self) -> usize {
        self.inner.manifest_entries_pruned_by_level
    }
    #[getter]
    fn manifest_entries_pruned_by_row_ranges(&self) -> usize {
        self.inner.manifest_entries_pruned_by_row_ranges
    }
    #[getter]
    fn manifest_entries_pruned_by_data_stats(&self) -> usize {
        self.inner.manifest_entries_pruned_by_data_stats
    }
    #[getter]
    fn manifest_entries_after_manifest_filters(&self) -> usize {
        self.inner.manifest_entries_after_manifest_filters
    }
    #[getter]
    fn manifest_entries_after_merge(&self) -> usize {
        self.inner.manifest_entries_after_merge
    }
    #[getter]
    fn manifest_entries_pruned_by_cross_schema_stats(&self) -> usize {
        self.inner.manifest_entries_pruned_by_cross_schema_stats
    }
    #[getter]
    fn manifest_entries_after_cross_schema_stats(&self) -> usize {
        self.inner.manifest_entries_after_cross_schema_stats
    }
    #[getter]
    fn data_evolution_groups_before_stats(&self) -> usize {
        self.inner.data_evolution_groups_before_stats
    }
    #[getter]
    fn data_evolution_groups_pruned_by_stats(&self) -> usize {
        self.inner.data_evolution_groups_pruned_by_stats
    }
    #[getter]
    fn data_evolution_groups_pruned_by_row_ranges(&self) -> usize {
        self.inner.data_evolution_groups_pruned_by_row_ranges
    }
    #[getter]
    fn split_candidates_built(&self) -> usize {
        self.inner.split_candidates_built
    }
    #[getter]
    fn limit_early_stopped(&self) -> bool {
        self.inner.limit_early_stopped
    }
    #[getter]
    fn splits_before_limit(&self) -> usize {
        self.inner.splits_before_limit
    }
    #[getter]
    fn splits_after_limit(&self) -> usize {
        self.inner.splits_after_limit
    }
    #[getter]
    fn final_splits(&self) -> usize {
        self.inner.final_splits
    }
    #[getter]
    fn final_files(&self) -> usize {
        self.inner.final_files
    }
    #[getter]
    fn planned_data_file_bytes(&self) -> u64 {
        self.inner.planned_data_file_bytes
    }
    #[getter]
    fn limit(&self) -> Option<usize> {
        self.inner.limit
    }
}

#[pyclass(name = "TableRead", module = "pypaimon_rust")]
pub struct PyTableRead {
    context: Option<Py<PyAny>>,
    columns: Option<Vec<(String, Vec<String>)>>,
    raw_projection: Mutex<Option<paimon::table::internal::RawFileProjection>>,
    full_scan: bool,
    snapshot: Option<ReadSnapshot>,
    update_read: bool,
    table: Arc<Table>,
    projection: Option<Vec<String>>,
    read_type: Option<Vec<DataField>>,
    limit: Option<usize>,
    filter: Option<Predicate>,
    case_sensitive: bool,
    blob_parallelism: Option<usize>,
    include_row_kind: bool,
}

const DEFAULT_DESCRIPTOR_SPLIT_PARALLELISM: usize = 64;
const DEFAULT_BLOB_SPLIT_PARALLELISM: usize = 32;

#[derive(Debug, PartialEq, Eq)]
struct SplitPolicy {
    workers: usize,
    budget_strings: bool,
}

fn default_split_policy(
    read: &TableRead<'_>,
    splits: &[DataSplit],
    filtered: bool,
    limit: Option<usize>,
) -> SplitPolicy {
    let serial = SplitPolicy {
        workers: 1,
        budget_strings: false,
    };
    if limit.is_some() || splits.len() <= 1 {
        return serial;
    }
    // RowIdReadIndex and index lookups can restrict rows directly on the
    // splits, without a residual predicate. Keep full and mixed scans serial.
    if !filtered
        && !splits
            .iter()
            .all(|split| split.row_ranges().is_some_and(|ranges| !ranges.is_empty()))
    {
        return serial;
    }
    let cap = match blob_read_layout(read, splits) {
        BlobReadLayout::Descriptors => DEFAULT_DESCRIPTOR_SPLIT_PARALLELISM,
        BlobReadLayout::ViewDescriptors | BlobReadLayout::Budgeted => {
            DEFAULT_BLOB_SPLIT_PARALLELISM
        }
        BlobReadLayout::NoBlob | BlobReadLayout::Unknown => return serial,
    };
    let budget_strings = match split_output_requirements(read, splits) {
        SplitOutputRequirements::Unbudgeted => return serial,
        SplitOutputRequirements::Strings => true,
        SplitOutputRequirements::FixedWidth => false,
    };
    SplitPolicy {
        workers: splits.len().min(cap),
        budget_strings,
    }
}

impl PyTableRead {
    fn builder<'a>(&self, table: &'a Table) -> PyResult<paimon::table::ReadBuilder<'a>> {
        let mut builder = table.new_read_builder();
        if self.update_read {
            builder.for_update();
        }
        if self.full_scan {
            builder.with_full_scan();
        }
        if let Some(head) = &self.snapshot {
            builder.with_snapshot(head.clone());
        }
        apply_read_config(
            &mut builder,
            PyReadProjection {
                columns: &self.projection,
                read_type: &self.read_type,
            },
            self.limit,
            &self.filter,
            self.case_sensitive,
        )?;
        if let Some(blob_parallelism) = self.blob_parallelism {
            builder
                .with_blob_parallelism(blob_parallelism)
                .map_err(to_py_err)?;
        }
        Ok(builder)
    }

    fn read_parallelism(&self, explicit: Option<usize>) -> PyResult<Option<usize>> {
        if explicit.is_some() {
            return Ok(explicit);
        }
        self.table
            .schema()
            .core_options()
            .read_parallelism()
            .map_err(to_py_err)
    }

    fn configured_read(&self) -> PyResult<TableRead<'_>> {
        self.builder(&self.table)?.new_read().map_err(to_py_err)
    }

    fn read_stream(
        &self,
        py: Python<'_>,
        splits: &Bound<'_, PyAny>,
        parallelism: Option<usize>,
        ordered: bool,
        blob_parallelism: Option<usize>,
        include_row_kind: Option<bool>,
    ) -> PyResult<(SchemaRef, ArrowRecordBatchStream)> {
        let plan;
        let owned;
        let splits = if let Ok(value) = splits.cast::<PyPlan>() {
            plan = value.try_borrow()?;
            plan.inner.splits()
        } else {
            owned = extract_splits(splits)?;
            owned.as_slice()
        };
        self.read_splits(
            py,
            self.configured_read()?.with_ordered(ordered),
            splits,
            parallelism,
            blob_parallelism,
            include_row_kind,
        )
    }

    fn read_splits(
        &self,
        py: Python<'_>,
        mut read: TableRead<'_>,
        splits: &[DataSplit],
        parallelism: Option<usize>,
        blob_parallelism: Option<usize>,
        include_row_kind: Option<bool>,
    ) -> PyResult<(SchemaRef, ArrowRecordBatchStream)> {
        py.detach(|| {
            if let Some(workers) = blob_parallelism {
                read = read.with_blob_parallelism(workers).map_err(to_py_err)?;
            }
            let parallelism = self.read_parallelism(parallelism)?;
            let (read, parallelism) = if let Some(workers) = parallelism {
                (read, workers)
            } else {
                let policy = default_split_policy(&read, splits, self.filter.is_some(), self.limit);
                let read = if policy.budget_strings {
                    read.with_split_output_budget()
                } else {
                    read
                };
                (read, policy.workers)
            };
            let read = read.with_parallelism(parallelism).map_err(to_py_err)?;
            let splits = runtime()
                .block_on(read.authorize_splits(splits))
                .map_err(to_py_err)?;
            paimon::table::internal::read_arrow(
                &read,
                &splits,
                include_row_kind.unwrap_or(self.include_row_kind),
            )
            .map_err(to_py_err)
        })
    }
}

fn workers(name: &str, value: Option<isize>) -> PyResult<Option<usize>> {
    match value {
        Some(n) if n < 1 => Err(PyValueError::new_err(format!(
            "{name} must be >= 1, got {n}"
        ))),
        _ => Ok(value.map(|n| n as usize)),
    }
}

fn collect_arrow(py: Python<'_>, reader: PyRecordBatchReader) -> PyResult<Bound<'_, PyAny>> {
    // Consume directly so PyErr stays in PyO3. PyArrow can poll a C stream
    // without the GIL, where formatting a Python exception is unsafe.
    let schema = reader.schema.to_pyarrow(py)?;
    let batches = pyo3::types::PyList::empty(py);
    while let Some(batch) = reader.next_batch(py)? {
        batches.append(batch)?;
    }
    py.import("pyarrow")?
        .getattr("Table")?
        .call_method1("from_batches", (batches, schema))
}

impl PyTableRead {
    fn options<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.context
            .as_ref()
            .map(|c| c.bind(py).clone())
            .ok_or_else(|| PyTypeError::new_err("This operation requires a Python table context"))
    }

    fn project_output(&self, reader: &mut PyRecordBatchReader, internal: bool) -> PyResult<()> {
        let kind = if internal {
            Some("rowkind")
        } else if self.include_row_kind {
            Some("_row_kind")
        } else {
            None
        };
        reader.apply_projection(self.columns.clone(), kind)
    }

    fn batches(
        &self,
        py: Python<'_>,
        splits: &Bound<'_, PyAny>,
        parallelism: Option<isize>,
        blob_parallelism: Option<isize>,
        ordered: bool,
        internal: bool,
    ) -> PyResult<PyRecordBatchReader> {
        let workers_count = workers("parallelism", parallelism)?;
        let blob_workers = workers("blob_parallelism", blob_parallelism)?;
        let adapted;
        let splits = match &self.context {
            Some(context) if !splits.is_instance_of::<PyPlan>() => {
                adapted = context.bind(py).call_method1("read_splits", (splits,))?;
                &adapted
            }
            _ => splits,
        };
        let mut reader = self.read_arrow(
            py,
            splits,
            workers_count,
            ordered,
            blob_workers,
            Some(internal || self.include_row_kind),
        )?;
        self.project_output(&mut reader, internal)?;
        Ok(reader)
    }
}

#[pymethods]
impl PyTableRead {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.context)
    }
    fn __clear__(&mut self) {
        self.context = None;
    }

    fn __reduce__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.options(py)?.call_method0("reduce_read")
    }

    #[getter]
    fn limit(&self) -> Option<usize> {
        self.limit
    }
    #[getter]
    fn include_row_kind(&self) -> bool {
        self.include_row_kind
    }
    #[getter]
    fn update_read(&self) -> bool {
        self.update_read
    }

    #[getter]
    fn table<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.options(py)?.getattr("table")
    }
    #[getter]
    fn predicate<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.options(py)?.getattr("predicate")
    }
    #[getter]
    fn read_type<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.options(py)?.getattr("read_type")
    }
    #[getter]
    fn output_projection<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.options(py)?.getattr("output_projection")
    }

    /// Stream batches in readiness order, without collecting the plan.
    #[pyo3(signature = (splits, blob_parallelism=None, parallelism=None))]
    fn to_arrow_batch_reader<'py>(
        &self,
        py: Python<'py>,
        splits: &Bound<'py, PyAny>,
        blob_parallelism: Option<isize>,
        parallelism: Option<isize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let reader = self.batches(py, splits, parallelism, blob_parallelism, false, false)?;
        py.import("pyarrow")?
            .getattr("RecordBatchReader")?
            .call_method1("from_stream", (reader,))
    }

    #[pyo3(signature = (splits, blob_parallelism=None, parallelism=None))]
    fn _to_managed_arrow_batch_reader<'py>(
        &self,
        py: Python<'py>,
        splits: &Bound<'py, PyAny>,
        blob_parallelism: Option<isize>,
        parallelism: Option<isize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.to_arrow_batch_reader(py, splits, blob_parallelism, parallelism)
    }

    /// Materialize a plan or a split list in the supplied order.
    #[pyo3(signature = (splits, parallelism=None, blob_parallelism=None))]
    fn to_arrow<'py>(
        &self,
        py: Python<'py>,
        splits: &Bound<'py, PyAny>,
        parallelism: Option<isize>,
        blob_parallelism: Option<isize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let reader = self.batches(py, splits, parallelism, blob_parallelism, true, false)?;
        collect_arrow(py, reader)
    }

    #[pyo3(signature = (splits, parallelism=None))]
    fn to_pandas<'py>(
        &self,
        py: Python<'py>,
        splits: &Bound<'py, PyAny>,
        parallelism: Option<isize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        self.to_arrow(py, splits, parallelism, None)?
            .call_method0("to_pandas")
    }

    #[pyo3(signature = (splits, table_name, connection=None, parallelism=None))]
    fn to_duckdb<'py>(
        &self,
        py: Python<'py>,
        splits: &Bound<'py, PyAny>,
        table_name: &str,
        connection: Option<Bound<'py, PyAny>>,
        parallelism: Option<isize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let connection = match connection {
            Some(connection) => connection,
            None => py.import("duckdb")?.call_method0("connect")?,
        };
        connection.call_method1(
            "register",
            (table_name, self.to_arrow(py, splits, parallelism, None)?),
        )?;
        Ok(connection)
    }

    /// Iterate lazily, retaining the physical row kind for row adapters.
    #[pyo3(signature = (splits, *, parallelism=1))]
    fn to_iterator<'py>(
        slf: &Bound<'py, Self>,
        splits: &Bound<'py, PyAny>,
        parallelism: isize,
    ) -> PyResult<Bound<'py, PyAny>> {
        let py = slf.py();
        let options = slf.try_borrow()?.context.as_ref().map(|c| c.clone_ref(py));
        py.import("pypaimon_rust.reading")?
            .call_method1("rows", (slf, splits, parallelism, options))
    }

    fn _row_batches(
        &self,
        py: Python<'_>,
        splits: &Bound<'_, PyAny>,
        parallelism: isize,
    ) -> PyResult<PyRecordBatchReader> {
        self.batches(
            py,
            splits,
            Some(parallelism),
            Some(1),
            true,
            self.context.is_some(),
        )
    }

    fn _output_arrow_schema<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.options(py)?.call_method0("output_schema")
    }

    #[pyo3(signature = (plan, row_ids, *, blob_parallelism=None))]
    fn _read_row_ids<'py>(
        &self,
        py: Python<'py>,
        plan: &PyPlan,
        row_ids: &Bound<'py, PyAny>,
        blob_parallelism: Option<isize>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let workers = workers("blob_parallelism", blob_parallelism)?;
        let ids = self.options(py)?.call_method1("row_ids", (row_ids,))?;
        let mut reader = self.read_row_ids(py, plan, &ids, None, workers)?;
        self.project_output(&mut reader, false)?;
        collect_arrow(py, reader)
    }

    /// Build a dataset with the caller's Torch adapter, passing this reader unchanged.
    #[pyo3(signature = (splits, *args, **kwargs))]
    fn to_torch<'py>(
        slf: &Bound<'py, Self>,
        splits: &Bound<'py, PyAny>,
        args: &Bound<'py, pyo3::types::PyTuple>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let context = slf.try_borrow()?.options(slf.py())?;
        let args = pyo3::types::PyTuple::new(
            slf.py(),
            [slf.as_any().clone(), splits.clone()]
                .into_iter()
                .chain(args.iter())
                .collect::<Vec<_>>(),
        )?;
        context.call_method("torch", args, kwargs)
    }

    #[pyo3(signature = (splits, **kwargs))]
    fn to_ray<'py>(
        slf: &Bound<'py, Self>,
        splits: &Bound<'py, PyAny>,
        kwargs: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        slf.try_borrow()?
            .options(slf.py())?
            .call_method("ray", (slf, splits), kwargs)
    }

    /// Complete files for an external reader that binds columns by name.
    /// Cache schema compatibility for this projection, never the split decision.
    fn raw_files(&self, split: &PySplit) -> PyResult<Option<Vec<PySplitFile>>> {
        if self.include_row_kind
            || self.update_read
            || self.filter.is_some()
            || self.limit.is_some()
        {
            return Ok(None);
        }
        let mut cached = self
            .raw_projection
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let projection = match cached.as_mut() {
            Some(projection) => projection,
            None => cached.insert(paimon::table::internal::RawFileProjection::new(
                self.table.schema(),
                self.configured_read()?.read_type(),
            )),
        };
        Ok(projection.files(&split.inner).map(|files| {
            files
                .into_iter()
                .map(|file| split.split_file(file))
                .collect()
        }))
    }

    /// Read projected scalars and dictionary-encoded managed BLOB locations in index order.
    fn preload_blob_descriptors(
        &self,
        py: Python<'_>,
        index: &PyRowIdReadIndex,
        max_bytes: usize,
    ) -> PyResult<Py<PyAny>> {
        blob_descriptors::preload(py, self, &index.inner, max_bytes)
    }

    /// Gather a preselected plan in request order. Repeated IDs share the physical read.
    #[pyo3(signature = (plan, row_ids, *, parallelism=None, blob_parallelism=None))]
    fn read_row_ids(
        &self,
        py: Python<'_>,
        plan: &PyPlan,
        row_ids: &Bound<'_, PyAny>,
        parallelism: Option<usize>,
        blob_parallelism: Option<usize>,
    ) -> PyResult<PyRecordBatchReader> {
        let requested = row_id_array(row_ids)?;
        if requested.null_count() != 0 {
            return Err(PyValueError::new_err("Row IDs cannot contain nulls"));
        }
        let splits = if requested.is_empty() {
            &[][..]
        } else {
            plan.inner.splits()
        };
        use paimon::spec::{BigIntType, ROW_ID_FIELD_ID, ROW_ID_FIELD_NAME};

        // Keep the caller's physical projection (including nested read types) intact.
        // Only the gather needs an ID when the caller did not select it.
        let mut builder = self.builder(&self.table)?;
        let mut read = builder.new_read().map_err(to_py_err)?;
        // The DE reader projects system columns by name, including explicit read types.
        let hidden = !read
            .read_type()
            .iter()
            .any(|f| f.name() == ROW_ID_FIELD_NAME);
        if hidden {
            let mut fields = read.read_type().to_vec();
            fields.push(DataField::new(
                ROW_ID_FIELD_ID,
                ROW_ID_FIELD_NAME.to_owned(),
                DataType::BigInt(BigIntType::new()),
            ));
            read = builder
                .with_read_type(fields)
                .new_read()
                .map_err(to_py_err)?;
        }
        let (mut schema, stream) = self.read_splits(
            py,
            read.with_ordered(true),
            splits,
            parallelism,
            blob_parallelism,
            None,
        )?;
        let column = schema
            .index_of(ROW_ID_FIELD_NAME)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        if hidden {
            let mut output = schema.as_ref().clone();
            output.fields = output
                .fields
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != column)
                .map(|(_, field)| field.clone())
                .collect();
            schema = Arc::new(output);
        }
        let batches = py.detach(|| -> PyResult<Vec<RecordBatch>> {
            let input = runtime()
                .block_on(stream.try_collect::<Vec<_>>())
                .map_err(to_py_err)?;
            let ids = input
                .iter()
                .map(|data| {
                    data.column(column)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| PyValueError::new_err("Expected int64 _ROW_ID"))
                })
                .collect::<PyResult<Vec<_>>>()?;
            let indices = row_id_positions(
                &requested,
                ids.iter().enumerate().flat_map(|(batch, ids)| {
                    ids.iter()
                        .enumerate()
                        .map(move |(row, id)| (id, (batch, row)))
                }),
            )?;
            let mut out = Vec::new();
            if !indices.is_empty() {
                crate::batch_shuffle::gather(
                    &input.iter().collect::<Vec<_>>(),
                    &indices,
                    &mut out,
                    None,
                )
                .map_err(|err| PyValueError::new_err(err.to_string()))?;
            }
            if hidden {
                for batch in &mut out {
                    batch.remove_column(column);
                }
            }
            Ok(out)
        })?;
        Ok(PyRecordBatchReader::from_py_stream(
            schema,
            Box::pin(futures::stream::iter(batches.into_iter().map(Ok))),
        ))
    }

    /// Read each plan in input order with a separate limit and output stream.
    #[pyo3(signature = (plans, *, parallelism = None))]
    fn read_plans(
        &self,
        py: Python<'_>,
        plans: Vec<PyRef<'_, PyPlan>>,
        parallelism: Option<usize>,
    ) -> PyResult<Vec<PyRecordBatchReader>> {
        let plans: Vec<_> = plans.iter().map(|plan| &plan.inner).collect();
        let streams = py.detach(|| {
            let mut read = self.configured_read()?.with_ordered(true);
            if let Some(workers) = self.read_parallelism(parallelism)? {
                read = read.with_parallelism(workers).map_err(to_py_err)?;
            }
            runtime()
                .block_on(paimon::table::internal::read_plans(
                    read,
                    &plans,
                    self.include_row_kind,
                ))
                .map_err(to_py_err)
        })?;
        Ok(streams
            .into_iter()
            .map(PyRecordBatchReader::from_stream)
            .collect())
    }

    /// Stream PyArrow RecordBatches with a shared row limit.
    ///
    /// By default, Data Evolution BLOB batch reads without a limit can run in
    /// parallel when a filter is set or every split has a row selection.
    /// Set parallelism to a positive worker count to override.
    /// Ready groups return first. Set ordered=True to preserve split order
    /// and disable background Parquet prefetch. close() cancels pending reads.
    #[pyo3(signature = (splits, *, parallelism=None, ordered=false, blob_parallelism=None, include_row_kind=None))]
    fn read_arrow(
        &self,
        py: Python<'_>,
        splits: &Bound<'_, PyAny>,
        parallelism: Option<usize>,
        ordered: bool,
        blob_parallelism: Option<usize>,
        include_row_kind: Option<bool>,
    ) -> PyResult<PyRecordBatchReader> {
        Ok(PyRecordBatchReader::from_stream(self.read_stream(
            py,
            splits,
            parallelism,
            ordered,
            blob_parallelism,
            include_row_kind,
        )?))
    }

    /// Collect read_arrow() batches into a list.
    #[pyo3(signature = (splits, *, parallelism = None, ordered = false))]
    fn read(
        &self,
        py: Python<'_>,
        splits: &Bound<'_, PyAny>,
        parallelism: Option<usize>,
        ordered: bool,
    ) -> PyResult<Vec<Py<PyAny>>> {
        let (_, stream) = self.read_stream(py, splits, parallelism, ordered, None, None)?;
        let rt = runtime();
        let batches = py.detach(|| {
            rt.block_on(stream.try_collect::<Vec<_>>())
                .map_err(to_py_err)
        })?;
        batches
            .iter()
            .map(|batch| Ok(batch.to_pyarrow(py)?.unbind()))
            .collect()
    }
}

#[pyclass(name = "RecordBatchReader", module = "pypaimon_rust")]
pub struct PyRecordBatchReader {
    schema: SchemaRef,
    stream: Mutex<Option<BoxStream<'static, PyResult<RecordBatch>>>>,
    closed: Arc<AtomicBool>,
    close_notify: Arc<Notify>,
}

impl PyRecordBatchReader {
    pub(crate) fn from_stream((schema, stream): (SchemaRef, ArrowRecordBatchStream)) -> Self {
        Self::from_py_stream(schema, Box::pin(stream.map_err(to_py_err)))
    }

    pub(crate) fn from_py_stream(
        schema: SchemaRef,
        stream: BoxStream<'static, PyResult<RecordBatch>>,
    ) -> Self {
        Self {
            schema,
            stream: Mutex::new(Some(stream)),
            closed: Arc::new(AtomicBool::new(false)),
            close_notify: Arc::new(Notify::new()),
        }
    }

    fn apply_projection(
        &mut self,
        columns: Option<Vec<(String, Vec<String>)>>,
        row_kind_name: Option<&str>,
    ) -> PyResult<()> {
        if row_kind_name.is_some()
            && self
                .schema
                .fields()
                .first()
                .is_none_or(|field| field.name() != "rowkind")
        {
            return Err(PyValueError::new_err("Expected a leading rowkind column"));
        }
        if let Some(mut columns) = columns {
            if let Some(name) = row_kind_name {
                columns.insert(0, (name.to_owned(), vec!["rowkind".to_owned()]));
            }
            return self.project_columns(columns);
        }
        if let Some(name) = row_kind_name.filter(|name| *name != "rowkind") {
            let mut names: Vec<_> = self
                .schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            names[0] = name.to_owned();
            self.rename_by_position(names)?;
        }
        Ok(())
    }

    fn rename_by_position(&mut self, names: Vec<String>) -> PyResult<()> {
        use arrow::datatypes::Schema;
        use arrow::record_batch::RecordBatchOptions;

        if names.len() != self.schema.fields().len() {
            return Err(PyValueError::new_err("Expected one name per output column"));
        }
        let fields: Vec<_> = self
            .schema
            .fields()
            .iter()
            .zip(names)
            .map(|(field, name)| field.as_ref().clone().with_name(name))
            .collect();
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            self.schema.metadata().clone(),
        ));
        self.map_batches(schema, |batch, output| {
            let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
            RecordBatch::try_new_with_options(output.clone(), batch.columns().to_vec(), &options)
                .map_err(|err| PyValueError::new_err(err.to_string()))
        })
    }

    pub(crate) fn project_columns(&mut self, columns: Vec<(String, Vec<String>)>) -> PyResult<()> {
        let error = |err| PyValueError::new_err(format!("Cannot project read output: {err}"));
        let schema = project_schema(&self.schema, &columns).map_err(error)?;
        self.map_batches(schema, move |batch, output| {
            project_batch(&batch, &columns, output).map_err(error)
        })
    }

    fn map_batches(
        &mut self,
        schema: SchemaRef,
        transform: impl Fn(RecordBatch, &SchemaRef) -> PyResult<RecordBatch> + Send + 'static,
    ) -> PyResult<()> {
        let stream = self
            .stream
            .get_mut()
            .map_err(|_| PyRuntimeError::new_err("native record batch reader lock poisoned"))?;
        let source = stream
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Reader is closed"))?;
        let output = schema.clone();
        *stream = Some(Box::pin(source.and_then(move |batch| {
            futures::future::ready(transform(batch, &output))
        })));
        self.schema = schema;
        Ok(())
    }

    fn next_record_batch(&self) -> PyResult<Option<RecordBatch>> {
        let mut stream = self
            .stream
            .lock()
            .map_err(|_| PyRuntimeError::new_err("native record batch reader lock poisoned"))?;
        if self.closed.load(Ordering::Acquire) {
            stream.take();
            return Ok(None);
        }
        let result = match stream.as_mut() {
            Some(stream) => runtime().block_on(async {
                tokio::select! {
                    biased;
                    _ = self.close_notify.notified() => Ok(None),
                    batch = stream.try_next() => batch,
                }
            }),
            None => Ok(None),
        };
        if self.closed.load(Ordering::Acquire) || !matches!(result, Ok(Some(_))) {
            stream.take();
        }
        result
    }

    fn next_batch(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let batch = py.detach(|| self.next_record_batch())?;
        batch
            .map(|batch| Ok(batch.to_pyarrow(py)?.unbind()))
            .transpose()
    }

    fn close_reader(&self) {
        self.closed.store(true, Ordering::Release);
        // notify_one retains a permit if the read has not started polling.
        self.close_notify.notify_one();
        if let Ok(mut stream) = self.stream.try_lock() {
            stream.take();
        }
    }
}

#[pymethods]
impl PyRecordBatchReader {
    /// Transfer the remaining stream to Arrow. The original handle keeps
    /// cancellation rights so close() can interrupt an in-flight C stream read.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &mut self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, pyo3::types::PyCapsule>> {
        use arrow::ffi_stream::FFI_ArrowArrayStream;
        use arrow::record_batch::RecordBatchIterator;
        if requested_schema.is_some() {
            return Err(pyo3::exceptions::PyNotImplementedError::new_err(
                "Project the reader before exporting the Arrow stream",
            ));
        }
        let stream = self
            .stream
            .get_mut()
            .map_err(|_| PyRuntimeError::new_err("native record batch reader lock poisoned"))?
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("Reader is closed or already exported"))?;
        let reader = Self {
            schema: self.schema.clone(),
            stream: Mutex::new(Some(stream)),
            closed: self.closed.clone(),
            close_notify: self.close_notify.clone(),
        };
        let batches = std::iter::from_fn(move || {
            reader.next_record_batch().transpose().map(|batch| {
                batch.map_err(|err| arrow::error::ArrowError::ExternalError(Box::new(err)))
            })
        });
        let reader = RecordBatchIterator::new(batches, self.schema.clone());
        pyo3::types::PyCapsule::new_with_value(
            py,
            FFI_ArrowArrayStream::new(Box::new(reader)),
            c"arrow_array_stream",
        )
    }

    /// Project the remaining batches. Ordered (alias, path) pairs preserve
    /// duplicate columns. A leading row kind is kept outside the projection.
    #[pyo3(signature = (columns, *, row_kind_name=None))]
    fn project<'py>(
        mut slf: PyRefMut<'py, Self>,
        columns: &Bound<'_, PyAny>,
        row_kind_name: Option<String>,
    ) -> PyResult<PyRefMut<'py, Self>> {
        let columns = if columns.is_none() {
            None
        } else {
            Some(projection_columns(columns)?)
        };
        slf.apply_projection(columns, row_kind_name.as_deref())?;
        Ok(slf)
    }

    /// Rename fields by position so duplicate projections stay unambiguous.
    fn rename_columns(
        mut slf: PyRefMut<'_, Self>,
        names: Vec<String>,
    ) -> PyResult<PyRefMut<'_, Self>> {
        slf.rename_by_position(names)?;
        Ok(slf)
    }

    /// Output schema, available even for an empty stream.
    #[getter]
    fn schema(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(self.schema.to_pyarrow(py)?.unbind())
    }

    fn read_next_batch(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.next_batch(py)
    }

    /// Stop an in-flight read and release the underlying stream. Idempotent.
    fn close(&self) {
        self.close_reader();
    }

    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        self.next_batch(py)
    }
}

#[pyclass(name = "Plan", module = "pypaimon_rust")]
pub struct PyPlan {
    pub(crate) inner: paimon::table::Plan,
    // Driver-side schema and authorization context. Only the plan is sent to workers.
    table: Option<Arc<Table>>,
}

impl PyPlan {
    async fn capture(table: &Arc<Table>, mut plan: paimon::table::Plan) -> paimon::Result<Self> {
        paimon::table::internal::capture_plan(table, &mut plan).await?;
        Ok(Self {
            inner: plan,
            table: Some(Arc::clone(table)),
        })
    }

    fn derived(&self, inner: paimon::table::Plan) -> Self {
        Self {
            inner,
            table: self.table.clone(),
        }
    }
}

impl From<paimon::table::Plan> for PyPlan {
    fn from(inner: paimon::table::Plan) -> Self {
        Self { inner, table: None }
    }
}

#[pymethods]
impl PyPlan {
    /// Restore captured planning metadata using typed splits. Execution
    /// authorizes the transported plan independently.
    #[new]
    #[pyo3(signature = (snapshot_id, splits))]
    fn new(snapshot_id: Option<i64>, splits: &Bound<'_, PyAny>) -> PyResult<Self> {
        let splits = splits
            .try_iter()?
            .map(|split| Ok(split?.extract::<PyRef<'_, PySplit>>()?.inner.clone()))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(paimon::table::Plan::from_splits(snapshot_id, splits).into())
    }

    /// Keep the complete native selections and scan counters in one opaque pickle payload.
    fn __reduce__(slf: &Bound<'_, Self>) -> PyResult<(Py<PyAny>, (Py<PyBytes>,))> {
        let py = slf.py();
        let inner = &slf.borrow().inner;
        let bytes = py
            .detach(|| serde_json::to_vec(inner))
            .map_err(|err| PyValueError::new_err(format!("Cannot serialize plan: {err}")))?;
        let restore = slf.get_type().getattr("_restore")?.unbind();
        Ok((restore, (PyBytes::new(py, &bytes).unbind(),)))
    }

    #[staticmethod]
    fn _restore(py: Python<'_>, state: &[u8]) -> PyResult<Self> {
        let inner: paimon::table::Plan = py
            .detach(|| serde_json::from_slice(state))
            .map_err(|err| PyValueError::new_err(format!("Invalid plan: {err}")))?;
        Ok(inner.into())
    }

    /// Snapshot selected by the scan, even when pruning produces no splits.
    /// `None` means no snapshot was selected, including snapshot-free format tables.
    fn snapshot_id(&self) -> Option<i64> {
        self.inner.snapshot_id()
    }

    /// Read view selected during planning, if this plan originated from a scan.
    fn snapshot(&self) -> Option<PySnapshot> {
        self.inner.snapshot().cloned().map(PySnapshot::new)
    }

    fn stats(&self) -> PyScanStats {
        PyScanStats {
            inner: self.inner.stats().clone(),
        }
    }

    /// One typed partition row per split in plan order.
    fn partition_values(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let batch = py
            .detach(|| paimon::table::internal::plan_partition_values(&self.inner))
            .map_err(to_py_err)?;
        batch
            .map(|batch| batch.to_pyarrow(py).map(Bound::unbind))
            .transpose()
    }

    fn splits(&self) -> Vec<PySplit> {
        self.inner
            .splits()
            .iter()
            .cloned()
            .map(|inner| PySplit { inner })
            .collect()
    }

    fn __getitem__<'py>(
        &self,
        py: Python<'py>,
        index: &Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyAny>> {
        use pyo3::types::{PySlice, PySliceMethods};
        let splits = self.inner.splits();
        let len = splits.len() as isize;
        if let Ok(slice) = index.cast::<PySlice>() {
            let indices = slice.indices(len)?;
            let plan = py.detach(|| {
                let items = (0..indices.slicelength)
                    .map(|i| splits[(indices.start + i as isize * indices.step) as usize].clone())
                    .collect();
                self.derived(self.inner.with_splits(items))
            });
            return Ok(Bound::new(py, plan)?.into_any());
        }
        let i = index.extract::<isize>()?;
        let i = if i < 0 { len + i } else { i };
        let split = splits
            .get(i as usize)
            .ok_or_else(|| pyo3::exceptions::PyIndexError::new_err("split index out of range"))?;
        Ok(Bound::new(
            py,
            PySplit {
                inner: split.clone(),
            },
        )?
        .into_any())
    }

    /// Group the existing selection by physical bucket without another scan.
    fn group_by_bucket(&self, py: Python<'_>) -> PyResult<HashMap<i32, Self>> {
        let table = self
            .table
            .as_deref()
            .ok_or_else(|| PyValueError::new_err("group_by_bucket requires a live scan plan"))?;
        py.detach(|| {
            let buckets = runtime()
                .block_on(self.inner.group_by_bucket(table))
                .map_err(to_py_err)?;
            Ok(buckets
                .into_iter()
                .map(|(bucket, part)| (bucket, self.derived(part)))
                .collect())
        })
    }

    fn split_by_size(&self, py: Python<'_>, count: usize) -> PyResult<Vec<Self>> {
        py.detach(|| {
            plan_distribution::split_by_size(&self.inner, count)
                .map(|plans| plans.into_iter().map(|part| self.derived(part)).collect())
        })
    }

    /// Split two live plans into matching half-open ranges on their join keys.
    fn group_by_range(
        &self,
        py: Python<'_>,
        right: &Self,
        left_key: &str,
        right_key: &str,
        count: usize,
    ) -> PyResult<Vec<PyRangeGroup>> {
        range_distribution::group(py, self, right, left_key, right_key, count)
    }

    /// Return the inclusive (min, max) for each split in plan order, or None if unknown.
    fn split_min_max<'py>(&self, py: Python<'py>, column: &str) -> PyResult<PySplitMinMax<'py>> {
        let table = self
            .table
            .as_deref()
            .ok_or_else(|| PyValueError::new_err("split_min_max requires a live scan plan"))?;
        let pairs = py
            .detach(|| {
                runtime().block_on(paimon::table::internal::split_min_max(
                    table,
                    &self.inner,
                    column,
                ))
            })
            .map_err(to_py_err)?;
        pairs
            .into_iter()
            .map(|pair| {
                let Some((lo, hi)) = pair else {
                    return Ok(None);
                };
                Ok(plan_summary::bound_value(py, lo)?.zip(plan_summary::bound_value(py, hi)?))
            })
            .collect()
    }

    /// True if planning actually used a scalar global index.
    fn used_global_index(&self) -> bool {
        self.inner.used_global_index()
    }

    /// Whether any split carries row filters or column masks.
    fn has_query_auth_rules(&self) -> bool {
        self.inner
            .splits()
            .iter()
            .any(|split| split.has_query_auth_rules())
    }

    /// Summarize the current slice without exporting individual splits or files.
    fn summary(&self, py: Python<'_>) -> PyResult<plan_summary::PyPlanSummary> {
        py.detach(|| plan_summary::PyPlanSummary::from_splits(self.inner.splits()))
            .map_err(to_py_err)
    }

    fn estimated_size(&self, py: Python<'_>) -> u64 {
        py.detach(|| {
            self.inner
                .splits()
                .iter()
                .map(plan_distribution::estimated_size)
                .fold(0, u64::saturating_add)
        })
    }

    fn merged_row_count(&self, py: Python<'_>) -> Option<i64> {
        py.detach(|| {
            self.inner
                .splits()
                .iter()
                .try_fold(0i64, |sum, s| sum.checked_add(s.merged_row_count()?))
        })
    }

    /// A non-binding limit can be shared across workers without an exact count.
    fn row_count_upper_bound(&self, py: Python<'_>) -> Option<i64> {
        py.detach(|| {
            self.inner.splits().iter().try_fold(0i64, |sum, split| {
                let rows = split.merged_row_count().or_else(|| {
                    // Merging and authorization can discard rows. A missing file
                    // count, on the other hand, cannot be treated as zero.
                    split.row_counts_known().then(|| split.row_count())
                })?;
                sum.checked_add(rows)
            })
        })
    }

    fn file_paths(&self, py: Python<'_>) -> Vec<String> {
        py.detach(|| {
            self.inner
                .splits()
                .iter()
                .flat_map(|s| s.data_files().iter().map(|file| s.data_file_path(file)))
                .collect()
        })
    }

    fn __len__(&self) -> usize {
        self.inner.splits().len()
    }
}

/// Row-tracking routing metadata; constructing it performs no I/O.
#[pyclass(name = "RowIdPlan", module = "pypaimon_rust")]
pub struct PyRowIdPlan {
    pub(crate) inner: Arc<paimon::table::RowIdPlan>,
}

fn row_id_positions<T: Copy>(
    requested: &Int64Array,
    found: impl Iterator<Item = (Option<i64>, T)>,
) -> PyResult<Vec<T>> {
    let mut positions = HashMap::with_capacity(found.size_hint().0);
    for (id, position) in found {
        let id = id.ok_or_else(|| PyRuntimeError::new_err("Null row id in row selection"))?;
        if positions.insert(id, position).is_some() {
            return Err(PyRuntimeError::new_err(format!("Duplicate row id {id}")));
        }
    }
    requested
        .values()
        .iter()
        .map(|id| positions.get(id).copied())
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| {
            let mut seen = std::collections::HashSet::new();
            let missing: Vec<_> = requested
                .values()
                .iter()
                .copied()
                .filter(|id| !positions.contains_key(id) && seen.insert(*id))
                .collect();
            pyo3::exceptions::PyKeyError::new_err(format!("Row IDs not found: {missing:?}"))
        })
}

// Read ranges can extend past either file boundary. Search inputs have
// stricter requirements because they reference actual row IDs.
fn parse_row_ranges(py: Python<'_>, ranges: &Bound<'_, PyAny>) -> PyResult<Vec<RowRange>> {
    let ranges = if ranges.hasattr("num_chunks")? {
        // Routing also accepts narrower integers. Scans require int64,
        // including for a ChunkedArray with no chunks.
        use arrow::datatypes::DataType as ArrowType;
        if ArrowType::from_pyarrow_bound(&ranges.getattr("type")?)? != ArrowType::Int64 {
            return Err(PyTypeError::new_err(
                "Row-ID routing requires an Int64Array",
            ));
        }
        let chunks =
            crate::arrow_input::row_id_chunks(ranges, crate::arrow_input::RowIdInput::Arrow)?;
        py.detach(|| row_id_ranges(&chunks))
    } else if ranges.hasattr("__arrow_c_array__")? {
        let ids = row_id_array(ranges)?;
        if ids.null_count() != 0 {
            return Err(PyValueError::new_err("Row IDs cannot contain nulls"));
        }
        py.detach(|| row_id_ranges(&[ids]))
    } else {
        let pairs = ranges
            .try_iter()?
            .map(|value| {
                let value = value?;
                if value.hasattr("from_")? {
                    Ok((
                        value.getattr("from_")?.extract()?,
                        value.getattr("to")?.extract()?,
                    ))
                } else {
                    let pair = value.extract::<Vec<i64>>()?;
                    match pair.as_slice() {
                        [start, end] => Ok((*start, *end)),
                        _ => Err(PyValueError::new_err("Expected pairs of row IDs")),
                    }
                }
            })
            .collect::<PyResult<Vec<_>>>()?;
        read_row_ranges(pairs)?
    };
    Ok(ranges)
}

pub(crate) fn read_row_ranges(ranges: Vec<(i64, i64)>) -> PyResult<Vec<RowRange>> {
    ranges
        .into_iter()
        .map(|(from, to)| {
            if from > to {
                return Err(PyValueError::new_err(format!(
                    "Invalid range: row range start {from} exceeds end {to}"
                )));
            }
            Ok(RowRange::new(from, to))
        })
        .collect()
}

// Compact dense IDs one chunk at a time. Core merges overlapping and adjacent
// ranges across chunks together with the explicit range input.
fn row_id_ranges(chunks: &[Int64Array]) -> Vec<RowRange> {
    let mut ranges = Vec::new();
    for ids in chunks {
        let mut sorted;
        let mut values: &[i64] = ids.values();
        if !values.is_sorted() {
            sorted = values.to_vec();
            sorted.sort_unstable();
            values = &sorted;
        }
        ranges.extend(
            values
                .chunk_by(|a, b| *b <= a.saturating_add(1))
                .map(|run| RowRange::new(run[0], run[run.len() - 1])),
        );
    }
    ranges
}

fn row_id_array(value: &Bound<'_, PyAny>) -> PyResult<Int64Array> {
    crate::arrow_input::array_from_pyarrow(value)?
        .as_any()
        .downcast_ref::<Int64Array>()
        .cloned()
        .ok_or_else(|| PyTypeError::new_err("Row-ID routing requires an Int64Array"))
}

#[pyclass(name = "RowIdReadIndex", module = "pypaimon_rust", frozen)]
pub struct PyRowIdReadIndex {
    inner: paimon::table::RowIdReadIndex,
}

#[pymethods]
impl PyRowIdReadIndex {
    #[new]
    fn new(py: Python<'_>, splits: &Bound<'_, PyAny>) -> PyResult<Self> {
        let splits = if let Ok(plan) = splits.cast::<PyPlan>() {
            let plan = plan.try_borrow()?;
            let data = plan.inner.splits();
            py.detach(|| data.to_vec())
        } else {
            extract_splits(splits)?
        };
        Ok(Self {
            inner: py.detach(|| paimon::table::RowIdReadIndex::new(splits)),
        })
    }

    // Reuse the plan pickle so worker handoff never creates a Python object per split.
    fn __getnewargs__(&self, py: Python<'_>) -> (PyPlan,) {
        (
            py.detach(|| paimon::table::Plan::new(self.inner.splits().to_vec()))
                .into(),
        )
    }

    fn __contains__(&self, row_id: i64) -> bool {
        self.inner.contains(row_id)
    }

    fn supports_lookup(&self) -> bool {
        self.inner.supports_lookup()
    }

    fn position_count(&self) -> Option<u64> {
        self.inner.position_count()
    }

    /// Return IDs in the Arrow representation used by select.
    fn row_ids_at(&self, py: Python<'_>, positions: Vec<u64>) -> PyResult<Py<PyAny>> {
        let ids = py.detach(|| {
            positions
                .into_iter()
                .map(|i| {
                    self.inner.row_id_at(i).ok_or_else(|| {
                        pyo3::exceptions::PyIndexError::new_err(format!(
                            "No unique row ID at position {i}"
                        ))
                    })
                })
                .collect::<PyResult<Int64Array>>()
        })?;
        ids.to_data().to_pyarrow(py).map(Bound::unbind)
    }

    /// Intersect with the captured ranges, or reject the first missing ID for an exact lookup.
    #[pyo3(signature = (row_ids, *, exact=false))]
    fn select(&self, py: Python<'_>, row_ids: &Bound<'_, PyAny>, exact: bool) -> PyResult<PyPlan> {
        let ids = row_id_array(row_ids)?;
        if ids.null_count() != 0 {
            return Err(PyValueError::new_err("Row IDs cannot contain nulls"));
        }
        let splits = py
            .detach(|| {
                if exact {
                    self.inner.select_exact(ids.values())
                } else {
                    Ok(self.inner.select(ids.values()))
                }
            })
            .map_err(|id| {
                pyo3::exceptions::PyKeyError::new_err(format!("Row ID outside Dataset: {id}"))
            })?;
        Ok(paimon::table::Plan::new(splits).into())
    }
}

#[pymethods]
impl PyRowIdPlan {
    #[new]
    fn new(plan: &PyPlan) -> PyResult<Self> {
        Ok(Self {
            inner: Arc::new(
                paimon::table::internal::row_id_plan_for_scan(plan.inner.clone())
                    .map_err(to_py_err)?,
            ),
        })
    }

    fn snapshot_id(&self) -> Option<i64> {
        self.inner.snapshot_id()
    }

    fn __len__(&self) -> usize {
        self.inner.groups().len()
    }

    fn bucket_count(&self) -> usize {
        self.inner.bucket_count()
    }

    /// Return only the anchors, without cloning any files or split metadata.
    fn first_row_ids(&self) -> Vec<i64> {
        self.inner.groups().iter().map(|group| group.0).collect()
    }

    /// Send a worker its complete groups, including the captured grants.
    fn group_plan(&self, start: usize, end: usize) -> PyResult<PyPlan> {
        let groups = self.inner.groups().get(start..end).ok_or_else(|| {
            pyo3::exceptions::PyIndexError::new_err("Row-ID group range out of bounds")
        })?;
        let splits = groups.iter().map(|group| group.2.clone()).collect();
        Ok(self.inner.plan().with_splits(splits).into())
    }

    /// Return a worker's routing index without the rest of the driver's plan.
    fn for_groups(&self, start: usize, end: usize) -> PyResult<Self> {
        let inner = self.inner.for_groups(start..end).ok_or_else(|| {
            pyo3::exceptions::PyIndexError::new_err("Row-ID group range out of bounds")
        })?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    /// Match a split or its physical identity and return the original captured group.
    #[pyo3(signature = (partition, bucket=None, files=None))]
    fn for_split(
        &self,
        partition: &Bound<'_, PyAny>,
        bucket: Option<i32>,
        files: Option<std::collections::HashSet<String>>,
    ) -> PyResult<Self> {
        let (partition, bucket, files) = match (bucket, files) {
            (Some(bucket), Some(files)) => (partition.extract::<Vec<u8>>()?, bucket, files),
            (None, None) => {
                let split = partition.extract::<PyRef<'_, PySplit>>()?;
                let split = &split.inner;
                let names: std::collections::HashSet<_> = split
                    .data_files()
                    .iter()
                    .map(|file| file.file_name.clone())
                    .collect();
                if names.len() != split.data_files().len() {
                    return Err(PyValueError::new_err(
                        "Split is not a complete captured row-ID group",
                    ));
                }
                (
                    split.partition().to_serialized_bytes(),
                    split.bucket(),
                    names,
                )
            }
            _ => {
                return Err(PyTypeError::new_err(
                    "Expected a split or partition, bucket and files",
                ))
            }
        };
        let mut matches = self
            .inner
            .groups()
            .iter()
            .enumerate()
            .filter(|(_, (_, _, split))| {
                split.bucket() == bucket
                    && split.data_files().len() == files.len()
                    && split
                        .data_files()
                        .iter()
                        .all(|file| files.contains(&file.file_name))
                    && split.partition().to_serialized_bytes() == partition
            });
        match (matches.next(), matches.next()) {
            (Some((index, _)), None) => self.for_group(index),
            _ => Err(PyValueError::new_err(
                "Split is not a complete captured row-ID group",
            )),
        }
    }

    // Plan owns the opaque split serialization, including the captured snapshot ID.
    fn __reduce__(slf: &Bound<'_, Self>) -> (Py<PyAny>, (PyPlan,)) {
        (slf.get_type().unbind().into_any(), (slf.borrow().plan(),))
    }

    fn groups(&self) -> Vec<(i64, i64, PySplit)> {
        self.inner
            .groups()
            .iter()
            .map(|(first, last, split)| {
                (
                    *first,
                    *last,
                    PySplit {
                        inner: split.clone(),
                    },
                )
            })
            .collect()
    }

    /// Look up a file group by the routing key without materializing the split list in Python.
    fn for_first_row_id(&self, first_row_id: i64) -> PyResult<Self> {
        let index = self
            .inner
            .groups()
            .binary_search_by_key(&first_row_id, |group| group.0)
            .map_err(|_| pyo3::exceptions::PyKeyError::new_err(first_row_id))?;
        self.for_group(index)
    }

    fn shard(&self, index: usize, count: usize) -> PyResult<Self> {
        let range = self.inner.shard_range(index, count).map_err(to_py_err)?;
        self.for_groups(range.start, range.end)
    }

    fn for_group(&self, index: usize) -> PyResult<Self> {
        let inner = self.inner.for_group(index).ok_or_else(|| {
            pyo3::exceptions::PyIndexError::new_err("Row-ID group index out of bounds")
        })?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    fn plan(&self) -> PyPlan {
        self.inner.plan().clone().into()
    }

    /// Return the owning file group's first row ID in input order.
    fn route(&self, py: Python<'_>, row_ids: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let row_ids =
            crate::arrow_input::row_id_chunks(row_ids, crate::arrow_input::RowIdInput::Arrow)?;
        let groups = py
            .detach(|| self.inner.route_chunks(&row_ids))
            .map_err(to_py_err)?;
        groups.to_data().to_pyarrow(py).map(Bound::unbind)
    }

    /// Return one routing ID per captured partition/bucket, preserving order.
    fn route_by_bucket(&self, py: Python<'_>, row_ids: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let row_ids =
            crate::arrow_input::row_id_chunks(row_ids, crate::arrow_input::RowIdInput::Arrow)?;
        let groups = py
            .detach(|| self.inner.route_by_bucket_chunks(&row_ids))
            .map_err(to_py_err)?;
        groups.to_data().to_pyarrow(py).map(Bound::unbind)
    }

    /// Select rows for reading while retaining complete groups and their grants.
    fn select(&self, py: Python<'_>, row_ids: &Bound<'_, PyAny>) -> PyResult<PyPlan> {
        let row_ids =
            crate::arrow_input::row_id_chunks(row_ids, crate::arrow_input::RowIdInput::Arrow)?;
        py.detach(|| self.inner.select_chunks(&row_ids))
            .map(Into::into)
            .map_err(to_py_err)
    }
}

/// A physical data file referenced by a split.
#[pyclass(name = "SplitFile", module = "pypaimon_rust", frozen, get_all)]
pub struct PySplitFile {
    file_format: Option<String>,
    path: String,
    file_size: i64,
    row_count: i64,
    schema_id: i64,
}

#[pyclass(name = "Split", module = "pypaimon_rust")]
pub struct PySplit {
    pub(crate) inner: DataSplit,
}

impl PySplit {
    fn to_bytes(&self) -> PyResult<Vec<u8>> {
        serde_json::to_vec(&self.inner)
            .map_err(|e| PyValueError::new_err(format!("failed to serialize split: {e}")))
    }

    fn from_bytes(bytes: &[u8]) -> PyResult<DataSplit> {
        serde_json::from_slice(bytes)
            .map_err(|e| PyValueError::new_err(format!("failed to deserialize split: {e}")))
    }
}

type SplitDeletion = (String, i64, i64, Option<i64>);

/// Query policy captured during planning, as in Java TableQueryAuthResult.
#[pyclass(
    name = "TableQueryAuthResult",
    module = "pypaimon_rust",
    frozen,
    get_all
)]
pub struct PyTableQueryAuthResult {
    filter: Option<Vec<String>>,
    column_masking: Option<std::collections::HashMap<String, String>>,
}

impl From<paimon::api::AuthTableQueryResponse> for PyTableQueryAuthResult {
    fn from(response: paimon::api::AuthTableQueryResponse) -> Self {
        Self {
            filter: response.filter,
            column_masking: response.column_masking,
        }
    }
}

impl PySplit {
    fn split_file(&self, file: &paimon::spec::DataFileMeta) -> PySplitFile {
        PySplitFile {
            file_format: paimon::table::internal::raw_file_format(file).map(str::to_owned),
            path: self.inner.data_file_path(file),
            file_size: file.file_size,
            row_count: file.row_count,
            schema_id: file.schema_id,
        }
    }
}

#[pymethods]
impl PySplit {
    fn snapshot_id(&self) -> i64 {
        self.inner.snapshot_id()
    }
    fn bucket(&self) -> i32 {
        self.inner.bucket()
    }
    fn bucket_path(&self) -> &str {
        self.inner.bucket_path()
    }
    fn total_buckets(&self) -> Option<i32> {
        paimon::table::internal::split_bucket_count(&self.inner)
    }
    fn raw_convertible(&self) -> bool {
        self.inner.raw_convertible()
    }
    fn partition_bytes<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.inner.partition().to_serialized_bytes())
    }
    fn partition_fields<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let fields =
            paimon::table::internal::split_partition_fields(&self.inner).ok_or_else(|| {
                PyValueError::new_err(
                    "Partition fields require the source schema when decoding a split",
                )
            })?;
        Ok(pythonize::pythonize(py, &fields)?)
    }
    fn data_files(&self) -> Vec<crate::commit_callback::PyDataFileMeta> {
        paimon::table::internal::split_data_files(&self.inner)
            .map(|(file, columns)| crate::commit_callback::PyDataFileMeta {
                path: None,
                inner: file.clone(),
                columns,
            })
            .collect()
    }
    fn deletion_files(&self) -> Option<Vec<Option<SplitDeletion>>> {
        self.inner.data_deletion_files().map(|files| {
            files
                .iter()
                .map(|f| {
                    f.as_ref()
                        .map(|f| (f.path().to_owned(), f.offset(), f.length(), f.cardinality()))
                })
                .collect()
        })
    }
    fn row_ranges(&self) -> Option<Vec<(i64, i64)>> {
        self.inner
            .row_ranges()
            .map(|rs| rs.iter().map(|r| (r.from(), r.to())).collect())
    }
    fn scores(&self) -> Option<Vec<f32>> {
        self.inner.scores().map(<[_]>::to_vec)
    }
    fn auth_result(&self) -> PyResult<Option<PyTableQueryAuthResult>> {
        Ok(paimon::table::internal::split_authorization(&self.inner)
            .map_err(to_py_err)?
            .cloned()
            .map(Into::into))
    }

    /// Physical data files in split order, with external paths resolved.
    fn files(&self) -> Vec<PySplitFile> {
        self.inner
            .data_files()
            .iter()
            .map(|file| self.split_file(file))
            .collect()
    }

    /// Physical conversion only. Use TableRead.raw_files to check a projection.
    fn convert_to_raw_files(&self) -> Option<Vec<PySplitFile>> {
        self.inner.convert_to_raw_files().map(|_| self.files())
    }

    /// Sum of known data file sizes in bytes, including whole files for row selections.
    fn total_size(&self) -> u64 {
        self.inner.total_size()
    }

    /// Estimate selected bytes using the same policy as Plan.split_by_size.
    fn estimated_size(&self) -> u64 {
        plan_distribution::estimated_size(&self.inner)
    }

    /// Named partition values in key order, or an empty dict for unpartitioned splits.
    fn partition<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let values = paimon::table::internal::split_partition(&self.inner).ok_or_else(|| {
            PyValueError::new_err("Partition names require the source schema when decoding a split")
        })?;
        let spec = PyDict::new(py);
        for (name, value) in values {
            spec.set_item(name, value)?;
        }
        Ok(spec)
    }

    /// Selected row count for IndexedSplit-compatible row ranges, otherwise
    /// the sum of physical data-file row counts.
    fn row_count(&self) -> i64 {
        self.inner.row_count()
    }

    /// Logical row count when Core can determine it without reading the split.
    fn merged_row_count(&self) -> Option<i64> {
        self.inner.merged_row_count()
    }

    /// Whether the split must be read as physical change events.
    fn is_streaming(&self) -> bool {
        self.inner.is_streaming()
    }

    /// Serialize to Java SplitSerializer v1, using IndexedSplit for row ranges.
    /// Preserves the streaming flag for physical change-event reads.
    #[pyo3(signature = (*, include_scores=true))]
    fn serialize<'py>(
        &self,
        py: Python<'py>,
        include_scores: bool,
    ) -> PyResult<Bound<'py, PyBytes>> {
        let scores = if include_scores {
            self.inner.scores()
        } else {
            None
        };
        let bytes = self
            .inner
            .serialize_split_v1_with_scores(scores)
            .map_err(to_py_err)?;
        Ok(PyBytes::new(py, &bytes))
    }

    /// Reconstruct a native split from the stable, cross-language
    /// `SplitSerializer` v1 wire format.
    ///
    /// This is deliberately separate from the constructor used by pickle:
    /// pickle bytes are an opaque Rust JSON encoding, while this method accepts
    /// Java/Python-compatible DataSplit and IndexedSplit frames, including scores.
    /// Pass the source schema to recover typed partition and file metadata.
    #[staticmethod]
    #[pyo3(signature = (state, *, schema=None))]
    fn deserialize(
        state: &Bound<'_, PyBytes>,
        schema: Option<&crate::schema::PyTableSchema>,
    ) -> PyResult<Self> {
        let mut inner = DataSplit::deserialize_split_v1(state.as_bytes()).map_err(to_py_err)?;
        if let Some(schema) = schema {
            paimon::table::internal::capture_split_schema(
                &schema.inner,
                std::slice::from_mut(&mut inner),
            )
            .map_err(to_py_err)?;
        }
        Ok(Self { inner })
    }

    /// Reduce to `Split(bytes)` for pickle/copy. The bytes are an opaque,
    /// implementation-detail encoding; only same/compatible-version round-trip
    /// is guaranteed.
    fn __reduce__<'py>(
        slf: &Bound<'py, Self>,
        py: Python<'py>,
    ) -> PyResult<(Py<PyAny>, (Py<PyBytes>,))> {
        let bytes = slf.borrow().to_bytes()?;
        let cls = slf.get_type().unbind().into_any();
        Ok((cls, (PyBytes::new(py, &bytes).unbind(),)))
    }

    /// Reconstruct a split from opaque bytes produced by pickling. Direct
    /// construction without those bytes is unsupported; obtain splits from
    /// `ReadBuilder.new_scan().plan()`.
    #[new]
    fn new(state: &Bound<'_, PyBytes>) -> PyResult<Self> {
        Ok(Self {
            inner: Self::from_bytes(state.as_bytes())?,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{mpsc, Arc};
    use std::task::Poll;
    use std::time::Duration;

    use paimon::catalog::Identifier;
    use paimon::io::FileIOBuilder;
    use paimon::spec::{
        ArrayType, BinaryRow, BinaryTableStats, BlobType, DataFileMeta, IntType, MapType, Schema,
        TableSchema, VarCharType,
    };
    use paimon::table::DataSplitBuilder;
    use pyo3::types::PyList;

    use super::*;

    fn policy_table(schema: TableSchema) -> Table {
        Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("db", "test"),
            "memory:/test".into(),
            schema,
            None,
        )
    }

    fn all_columns_parallelism(table: &Table, splits: &[DataSplit], filtered: bool) -> usize {
        let read = table.new_read_builder().new_read().unwrap();
        default_split_policy(&read, splits, filtered, None).workers
    }

    #[test]
    fn ordinary_binary_reads_stay_serial_even_in_descriptor_mode() {
        use paimon::spec::BinaryType;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("data", DataType::Binary(BinaryType::new(8192).unwrap()))
            .build()
            .unwrap();
        let table = policy_table(TableSchema::new(0, &schema));
        let splits = vec![policy_split(vec![policy_file("data.parquet", 1024, None)]); 32];
        assert_eq!(all_columns_parallelism(&table, &splits, true), 1);
        let descriptors =
            table.copy_with_options([("blob-as-descriptor".into(), "true".into())].into());
        assert_eq!(all_columns_parallelism(&descriptors, &splits, true), 1);
    }

    #[test]
    fn automatic_parallelism_uses_the_resolved_projection() {
        use paimon::spec::VarBinaryType;

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "data",
                DataType::VarBinary(VarBinaryType::new(VarBinaryType::MAX_LENGTH).unwrap()),
            )
            .column("caption", DataType::VarChar(VarCharType::string_type()))
            .column(
                "tags",
                DataType::Array(paimon::spec::ArrayType::new(DataType::VarChar(
                    VarCharType::string_type(),
                ))),
            )
            .column("image", DataType::Blob(BlobType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .option("blob-as-descriptor", "true")
            .build()
            .unwrap();
        let table = policy_table(TableSchema::new(0, &schema));
        let splits = vec![policy_split(vec![policy_file("data.parquet", 1024, None)]); 100];
        let workers = |projection: &[&str]| {
            let mut builder = table.new_read_builder();
            builder.with_projection(projection).unwrap();
            let read = builder.new_read().unwrap();
            let policy = default_split_policy(&read, &splits, true, None);
            assert_eq!(
                policy.budget_strings,
                projection.contains(&"caption") || projection.contains(&"tags")
            );
            policy.workers
        };
        assert_eq!(workers(&["id"]), 1);
        assert_eq!(workers(&["data"]), 1);
        assert_eq!(workers(&["data", "image"]), 1);
        assert_eq!(workers(&["id", "image"]), 64);
        assert_eq!(workers(&["caption", "image"]), 64);
        assert_eq!(workers(&["tags", "image"]), 64);
        assert_eq!(all_columns_parallelism(&table, &[], true), 1);
    }

    #[test]
    fn automatic_workers_account_for_filters_collections_and_full_record_decoding() {
        use paimon::spec::PredicateBuilder;

        for descriptors in [true, false] {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("caption", DataType::VarChar(VarCharType::string_type()))
                .column(
                    "samples",
                    DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
                )
                .column("image", DataType::Blob(BlobType::new()))
                .column("region", DataType::VarChar(VarCharType::string_type()))
                .partition_keys(["region"])
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .option("blob-as-descriptor", descriptors.to_string())
                .build()
                .unwrap();
            let table = policy_table(TableSchema::new(0, &schema));
            let policy = |projection: &[&str], filter: &str, file: DataFileMeta| {
                let mut builder = table.new_read_builder();
                builder.with_projection(projection).unwrap();
                builder.with_filter(
                    PredicateBuilder::new(table.schema().fields())
                        .is_not_null(filter)
                        .unwrap(),
                );
                let read = builder.new_read().unwrap();
                let blob = policy_file("image.blob", 1024, Some(&["image"]));
                let split = policy_split(vec![file, blob]);
                default_split_policy(&read, &[split.clone(), split], true, None)
            };
            let narrow = &["id", "image"];
            let parquet = policy_file("data.parquet", 1024, Some(&["id", "caption", "samples"]));
            assert_eq!(
                policy(narrow, "id", parquet.clone()),
                SplitPolicy {
                    workers: 2,
                    budget_strings: false
                }
            );
            assert_eq!(
                policy(narrow, "caption", parquet.clone()),
                SplitPolicy {
                    workers: 2,
                    budget_strings: true
                }
            );
            assert_eq!(
                policy(&["id", "image", "samples"], "id", parquet.clone()).workers,
                1
            );
            assert_eq!(
                policy(&["region", "image"], "id", parquet.clone()),
                SplitPolicy {
                    workers: 2,
                    budget_strings: true
                }
            );
            // Full-record readers decode caption even when only id and image are requested.
            for name in [
                "data.row",
                "data.avro",
                "data.csv",
                "data.csv.gz",
                "data.csv.zst",
                "data.text.gz",
            ] {
                let file = policy_file(name, 1024, Some(&["id", "caption", "samples"]));
                assert_eq!(policy(narrow, "id", file).workers, 1, "{name}");

                let mut external = parquet.clone();
                external.external_path = Some(format!("memory:/{}", name.to_ascii_uppercase()));
                assert_eq!(policy(narrow, "id", external).workers, 1, "{name}");

                let mut sidecar = parquet.clone();
                sidecar.extra_files.push(name.into());
                assert_eq!(policy(narrow, "id", sidecar).workers, 1, "{name}");
            }
        }
    }

    #[test]
    fn mixed_blob_and_unbudgeted_wide_columns_stay_serial() {
        use paimon::spec::{
            EdgeAlgorithm, FloatType, GeographyType, GeometryType, VariantType, VectorType,
        };

        let splits = vec![policy_split(vec![policy_file("image.blob", 1024, Some(&["image"]))]); 3];
        for ty in [
            DataType::Geometry(GeometryType::new("EPSG:4326").unwrap()),
            DataType::Geography(GeographyType::new("OGC:CRS84", EdgeAlgorithm::Karney).unwrap()),
            DataType::Variant(VariantType::new()),
            DataType::Vector(VectorType::new(1536, DataType::Float(FloatType::new())).unwrap()),
            DataType::Array(ArrayType::new(DataType::Variant(VariantType::new()))),
        ] {
            let schema = Schema::builder()
                .column("image", DataType::Blob(BlobType::new()))
                .column("extra", ty)
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap();
            let table = policy_table(TableSchema::new(0, &schema));
            assert_eq!(all_columns_parallelism(&table, &splits, true), 1);
            let descriptors =
                table.copy_with_options([("blob-as-descriptor".into(), "true".into())].into());
            assert_eq!(all_columns_parallelism(&descriptors, &splits, true), 1);
        }
    }

    fn policy_file(name: &str, size: i64, write_cols: Option<&[&str]>) -> DataFileMeta {
        DataFileMeta {
            file_name: name.into(),
            file_size: size,
            row_count: 1,
            min_key: vec![],
            max_key: vec![],
            key_stats: BinaryTableStats::empty(),
            value_stats: BinaryTableStats::empty(),
            min_sequence_number: 0,
            max_sequence_number: 0,
            schema_id: 0,
            level: 0,
            extra_files: vec![],
            creation_time: None,
            delete_row_count: None,
            embedded_index: None,
            file_source: None,
            value_stats_cols: None,
            external_path: None,
            first_row_id: Some(0),
            write_cols: write_cols
                .map(|columns| columns.iter().map(|name| name.to_string()).collect()),
            column_max_sequence_numbers: None,
        }
    }

    fn policy_split(files: Vec<DataFileMeta>) -> DataSplit {
        policy_split_builder(files).build().unwrap()
    }

    fn policy_split_builder(files: Vec<DataFileMeta>) -> DataSplitBuilder {
        DataSplitBuilder::new()
            .with_snapshot(1)
            .with_bucket(0)
            .with_bucket_path("memory:/split".into())
            .with_partition(BinaryRow::new(0))
            .with_data_files(files)
    }

    fn policy_blob_schema() -> TableSchema {
        TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("image", DataType::Blob(BlobType::new()))
                .option("data-evolution.enabled", "true")
                .option("data-evolution.write-cols-optimization.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn streaming_splits_keep_descriptor_and_unresolved_view_reads_serial() {
        let table = policy_table(policy_blob_schema());
        let descriptors =
            table.copy_with_options([("blob-as-descriptor".into(), "true".into())].into());
        let views = table.copy_with_options(
            [
                ("blob-view-field".into(), "image".into()),
                ("blob-view.resolve.enabled".into(), "false".into()),
            ]
            .into(),
        );
        let files = vec![policy_file("data.parquet", 1024, Some(&["image"]))];
        let batch = policy_split(files.clone());
        let streaming = policy_split_builder(files)
            .with_streaming(true)
            .build()
            .unwrap();
        for table in [&descriptors, &views] {
            assert_eq!(
                all_columns_parallelism(table, &[batch.clone(), batch.clone()], true),
                2
            );
            assert_eq!(
                all_columns_parallelism(table, &[batch.clone(), streaming.clone()], true),
                1
            );
        }
    }

    #[test]
    fn row_id_selections_share_the_filtered_blob_worker_policy() {
        let table = policy_table(policy_blob_schema());
        let split = |start, bytes| {
            let mut image = policy_file("image.blob", bytes, Some(&["image"]));
            image.first_row_id = Some(start);
            image.row_count = 10;
            policy_split(vec![image])
        };
        let index = paimon::table::RowIdReadIndex::new(vec![split(0, 1024), split(10, 1024)]);
        let selected = index.select_exact(&[12, 1, 12]).unwrap();
        assert_eq!(all_columns_parallelism(&table, &selected, false), 2);
        assert_eq!(all_columns_parallelism(&table, &selected[..1], false), 1);
        let read = table.new_read_builder().new_read().unwrap();
        assert_eq!(
            default_split_policy(&read, &selected, false, Some(1)).workers,
            1
        );
        let mixed = [selected[0].clone(), index.splits()[1].clone()];
        assert_eq!(all_columns_parallelism(&table, &mixed, false), 1);

        let unknown = paimon::table::RowIdReadIndex::new(vec![split(0, 1024), split(10, 0)]);
        let selected = unknown.select_exact(&[0, 10]).unwrap();
        assert_eq!(all_columns_parallelism(&table, &selected, false), 1);
    }

    #[test]
    fn automatic_blob_workers_require_budget_coverage_of_the_plan() {
        let table = policy_table(policy_blob_schema());
        let parquet = policy_file("data.parquet", 1024, None);
        let blob = policy_file("image.blob", 1024, Some(&["image"]));
        let split = policy_split(vec![parquet.clone(), blob.clone()]);
        let mut splits = vec![split; 100];
        assert_eq!(all_columns_parallelism(&table, &splits, true), 32);
        assert_eq!(all_columns_parallelism(&table, &splits[..20], true), 20);
        assert_eq!(all_columns_parallelism(&table, &splits, false), 1);

        let mut unknown = blob.clone();
        unknown.file_size = 0;
        splits[99] = policy_split(vec![parquet.clone(), unknown]);
        assert_eq!(all_columns_parallelism(&table, &splits, true), 1);

        let mut old_parquet = parquet.clone();
        old_parquet.schema_id = 1;
        splits[99] = policy_split(vec![old_parquet, blob.clone()]);
        assert_eq!(all_columns_parallelism(&table, &splits, true), 1);

        let inline = policy_file("inline.parquet", 1024, Some(&["image"]));
        splits[99] = policy_split(vec![inline, blob]);
        assert_eq!(all_columns_parallelism(&table, &splits, true), 1);

        let descriptors =
            table.copy_with_options([("blob-as-descriptor".into(), "true".into())].into());
        assert_eq!(all_columns_parallelism(&descriptors, &splits, true), 64);
    }

    #[tokio::test]
    async fn filesystem_blob_view_parallelism_depends_on_resolution_and_output() {
        use paimon::catalog::{Catalog, FileSystemCatalog};
        use paimon::{CatalogOptions, Options};

        let mut options = Options::new();
        options.set(CatalogOptions::WAREHOUSE, "memory:/view-parallelism");
        let catalog = FileSystemCatalog::new(options).unwrap();
        catalog
            .create_database("db", false, HashMap::new())
            .await
            .unwrap();
        let id = Identifier::new("db", "views");
        let schema = policy_blob_schema()
            .copy_with_options([("blob-view-field".into(), "image".into())].into());
        catalog
            .create_table(&id, schema.to_schema(), false)
            .await
            .unwrap();
        let table = catalog.get_table(&id).await.unwrap();
        let mut splits =
            vec![policy_split(vec![policy_file("data.parquet", 1024, Some(&["image"]))]); 100];

        // Only the catalog-backed table can fetch upstream payloads.
        assert_eq!(
            all_columns_parallelism(&policy_table(schema), &splits, true),
            64
        );
        assert_eq!(all_columns_parallelism(&table, &splits, true), 1);
        let descriptors =
            table.copy_with_options([("blob-as-descriptor".into(), "true".into())].into());
        assert_eq!(all_columns_parallelism(&descriptors, &splits, true), 32);
        let disabled =
            table.copy_with_options([("blob-view.resolve.enabled".into(), "false".into())].into());
        assert_eq!(all_columns_parallelism(&disabled, &splits, true), 64);

        let format_schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .column("image", DataType::Blob(BlobType::new()))
            .option("type", "format-table")
            .option("blob-view-field", "image")
            .option("blob-view.resolve.enabled", "false")
            .build()
            .unwrap();
        let format = policy_table(TableSchema::new(0, &format_schema));
        assert_eq!(all_columns_parallelism(&format, &splits, true), 1);

        let mut historical = policy_file("inline.parquet", 1024, Some(&["image"]));
        historical.schema_id = table.schema().id() - 1;
        splits[99] = policy_split(vec![historical]);
        assert_eq!(all_columns_parallelism(&disabled, &splits, true), 1);

        let stored_blob = policy_file("old.blob", 1024, Some(&["image"]));
        splits[99] = policy_split(vec![stored_blob]);
        assert_eq!(all_columns_parallelism(&disabled, &splits, true), 1);
    }

    #[test]
    fn packed_video_descriptors_and_old_managed_blobs_use_different_caps() {
        let schema = policy_blob_schema()
            .copy_with_options([("video-frame-field".into(), "image".into())].into());
        let table = policy_table(schema);
        let normal = policy_file("data.parquet", 1024, None);
        let video = policy_file("frames.video", 1024, Some(&["image"]));
        let mut splits = vec![policy_split(vec![normal.clone(), video]); 100];
        assert_eq!(all_columns_parallelism(&table, &splits, true), 64);
        let historical_blob = policy_file("image.blob", 1024, Some(&["image"]));
        splits[99] = policy_split(vec![normal, historical_blob]);
        assert_eq!(all_columns_parallelism(&table, &splits, true), 32);
    }

    #[test]
    fn nested_blob_collections_stay_serial() {
        let blob = DataType::Blob(BlobType::new());
        for ty in [
            DataType::Array(ArrayType::new(blob.clone())),
            DataType::Map(MapType::new(
                DataType::VarChar(VarCharType::string_type()),
                blob,
            )),
        ] {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("images", ty)
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .option("blob-as-descriptor", "true")
                .build()
                .unwrap();
            let table = policy_table(TableSchema::new(0, &schema));
            let split = policy_split(vec![policy_file("images.blob", 1024, Some(&["images"]))]);
            assert_eq!(
                all_columns_parallelism(&table, &[split.clone(), split], true),
                1
            );
        }
    }

    #[test]
    fn row_id_plan_binding_routes_arrow_and_keeps_read_selection_separate() {
        Python::attach(|py| {
            let schema = Schema::builder()
                .column("value", DataType::Int(IntType::new()))
                .option("bucket", "-1")
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .option("deletion-vectors.enabled", "true")
                .build()
                .unwrap();
            let table = Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "row_id_binding"),
                "memory:/row-id-binding".into(),
                TableSchema::new(0, &schema),
                None,
            );
            let plan = py.detach(|| {
                runtime().block_on(async {
                    for values in [vec![10, 11], vec![12]] {
                        let builder = table.new_write_builder();
                        let mut writer = builder.new_write().unwrap();
                        let batch = RecordBatch::try_from_iter(vec![(
                            "value",
                            Arc::new(arrow::array::Int32Array::from(values))
                                as arrow::array::ArrayRef,
                        )])
                        .unwrap();
                        writer.write_arrow_batch(&batch).await.unwrap();
                        builder
                            .new_commit()
                            .commit(writer.prepare_commit().await.unwrap())
                            .await
                            .unwrap();
                    }
                    table
                        .new_read_builder()
                        .new_scan()
                        .plan_all()
                        .await
                        .unwrap()
                })
            });
            let locals = PyDict::new(py);
            locals.set_item("plan", PyPlan::from(plan)).unwrap();
            locals
                .set_item("RowIdPlan", py.get_type::<PyRowIdPlan>())
                .unwrap();
            locals.set_item("Plan", py.get_type::<PyPlan>()).unwrap();
            py.run(
                pyo3::ffi::c_str!(
                    r#"
import pyarrow as pa

routing = RowIdPlan(plan)
assert routing.snapshot_id() == 2
assert len(routing.shard(0, 1)) == 2
for i in range(2):
    part = routing.shard(i, 3)
    assert part.snapshot_id() == 2
    assert part.plan().file_paths() == routing.group_plan(i, i + 1).file_paths()
    assert part.first_row_ids() == routing.first_row_ids()[i:i + 1]
assert len(routing.shard(2, 3)) == 0
assert routing.shard(2, 3).snapshot_id() == 2
try:
    routing.shard(0, 0)
except ValueError:
    pass
else:
    raise AssertionError("accepted empty shard count")
ids = pa.array([999, 2, 0, 1, 0, 999], type=pa.int64()).slice(1, 4)
assert routing.route(ids).to_pylist() == [2, 0, 0, 0]
assert routing.route_by_bucket(ids).to_pylist() == [0, 0, 0, 0]
selected = routing.select(ids)
assert selected.snapshot_id() == 2 and len(selected) == 2
assert sum(split.row_count() for split in selected.splits()) == 3
assert routing.route(pa.array([2], type=pa.int64())).to_pylist() == [2]

# Recapturing a partial read routes the entire selected group, without
# changing the row ranges used for reading or adding other file groups.
partial = routing.select(pa.array([1], type=pa.int64()))
recaptured = RowIdPlan(partial)
assert recaptured.snapshot_id() == partial.snapshot_id() == 2
assert len(recaptured) == 1
assert recaptured.route(pa.array([0, 1], type=pa.int64())).to_pylist() == [0, 0]
assert recaptured.plan().splits()[0].row_ranges() is None
assert partial.splits()[0].row_ranges() == [(1, 1)]

for operation in [routing.route, routing.route_by_bucket, routing.select]:
    for invalid, error_type in [(pa.array([None], type=pa.int64()), ValueError),
                                (pa.array([-1], type=pa.int64()), ValueError),
                                (pa.array([3], type=pa.int64()), ValueError),
                                (pa.array([0.5]), TypeError)]:
        try:
            operation(invalid)
        except error_type:
            pass
        else:
            raise AssertionError('Invalid row IDs were accepted')

empty_ids = pa.array([], type=pa.int64())
empty = RowIdPlan(Plan(7, []))
assert empty.route(empty_ids).to_pylist() == []
assert empty.route_by_bucket(empty_ids).to_pylist() == []
assert empty.select(empty_ids).snapshot_id() == 7
assert len(empty.select(empty_ids)) == 0
assert routing.plan().snapshot_id() == 2
"#
                ),
                Some(&locals),
                None,
            )
            .unwrap();
        });
    }

    #[test]
    fn stream_scan_copy_keeps_callback_ownership_and_progress_independent() {
        Python::attach(|py| {
            for bound_method in [false, true] {
                let schema = Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .build()
                    .unwrap();
                let table = Arc::new(Table::new(
                    FileIOBuilder::new("memory").build().unwrap(),
                    Identifier::new("default", "stream_copy"),
                    "memory:/stream-copy".into(),
                    TableSchema::new(0, &schema),
                    None,
                ));
                let scan =
                    Py::new(py, PyReadBuilder::new(table).new_stream_scan().unwrap()).unwrap();
                let globals = PyDict::new(py);
                globals.set_item("scan", scan).unwrap();
                globals.set_item("bound_method", bound_method).unwrap();
                py.run(
                    c"
import copy
import gc
import weakref

class Owner:
    def __init__(self):
        self.scan = scan.with_bucket_filter(self.select if bound_method else self)
        self.scan.restore(1)
        self.copied = copy.copy(self.scan)

    def select(self, bucket):
        return True

    def __call__(self, bucket):
        return self.select(bucket)

owner = Owner()
assert owner.scan is not owner.copied
owner.copied.restore(2)
assert owner.scan.checkpoint() == 1
assert owner.copied.checkpoint() == 2
owner.scan.restore(3)
assert owner.copied.checkpoint() == 2
reference = weakref.ref(owner)
del scan
gc.collect()
assert reference() is owner
del owner
gc.collect()
assert reference() is None
",
                    Some(&globals),
                    None,
                )
                .unwrap();
            }
        });
    }

    #[test]
    fn table_read_execution_keywords_validate_before_empty_splits() {
        Python::attach(|py| {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap();
            let table = Arc::new(Table::new(
                FileIOBuilder::new("memory").build().unwrap(),
                Identifier::new("default", "read_execution_keywords"),
                "memory:/read-execution-keywords".into(),
                TableSchema::new(0, &schema),
                None,
            ));
            let read =
                Py::new(py, PyReadBuilder::new(table).new_read(None, None).unwrap()).unwrap();
            for method in ["read", "read_arrow"] {
                for ordered in [false, true] {
                    let kwargs = PyDict::new(py);
                    kwargs.set_item("parallelism", 3).unwrap();
                    kwargs.set_item("ordered", ordered).unwrap();
                    let result = read
                        .bind(py)
                        .call_method(method, (PyList::empty(py),), Some(&kwargs))
                        .unwrap();
                    if method == "read" {
                        assert_eq!(result.len().unwrap(), 0);
                    } else {
                        let reader: PyRef<PyRecordBatchReader> = result.extract().unwrap();
                        assert!(reader.next_record_batch().unwrap().is_none());
                        reader.close_reader();
                        reader.close_reader();
                    }

                    kwargs.set_item("parallelism", 0).unwrap();
                    let error = read
                        .bind(py)
                        .call_method(method, (PyList::empty(py),), Some(&kwargs))
                        .unwrap_err();
                    assert!(error.is_instance_of::<PyValueError>(py));
                    assert!(error.to_string().contains("parallelism"));
                }

                let signature = py
                    .import("inspect")
                    .unwrap()
                    .getattr("signature")
                    .unwrap()
                    .call1((read.bind(py).getattr(method).unwrap(),))
                    .unwrap();
                let ordered = signature
                    .getattr("parameters")
                    .unwrap()
                    .get_item("ordered")
                    .unwrap();
                assert!(!ordered
                    .getattr("default")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap());
                assert_eq!(
                    ordered
                        .getattr("kind")
                        .unwrap()
                        .getattr("name")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "KEYWORD_ONLY"
                );

                // Keep the existing no-keyword entry point and reject positional
                // execution options, which would be ambiguous in future APIs.
                read.bind(py)
                    .call_method1(method, (PyList::empty(py),))
                    .unwrap();
                let error = read
                    .bind(py)
                    .call_method1(method, (PyList::empty(py), 3))
                    .unwrap_err();
                assert!(error.is_instance_of::<PyTypeError>(py));
            }
        });
    }

    #[test]
    fn record_batch_reader_releases_stream_on_completion_or_error() {
        for fail in [false, true] {
            let resource = Arc::new(());
            let weak = Arc::downgrade(&resource);
            let stream: ArrowRecordBatchStream = Box::pin(futures::stream::poll_fn(move |_cx| {
                let _resource = &resource;
                Poll::Ready(fail.then(|| {
                    Err(paimon::Error::Unsupported {
                        message: "read failed".to_string(),
                    })
                }))
            }));
            let reader = PyRecordBatchReader::from_stream((
                Arc::new(arrow::datatypes::Schema::empty()),
                stream,
            ));
            assert!(weak.upgrade().is_some());

            let result = reader.next_record_batch();
            assert_eq!(result.is_err(), fail);
            assert!(weak.upgrade().is_none());
            assert!(matches!(reader.next_record_batch(), Ok(None)));
        }
    }

    #[test]
    fn record_batch_reader_close_interrupts_pending_next() {
        let (polled_tx, polled_rx) = mpsc::channel();
        let mut announced = false;
        let stream: ArrowRecordBatchStream = Box::pin(futures::stream::poll_fn(move |_cx| {
            if !announced {
                announced = true;
                polled_tx.send(()).unwrap();
            }
            Poll::<Option<paimon::Result<RecordBatch>>>::Pending
        }));
        let reader = Arc::new(PyRecordBatchReader::from_stream((
            Arc::new(arrow::datatypes::Schema::empty()),
            stream,
        )));
        let worker_reader = Arc::clone(&reader);
        let (result_tx, result_rx) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            result_tx
                .send(matches!(worker_reader.next_record_batch(), Ok(None)))
                .unwrap();
        });

        polled_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("stream was not polled");
        reader.close_reader();

        assert!(result_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("pending next was not interrupted"));
        worker.join().unwrap();
        assert!(matches!(reader.next_record_batch(), Ok(None)));
        reader.close_reader();
    }
}
