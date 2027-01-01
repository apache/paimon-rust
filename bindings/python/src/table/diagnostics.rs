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

//! Physical manifest diagnostics. No scan planning or merging of entries.

use super::{execute, to_py_err};
use crate::commit_callback::value_stats_fields;
use arrow::pyarrow::ToPyArrow;
use paimon::spec::{BinaryRow, BinaryTableStats, DataField, FileKind, Manifest, Snapshot};
use paimon::table::internal::{manifest_list_rows, raw_file_format, BucketPaths, FileColumns};
use paimon::table::Table;
use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use std::collections::HashMap;

fn check_access(table: &Table) -> PyResult<()> {
    if table.schema().core_options().query_auth_enabled() {
        return Err(PyNotImplementedError::new_err(
            "Raw file metadata is not supported on a query-auth table.",
        ));
    }
    Ok(())
}

fn check_name(name: &str) -> PyResult<()> {
    if matches!(name, "" | "." | "..") || name.contains(['/', '\\', '\0']) {
        return Err(PyValueError::new_err(
            "Expected a file name within the table manifest directory.",
        ));
    }
    Ok(())
}

pub(super) fn list_manifests(
    py: Python<'_>,
    table: &Table,
    snapshot: &Snapshot,
    kind: &str,
    limit: Option<usize>,
) -> PyResult<Vec<Py<PyDict>>> {
    check_access(table)?;
    if !matches!(kind, "all" | "base" | "delta" | "changelog") {
        return Err(PyValueError::new_err(format!(
            "Unknown manifest kind: {kind}"
        )));
    }
    let lists = [
        (
            "base",
            Some(snapshot.base_manifest_list()),
            snapshot.base_manifest_list_size(),
        ),
        (
            "delta",
            Some(snapshot.delta_manifest_list()),
            snapshot.delta_manifest_list_size(),
        ),
        (
            "changelog",
            snapshot.changelog_manifest_list(),
            snapshot.changelog_manifest_list_size(),
        ),
    ];
    let mut rows = Vec::new();
    for (source, name, size) in lists {
        if Some(rows.len()) == limit {
            break;
        }
        if kind != "all" && kind != source {
            continue;
        }
        let Some(name) = name.filter(|name| !name.is_empty()) else {
            continue;
        };
        check_name(name)?;
        let remaining = limit.map(|n| n - rows.len());
        let batch = execute(py, manifest_list_rows(table, name, size, remaining))?;
        for item in batch
            .to_pyarrow(py)?
            .call_method0("to_pylist")?
            .try_iter()?
        {
            let row = item?.cast_into::<PyDict>()?;
            row.set_item("type", source)?;
            row.set_item("manifest_list", name)?;
            rows.push(row.unbind());
        }
    }
    Ok(rows)
}

fn decode_row<'py>(
    py: Python<'py>,
    bytes: &[u8],
    fields: &[DataField],
) -> PyResult<Bound<'py, PyDict>> {
    let values = PyDict::new(py);
    // Empty bounds occur even when the file retains a full column projection.
    if bytes.is_empty() || bytes.starts_with(&[0; 4]) {
        return Ok(values);
    }
    let row = BinaryRow::from_serialized_bytes(bytes).map_err(to_py_err)?;
    if row.arity() as usize != fields.len() {
        return Err(PyValueError::new_err(format!(
            "Manifest row has {} fields, expected {}",
            row.arity(),
            fields.len()
        )));
    }
    for (index, field) in fields.iter().enumerate() {
        if row.is_null_at(index) {
            values.set_item(field.name(), py.None())?;
        } else {
            let column = row
                .field_to_arrow(index, field.data_type())
                .map_err(to_py_err)?;
            values.set_item(
                field.name(),
                crate::rows::values(py, column.as_ref())?.get_item(0)?,
            )?;
        }
    }
    Ok(values)
}

fn stats<'py>(
    py: Python<'py>,
    raw: &BinaryTableStats,
    fields: &[DataField],
) -> PyResult<Bound<'py, PyDict>> {
    let result = PyDict::new(py);
    result.set_item("min_values", decode_row(py, raw.min_values(), fields)?)?;
    result.set_item("max_values", decode_row(py, raw.max_values(), fields)?)?;
    if let Some(counts) = raw.raw_null_counts() {
        let nulls = PyDict::new(py);
        for (index, field) in fields.iter().enumerate() {
            nulls.set_item(field.name(), counts.get(index).copied().flatten())?;
        }
        result.set_item("null_counts", nulls)?;
    } else {
        result.set_item("null_counts", py.None())?;
    }
    Ok(result)
}

pub(super) fn inspect_manifest(
    py: Python<'_>,
    table: &Table,
    name: &str,
) -> PyResult<Vec<Py<PyDict>>> {
    check_access(table)?;
    check_name(name)?;
    let path = table.snapshot_manager().manifest_path(name);
    let (entries, schemas) = execute(py, async {
        let entries = Manifest::read(table.file_io(), &path).await?;
        let mut schemas = HashMap::new();
        for entry in &entries {
            FileColumns::resolve(table, entry.file().schema_id, &mut schemas).await?;
        }
        Ok((entries, schemas))
    })?;
    let paths = BucketPaths::for_schema(table.location(), table.schema()).map_err(to_py_err)?;
    let mut result = Vec::with_capacity(entries.len());
    for entry in entries {
        let file = entry.file();
        let columns = schemas
            .get(&file.schema_id)
            .and_then(Option::as_deref)
            .filter(|columns| columns.values.is_some())
            .ok_or_else(|| PyValueError::new_err(format!("Schema {} not found", file.schema_id)))?;
        let values = value_stats_fields(columns, file)?;
        let bucket = paths
            .resolve(entry.partition(), entry.bucket())
            .map_err(to_py_err)?;
        let path = file.data_file_path(&bucket);
        let meta = PyDict::new(py);
        meta.set_item("file_name", &file.file_name)?;
        meta.set_item(
            "file_format",
            raw_file_format(file).ok_or_else(|| {
                PyValueError::new_err(format!("{} is not a legal file name", file.file_name))
            })?,
        )?;
        meta.set_item("file_path", &path)?;
        meta.set_item("logical_path", path)?;
        meta.set_item("file_size", file.file_size)?;
        meta.set_item("row_count", file.row_count)?;
        meta.set_item("min_key", decode_row(py, &file.min_key, &columns.keys)?)?;
        meta.set_item("max_key", decode_row(py, &file.max_key, &columns.keys)?)?;
        meta.set_item("key_stats", stats(py, &file.key_stats, &columns.keys)?)?;
        meta.set_item("value_stats", stats(py, &file.value_stats, &values)?)?;
        meta.set_item("min_sequence_number", file.min_sequence_number)?;
        meta.set_item("max_sequence_number", file.max_sequence_number)?;
        meta.set_item("schema_id", file.schema_id)?;
        meta.set_item("level", file.level)?;
        meta.set_item("extra_files", &file.extra_files)?;
        meta.set_item(
            "creation_time",
            file.creation_time.map(|time| time.naive_utc()),
        )?;
        meta.set_item("delete_row_count", file.delete_row_count)?;
        meta.set_item(
            "embedded_index",
            file.embedded_index
                .as_ref()
                .map(|bytes| PyBytes::new(py, bytes)),
        )?;
        match file.file_source {
            Some(0) => meta.set_item("file_source", "APPEND")?,
            Some(1) => meta.set_item("file_source", "COMPACT")?,
            other => meta.set_item("file_source", other)?,
        }
        meta.set_item("value_stats_cols", file.value_stats_cols.as_ref())?;
        meta.set_item("external_path", file.external_path.as_ref())?;
        meta.set_item("first_row_id", file.first_row_id)?;
        meta.set_item("write_cols", file.write_cols.as_ref())?;
        meta.set_item(
            "write_cols_sequences",
            file.column_max_sequence_numbers.as_ref(),
        )?;
        meta.set_item(
            "physical_columns",
            file.write_cols.as_ref().or(columns.values.as_ref()),
        )?;
        let row = PyDict::new(py);
        row.set_item(
            "kind",
            match entry.kind() {
                FileKind::Add => "ADD",
                FileKind::Delete => "DELETE",
            },
        )?;
        row.set_item(
            "partition",
            decode_row(py, entry.partition(), paths.partition_fields())?,
        )?;
        row.set_item("bucket", entry.bucket())?;
        row.set_item("total_buckets", entry.total_buckets())?;
        row.set_item("file", meta)?;
        result.push(row.unbind());
    }
    Ok(result)
}
