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

//! On-demand file and split statistics for a captured plan.

use std::collections::BTreeMap;

use paimon::table::DataSplit;
use pyo3::prelude::*;

#[pyclass(name = "PlanSummary", module = "pypaimon_rust", frozen, get_all)]
#[derive(Default, serde::Serialize)]
pub(crate) struct PyPlanSummary {
    split_count: usize,
    file_count: usize,
    total_file_size: u64,
    estimated_row_count: Option<i64>,
    estimated_merged_row_count: Option<i64>,
    level_histogram: BTreeMap<i32, usize>,
    deletion_file_count: usize,
    splits_raw_convertible: usize,
    splits_with_deletion_vectors: usize,
    splits_all_above_l0: usize,
    files_per_split_min: usize,
    files_per_split_max: usize,
    files_per_split_avg: f64,
    split_size_min: u64,
    split_size_max: u64,
    split_size_avg: f64,
    split_size_p50: u64,
    split_size_p95: u64,
    has_auth: bool,
}

#[pymethods]
impl PyPlanSummary {
    /// Export the summary without materializing individual splits in Python.
    fn to_dict<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(pythonize::pythonize(py, self)?)
    }
}

impl PyPlanSummary {
    pub(super) fn from_splits(splits: &[DataSplit]) -> paimon::Result<Self> {
        let mut summary = Self {
            estimated_row_count: Some(0),
            ..Self::default()
        };
        if splits.is_empty() {
            return Ok(summary);
        }
        summary.split_count = splits.len();
        summary.estimated_merged_row_count = Some(0);
        summary.files_per_split_min = usize::MAX;
        let mut sizes = Vec::with_capacity(splits.len());
        for split in splits {
            let files = split.data_files();
            let size = split.total_size();
            sizes.push(size);
            summary.total_file_size = summary.total_file_size.saturating_add(size);
            summary.file_count += files.len();
            summary.files_per_split_min = summary.files_per_split_min.min(files.len());
            summary.files_per_split_max = summary.files_per_split_max.max(files.len());
            // A format or object split can have files but no manifest row count.
            summary.estimated_row_count = summary
                .estimated_row_count
                .filter(|_| split.row_counts_known())
                .and_then(|total| total.checked_add(split.row_count()));
            summary.estimated_merged_row_count = summary
                .estimated_merged_row_count
                .and_then(|total| total.checked_add(split.merged_row_count()?));
            summary.has_auth |= paimon::table::internal::split_authorization(split)?.is_some();
            summary.splits_raw_convertible += usize::from(split.raw_convertible());
            let deletions = split
                .data_deletion_files()
                .unwrap_or_default()
                .iter()
                .flatten()
                .count();
            summary.deletion_file_count += deletions;
            summary.splits_with_deletion_vectors += usize::from(deletions > 0);
            let mut above_l0 = !files.is_empty();
            for file in files {
                *summary.level_histogram.entry(file.level).or_default() += 1;
                above_l0 &= file.level > 0;
            }
            summary.splits_all_above_l0 += usize::from(above_l0);
        }
        let count = sizes.len() as f64;
        summary.files_per_split_avg = summary.file_count as f64 / count;
        summary.split_size_avg = summary.total_file_size as f64 / count;
        sizes.sort_unstable();
        let last = sizes.len() - 1;
        // PyPaimon uses round() on the zero-based percentile index.
        let percentile = |p: f64| sizes[(p * last as f64).round_ties_even() as usize];
        summary.split_size_min = sizes[0];
        summary.split_size_max = sizes[last];
        summary.split_size_p50 = percentile(0.5);
        summary.split_size_p95 = percentile(0.95);
        Ok(summary)
    }
}

/// Keep the Arrow reader's scalar types. A bound that cannot be represented
/// exactly by a Python scalar must not narrow a worker's input.
pub(super) fn bound_value(
    py: Python<'_>,
    datum: paimon::spec::Datum,
) -> PyResult<Option<Bound<'_, PyAny>>> {
    use chrono::{DateTime, Datelike, NaiveDate, NaiveTime};
    use paimon::spec::Datum;
    use pyo3::types::PyBytes;
    use pyo3::IntoPyObjectExt;
    let decimal = |value: String| py.import("decimal")?.getattr("Decimal")?.call1((value,));
    let value = match datum {
        Datum::Bool(v) => v.into_bound_py_any(py)?,
        Datum::TinyInt(v) => v.into_bound_py_any(py)?,
        Datum::SmallInt(v) => v.into_bound_py_any(py)?,
        Datum::Int(v) => v.into_bound_py_any(py)?,
        Datum::Long(v) => v.into_bound_py_any(py)?,
        Datum::String(v) => v.into_bound_py_any(py)?,
        Datum::Bytes(v) => PyBytes::new(py, &v).into_any(),
        Datum::Decimal {
            unscaled, scale, ..
        } => decimal(format!("{unscaled}e-{scale}"))?,
        Datum::Decimal256 {
            unscaled, scale, ..
        } => decimal(format!("{unscaled}e-{scale}"))?,
        Datum::Date(days) => {
            let Some(day) = NaiveDate::from_epoch_days(days) else {
                return Ok(None);
            };
            if !(1..=9999).contains(&day.year()) {
                return Ok(None);
            }
            day.into_bound_py_any(py)?
        }
        Datum::Time(ms) if ms >= 0 => {
            let Some(time) = NaiveTime::from_num_seconds_from_midnight_opt(
                ms as u32 / 1000,
                ms as u32 % 1000 * 1_000_000,
            ) else {
                return Ok(None);
            };
            time.into_bound_py_any(py)?
        }
        Datum::Timestamp { millis, nanos } if nanos % 1000 == 0 => {
            let Some(micros) = millis
                .checked_mul(1000)
                .and_then(|us| us.checked_add(i64::from(nanos / 1000)))
            else {
                return Ok(None);
            };
            let Some(timestamp) = DateTime::from_timestamp_micros(micros) else {
                return Ok(None);
            };
            if !(1..=9999).contains(&timestamp.year()) {
                return Ok(None);
            }
            timestamp.naive_utc().into_bound_py_any(py)?
        }
        _ => return Ok(None),
    };
    Ok(Some(value))
}
