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

use super::{plan_summary::bound_value, PyPlan};
use crate::error::to_py_err;
use paimon::spec::Datum;
use paimon::table::internal::split_min_max;
use paimon_datafusion::runtime::runtime;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use std::ops::RangeInclusive;

pub(super) type Group = (Option<Py<PyAny>>, Option<Py<PyAny>>, Vec<PyPlan>);
type Bounds = Option<(Datum, Datum)>;

// File bounds are inclusive. A key equal to a cut belongs to the following range.
fn span(bounds: &Bounds, cuts: &[Datum]) -> RangeInclusive<usize> {
    match bounds {
        Some((lo, hi)) => cuts.partition_point(|c| c <= lo)..=cuts.partition_point(|c| c <= hi),
        None => 0..=cuts.len(),
    }
}

fn cuts(
    plans: &[(&PyPlan, &str)],
    bounds: &[Vec<Bounds>],
    mut count: usize,
) -> PyResult<Vec<Datum>> {
    let mut points = Vec::new();
    let mut costs = Vec::new();
    for ((plan, _), side) in plans.iter().zip(bounds) {
        for (split, pair) in plan.inner.splits().iter().zip(side) {
            costs.push((pair, u128::from(split.total_size())));
            if let Some((lo, hi)) = pair {
                let rows = split.row_count().max(0) as u128;
                points.extend([(lo, rows), (hi, rows)]);
            }
        }
    }
    if let Some((first, _)) = points.first() {
        if points.iter().any(|(v, _)| v.partial_cmp(first).is_none()) {
            return Err(PyValueError::new_err("Range columns must be comparable"));
        }
    }
    points.sort_by(|a, b| a.0.partial_cmp(b.0).unwrap_or(std::cmp::Ordering::Equal));
    let total: u128 = points.iter().map(|p| p.1).sum();
    let budget = 2 * costs.iter().map(|p| p.1).sum::<u128>().max(1);
    while count > 1 {
        let mut selected = Vec::new();
        let mut weight = 0;
        for &(point, rows) in &points {
            weight += rows;
            if weight * count as u128 >= total * (selected.len() + 1) as u128
                && selected.last().is_none_or(|last| point > last)
            {
                selected.push(point.clone());
                if selected.len() + 1 == count {
                    break;
                }
            }
        }
        // Halve the target until amplification is at most two full scans by bytes.
        let reads = costs
            .iter()
            .map(|(pair, bytes)| {
                let range = span(pair, &selected);
                (range.end() - range.start() + 1) as u128 * bytes
            })
            .sum::<u128>();
        if reads <= budget {
            return Ok(selected);
        }
        count /= 2;
    }
    Ok(vec![])
}

pub(super) fn group(
    py: Python<'_>,
    plans: &[(&PyPlan, &str)],
    count: usize,
) -> PyResult<Vec<Group>> {
    if count == 0 || plans.is_empty() {
        return Err(PyValueError::new_err(
            "Expected plans and a positive range count",
        ));
    }
    let (bounds, mut cuts) = py.detach(|| {
        let bounds = plans
            .iter()
            .map(|(p, column)| {
                let table = p.table.as_deref().ok_or_else(|| {
                    PyValueError::new_err("group_by_range requires live scan plans")
                })?;
                runtime()
                    .block_on(split_min_max(table, &p.inner, column))
                    .map_err(to_py_err)
            })
            .collect::<PyResult<Vec<_>>>()?;
        let cuts = cuts(plans, &bounds, count)?;
        Ok::<_, PyErr>((bounds, cuts))
    })?;
    let mut edges = vec![None];
    for cut in &cuts {
        // An unrepresentable bound cannot be used for the worker's exact clip.
        let Some(value) = bound_value(py, cut.clone())? else {
            break;
        };
        edges.push(Some(value));
    }
    cuts.truncate(edges.len() - 1);
    edges.push(None);
    let mut groups: Vec<Group> = edges
        .windows(2)
        .map(|e| {
            (
                e[0].as_ref().map(|x| x.clone().unbind()),
                e[1].as_ref().map(|x| x.clone().unbind()),
                Vec::new(),
            )
        })
        .collect();
    for ((plan, _), side) in plans.iter().zip(&bounds) {
        let mut buckets = vec![vec![]; groups.len()];
        for (split, pair) in plan.inner.splits().iter().zip(side) {
            for idx in span(pair, &cuts) {
                buckets[idx].push(split.clone());
            }
        }
        for (group, splits) in groups.iter_mut().zip(buckets) {
            group.2.push(plan.derived(plan.inner.with_splits(splits)));
        }
    }
    Ok(groups)
}
