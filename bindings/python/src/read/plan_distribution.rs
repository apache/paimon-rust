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

//! Scheduling for Python consumers of a captured scan plan.

use paimon::table::{merge_row_ranges, DataSplit, Plan, RowRange};
use pyo3::exceptions::PyValueError;
use pyo3::PyResult;

/// Assign whole splits to workers by estimated bytes. Equal sizes retain scan order
/// and ties between workers go to the lower ordinal. Never return empty tasks.
pub(super) fn split_by_size(plan: &Plan, count: usize) -> PyResult<Vec<Plan>> {
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;
    if count == 0 {
        return Err(PyValueError::new_err("Worker count must be positive"));
    }
    let count = count.min(plan.splits().len());
    let mut groups = vec![Vec::new(); count];
    let mut work = plan
        .splits()
        .iter()
        .enumerate()
        .map(|(index, split)| (estimated_size(split), index))
        .collect::<Vec<_>>();
    work.sort_by_key(|(size, _)| Reverse(*size));
    let mut workers = (0..count)
        .map(|i| Reverse((0u128, i)))
        .collect::<BinaryHeap<_>>();
    for (size, index) in work {
        let mut worker = workers
            .peek_mut()
            .expect("nonempty work has at least one worker");
        let Reverse((total, id)) = *worker;
        groups[id].push(index);
        *worker = Reverse((total + size as u128, id));
    }
    Ok(groups
        .into_iter()
        .filter(|g| !g.is_empty())
        .map(|g| plan.select_splits(g))
        .collect())
}

/// Estimate the selected bytes for scheduling, counting overlapping column files once.
pub(super) fn estimated_size(split: &DataSplit) -> u64 {
    let size = split.total_size();
    if split.row_ranges().is_none() || size == 0 {
        return size;
    }
    let mut ranges = Vec::new();
    let mut physical = 0u128;
    let mut tracked = true;
    for file in split.data_files() {
        if file.row_count <= 0 {
            continue;
        }
        physical += file.row_count as u128;
        if let Some((start, end)) = file.row_id_range() {
            ranges.push(RowRange::new(start, end));
        } else {
            tracked = false;
        }
    }
    if tracked {
        physical = merge_row_ranges(ranges)
            .iter()
            .map(|r| r.count() as u128)
            .sum();
    }
    let selected = split.row_count().max(0) as u128;
    if selected >= physical {
        size
    } else {
        (selected * size as u128).div_ceil(physical) as u64
    }
}
