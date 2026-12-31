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

use super::split_min_max;
use crate::spec::Datum;
use crate::table::{Plan, Table};
use crate::{Error, Result};
use std::ops::RangeInclusive;

type Bounds = Option<(Datum, Datum)>;

// File bounds are inclusive. A key equal to a cut belongs to the following range.
fn span(bounds: &Bounds, cuts: &[Datum]) -> RangeInclusive<usize> {
    match bounds {
        Some((lo, hi)) => cuts.partition_point(|c| c <= lo)..=cuts.partition_point(|c| c <= hi),
        None => 0..=cuts.len(),
    }
}

fn cuts(
    plans: &[(&Table, &Plan, &str)],
    bounds: &[Vec<Bounds>],
    mut count: usize,
) -> Result<Vec<Datum>> {
    let mut points = Vec::new();
    let mut costs = Vec::new();
    for ((_, plan, _), side) in plans.iter().zip(bounds) {
        for (split, pair) in plan.splits().iter().zip(side) {
            costs.push((pair, u128::from(split.total_size())));
            if let Some((lo, hi)) = pair {
                let rows = split.row_count().max(0) as u128;
                points.extend([(lo, rows), (hi, rows)]);
            }
        }
    }
    if let Some((first, _)) = points.first() {
        if points.iter().any(|(v, _)| v.partial_cmp(first).is_none()) {
            return Err(Error::DataInvalid {
                message: "Range columns must be comparable".into(),
                source: None,
            });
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

/// Row-weighted cut points and one plan per input for each half-open range.
/// Unknown bounds must reach every range. Consumers clip rows at the cuts.
pub struct RangeDistribution {
    pub cuts: Vec<Datum>,
    pub groups: Vec<Vec<Plan>>,
}

/// Distribute already captured plans without re-planning or opening data files.
pub async fn group_by_range(
    inputs: &[(&Table, &Plan, &str)],
    count: usize,
) -> Result<RangeDistribution> {
    if count == 0 || inputs.is_empty() {
        return Err(Error::DataInvalid {
            message: "Expected plans and a positive range count".into(),
            source: None,
        });
    }
    let mut bounds = Vec::with_capacity(inputs.len());
    for (table, plan, column) in inputs {
        bounds.push(split_min_max(table, plan, column).await?);
    }
    let cuts = cuts(inputs, &bounds, count)?;
    let mut groups = vec![Vec::new(); cuts.len() + 1];
    for ((_, plan, _), side) in inputs.iter().zip(&bounds) {
        let mut buckets = vec![vec![]; groups.len()];
        for (split, pair) in plan.splits().iter().zip(side) {
            for idx in span(pair, &cuts) {
                buckets[idx].push(split.clone());
            }
        }
        for (group, splits) in groups.iter_mut().zip(buckets) {
            group.push(plan.with_splits(splits));
        }
    }
    Ok(RangeDistribution { cuts, groups })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inclusive_endpoints_cross_half_open_cuts() {
        let cuts = [Datum::Int(5), Datum::Int(9)];
        assert_eq!(span(&None, &cuts), 0..=2);
        assert_eq!(span(&Some((Datum::Int(1), Datum::Int(5))), &cuts), 0..=1);
        assert_eq!(span(&Some((Datum::Int(5), Datum::Int(5))), &cuts), 1..=1);
        assert_eq!(span(&Some((Datum::Int(9), Datum::Int(12))), &cuts), 2..=2);
    }
}
