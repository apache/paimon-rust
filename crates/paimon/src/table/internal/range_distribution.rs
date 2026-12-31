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
use crate::spec::{DataType, Datum};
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

fn cuts(sides: [(&Plan, &[Bounds]); 2], mut count: usize) -> Result<Vec<Datum>> {
    let mut points = Vec::new();
    let mut costs = Vec::new();
    for (plan, side) in sides {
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
            if point > points[0].0
                && weight * count as u128 >= total * (selected.len() + 1) as u128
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

/// A captured scan and the column used to partition it.
pub struct RangeInput<'a> {
    pub table: &'a Table,
    pub plan: &'a Plan,
    pub key: &'a str,
}

impl RangeInput<'_> {
    fn key_type(&self) -> Result<&DataType> {
        self.table
            .schema()
            .fields()
            .iter()
            .find(|field| field.name() == self.key)
            .map(|field| field.data_type())
            .ok_or_else(|| Error::DataInvalid {
                message: format!("Unknown column '{}'", self.key),
                source: None,
            })
    }

    fn distribute(&self, bounds: &[Bounds], cuts: &[Datum]) -> Vec<Plan> {
        let mut buckets = vec![vec![]; cuts.len() + 1];
        for (split, pair) in self.plan.splits().iter().zip(bounds) {
            for idx in span(pair, cuts) {
                buckets[idx].push(split.clone());
            }
        }
        buckets
            .into_iter()
            .map(|splits| self.plan.with_splits(splits))
            .collect()
    }
}

/// The two candidate plans for one half-open interval [lower, upper).
pub struct RangeGroup {
    pub lower: Option<Datum>,
    pub upper: Option<Datum>,
    pub left: Plan,
    pub right: Plan,
}

/// Partition two captured scans on the same boundaries, without opening data files.
pub async fn group_by_range(
    left: RangeInput<'_>,
    right: RangeInput<'_>,
    count: usize,
) -> Result<Vec<RangeGroup>> {
    if count == 0 {
        return Err(Error::DataInvalid {
            message: "Expected a positive range count".into(),
            source: None,
        });
    }
    if !left.key_type()?.equals_ignore_nullable(right.key_type()?) {
        return Err(Error::DataInvalid {
            message: "Range columns must have the same type".into(),
            source: None,
        });
    }
    let lhs = split_min_max(left.table, left.plan, left.key).await?;
    let rhs = split_min_max(right.table, right.plan, right.key).await?;
    let cuts = cuts([(left.plan, &lhs), (right.plan, &rhs)], count)?;
    let left = left.distribute(&lhs, &cuts);
    let right = right.distribute(&rhs, &cuts);
    Ok(left
        .into_iter()
        .zip(right)
        .enumerate()
        .map(|(index, (left, right))| {
            let upper = cuts.get(index).cloned();
            RangeGroup {
                lower: index.checked_sub(1).map(|i| cuts[i].clone()),
                upper,
                left,
                right,
            }
        })
        .collect())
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
