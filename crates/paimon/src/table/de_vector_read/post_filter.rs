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

use super::{intersect_sorted_ranges, scalar_row_ids, GlobalIndexScanner, Predicate, RowRange};
use crate::spec::{DataType, PredicateOperator};
use roaring::RoaringTreemap;
use std::collections::HashMap;
use std::sync::Arc;

use super::{
    matching_row_ids_for_filter, shared_batch_include_row_ids, sorted_row_ids_to_row_ranges, Table,
    VectorSearch,
};

/// Only search the exact subset when at least one query missed an eligible
/// row. Share the bitmap across the batch whenever the query constraints allow.
pub(super) fn additional_queries(
    queries: &[VectorSearch],
    targets: &[usize],
    proven: Option<&Arc<RoaringTreemap>>,
    covered: impl Fn(usize, &RoaringTreemap) -> bool,
) -> Option<Vec<VectorSearch>> {
    let hits = proven?;
    let shared = shared_batch_include_row_ids(queries)
        .map(|include| Arc::new(include.as_ref() & hits.as_ref()));
    let mut needed = false;
    let mut extra = queries.to_vec();
    for (i, query) in extra.iter_mut().enumerate() {
        let selected = match (&shared, query.effective_include_row_ids()) {
            (Some(rows), _) => Arc::clone(rows),
            (None, Some(include)) => Arc::new(include & hits.as_ref()),
            (None, None) => Arc::clone(hits),
        };
        needed |= !selected.is_empty() && !covered(i, &selected);
        query.limit = targets[i];
        query.set_shared_include_row_ids(selected);
    }
    needed.then_some(extra)
}

/// Candidates use global row IDs. Proofs are local to the indexed range.
pub(super) async fn matching_candidates(
    table: &Table,
    predicate: &Predicate,
    from: u64,
    proven: Option<&RoaringTreemap>,
    candidates: RoaringTreemap,
) -> crate::Result<RoaringTreemap> {
    let mut matched = RoaringTreemap::new();
    let unknown = candidates.iter().filter(|&id| {
        if proven.is_some_and(|hits| {
            id.checked_sub(from)
                .is_some_and(|local| hits.contains(local))
        }) {
            matched.insert(id);
            false
        } else {
            true
        }
    });
    let ranges = sorted_row_ids_to_row_ranges(unknown)?;
    if !ranges.is_empty() {
        matched |= matching_row_ids_for_filter(table, predicate, Some(ranges)).await?;
    }
    Ok(matched)
}

fn contains_or(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Or(_) => true,
        Predicate::And(children) => children.iter().any(contains_or),
        _ => false,
    }
}

/// A partial OR cannot restrict ANN candidates, but its exact arms can
/// independently prove hits. Every enclosing AND must also be satisfied.
pub(super) async fn proven_matches(
    scanner: &GlobalIndexScanner,
    predicate: &Predicate,
    ranges: &[RowRange],
) -> crate::Result<RoaringTreemap> {
    if !contains_or(predicate) {
        return Ok(RoaringTreemap::new());
    }
    let mut non_null = HashMap::new();
    collect_guards(scanner, predicate, &mut non_null);
    let proof = proven_rows(scanner, predicate, ranges, &mut non_null, &[]).await?;
    Ok(proof.resolve(&non_null))
}

fn collect_guards(
    scanner: &GlobalIndexScanner,
    predicate: &Predicate,
    non_null: &mut HashMap<i32, RoaringTreemap>,
) {
    match predicate {
        Predicate::And(children) | Predicate::Or(children) => {
            for child in children {
                collect_guards(scanner, child, non_null);
            }
        }
        _ => {
            if let Some(field) = scanner.not_null_guard(predicate) {
                non_null.entry(field).or_default();
            }
        }
    }
}

// A later sibling can prove a non-null check in an earlier OR arm. Defer
// only expressions with unresolved guards until all index probes finish.
enum Proof {
    Rows(RoaringTreemap),
    Guard(i32),
    And(Vec<Proof>),
    Or(Vec<Proof>),
}

impl Proof {
    fn resolve(self, non_null: &HashMap<i32, RoaringTreemap>) -> RoaringTreemap {
        match self {
            Self::Rows(rows) => rows,
            Self::Guard(field) => non_null[&field].clone(),
            Self::And(children) => children
                .into_iter()
                .map(|p| p.resolve(non_null))
                .reduce(|a, b| a & b)
                .unwrap_or_default(),
            Self::Or(children) => children
                .into_iter()
                .map(|p| p.resolve(non_null))
                .fold(RoaringTreemap::new(), |a, b| a | b),
        }
    }
}

async fn exact_rows(
    scanner: &GlobalIndexScanner,
    predicate: &Predicate,
    ranges: &[RowRange],
) -> crate::Result<Option<RoaringTreemap>> {
    let Some(answer) = scanner
        .indexed_predicate_matches(predicate, ranges)
        .await?
        .filter(|answer| answer.exact)
    else {
        return Ok(None);
    };
    let matches = intersect_sorted_ranges(&answer.ranges, ranges);
    let mut rows = scalar_row_ids(&matches)?;
    rows -= scalar_row_ids(&intersect_sorted_ranges(&matches, &answer.candidate_ranges))?;
    Ok(Some(rows))
}

fn range_bound(predicate: &Predicate) -> Option<(usize, bool)> {
    let Predicate::Leaf { index, op, .. } = predicate else {
        return None;
    };
    match op {
        PredicateOperator::Gt | PredicateOperator::GtEq => Some((*index, true)),
        PredicateOperator::Lt | PredicateOperator::LtEq => Some((*index, false)),
        _ => None,
    }
}

fn separate_branch(child: &Predicate) -> bool {
    matches!(
        child,
        Predicate::Or(_)
            | Predicate::Leaf {
                op: PredicateOperator::IsNotNull,
                data_type: DataType::Array(_),
                ..
            }
    )
}

// A bounded scan proves both leaves even when a one-sided scan exceeds
// the bitmap budget. Like Java pairRangeBounds, share hits across sibling
// ORs, but retain an independent check for every outer constraint.
#[derive(Default)]
struct Conjuncts {
    children: Vec<Predicate>,
    paired: Vec<(Predicate, RoaringTreemap)>,
    open: Vec<(Predicate, RoaringTreemap)>,
}

async fn grouped_conjuncts(
    scanner: &GlobalIndexScanner,
    children: &[Predicate],
    ranges: &[RowRange],
) -> crate::Result<Conjuncts> {
    let mut group = Conjuncts::default();
    let mut terms = Vec::new();
    for child in children {
        if separate_branch(child) {
            group.children.push(child.clone());
        } else if let Predicate::Leaf {
            op: PredicateOperator::Between,
            literals,
            column,
            index,
            data_type,
        } = child
        {
            // withFilter may have folded two outer bounds into BETWEEN.
            for (op, literal) in [PredicateOperator::GtEq, PredicateOperator::LtEq]
                .into_iter()
                .zip(literals)
            {
                terms.push(Predicate::Leaf {
                    column: column.clone(),
                    index: *index,
                    data_type: data_type.clone(),
                    op,
                    literals: vec![literal.clone()],
                });
            }
        } else {
            terms.push(child.clone());
        }
    }
    for branch in &group.children {
        if let Predicate::Or(arms) = branch {
            for arm in arms {
                if range_bound(arm).is_some() && !group.paired.iter().any(|(p, _)| p == arm) {
                    group.paired.push((arm.clone(), RoaringTreemap::new()));
                }
            }
        }
    }
    let bounds = terms.iter().filter_map(range_bound).collect::<Vec<_>>();
    let mut scalar = Vec::new();
    for term in terms {
        if let Some((field, lower)) = range_bound(&term) {
            let opposite = Some((field, !lower));
            let mut confirmed = None;
            for (arm, known) in &mut group.paired {
                if range_bound(arm) == opposite {
                    let both = Predicate::and(vec![term.clone(), arm.clone()]);
                    let rows = exact_rows(scanner, &both, ranges)
                        .await?
                        .unwrap_or_default();
                    *known |= &rows;
                    if !bounds.contains(&(field, !lower)) {
                        *confirmed.get_or_insert_with(RoaringTreemap::new) |= rows;
                    }
                }
            }
            if let Some(known) = confirmed {
                group.open.push((term, known));
                continue;
            }
        }
        scalar.push(term);
    }
    group.paired.retain(|(arm, _)| {
        range_bound(arm).is_some_and(|(field, lower)| bounds.contains(&(field, !lower)))
    });
    if !scalar.is_empty() {
        group.children.push(Predicate::and(scalar));
    }
    Ok(group)
}

async fn proven_rows(
    scanner: &GlobalIndexScanner,
    predicate: &Predicate,
    ranges: &[RowRange],
    non_null: &mut HashMap<i32, RoaringTreemap>,
    paired: &[(&Predicate, &RoaringTreemap)],
) -> crate::Result<Proof> {
    if let Some(&(_, hits)) = paired.iter().find(|(arm, _)| *arm == predicate) {
        return Ok(Proof::Rows(hits.clone()));
    }
    // Probe complete conjunctions together for bounded ranges and redundant
    // null checks. Candidate-only rows cannot establish non-nullness.
    let group =
        matches!(predicate, Predicate::And(children) if children.iter().any(separate_branch));
    if !group && !contains_or(predicate) {
        if let Some(rows) = exact_rows(scanner, predicate, ranges).await? {
            if !non_null.is_empty() {
                for field in scanner.required_non_null_fields(predicate) {
                    if let Some(known) = non_null.get_mut(&field) {
                        *known |= &rows;
                    }
                }
                // The AND intersection can discard rows for which a single
                // indexed leaf proves a guard in another arm. Never add these
                // extra rows to the conjunction itself.
                if let Predicate::And(children) = predicate {
                    for leaf in children {
                        for field in scanner.required_non_null_fields(leaf) {
                            if let Some(known) = non_null.get_mut(&field) {
                                if let Some(hits) = exact_rows(scanner, leaf, ranges).await? {
                                    *known |= hits;
                                }
                            }
                        }
                    }
                }
            }
            return Ok(Proof::Rows(rows));
        }
    }
    let (Predicate::And(children) | Predicate::Or(children)) = predicate else {
        return Ok(scanner
            .not_null_guard(predicate)
            .map(Proof::Guard)
            .unwrap_or_else(|| Proof::Rows(RoaringTreemap::new())));
    };
    let and = matches!(predicate, Predicate::And(_));
    let grouped = if group {
        grouped_conjuncts(scanner, children, ranges).await?
    } else {
        Conjuncts::default()
    };
    let children = if group { &grouped.children } else { children };
    // A nested AND shadows only the bounds it pairs itself. Keep outer
    // proofs available without copying potentially large bitmaps.
    let inherited;
    let paired = if grouped.paired.is_empty() {
        paired
    } else {
        inherited = grouped
            .paired
            .iter()
            .map(|(p, rows)| (p, rows))
            .chain(paired.iter().copied())
            .collect::<Vec<_>>();
        &inherited
    };
    let mut deferred = Vec::new();
    let mut exact = None;
    for child in children {
        match Box::pin(proven_rows(scanner, child, ranges, non_null, paired)).await? {
            Proof::Rows(mut rows) => {
                if let Some(previous) = exact {
                    if and {
                        rows &= previous;
                    } else {
                        rows |= previous;
                    }
                }
                if and && rows.is_empty() && non_null.is_empty() {
                    return Ok(Proof::Rows(rows));
                }
                exact = Some(rows);
            }
            proof => deferred.push(proof),
        }
    }
    // An unrelated arm (e.g. an independent B-tree match) can admit
    // rows outside the bounded hits. Probe the outer leaf only then.
    for (bound, mut confirmed) in grouped.open {
        if exact
            .as_ref()
            .is_some_and(|rows| rows.is_subset(&confirmed))
        {
            continue;
        }
        if let Some(rows) = exact_rows(scanner, &bound, ranges).await? {
            confirmed |= rows;
        }
        if let Some(previous) = exact {
            confirmed &= previous;
        }
        exact = Some(confirmed);
    }
    if deferred.is_empty() {
        return Ok(Proof::Rows(exact.unwrap_or_default()));
    }
    deferred.extend(exact.map(Proof::Rows));
    Ok(if and {
        Proof::And(deferred)
    } else {
        Proof::Or(deferred)
    })
}

const CANDIDATES_FACTOR: &str = "vector-index.post-filter.candidates-factor";

pub(super) fn candidates_factor(options: &HashMap<String, String>) -> crate::Result<usize> {
    match options.get(CANDIDATES_FACTOR) {
        None => Ok(10),
        Some(value) => value
            .parse::<usize>()
            .ok()
            .filter(|n| *n > 0 && *n <= i32::MAX as usize)
            .ok_or_else(|| crate::Error::ConfigInvalid {
                message: format!(
                    "{CANDIDATES_FACTOR} must be between 1 and {}, got {value}",
                    i32::MAX
                ),
            }),
    }
}

pub(super) fn candidate_limit(
    top_k: usize,
    factor: usize,
    required: usize,
    shard_size: u64,
) -> usize {
    top_k
        .saturating_mul(factor)
        .max(required)
        .min(usize::try_from(shard_size).unwrap_or(usize::MAX))
        .min(i32::MAX as usize)
}

// Bound retained candidate maps as well as native scratch allocations.
const MAX_BATCH_CANDIDATES: usize = 1 << 20;

pub(super) fn batch_size(candidate_limit: usize) -> usize {
    (MAX_BATCH_CANDIDATES / candidate_limit.max(1)).max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skip_exact_search_only_when_every_query_covers_its_eligible_hits() {
        let hits = Arc::new([2, 5].into_iter().collect::<RoaringTreemap>());
        let mut query = VectorSearch::new(vec![0.0, 1.0], 10, "embedding".into()).unwrap();
        query.set_shared_include_row_ids(Arc::new([2].into_iter().collect()));
        let queries = [query.clone(), query];
        let covered = additional_queries(&queries, &[1, 1], Some(&hits), |_, ids| {
            ids.len() == 1 && ids.contains(2)
        });
        assert!(covered.is_none());
        let extra = additional_queries(&queries, &[1, 1], Some(&hits), |i, _| i == 0).unwrap();
        for query in extra {
            assert_eq!(query.limit, 1);
            assert_eq!(
                query
                    .effective_include_row_ids()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                vec![2]
            );
        }
    }

    #[test]
    fn batches_bound_candidate_maps_without_reducing_query_limits() {
        assert_eq!(batch_size(1000), 1048);
        assert_eq!(batch_size(usize::MAX), 1);
        assert_eq!(batch_size(1), MAX_BATCH_CANDIDATES);
    }

    #[test]
    fn count_uses_original_top_k_and_preserves_required_allowance() {
        assert_eq!(candidates_factor(&HashMap::new()).unwrap(), 10);
        assert_eq!(candidate_limit(2, 10, 6, 1000), 20);
        assert_eq!(candidate_limit(2, 1, 6, 1000), 6);
        assert_eq!(candidate_limit(2, 10, 6, 12), 12);
        assert_eq!(
            candidate_limit(usize::MAX, 10, 6, u64::MAX),
            i32::MAX as usize
        );
        assert_eq!(candidate_limit(2, 10, 6, 0), 0);
        for value in ["0", "-1", "abc", "2147483648"] {
            assert!(
                candidates_factor(&HashMap::from([(CANDIDATES_FACTOR.into(), value.into())]))
                    .is_err()
            );
        }
    }
    #[test]
    fn task_literal_transport_preserves_decimal() {
        use crate::spec::Datum;
        let decimal = Datum::Decimal {
            unscaled: i128::MAX,
            precision: 38,
            scale: 2,
        };
        let encoded = serde_json::to_value(&decimal).unwrap();
        assert_eq!(serde_json::from_value::<Datum>(encoded).unwrap(), decimal);
    }
}
