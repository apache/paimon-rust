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

//! Predicate orchestration and index-query planning.

use super::all_match::all_matching_entries;
use super::entry::{
    bitmap_meta_may_match, bitmap_meta_may_match_between, is_floating_point,
    multivalue_meta_may_match, sorted_entry_meta, GlobalIndexEntry, GlobalIndexFileKind,
};
use super::predicates::{
    entries_support_predicate, is_global_index_supported_op, is_multivalue_predicate,
    prune_redundant_not_null,
};
use super::query_plan::{
    fallback_plan_evaluates_entry, requires_fallback_scan, EntryQueryPlan, FallbackScanPlan,
};
#[cfg(test)]
use super::row_ranges::unindexed_ranges_for_coverage;
use super::row_ranges::{intersect_sorted_ranges, IndexRows};
use super::GlobalIndexScanner;
use crate::btree::key_serde::normalize_key_literal;
use crate::btree::query::extract_between;
use crate::btree::{make_key_comparator, serialize_datum, MAX_INTERVALS};
#[cfg(test)]
use crate::spec::GlobalIndexSearchMode;
use crate::spec::{DataField, DataType, Datum, Predicate, PredicateOperator};
use crate::table::bitmap_global_index_format::is_bitmap_floating_residual_sensitive_op;
use crate::table::bitmap_global_index_format::{
    array_child_keys, make_bitmap_key_comparator, serialize_bitmap_datum,
};
use crate::table::source::exclude_row_ranges;
use crate::table::RowRange;
use crate::{Error, Result};
use futures::{StreamExt, TryStreamExt};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;

type EvaluateFuture<'a> = std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<Option<GlobalIndexScanResult>>> + Send + 'a>,
>;

type PredicateTuple<'a> = (PredicateOperator, &'a [Datum], &'a DataType);

fn is_range_pair(predicates: &[PredicateTuple<'_>]) -> bool {
    use PredicateOperator::{Gt, GtEq, Lt, LtEq};
    let [first, second] = predicates else {
        return false;
    };
    matches!(
        (first.0, second.0),
        (Gt | GtEq, Lt | LtEq) | (Lt | LtEq, Gt | GtEq)
    ) && extract_between(predicates).0.is_some()
}

enum AndFieldResult {
    Declined,
    Evaluated(GlobalIndexScanResult),
    Empty(usize, GlobalIndexScanResult),
}

pub(super) struct GlobalIndexScanResult {
    pub(super) rows: IndexRows,
    // Track which indexes contributed for planner assertions only.
    #[cfg(test)]
    pub(super) evaluated_field_ids: HashSet<i32>,
    pub(super) indexed_coverage: Vec<RowRange>,
    /// False if a surviving predicate was skipped or needs a residual check
    /// for all hits. An empty AND is exact within its own coverage.
    pub(super) fully_evaluated: bool,
    /// Candidates that still need a data check, such as bitmap floating
    /// ranges, negations and timestamps indexed in an unknown build zone.
    pub(super) candidate_ranges: Vec<RowRange>,
    /// Shards of lossy string readers used by nonempty branches. Java checks
    /// these against the final matches, after all AND and OR operations.
    pub(super) string_candidates: Vec<RowRange>,
}

impl GlobalIndexScanResult {
    fn intersect_conjunct(combined: &mut Option<Self>, mut conjunct: Self) {
        if let Some(previous) = combined.take() {
            conjunct.rows = previous.rows.intersect(conjunct.rows);
            conjunct.indexed_coverage =
                intersect_sorted_ranges(&previous.indexed_coverage, &conjunct.indexed_coverage);
            #[cfg(test)]
            conjunct
                .evaluated_field_ids
                .extend(previous.evaluated_field_ids);
            conjunct.fully_evaluated &= previous.fully_evaluated;
            conjunct.candidate_ranges.extend(previous.candidate_ranges);
            conjunct
                .string_candidates
                .extend(previous.string_candidates);
        }
        *combined = Some(conjunct);
    }

    fn finish_and(mut self) -> Self {
        if self.rows.is_empty() {
            // An empty candidate set proves the AND false within its coverage.
            self.fully_evaluated = true;
            self.candidate_ranges.clear();
            self.string_candidates.clear();
        } else {
            self.candidate_ranges = candidates_within(self.candidate_ranges, &self.rows.ranges);
        }
        self
    }
}

/// Row ranges, indexed coverage, whether every predicate was evaluated, and
/// the candidate-only part of the row ranges.
type LeafResult = (IndexRows, Vec<RowRange>, bool, Vec<RowRange>);

/// Candidate ranges restricted to rows that are still in `row_ranges`.
fn candidates_within(candidates: Vec<RowRange>, row_ranges: &[RowRange]) -> Vec<RowRange> {
    if candidates.is_empty() {
        return candidates;
    }
    intersect_sorted_ranges(&crate::table::merge_row_ranges(candidates), row_ranges)
}

pub(super) async fn try_fold_bounded<T, Fut, Acc, Fold>(
    futures: impl IntoIterator<Item = Fut>,
    max_concurrency: usize,
    mut accumulator: Acc,
    mut fold: Fold,
) -> Result<Acc>
where
    Fut: Future<Output = Result<T>>,
    Fold: FnMut(&mut Acc, T),
{
    debug_assert!(max_concurrency > 0);
    let stream = futures::stream::iter(futures).buffer_unordered(max_concurrency);
    futures::pin_mut!(stream);
    while let Some(value) = stream.try_next().await? {
        fold(&mut accumulator, value);
    }
    Ok(accumulator)
}

impl GlobalIndexScanner {
    pub(super) fn coalesced_or_interval_limit(&self, children: &[Predicate]) -> Option<usize> {
        let Predicate::And(parts) = children.first()? else {
            return None;
        };
        let (
            Some(Predicate::Leaf { column: first, .. }),
            Some(Predicate::Leaf { column: second, .. }),
        ) = (parts.first(), parts.get(1))
        else {
            return None;
        };
        let first_id = self
            .schema_fields
            .iter()
            .find(|field| field.name() == first)?
            .id();
        let second_id = self
            .schema_fields
            .iter()
            .find(|field| field.name() == second)?
            .id();
        self.composite_entries
            .iter()
            .any(|(ids, _)| ids.contains(&first_id) && ids.contains(&second_id))
            .then_some(MAX_INTERVALS)
    }

    // (a = 1 AND b IN S) OR (a = 2 AND b IN S) is exactly
    // (a IN (1, 2) AND b IN S). Leave uneven locator sets untouched.
    pub(super) fn coalesce_equal_or_arms(
        children: &[Predicate],
        max_intervals: Option<usize>,
    ) -> Option<Predicate> {
        if children.len() < 2 {
            return None;
        }
        let mut common = None;
        let mut equalities = Vec::with_capacity(children.len());
        for child in children {
            let Predicate::And(parts) = child else {
                return None;
            };
            if parts.len() != 2 {
                return None;
            }
            let (eq, other) = if matches!(&parts[0], Predicate::Leaf { op: PredicateOperator::Eq, literals, .. } if literals.len() == 1)
            {
                (&parts[0], &parts[1])
            } else {
                (&parts[1], &parts[0])
            };
            let Predicate::Leaf {
                column,
                index,
                data_type,
                op: PredicateOperator::Eq,
                literals,
            } = eq
            else {
                return None;
            };
            if literals.len() != 1
                || !matches!(
                    other,
                    Predicate::Leaf {
                        op: PredicateOperator::In,
                        ..
                    }
                )
            {
                return None;
            }
            if let Some((first_column, first_index, first_type, first_other)) = &common {
                if column != first_column
                    || index != first_index
                    || data_type != first_type
                    || other != first_other
                {
                    return None;
                }
            } else {
                common = Some((column.clone(), *index, data_type.clone(), other.clone()));
            }
            equalities.push(literals[0].clone());
        }
        let (column, index, data_type, other) = common?;
        let Predicate::Leaf {
            literals: other_values,
            ..
        } = &other
        else {
            unreachable!();
        };
        // A composite plan drops the second key column if the Cartesian
        // product exceeds its interval cap. Keep the original point lookups
        // so a small fallback-scan budget cannot discard that index entirely.
        if max_intervals.is_some_and(|limit| {
            !other_values.is_empty() && equalities.len() > limit / other_values.len()
        }) {
            return None;
        }
        Some(Predicate::and(vec![
            Predicate::Leaf {
                column,
                index,
                data_type,
                op: PredicateOperator::In,
                literals: equalities,
            },
            other,
        ]))
    }

    /// Coalesce OR arms that differ only in an indexed BTree equality. The
    /// unindexed conjuncts remain in the table reader's residual predicate.
    fn batched_or_btree_eq(&self, children: &[Predicate]) -> Result<Option<Predicate>> {
        if children.len() < 2 || !self.composite_entries.is_empty() {
            return Ok(None);
        }

        let mut first_equality: Option<Predicate> = None;
        let mut values = Vec::with_capacity(children.len());
        for child in children {
            let Predicate::And(conjuncts) = child else {
                return Ok(None);
            };
            let mut equality = None;
            let mut has_residual = false;
            for conjunct in conjuncts {
                let Predicate::Leaf {
                    column,
                    op,
                    literals,
                    ..
                } = conjunct
                else {
                    return Ok(None);
                };
                let indexed = self
                    .find_field_id_by_name(column)?
                    .and_then(|field_id| self.entries_for_field(field_id));
                let Some(entries) = indexed else {
                    has_residual = true;
                    continue;
                };
                if *op != PredicateOperator::Eq
                    || literals.len() != 1
                    || equality.is_some()
                    || !entries
                        .iter()
                        .all(|entry| entry.index_type == GlobalIndexFileKind::BTree)
                {
                    return Ok(None);
                }
                equality = Some(conjunct);
            }
            let Some(equality) = equality else {
                return Ok(None);
            };
            if !has_residual {
                return Ok(None);
            }
            if let Some(first) = &first_equality {
                let (
                    Predicate::Leaf {
                        column: first_column,
                        index: first_index,
                        data_type: first_type,
                        ..
                    },
                    Predicate::Leaf {
                        column,
                        index,
                        data_type,
                        ..
                    },
                ) = (first, equality)
                else {
                    unreachable!();
                };
                if first_column != column || first_index != index || first_type != data_type {
                    return Ok(None);
                }
            } else {
                first_equality = Some(equality.clone());
            }
            let Predicate::Leaf { literals, .. } = equality else {
                unreachable!();
            };
            values.push(literals[0].clone());
        }

        let Some(mut batched) = first_equality else {
            return Ok(None);
        };
        if let Predicate::Leaf { op, literals, .. } = &mut batched {
            *op = PredicateOperator::In;
            *literals = values;
        }
        Ok(Some(batched))
    }

    fn predicate_within_fields(
        &self,
        predicate: &Predicate,
        fields: &HashSet<i32>,
    ) -> Result<bool> {
        match predicate {
            Predicate::NestedLeaf { .. } => Ok(false),
            Predicate::Leaf { column, op, .. } => Ok(!op.is_text_match()
                && self
                    .find_field_id_by_name(column)?
                    .is_some_and(|id| fields.contains(&id))),
            Predicate::And(children) | Predicate::Or(children) => {
                if children.is_empty() {
                    return Ok(false);
                }
                for child in children {
                    if !self.predicate_within_fields(child, fields)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Predicate::Not(inner) => self.predicate_within_fields(inner, fields),
            Predicate::AlwaysTrue | Predicate::AlwaysFalse => Ok(false),
        }
    }

    pub(super) fn indexed_leaf(
        &self,
        column: &str,
        op: PredicateOperator,
        literals: &[Datum],
    ) -> Option<(i32, &[GlobalIndexEntry])> {
        if !is_global_index_supported_op(op) {
            return None;
        }
        let id = crate::table::find_field_id_by_name(&self.schema_fields, column)?;
        let entries = self.entries_for_field(id)?;
        entries_support_predicate(entries, op, literals).then_some((id, entries))
    }

    /// Evaluate a predicate against the global indexes and return matching row ranges.
    /// Returns `None` if the predicate cannot be evaluated by the global index.
    pub(super) fn evaluate<'a>(&'a self, predicate: &'a Predicate) -> EvaluateFuture<'a> {
        #[cfg(test)]
        if let Some(probe) = &self.query_io_probe {
            probe
                .evaluate_futures
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        Box::pin(async move {
            if let Predicate::And(children) = predicate {
                let mut changed = false;
                let normalized = children
                    .iter()
                    .map(|child| {
                        if let Predicate::Or(arms) = child {
                            if let Some(coalesced) = Self::coalesce_equal_or_arms(
                                arms,
                                self.coalesced_or_interval_limit(arms),
                            ) {
                                changed = true;
                                return coalesced;
                            }
                        }
                        child.clone()
                    })
                    .collect();
                if changed {
                    return self.evaluate(&Predicate::and(normalized)).await;
                }
            }
            if let Predicate::Or(children) = predicate {
                if let Some(coalesced) = Self::coalesce_equal_or_arms(
                    children,
                    self.coalesced_or_interval_limit(children),
                ) {
                    return self.evaluate(&coalesced).await;
                }
            }
            if !matches!(predicate, Predicate::And(_)) {
                if let Some(composite) = self.evaluate_composite(predicate).await? {
                    return Ok(Some(composite.result));
                }
            }
            match predicate {
                Predicate::NestedLeaf {
                    root,
                    path,
                    op,
                    literals,
                    ..
                } if matches!(root.data_type(), DataType::Array(_))
                    && is_multivalue_predicate(*op) =>
                {
                    let [child] = path.as_slice() else {
                        return Ok(None);
                    };
                    self.evaluate_array_child(root.id(), child, *op, literals)
                        .await
                }
                Predicate::Leaf {
                    column,
                    op,
                    literals,
                    data_type,
                    ..
                } => {
                    let Some((field_id, entries)) = self.indexed_leaf(column, *op, literals) else {
                        return Ok(None);
                    };
                    let predicates = [(*op, literals.as_slice(), data_type)];
                    let selected_entries = self.entries_for_predicates(entries, &predicates);
                    self.evaluate_field(field_id, &selected_entries, &predicates)
                        .await
                }
                Predicate::And(_) => {
                    let mut children = predicate.clone().split_and();
                    prune_redundant_not_null(&mut children, &self.schema_fields);
                    let mut combined = None;
                    loop {
                        let remaining_predicate = Predicate::And(children.clone());
                        let Some(composite) = self.evaluate_composite(&remaining_predicate).await?
                        else {
                            break;
                        };
                        let result = composite.result;
                        if result.rows.is_empty() {
                            return Ok(Some(result.finish_and()));
                        }
                        GlobalIndexScanResult::intersect_conjunct(&mut combined, result);
                        // Java keeps suffix constraints on this tuple as data
                        // filters, then continues planning independent indexes.
                        let previous_len = children.len();
                        let mut remaining = Vec::new();
                        for child in children {
                            if !self.predicate_within_fields(&child, &composite.key_field_ids)? {
                                remaining.push(child);
                            }
                        }
                        children = remaining;
                        if children.len() == previous_len || children.is_empty() {
                            break;
                        }
                    }
                    let mut leaf_groups = HashMap::new();
                    let mut non_leaf_positions = Vec::new();
                    let mut declined = false;
                    let mut remaining = children.iter_mut().enumerate().peekable();
                    while let Some((mut position, child)) = remaining.next() {
                        let Predicate::Leaf {
                            column,
                            index,
                            op,
                            literals,
                            data_type,
                        } = child
                        else {
                            non_leaf_positions.push(position);
                            continue;
                        };
                        let Some((field_id, entries)) = self.indexed_leaf(column, *op, literals)
                        else {
                            // An unindexed leaf cannot change coverage or justify
                            // rechecking other fields for an empty conjunct.
                            if self.composite_entries.is_empty() {
                                declined = true;
                            } else {
                                non_leaf_positions.push(position);
                            }
                            continue;
                        };
                        // Java treats each adjacent run of bitmap inequalities as one NOT IN.
                        let bitmap_exclusion =
                            matches!(*op, PredicateOperator::NotEq | PredicateOperator::NotIn)
                                && entries
                                    .iter()
                                    .all(|e| e.index_type == GlobalIndexFileKind::Bitmap);
                        if bitmap_exclusion
                            && *op == PredicateOperator::NotEq
                            && literals.len() == 1
                        {
                            while let Some((
                                next_position,
                                Predicate::Leaf {
                                    column: next_column,
                                    index: next_index,
                                    data_type: next_type,
                                    op: PredicateOperator::NotEq,
                                    literals: next_literals,
                                },
                            )) = remaining.peek_mut()
                            {
                                if next_column != column
                                    || next_index != index
                                    || next_type != data_type
                                    || next_literals.len() != 1
                                {
                                    break;
                                }
                                *op = PredicateOperator::NotIn;
                                literals.append(next_literals);
                                // The next bound is adjacent to the end of this run.
                                position = *next_position;
                                remaining.next();
                            }
                        }
                        // Two text predicates on the same field can use different shards.
                        let analyzer = if op.is_text_match() {
                            Some(crate::ftindex::term_match_literals(literals)?.1)
                        } else {
                            None
                        };
                        let (_, group, only_exclusions) = leaf_groups
                            .entry((field_id, analyzer))
                            .or_insert_with(|| (entries, Vec::new(), true));
                        *only_exclusions &= bitmap_exclusion;
                        group.push((position, (*op, literals.as_slice(), &*data_type)));
                    }

                    // Evaluate independent groups concurrently, sharing readers within each group.
                    let scalar_only = combined.is_none() && non_leaf_positions.is_empty();
                    let only_group = scalar_only && leaf_groups.len() == 1;
                    // An independent empty proof cannot change a shared domain.
                    // Compare it once, only after a grouped lookup returns empty.
                    let shared = std::sync::OnceLock::new();
                    let same_coverage = |ranges: &[RowRange]| {
                        use GlobalIndexFileKind::{BTree, Bitmap};
                        if !scalar_only || only_group {
                            return only_group;
                        }
                        *shared.get_or_init(|| {
                            leaf_groups.values().all(|(entries, ..)| {
                                // Mixed index families can select different subsets per operator.
                                entries
                                    .iter()
                                    .all(|e| matches!(e.index_type, BTree | Bitmap))
                                    && super::composite::coverage(entries) == ranges
                            })
                        })
                    };
                    let mut leaf_futures = Vec::with_capacity(leaf_groups.len());
                    // Keep bounds with exclusions so they prune the same shards.
                    // When only bitmap exclusions remain, evaluate separate runs
                    // just once each to preserve their individual empty proofs.
                    let groups = leaf_groups.iter().flat_map(
                        |(&(id, _), (entries, predicates, only_exclusions))| {
                            let size = if *only_exclusions && !only_group {
                                1
                            } else {
                                predicates.len()
                            };
                            predicates
                                .chunks(size)
                                .map(move |group| (id, *entries, group))
                        },
                    );
                    for (field_id, entries, predicates) in groups {
                        let position = predicates[0].0;
                        let mut selected_predicates = predicates
                            .iter()
                            .map(|(_, tuple)| *tuple)
                            .collect::<Vec<_>>();
                        let mut selected_entries =
                            self.entries_for_predicates(entries, &selected_predicates);
                        if selected_entries.is_empty() {
                            // Each leaf already has an index, but their index families may differ.
                            selected_predicates.truncate(1);
                            selected_entries =
                                self.entries_for_predicates(entries, &selected_predicates);
                        }
                        let group_fully_evaluated = selected_predicates.len() == predicates.len();
                        leaf_futures.push(async move {
                            let Some(mut result) = self
                                .evaluate_field(field_id, &selected_entries, &selected_predicates)
                                .await?
                            else {
                                return Ok(AndFieldResult::Declined);
                            };
                            if result.rows.is_empty() {
                                if selected_predicates.len() == 1
                                    || is_range_pair(&selected_predicates)
                                {
                                    return Ok(AndFieldResult::Empty(position, result));
                                }
                                // The batch may be empty only because its hits
                                // do not intersect. Recheck when individual
                                // lookups could change the AND's coverage.
                                if selected_entries.len() != entries.len()
                                    || !same_coverage(&result.indexed_coverage)
                                {
                                    if let Some((position, proof)) = self
                                        .first_empty_field_conjunct(field_id, entries, predicates)
                                        .await
                                    {
                                        return Ok(AndFieldResult::Empty(position, proof));
                                    }
                                }
                            }
                            result.fully_evaluated &= group_fully_evaluated;
                            Ok(AndFieldResult::Evaluated(result))
                        });
                    }
                    let leaf_group_count = leaf_futures.len();
                    let (mut combined, empty_group, mut declined) = try_fold_bounded(
                        leaf_futures,
                        leaf_group_count.max(1),
                        (combined, None::<(usize, GlobalIndexScanResult)>, declined),
                        |(combined, empty_group, declined), result| match result {
                            AndFieldResult::Empty(position, result) => {
                                if empty_group
                                    .as_ref()
                                    .is_none_or(|(first, _)| position < *first)
                                {
                                    *empty_group = Some((position, result));
                                    *combined = None;
                                }
                            }
                            AndFieldResult::Evaluated(result) if empty_group.is_none() => {
                                GlobalIndexScanResult::intersect_conjunct(combined, result);
                            }
                            AndFieldResult::Evaluated(_) => {}
                            AndFieldResult::Declined => *declined = true,
                        },
                    )
                    .await?;

                    // Keep the first empty result in plan order even when scalar
                    // groups finish out of order.
                    let end = empty_group.as_ref().map_or(children.len(), |(pos, _)| *pos);
                    let positions = non_leaf_positions.into_iter().take_while(|&pos| pos < end);
                    let stream = futures::stream::iter(positions)
                        .map(|position| self.evaluate(&children[position]))
                        .buffered(self.global_index_thread_num);
                    futures::pin_mut!(stream);
                    while let Some(result) = stream.try_next().await? {
                        match result {
                            Some(result) if result.rows.is_empty() => {
                                return Ok(Some(result.finish_and()));
                            }
                            Some(result) if empty_group.is_none() => {
                                GlobalIndexScanResult::intersect_conjunct(&mut combined, result);
                            }
                            Some(_) => {}
                            None => declined = true,
                        }
                    }

                    if let Some((_, result)) = empty_group {
                        return Ok(Some(result.finish_and()));
                    }
                    Ok(combined.map(|mut result| {
                        result.fully_evaluated &= !declined;
                        result.finish_and()
                    }))
                }
                Predicate::Or(children) => {
                    if let Some(batched) = self.batched_or_btree_eq(children)? {
                        if let Some(mut result) = self.evaluate(&batched).await? {
                            // A miss rules out every arm before its unindexed residual.
                            result.fully_evaluated = result.rows.is_empty();
                            return Ok(Some(result));
                        }
                    }
                    let mut all_ranges = IndexRows::default();
                    let mut candidate_ranges = Vec::new();
                    let mut string_candidates = Vec::new();
                    // Rows some arm proves match. Another arm's candidates must not
                    // turn them back into candidates.
                    let mut exact_ranges = Vec::new();
                    let mut fully_evaluated = true;
                    #[cfg(test)]
                    let mut evaluated_field_ids = HashSet::new();
                    let mut indexed_coverage: Option<Vec<RowRange>> = None;
                    let stream = futures::stream::iter(0..children.len())
                        .map(|index| self.evaluate(&children[index]))
                        .buffered(self.global_index_thread_num);
                    futures::pin_mut!(stream);
                    while let Some(result) = stream.try_next().await? {
                        match result {
                            Some(child_result) => {
                                fully_evaluated &= child_result.fully_evaluated;
                                if child_result.fully_evaluated && !self.defer_bitmap_ranges {
                                    if child_result.candidate_ranges.is_empty() {
                                        exact_ranges
                                            .extend(child_result.rows.ranges.iter().cloned());
                                    } else {
                                        exact_ranges.extend(exclude_row_ranges(
                                            &child_result.rows.ranges,
                                            &child_result.candidate_ranges,
                                        ));
                                    }
                                }
                                all_ranges.extend(child_result.rows);
                                candidate_ranges.extend(child_result.candidate_ranges);
                                string_candidates.extend(child_result.string_candidates);
                                #[cfg(test)]
                                evaluated_field_ids.extend(child_result.evaluated_field_ids);
                                indexed_coverage = Some(match indexed_coverage {
                                    None => child_result.indexed_coverage,
                                    Some(existing) => intersect_sorted_ranges(
                                        &existing,
                                        &child_result.indexed_coverage,
                                    ),
                                });
                            }
                            None => return Ok(None),
                        }
                    }
                    let rows = all_ranges.merged();
                    Ok(Some(GlobalIndexScanResult {
                        string_candidates,
                        candidate_ranges: exclude_row_ranges(
                            &candidates_within(candidate_ranges, &rows.ranges),
                            &exact_ranges,
                        ),
                        rows,
                        #[cfg(test)]
                        evaluated_field_ids,
                        indexed_coverage: indexed_coverage.unwrap_or_default(),
                        fully_evaluated,
                    }))
                }
                _ => Ok(None),
            }
        })
    }

    async fn evaluate_array_child(
        &self,
        field_id: i32,
        child: &DataField,
        op: PredicateOperator,
        literals: &[Datum],
    ) -> Result<Option<GlobalIndexScanResult>> {
        let Some(entries) = self.entries_for_field(field_id) else {
            return Ok(None);
        };
        if op == PredicateOperator::ArrayContainsAll && literals.is_empty() {
            return Ok(None);
        }
        // Encoding a child key as VARBINARY erases its LTZ type. Keep the
        // original predicate for the same coverage-only evaluation as a
        // scalar LTZ leaf. All key shards for a range share child coverage.
        if !self.verified_source
            && (child.data_type().contains_ltz() || self.historical_ltz.contains(&child.id()))
            && !literals.is_empty()
        {
            let (covered, _) = super::entry::array_child_entries(entries, child.id(), false);
            if covered.is_empty() {
                return Ok(None);
            }
            return self
                .evaluate_field(child.id(), &covered, &[(op, literals, child.data_type())])
                .await;
        }
        let Some((binary, keys)) = array_child_keys(child, op, literals) else {
            return Ok(None);
        };
        // Empty overlap has an exact empty answer in the covered shards.
        let op = if keys.is_empty() {
            PredicateOperator::ArraysOverlap
        } else {
            op
        };
        let (whole, split) = super::entry::array_child_entries(
            entries,
            child.id(),
            op == PredicateOperator::ArrayContainsAll && keys.len() > 1,
        );
        if whole.is_empty() && split.is_empty() {
            return Ok(None);
        }
        // Only ranges split by key need a union across files before intersecting keys.
        let mut split_matches: Option<GlobalIndexScanResult> = None;
        if !split.is_empty() {
            let mut seen = HashSet::new();
            for key in &keys {
                if matches!(key, Datum::Bytes(bytes) if !seen.insert(bytes)) {
                    continue;
                }
                let lookup = [(
                    PredicateOperator::ArrayContains,
                    std::slice::from_ref(key),
                    &binary,
                )];
                let Some(mut result) = self.evaluate_field(field_id, &split, &lookup).await? else {
                    return Ok(None);
                };
                if let Some(previous) = split_matches {
                    result.rows = previous.rows.intersect(result.rows);
                    result.fully_evaluated &= previous.fully_evaluated;
                    result.candidate_ranges.extend(previous.candidate_ranges);
                    result.candidate_ranges =
                        candidates_within(result.candidate_ranges, &result.rows.ranges);
                }
                split_matches = Some(result);
            }
        }
        if whole.is_empty() {
            return Ok(split_matches);
        }
        let Some(mut result) = self
            .evaluate_field(field_id, &whole, &[(op, &keys, &binary)])
            .await?
        else {
            return Ok(None);
        };
        if let Some(split) = split_matches {
            result.rows.extend(split.rows);
            result.rows = result.rows.merged();
            result.fully_evaluated &= split.fully_evaluated;
            result.candidate_ranges.extend(split.candidate_ranges);
            result.candidate_ranges = crate::table::merge_row_ranges(result.candidate_ranges);
            result.indexed_coverage.extend(split.indexed_coverage);
            result.indexed_coverage = crate::table::merge_row_ranges(result.indexed_coverage);
        }
        Ok(Some(result))
    }

    async fn evaluate_field(
        &self,
        field_id: i32,
        entries: &[&GlobalIndexEntry],
        predicates: &[PredicateTuple<'_>],
    ) -> Result<Option<GlobalIndexScanResult>> {
        let Some((mut rows, indexed_coverage, mut fully_evaluated, candidate_ranges)) =
            self.evaluate_leaf(field_id, entries, predicates).await?
        else {
            return Ok(None);
        };
        // Apply visibility before combining branches. A deleted-only AND
        // must not make a sibling OR match on the same BTree shard lossy.
        if let Some(live) = &self.search_ranges {
            rows.ranges = intersect_sorted_ranges(&rows.ranges, live);
        }
        let mut string_candidates = Vec::new();
        if !rows.is_empty()
            && predicates.iter().any(|(op, ..)| {
                matches!(
                    op,
                    PredicateOperator::Contains
                        | PredicateOperator::EndsWith
                        | PredicateOperator::Like
                )
            })
        {
            if self.search_ranges.is_some() {
                // FilteredRowIdReader considers only readers covering surviving
                // matches. Keep lossy ranges through subsequent AND intersections.
                let lossy = self
                    .entries_for_field(field_id)
                    .into_iter()
                    .flatten()
                    .filter(|file| match file.index_type {
                        GlobalIndexFileKind::Bitmap => false,
                        GlobalIndexFileKind::FM => predicates.iter().any(|(op, ..)| {
                            matches!(op, PredicateOperator::EndsWith | PredicateOperator::Like)
                        }),
                        _ => true,
                    })
                    .map(|file| RowRange::new(file.row_range_start, file.row_range_end));
                string_candidates.extend(lossy);
            } else {
                fully_evaluated = false;
            }
        }
        Ok(Some(GlobalIndexScanResult {
            rows,
            string_candidates,
            #[cfg(test)]
            evaluated_field_ids: HashSet::from([field_id]),
            indexed_coverage,
            fully_evaluated,
            candidate_ranges,
        }))
    }

    async fn first_empty_field_conjunct(
        &self,
        field_id: i32,
        entries: &[GlobalIndexEntry],
        predicates: &[(usize, PredicateTuple<'_>)],
    ) -> Option<(usize, GlobalIndexScanResult)> {
        use GlobalIndexFileKind::{BTree, Bitmap};
        use PredicateOperator::{NotEq, NotIn};

        let mut pending: VecDeque<_> = predicates.iter().copied().collect();
        // Adjacent conditions on the same sorted field have identical coverage.
        // Try prunable bounds before a negation that would read every shard.
        if entries
            .iter()
            .all(|e| matches!(e.index_type, Bitmap | BTree))
        {
            for run in pending
                .make_contiguous()
                .chunk_by_mut(|a, b| a.0 + 1 == b.0)
            {
                run.sort_by_key(|(_, (op, ..))| matches!(op, NotEq | NotIn));
            }
        }
        while let Some((position, predicate)) = pending.pop_front() {
            // Java treats a compatible pair of range bounds as one lookup.
            let mut query = vec![predicate];
            if let Some(index) = pending
                .iter()
                .position(|(_, other)| is_range_pair(&[predicate, *other]))
            {
                query.push(pending.remove(index)?.1);
            }
            let selected = self.entries_for_predicates(entries, &query);
            if selected.is_empty() {
                continue;
            }
            // A failed recheck leaves the original grouped proof usable.
            let lookup = self
                .evaluate_field(field_id, &selected, &query)
                .await
                .ok()?;
            if let Some(proof) = lookup.filter(|result| result.rows.is_empty()) {
                return Some((position, proof));
            }
        }
        None
    }

    /// Evaluate multiple predicates against the same set of index entries.
    /// Opens each file once and evaluates all predicates, intersecting results.
    /// Detects between patterns (GtEq/Gt + LtEq/Lt) and merges them into a single range query.
    async fn evaluate_leaf(
        &self,
        field_id: i32,
        entries: &[&GlobalIndexEntry],
        predicates: &[(PredicateOperator, &[Datum], &DataType)],
    ) -> Result<Option<LeafResult>> {
        let Some(normalized_predicates) = predicates
            .iter()
            .map(|(op, literals, data_type)| {
                let key_type = if is_multivalue_predicate(*op) {
                    let DataType::Array(array) = data_type else {
                        return Err(Error::DataInvalid {
                            message: format!(
                                "Array global-index predicate {op} requires an ARRAY field type"
                            ),
                            source: None,
                        });
                    };
                    array.element_type()
                } else {
                    *data_type
                };
                let mut literals = Cow::Borrowed(*literals);
                if matches!(
                    key_type,
                    DataType::Decimal(_)
                        | DataType::Timestamp(_)
                        | DataType::LocalZonedTimestamp(_)
                ) {
                    for literal in literals.to_mut() {
                        if !normalize_key_literal(literal, key_type) {
                            return Ok(None);
                        }
                    }
                }
                Ok(Some((*op, literals, key_type)))
            })
            .collect::<Result<Option<Vec<_>>>>()?
        else {
            return Ok(None);
        };
        let predicates = normalized_predicates
            .iter()
            .map(|(op, literals, data_type)| (*op, literals.as_ref(), *data_type))
            .collect::<Vec<_>>();
        let predicates = predicates.as_slice();
        // Try to detect between pattern and split into (between, remaining)
        let (between, remaining) = extract_between(predicates);

        let coverage = || {
            crate::table::merge_row_ranges(
                entries
                    .iter()
                    .map(|entry| RowRange::new(entry.row_range_start, entry.row_range_end))
                    .collect(),
            )
        };
        // Row-ID indexes record neither the source format nor the build
        // zone. Even a UTC reader can see keys built with a legacy ORC override.
        // Keep coverage for FAST prefilters, but verify these rows against data
        // before accepting or rejecting them. Nullness is zone-independent.
        if !self.verified_source
            && predicates.iter().any(|(op, _, ty)| {
                !matches!(op, PredicateOperator::IsNull | PredicateOperator::IsNotNull)
                    && (ty.contains_ltz() || self.historical_ltz.contains(&field_id))
            })
        {
            let ranges = coverage();
            let mut rows = IndexRows::default();
            rows.ranges.clone_from(&ranges);
            return Ok(Some((rows, ranges.clone(), true, ranges)));
        }
        if between.as_ref().is_some_and(|range| range.is_empty()) {
            return Ok(Some((IndexRows::default(), coverage(), true, Vec::new())));
        }

        let effective_predicates = if between.is_some() {
            &remaining
        } else {
            predicates
        };
        // A redundant conjunct is an identity independently of the other
        // predicates on this field. Do not decode its entire posting list.
        let predicate_all_matches = all_matching_entries(entries, effective_predicates);
        let between_all_matches = between
            .as_ref()
            .map(|range| {
                let endpoints = [
                    (
                        if range.from_inclusive {
                            PredicateOperator::GtEq
                        } else {
                            PredicateOperator::Gt
                        },
                        std::slice::from_ref(range.from),
                        range.data_type,
                    ),
                    (
                        if range.to_inclusive {
                            PredicateOperator::LtEq
                        } else {
                            PredicateOperator::Lt
                        },
                        std::slice::from_ref(range.to),
                        range.data_type,
                    ),
                ];
                let matches = all_matching_entries(entries, &endpoints);
                matches[0]
                    .iter()
                    .zip(&matches[1])
                    .map(|(lower, upper)| *lower && *upper)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_else(|| vec![false; entries.len()]);

        // Pre-compute comparators and serialized keys for file-level pruning per predicate
        let pruning_info: Vec<_> = effective_predicates
            .iter()
            .map(|(op, literals, data_type)| {
                let bounds = (*op == PredicateOperator::BBoxIntersects)
                    .then(|| crate::rtree::BoundingBox::from_literals(literals))
                    .transpose()
                    .map_err(|e| Error::DataInvalid {
                        message: "Invalid bbox predicate".into(),
                        source: Some(Box::new(e)),
                    })?;
                let btree_cmp = make_key_comparator(data_type);
                let btree_serialized = literals
                    .iter()
                    .map(|l| serialize_datum(l, data_type))
                    .collect::<Vec<_>>();
                let bitmap_cmp = make_bitmap_key_comparator(data_type);
                let bitmap_serialized = literals
                    .iter()
                    .map(|l| serialize_bitmap_datum(l, data_type))
                    .collect::<Vec<_>>();
                Ok((
                    bounds,
                    *op,
                    *data_type,
                    btree_cmp,
                    btree_serialized,
                    bitmap_cmp,
                    bitmap_serialized,
                ))
            })
            .collect::<Result<Vec<_>>>()?;

        let predicate_matches: Vec<Vec<bool>> = pruning_info
            .iter()
            .map(
                |(
                    bounds,
                    op,
                    data_type,
                    btree_cmp,
                    btree_serialized,
                    bitmap_cmp,
                    bitmap_serialized,
                )| {
                    entries
                        .iter()
                        .map(|entry| match entry.index_type {
                            GlobalIndexFileKind::BTree => {
                                sorted_entry_meta(entry).may_match(*op, btree_serialized, btree_cmp)
                            }
                            GlobalIndexFileKind::Bitmap => bitmap_meta_may_match(
                                sorted_entry_meta(entry),
                                *op,
                                data_type,
                                bitmap_serialized,
                                bitmap_cmp.as_ref(),
                            ),
                            GlobalIndexFileKind::Multivalue => multivalue_meta_may_match(
                                sorted_entry_meta(entry),
                                *op,
                                bitmap_serialized,
                                bitmap_cmp.as_ref(),
                            ),
                            GlobalIndexFileKind::RTree => {
                                let super::entry::GlobalIndexEntryMeta::RTree(_, footer) =
                                    &entry.meta
                                else {
                                    unreachable!("R-tree metadata")
                                };
                                match op {
                                    PredicateOperator::IsNull => footer.nulls > 0,
                                    PredicateOperator::IsNotNull => footer.non_nulls > 0,
                                    PredicateOperator::BBoxIntersects => bounds
                                        .as_ref()
                                        .is_some_and(|q| q.intersects(&footer.bounds)),
                                    _ => false,
                                }
                            }
                            GlobalIndexFileKind::FM | GlobalIndexFileKind::FullText => true,
                        })
                        .collect()
                },
            )
            .collect();
        let predicate_fallback_plans: Vec<Option<FallbackScanPlan>> = effective_predicates
            .iter()
            .enumerate()
            .map(|(i, (op, _, _))| {
                requires_fallback_scan(*op).then(|| {
                    self.fallback_scan_plan(
                        entries,
                        &predicate_matches[i]
                            .iter()
                            .zip(&predicate_all_matches[i])
                            .map(|(matches, all)| *matches && !all)
                            .collect::<Vec<_>>(),
                    )
                })
            })
            .collect();

        let between_matches_by_entry: Vec<bool> =
            match between.as_ref() {
                Some(b) => {
                    let btree_cmp = make_key_comparator(b.data_type);
                    let btree_from = serialize_datum(b.from, b.data_type);
                    let btree_to = serialize_datum(b.to, b.data_type);
                    let bitmap_cmp = make_bitmap_key_comparator(b.data_type);
                    let bitmap_from = serialize_bitmap_datum(b.from, b.data_type);
                    let bitmap_to = serialize_bitmap_datum(b.to, b.data_type);
                    entries
                        .iter()
                        .map(|entry| match entry.index_type {
                            GlobalIndexFileKind::BTree => sorted_entry_meta(entry)
                                .may_match_between(&btree_from, &btree_to, &btree_cmp),
                            GlobalIndexFileKind::Bitmap => bitmap_meta_may_match_between(
                                sorted_entry_meta(entry),
                                b.data_type,
                                &bitmap_from,
                                &bitmap_to,
                                bitmap_cmp.as_ref(),
                            ),
                            GlobalIndexFileKind::Multivalue
                            | GlobalIndexFileKind::FullText
                            | GlobalIndexFileKind::FM
                            | GlobalIndexFileKind::RTree => false,
                        })
                        .collect()
                }
                None => Vec::new(),
            };
        let between_fallback_plan = between.as_ref().map(|_| {
            self.fallback_scan_plan(
                entries,
                &between_matches_by_entry
                    .iter()
                    .zip(&between_all_matches)
                    .map(|(matches, all)| *matches && !all)
                    .collect::<Vec<_>>(),
            )
        });

        // A bitmap answers floating ranges and negations with every non-null
        // row (see `bitmap_meta_may_match`), so its results are candidates
        // only. Sorted indexes answer them exactly. Only rows a bitmap shard
        // actually returns are candidates.
        let track_candidates = !self.defer_bitmap_ranges
            && predicates.iter().any(|(op, _, data_type)| {
                is_floating_point(data_type) && is_bitmap_floating_residual_sensitive_op(*op)
            });
        let mut bitmap_ranges = Vec::new();
        // Rows a BTree proves. A bitmap may cover the same rows, and its
        // candidates must not undo these.
        let mut exact_ranges = Vec::new();
        let mut query_plans = Vec::with_capacity(entries.len());
        let mut all_matching_ranges = IndexRows::default();
        let mut add_whole_shard = |entry: &GlobalIndexEntry| {
            let range = RowRange::new(entry.row_range_start, entry.row_range_end);
            if track_candidates {
                match entry.index_type {
                    GlobalIndexFileKind::Bitmap => bitmap_ranges.push(range.clone()),
                    GlobalIndexFileKind::BTree => exact_ranges.push(range.clone()),
                    _ => {}
                }
            }
            all_matching_ranges.ranges.push(range);
        };
        let mut fully_evaluated = true;
        for (entry_idx, entry) in entries.iter().enumerate() {
            if (between.is_none() || between_all_matches[entry_idx])
                && predicate_all_matches
                    .iter()
                    .all(|matches| matches[entry_idx])
            {
                add_whole_shard(entry);
                continue;
            }
            // Also check if between range may match
            let between_matches = between
                .as_ref()
                .is_some_and(|_| between_matches_by_entry[entry_idx]);
            let between_evaluated_for_entry = between_all_matches[entry_idx]
                || between_fallback_plan.is_some_and(|plan| {
                    fallback_plan_evaluates_entry(plan, entry.index_type, between_matches)
                });

            // When a Between conjunct exists but the file does not overlap its
            // range, the whole AND cannot match — drop the file regardless of
            // how the remaining predicates evaluate. Without this guard, a file
            // outside the Between range but matched by some remaining predicate
            // (e.g. `BETWEEN 10 AND 20 AND id >= 0` on a file [30, 40]) would
            // be retained because `file_result` is initialized from the
            // remaining bitmap, silently dropping the Between conjunct.
            if between_evaluated_for_entry && !between_matches {
                continue;
            }

            let mut file_evaluated = between_evaluated_for_entry;
            let mut file_cannot_match = false;
            let mut file_has_unsupported_match =
                between_matches && !between_evaluated_for_entry && between_fallback_plan.is_some();
            let matching_predicates: Vec<usize> = (0..effective_predicates.len())
                .filter(|&i| {
                    if predicate_all_matches[i][entry_idx] {
                        file_evaluated = true;
                        return false;
                    }
                    let predicate_matches_entry = predicate_matches[i][entry_idx];
                    let predicate_evaluated_for_entry =
                        predicate_fallback_plans[i].is_none_or(|plan| {
                            fallback_plan_evaluates_entry(
                                plan,
                                entry.index_type,
                                predicate_matches_entry,
                            )
                        });
                    if !predicate_evaluated_for_entry {
                        file_has_unsupported_match |= predicate_matches_entry;
                        return false;
                    }
                    file_evaluated = true;
                    if !predicate_matches_entry {
                        file_cannot_match = true;
                        return false;
                    }
                    true
                })
                .collect();
            if file_cannot_match {
                continue;
            }
            fully_evaluated &= !file_has_unsupported_match;
            if !file_evaluated {
                if file_has_unsupported_match {
                    return Ok(None);
                }
                continue;
            }

            let query_between = between_evaluated_for_entry && !between_all_matches[entry_idx];
            if !query_between && matching_predicates.is_empty() {
                // Only a proven identity remains (other conjuncts may have
                // declined their budget). Preserve its indexed domain and
                // leave the residual filter to the ordinary table reader.
                add_whole_shard(entry);
                continue;
            }
            query_plans.push(EntryQueryPlan {
                entry_idx,
                between_matches,
                between_evaluated: query_between,
                matching_predicates,
            });
        }

        // Complete all pruning and fallback decisions before starting shard I/O.
        // A later unsupported shard must fall back to the normal scan without an
        // earlier shard racing it with an I/O or query error.
        let data_type = between
            .as_ref()
            .map(|b| b.data_type)
            .or_else(|| effective_predicates.first().map(|p| p.2))
            .unwrap_or(predicates[0].2);
        let between = between.as_ref();
        let futures =
            query_plans.into_iter().map(|plan| async move {
                let entry = &entries[plan.entry_idx];
                let _file_guard = if matches!(entry.index_type, GlobalIndexFileKind::BTree) {
                    Some(self.btree_file_lock(entry).lock_owned().await)
                } else {
                    None
                };
                let _permit = self.query_semaphore.acquire().await.map_err(|error| {
                    Error::UnexpectedError {
                        message: "global-index query concurrency budget was closed".to_string(),
                        source: Some(Box::new(error)),
                    }
                })?;
                #[cfg(test)]
                let _query_io_probe_guard = match &self.query_io_probe {
                    Some(probe) => Some(probe.enter().await),
                    None => None,
                };
                let result = self
                    .query_entry(entry, data_type, between, &plan, effective_predicates)
                    .await?;
                Ok((result.bitmap, result.declined, entry))
            });
        let (all_ranges, declined, bitmap_ranges, exact_ranges) = try_fold_bounded(
            futures,
            self.global_index_thread_num,
            (all_matching_ranges, false, bitmap_ranges, exact_ranges),
            |(all_ranges, declined, bitmap_ranges, exact_ranges),
             (bitmap, file_declined, entry)| {
                if file_declined {
                    *declined = true;
                    return;
                }
                if let Some(bitmap) = bitmap {
                    let start = all_ranges.ranges.len();
                    all_ranges.add_bitmap(bitmap, entry.row_range_start, self.defer_bitmap_ranges);
                    if track_candidates {
                        let added = &all_ranges.ranges[start..];
                        match entry.index_type {
                            GlobalIndexFileKind::Bitmap => bitmap_ranges.extend_from_slice(added),
                            GlobalIndexFileKind::BTree => exact_ranges.extend_from_slice(added),
                            _ => {}
                        }
                    }
                }
            },
        )
        .await?;

        if declined {
            return Ok(None);
        }

        Ok(Some((
            all_ranges.merged(),
            coverage(),
            fully_evaluated,
            if bitmap_ranges.is_empty() {
                Vec::new()
            } else if fully_evaluated {
                exclude_row_ranges(&bitmap_ranges, &exact_ranges)
            } else {
                crate::table::merge_row_ranges(bitmap_ranges)
            },
        )))
    }

    fn find_field_id_by_name(&self, column: &str) -> Result<Option<i32>> {
        Ok(crate::table::find_field_id_by_name(
            &self.schema_fields,
            column,
        ))
    }

    fn entries_for_field(&self, field_id: i32) -> Option<&[GlobalIndexEntry]> {
        self.entries_by_field
            .iter()
            .find(|(id, _)| *id == field_id)
            .map(|(_, entries)| entries.as_slice())
    }

    /// Return row ranges not covered by global indexes for this predicate.
    ///
    /// `full` uses `[0, snapshot.next_row_id - 1]`; `detail` uses actual
    /// data-file row ranges collected by the scan. The caller unions these
    /// ranges with indexed matches, and the normal read filter evaluates the
    /// predicate on the raw rows.
    #[cfg(test)]
    pub(super) fn unindexed_ranges(
        &self,
        predicate: &Predicate,
        search_mode: GlobalIndexSearchMode,
        next_row_id: Option<i64>,
        data_ranges: &[RowRange],
    ) -> Result<Vec<RowRange>> {
        let field_ids = self.collect_field_ids(predicate)?;
        Ok(self.unindexed_ranges_for_field_ids(&field_ids, search_mode, next_row_id, data_ranges))
    }

    #[cfg(test)]
    fn unindexed_ranges_for_field_ids(
        &self,
        field_ids: &HashSet<i32>,
        search_mode: GlobalIndexSearchMode,
        next_row_id: Option<i64>,
        data_ranges: &[RowRange],
    ) -> Vec<RowRange> {
        unindexed_ranges_for_coverage(
            &self.coverage_by_field,
            field_ids,
            search_mode,
            next_row_id,
            data_ranges,
        )
    }

    #[cfg(test)]
    fn collect_field_ids(&self, predicate: &Predicate) -> Result<HashSet<i32>> {
        let mut field_ids = HashSet::new();
        self.collect_field_ids_inner(predicate, &mut field_ids)?;
        Ok(field_ids)
    }

    #[cfg(test)]
    fn collect_field_ids_inner(
        &self,
        predicate: &Predicate,
        field_ids: &mut HashSet<i32>,
    ) -> Result<()> {
        match predicate {
            Predicate::NestedLeaf { root, .. } => {
                field_ids.insert(root.id());
            }
            Predicate::Leaf { column, .. } => {
                if let Some(field_id) = self.find_field_id_by_name(column)? {
                    field_ids.insert(field_id);
                }
            }
            Predicate::And(children) | Predicate::Or(children) => {
                for child in children {
                    self.collect_field_ids_inner(child, field_ids)?;
                }
            }
            Predicate::Not(inner) => self.collect_field_ids_inner(inner, field_ids)?,
            Predicate::AlwaysTrue | Predicate::AlwaysFalse => {}
        }
        Ok(())
    }
}
