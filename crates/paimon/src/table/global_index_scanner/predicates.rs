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

//! Predicate capability checks and fallback-policy decisions.

use super::entry::{GlobalIndexEntry, GlobalIndexEntryMeta, GlobalIndexFileKind};
use crate::spec::{DataField, DataType, Datum, Predicate, PredicateOperator};
use std::collections::HashSet;

impl super::GlobalIndexScanner {
    pub(in crate::table) fn not_null_guard(&self, predicate: &Predicate) -> Option<i32> {
        match null_check_field(predicate, &self.schema_fields) {
            Some((field, PredicateOperator::IsNotNull)) => Some(field),
            _ => None,
        }
    }

    pub(in crate::table) fn required_non_null_fields(&self, predicate: &Predicate) -> HashSet<i32> {
        required_non_null_fields(predicate, &self.schema_fields)
    }
}

/// Drop null checks already implied by another conjunct before choosing index lookups.
pub(super) fn prune_redundant_not_null(conjuncts: &mut Vec<Predicate>, fields: &[DataField]) {
    if !conjuncts.iter().any(|predicate| {
        matches!(
            predicate,
            Predicate::Leaf { op, .. } | Predicate::NestedLeaf { op, .. }
                if *op == PredicateOperator::IsNotNull
        )
    }) {
        return;
    }
    let required: HashSet<i32> = conjuncts
        .iter()
        .flat_map(|child| required_non_null_fields(child, fields))
        .collect();
    conjuncts.retain(|predicate| match null_check_field(predicate, fields) {
        Some((field, PredicateOperator::IsNotNull)) => !required.contains(&field),
        _ => true,
    });
}

fn required_non_null_fields(predicate: &Predicate, fields: &[DataField]) -> HashSet<i32> {
    let required = |child: &Predicate| required_non_null_fields(child, fields);
    match predicate {
        Predicate::And(children) => children.iter().flat_map(required).collect(),
        Predicate::Or(children) => {
            // A matching disjunction guarantees only fields required by every arm.
            let mut arms = children.iter().map(required);
            let mut required = arms.next().unwrap_or_default();
            for arm in arms {
                required.retain(|field| arm.contains(field));
                if required.is_empty() {
                    break;
                }
            }
            required
        }
        _ => match null_check_field(predicate, fields) {
            Some((field, op))
                if !matches!(op, PredicateOperator::IsNull | PredicateOperator::IsNotNull) =>
            {
                HashSet::from([field])
            }
            _ => HashSet::new(),
        },
    }
}

fn null_check_field(
    predicate: &Predicate,
    fields: &[DataField],
) -> Option<(i32, PredicateOperator)> {
    match predicate {
        Predicate::Leaf { column, op, .. } => {
            Some((crate::table::find_field_id_by_name(fields, column)?, *op))
        }
        Predicate::NestedLeaf { root, path, op, .. }
            if path.len() == 1
                && matches!(root.data_type(), DataType::Array(_))
                && (*op == PredicateOperator::IsNotNull || is_multivalue_predicate(*op)) =>
        {
            // A projected array has its parent's nullability.
            Some((root.id(), *op))
        }
        _ => None,
    }
}

/// Whether the sorted global index can evaluate this operator directly.
/// Operators that fall outside this set bypass the index and are evaluated
/// later in the read pipeline (stats prune + parquet row filter).
pub(super) fn is_global_index_supported_op(op: PredicateOperator) -> bool {
    matches!(
        op,
        PredicateOperator::Eq
            | PredicateOperator::NotEq
            | PredicateOperator::Lt
            | PredicateOperator::LtEq
            | PredicateOperator::Gt
            | PredicateOperator::GtEq
            | PredicateOperator::In
            | PredicateOperator::NotIn
            | PredicateOperator::IsNull
            | PredicateOperator::IsNotNull
            | PredicateOperator::Between
            | PredicateOperator::NotBetween
            | PredicateOperator::StartsWith
            | PredicateOperator::EndsWith
            | PredicateOperator::Contains
            | PredicateOperator::Like
            | PredicateOperator::ArrayContains
            | PredicateOperator::ArraysOverlap
            | PredicateOperator::ArrayContainsAll
            | PredicateOperator::BBoxIntersects
            | PredicateOperator::MatchAny
            | PredicateOperator::MatchAll
    )
}

pub(super) fn is_multivalue_predicate(op: PredicateOperator) -> bool {
    matches!(
        op,
        PredicateOperator::ArrayContains
            | PredicateOperator::ArraysOverlap
            | PredicateOperator::ArrayContainsAll
    )
}

pub(super) fn entry_supports_predicate(
    entry: &GlobalIndexEntry,
    op: PredicateOperator,
    literals: &[Datum],
) -> bool {
    match entry.index_type {
        GlobalIndexFileKind::FullText => {
            // An index built with different analysis settings cannot exclude rows.
            op.is_text_match()
                && matches!(
                    (&entry.meta, literals),
                    (GlobalIndexEntryMeta::FullText(Some(built)), [Datum::String(_), Datum::String(options)])
                        if built == options
                )
        }
        GlobalIndexFileKind::RTree => matches!(
            op,
            PredicateOperator::BBoxIntersects
                | PredicateOperator::IsNull
                | PredicateOperator::IsNotNull
        ),
        GlobalIndexFileKind::Multivalue => {
            is_multivalue_predicate(op)
                && !(matches!(op, PredicateOperator::ArrayContainsAll) && literals.is_empty())
        }
        GlobalIndexFileKind::FM => {
            matches!(op, PredicateOperator::IsNull | PredicateOperator::IsNotNull)
                || (op == PredicateOperator::Contains && literals.len() == 1)
        }
        GlobalIndexFileKind::BTree | GlobalIndexFileKind::Bitmap => {
            !is_multivalue_predicate(op)
                && !op.is_text_match()
                && !matches!(
                    op,
                    PredicateOperator::BBoxIntersects | PredicateOperator::IsNaN
                )
        }
    }
}

pub(super) fn entries_support_predicate(
    entries: &[GlobalIndexEntry],
    op: PredicateOperator,
    literals: &[Datum],
) -> bool {
    entries
        .iter()
        .any(|entry| entry_supports_predicate(entry, op, literals))
}

pub(super) fn select_entries_for_predicates<'a>(
    entries: &'a [GlobalIndexEntry],
    predicates: &[(PredicateOperator, &[Datum], &DataType)],
) -> Vec<&'a GlobalIndexEntry> {
    let compatible = compatible_entries(entries, predicates);
    if predicates
        .iter()
        .any(|(op, _, _)| *op == PredicateOperator::Contains)
        && compatible
            .iter()
            .any(|entry| entry.index_type == GlobalIndexFileKind::FM)
    {
        compatible
            .into_iter()
            .filter(|entry| entry.index_type == GlobalIndexFileKind::FM)
            .collect()
    } else {
        compatible
    }
}

pub(super) fn compatible_entries<'a>(
    entries: &'a [GlobalIndexEntry],
    predicates: &[(PredicateOperator, &[Datum], &DataType)],
) -> Vec<&'a GlobalIndexEntry> {
    entries
        .iter()
        .filter(|entry| {
            predicates
                .iter()
                .all(|(op, literals, _)| entry_supports_predicate(entry, *op, literals))
        })
        .collect()
}
