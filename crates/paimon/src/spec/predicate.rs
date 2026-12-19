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

//! Predicate data structures and builder for filter pushdown.
//!
//! Provides a reusable `Predicate` tree that can be shared by partition pruning,
//! manifest statistics pruning, and data file statistics pruning.
//!
//! Reference:
//! - Java `PredicateBuilder` / `LeafPredicate` / `CompoundPredicate`

use crate::error::*;
use crate::spec::binary_row::BinaryRow;
use crate::spec::types::DataType;
use crate::spec::{is_row_tracking_column, DataField};
use std::borrow::Cow;
use std::cmp::Ordering;

mod field_ref;
pub use field_ref::{FieldRef, PredicateField};
mod array_membership;
pub(crate) use array_membership::{array_child, impossible_array_literal};

#[cfg(test)]
#[path = "predicate/field_ref_tests.rs"]
mod field_ref_tests;
use std::fmt;

// ---------------------------------------------------------------------------
// Datum
// ---------------------------------------------------------------------------

/// A typed literal value for predicate comparison.
///
/// Each variant corresponds to one or more Paimon `DataType`s and carries the
/// internal representation used by `BinaryRow`. This avoids untyped `Object`
/// boxing (as in Java Paimon) and provides compile-time safety.
///
/// `PartialEq` is manually implemented so that `Decimal` uses mathematical
/// equivalence (matching Java Paimon's `Decimal` which uses `compareTo() == 0`
/// rather than `BigDecimal.equals` which is scale-sensitive),
/// e.g. `Decimal(10, scale=1)` == `Decimal(100, scale=2)`
/// because both represent `1.0`.
///
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum Datum {
    Bool(bool),
    TinyInt(i8),
    SmallInt(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
    /// Epoch days since 1970-01-01.
    Date(i32),
    /// Millis of day.
    Time(i32),
    /// Aligns with `BinaryRow::get_timestamp_raw` which returns `(i64, i32)`.
    Timestamp {
        millis: i64,
        nanos: i32,
    },
    /// Same binary layout as `Timestamp`, different semantic (local timezone).
    LocalZonedTimestamp {
        millis: i64,
        nanos: i32,
    },
    Decimal {
        unscaled: i128,
        precision: u32,
        scale: u32,
    },
    Bytes(Vec<u8>),
    Variant {
        value: Vec<u8>,
        metadata: Vec<u8>,
    },
}

impl fmt::Display for Datum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bool(v) => write!(f, "{v}"),
            Self::TinyInt(v) => write!(f, "{v}"),
            Self::SmallInt(v) => write!(f, "{v}"),
            Self::Int(v) => write!(f, "{v}"),
            Self::Long(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::Double(v) => write!(f, "{v}"),
            Self::String(v) => write!(f, "'{v}'"),
            Self::Date(v) => write!(f, "DATE({v})"),
            Self::Time(v) => write!(f, "TIME({v})"),
            Self::Timestamp { millis, nanos } => write!(f, "TS({millis},{nanos})"),
            Self::LocalZonedTimestamp { millis, nanos } => write!(f, "LZTS({millis},{nanos})"),
            Self::Decimal {
                unscaled, scale, ..
            } => write!(f, "DEC({unscaled},s{scale})"),
            Self::Bytes(v) => write!(f, "BYTES(len={})", v.len()),
            Self::Variant { value, metadata } => {
                write!(
                    f,
                    "VARIANT(value_len={},metadata_len={})",
                    value.len(),
                    metadata.len()
                )
            }
        }
    }
}

impl PartialEq for Datum {
    fn eq(&self, other: &Self) -> bool {
        datum_eq(self, other)
    }
}

impl PartialOrd for Datum {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        datum_cmp(self, other)
    }
}

fn datum_eq(lhs: &Datum, rhs: &Datum) -> bool {
    datum_cmp(lhs, rhs) == Some(Ordering::Equal)
}

pub(crate) fn datum_cmp(lhs: &Datum, rhs: &Datum) -> Option<Ordering> {
    match (lhs, rhs) {
        (Datum::Bool(a), Datum::Bool(b)) => a.partial_cmp(b),
        (Datum::TinyInt(a), Datum::TinyInt(b)) => a.partial_cmp(b),
        (Datum::SmallInt(a), Datum::SmallInt(b)) => a.partial_cmp(b),
        (Datum::Int(a), Datum::Int(b)) => a.partial_cmp(b),
        (Datum::Long(a), Datum::Long(b)) => a.partial_cmp(b),
        (Datum::Float(a), Datum::Float(b)) => a.partial_cmp(b),
        (Datum::Double(a), Datum::Double(b)) => a.partial_cmp(b),
        (Datum::String(a), Datum::String(b)) => a.partial_cmp(b),
        (Datum::Date(a), Datum::Date(b)) => a.partial_cmp(b),
        (Datum::Time(a), Datum::Time(b)) => a.partial_cmp(b),
        (
            Datum::Timestamp {
                millis: ma,
                nanos: na,
            },
            Datum::Timestamp {
                millis: mb,
                nanos: nb,
            },
        ) => (ma, na).partial_cmp(&(mb, nb)),
        (
            Datum::LocalZonedTimestamp {
                millis: ma,
                nanos: na,
            },
            Datum::LocalZonedTimestamp {
                millis: mb,
                nanos: nb,
            },
        ) => (ma, na).partial_cmp(&(mb, nb)),
        (
            Datum::Decimal {
                unscaled: ua,
                scale: sa,
                ..
            },
            Datum::Decimal {
                unscaled: ub,
                scale: sb,
                ..
            },
        ) => decimal_cmp(*ua, *sa, *ub, *sb),
        (Datum::Bytes(a), Datum::Bytes(b)) => Some(java_bytes_cmp(a, b)),
        (
            Datum::Variant {
                value: va,
                metadata: ma,
            },
            Datum::Variant {
                value: vb,
                metadata: mb,
            },
        ) => {
            if va == vb && ma == mb {
                Some(Ordering::Equal)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Compare two decimals by mathematical value.
///
/// Compares the sign, decimal exponent, then significant digits. Padding the
/// shorter significand with trailing zeroes is equivalent to normalizing both
/// values to the larger scale, without overflowing `i128`.
fn decimal_cmp(ua: i128, sa: u32, ub: i128, sb: u32) -> Option<Ordering> {
    if sa == sb {
        return Some(ua.cmp(&ub));
    }
    let normalized = if sa < sb {
        10_i128
            .checked_pow(sb - sa)
            .and_then(|factor| ua.checked_mul(factor))
            .map(|scaled| scaled.cmp(&ub))
    } else {
        10_i128
            .checked_pow(sa - sb)
            .and_then(|factor| ub.checked_mul(factor))
            .map(|scaled| ua.cmp(&scaled))
    };
    if normalized.is_some() {
        return normalized;
    }

    let sign_a = ua.signum();
    let sign_b = ub.signum();
    if sign_a != sign_b {
        return Some(sign_a.cmp(&sign_b));
    }
    if sign_a == 0 {
        return Some(Ordering::Equal);
    }

    let digits_a = ua.unsigned_abs().to_string();
    let digits_b = ub.unsigned_abs().to_string();
    let exponent_a = digits_a.len() as i64 - i64::from(sa);
    let exponent_b = digits_b.len() as i64 - i64::from(sb);
    let mut magnitude = exponent_a.cmp(&exponent_b);
    if magnitude == Ordering::Equal {
        let a = digits_a.as_bytes();
        let b = digits_b.as_bytes();
        for index in 0..a.len().max(b.len()) {
            let digit_a = a.get(index).copied().unwrap_or(b'0');
            let digit_b = b.get(index).copied().unwrap_or(b'0');
            magnitude = digit_a.cmp(&digit_b);
            if magnitude != Ordering::Equal {
                break;
            }
        }
    }
    Some(if sign_a < 0 {
        magnitude.reverse()
    } else {
        magnitude
    })
}

/// Match Java `CompareUtils.compare(byte[], byte[])`, which compares bytes as
/// unsigned values lexicographically.
fn java_bytes_cmp(a: &[u8], b: &[u8]) -> Ordering {
    a.cmp(b)
}

// PredicateOperator
// ---------------------------------------------------------------------------

/// Predicate operators for leaf predicates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PredicateOperator {
    IsNull,
    IsNotNull,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    In,
    NotIn,
    StartsWith,
    EndsWith,
    Contains,
    ArrayContains,
    ArraysOverlap,
    ArrayContainsAll,
    Like,
    Between,
    NotBetween,
    BBoxIntersects,
    IsNaN,
    MatchAny,
    MatchAll,
}

impl PredicateOperator {
    pub(crate) fn is_text_match(self) -> bool {
        matches!(self, Self::MatchAny | Self::MatchAll)
    }

    /// The operator selecting the complement of the non-NULL rows, matching
    /// Java `LeafFunction.negate`. `None` when there is no such operator.
    fn negate(self) -> Option<Self> {
        Some(match self {
            Self::IsNull => Self::IsNotNull,
            Self::IsNotNull => Self::IsNull,
            Self::Eq => Self::NotEq,
            Self::NotEq => Self::Eq,
            Self::Lt => Self::GtEq,
            Self::GtEq => Self::Lt,
            Self::LtEq => Self::Gt,
            Self::Gt => Self::LtEq,
            Self::In => Self::NotIn,
            Self::NotIn => Self::In,
            Self::Between => Self::NotBetween,
            Self::NotBetween => Self::Between,
            Self::StartsWith
            | Self::EndsWith
            | Self::Contains
            | Self::ArrayContains
            | Self::ArraysOverlap
            | Self::ArrayContainsAll
            | Self::BBoxIntersects
            | Self::IsNaN
            | Self::MatchAny
            | Self::MatchAll
            | Self::Like => return None,
        })
    }
}

/// The operator [`Predicate::negate`] flips `op` to on a field of `data_type`.
fn negated_op(op: PredicateOperator, data_type: &DataType) -> Option<PredicateOperator> {
    // `NaN < 1.0` and `NaN >= 1.0` are both false, so a flipped comparison
    // would drop NaN. `Not` keeps it, as Java's NaN-last ordering does.
    if matches!(data_type, DataType::Float(_) | DataType::Double(_))
        && !matches!(op, PredicateOperator::IsNull | PredicateOperator::IsNotNull)
    {
        return None;
    }
    op.negate()
}

impl fmt::Display for PredicateOperator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::IsNull => write!(f, "IS NULL"),
            Self::IsNaN => write!(f, "IS NAN"),
            Self::IsNotNull => write!(f, "IS NOT NULL"),
            Self::Eq => write!(f, "="),
            Self::NotEq => write!(f, "!="),
            Self::Lt => write!(f, "<"),
            Self::LtEq => write!(f, "<="),
            Self::Gt => write!(f, ">"),
            Self::GtEq => write!(f, ">="),
            Self::In => write!(f, "IN"),
            Self::NotIn => write!(f, "NOT IN"),
            Self::StartsWith => write!(f, "STARTS_WITH"),
            Self::EndsWith => write!(f, "ENDS_WITH"),
            Self::Contains => write!(f, "CONTAINS"),
            Self::MatchAny => write!(f, "MATCH_ANY"),
            Self::MatchAll => write!(f, "MATCH_ALL"),
            Self::ArrayContains => write!(f, "ARRAY_CONTAINS"),
            Self::ArraysOverlap => write!(f, "ARRAYS_OVERLAP"),
            Self::ArrayContainsAll => write!(f, "ARRAY_CONTAINS_ALL"),
            Self::BBoxIntersects => write!(f, "BBOX_INTERSECTS"),
            Self::Like => write!(f, "LIKE"),
            Self::Between => write!(f, "BETWEEN"),
            Self::NotBetween => write!(f, "NOT BETWEEN"),
        }
    }
}

// ---------------------------------------------------------------------------
// Predicate
// ---------------------------------------------------------------------------

/// A filter predicate — a tree of conditions.
///
/// - `Leaf`: a column-level comparison (e.g. `dt = '2024-01-01'`)
/// - `And` / `Or`: N-ary logical connectives (auto-flattened)
/// - `Not`: logical negation
/// - `AlwaysTrue` / `AlwaysFalse`: constant predicates
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Predicate {
    /// Leaf: column op literal(s).
    Leaf {
        /// Column name.
        column: String,
        /// Field index in the **table schema** (not partition row).
        index: usize,
        /// DataType of this field, needed for BinaryRow value extraction in evaluators.
        data_type: DataType,
        /// Comparison operator.
        op: PredicateOperator,
        /// Literal values (empty for unary tests, one for comparison ops,
        /// multiple for In/NotIn).
        literals: Vec<Datum>,
    },
    /// A comparison on a field inside a ROW or `ARRAY<ROW>`. Like Java's nested transforms,
    /// this is distinct from a top-level leaf: root-column statistics and file
    /// indexes cannot be used to prune it. Paths retain stable field identities.
    NestedLeaf {
        /// Enclosing top-level field in the predicate schema.
        root: Box<DataField>,
        /// Index of the root in the current evaluation schema.
        index: usize,
        /// Nonempty sequence of descendant fields, excluding the root.
        path: Vec<DataField>,
        /// Comparison applied to the final descendant.
        op: PredicateOperator,
        /// Literals typed against the final descendant.
        literals: Vec<Datum>,
    },
    /// N-ary conjunction. Invariant: always flattened (no nested And).
    And(Vec<Predicate>),
    /// N-ary disjunction. Invariant: always flattened (no nested Or).
    Or(Vec<Predicate>),
    /// Logical negation.
    Not(Box<Predicate>),
    /// Always evaluates to true.
    AlwaysTrue,
    /// Always evaluates to false.
    AlwaysFalse,
}

impl Predicate {
    pub(crate) fn contains_text_match(&self) -> bool {
        match self {
            Self::Leaf { op, .. } | Self::NestedLeaf { op, .. } => op.is_text_match(),
            Self::And(children) | Self::Or(children) => {
                children.iter().any(Self::contains_text_match)
            }
            Self::Not(inner) => inner.contains_text_match(),
            Self::AlwaysTrue | Self::AlwaysFalse => false,
        }
    }

    /// Validate a nested reference against its original schema. Keeping the root,
    /// every field id and each type together prevents a remap from substituting
    /// a same-named but unrelated field.
    pub(crate) fn validate_nested_fields(&self, fields: &[DataField]) -> Result<()> {
        let Self::NestedLeaf {
            root,
            index,
            path,
            op,
            literals,
        } = self
        else {
            return Ok(());
        };
        let names = path.iter().map(DataField::name).collect::<Vec<_>>();
        let builder = PredicateBuilder::new(fields);
        let field = builder.nested_field(root.name(), &names)?;
        let canonical = builder.leaf(&field, *op, literals.clone())?;
        if fields.get(*index) != Some(root.as_ref()) || &canonical != self {
            return Err(Error::DataInvalid { message: "Nested predicate does not match the table schema; build filters with PredicateBuilder".into(), source: None });
        }
        Ok(())
    }
    /// Combine predicates with AND, with recursive flattening and constant absorption.
    ///
    /// - `AND(p, AlwaysTrue)` → `p` (identity element filtered out)
    /// - `AND(p, AlwaysFalse)` → `AlwaysFalse` (annihilator short-circuits)
    /// - Nested `And` nodes are recursively flattened
    /// - Empty input → `AlwaysTrue`
    /// - Single element → unwrapped
    pub fn and(predicates: Vec<Predicate>) -> Predicate {
        let mut flat = Vec::with_capacity(predicates.len());
        Self::flatten_and(predicates, &mut flat);
        match flat.len() {
            0 => Predicate::AlwaysTrue,
            1 => flat.into_iter().next().unwrap(),
            _ => Predicate::And(flat),
        }
    }

    /// Recursively collect non-And children, absorbing constants.
    fn flatten_and(predicates: Vec<Predicate>, out: &mut Vec<Predicate>) {
        for p in predicates {
            match p {
                Predicate::AlwaysTrue => {}
                Predicate::AlwaysFalse => {
                    out.clear();
                    out.push(Predicate::AlwaysFalse);
                    return;
                }
                Predicate::And(children) => Self::flatten_and(children, out),
                other => out.push(other),
            }
            // Check if a nested flatten hit AlwaysFalse
            if out.first() == Some(&Predicate::AlwaysFalse) {
                return;
            }
        }
    }

    /// Combine predicates with OR, with recursive flattening and constant absorption.
    ///
    /// - `OR(p, AlwaysFalse)` → `p` (identity element filtered out)
    /// - `OR(p, AlwaysTrue)` → `AlwaysTrue` (annihilator short-circuits)
    /// - Nested `Or` nodes are recursively flattened
    /// - Empty input → `AlwaysFalse`
    /// - Single element → unwrapped
    pub fn or(predicates: Vec<Predicate>) -> Predicate {
        let mut flat = Vec::with_capacity(predicates.len());
        Self::flatten_or(predicates, &mut flat);
        match flat.len() {
            0 => Predicate::AlwaysFalse,
            1 => flat.into_iter().next().unwrap(),
            _ => Predicate::Or(flat),
        }
    }

    /// Recursively collect non-Or children, absorbing constants.
    fn flatten_or(predicates: Vec<Predicate>, out: &mut Vec<Predicate>) {
        for p in predicates {
            match p {
                Predicate::AlwaysFalse => {}
                Predicate::AlwaysTrue => {
                    out.clear();
                    out.push(Predicate::AlwaysTrue);
                    return;
                }
                Predicate::Or(children) => Self::flatten_or(children, out),
                other => out.push(other),
            }
            if out.first() == Some(&Predicate::AlwaysTrue) {
                return;
            }
        }
    }

    /// Negate a predicate with simplification.
    ///
    /// Like Java `Predicate.negate`, leaf operators are flipped (`=` / `!=`,
    /// `<` / `>=`, `IS NULL` / `IS NOT NULL`, `IN` / `NOT IN`, ...) and AND/OR
    /// are pushed down with De Morgan, so a NULL input still evaluates to false.
    /// A plain `!p` would select NULL rows for `NOT(p = 'a')`.
    ///
    /// - `NOT(NOT(p))` → `p` (double negation elimination)
    /// - `NOT(AlwaysTrue)` → `AlwaysFalse`
    /// - `NOT(AlwaysFalse)` → `AlwaysTrue`
    /// - Leaves without a negated operator stay wrapped in `Not`, and so do
    ///   FLOAT/DOUBLE comparisons, which NaN makes non-complementary.
    pub fn negate(predicate: Predicate) -> Predicate {
        match predicate {
            Predicate::Not(inner) => *inner,
            Predicate::AlwaysTrue => Predicate::AlwaysFalse,
            Predicate::AlwaysFalse => Predicate::AlwaysTrue,
            Predicate::And(children) => {
                Predicate::or(children.into_iter().map(Predicate::negate).collect())
            }
            Predicate::Or(children) => {
                Predicate::and(children.into_iter().map(Predicate::negate).collect())
            }
            Predicate::Leaf {
                column,
                index,
                data_type,
                op,
                literals,
            } => match negated_op(op, &data_type) {
                Some(op) => Predicate::Leaf {
                    column,
                    index,
                    data_type,
                    op,
                    literals,
                },
                None => Predicate::Not(Box::new(Predicate::Leaf {
                    column,
                    index,
                    data_type,
                    op,
                    literals,
                })),
            },
            Predicate::NestedLeaf {
                root,
                index,
                path,
                op,
                literals,
            } => match negated_op(op, path[path.len() - 1].data_type()) {
                Some(op) => Predicate::NestedLeaf {
                    root,
                    index,
                    path,
                    op,
                    literals,
                },
                None => Predicate::Not(Box::new(Predicate::NestedLeaf {
                    root,
                    index,
                    path,
                    op,
                    literals,
                })),
            },
        }
    }

    /// `IS NOT NULL` on the field of a leaf kept under `Not` by [`negate`].
    /// Like Java `NotStartsWith`, `NotLike`, ..., that `Not` is false for NULL
    /// input, so it is evaluated as `guard AND NOT leaf`. `None` for other
    /// predicates and for `IS [NOT] NULL` leaves.
    ///
    /// [`negate`]: Predicate::negate
    pub(crate) fn not_null_guard(&self) -> Option<Predicate> {
        match self {
            Predicate::Leaf {
                column,
                index,
                data_type,
                op,
                ..
            } if !matches!(op, PredicateOperator::IsNull | PredicateOperator::IsNotNull) => {
                Some(Predicate::Leaf {
                    column: column.clone(),
                    index: *index,
                    data_type: data_type.clone(),
                    op: PredicateOperator::IsNotNull,
                    literals: Vec::new(),
                })
            }
            Predicate::NestedLeaf {
                root,
                index,
                path,
                op,
                ..
            } if !matches!(op, PredicateOperator::IsNull | PredicateOperator::IsNotNull) => {
                Some(Predicate::NestedLeaf {
                    root: root.clone(),
                    index: *index,
                    path: path.clone(),
                    op: PredicateOperator::IsNotNull,
                    literals: Vec::new(),
                })
            }
            _ => None,
        }
    }

    /// Split a predicate at AND boundaries into conjuncts (recursive).
    ///
    /// Unlike a simple one-level unwrap, this recursively flattens nested
    /// `And` nodes — necessary because `Predicate` is a public enum and
    /// callers may construct `And(vec![And(...), ...])` directly without
    /// going through `Predicate::and()` which auto-flattens.
    ///
    /// Reference: Java `PredicateBuilder.splitAnd` which recursively
    /// splits `CompoundPredicate(And, children)`.
    pub(crate) fn split_and(self) -> Vec<Predicate> {
        match self {
            Predicate::And(children) => children.into_iter().flat_map(|c| c.split_and()).collect(),
            other => vec![other],
        }
    }

    /// Remap leaf field indices from table schema space to partition row space.
    ///
    /// Returns `Some(remapped)` if *all* leaf nodes in this subtree reference
    /// partition columns; `None` otherwise. This guarantees safety under NOT/OR:
    /// a mixed predicate is never partially remapped.
    ///
    /// `mapping` is the output of `field_idx_to_partition_idx`.
    pub(crate) fn remap_field_index(&self, mapping: &[Option<usize>]) -> Option<Predicate> {
        match self {
            Predicate::NestedLeaf { .. } => None,
            Predicate::Leaf {
                column,
                index,
                data_type,
                op,
                literals,
            } => {
                if is_row_tracking_column(column) {
                    return None;
                }
                let new_index = (*mapping.get(*index)?)?;
                Some(Predicate::Leaf {
                    column: column.clone(),
                    index: new_index,
                    data_type: data_type.clone(),
                    op: *op,
                    literals: literals.clone(),
                })
            }
            Predicate::And(children) => {
                let remapped: Option<Vec<_>> = children
                    .iter()
                    .map(|c| c.remap_field_index(mapping))
                    .collect();
                Some(Predicate::and(remapped?))
            }
            Predicate::Or(children) => {
                let remapped: Option<Vec<_>> = children
                    .iter()
                    .map(|c| c.remap_field_index(mapping))
                    .collect();
                Some(Predicate::or(remapped?))
            }
            Predicate::Not(inner) => {
                let remapped = inner.remap_field_index(mapping)?;
                Some(Predicate::negate(remapped))
            }
            Predicate::AlwaysTrue => Some(Predicate::AlwaysTrue),
            Predicate::AlwaysFalse => Some(Predicate::AlwaysFalse),
        }
    }

    /// Check whether every leaf field in this subtree is present in `mapping`.
    ///
    /// This is used to decide whether the original conjunct still needs to be
    /// retained as a residual data predicate after partition projection.
    pub(crate) fn references_only_mapped_fields(&self, mapping: &[Option<usize>]) -> bool {
        match self {
            Predicate::NestedLeaf { .. } => false,
            Predicate::Leaf { column, index, .. } => {
                !is_row_tracking_column(column) && mapping.get(*index).is_some_and(Option::is_some)
            }
            Predicate::And(children) | Predicate::Or(children) => children
                .iter()
                .all(|child| child.references_only_mapped_fields(mapping)),
            Predicate::Not(inner) => inner.references_only_mapped_fields(mapping),
            Predicate::AlwaysTrue | Predicate::AlwaysFalse => true,
        }
    }

    /// Project leaf field indices from table schema space into a smaller field space.
    ///
    /// A row-tracking metadata leaf never maps — see [`is_row_tracking_column`].
    ///
    /// Unlike [`Self::remap_field_index`], mixed `AND` subtrees keep the children
    /// that can be projected and drop the rest. `OR` and `NOT` still require all
    /// children to be projectable to preserve correctness.
    ///
    /// This matches the partition predicate extraction semantics used by Java
    /// `splitPartitionPredicatesAndDataPredicates`.
    pub(crate) fn project_field_index_inclusive(
        &self,
        mapping: &[Option<usize>],
    ) -> Option<Predicate> {
        match self {
            Predicate::NestedLeaf { .. } => None,
            Predicate::Leaf {
                column,
                index,
                data_type,
                op,
                literals,
            } => {
                if is_row_tracking_column(column) {
                    return None;
                }
                let new_index = (*mapping.get(*index)?)?;
                Some(Predicate::Leaf {
                    column: column.clone(),
                    index: new_index,
                    data_type: data_type.clone(),
                    op: *op,
                    literals: literals.clone(),
                })
            }
            Predicate::And(children) => {
                let projected: Vec<_> = children
                    .iter()
                    .filter_map(|c| c.project_field_index_inclusive(mapping))
                    .collect();
                if projected.is_empty() {
                    None
                } else {
                    Some(Predicate::and(projected))
                }
            }
            Predicate::Or(children) => {
                let projected: Option<Vec<_>> = children
                    .iter()
                    .map(|c| c.project_field_index_inclusive(mapping))
                    .collect();
                Some(Predicate::or(projected?))
            }
            Predicate::Not(inner) => {
                let projected = inner.remap_field_index(mapping)?;
                Some(Predicate::negate(projected))
            }
            Predicate::AlwaysTrue => Some(Predicate::AlwaysTrue),
            Predicate::AlwaysFalse => Some(Predicate::AlwaysFalse),
        }
    }
}

impl fmt::Display for Predicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NestedLeaf {
                root,
                path,
                op,
                literals,
                ..
            } => {
                let name = std::iter::once(root.name())
                    .chain(path.iter().map(DataField::name))
                    .collect::<Vec<_>>()
                    .join(".");
                Self::Leaf {
                    column: name,
                    index: 0,
                    data_type: path.last().unwrap().data_type().clone(),
                    op: *op,
                    literals: literals.clone(),
                }
                .fmt(f)
            }
            Self::Leaf {
                column,
                op,
                literals,
                ..
            } => {
                write!(f, "{column} {op}")?;
                match op {
                    PredicateOperator::IsNull
                    | PredicateOperator::IsNotNull
                    | PredicateOperator::IsNaN => {}
                    PredicateOperator::In
                    | PredicateOperator::NotIn
                    | PredicateOperator::ArraysOverlap
                    | PredicateOperator::BBoxIntersects
                    | PredicateOperator::ArrayContainsAll => {
                        write!(f, " (")?;
                        for (i, lit) in literals.iter().enumerate() {
                            if i > 0 {
                                write!(f, ", ")?;
                            }
                            write!(f, "{lit}")?;
                        }
                        write!(f, ")")?;
                    }
                    _ => {
                        if let Some(lit) = literals.first() {
                            write!(f, " {lit}")?;
                        }
                    }
                }
                Ok(())
            }
            Self::And(children) => {
                write!(f, "(")?;
                for (i, child) in children.iter().enumerate() {
                    if i > 0 {
                        write!(f, " AND ")?;
                    }
                    write!(f, "{child}")?;
                }
                write!(f, ")")
            }
            Self::Or(children) => {
                write!(f, "(")?;
                for (i, child) in children.iter().enumerate() {
                    if i > 0 {
                        write!(f, " OR ")?;
                    }
                    write!(f, "{child}")?;
                }
                write!(f, ")")
            }
            Self::Not(inner) => write!(f, "NOT ({inner})"),
            Self::AlwaysTrue => write!(f, "TRUE"),
            Self::AlwaysFalse => write!(f, "FALSE"),
        }
    }
}

// ---------------------------------------------------------------------------
// REST catalog Predicate/Transform JSON interop
// ---------------------------------------------------------------------------

impl Predicate {
    /// Parse a `Predicate` from the REST catalog wire format (Java
    /// `LeafPredicate`/`CompoundPredicate` JSON). Fields resolve by name against
    /// `fields`; anything unknown errors (fail-closed).
    pub fn from_rest_json(json: &str, fields: &[DataField]) -> Result<Predicate> {
        let value: serde_json::Value = serde_json::from_str(json).map_err(rest_json_err)?;
        let builder = PredicateBuilder::new(fields);
        parse_rest_predicate(&value, &builder, fields)
    }

    /// Collect the table-schema field indices referenced by every leaf of this
    /// predicate.
    pub fn collect_leaf_field_indices(&self, out: &mut std::collections::HashSet<usize>) {
        match self {
            Predicate::NestedLeaf { index, .. } => {
                out.insert(*index);
            }
            Predicate::Leaf { index, .. } => {
                out.insert(*index);
            }
            Predicate::And(children) | Predicate::Or(children) => {
                children
                    .iter()
                    .for_each(|c| c.collect_leaf_field_indices(out));
            }
            Predicate::Not(inner) => inner.collect_leaf_field_indices(out),
            Predicate::AlwaysTrue | Predicate::AlwaysFalse => {}
        }
    }

    /// Serialize this predicate in the REST catalog wire format, the inverse of
    /// [`Self::from_rest_json`].
    ///
    /// Returns `None` when some part of the predicate has no wire form: the format has no `NOT`,
    /// and Java cannot read temporal, decimal or binary literals back from JSON. Field references
    /// carry each leaf's index as it is, so a predicate meant for a partition row must already be
    /// indexed by partition field.
    pub fn to_rest_json(&self) -> Option<serde_json::Value> {
        match self {
            Predicate::NestedLeaf { .. } => None,
            Predicate::AlwaysTrue => Some(rest_constant_leaf("TRUE")),
            Predicate::AlwaysFalse => Some(rest_constant_leaf("FALSE")),
            Predicate::And(children) | Predicate::Or(children) => {
                if children.is_empty() {
                    return None;
                }
                let function = if matches!(self, Predicate::And(_)) {
                    "AND"
                } else {
                    "OR"
                };
                let children = children
                    .iter()
                    .map(Predicate::to_rest_json)
                    .collect::<Option<Vec<_>>>()?;
                Some(serde_json::json!({
                    "kind": "COMPOUND",
                    "function": function,
                    "children": children,
                }))
            }
            Predicate::Not(_) => None,
            Predicate::Leaf {
                column,
                index,
                data_type,
                op,
                literals,
            } => {
                if matches!(op, PredicateOperator::Like) && literals.len() != 1 {
                    return None;
                }
                let literals = literals
                    .iter()
                    .map(datum_to_rest_json)
                    .collect::<Option<Vec<_>>>()?;
                Some(serde_json::json!({
                    "kind": "LEAF",
                    "transform": {
                        "name": "FIELD_REF",
                        "fieldRef": {
                            "index": index,
                            "name": column,
                            "type": serde_json::to_value(data_type).ok()?,
                        },
                    },
                    "function": rest_leaf_function(*op),
                    "literals": literals,
                }))
            }
        }
    }
}

fn rest_constant_leaf(function: &str) -> serde_json::Value {
    serde_json::json!({
        "kind": "LEAF",
        "transform": {"name": "NULL"},
        "function": function,
        "literals": [],
    })
}

fn rest_leaf_function(op: PredicateOperator) -> &'static str {
    match op {
        PredicateOperator::IsNull => "IS_NULL",
        PredicateOperator::IsNaN => "IS_NAN",
        PredicateOperator::IsNotNull => "IS_NOT_NULL",
        PredicateOperator::Eq => "EQUAL",
        PredicateOperator::NotEq => "NOT_EQUAL",
        PredicateOperator::Lt => "LESS_THAN",
        PredicateOperator::LtEq => "LESS_OR_EQUAL",
        PredicateOperator::Gt => "GREATER_THAN",
        PredicateOperator::GtEq => "GREATER_OR_EQUAL",
        PredicateOperator::In => "IN",
        PredicateOperator::NotIn => "NOT_IN",
        PredicateOperator::StartsWith => "STARTS_WITH",
        PredicateOperator::EndsWith => "ENDS_WITH",
        PredicateOperator::Contains => "CONTAINS",
        PredicateOperator::MatchAny => "MATCH_ANY",
        PredicateOperator::MatchAll => "MATCH_ALL",
        PredicateOperator::ArrayContains => "ARRAY_CONTAINS",
        PredicateOperator::ArraysOverlap => "ARRAYS_OVERLAP",
        PredicateOperator::BBoxIntersects => "BBOX_INTERSECTS",
        PredicateOperator::ArrayContainsAll => "ARRAY_CONTAINS_ALL",
        PredicateOperator::Like => "LIKE",
        PredicateOperator::Between => "BETWEEN",
        PredicateOperator::NotBetween => "NOT_BETWEEN",
    }
}

/// A literal the way Java writes it, for the types Java can also read back.
fn datum_to_rest_json(datum: &Datum) -> Option<serde_json::Value> {
    match datum {
        Datum::Bool(value) => Some(serde_json::Value::Bool(*value)),
        Datum::TinyInt(value) => Some(serde_json::Value::from(*value)),
        Datum::SmallInt(value) => Some(serde_json::Value::from(*value)),
        Datum::Int(value) => Some(serde_json::Value::from(*value)),
        Datum::Long(value) => Some(serde_json::Value::from(*value)),
        Datum::Float(value) => serde_json::Number::from_f64(f64::from(*value)).map(Into::into),
        Datum::Double(value) => serde_json::Number::from_f64(*value).map(Into::into),
        Datum::String(value) => Some(serde_json::Value::String(value.clone())),
        _ => None,
    }
}

fn rest_json_err(detail: impl fmt::Display) -> Error {
    Error::DataInvalid {
        message: format!("cannot parse REST catalog predicate JSON: {detail}"),
        source: None,
    }
}

fn parse_rest_predicate(
    value: &serde_json::Value,
    builder: &PredicateBuilder,
    fields: &[DataField],
) -> Result<Predicate> {
    let kind = str_prop(value, "kind")?;
    match kind {
        "COMPOUND" => {
            let raw_children = value
                .get("children")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| rest_json_err("COMPOUND without children"))?;
            // Java rejects empty AND/OR; normalizing an empty AND to AlwaysTrue
            // would turn a malformed auth filter into allow-all.
            if raw_children.is_empty() {
                return Err(rest_json_err("COMPOUND with empty children"));
            }
            let children = raw_children
                .iter()
                .map(|child| parse_rest_predicate(child, builder, fields))
                .collect::<Result<Vec<_>>>()?;
            match str_prop(value, "function")? {
                "AND" => Ok(Predicate::and(children)),
                "OR" => Ok(Predicate::or(children)),
                other => Err(rest_json_err(format!("compound function `{other}`"))),
            }
        }
        "LEAF" => parse_rest_leaf(value, builder, fields),
        other => Err(rest_json_err(format!("predicate kind `{other}`"))),
    }
}

fn parse_rest_leaf(
    value: &serde_json::Value,
    builder: &PredicateBuilder,
    fields: &[DataField],
) -> Result<Predicate> {
    // Java requires a well-formed transform on every leaf (`fromJson` calls
    // `transform.outputType()`), so resolve it before anything else — accepting
    // a malformed leaf as AlwaysTrue would turn it into allow-all.
    let transform = value
        .get("transform")
        .ok_or_else(|| rest_json_err("LEAF without transform"))?;
    let transform_name = str_prop(transform, "name")?;

    // AlwaysTrue/AlwaysFalse: Java builds them with the NULL transform
    // (`PredicateBuilder::alwaysTrue`), so the function decides and no field is
    // resolved. Any other transform with these functions fails closed.
    if let function @ ("TRUE" | "FALSE") = str_prop(value, "function")? {
        if transform_name != "NULL" {
            return Err(rest_json_err(format!(
                "{function} with transform `{transform_name}`"
            )));
        }
        return Ok(if function == "TRUE" {
            Predicate::AlwaysTrue
        } else {
            Predicate::AlwaysFalse
        });
    }

    // Non-FIELD_REF transforms (CAST, CONCAT, ...) cannot be evaluated here.
    if transform_name != "FIELD_REF" {
        return Err(rest_json_err(format!("transform `{transform_name}`")));
    }
    let field = transform
        .get("fieldRef")
        .and_then(|r| r.get("name"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| rest_json_err("FIELD_REF without field name"))?;
    // Resolve by name; the local type is authoritative (Java PredicateRemapper).
    let data_type = fields
        .iter()
        .find(|f| f.name() == field)
        .map(|f| f.data_type())
        .ok_or_else(|| rest_json_err(format!("unknown field `{field}`")))?;

    let function = str_prop(value, "function")?;
    let double = DataType::Double(Default::default());
    let string = DataType::VarChar(crate::spec::VarCharType::string_type());
    let literal_data_type = match function {
        "BBOX_INTERSECTS" => &double,
        "MATCH_ANY" | "MATCH_ALL" => {
            if !matches!(data_type, DataType::Char(_) | DataType::VarChar(_)) {
                return Err(rest_json_err(format!(
                    "{function} requires a character string field, got {data_type:?}"
                )));
            }
            &string
        }
        "ARRAY_CONTAINS" | "ARRAYS_OVERLAP" | "ARRAY_CONTAINS_ALL" => match data_type {
            DataType::Array(array) => array.element_type(),
            other => {
                return Err(rest_json_err(format!(
                    "{function} requires an ARRAY field, got {other:?}"
                )))
            }
        },
        _ => data_type,
    };
    // Convert every literal up front (like Java `deserializeLiterals`) so a
    // malformed extra literal fails the parse. JSON null -> `None` (SQL NULL).
    let literals: Vec<Option<Datum>> = value
        .get("literals")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| rest_json_err(format!("{function} without literals")))?
        .iter()
        .map(|v| match v {
            serde_json::Value::Null => Ok(None),
            v => Ok(Some(json_to_datum(v, literal_data_type)?)),
        })
        .collect::<Result<Vec<_>>>()?;
    // Binary/ternary leaves test false for every row on a null literal
    // (`None` -> AlwaysFalse).
    let one_literal = || -> Result<Option<Datum>> {
        literals
            .first()
            .cloned()
            .ok_or_else(|| rest_json_err(format!("{function} without literal")))
    };
    let two_literals = || -> Result<Option<(Datum, Datum)>> {
        match (literals.first(), literals.get(1)) {
            (Some(low), Some(high)) => Ok(low.clone().zip(high.clone())),
            _ => Err(rest_json_err(format!("{function} needs two literals"))),
        }
    };
    let binary =
        |lit: Option<Datum>, build: &dyn Fn(Datum) -> Result<Predicate>| -> Result<Predicate> {
            match lit {
                Some(lit) => build(lit),
                None => Ok(Predicate::AlwaysFalse),
            }
        };

    match function {
        "IS_NULL" => builder.is_null(field),
        "IS_NAN" => builder.is_nan(field),
        "IS_NOT_NULL" => builder.is_not_null(field),
        "EQUAL" => binary(one_literal()?, &|l| builder.equal(field, l)),
        "NOT_EQUAL" => binary(one_literal()?, &|l| builder.not_equal(field, l)),
        "GREATER_THAN" => binary(one_literal()?, &|l| builder.greater_than(field, l)),
        "GREATER_OR_EQUAL" => binary(one_literal()?, &|l| builder.greater_or_equal(field, l)),
        "LESS_THAN" => binary(one_literal()?, &|l| builder.less_than(field, l)),
        "LESS_OR_EQUAL" => binary(one_literal()?, &|l| builder.less_or_equal(field, l)),
        "IN" => builder.is_in_with_nulls(field, literals),
        "NOT_IN" => builder.is_not_in_with_nulls(field, literals),
        "STARTS_WITH" => binary(one_literal()?, &|l| builder.starts_with(field, l)),
        "ENDS_WITH" => binary(one_literal()?, &|l| builder.ends_with(field, l)),
        "CONTAINS" => binary(one_literal()?, &|l| builder.contains(field, l)),
        "MATCH_ANY" | "MATCH_ALL" => match literals.as_slice() {
            [Some(Datum::String(query)), Some(Datum::String(options))] => {
                builder.text_match(field, query, function == "MATCH_ALL", options)
            }
            [None, _] | [_, None] => Ok(Predicate::AlwaysFalse),
            _ => Err(rest_json_err(format!("{function} needs two literals"))),
        },
        "BBOX_INTERSECTS" => {
            let [Some(Datum::Double(a)), Some(Datum::Double(b)), Some(Datum::Double(c)), Some(Datum::Double(d))] =
                literals.as_slice()
            else {
                return Err(rest_json_err(
                    "BBOX_INTERSECTS expects four double coordinates",
                ));
            };
            builder.bbox_intersects(field, *a, *b, *c, *d)
        }
        "ARRAY_CONTAINS" => binary(one_literal()?, &|l| builder.array_contains(field, l)),
        "ARRAYS_OVERLAP" => {
            let datums = literals.iter().flatten().cloned().collect::<Vec<_>>();
            if datums.is_empty() {
                Ok(Predicate::AlwaysFalse)
            } else {
                builder.arrays_overlap(field, datums)
            }
        }
        "ARRAY_CONTAINS_ALL" => {
            if literals.iter().any(Option::is_none) {
                Ok(Predicate::AlwaysFalse)
            } else {
                builder.array_contains_all(field, literals.iter().flatten().cloned().collect())
            }
        }
        "LIKE" => match one_literal()? {
            Some(l) => {
                if let Datum::String(pattern) = &l {
                    if invalid_like_escape(pattern).is_some() {
                        return Err(rest_json_err(format!(
                            "invalid LIKE escape sequence in `{pattern}`"
                        )));
                    }
                }
                builder.like(field, l, None)
            }
            None => Ok(Predicate::AlwaysFalse),
        },
        "BETWEEN" => match two_literals()? {
            Some((low, high)) => builder.between(field, low, high),
            None => Ok(Predicate::AlwaysFalse),
        },
        "NOT_BETWEEN" => match two_literals()? {
            Some((low, high)) => builder.not_between(field, low, high),
            None => Ok(Predicate::AlwaysFalse),
        },
        other => Err(rest_json_err(format!("leaf function `{other}`"))),
    }
}

/// Character position of the first escape rejected by Java and PyPaimon.
/// DataFusion uses Arrow's more permissive grammar.
pub fn invalid_like_escape(pattern: &str) -> Option<usize> {
    let mut chars = pattern.chars().enumerate();
    while let Some((index, c)) = chars.next() {
        if c == '\\' && !matches!(chars.next(), Some((_, '_' | '%' | '\\'))) {
            return Some(index);
        }
    }
    None
}

fn str_prop<'a>(value: &'a serde_json::Value, key: &str) -> Result<&'a str> {
    value
        .get(key)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| rest_json_err(format!("missing `{key}`")))
}

fn json_to_datum(value: &serde_json::Value, data_type: &DataType) -> Result<Datum> {
    let type_err = || rest_json_err(format!("literal {value} for type {data_type:?}"));
    match data_type {
        DataType::Boolean(_) => value.as_bool().map(Datum::Bool).ok_or_else(type_err),
        DataType::TinyInt(_) => int_datum(value, |v| i8::try_from(v).ok().map(Datum::TinyInt)),
        DataType::SmallInt(_) => int_datum(value, |v| i16::try_from(v).ok().map(Datum::SmallInt)),
        DataType::Int(_) => int_datum(value, |v| i32::try_from(v).ok().map(Datum::Int)),
        DataType::BigInt(_) => int_datum(value, |v| Some(Datum::Long(v))),
        // Integral FLOAT forms narrow directly (Java `Long.floatValue()`, one
        // rounding); going through f64 would round twice.
        DataType::Float(_) => {
            let narrowed = if let Some(i) = value.as_i64() {
                Some(i as f32)
            } else if let Some(u) = value.as_u64() {
                Some(u as f32)
            } else {
                value.as_f64().map(|v| v as f32)
            };
            narrowed.map(Datum::Float).ok_or_else(type_err)
        }
        DataType::Double(_) => value.as_f64().map(Datum::Double).ok_or_else(type_err),
        DataType::Char(_) | DataType::VarChar(_) => value
            .as_str()
            .map(|s| Datum::String(s.to_string()))
            .ok_or_else(type_err),
        // Java `LeafPredicate.toJsonFriendly`: ISO strings, and a plain decimal
        // string rounded HALF_UP to the column scale (`Decimal.fromBigDecimal`).
        DataType::Date(_) => value
            .as_str()
            .and_then(|s| chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d").ok())
            .map(|date| {
                let epoch = chrono::DateTime::UNIX_EPOCH.date_naive();
                Datum::Date((date - epoch).num_days() as i32)
            })
            .ok_or_else(type_err),
        DataType::Time(_) => value
            .as_str()
            .and_then(|s| {
                chrono::NaiveTime::parse_from_str(s, "%H:%M:%S%.f")
                    .or_else(|_| chrono::NaiveTime::parse_from_str(s, "%H:%M"))
                    .ok()
            })
            .filter(|time| !is_leap_second(time))
            .map(|time| {
                use chrono::Timelike;
                let millis =
                    time.num_seconds_from_midnight() * 1000 + time.nanosecond() / 1_000_000;
                Datum::Time(millis as i32)
            })
            .ok_or_else(type_err),
        DataType::Timestamp(_) => value
            .as_str()
            .and_then(|s| {
                chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f")
                    .or_else(|_| chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M"))
                    .ok()
            })
            .filter(|datetime| !is_leap_second(datetime))
            .map(|datetime| {
                let (millis, nanos) = millis_and_nanos(datetime.and_utc());
                Datum::Timestamp { millis, nanos }
            })
            .ok_or_else(type_err),
        DataType::LocalZonedTimestamp(_) => value
            .as_str()
            .and_then(parse_instant)
            .map(|instant| {
                let (millis, nanos) = millis_and_nanos(instant);
                Datum::LocalZonedTimestamp { millis, nanos }
            })
            .ok_or_else(type_err),
        DataType::Decimal(decimal) => value
            .as_str()
            .and_then(|s| decimal_literal(s, decimal.precision(), decimal.scale()))
            .ok_or_else(type_err),
        other => Err(rest_json_err(format!(
            "literal conversion for type {other:?} is not supported"
        ))),
    }
}

/// Java `Instant.toString()` is UTC with a signed year outside 0000..=9999,
/// which RFC 3339 cannot carry.
fn parse_instant(text: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    match text.strip_suffix('Z') {
        Some(local) => chrono::NaiveDateTime::parse_from_str(local, "%Y-%m-%dT%H:%M:%S%.f")
            .ok()
            .and_then(fold_leap_second)
            .map(|datetime| datetime.and_utc()),
        None => chrono::DateTime::parse_from_rfc3339(text)
            .ok()
            .and_then(fold_leap_second)
            .map(|instant| instant.to_utc()),
    }
}

/// chrono reads second 60 as a leap second; Java's `LocalTime` and `LocalDateTime` refuse it.
fn is_leap_second(time: &impl chrono::Timelike) -> bool {
    time.nanosecond() >= 1_000_000_000
}

/// Java's `Instant.parse` folds `23:59:60` into `23:59:59` and refuses any other leap second.
fn fold_leap_second<T: chrono::Timelike>(time: T) -> Option<T> {
    if !is_leap_second(&time) {
        Some(time)
    } else if time.hour() == 23 && time.minute() == 59 {
        time.with_nanosecond(time.nanosecond() - 1_000_000_000)
    } else {
        None
    }
}

/// Epoch millis and the nanos within that milli, as Paimon `Timestamp` keeps them.
fn millis_and_nanos(instant: chrono::DateTime<chrono::Utc>) -> (i64, i32) {
    (
        instant.timestamp_millis(),
        (instant.timestamp_subsec_nanos() % 1_000_000) as i32,
    )
}

/// `None` when the rounded value no longer fits `precision`, where Java gives a
/// null literal.
fn decimal_literal(text: &str, precision: u32, scale: u32) -> Option<Datum> {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole
            .chars()
            .chain(fraction.chars())
            .all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let mut unscaled: i128 = 0;
    for c in whole.chars().chain(fraction.chars()) {
        unscaled = unscaled
            .checked_mul(10)?
            .checked_add(i128::from(c as u8 - b'0'))?;
    }
    let literal_scale = fraction.len() as u32;
    if literal_scale > scale {
        let divisor = 10i128.checked_pow(literal_scale - scale)?;
        let (quotient, remainder) = (unscaled / divisor, unscaled % divisor);
        // HALF_UP on the magnitude, before the sign is applied; `remainder * 2`
        // can overflow at 38 digits.
        unscaled = quotient + i128::from(remainder >= divisor - remainder);
    } else {
        unscaled = unscaled.checked_mul(10i128.checked_pow(scale - literal_scale)?)?;
    }
    let digit_count = unscaled.checked_ilog10().map_or(1, |log| log + 1);
    // Java counts the digits of the rounded value, dropping leading zeros, so
    // `0.05` at scale 2 has precision 1.
    if digit_count > precision {
        return None;
    }
    Some(Datum::Decimal {
        unscaled: if negative { -unscaled } else { unscaled },
        precision,
        scale,
    })
}

fn int_datum(value: &serde_json::Value, build: impl Fn(i64) -> Option<Datum>) -> Result<Datum> {
    value
        .as_i64()
        .and_then(build)
        .ok_or_else(|| rest_json_err(format!("integer literal {value}")))
}

/// Java `Transform` counterpart (see `org.apache.paimon.predicate.Transform`):
/// the value-producing side of Java predicates and column masking.
#[derive(Debug, Clone, PartialEq)]
pub enum Transform {
    /// `NULL`: always null.
    Null,
    /// `FIELD_REF`: another field's value.
    FieldRef(usize),
    /// `CAST`: a field cast to a type.
    Cast(usize, DataType),
    /// Extract a Gregorian calendar field from DATE or TIMESTAMP.
    DateExtract(usize, DatePart),
    /// String transforms over mixed literal / field inputs.
    Upper(Vec<TransformInput>),
    /// Lowercase of the inputs.
    Lower(Vec<TransformInput>),
    /// Concatenation of the inputs.
    Concat(Vec<TransformInput>),
    /// Concatenation where the first input is the separator.
    ConcatWs(Vec<TransformInput>),
    /// SQL substring with one-based, zero or negative positions.
    Substring(Vec<TransformInput>),
    /// Remove whole characters at the requested ends.
    Trim(Vec<TransformInput>, TrimFlag),
    /// Number of Unicode characters, as INT.
    Length(TransformInput),
    /// Number of UTF-8 bits, as INT.
    BitLength(TransformInput),
    /// SQL LPAD/RPAD.
    Pad(Vec<TransformInput>, PadDirection),
    /// Map or delete Unicode characters.
    Translate(Vec<TransformInput>),
    /// SQL overlay with optional replacement length.
    Overlay(Vec<TransformInput>),
}

/// Calendar fields exposed by Java DateExtractTransform subclasses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DatePart {
    /// Proleptic Gregorian year, including year zero and negative years.
    Year,
    /// Month numbered 1 through 12.
    Month,
    /// Day of month, numbered 1 through 31.
    Day,
    /// Hour of day, or zero for DATE.
    Hour,
    /// Minute of hour, or zero for DATE.
    Minute,
    /// Second of minute, or zero for DATE.
    Second,
    /// Quarter numbered 1 through 4.
    Quarter,
    /// Day of year, numbered 1 through 366.
    DayOfYear,
    /// Monday is zero; Sunday is six.
    Weekday,
    /// Monday is one; Sunday is seven.
    IsoDayOfWeek,
    /// Sunday is one; Saturday is seven.
    DayOfWeek,
    /// ISO week of the week-based year, numbered 1 through 53.
    Week,
    /// ISO week-based year, which can differ from the calendar year.
    YearOfWeek,
}

impl DatePart {
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "YEAR" => Self::Year,
            "MONTH" => Self::Month,
            "DAY" => Self::Day,
            "HOUR" => Self::Hour,
            "MINUTE" => Self::Minute,
            "SECOND" => Self::Second,
            "QUARTER" => Self::Quarter,
            "DAY_OF_YEAR" => Self::DayOfYear,
            "WEEKDAY" => Self::Weekday,
            "ISO_DAY_OF_WEEK" => Self::IsoDayOfWeek,
            "DAY_OF_WEEK" => Self::DayOfWeek,
            "WEEK" => Self::Week,
            "YEAR_OF_WEEK" => Self::YearOfWeek,
            _ => return None,
        })
    }
}

/// The ends selected by Java's TRIM transform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimFlag {
    /// Remove leading characters.
    Leading,
    /// Remove trailing characters.
    Trailing,
    /// Remove characters at both ends.
    Both,
}

/// The side selected by Java's PAD transform.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PadDirection {
    /// Prefix the padding.
    Left,
    /// Append the padding.
    Right,
}

/// One input of a [`Transform`].
#[derive(Debug, Clone, PartialEq)]
pub enum TransformInput {
    /// A string literal (`None` = a JSON `null` input, i.e. SQL NULL).
    Literal(Option<String>),
    /// An integer position or length, checked as a Java int when evaluated.
    Integer(Option<i64>),
    /// SUBSTRING parses string and large integral positions only after NULL checks.
    IntegerText(String),
    /// A field reference.
    Field(usize),
}

impl Transform {
    /// Parse a `Transform` from the REST catalog wire format (Java `Transform`
    /// JSON). Fields resolve by name against `fields`; anything unknown errors
    /// (fail-closed).
    pub fn from_rest_json(json: &str, fields: &[DataField]) -> Result<Transform> {
        let value: serde_json::Value = serde_json::from_str(json).map_err(rest_json_err)?;
        parse_rest_transform(&value, fields)
    }

    /// Collect the table-schema field indices this transform reads.
    pub fn collect_field_indices(&self, out: &mut std::collections::HashSet<usize>) {
        match self {
            Transform::Null => {}
            Transform::FieldRef(index)
            | Transform::Cast(index, _)
            | Transform::DateExtract(index, _) => {
                out.insert(*index);
            }
            _ => {
                for input in self.inputs() {
                    if let TransformInput::Field(index) = input {
                        out.insert(*index);
                    }
                }
            }
        }
    }

    pub(crate) fn inputs(&self) -> &[TransformInput] {
        match self {
            Self::Upper(inputs)
            | Self::Lower(inputs)
            | Self::Concat(inputs)
            | Self::ConcatWs(inputs)
            | Self::Substring(inputs)
            | Self::Trim(inputs, _)
            | Self::Pad(inputs, _)
            | Self::Translate(inputs)
            | Self::Overlay(inputs) => inputs,
            Self::Length(input) | Self::BitLength(input) => std::slice::from_ref(input),
            _ => &[],
        }
    }
}

fn parse_rest_transform(value: &serde_json::Value, fields: &[DataField]) -> Result<Transform> {
    let field_index = |name: &str| -> Result<usize> {
        fields
            .iter()
            .position(|f| f.name() == name)
            .ok_or_else(|| rest_json_err(format!("unknown field `{name}`")))
    };
    let field_ref_index = |v: &serde_json::Value| -> Result<usize> {
        v.get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| rest_json_err("FIELD_REF without field name"))
            .and_then(field_index)
    };
    // Mirrors Java StringTransform: inputs are strings, nulls, or string-typed
    // field references; arity checks match the Java constructors.
    let string_inputs = |min: usize, max: usize| -> Result<Vec<TransformInput>> {
        let inputs = value
            .get("inputs")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| rest_json_err("string transform without inputs"))?
            .iter()
            .map(|input| match input {
                serde_json::Value::String(s) => Ok(TransformInput::Literal(Some(s.clone()))),
                serde_json::Value::Null => Ok(TransformInput::Literal(None)),
                serde_json::Value::Object(_) => {
                    let index = field_ref_index(input)?;
                    check_input_type(input, false)?;
                    match fields[index].data_type() {
                        DataType::Char(_) | DataType::VarChar(_) => {
                            Ok(TransformInput::Field(index))
                        }
                        other => Err(rest_json_err(format!(
                            "string transform input `{}` has non-string type {other:?}",
                            fields[index].name()
                        ))),
                    }
                }
                other => Err(rest_json_err(format!("transform input {other}"))),
            })
            .collect::<Result<Vec<_>>>()?;
        if inputs.len() < min || inputs.len() > max {
            return Err(rest_json_err(format!(
                "string transform expects {min}..={max} inputs, got {}",
                inputs.len()
            )));
        }
        Ok(inputs)
    };
    match str_prop(value, "name")? {
        "NULL" => Ok(Transform::Null),
        "FIELD_REF" => Ok(Transform::FieldRef(field_ref_index(
            value
                .get("fieldRef")
                .ok_or_else(|| rest_json_err("FIELD_REF without fieldRef"))?,
        )?)),
        "CAST" => {
            let index = field_ref_index(
                value
                    .get("fieldRef")
                    .ok_or_else(|| rest_json_err("CAST without fieldRef"))?,
            )?;
            let to: DataType = value
                .get("type")
                .and_then(|t| serde_json::from_value(t.clone()).ok())
                .ok_or_else(|| rest_json_err("CAST without a parseable type"))?;
            // Whether the cast is applicable is checked where the mask is
            // applied (arrow cast + output-type equality), not here.
            Ok(Transform::Cast(index, to))
        }
        "UPPER" => Ok(Transform::Upper(string_inputs(1, 1)?)),
        "LOWER" => Ok(Transform::Lower(string_inputs(1, 1)?)),
        "CONCAT" => Ok(Transform::Concat(string_inputs(0, usize::MAX)?)),
        "CONCAT_WS" => Ok(Transform::ConcatWs(string_inputs(2, usize::MAX)?)),
        "SUBSTRING" => Ok(Transform::Substring(transform_inputs(
            value,
            fields,
            2,
            3,
            &[1, 2],
            true,
        )?)),
        "TRIM" => {
            let flag = match str_prop(value, "trimFlag")? {
                "LEADING" => TrimFlag::Leading,
                "TRAILING" => TrimFlag::Trailing,
                "BOTH" => TrimFlag::Both,
                flag => return Err(rest_json_err(format!("invalid trimFlag `{flag}`"))),
            };
            Ok(Transform::Trim(string_inputs(1, 2)?, flag))
        }
        "LENGTH" => Ok(Transform::Length(string_inputs(1, 1)?.remove(0))),
        "BIT_LENGTH" => Ok(Transform::BitLength(string_inputs(1, 1)?.remove(0))),
        "PAD" => {
            let direction = match str_prop(value, "direction")? {
                "LEFT" => PadDirection::Left,
                "RIGHT" => PadDirection::Right,
                direction => {
                    return Err(rest_json_err(format!(
                        "invalid PAD direction `{direction}`"
                    )))
                }
            };
            Ok(Transform::Pad(
                transform_inputs(value, fields, 3, 3, &[1], false)?,
                direction,
            ))
        }
        "TRANSLATE" => Ok(Transform::Translate(string_inputs(3, 3)?)),
        "OVERLAY" => Ok(Transform::Overlay(transform_inputs(
            value,
            fields,
            3,
            4,
            &[2, 3],
            false,
        )?)),
        name if DatePart::from_name(name).is_some() => {
            let input = value
                .get("fieldRef")
                .ok_or_else(|| rest_json_err("calendar transform without fieldRef"))?;
            check_calendar_input_type(input)?;
            let index = field_ref_index(input)?;
            if !matches!(fields[index].data_type(), DataType::Date(_))
                && !matches!(fields[index].data_type(), DataType::Timestamp(t) if t.precision() <= 9)
            {
                return Err(rest_json_err(
                    "calendar transforms require DATE or TIMESTAMP without time zone",
                ));
            }
            Ok(Transform::DateExtract(
                index,
                DatePart::from_name(name).unwrap(),
            ))
        }
        other => Err(rest_json_err(format!("transform `{other}`"))),
    }
}

/// Validate Java's atomic FieldRef type spellings before binding the current schema.
fn check_calendar_input_type(input: &serde_json::Value) -> Result<()> {
    static TYPE: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(concat!(
            r"(?i)^\s*(?:DATE(?:\s+(?:NOT\s+)?NULL)?|",
            r"TIMESTAMP\s*\(\s*([0-9]+)\s*\)",
            r"(?:\s*WITHOUT\s+TIME\s+ZONE(?:\s+(?:NOT\s+)?NULL)?|\s*(?:NOT\s+)?NULL)?|",
            r"TIMESTAMP(?:\s+WITHOUT\s+TIME\s+ZONE)?(?:\s+(?:NOT\s+)?NULL)?)\s*$"
        ))
        .unwrap()
    });
    let stored = input.get("type").and_then(serde_json::Value::as_str);
    if stored
        .and_then(|stored| TYPE.captures(stored))
        .is_some_and(|captures| {
            captures.get(1).is_none_or(|precision| {
                precision
                    .as_str()
                    .parse::<u32>()
                    .is_ok_and(|precision| precision <= 9)
            })
        })
    {
        Ok(())
    } else {
        Err(rest_json_err(
            "calendar transforms require DATE or TIMESTAMP without time zone",
        ))
    }
}

/// Bind mixed string/integer inputs by name to the actual table schema.
fn transform_inputs(
    value: &serde_json::Value,
    fields: &[DataField],
    min: usize,
    max: usize,
    integers: &[usize],
    string_positions: bool,
) -> Result<Vec<TransformInput>> {
    let inputs = value
        .get("inputs")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| rest_json_err("transform without inputs"))?;
    if !(min..=max).contains(&inputs.len()) {
        return Err(rest_json_err(format!(
            "transform expects {min}..={max} inputs, got {}",
            inputs.len()
        )));
    }
    inputs
        .iter()
        .enumerate()
        .map(|(slot, input)| {
            let integer = integers.contains(&slot);
            match input {
                serde_json::Value::Null => Ok(if integer {
                    TransformInput::Integer(None)
                } else {
                    TransformInput::Literal(None)
                }),
                serde_json::Value::String(text) if !integer => {
                    Ok(TransformInput::Literal(Some(text.clone())))
                }
                serde_json::Value::String(text) if string_positions => {
                    Ok(TransformInput::IntegerText(text.clone()))
                }
                serde_json::Value::Number(number) if integer => {
                    // arbitrary_precision retains the lexical integer even beyond
                    // i64. SUBSTRING must not convert it before row NULL checks.
                    let text = number.to_string();
                    if text
                        .strip_prefix('-')
                        .unwrap_or(&text)
                        .bytes()
                        .all(|c| c.is_ascii_digit())
                    {
                        match number.as_i64() {
                            Some(number) => Ok(TransformInput::Integer(Some(number))),
                            None if string_positions => Ok(TransformInput::IntegerText(text)),
                            None => Err(rest_json_err("position exceeds BIGINT range")),
                        }
                    } else {
                        Err(rest_json_err("position must be an integral number"))
                    }
                }
                serde_json::Value::Object(_) => {
                    let name = str_prop(input, "name")?;
                    if !string_positions {
                        check_input_type(input, integer)?;
                    } else if let Some(stored) = input.get("type").filter(|value| !value.is_null())
                    {
                        serde_json::from_value::<DataType>(stored.clone())
                            .map_err(rest_json_err)?;
                    }
                    let index = fields
                        .iter()
                        .position(|field| field.name() == name)
                        .ok_or_else(|| rest_json_err(format!("unknown field `{name}`")))?;
                    let valid = if integer {
                        matches!(
                            fields[index].data_type(),
                            DataType::TinyInt(_)
                                | DataType::SmallInt(_)
                                | DataType::Int(_)
                                | DataType::BigInt(_)
                        )
                    } else {
                        matches!(
                            fields[index].data_type(),
                            DataType::Char(_) | DataType::VarChar(_)
                        )
                    };
                    if !valid {
                        return Err(rest_json_err(format!(
                            "invalid type for transform input `{name}`"
                        )));
                    }
                    Ok(TransformInput::Field(index))
                }
                _ => Err(rest_json_err(format!("invalid transform input {input}"))),
            }
        })
        .collect()
}

/// Java checks the wire FieldRef family before replacing it from the schema.
/// SUBSTRING deliberately allows arbitrary stored families and validates the
/// rebound field at execution instead.
fn check_input_type(input: &serde_json::Value, integer: bool) -> Result<()> {
    let stored: DataType = input
        .get("type")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .ok_or_else(|| rest_json_err("transform field without a parseable type"))?;
    let valid = if integer {
        matches!(
            stored,
            DataType::TinyInt(_) | DataType::SmallInt(_) | DataType::Int(_) | DataType::BigInt(_)
        )
    } else {
        matches!(stored, DataType::Char(_) | DataType::VarChar(_))
    };
    if valid {
        Ok(())
    } else {
        Err(rest_json_err("invalid stored type for transform field"))
    }
}

// ---------------------------------------------------------------------------
// PredicateBuilder
// ---------------------------------------------------------------------------

/// Builds `Predicate` nodes from field names or resolved field references and
/// typed literals. Field selection is independent of the comparison operator.
///
/// Stores schema field metadata and validates column references in builder
/// methods. Unknown column names cause immediate errors (fail-fast).
///
/// Reference: Java `PredicateBuilder` — but uses field names instead of indices
/// for a more ergonomic Rust API.
pub struct PredicateBuilder {
    fields: Vec<DataField>,
    case_sensitive: bool,
}

impl PredicateBuilder {
    /// Create a new builder from schema fields, matching column names
    /// case-sensitively. Infallible.
    pub fn new(fields: &[DataField]) -> Self {
        Self::new_with_case_sensitive(fields, true)
    }

    /// Create a builder with explicit case sensitivity. When `case_sensitive`
    /// is `false`, column names are resolved by ASCII case-folding and an
    /// ambiguous (case-colliding) schema errors. Infallible.
    pub fn new_with_case_sensitive(fields: &[DataField], case_sensitive: bool) -> Self {
        Self {
            fields: fields.to_vec(),
            case_sensitive,
        }
    }

    // -- comparison operators --

    pub fn equal<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literal: Datum,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::Eq, vec![literal])
    }

    /// Resolve a top-level field for reuse with ordinary predicate operators.
    pub fn field(&self, name: &str) -> Result<FieldRef> {
        let index = self.resolve_field(name)?;
        Ok(FieldRef {
            root: Box::new(self.fields[index].clone()),
            index,
            path: vec![],
        })
    }

    /// Resolve a nested ROW input or project one child of an `ARRAY<ROW>`.
    /// For example, pass `builder.nested_field("items", &["id"])?` to
    /// `array_contains` to test membership in the array of item IDs.
    /// Path components are separate names, so dots in real column names remain
    /// unambiguous. NULL at any parent yields NULL during evaluation.
    ///
    /// ```
    /// # use paimon::spec::{DataField, DataType, Datum, IntType, RowType, PredicateBuilder};
    /// let fields = vec![DataField::new(0, "profile".into(), DataType::Row(
    ///     RowType::new(vec![DataField::new(1, "score".into(), DataType::Int(IntType::new()))])
    /// ))];
    /// let builder = PredicateBuilder::new(&fields);
    /// let score: paimon::spec::FieldRef = builder.nested_field("profile", &["score"])?;
    /// let equals = builder.equal(&score, Datum::Int(7))?;
    /// let present = builder.is_not_null(&score)?;
    /// # Ok::<(), paimon::Error>(())
    /// ```
    pub fn nested_field(&self, root: &str, path: &[&str]) -> Result<FieldRef> {
        let index = self.resolve_field(root)?;
        if path.is_empty() {
            return Err(Error::ConfigInvalid {
                message: "Nested field path must not be empty".into(),
            });
        }
        let root = self.fields[index].clone();
        let mut current = match root.data_type() {
            DataType::Array(array) if path.len() == 1 => array.element_type(),
            ty => ty,
        };
        let mut resolved = Vec::with_capacity(path.len());
        for name in path {
            let DataType::Row(row) = current else {
                return Err(Error::ConfigInvalid {
                    message: format!("Nested field path descends into non-ROW type {current:?}"),
                });
            };
            let field = row
                .fields()
                .iter()
                .filter(|f| {
                    if self.case_sensitive {
                        f.name() == *name
                    } else {
                        f.name().eq_ignore_ascii_case(name)
                    }
                })
                .collect::<Vec<_>>();
            if field.len() != 1 {
                return Err(Error::ConfigInvalid {
                    message: format!("Nested field '{name}' is missing or ambiguous"),
                });
            }
            current = field[0].data_type();
            let mut child = field[0].clone();
            if matches!(root.data_type(), DataType::Array(_)) {
                // A null ROW element also produces a null child value.
                let element = current.copy_with_nullable(true)?;
                child = child.with_data_type(DataType::Array(crate::spec::ArrayType::new(element)));
            }
            resolved.push(child);
        }
        Ok(FieldRef {
            root: Box::new(root),
            index,
            path: resolved,
        })
    }

    pub fn not_equal<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literal: Datum,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::NotEq, vec![literal])
    }

    pub fn less_than<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literal: Datum,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::Lt, vec![literal])
    }

    pub fn less_or_equal<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literal: Datum,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::LtEq, vec![literal])
    }

    pub fn greater_than<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literal: Datum,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::Gt, vec![literal])
    }

    pub fn greater_or_equal<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literal: Datum,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::GtEq, vec![literal])
    }

    /// Match at least one query term using the default full-text analyzer.
    pub fn match_any(&self, field: &str, query: &str) -> Result<Predicate> {
        self.text_match(field, query, false, "{}")
    }

    /// Match every distinct query term using the default full-text analyzer.
    pub fn match_all(&self, field: &str, query: &str) -> Result<Predicate> {
        self.text_match(field, query, true, "{}")
    }

    /// Match analyzed terms in a CHAR or VARCHAR column. Use
    /// [`CoreOptions::full_text_match_options`](crate::spec::CoreOptions::full_text_match_options)
    /// to bind the table's analyzer settings to the predicate.
    pub fn text_match(
        &self,
        field: &str,
        query: &str,
        all: bool,
        options: &str,
    ) -> Result<Predicate> {
        let options: std::collections::BTreeMap<String, String> = serde_json::from_str(options)
            .map_err(|error| Error::ConfigInvalid {
                message: format!("Invalid full-text options: {error}"),
            })?;
        let op = if all {
            PredicateOperator::MatchAll
        } else {
            PredicateOperator::MatchAny
        };
        self.leaf(
            field,
            op,
            vec![
                Datum::String(query.to_string()),
                Datum::String(serde_json::json!(options).to_string()),
            ],
        )
    }

    /// Closed XY envelope intersection on a planar GEOMETRY field.
    pub fn bbox_intersects<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        min_x: f64,
        min_y: f64,
        max_x: f64,
        max_y: f64,
    ) -> Result<Predicate> {
        self.leaf(
            field,
            PredicateOperator::BBoxIntersects,
            [min_x, min_y, max_x, max_y]
                .into_iter()
                .map(Datum::Double)
                .collect(),
        )
    }

    // -- null operators --

    pub fn is_null<'a>(&self, field: impl Into<PredicateField<'a>>) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::IsNull, vec![])
    }

    pub fn is_not_null<'a>(&self, field: impl Into<PredicateField<'a>>) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::IsNotNull, vec![])
    }

    /// Java IsNaN matches only FLOAT and DOUBLE NaNs, never NULL.
    pub fn is_nan<'a>(&self, field: impl Into<PredicateField<'a>>) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::IsNaN, vec![])
    }

    /// Build a partition predicate: AND of equal/is_null for each (field_name, datum) pair.
    pub fn partition_predicate(&self, fields: &[(&str, Option<Datum>)]) -> Result<Predicate> {
        let predicates: Vec<Predicate> = fields
            .iter()
            .map(|(name, value)| match value {
                Some(v) => self.equal(*name, v.clone()),
                None => self.is_null(*name),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Predicate::and(predicates))
    }

    // -- set operators --

    pub fn is_in<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literals: Vec<Datum>,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::In, literals)
    }

    pub fn is_not_in<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literals: Vec<Datum>,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::NotIn, literals)
    }

    /// Java IN ignores NULL literals; an empty/all-NULL list matches nothing.
    pub fn is_in_with_nulls<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literals: Vec<Option<Datum>>,
    ) -> Result<Predicate> {
        self.is_in(field, literals.into_iter().flatten().collect())
    }

    /// Java NOT IN fails every row if any literal is NULL.
    pub fn is_not_in_with_nulls<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        literals: Vec<Option<Datum>>,
    ) -> Result<Predicate> {
        let contains_null = literals.iter().any(Option::is_none);
        let predicate = self.is_not_in(field, literals.into_iter().flatten().collect())?;
        Ok(if contains_null {
            Predicate::AlwaysFalse
        } else {
            predicate
        })
    }

    // -- string operators --

    /// `field LIKE 'pat%'` shape. Retains an empty pattern as a string leaf,
    /// matching Java. Non-string `pattern` → [`Error::ConfigInvalid`].
    pub fn starts_with<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        pattern: Datum,
    ) -> Result<Predicate> {
        self.string_leaf(field, PredicateOperator::StartsWith, pattern)
    }

    /// `field LIKE '%pat'` shape, including an empty pattern.
    pub fn ends_with<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        pattern: Datum,
    ) -> Result<Predicate> {
        self.string_leaf(field, PredicateOperator::EndsWith, pattern)
    }

    /// `field LIKE '%pat%'` shape, including an empty pattern.
    pub fn contains<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        pattern: Datum,
    ) -> Result<Predicate> {
        self.string_leaf(field, PredicateOperator::Contains, pattern)
    }

    /// Build an element-membership predicate over an ARRAY column.
    pub fn array_contains<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        element: Datum,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::ArrayContains, vec![element])
    }

    /// Build an any-element membership predicate over an ARRAY column.
    pub fn arrays_overlap<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        elements: Vec<Datum>,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::ArraysOverlap, elements)
    }

    /// Build an all-elements membership predicate over an ARRAY column.
    ///
    /// An empty literal list is retained as a leaf: it matches non-null arrays,
    /// while the multivalue index must fall back because it cannot distinguish
    /// null arrays from empty arrays.
    pub fn array_contains_all<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        elements: Vec<Datum>,
    ) -> Result<Predicate> {
        self.leaf(field, PredicateOperator::ArrayContainsAll, elements)
    }

    /// `field LIKE '<pattern>'` with optional `escape` character (default `\`).
    /// Mirrors Java `LikeOptimization`: rewrites `prefix%` / `%suffix` /
    /// `%mid%` / no-wildcard patterns into [`PredicateOperator::StartsWith`] /
    /// [`PredicateOperator::EndsWith`] / [`PredicateOperator::Contains`] /
    /// [`PredicateOperator::Eq`]; falls back to a [`PredicateOperator::Like`]
    /// leaf for empty or all-wildcard patterns and anything more complex
    /// (`_`, multi-segment `%`, escaped wildcards). The `Like` evaluator follows
    /// arrow_string `like` kernel semantics for the residual cases.
    ///
    /// `escape == None` defaults to `\`. Any other ESCAPE character is
    /// rejected with [`Error::ConfigInvalid`] (the DataFusion translator turns
    /// that into a fall-open).
    pub fn like<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        pattern: Datum,
        escape: Option<char>,
    ) -> Result<Predicate> {
        let pattern_str = match &pattern {
            Datum::String(s) => s.clone(),
            other => {
                return Err(Error::ConfigInvalid {
                    message: format!("LIKE requires a string pattern, got {other}"),
                });
            }
        };
        let escape_char = escape.unwrap_or('\\');
        if escape_char != '\\' {
            return Err(Error::ConfigInvalid {
                message: format!(
                    "LIKE escape character {escape_char:?} is not supported (only '\\\\')"
                ),
            });
        }

        match optimize_like_pattern(&pattern_str) {
            LikeShape::Literal(s) => self.equal(field, Datum::String(s)),
            LikeShape::StartsWith(prefix) => self.starts_with(field, Datum::String(prefix)),
            LikeShape::EndsWith(suffix) => self.ends_with(field, Datum::String(suffix)),
            LikeShape::Contains(mid) => self.contains(field, Datum::String(mid)),
            LikeShape::Residual => self.leaf(field, PredicateOperator::Like, vec![pattern]),
        }
    }

    // -- range operators --

    /// `field BETWEEN low AND high`. SQL semantics: inclusive on both ends.
    /// `low > high` short-circuits to [`Predicate::AlwaysFalse`] (no value can
    /// be between an empty range).
    pub fn between<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        low: Datum,
        high: Datum,
    ) -> Result<Predicate> {
        self.range_leaf(field, PredicateOperator::Between, low, high)
    }

    /// `field NOT BETWEEN low AND high`. SQL three-valued logic: NULL value
    /// → NULL → treated as false, matching the existing `NotEq` evaluator.
    /// `low > high` short-circuits to `IsNotNull(field)` (every non-null value
    /// is "not between" an empty range).
    pub fn not_between<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        low: Datum,
        high: Datum,
    ) -> Result<Predicate> {
        self.range_leaf(field, PredicateOperator::NotBetween, low, high)
    }

    fn low_strictly_above_high(low: &Datum, high: &Datum) -> bool {
        matches!(datum_cmp(low, high), Some(Ordering::Greater))
    }

    /// Shared literal-type guard for the three string operators. Preserve
    /// empty string leaves: search refinement depends on the original operator,
    /// even when row evaluation is equivalent to `IsNotNull`.
    fn string_leaf<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        op: PredicateOperator,
        pattern: Datum,
    ) -> Result<Predicate> {
        match &pattern {
            Datum::String(_) => {}
            other => {
                return Err(Error::ConfigInvalid {
                    message: format!("{op} requires a string pattern, got {other}"),
                });
            }
        }
        self.leaf(field, op, vec![pattern])
    }

    fn range_leaf<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        op: PredicateOperator,
        low: Datum,
        high: Datum,
    ) -> Result<Predicate> {
        let field = self.resolve_input(field)?;
        let reversed = Self::low_strictly_above_high(&low, &high);
        let predicate = Self::resolved_leaf(&field, op, vec![low, high])?;
        Ok(if reversed {
            if op == PredicateOperator::Between {
                Predicate::AlwaysFalse
            } else {
                field.predicate(PredicateOperator::IsNotNull, vec![])
            }
        } else {
            predicate
        })
    }

    // -- internal --

    fn leaf<'a>(
        &self,
        field: impl Into<PredicateField<'a>>,
        op: PredicateOperator,
        literals: Vec<Datum>,
    ) -> Result<Predicate> {
        let field = self.resolve_input(field)?;
        Self::resolved_leaf(&field, op, literals)
    }

    fn resolved_leaf(
        field: &FieldRef,
        op: PredicateOperator,
        literals: Vec<Datum>,
    ) -> Result<Predicate> {
        let data_type = field.data_type();
        if op == PredicateOperator::BBoxIntersects {
            if !matches!(data_type, DataType::Geometry(_)) {
                return Err(Error::ConfigInvalid {
                    message: format!("BBOX_INTERSECTS requires GEOMETRY, got {data_type:?}"),
                });
            }
            crate::rtree::BoundingBox::from_literals(&literals).map_err(|e| {
                Error::ConfigInvalid {
                    message: e.to_string(),
                }
            })?;
            return Ok(field.predicate(op, literals));
        }
        let literal_type = if matches!(
            op,
            PredicateOperator::ArrayContains
                | PredicateOperator::ArraysOverlap
                | PredicateOperator::ArrayContainsAll
        ) {
            let DataType::Array(array_type) = data_type else {
                return Err(Error::ConfigInvalid {
                    message: format!("{op} requires an ARRAY field, got {data_type:?}"),
                });
            };
            array_type.element_type()
        } else {
            data_type
        };
        Self::validate_literal_count(op, &literals)?;
        for literal in &literals {
            validate_datum_matches_type(literal, literal_type)?;
        }
        Ok(field.predicate(op, literals))
    }

    fn resolve_input<'a>(&self, input: impl Into<PredicateField<'a>>) -> Result<Cow<'a, FieldRef>> {
        match input.into().0 {
            field_ref::FieldInput::Name(name) => self.field(&name).map(Cow::Owned),
            field_ref::FieldInput::Reference(field) => {
                // A resolved operand may be reused only with the same root
                // identity, position and schema. Validate before any operator
                // optimization can turn the predicate into a constant.
                if self.fields.get(field.index) != Some(field.root.as_ref()) {
                    return Err(Error::ConfigInvalid {
                        message: "Predicate field reference does not match the builder schema"
                            .into(),
                    });
                }
                Ok(field)
            }
        }
    }

    /// Resolve a column name to its canonical schema position.
    ///
    /// The canonical name is the schema's stored field name for the matched
    /// index. It is stored in the resulting [`Predicate::Leaf`] so downstream
    /// name-based lookups (e.g. global-index pruning) match the schema even
    /// when the caller passed a different casing. Case-insensitive matching
    /// errors on an ambiguous (case-colliding) schema.
    fn resolve_field(&self, field: &str) -> Result<usize> {
        let index = if self.case_sensitive {
            self.fields.iter().position(|f| f.name() == field)
        } else {
            let mut hits = self
                .fields
                .iter()
                .enumerate()
                .filter(|(_, f)| f.name().eq_ignore_ascii_case(field));
            let first = hits.next();
            if first.is_some() && hits.next().is_some() {
                return Err(Error::ConfigInvalid {
                    message: format!(
                        "Ambiguous column '{field}' matches multiple schema fields case-insensitively: {:?}",
                        self.fields
                    ),
                });
            }
            first.map(|(i, _)| i)
        };
        index.ok_or_else(|| Error::ConfigInvalid {
            message: format!(
                "Column '{}' not found in schema fields {:?}",
                field, self.fields
            ),
        })
    }

    /// Validate that the number of literals matches the operator's expectation.
    fn validate_literal_count(op: PredicateOperator, literals: &[Datum]) -> Result<()> {
        let (expected, actual) = match op {
            PredicateOperator::IsNull | PredicateOperator::IsNotNull | PredicateOperator::IsNaN => {
                if literals.is_empty() {
                    return Ok(());
                }
                return Err(Error::ConfigInvalid {
                    message: format!("{op} expects 0 literals, got {}", literals.len()),
                });
            }
            PredicateOperator::In | PredicateOperator::NotIn => {
                // Java retains empty set leaves so negation preserves NULL semantics.
                return Ok(());
            }
            PredicateOperator::ArraysOverlap | PredicateOperator::ArrayContainsAll => return Ok(()),
            PredicateOperator::Between
            | PredicateOperator::NotBetween
            | PredicateOperator::MatchAny
            | PredicateOperator::MatchAll => (2, literals.len()),
            _ => (1, literals.len()),
        };
        if actual != expected {
            return Err(Error::ConfigInvalid {
                message: format!("{op} expects {expected} literal, got {actual}"),
            });
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Datum-DataType validation
// ---------------------------------------------------------------------------

/// Validate that a `Datum` variant is compatible with a `DataType`.
///
/// This is a fail-fast check at predicate construction time, preventing
/// type mismatches from propagating to evaluators.
pub(crate) fn validate_datum_matches_type(datum: &Datum, data_type: &DataType) -> Result<()> {
    let ok = matches!(
        (datum, data_type),
        (Datum::Bool(_), DataType::Boolean(_))
            | (Datum::TinyInt(_), DataType::TinyInt(_))
            | (Datum::SmallInt(_), DataType::SmallInt(_))
            | (Datum::Int(_), DataType::Int(_))
            | (Datum::Long(_), DataType::BigInt(_))
            | (Datum::Float(_), DataType::Float(_))
            | (Datum::Double(_), DataType::Double(_))
            | (Datum::String(_), DataType::Char(_))
            | (Datum::String(_), DataType::VarChar(_))
            | (Datum::Date(_), DataType::Date(_))
            | (Datum::Time(_), DataType::Time(_))
            | (Datum::Timestamp { .. }, DataType::Timestamp(_))
            | (
                Datum::LocalZonedTimestamp { .. },
                DataType::LocalZonedTimestamp(_)
            )
            | (Datum::Decimal { .. }, DataType::Decimal(_))
            | (Datum::Bytes(_), DataType::Binary(_))
            | (Datum::Bytes(_), DataType::VarBinary(_))
            | (Datum::Bytes(_), DataType::Blob(_))
            | (Datum::Variant { .. }, DataType::Variant(_))
    );
    if !ok {
        return Err(Error::ConfigInvalid {
            message: format!("Datum {datum} is incompatible with DataType {data_type:?}"),
        });
    }
    Ok(())
}

/// Build a `_ROW_ID` leaf the way callers have to: the column is in no schema, so
/// [`PredicateBuilder`] cannot resolve it and the index is a placeholder.
#[cfg(test)]
pub(crate) fn row_id_leaf(op: PredicateOperator, literals: Vec<Datum>) -> Predicate {
    Predicate::Leaf {
        column: crate::spec::ROW_ID_FIELD_NAME.to_string(),
        index: 0,
        data_type: DataType::BigInt(crate::spec::BigIntType::new()),
        op,
        literals,
    }
}

// ---------------------------------------------------------------------------
// field_idx_to_partition_idx
// ---------------------------------------------------------------------------

/// Map table schema field indices to partition row indices.
///
/// For each field in `schema_fields`, returns `Some(partition_index)` if the
/// field is a partition key, or `None` otherwise. The partition index is the
/// position of the field name in `partition_keys`.
///
/// # Example
///
/// ```text
/// schema_fields: [id, name, dt, hr]
/// partition_keys: [dt, hr]
/// result:         [None, None, Some(0), Some(1)]
/// ```
///
/// Reference: Java `PredicateBuilder.fieldIdxToPartitionIdx`.
pub fn field_idx_to_partition_idx(
    schema_fields: &[DataField],
    partition_keys: &[String],
) -> Vec<Option<usize>> {
    schema_fields
        .iter()
        .map(|f| partition_keys.iter().position(|k| k == f.name()))
        .collect()
}

// ---------------------------------------------------------------------------
// extract_datum
// ---------------------------------------------------------------------------

/// Extract a typed `Datum` from a `BinaryRow` field based on `DataType`.
///
/// Returns `Ok(None)` if the field is null, `Ok(Some(datum))` on success,
/// or `Err` if the binary data is malformed.
pub(crate) fn extract_datum(
    row: &BinaryRow,
    pos: usize,
    data_type: &DataType,
) -> Result<Option<Datum>> {
    if row.is_null_at(pos) {
        return Ok(None);
    }
    let datum = match data_type {
        DataType::Boolean(_) => Datum::Bool(row.get_boolean(pos)?),
        DataType::TinyInt(_) => Datum::TinyInt(row.get_byte(pos)?),
        DataType::SmallInt(_) => Datum::SmallInt(row.get_short(pos)?),
        DataType::Int(_) => Datum::Int(row.get_int(pos)?),
        DataType::BigInt(_) => Datum::Long(row.get_long(pos)?),
        DataType::Float(_) => Datum::Float(row.get_float(pos)?),
        DataType::Double(_) => Datum::Double(row.get_double(pos)?),
        DataType::Char(_) | DataType::VarChar(_) => Datum::String(row.get_string(pos)?.to_string()),
        DataType::Date(_) => Datum::Date(row.get_int(pos)?),
        DataType::Time(_) => Datum::Time(row.get_int(pos)?),
        DataType::Timestamp(ts) => {
            let (millis, nanos) = row.get_timestamp_raw(pos, ts.precision())?;
            Datum::Timestamp { millis, nanos }
        }
        DataType::LocalZonedTimestamp(ts) => {
            let (millis, nanos) = row.get_timestamp_raw(pos, ts.precision())?;
            Datum::LocalZonedTimestamp { millis, nanos }
        }
        DataType::Decimal(dec) => {
            let precision = dec.precision();
            let scale = dec.scale();
            let unscaled = row.get_decimal_unscaled(pos, precision)?;
            Datum::Decimal {
                unscaled,
                precision,
                scale,
            }
        }
        DataType::Binary(_) | DataType::VarBinary(_) | DataType::Geometry(_) => {
            Datum::Bytes(row.get_binary(pos)?.to_vec())
        }
        other => {
            return Err(Error::Unsupported {
                message: format!("extract_datum: unsupported DataType {other:?}"),
            });
        }
    };
    Ok(Some(datum))
}

// ---------------------------------------------------------------------------
// eval_row
// ---------------------------------------------------------------------------

/// Evaluate a predicate tree against a `BinaryRow`.
///
/// Each `Leaf` carries its own `data_type` (preserved through `remap_field_index`),
/// so no external type list is needed.
///
/// SQL null semantics: null compared to any value yields `false`.
pub(crate) fn eval_row(predicate: &Predicate, row: &BinaryRow) -> Result<bool> {
    match predicate {
        Predicate::NestedLeaf {
            root,
            index,
            path,
            op,
            literals,
        } => {
            let mut current = row.clone();
            let mut position = *index;
            let mut data_type = root.data_type();
            for field in path {
                if current.is_null_at(position) {
                    return Ok(eval_leaf(*op, None, literals));
                }
                let DataType::Row(row_type) = data_type else {
                    return Err(Error::DataInvalid {
                        message: "Nested predicate requires ROW input".into(),
                        source: None,
                    });
                };
                current = BinaryRow::from_bytes(
                    row_type.fields().len() as i32,
                    current.get_binary(position)?.to_vec(),
                );
                position = row_type
                    .fields()
                    .iter()
                    .position(|f| f.id() == field.id())
                    .ok_or_else(|| Error::DataInvalid {
                        message: format!("Nested field '{}' changed identity", field.name()),
                        source: None,
                    })?;
                data_type = field.data_type();
            }
            let value = extract_datum(&current, position, data_type)?;
            eval_row_leaf(*op, value.as_ref(), literals)
        }
        Predicate::AlwaysTrue => Ok(true),
        Predicate::AlwaysFalse => Ok(false),
        Predicate::And(children) => {
            for child in children {
                if !eval_row(child, row)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Predicate::Or(children) => {
            for child in children {
                if eval_row(child, row)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Predicate::Not(inner) => eval_row_negated(inner, row),
        Predicate::Leaf {
            index,
            data_type,
            op,
            literals,
            ..
        } => {
            let datum = extract_datum(row, *index, data_type)?;
            eval_row_leaf(*op, datum.as_ref(), literals)
        }
    }
}

/// Evaluates `NOT predicate`. The `NOT` is pushed down to the leaves with
/// De Morgan first: a leaf yields false for NULL, so negating a compound
/// result would turn UNKNOWN into true.
fn eval_row_negated(predicate: &Predicate, row: &BinaryRow) -> Result<bool> {
    match predicate {
        Predicate::And(children) => {
            for child in children {
                if eval_row_negated(child, row)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Predicate::Or(children) => {
            for child in children {
                if !eval_row_negated(child, row)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Predicate::Not(inner) => eval_row(inner, row),
        _ => match predicate.not_null_guard() {
            Some(guard) => Ok(eval_row(&guard, row)? && !eval_row(predicate, row)?),
            None => Ok(!eval_row(predicate, row)?),
        },
    }
}

/// Evaluate a single leaf predicate.
///
/// This function is infallible: all type decoding happens in `extract_datum`
/// before this point, and the operator match is exhaustive.
/// Comparison as Java's `InternalRowUtils.compare`: FLOAT/DOUBLE follow
/// `Float.compare` / `Double.compare`, where every NaN is one value above
/// `+Inf` and `-0.0` is below `0.0`.
pub(crate) fn java_cmp(lhs: &Datum, rhs: &Datum) -> Option<Ordering> {
    match (lhs, rhs) {
        (Datum::Float(a), Datum::Float(b)) => {
            let canonical = |v: f32| if v.is_nan() { f32::NAN } else { v };
            Some(canonical(*a).total_cmp(&canonical(*b)))
        }
        (Datum::Double(a), Datum::Double(b)) => {
            let canonical = |v: f64| if v.is_nan() { f64::NAN } else { v };
            Some(canonical(*a).total_cmp(&canonical(*b)))
        }
        _ => datum_cmp(lhs, rhs),
    }
}

fn java_eq(lhs: &Datum, rhs: &Datum) -> bool {
    java_cmp(lhs, rhs) == Some(Ordering::Equal)
}

fn eval_row_leaf(op: PredicateOperator, datum: Option<&Datum>, literals: &[Datum]) -> Result<bool> {
    if op.is_text_match() {
        return match datum {
            None => Ok(false),
            Some(Datum::String(text)) => Ok(crate::ftindex::predicate_matcher(literals)?
                .matches(text, op == PredicateOperator::MatchAll)),
            _ => Err(Error::ConfigInvalid {
                message: format!("{op} requires a string field"),
            }),
        };
    }
    if op == PredicateOperator::BBoxIntersects {
        let invalid = |error| Error::DataInvalid {
            message: "Invalid bounding-box predicate or WKB geometry".into(),
            source: Some(Box::new(error)),
        };
        let query = crate::rtree::BoundingBox::from_literals(literals).map_err(invalid)?;
        return match datum {
            None => Ok(false),
            Some(Datum::Bytes(wkb)) => Ok(crate::rtree::BoundingBox::from_wkb(wkb)
                .map_err(invalid)?
                .intersects(&query)),
            _ => Err(Error::DataInvalid {
                message: "BBOX_INTERSECTS requires GEOMETRY".into(),
                source: None,
            }),
        };
    }
    Ok(eval_leaf(op, datum, literals))
}

fn eval_leaf(op: PredicateOperator, datum: Option<&Datum>, literals: &[Datum]) -> bool {
    match op {
        PredicateOperator::IsNull => datum.is_none(),
        PredicateOperator::IsNotNull => datum.is_some(),
        _ => {
            // SQL null semantics: NULL op value → false
            let val = match datum {
                Some(v) => v,
                None => return false,
            };
            match op {
                PredicateOperator::IsNaN => match val {
                    Datum::Float(value) => value.is_nan(),
                    Datum::Double(value) => value.is_nan(),
                    _ => false,
                },
                PredicateOperator::Eq => literals.first().is_some_and(|lit| java_eq(val, lit)),
                PredicateOperator::NotEq => literals.first().is_some_and(|lit| !java_eq(val, lit)),
                PredicateOperator::Lt => {
                    literals.first().and_then(|lit| java_cmp(val, lit)) == Some(Ordering::Less)
                }
                PredicateOperator::LtEq => matches!(
                    literals.first().and_then(|lit| java_cmp(val, lit)),
                    Some(Ordering::Less | Ordering::Equal)
                ),
                PredicateOperator::Gt => {
                    literals.first().and_then(|lit| java_cmp(val, lit)) == Some(Ordering::Greater)
                }
                PredicateOperator::GtEq => matches!(
                    literals.first().and_then(|lit| java_cmp(val, lit)),
                    Some(Ordering::Greater | Ordering::Equal)
                ),
                PredicateOperator::In => literals.iter().any(|lit| java_eq(val, lit)),
                PredicateOperator::NotIn => !literals.iter().any(|lit| java_eq(val, lit)),
                PredicateOperator::StartsWith => match (val, literals.first()) {
                    (Datum::String(haystack), Some(Datum::String(needle))) => {
                        haystack.starts_with(needle.as_str())
                    }
                    _ => unreachable!(
                        "STARTS_WITH must have Datum::String value and literal (validated by builder)"
                    ),
                },
                PredicateOperator::EndsWith => match (val, literals.first()) {
                    (Datum::String(haystack), Some(Datum::String(needle))) => {
                        haystack.ends_with(needle.as_str())
                    }
                    _ => unreachable!(
                        "ENDS_WITH must have Datum::String value and literal (validated by builder)"
                    ),
                },
                PredicateOperator::Contains => match (val, literals.first()) {
                    (Datum::String(haystack), Some(Datum::String(needle))) => {
                        haystack.contains(needle.as_str())
                    }
                    _ => unreachable!(
                        "CONTAINS must have Datum::String value and literal (validated by builder)"
                    ),
                },
                PredicateOperator::Like => match (val, literals.first()) {
                    (Datum::String(haystack), Some(Datum::String(pattern))) => {
                        like_match(haystack, pattern)
                    }
                    _ => unreachable!(
                        "LIKE must have Datum::String value and literal (validated by builder)"
                    ),
                },
                PredicateOperator::BBoxIntersects => unreachable!("evaluated on WKB in eval_row_leaf"),
                PredicateOperator::MatchAny | PredicateOperator::MatchAll => {
                    unreachable!("term predicates use the full-text analyzer in eval_row_leaf")
                }
                PredicateOperator::Between => eval_between(val, literals),
                PredicateOperator::NotBetween => !eval_between(val, literals),
                PredicateOperator::ArrayContains
                | PredicateOperator::ArraysOverlap
                | PredicateOperator::ArrayContainsAll => {
                    unreachable!("array predicates are evaluated against Arrow list arrays")
                }
                // IsNull/IsNotNull are handled in the outer match above.
                PredicateOperator::IsNull | PredicateOperator::IsNotNull => unreachable!(),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// LIKE pattern optimization & evaluation
// ---------------------------------------------------------------------------

/// Result of LIKE pattern shape analysis. The `String` payloads are the
/// literal substrings extracted from the pattern (with escape sequences
/// already decoded).
enum LikeShape {
    /// Nonempty pattern with no wildcards or escapes, equivalent to `Eq`.
    Literal(String),
    /// `prefix%` (exactly one trailing `%`, no other wildcards or escapes).
    StartsWith(String),
    /// `%suffix`.
    EndsWith(String),
    /// `%mid%` (exactly one leading and one trailing `%`).
    Contains(String),
    /// Anything else: `_`, multi-segment `%`, or any escape sequence — must
    /// fall through to a `Like` leaf evaluator.
    Residual,
}

/// Classify a SQL LIKE pattern. The escape character is hardcoded to `\` —
/// callers wanting any other escape should bypass optimization and surface a
/// `Like` leaf directly. Any presence of `\` in the pattern forces
/// [`LikeShape::Residual`] (the simple shape rules don't account for escaped
/// wildcards).
fn optimize_like_pattern(pattern: &str) -> LikeShape {
    if pattern.is_empty() || pattern.contains('\\') || pattern.contains('_') {
        return LikeShape::Residual;
    }
    let bytes = pattern.as_bytes();
    let percent_count = bytes.iter().filter(|b| **b == b'%').count();
    match percent_count {
        0 => LikeShape::Literal(pattern.to_string()),
        1 if pattern.len() > 1 => {
            if let Some(prefix) = pattern.strip_suffix('%') {
                LikeShape::StartsWith(prefix.to_string())
            } else if let Some(suffix) = pattern.strip_prefix('%') {
                LikeShape::EndsWith(suffix.to_string())
            } else {
                LikeShape::Residual
            }
        }
        2 if pattern.len() > 2 && pattern.starts_with('%') && pattern.ends_with('%') => {
            LikeShape::Contains(pattern[1..pattern.len() - 1].to_string())
        }
        _ => LikeShape::Residual,
    }
}

/// Evaluate a SQL LIKE pattern against a value. Implements the backtracking
/// matcher used by `arrow_string::like::like`:
/// * `%` matches any (possibly empty) substring,
/// * `_` matches exactly one character,
/// * `\X` matches the literal `X` for any character `X` (the backslash is
///   consumed); a trailing `\` matches a literal backslash.
pub(crate) fn like_match(value: &str, pattern: &str) -> bool {
    let value: Vec<char> = value.chars().collect();
    let pattern: Vec<char> = pattern.chars().collect();
    like_match_chars(&value, 0, &pattern, 0)
}

fn like_match_chars(value: &[char], mut vi: usize, pattern: &[char], mut pi: usize) -> bool {
    while pi < pattern.len() {
        match pattern[pi] {
            '%' => {
                // Collapse runs of `%` and try every possible suffix.
                while pi < pattern.len() && pattern[pi] == '%' {
                    pi += 1;
                }
                if pi == pattern.len() {
                    return true;
                }
                while vi <= value.len() {
                    if like_match_chars(value, vi, pattern, pi) {
                        return true;
                    }
                    if vi == value.len() {
                        return false;
                    }
                    vi += 1;
                }
                return false;
            }
            '_' => {
                if vi == value.len() {
                    return false;
                }
                vi += 1;
                pi += 1;
            }
            '\\' => {
                // Mirror arrow's `like` kernel: a backslash consumes the next
                // character and matches it literally, whatever it is (`%`, `_`,
                // `\`, or any other char such as `a`). A trailing backslash
                // matches a literal backslash.
                let expected = match pattern.get(pi + 1) {
                    Some(&next) => {
                        pi += 2;
                        next
                    }
                    None => {
                        pi += 1;
                        '\\'
                    }
                };
                if vi == value.len() || value[vi] != expected {
                    return false;
                }
                vi += 1;
            }
            other => {
                if vi == value.len() || value[vi] != other {
                    return false;
                }
                vi += 1;
                pi += 1;
            }
        }
    }
    vi == value.len()
}

// ---------------------------------------------------------------------------
// BETWEEN evaluation
// ---------------------------------------------------------------------------

/// Evaluate `value BETWEEN low AND high` (inclusive). `NotBetween` is the
/// boolean complement at the call site, which is correct for non-null
/// `value` — null handling already short-circuits in the outer `eval_leaf`.
/// Returns `false` when either comparison is incomparable (defensive: the
/// builder validates types up front, so this is unreachable in practice).
fn eval_between(value: &Datum, literals: &[Datum]) -> bool {
    let (Some(low), Some(high)) = (literals.first(), literals.get(1)) else {
        unreachable!("BETWEEN must have 2 literals (validated by builder)");
    };
    let above_low = matches!(
        java_cmp(value, low),
        Some(Ordering::Greater | Ordering::Equal)
    );
    let below_high = matches!(
        java_cmp(value, high),
        Some(Ordering::Less | Ordering::Equal)
    );
    above_low && below_high
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::types::*;

    fn test_fields() -> Vec<DataField> {
        vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "name".to_string(),
                DataType::VarChar(VarCharType::default()),
            ),
            DataField::new(2, "dt".to_string(), DataType::Date(DateType::new())),
            DataField::new(3, "hr".to_string(), DataType::Int(IntType::new())),
        ]
    }

    #[test]
    fn calendar_masks_parse_and_collect_the_date_operand() {
        let fields = vec![DataField::new(
            7,
            "d".into(),
            DataType::Date(crate::spec::DateType::new()),
        )];
        for name in [
            "YEAR",
            "MONTH",
            "DAY",
            "HOUR",
            "MINUTE",
            "SECOND",
            "QUARTER",
            "DAY_OF_YEAR",
            "WEEKDAY",
            "ISO_DAY_OF_WEEK",
            "DAY_OF_WEEK",
            "WEEK",
            "YEAR_OF_WEEK",
        ] {
            let transform = Transform::from_rest_json(
                &format!(
                    r#"{{"name":"{name}","fieldRef":{{"index":99,"name":"d","type":"DATE"}}}}"#
                ),
                &fields,
            )
            .unwrap();
            let mut indices = std::collections::HashSet::new();
            transform.collect_field_indices(&mut indices);
            assert_eq!(indices, std::collections::HashSet::from([0]));
        }
    }

    #[test]
    fn calendar_masks_validate_stored_and_rebound_types() {
        let parse = |stored: serde_json::Value, actual: &str| {
            let fields = vec![DataField::new(
                7,
                "d".into(),
                serde_json::from_value(serde_json::json!(actual)).unwrap(),
            )];
            Transform::from_rest_json(
                &serde_json::json!({
                    "name": "YEAR",
                    "fieldRef": {"name": "d", "index": 99, "type": stored},
                })
                .to_string(),
                &fields,
            )
        };
        for stored in [
            "INT",
            "BIGINT",
            "TIME(3)",
            "TIMESTAMP(3) WITH LOCAL TIME ZONE",
            "TIMESTAMP(10)",
            "DATENULL",
            "TIMESTAMP(3) WITHOUT TIME ZONENULL",
            "TIMESTAMP(3) WITHOUT TIME ZONENOT NULL",
        ] {
            assert!(
                parse(serde_json::json!(stored), "DATE").is_err(),
                "{stored}"
            );
        }
        for actual in ["INT", "TIME(3)", "TIMESTAMP(3) WITH LOCAL TIME ZONE"] {
            assert!(
                parse(serde_json::json!("DATE"), actual).is_err(),
                "{actual}"
            );
        }
        for stored in [
            serde_json::json!("DATE"),
            serde_json::json!("DATE NOT NULL"),
            serde_json::json!("TIMESTAMP"),
            serde_json::json!("TIMESTAMP WITHOUT TIME ZONE"),
            serde_json::json!("TIMESTAMP(3)"),
            serde_json::json!("TIMESTAMP(3)NOT NULL"),
            serde_json::json!("TIMESTAMP(3) WITHOUT TIME ZONE"),
            serde_json::json!("TIMESTAMP(3)WITHOUT TIME ZONE"),
        ] {
            // Name rebinding permits DATE <-> TIMESTAMP and ignores stale indices.
            for actual in ["DATE", "TIMESTAMP(6)"] {
                assert!(
                    parse(stored.clone(), actual).is_ok(),
                    "{stored} -> {actual}"
                );
            }
        }
        for stored in [
            serde_json::json!({"type": "DATE"}),
            serde_json::json!({"type": "TIMESTAMP(6)"}),
            serde_json::json!("TIMESTAMP(٣)"),
            serde_json::json!("TIMESTAMP(３)"),
            serde_json::Value::Null,
        ] {
            assert!(parse(stored.clone(), "DATE").is_err(), "{stored}");
        }
    }

    #[test]
    fn test_system_column_never_maps_onto_a_field_space() {
        let fields = test_fields();
        let partition_first = [
            fields[2].clone(),
            fields[0].clone(),
            fields[1].clone(),
            fields[3].clone(),
        ];
        let mapping =
            field_idx_to_partition_idx(&partition_first, &["dt".to_string(), "hr".to_string()]);
        assert_eq!(mapping[0], Some(0), "field 0 is the dt partition key");

        let leaf = row_id_leaf(PredicateOperator::GtEq, vec![Datum::Long(10)]);
        assert_eq!(leaf.project_field_index_inclusive(&mapping), None);
        assert_eq!(leaf.remap_field_index(&mapping), None);
        assert!(!leaf.references_only_mapped_fields(&mapping));
    }

    #[test]
    fn test_system_column_does_not_drag_a_conjunction_onto_a_field_space() {
        let fields = test_fields();
        let mapping = field_idx_to_partition_idx(&fields, &["hr".to_string()]);
        let dt = PredicateBuilder::new(&fields)
            .greater_or_equal("hr", Datum::Int(3))
            .unwrap();

        let conjunction = Predicate::and(vec![
            row_id_leaf(PredicateOperator::GtEq, vec![Datum::Long(10)]),
            dt.clone(),
        ]);
        let projected = conjunction.project_field_index_inclusive(&mapping).unwrap();
        assert!(!matches!(projected, Predicate::And(_)), "only hr survives");
        assert!(!conjunction.references_only_mapped_fields(&mapping));

        let disjunction = Predicate::or(vec![
            row_id_leaf(PredicateOperator::GtEq, vec![Datum::Long(10)]),
            dt,
        ]);
        assert_eq!(disjunction.project_field_index_inclusive(&mapping), None);
    }

    #[test]
    fn test_only_row_id_is_unresolvable_by_index() {
        let fields = vec![
            DataField::new(0, "rowkind".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "hr".to_string(), DataType::Int(IntType::new())),
        ];
        let mapping = field_idx_to_partition_idx(&fields, &["rowkind".to_string()]);
        let leaf = PredicateBuilder::new(&fields)
            .equal("rowkind", Datum::Int(1))
            .unwrap();

        assert!(leaf.project_field_index_inclusive(&mapping).is_some());
        assert!(leaf.remap_field_index(&mapping).is_some());
        assert!(leaf.references_only_mapped_fields(&mapping));
    }

    // ======================== PredicateBuilder basics ========================

    #[test]
    fn test_builder_case_insensitive_matches_wrong_case() {
        let pb = PredicateBuilder::new_with_case_sensitive(&test_fields(), false);
        assert!(pb.equal("ID", Datum::Int(1)).is_ok());
    }

    #[test]
    fn test_builder_case_sensitive_default_rejects_wrong_case() {
        let pb = PredicateBuilder::new(&test_fields());
        assert!(pb.equal("ID", Datum::Int(1)).is_err());
    }

    #[test]
    fn test_builder_case_insensitive_stores_canonical_column_name() {
        // The leaf must carry the canonical schema name, not the caller's
        // casing, so downstream name-based lookups (e.g. index pruning) match.
        let pb = PredicateBuilder::new_with_case_sensitive(&test_fields(), false);
        match pb.equal("ID", Datum::Int(1)).unwrap() {
            Predicate::Leaf { column, .. } => assert_eq!(column, "id"),
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_case_insensitive_ambiguous_errors() {
        let fields = vec![
            DataField::new(0, "Col".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "col".to_string(), DataType::Int(IntType::new())),
        ];
        let pb = PredicateBuilder::new_with_case_sensitive(&fields, false);
        assert!(pb.equal("col", Datum::Int(1)).is_err());
    }

    #[test]
    fn test_builder_equal() {
        let pb = PredicateBuilder::new(&test_fields());
        let pred = pb.equal("id", Datum::Int(42)).unwrap();

        match &pred {
            Predicate::Leaf {
                column,
                index,
                op,
                literals,
                ..
            } => {
                assert_eq!(column, "id");
                assert_eq!(*index, 0);
                assert_eq!(*op, PredicateOperator::Eq);
                assert_eq!(literals, &[Datum::Int(42)]);
            }
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_accepts_blob_bytes_without_accepting_wrong_literal_type() {
        let fields = vec![DataField::new(
            0,
            "payload".to_string(),
            DataType::Blob(BlobType::new()),
        )];
        let pb = PredicateBuilder::new(&fields);
        let bytes = vec![0, 255, 0];
        let predicate = pb.equal("payload", Datum::Bytes(bytes.clone())).unwrap();
        assert!(matches!(predicate, Predicate::Leaf { literals, .. }
            if literals == vec![Datum::Bytes(bytes)]));
        assert!(pb
            .equal("payload", Datum::String("wrong".to_string()))
            .is_err());
    }

    #[test]
    fn test_builder_comparison_ops() {
        let pb = PredicateBuilder::new(&test_fields());

        let ops_and_builders: Vec<(PredicateOperator, Result<Predicate>)> = vec![
            (PredicateOperator::NotEq, pb.not_equal("id", Datum::Int(1))),
            (PredicateOperator::Lt, pb.less_than("id", Datum::Int(1))),
            (
                PredicateOperator::LtEq,
                pb.less_or_equal("id", Datum::Int(1)),
            ),
            (PredicateOperator::Gt, pb.greater_than("id", Datum::Int(1))),
            (
                PredicateOperator::GtEq,
                pb.greater_or_equal("id", Datum::Int(1)),
            ),
        ];

        for (expected_op, result) in ops_and_builders {
            let pred = result.unwrap();
            match &pred {
                Predicate::Leaf { op, .. } => assert_eq!(*op, expected_op),
                other => panic!("expected Leaf, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_builder_null_ops() {
        let pb = PredicateBuilder::new(&test_fields());

        let is_null = pb.is_null("name").unwrap();
        match &is_null {
            Predicate::Leaf {
                column,
                op,
                literals,
                ..
            } => {
                assert_eq!(column, "name");
                assert_eq!(*op, PredicateOperator::IsNull);
                assert!(literals.is_empty());
            }
            other => panic!("expected Leaf, got {other:?}"),
        }

        let is_not_null = pb.is_not_null("name").unwrap();
        match &is_not_null {
            Predicate::Leaf { op, .. } => assert_eq!(*op, PredicateOperator::IsNotNull),
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_in_ops() {
        let pb = PredicateBuilder::new(&test_fields());
        let vals = vec![Datum::Int(1), Datum::Int(2), Datum::Int(3)];

        let is_in = pb.is_in("id", vals.clone()).unwrap();
        match &is_in {
            Predicate::Leaf { op, literals, .. } => {
                assert_eq!(*op, PredicateOperator::In);
                assert_eq!(literals, &vals);
            }
            other => panic!("expected Leaf, got {other:?}"),
        }

        let not_in = pb.is_not_in("id", vals.clone()).unwrap();
        match &not_in {
            Predicate::Leaf { op, .. } => assert_eq!(*op, PredicateOperator::NotIn),
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_resolves_correct_type() {
        let pb = PredicateBuilder::new(&test_fields());
        let pred = pb.equal("dt", Datum::Date(19723)).unwrap();

        match &pred {
            Predicate::Leaf {
                index, data_type, ..
            } => {
                assert_eq!(*index, 2);
                assert_eq!(*data_type, DataType::Date(DateType::new()));
            }
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    // ======================== Error cases ========================

    #[test]
    fn test_builder_unknown_column() {
        let pb = PredicateBuilder::new(&test_fields());
        let result = pb.equal("nonexistent", Datum::Int(1));
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("nonexistent"));
    }

    // ======================== Composition helpers ========================

    #[test]
    fn test_and_empty() {
        assert_eq!(Predicate::and(vec![]), Predicate::AlwaysTrue);
    }

    #[test]
    fn test_and_single() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap();
        let combined = Predicate::and(vec![p.clone()]);
        assert_eq!(combined, p);
    }

    #[test]
    fn test_and_flattens() {
        let pb = PredicateBuilder::new(&test_fields());
        let p1 = pb.equal("id", Datum::Int(1)).unwrap();
        let p2 = pb.equal("id", Datum::Int(2)).unwrap();
        let p3 = pb.equal("id", Datum::Int(3)).unwrap();

        // Nested: AND(AND(p1, p2), p3) should flatten to AND(p1, p2, p3).
        let inner = Predicate::and(vec![p1.clone(), p2.clone()]);
        let outer = Predicate::and(vec![inner, p3.clone()]);

        match &outer {
            Predicate::And(children) => {
                assert_eq!(children.len(), 3);
                assert_eq!(children[0], p1);
                assert_eq!(children[1], p2);
                assert_eq!(children[2], p3);
            }
            other => panic!("expected And, got {other:?}"),
        }
    }

    #[test]
    fn test_and_flattens_deep_nesting() {
        let pb = PredicateBuilder::new(&test_fields());
        let p1 = pb.equal("id", Datum::Int(1)).unwrap();
        let p2 = pb.equal("id", Datum::Int(2)).unwrap();
        let p3 = pb.equal("id", Datum::Int(3)).unwrap();
        let p4 = pb.equal("id", Datum::Int(4)).unwrap();

        // Directly construct nested And via enum (bypassing Predicate::and flatten).
        let deep = Predicate::And(vec![Predicate::And(vec![
            Predicate::And(vec![p1.clone(), p2.clone()]),
            p3.clone(),
        ])]);
        // Now flatten through Predicate::and.
        let flat = Predicate::and(vec![deep, p4.clone()]);

        match &flat {
            Predicate::And(children) => {
                assert_eq!(children.len(), 4);
                assert_eq!(children[0], p1);
                assert_eq!(children[1], p2);
                assert_eq!(children[2], p3);
                assert_eq!(children[3], p4);
            }
            other => panic!("expected And with 4 children, got {other:?}"),
        }
    }

    #[test]
    fn test_or_empty() {
        assert_eq!(Predicate::or(vec![]), Predicate::AlwaysFalse);
    }

    #[test]
    fn test_or_single() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap();
        let combined = Predicate::or(vec![p.clone()]);
        assert_eq!(combined, p);
    }

    #[test]
    fn test_or_flattens() {
        let pb = PredicateBuilder::new(&test_fields());
        let p1 = pb.equal("id", Datum::Int(1)).unwrap();
        let p2 = pb.equal("id", Datum::Int(2)).unwrap();
        let p3 = pb.equal("id", Datum::Int(3)).unwrap();

        let inner = Predicate::or(vec![p1.clone(), p2.clone()]);
        let outer = Predicate::or(vec![inner, p3.clone()]);

        match &outer {
            Predicate::Or(children) => {
                assert_eq!(children.len(), 3);
            }
            other => panic!("expected Or, got {other:?}"),
        }
    }

    #[test]
    fn test_or_flattens_deep_nesting() {
        let pb = PredicateBuilder::new(&test_fields());
        let p1 = pb.equal("id", Datum::Int(1)).unwrap();
        let p2 = pb.equal("id", Datum::Int(2)).unwrap();
        let p3 = pb.equal("id", Datum::Int(3)).unwrap();
        let p4 = pb.equal("id", Datum::Int(4)).unwrap();

        // Directly construct nested Or via enum (bypassing Predicate::or flatten).
        let deep = Predicate::Or(vec![Predicate::Or(vec![
            Predicate::Or(vec![p1.clone(), p2.clone()]),
            p3.clone(),
        ])]);
        let flat = Predicate::or(vec![deep, p4.clone()]);

        match &flat {
            Predicate::Or(children) => {
                assert_eq!(children.len(), 4);
            }
            other => panic!("expected Or with 4 children, got {other:?}"),
        }
    }

    #[test]
    fn test_not() {
        let pb = PredicateBuilder::new(&test_fields());
        let eq = pb.equal("id", Datum::Int(1)).unwrap();
        let gt = pb.greater_than("hr", Datum::Int(2)).unwrap();

        // Like Java, leaves flip their operator instead of becoming `Not`.
        assert_eq!(
            Predicate::negate(eq.clone()),
            pb.not_equal("id", Datum::Int(1)).unwrap()
        );
        assert_eq!(
            Predicate::negate(Predicate::and(vec![eq.clone(), gt.clone()])),
            Predicate::or(vec![
                pb.not_equal("id", Datum::Int(1)).unwrap(),
                pb.less_or_equal("hr", Datum::Int(2)).unwrap(),
            ])
        );
        assert_eq!(
            Predicate::negate(Predicate::or(vec![eq.clone(), gt.clone()])),
            Predicate::and(vec![
                pb.not_equal("id", Datum::Int(1)).unwrap(),
                pb.less_or_equal("hr", Datum::Int(2)).unwrap(),
            ])
        );
        assert_eq!(
            Predicate::negate(pb.is_null("id").unwrap()),
            pb.is_not_null("id").unwrap()
        );

        // No negated operator: stays `Not`.
        let starts = pb.starts_with("name", Datum::String("a".into())).unwrap();
        assert_eq!(
            Predicate::negate(starts.clone()),
            Predicate::Not(Box::new(starts))
        );
    }

    // ======================== field_idx_to_partition_idx ========================

    #[test]
    fn test_field_idx_to_partition_idx_basic() {
        let fields = test_fields(); // [id, name, dt, hr]
        let partition_keys = vec!["dt".to_string(), "hr".to_string()];
        let mapping = field_idx_to_partition_idx(&fields, &partition_keys);

        assert_eq!(mapping, vec![None, None, Some(0), Some(1)]);
    }

    #[test]
    fn test_field_idx_to_partition_idx_no_partitions() {
        let fields = test_fields();
        let mapping = field_idx_to_partition_idx(&fields, &[]);

        assert_eq!(mapping, vec![None, None, None, None]);
    }

    #[test]
    fn test_field_idx_to_partition_idx_all_partitions() {
        let fields = vec![
            DataField::new(0, "a".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "b".to_string(), DataType::Int(IntType::new())),
        ];
        let partition_keys = vec!["a".to_string(), "b".to_string()];
        let mapping = field_idx_to_partition_idx(&fields, &partition_keys);

        assert_eq!(mapping, vec![Some(0), Some(1)]);
    }

    // ======================== Display ========================

    #[test]
    fn test_display_leaf() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("dt", Datum::Date(19723)).unwrap();
        assert_eq!(format!("{p}"), "dt = DATE(19723)");
    }

    #[test]
    fn test_display_null_ops() {
        let pb = PredicateBuilder::new(&test_fields());
        assert_eq!(format!("{}", pb.is_null("name").unwrap()), "name IS NULL");
        assert_eq!(
            format!("{}", pb.is_not_null("name").unwrap()),
            "name IS NOT NULL"
        );
    }

    #[test]
    fn test_display_in() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.is_in("id", vec![Datum::Int(1), Datum::Int(2)]).unwrap();
        assert_eq!(format!("{p}"), "id IN (1, 2)");
    }

    #[test]
    fn test_display_compound() {
        let pb = PredicateBuilder::new(&test_fields());
        let p1 = pb.equal("dt", Datum::Date(19723)).unwrap();
        let p2 = pb.greater_than("id", Datum::Int(10)).unwrap();
        let combined = Predicate::and(vec![p1, p2]);
        assert_eq!(format!("{combined}"), "(dt = DATE(19723) AND id > 10)");
    }

    #[test]
    fn test_display_constants() {
        assert_eq!(format!("{}", Predicate::AlwaysTrue), "TRUE");
        assert_eq!(format!("{}", Predicate::AlwaysFalse), "FALSE");
    }

    #[test]
    fn test_display_not() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap();
        let negated = Predicate::Not(Box::new(p));
        assert_eq!(format!("{negated}"), "NOT (id = 1)");
    }

    // ======================== Datum-DataType validation ========================

    #[test]
    fn test_datum_type_mismatch_rejected() {
        let pb = PredicateBuilder::new(&test_fields());
        // dt is DateType, passing Int literal should fail.
        assert!(pb.equal("dt", Datum::Int(42)).is_err());
        // id is IntType, passing String literal should fail.
        assert!(pb.equal("id", Datum::String("hello".into())).is_err());
    }

    #[test]
    fn test_datum_type_validation_in_list() {
        let pb = PredicateBuilder::new(&test_fields());
        // One bad literal in the list should fail the whole is_in.
        let result = pb.is_in("id", vec![Datum::Int(1), Datum::String("bad".into())]);
        assert!(result.is_err());
    }

    // ======================== Empty IN / NOT IN handling ========================

    #[test]
    fn test_empty_set_negation_preserves_java_null_semantics() {
        let pb = PredicateBuilder::new(&test_fields());
        assert_eq!(
            Predicate::negate(pb.is_in("id", vec![]).unwrap()),
            pb.is_not_in("id", vec![]).unwrap()
        );
        assert_eq!(
            Predicate::negate(pb.is_not_in("id", vec![]).unwrap()),
            pb.is_in("id", vec![]).unwrap()
        );
    }

    #[test]
    fn nullable_set_literals_follow_java() {
        let fields = vec![DataField::new(
            0,
            "id".into(),
            DataType::Int(crate::spec::IntType::new()),
        )];
        let pb = PredicateBuilder::new(&fields);
        let predicates = [
            pb.is_in_with_nulls("id", vec![]).unwrap(),
            pb.is_not_in_with_nulls("id", vec![]).unwrap(),
            pb.is_in_with_nulls("id", vec![None, Some(Datum::Int(1))])
                .unwrap(),
            pb.is_not_in_with_nulls("id", vec![None, Some(Datum::Int(1))])
                .unwrap(),
        ];
        for (value, expected) in [
            (None, [false, false, false, false]),
            (Some(1), [false, true, true, false]),
            (Some(2), [false, true, false, false]),
        ] {
            let mut row = TestBinaryRowBuilder::new(1);
            if let Some(value) = value {
                row.write_int(0, value);
            } else {
                row.set_null_at(0);
            }
            let row = row.build();
            for (predicate, expected) in predicates.iter().zip(expected) {
                assert_eq!(eval_row(predicate, &row).unwrap(), expected);
            }
        }
    }

    // ======================== Constant absorption ========================

    #[test]
    fn test_and_absorbs_always_true() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap();
        assert_eq!(Predicate::and(vec![p.clone(), Predicate::AlwaysTrue]), p);
    }

    #[test]
    fn test_and_short_circuits_always_false() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap();
        assert_eq!(
            Predicate::and(vec![p, Predicate::AlwaysFalse]),
            Predicate::AlwaysFalse
        );
    }

    #[test]
    fn test_or_absorbs_always_false() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap();
        assert_eq!(Predicate::or(vec![p.clone(), Predicate::AlwaysFalse]), p);
    }

    #[test]
    fn test_or_short_circuits_always_true() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap();
        assert_eq!(
            Predicate::or(vec![p, Predicate::AlwaysTrue]),
            Predicate::AlwaysTrue
        );
    }

    // ======================== Negate simplification ========================

    #[test]
    fn test_negate_double_negation() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap();
        assert_eq!(Predicate::negate(Predicate::negate(p.clone())), p);
    }

    #[test]
    fn test_negate_always_true() {
        assert_eq!(
            Predicate::negate(Predicate::AlwaysTrue),
            Predicate::AlwaysFalse
        );
    }

    #[test]
    fn test_negate_always_false() {
        assert_eq!(
            Predicate::negate(Predicate::AlwaysFalse),
            Predicate::AlwaysTrue
        );
    }

    // ======================== Decimal equivalence ========================

    #[test]
    fn test_decimal_eq_same_scale() {
        let a = Datum::Decimal {
            unscaled: 100,
            precision: 10,
            scale: 2,
        };
        let b = Datum::Decimal {
            unscaled: 100,
            precision: 10,
            scale: 2,
        };
        assert_eq!(a, b);
    }

    #[test]
    fn test_decimal_eq_different_scale_same_value() {
        // 10 / 10^1 = 1.0, 100 / 10^2 = 1.00 — mathematically equal
        let a = Datum::Decimal {
            unscaled: 10,
            precision: 10,
            scale: 1,
        };
        let b = Datum::Decimal {
            unscaled: 100,
            precision: 10,
            scale: 2,
        };
        assert_eq!(a, b);
    }

    #[test]
    fn test_decimal_ne_different_value() {
        let a = Datum::Decimal {
            unscaled: 10,
            precision: 10,
            scale: 1,
        };
        let b = Datum::Decimal {
            unscaled: 20,
            precision: 10,
            scale: 1,
        };
        assert_ne!(a, b);
    }

    #[test]
    fn test_decimal_eq_zero_different_scale() {
        // 0 at any scale is still 0
        let a = Datum::Decimal {
            unscaled: 0,
            precision: 10,
            scale: 0,
        };
        let b = Datum::Decimal {
            unscaled: 0,
            precision: 10,
            scale: 5,
        };
        assert_eq!(a, b);
    }

    #[test]
    fn test_decimal_extreme_scale_comparison_does_not_overflow() {
        let two = Datum::Decimal {
            unscaled: 2,
            precision: 1,
            scale: 0,
        };
        let below_one = Datum::Decimal {
            unscaled: 10_i128.pow(38) - 1,
            precision: 38,
            scale: 38,
        };
        assert!(two > below_one);

        let negative_two = Datum::Decimal {
            unscaled: -2,
            precision: 1,
            scale: 0,
        };
        let above_negative_one = Datum::Decimal {
            unscaled: -(10_i128.pow(38) - 1),
            precision: 38,
            scale: 38,
        };
        assert!(negative_two < above_negative_one);
    }

    // ======================== PartialOrd ========================

    #[test]
    fn test_datum_partial_ord_int() {
        assert!(Datum::Int(1) < Datum::Int(2));
        assert!(Datum::Int(2) > Datum::Int(1));
        assert!(Datum::Int(1) <= Datum::Int(1));
        assert!(Datum::Int(1) >= Datum::Int(1));
    }

    #[test]
    fn test_datum_partial_ord_string() {
        assert!(Datum::String("a".into()) < Datum::String("b".into()));
        assert!(Datum::String("b".into()) > Datum::String("a".into()));
    }

    #[test]
    fn test_datum_partial_ord_decimal_cross_scale() {
        // 10 / 10^1 = 1.0 < 200 / 10^2 = 2.0
        let a = Datum::Decimal {
            unscaled: 10,
            precision: 10,
            scale: 1,
        };
        let b = Datum::Decimal {
            unscaled: 200,
            precision: 10,
            scale: 2,
        };
        assert!(a < b);
    }

    #[test]
    fn test_datum_partial_ord_bytes_matches_java_unsigned_byte_order() {
        assert!(Datum::Bytes(vec![0x00]) < Datum::Bytes(vec![0xFF]));
    }

    #[test]
    fn test_datum_partial_ord_cross_variant_is_none() {
        assert_eq!(Datum::Int(1).partial_cmp(&Datum::Long(1)), None);
    }

    // ======================== eval_row ========================

    /// Minimal BinaryRow builder for predicate evaluation tests.
    struct TestBinaryRowBuilder {
        arity: i32,
        null_bits_size: usize,
        data: Vec<u8>,
    }

    impl TestBinaryRowBuilder {
        fn new(arity: i32) -> Self {
            let null_bits_size = BinaryRow::cal_bit_set_width_in_bytes(arity) as usize;
            let fixed_part_size = null_bits_size + (arity as usize) * 8;
            Self {
                arity,
                null_bits_size,
                data: vec![0u8; fixed_part_size],
            }
        }

        fn field_offset(&self, pos: usize) -> usize {
            self.null_bits_size + pos * 8
        }

        fn set_null_at(&mut self, pos: usize) {
            let bit_index = pos + BinaryRow::HEADER_SIZE_IN_BYTES as usize;
            let byte_index = bit_index / 8;
            let bit_offset = bit_index % 8;
            self.data[byte_index] |= 1 << bit_offset;
            let offset = self.field_offset(pos);
            self.data[offset..offset + 8].fill(0);
        }

        fn write_int(&mut self, pos: usize, value: i32) {
            let offset = self.field_offset(pos);
            self.data[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        }

        fn build(self) -> BinaryRow {
            BinaryRow::from_bytes(self.arity, self.data)
        }
    }

    fn make_leaf(col: &str, idx: usize, op: PredicateOperator, literals: Vec<Datum>) -> Predicate {
        Predicate::Leaf {
            column: col.into(),
            index: idx,
            data_type: DataType::Int(IntType::new()),
            op,
            literals,
        }
    }

    #[test]
    fn test_eval_leaf_operators() {
        // row: [x=10]
        let mut b = TestBinaryRowBuilder::new(1);
        b.write_int(0, 10);
        let row = b.build();

        // Eq
        assert!(eval_row(
            &make_leaf("x", 0, PredicateOperator::Eq, vec![Datum::Int(10)]),
            &row
        )
        .unwrap());
        assert!(!eval_row(
            &make_leaf("x", 0, PredicateOperator::Eq, vec![Datum::Int(99)]),
            &row
        )
        .unwrap());
        // NotEq
        assert!(eval_row(
            &make_leaf("x", 0, PredicateOperator::NotEq, vec![Datum::Int(99)]),
            &row
        )
        .unwrap());
        // Lt / LtEq / Gt / GtEq
        assert!(eval_row(
            &make_leaf("x", 0, PredicateOperator::Lt, vec![Datum::Int(20)]),
            &row
        )
        .unwrap());
        assert!(!eval_row(
            &make_leaf("x", 0, PredicateOperator::Gt, vec![Datum::Int(20)]),
            &row
        )
        .unwrap());
        assert!(eval_row(
            &make_leaf("x", 0, PredicateOperator::LtEq, vec![Datum::Int(10)]),
            &row
        )
        .unwrap());
        assert!(eval_row(
            &make_leaf("x", 0, PredicateOperator::GtEq, vec![Datum::Int(10)]),
            &row
        )
        .unwrap());
        // In / NotIn
        assert!(eval_row(
            &make_leaf(
                "x",
                0,
                PredicateOperator::In,
                vec![Datum::Int(1), Datum::Int(10)]
            ),
            &row
        )
        .unwrap());
        assert!(!eval_row(
            &make_leaf(
                "x",
                0,
                PredicateOperator::In,
                vec![Datum::Int(1), Datum::Int(2)]
            ),
            &row
        )
        .unwrap());
        // NotIn: 10 not in {1, 2} → true; 10 not in {10, 20} → false
        assert!(eval_row(
            &make_leaf(
                "x",
                0,
                PredicateOperator::NotIn,
                vec![Datum::Int(1), Datum::Int(2)]
            ),
            &row
        )
        .unwrap());
        assert!(!eval_row(
            &make_leaf(
                "x",
                0,
                PredicateOperator::NotIn,
                vec![Datum::Int(10), Datum::Int(20)]
            ),
            &row
        )
        .unwrap());
    }

    #[test]
    fn is_nan_matches_only_floating_nan_and_round_trips_java_json() {
        fn matches(value: Option<&Datum>) -> bool {
            eval_leaf(PredicateOperator::IsNaN, value, &[])
        }
        assert!(matches(Some(&Datum::Float(f32::NAN))));
        assert!(matches(Some(&Datum::Double(-f64::NAN))));
        assert!(!matches(Some(&Datum::Double(f64::INFINITY))));
        assert!(!matches(Some(&Datum::Float(0.0))));
        assert!(!matches(Some(&Datum::String("NaN".into()))));
        assert!(!matches(None));

        let fields = vec![DataField::new(
            0,
            "score".into(),
            DataType::Double(DoubleType::new()),
        )];
        let predicate = PredicateBuilder::new(&fields).is_nan("score").unwrap();
        let json = predicate.to_rest_json().unwrap();
        assert_eq!(json["function"], "IS_NAN");
        let parsed = Predicate::from_rest_json(&json.to_string(), &fields).unwrap();
        assert_eq!(parsed.to_string(), "score IS NAN");
    }

    #[test]
    fn test_eval_null_semantics() {
        let mut b = TestBinaryRowBuilder::new(1);
        b.set_null_at(0);
        let row = b.build();

        // NULL compared to any value → false (SQL null semantics)
        assert!(!eval_row(
            &make_leaf("x", 0, PredicateOperator::Eq, vec![Datum::Int(42)]),
            &row
        )
        .unwrap());
        // ... and so is its negation.
        assert!(!eval_row(
            &Predicate::negate(make_leaf(
                "x",
                0,
                PredicateOperator::Eq,
                vec![Datum::Int(42)]
            )),
            &row
        )
        .unwrap());
        assert!(!eval_row(
            &Predicate::Not(Box::new(make_leaf(
                "x",
                0,
                PredicateOperator::Gt,
                vec![Datum::Int(42)]
            ))),
            &row
        )
        .unwrap());
        // IsNull / IsNotNull
        assert!(eval_row(&make_leaf("x", 0, PredicateOperator::IsNull, vec![]), &row).unwrap());
        assert!(!eval_row(
            &make_leaf("x", 0, PredicateOperator::IsNotNull, vec![]),
            &row
        )
        .unwrap());
    }

    #[test]
    fn test_eval_compound_and_constants() {
        let mut b = TestBinaryRowBuilder::new(2);
        b.write_int(0, 10);
        b.write_int(1, 20);
        let row = b.build();

        let p_true = make_leaf("a", 0, PredicateOperator::Eq, vec![Datum::Int(10)]);
        let p_false = make_leaf("b", 1, PredicateOperator::Eq, vec![Datum::Int(99)]);

        assert!(!eval_row(&Predicate::and(vec![p_true.clone(), p_false.clone()]), &row).unwrap());
        assert!(eval_row(&Predicate::or(vec![p_true.clone(), p_false.clone()]), &row).unwrap());
        assert!(!eval_row(&Predicate::negate(p_true), &row).unwrap());

        // Constants
        let empty_row = TestBinaryRowBuilder::new(0).build();
        assert!(eval_row(&Predicate::AlwaysTrue, &empty_row).unwrap());
        assert!(!eval_row(&Predicate::AlwaysFalse, &empty_row).unwrap());
    }

    // ======================== split_and ========================

    #[test]
    fn test_split_and() {
        let pb = PredicateBuilder::new(&test_fields());
        let p1 = pb.equal("id", Datum::Int(1)).unwrap();
        let p2 = pb.equal("dt", Datum::Date(19723)).unwrap();

        // AND → children
        let parts = Predicate::and(vec![p1.clone(), p2.clone()]).split_and();
        assert_eq!(parts, vec![p1.clone(), p2]);
        // Non-AND → single-element vec
        assert_eq!(p1.clone().split_and(), vec![p1]);
    }

    #[test]
    fn test_split_and_recursive_nested() {
        let pb = PredicateBuilder::new(&test_fields());
        let p1 = pb.equal("id", Datum::Int(1)).unwrap();
        let p2 = pb.equal("dt", Datum::Date(19723)).unwrap();
        let p3 = pb.equal("hr", Datum::Int(10)).unwrap();

        // Manually construct nested And (bypassing Predicate::and which flattens).
        // And(And(p1, p2), p3) should still flatten to [p1, p2, p3].
        let inner = Predicate::And(vec![p1.clone(), p2.clone()]);
        let outer = Predicate::And(vec![inner, p3.clone()]);
        let parts = outer.split_and();
        assert_eq!(parts, vec![p1, p2, p3]);
    }

    // ======================== remap_field_index ========================

    #[test]
    fn test_remap_pure_partition_leaf() {
        let pb = PredicateBuilder::new(&test_fields()); // [id(0), name(1), dt(2), hr(3)]
        let p = pb.equal("dt", Datum::Date(19723)).unwrap(); // index=2
        let mapping = vec![None, None, Some(0), Some(1)]; // dt→0, hr→1

        let remapped = p.remap_field_index(&mapping).unwrap();
        match &remapped {
            Predicate::Leaf { index, column, .. } => {
                assert_eq!(column, "dt");
                assert_eq!(*index, 0); // remapped to partition index
            }
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_remap_non_partition_leaf_returns_none() {
        let pb = PredicateBuilder::new(&test_fields());
        let p = pb.equal("id", Datum::Int(1)).unwrap(); // index=0, not a partition key
        let mapping = vec![None, None, Some(0), Some(1)];

        assert!(p.remap_field_index(&mapping).is_none());
    }

    #[test]
    fn test_remap_and_all_partition() {
        let pb = PredicateBuilder::new(&test_fields());
        let p1 = pb.equal("dt", Datum::Date(19723)).unwrap();
        let p2 = pb.equal("hr", Datum::Int(10)).unwrap();
        let combined = Predicate::and(vec![p1, p2]);
        let mapping = vec![None, None, Some(0), Some(1)];

        let remapped = combined.remap_field_index(&mapping).unwrap();
        match &remapped {
            Predicate::And(children) => {
                assert_eq!(children.len(), 2);
            }
            other => panic!("expected And, got {other:?}"),
        }
    }

    #[test]
    fn test_remap_or_with_mixed_returns_none() {
        let pb = PredicateBuilder::new(&test_fields());
        let p_partition = pb.equal("dt", Datum::Date(19723)).unwrap();
        let p_data = pb.equal("id", Datum::Int(1)).unwrap();
        let combined = Predicate::or(vec![p_partition, p_data]);
        let mapping = vec![None, None, Some(0), Some(1)];

        // OR with mixed columns → cannot safely extract → None
        assert!(combined.remap_field_index(&mapping).is_none());
    }

    /// Regression test: `eval_row` must propagate errors from `extract_datum`
    /// as `Err` (fail-fast), not swallow them into `Ok(true)` (fail-open).
    ///
    /// This guards the invariant at `table_scan.rs` partition pruning where
    /// `eval_row(pred, &row)?` was intentionally changed from fail-open to
    /// fail-fast.  An unsupported DataType in a leaf triggers `Err` from
    /// `extract_datum`; we verify it surfaces through `eval_row`.
    #[test]
    fn test_eval_row_propagates_extract_error() {
        let mut b = TestBinaryRowBuilder::new(1);
        b.write_int(0, 42);
        let row = b.build();

        // Leaf with unsupported DataType → extract_datum returns Err.
        let unsupported_leaf = Predicate::Leaf {
            column: "arr".into(),
            index: 0,
            data_type: DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            op: PredicateOperator::Eq,
            literals: vec![Datum::Int(42)],
        };

        // Must be Err, not Ok(true).
        assert!(eval_row(&unsupported_leaf, &row).is_err());

        // Also verify error propagates through compound predicates (And/Or/Not).
        let and_pred = Predicate::And(vec![Predicate::AlwaysTrue, unsupported_leaf.clone()]);
        assert!(eval_row(&and_pred, &row).is_err());

        let or_pred = Predicate::Or(vec![Predicate::AlwaysFalse, unsupported_leaf.clone()]);
        assert!(eval_row(&or_pred, &row).is_err());

        let not_pred = Predicate::Not(Box::new(unsupported_leaf));
        assert!(eval_row(&not_pred, &row).is_err());
    }

    #[test]
    fn test_remap_not_with_mixed_returns_none() {
        let pb = PredicateBuilder::new(&test_fields());
        let p_partition = pb.equal("dt", Datum::Date(19723)).unwrap();
        let p_data = pb.greater_than("id", Datum::Int(10)).unwrap();
        let inner = Predicate::and(vec![p_partition, p_data]);
        let negated = Predicate::negate(inner);
        let mapping = vec![None, None, Some(0), Some(1)];

        // NOT(partition AND data) → mixed under NOT → None
        assert!(negated.remap_field_index(&mapping).is_none());
    }

    // ================== project_field_index_inclusive ==================

    #[test]
    fn test_project_inclusive_and_keeps_partition_children() {
        let pb = PredicateBuilder::new(&test_fields());
        let mixed = Predicate::and(vec![
            pb.equal("dt", Datum::Date(19723)).unwrap(),
            pb.greater_than("id", Datum::Int(10)).unwrap(),
        ]);
        let mapping = vec![None, None, Some(0), Some(1)];

        let projected = mixed.project_field_index_inclusive(&mapping).unwrap();
        match projected {
            Predicate::Leaf { column, index, .. } => {
                assert_eq!(column, "dt");
                assert_eq!(index, 0);
            }
            other => panic!("expected projected partition leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_project_inclusive_and_all_data_returns_none() {
        let pb = PredicateBuilder::new(&test_fields());
        let data_only = Predicate::and(vec![
            pb.equal("id", Datum::Int(1)).unwrap(),
            pb.equal("name", Datum::String("alice".into())).unwrap(),
        ]);
        let mapping = vec![None, None, Some(0), Some(1)];

        assert!(data_only.project_field_index_inclusive(&mapping).is_none());
    }

    #[test]
    fn test_project_inclusive_or_with_mixed_returns_none() {
        let pb = PredicateBuilder::new(&test_fields());
        let p_partition = pb.equal("dt", Datum::Date(19723)).unwrap();
        let p_data = pb.equal("id", Datum::Int(1)).unwrap();
        let combined = Predicate::or(vec![p_partition, p_data]);
        let mapping = vec![None, None, Some(0), Some(1)];

        assert!(combined.project_field_index_inclusive(&mapping).is_none());
    }

    #[test]
    fn test_project_inclusive_or_of_mixed_ands_projects_each_branch() {
        let pb = PredicateBuilder::new(&test_fields());
        let left = Predicate::and(vec![
            pb.equal("dt", Datum::Date(19723)).unwrap(),
            pb.greater_than("id", Datum::Int(10)).unwrap(),
        ]);
        let right = Predicate::and(vec![
            pb.equal("hr", Datum::Int(10)).unwrap(),
            pb.equal("name", Datum::String("alice".into())).unwrap(),
        ]);
        let combined = Predicate::or(vec![left, right]);
        let mapping = vec![None, None, Some(0), Some(1)];

        let projected = combined.project_field_index_inclusive(&mapping).unwrap();
        match projected {
            Predicate::Or(children) => {
                assert_eq!(children.len(), 2);
                assert!(matches!(
                    &children[0],
                    Predicate::Leaf {
                        column,
                        index: 0,
                        ..
                    } if column == "dt"
                ));
                assert!(matches!(
                    &children[1],
                    Predicate::Leaf {
                        column,
                        index: 1,
                        ..
                    } if column == "hr"
                ));
            }
            other => panic!("expected projected OR, got {other:?}"),
        }
    }

    #[test]
    fn test_project_inclusive_not_with_mixed_returns_none() {
        let pb = PredicateBuilder::new(&test_fields());
        let inner = Predicate::and(vec![
            pb.equal("dt", Datum::Date(19723)).unwrap(),
            pb.greater_than("id", Datum::Int(10)).unwrap(),
        ]);
        let mapping = vec![None, None, Some(0), Some(1)];

        assert!(Predicate::negate(inner)
            .project_field_index_inclusive(&mapping)
            .is_none());
    }

    // ======================== string operators ========================

    #[test]
    fn test_builder_starts_with() {
        let pb = PredicateBuilder::new(&test_fields());
        let pred = pb
            .starts_with("name", Datum::String("foo".to_string()))
            .unwrap();
        match &pred {
            Predicate::Leaf { op, literals, .. } => {
                assert_eq!(*op, PredicateOperator::StartsWith);
                assert_eq!(literals, &[Datum::String("foo".to_string())]);
            }
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_ends_with() {
        let pb = PredicateBuilder::new(&test_fields());
        let pred = pb
            .ends_with("name", Datum::String("bar".to_string()))
            .unwrap();
        match &pred {
            Predicate::Leaf { op, .. } => assert_eq!(*op, PredicateOperator::EndsWith),
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_contains() {
        let pb = PredicateBuilder::new(&test_fields());
        let pred = pb
            .contains("name", Datum::String("baz".to_string()))
            .unwrap();
        match &pred {
            Predicate::Leaf { op, .. } => assert_eq!(*op, PredicateOperator::Contains),
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_string_ops_preserve_empty_pattern() {
        let pb = PredicateBuilder::new(&test_fields());
        for (build, op) in [
            (
                pb.starts_with("name", Datum::String(String::new())),
                PredicateOperator::StartsWith,
            ),
            (
                pb.ends_with("name", Datum::String(String::new())),
                PredicateOperator::EndsWith,
            ),
            (
                pb.contains("name", Datum::String(String::new())),
                PredicateOperator::Contains,
            ),
        ] {
            assert_leaf(&build.unwrap(), op, "");
            let literals = [Datum::String(String::new())];
            for value in ["", "paimon"] {
                assert!(eval_leaf(op, Some(&Datum::String(value.into())), &literals));
            }
            assert!(!eval_leaf(op, None, &literals));
        }
    }

    #[test]
    fn test_builder_string_ops_reject_non_string_pattern() {
        let pb = PredicateBuilder::new(&test_fields());
        assert!(pb.starts_with("name", Datum::Int(1)).is_err());
        assert!(pb.ends_with("name", Datum::Int(1)).is_err());
        assert!(pb.contains("name", Datum::Int(1)).is_err());
    }

    #[test]
    fn test_builder_string_ops_reject_non_string_column() {
        let pb = PredicateBuilder::new(&test_fields());
        // `id` is Int, so a String literal fails the cross-check inside leaf().
        assert!(pb
            .starts_with("id", Datum::String("x".to_string()))
            .is_err());
    }

    #[test]
    fn test_eval_string_operators() {
        let lit = Datum::String("oo".to_string());
        let val = Datum::String("foobar".to_string());

        assert!(eval_leaf(
            PredicateOperator::Contains,
            Some(&val),
            std::slice::from_ref(&lit),
        ));
        assert!(!eval_leaf(
            PredicateOperator::StartsWith,
            Some(&val),
            std::slice::from_ref(&lit),
        ));
        assert!(eval_leaf(
            PredicateOperator::StartsWith,
            Some(&val),
            &[Datum::String("foo".to_string())],
        ));
        assert!(eval_leaf(
            PredicateOperator::EndsWith,
            Some(&val),
            &[Datum::String("bar".to_string())],
        ));
        assert!(!eval_leaf(
            PredicateOperator::EndsWith,
            Some(&val),
            &[Datum::String("baz".to_string())],
        ));
        // NULL value → false (SQL three-valued logic).
        assert!(!eval_leaf(
            PredicateOperator::StartsWith,
            None,
            &[Datum::String("foo".to_string())],
        ));
    }

    // ======================== LIKE operator ========================

    fn assert_leaf(pred: &Predicate, expected_op: PredicateOperator, expected_lit: &str) {
        match pred {
            Predicate::Leaf { op, literals, .. } => {
                assert_eq!(*op, expected_op, "op mismatch");
                assert_eq!(literals, &[Datum::String(expected_lit.to_string())]);
            }
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_like_optimization_rewrites() {
        let pb = PredicateBuilder::new(&test_fields());
        // No wildcards → Eq.
        assert_leaf(
            &pb.like("name", Datum::String("foo".to_string()), None)
                .unwrap(),
            PredicateOperator::Eq,
            "foo",
        );
        // prefix% → StartsWith.
        assert_leaf(
            &pb.like("name", Datum::String("foo%".to_string()), None)
                .unwrap(),
            PredicateOperator::StartsWith,
            "foo",
        );
        // %suffix → EndsWith.
        assert_leaf(
            &pb.like("name", Datum::String("%bar".to_string()), None)
                .unwrap(),
            PredicateOperator::EndsWith,
            "bar",
        );
        // %mid% → Contains.
        assert_leaf(
            &pb.like("name", Datum::String("%baz%".to_string()), None)
                .unwrap(),
            PredicateOperator::Contains,
            "baz",
        );
    }

    #[test]
    fn test_like_residual_for_non_optimizable_patterns() {
        let pb = PredicateBuilder::new(&test_fields());
        // `_` keeps Like leaf.
        assert_leaf(
            &pb.like("name", Datum::String("f_o".to_string()), None)
                .unwrap(),
            PredicateOperator::Like,
            "f_o",
        );
        // Multi-segment % keeps Like leaf.
        assert_leaf(
            &pb.like("name", Datum::String("a%b%c".to_string()), None)
                .unwrap(),
            PredicateOperator::Like,
            "a%b%c",
        );
        // Escaped wildcards keep Like leaf (optimization is conservative).
        assert_leaf(
            &pb.like("name", Datum::String(r"foo\%".to_string()), None)
                .unwrap(),
            PredicateOperator::Like,
            r"foo\%",
        );
    }

    #[test]
    fn test_like_empty_and_all_wildcard_patterns_preserve_java_leaves() {
        let pb = PredicateBuilder::new(&test_fields());
        for pattern in ["", "%", "%%", "%%%"] {
            let predicate = pb
                .like("name", Datum::String(pattern.into()), None)
                .unwrap();
            assert_leaf(&predicate, PredicateOperator::Like, pattern);
            let literals = [Datum::String(pattern.into())];
            assert!(eval_leaf(
                PredicateOperator::Like,
                Some(&Datum::String(String::new())),
                &literals
            ));
            assert_eq!(
                eval_leaf(
                    PredicateOperator::Like,
                    Some(&Datum::String("paimon".into())),
                    &literals
                ),
                !pattern.is_empty()
            );
            assert!(!eval_leaf(PredicateOperator::Like, None, &literals));
        }
    }

    #[test]
    fn test_like_rejects_custom_escape_char() {
        let pb = PredicateBuilder::new(&test_fields());
        assert!(pb
            .like("name", Datum::String("a$%".to_string()), Some('$'))
            .is_err());
    }

    #[test]
    fn test_like_rejects_non_string_pattern() {
        let pb = PredicateBuilder::new(&test_fields());
        assert!(pb.like("name", Datum::Int(1), None).is_err());
    }

    #[test]
    fn test_like_match_evaluator() {
        // Patterns that fall back to Like leaf must evaluate correctly.
        assert!(super::like_match("foobar", "f_o%"));
        assert!(super::like_match("foobar", "%bar"));
        assert!(super::like_match("foobar", "f%r"));
        assert!(!super::like_match("foobar", "f_x%"));
        // `_` requires exactly one character.
        assert!(super::like_match("ab", "a_"));
        assert!(!super::like_match("a", "a_"));
        assert!(!super::like_match("abc", "a_"));
        // Escape handling.
        assert!(super::like_match("100%", "100\\%"));
        assert!(!super::like_match("1000", "100\\%"));
        assert!(super::like_match("a_b", "a\\_b"));
        assert!(!super::like_match("axb", "a\\_b"));
        // Escaped non-wildcard: `\X` matches literal `X`, not `\X` (arrow
        // semantics, verified against arrow_string's like_escape test).
        assert!(super::like_match("a", "\\a"));
        assert!(!super::like_match("\\a", "\\a"));
        // Trailing backslash matches a literal backslash.
        assert!(super::like_match("\\", "\\"));
        // Empty pattern only matches empty value.
        assert!(super::like_match("", ""));
        assert!(!super::like_match("a", ""));
    }

    // ======================== BETWEEN / NOT BETWEEN ========================

    #[test]
    fn test_builder_between_keeps_inclusive_range() {
        let pb = PredicateBuilder::new(&test_fields());
        let pred = pb.between("id", Datum::Int(1), Datum::Int(10)).unwrap();
        match &pred {
            Predicate::Leaf { op, literals, .. } => {
                assert_eq!(*op, PredicateOperator::Between);
                assert_eq!(literals, &[Datum::Int(1), Datum::Int(10)]);
            }
            other => panic!("expected Leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_between_low_above_high_short_circuits_to_always_false() {
        let pb = PredicateBuilder::new(&test_fields());
        let pred = pb.between("id", Datum::Int(10), Datum::Int(1)).unwrap();
        assert!(matches!(pred, Predicate::AlwaysFalse));
    }

    #[test]
    fn test_builder_not_between_low_above_high_short_circuits_to_is_not_null() {
        let pb = PredicateBuilder::new(&test_fields());
        let pred = pb.not_between("id", Datum::Int(10), Datum::Int(1)).unwrap();
        match &pred {
            Predicate::Leaf { op, .. } => assert_eq!(*op, PredicateOperator::IsNotNull),
            other => panic!("expected IsNotNull leaf, got {other:?}"),
        }
    }

    #[test]
    fn test_builder_between_rejects_type_mismatch() {
        let pb = PredicateBuilder::new(&test_fields());
        // `id` is Int — String literal violates leaf() type cross-check.
        assert!(pb
            .between("id", Datum::String("a".to_string()), Datum::Int(10))
            .is_err());
    }

    #[test]
    fn test_eval_between_inclusive() {
        let lits = [Datum::Int(5), Datum::Int(10)];
        for v in [5, 7, 10] {
            assert!(eval_leaf(
                PredicateOperator::Between,
                Some(&Datum::Int(v)),
                &lits,
            ));
        }
        for v in [4, 11] {
            assert!(!eval_leaf(
                PredicateOperator::Between,
                Some(&Datum::Int(v)),
                &lits,
            ));
        }
        // NULL value → false.
        assert!(!eval_leaf(PredicateOperator::Between, None, &lits));
    }

    #[test]
    fn test_eval_not_between_complement_with_null_false() {
        let lits = [Datum::Int(5), Datum::Int(10)];
        for v in [4, 11] {
            assert!(eval_leaf(
                PredicateOperator::NotBetween,
                Some(&Datum::Int(v)),
                &lits,
            ));
        }
        for v in [5, 7, 10] {
            assert!(!eval_leaf(
                PredicateOperator::NotBetween,
                Some(&Datum::Int(v)),
                &lits,
            ));
        }
        // NULL value → false (matches existing NotEq null-semantics).
        assert!(!eval_leaf(PredicateOperator::NotBetween, None, &lits));
    }

    // ======================== REST catalog Predicate JSON interop ========================

    fn rest_leaf_json_typed(function: &str, field: &str, ftype: &str, literals: &str) -> String {
        format!(
            r#"{{"kind":"LEAF","transform":{{"name":"FIELD_REF","fieldRef":{{"index":0,"name":"{field}","type":"{ftype}"}}}},"function":"{function}","literals":{literals}}}"#
        )
    }

    fn rest_leaf_json(function: &str, field: &str, literals: &str) -> String {
        format!(
            r#"{{"kind":"LEAF","transform":{{"name":"FIELD_REF","fieldRef":{{"index":0,"name":"{field}","type":"INT"}}}},"function":"{function}","literals":{literals}}}"#
        )
    }

    /// Wire strings below are taken verbatim from Java `PredicateJsonSerdeTest`.
    #[test]
    fn test_from_rest_json_matches_java_wire_format() {
        let fields = vec![DataField::new(
            0,
            "f0".to_string(),
            DataType::Int(IntType::new()),
        )];
        let json = r#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"EQUAL","literals":[1]}"#;
        let parsed = Predicate::from_rest_json(json, &fields).unwrap();
        assert!(matches!(
            &parsed,
            Predicate::Leaf { column, op: PredicateOperator::Eq, literals, .. }
                if column == "f0" && literals == &vec![Datum::Int(1)]
        ));

        // IS_NULL carries an empty literals array.
        let json = r#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"IS_NULL","literals":[]}"#;
        let parsed = Predicate::from_rest_json(json, &fields).unwrap();
        assert!(matches!(
            &parsed,
            Predicate::Leaf {
                op: PredicateOperator::IsNull,
                ..
            }
        ));

        // AlwaysTrue/AlwaysFalse: LEAF with a placeholder NULL transform.
        let json = r#"{"kind":"LEAF","transform":{"name":"NULL"},"function":"TRUE","literals":[]}"#;
        let parsed = Predicate::from_rest_json(json, &fields).unwrap();
        assert!(matches!(parsed, Predicate::AlwaysTrue));
        let json =
            r#"{"kind":"LEAF","transform":{"name":"NULL"},"function":"FALSE","literals":[]}"#;
        let parsed = Predicate::from_rest_json(json, &fields).unwrap();
        assert!(matches!(parsed, Predicate::AlwaysFalse));
        // ... and as a COMPOUND child, absorbed: AND(FALSE, x) -> AlwaysFalse.
        let json = r#"{"kind":"COMPOUND","function":"AND","children":[{"kind":"LEAF","transform":{"name":"NULL"},"function":"FALSE","literals":[]},{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"EQUAL","literals":[1]}]}"#;
        let parsed = Predicate::from_rest_json(json, &fields).unwrap();
        assert!(matches!(&parsed, Predicate::AlwaysFalse));

        // Nested COMPOUND(OR).
        let json = r#"{"kind":"COMPOUND","function":"OR","children":[{"kind":"COMPOUND","function":"OR","children":[{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"EQUAL","literals":[1]},{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"EQUAL","literals":[2]}]},{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"EQUAL","literals":[3]}]}"#;
        assert!(matches!(
            Predicate::from_rest_json(json, &fields).unwrap(),
            Predicate::Or(_)
        ));

        // BETWEEN carries two literals.
        let json = r#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"BETWEEN","literals":[3,7]}"#;
        assert!(Predicate::from_rest_json(json, &fields).is_ok());
    }

    #[test]
    fn test_array_predicate_builder_uses_element_literals() {
        let fields = vec![
            DataField::new(
                0,
                "items".to_string(),
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            ),
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
        ];
        let builder = PredicateBuilder::new(&fields);

        let contains = builder.array_contains("items", Datum::Int(2)).unwrap();
        assert!(matches!(
            contains,
            Predicate::Leaf {
                op: PredicateOperator::ArrayContains,
                literals,
                ..
            } if literals == vec![Datum::Int(2)]
        ));
        let overlap = builder
            .arrays_overlap("items", vec![Datum::Int(1), Datum::Int(3)])
            .unwrap();
        assert!(matches!(
            overlap,
            Predicate::Leaf {
                op: PredicateOperator::ArraysOverlap,
                literals,
                ..
            } if literals == vec![Datum::Int(1), Datum::Int(3)]
        ));
        assert!(builder.array_contains_all("items", vec![]).is_ok());
        assert!(builder.array_contains("id", Datum::Int(2)).is_err());
        assert!(builder
            .array_contains("items", Datum::String("2".to_string()))
            .is_err());
    }

    #[test]
    fn test_from_rest_json_parses_java_array_predicates_and_nulls() {
        let fields = vec![DataField::new(
            0,
            "items".to_string(),
            DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
        )];

        for (function, literals, expected_op) in [
            ("ARRAY_CONTAINS", "[2]", PredicateOperator::ArrayContains),
            ("ARRAYS_OVERLAP", "[1,2]", PredicateOperator::ArraysOverlap),
            (
                "ARRAY_CONTAINS_ALL",
                "[1,2]",
                PredicateOperator::ArrayContainsAll,
            ),
        ] {
            let parsed = Predicate::from_rest_json(
                &rest_leaf_json_typed(function, "items", "ARRAY<INT>", literals),
                &fields,
            )
            .unwrap();
            assert!(matches!(
                parsed,
                Predicate::Leaf { op, .. } if op == expected_op
            ));
        }

        for (function, literals) in [
            ("ARRAY_CONTAINS", "[null]"),
            ("ARRAYS_OVERLAP", "[null]"),
            ("ARRAY_CONTAINS_ALL", "[1,null]"),
        ] {
            let parsed = Predicate::from_rest_json(
                &rest_leaf_json_typed(function, "items", "ARRAY<INT>", literals),
                &fields,
            )
            .unwrap();
            assert!(matches!(parsed, Predicate::AlwaysFalse));
        }
    }

    #[test]
    fn test_to_rest_json_is_read_back_by_from_rest_json() {
        let fields = test_fields();
        let builder = PredicateBuilder::new(&fields);
        let id_is_one = builder.equal("id", Datum::Int(1)).unwrap();
        let predicates = vec![
            builder.is_null("id").unwrap(),
            builder.is_not_null("name").unwrap(),
            id_is_one.clone(),
            builder
                .not_equal("name", Datum::String("x".to_string()))
                .unwrap(),
            builder.less_than("hr", Datum::Int(3)).unwrap(),
            builder.less_or_equal("hr", Datum::Int(3)).unwrap(),
            builder.greater_than("hr", Datum::Int(3)).unwrap(),
            builder.greater_or_equal("hr", Datum::Int(3)).unwrap(),
            builder
                .is_in("id", vec![Datum::Int(1), Datum::Int(2)])
                .unwrap(),
            builder
                .is_not_in("id", vec![Datum::Int(1), Datum::Int(2)])
                .unwrap(),
            builder
                .starts_with("name", Datum::String("a".to_string()))
                .unwrap(),
            builder
                .ends_with("name", Datum::String("a".to_string()))
                .unwrap(),
            builder
                .contains("name", Datum::String("a".to_string()))
                .unwrap(),
            builder
                .like("name", Datum::String("a%".to_string()), None)
                .unwrap(),
            builder.between("hr", Datum::Int(1), Datum::Int(5)).unwrap(),
            builder
                .not_between("hr", Datum::Int(1), Datum::Int(5))
                .unwrap(),
            Predicate::and(vec![
                id_is_one.clone(),
                builder
                    .equal("name", Datum::String("x".to_string()))
                    .unwrap(),
            ]),
            Predicate::or(vec![id_is_one, builder.equal("id", Datum::Int(2)).unwrap()]),
            Predicate::AlwaysTrue,
            Predicate::AlwaysFalse,
        ];
        for predicate in predicates {
            let json = predicate
                .to_rest_json()
                .unwrap_or_else(|| panic!("{predicate} should have a wire form"));
            let parsed = Predicate::from_rest_json(&json.to_string(), &fields).unwrap();
            assert_eq!(parsed.to_string(), predicate.to_string(), "{json}");
        }
    }

    /// Wire strings below are taken verbatim from Java `PredicateJsonSerdeTest`.
    #[test]
    fn test_to_rest_json_matches_java_wire_format() {
        let fields = vec![DataField::new(
            0,
            "f0".to_string(),
            DataType::Int(IntType::new()),
        )];
        for java in [
            r#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"EQUAL","literals":[1]}"#,
            r#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"IS_NULL","literals":[]}"#,
            r#"{"kind":"LEAF","transform":{"name":"NULL"},"function":"TRUE","literals":[]}"#,
            r#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}},"function":"BETWEEN","literals":[3,7]}"#,
        ] {
            let predicate = Predicate::from_rest_json(java, &fields).unwrap();
            assert_eq!(
                predicate.to_rest_json().unwrap(),
                serde_json::from_str::<serde_json::Value>(java).unwrap()
            );
        }
    }

    #[test]
    fn test_to_rest_json_refuses_what_java_cannot_read_back() {
        let fields = test_fields();
        let builder = PredicateBuilder::new(&fields);
        let on_date = builder.equal("dt", Datum::Date(20_656)).unwrap();
        let on_id = builder.equal("id", Datum::Int(1)).unwrap();

        assert!(on_date.to_rest_json().is_none());
        assert!(Predicate::Not(Box::new(on_id.clone()))
            .to_rest_json()
            .is_none());
        // One child without a wire form keeps the whole compound off the wire.
        assert!(Predicate::and(vec![on_id, on_date])
            .to_rest_json()
            .is_none());
    }

    #[test]
    fn test_from_rest_json_rejects_empty_compounds() {
        let fields = test_fields();
        for function in ["AND", "OR"] {
            let json = format!(r#"{{"kind":"COMPOUND","function":"{function}","children":[]}}"#);
            assert!(
                Predicate::from_rest_json(&json, &fields).is_err(),
                "empty {function} must fail closed"
            );
        }
    }

    #[test]
    fn test_from_rest_json_resolves_by_name_with_local_type() {
        // Wire says index 0 / INT; by-name resolution and the local type win.
        let parsed =
            Predicate::from_rest_json(&rest_leaf_json("EQUAL", "name", "[\"x\"]"), &test_fields())
                .unwrap();
        assert!(matches!(
            &parsed,
            Predicate::Leaf { index: 1, literals, .. }
                if literals == &vec![Datum::String("x".to_string())]
        ));
    }

    #[test]
    fn test_from_rest_json_parses_every_supported_function() {
        let fields = test_fields();
        for (function, field, literals) in [
            ("IS_NULL", "id", "[]"),
            ("IS_NOT_NULL", "id", "[]"),
            ("EQUAL", "id", "[5]"),
            ("NOT_EQUAL", "id", "[5]"),
            ("GREATER_THAN", "id", "[5]"),
            ("GREATER_OR_EQUAL", "id", "[5]"),
            ("LESS_THAN", "id", "[5]"),
            ("LESS_OR_EQUAL", "id", "[5]"),
            ("IN", "id", "[1,2,3]"),
            ("NOT_IN", "id", "[1,2,3]"),
            ("STARTS_WITH", "name", "[\"a\"]"),
            ("ENDS_WITH", "name", "[\"a\"]"),
            ("CONTAINS", "name", "[\"a\"]"),
            ("LIKE", "name", "[\"%a%\"]"),
            ("BETWEEN", "id", "[1,9]"),
            ("NOT_BETWEEN", "id", "[1,9]"),
        ] {
            let json = rest_leaf_json(function, field, literals);
            assert!(
                Predicate::from_rest_json(&json, &fields).is_ok(),
                "must parse {function}: {json}"
            );
        }
        // DATE travels as an ISO string since Java #9640; the older Jackson
        // shapes still fail closed.
        let json = rest_leaf_json("EQUAL", "dt", "[\"2022-01-15\"]");
        assert!(Predicate::from_rest_json(&json, &fields).is_ok(), "{json}");
        for literals in ["[19000]", "[[2022,1,15]]"] {
            let json = rest_leaf_json("EQUAL", "dt", literals);
            assert!(
                Predicate::from_rest_json(&json, &fields).is_err(),
                "DATE literal must be rejected: {json}"
            );
        }
    }

    #[test]
    fn test_from_rest_json_text_match_null_literals() {
        let fields = test_fields();
        for function in ["MATCH_ANY", "MATCH_ALL"] {
            for literals in [r#"[null,"{}"]"#, r#"["service",null]"#, "[null,null]"] {
                let json = rest_leaf_json_typed(function, "name", "STRING", literals);
                assert_eq!(
                    Predicate::from_rest_json(&json, &fields).unwrap(),
                    Predicate::AlwaysFalse,
                    "{json}"
                );
            }
            for literals in [r#"[null,"{}",null]"#, "[null,1]"] {
                let json = rest_leaf_json_typed(function, "name", "STRING", literals);
                assert!(Predicate::from_rest_json(&json, &fields).is_err(), "{json}");
            }
            let json = rest_leaf_json(function, "id", "[null,null]");
            assert!(Predicate::from_rest_json(&json, &fields).is_err(), "{json}");
        }
    }

    /// Null-literal semantics mirror the Java evaluators (binary/ternary test
    /// false on null; In skips nulls; NotIn fails every row on null).
    #[test]
    fn test_from_rest_json_null_literal_semantics() {
        let fields = test_fields();
        // Binary / ternary functions with a null literal -> AlwaysFalse.
        for (function, literals) in [
            ("EQUAL", "[null]"),
            ("GREATER_THAN", "[null]"),
            ("LIKE", "[null]"),
            ("BETWEEN", "[null,7]"),
            ("NOT_BETWEEN", "[1,null]"),
            // NOT_IN with any null literal fails every row.
            ("NOT_IN", "[1,null]"),
        ] {
            let json = rest_leaf_json(function, "id", literals);
            assert!(
                matches!(
                    Predicate::from_rest_json(&json, &fields).unwrap(),
                    Predicate::AlwaysFalse
                ),
                "{function} {literals} must parse to AlwaysFalse"
            );
        }

        for literals in ["[]", "[null]"] {
            let parsed =
                Predicate::from_rest_json(&rest_leaf_json("IN", "id", literals), &fields).unwrap();
            for value in [None, Some(1)] {
                let mut row = TestBinaryRowBuilder::new(fields.len() as i32);
                if let Some(value) = value {
                    row.write_int(0, value);
                } else {
                    row.set_null_at(0);
                }
                assert!(!eval_row(&parsed, &row.build()).unwrap());
            }
        }

        // IN drops null literals and keeps the rest.
        let parsed =
            Predicate::from_rest_json(&rest_leaf_json("IN", "id", "[1,null,2]"), &fields).unwrap();
        assert!(matches!(
            &parsed,
            Predicate::Leaf { op: PredicateOperator::In, literals, .. }
                if literals == &vec![Datum::Int(1), Datum::Int(2)]
        ));

        // Empty NOT_IN keeps exactly the non-null rows (Java: null -> false).
        let parsed =
            Predicate::from_rest_json(&rest_leaf_json("NOT_IN", "id", "[]"), &fields).unwrap();
        assert!(matches!(
            &parsed,
            Predicate::Leaf {
                op: PredicateOperator::NotIn,
                ..
            }
        ));
    }

    #[test]
    fn test_from_rest_json_like_escape_grammar() {
        let fields = test_fields();
        // Invalid escapes (Java `sqlToRegexLike` throws) fail closed.
        for pattern in ["_\\a", "abc\\"] {
            let json = rest_leaf_json("LIKE", "name", &format!("[{pattern:?}]"));
            assert!(
                Predicate::from_rest_json(&json, &fields).is_err(),
                "invalid LIKE escape must be rejected: {json}"
            );
        }
        // Valid patterns (incl. unescaped `_`) parse.
        for pattern in ["a\\%b", "a\\_b", "a\\\\b", "%abc_", "a_b"] {
            let json = rest_leaf_json("LIKE", "name", &format!("[{pattern:?}]"));
            assert!(
                Predicate::from_rest_json(&json, &fields).is_ok(),
                "valid LIKE pattern must parse: {json}"
            );
        }
    }

    #[test]
    fn test_from_rest_json_accepts_zero_and_less_than_floats() {
        let double_fields = vec![DataField::new(
            0,
            "f".to_string(),
            DataType::Double(crate::spec::DoubleType::new()),
        )];
        // Zero literals and `<` on floats parse.
        for json in [
            rest_leaf_json_typed("EQUAL", "f", "DOUBLE", "[0.0]"),
            rest_leaf_json_typed("EQUAL", "f", "DOUBLE", "[-0.0]"),
            rest_leaf_json_typed("LESS_THAN", "f", "DOUBLE", "[5.0]"),
        ] {
            assert!(
                Predicate::from_rest_json(&json, &double_fields).is_ok(),
                "{json}"
            );
        }
    }

    #[test]
    fn test_from_rest_json_reads_java_temporal_and_decimal_literals() {
        use crate::spec::{DecimalType, LocalZonedTimestampType, TimeType, TimestampType};
        let literal = |data_type: DataType, json: &str| {
            let fields = vec![DataField::new(0, "c".to_string(), data_type)];
            let leaf = rest_leaf_json_typed("EQUAL", "c", "ANY", &format!("[{json}]"));
            Predicate::from_rest_json(&leaf, &fields).map(|p| match p {
                Predicate::Leaf { literals, .. } => literals[0].clone(),
                other => panic!("expected leaf, got {other:?}"),
            })
        };
        let date = || DataType::Date(DateType::new());
        assert_eq!(
            literal(date(), r#""2024-01-15""#).unwrap(),
            Datum::Date(19737)
        );
        assert_eq!(literal(date(), r#""1969-12-31""#).unwrap(), Datum::Date(-1));
        // Java signs a year outside 0000..=9999.
        assert_eq!(
            literal(date(), r#""+10000-01-01""#).unwrap(),
            Datum::Date(2_932_897)
        );
        assert_eq!(
            literal(date(), r#""-0001-01-01""#).unwrap(),
            Datum::Date(-719_893)
        );

        let time = || DataType::Time(TimeType::new(3).unwrap());
        assert_eq!(
            literal(time(), r#""10:15""#).unwrap(),
            Datum::Time(36_900_000)
        );
        assert_eq!(
            literal(time(), r#""10:15:30.123456""#).unwrap(),
            Datum::Time(36_930_123)
        );

        let timestamp = || DataType::Timestamp(TimestampType::new(9).unwrap());
        let at = |millis, nanos| Datum::Timestamp { millis, nanos };
        // `LocalDateTime.toString()` drops zero seconds.
        assert_eq!(
            literal(timestamp(), r#""2024-01-15T10:15""#).unwrap(),
            at(1_705_313_700_000, 0)
        );
        assert_eq!(
            literal(timestamp(), r#""2024-01-15T10:15:30.123456789""#).unwrap(),
            at(1_705_313_730_123, 456_789)
        );
        assert_eq!(
            literal(timestamp(), r#""+10000-01-01T00:00""#).unwrap(),
            at(253_402_300_800_000, 0)
        );
        let instant = || DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(6).unwrap());
        let utc = |millis| Datum::LocalZonedTimestamp { millis, nanos: 0 };
        for (json, millis) in [
            (r#""2024-01-15T10:15:30.5Z""#, 1_705_313_730_500),
            (r#""+10000-01-01T00:00:00Z""#, 253_402_300_800_000),
            (r#""-0001-01-01T00:00:00Z""#, -62_198_755_200_000),
            (r#""2024-01-15T18:15:30.5+08:00""#, 1_705_313_730_500),
            (r#""2016-12-31T23:59:60.5Z""#, 1_483_228_799_500),
        ] {
            assert_eq!(literal(instant(), json).unwrap(), utc(millis), "{json}");
        }

        // Rounded HALF_UP to the column scale, then checked against its precision.
        let decimal = || DataType::Decimal(DecimalType::new(5, 2).unwrap());
        let unscaled = |datum: Datum| match datum {
            Datum::Decimal { unscaled, .. } => unscaled,
            other => panic!("expected decimal, got {other:?}"),
        };
        assert_eq!(unscaled(literal(decimal(), r#""123.45""#).unwrap()), 12345);
        assert_eq!(unscaled(literal(decimal(), r#""1.005""#).unwrap()), 101);
        assert_eq!(unscaled(literal(decimal(), r#""-1.005""#).unwrap()), -101);
        assert_eq!(unscaled(literal(decimal(), r#""7""#).unwrap()), 700);
        let one_digit = || DataType::Decimal(DecimalType::new(1, 0).unwrap());
        let nines = format!(r#""0.{}""#, "9".repeat(38));
        assert_eq!(unscaled(literal(one_digit(), &nines).unwrap()), 1);
        assert!(
            literal(decimal(), r#""999.995""#).is_err(),
            "rounds past DECIMAL(5, 2)"
        );

        for (data_type, json) in [
            (date(), r#""2024-13-01""#),
            (date(), "19737"),
            (timestamp(), r#""2024-01-15 10:15:30""#),
            (instant(), r#""2024-01-15T10:15:30""#),
            (instant(), r#""2016-12-31T23:30:60Z""#),
            (instant(), r#""2016-12-31T12:59:60+08:00""#),
            (time(), r#""23:59:60""#),
            (timestamp(), r#""2016-12-31T23:59:60""#),
            (decimal(), r#""1e3""#),
            (decimal(), "1.5"),
        ] {
            assert!(literal(data_type, json).is_err(), "{json}");
        }
    }

    #[test]
    fn test_from_rest_json_validates_every_literal() {
        let fields = test_fields();
        // A malformed extra literal in a binary leaf fails the whole parse
        // (Java deserializeLiterals converts every element), not just first().
        let json = rest_leaf_json("EQUAL", "id", r#"[1,"bad"]"#);
        assert!(Predicate::from_rest_json(&json, &fields).is_err());
        // A malformed element in an IN list also fails.
        let json = rest_leaf_json("IN", "id", r#"[1,"bad",3]"#);
        assert!(Predicate::from_rest_json(&json, &fields).is_err());
        // A valid extra literal is accepted (Java validates but ignores it).
        let json = rest_leaf_json("EQUAL", "id", "[1,2]");
        assert!(Predicate::from_rest_json(&json, &fields).is_ok());
    }

    #[test]
    fn test_from_rest_json_float_integral_single_rounding() {
        let float_fields = vec![DataField::new(
            0,
            "f".to_string(),
            DataType::Float(crate::spec::FloatType::new()),
        )];
        // An integral FLOAT literal above 2^53 must be narrowed directly to f32
        // (Java `Long.floatValue()`), not via f64 (which would round twice).
        let json = rest_leaf_json_typed("EQUAL", "f", "FLOAT", "[9007199791611905]");
        let pred = Predicate::from_rest_json(&json, &float_fields).unwrap();
        let Predicate::Leaf { literals, .. } = &pred else {
            panic!("expected leaf");
        };
        let Datum::Float(v) = literals[0] else {
            panic!("expected float literal");
        };
        let single = 9_007_199_791_611_905_i64 as f32;
        let double_rounded = 9_007_199_791_611_905_i64 as f64 as f32;
        assert_eq!(v.to_bits(), single.to_bits());
        assert_ne!(v.to_bits(), double_rounded.to_bits());
    }

    #[test]
    fn test_from_rest_json_rejects_unknown_constructs() {
        let fields = test_fields();
        for json in [
            // Unknown leaf function.
            rest_leaf_json("SOME_UDF", "id", "[5]"),
            // Unknown field.
            rest_leaf_json("EQUAL", "missing", "[5]"),
            // Non-FIELD_REF transforms (verbatim shapes from Java serde tests).
            r#"{"kind":"LEAF","transform":{"name":"UPPER","inputs":[{"index":1,"name":"name","type":"STRING"}]},"function":"STARTS_WITH","literals":["A"]}"#.to_string(),
            r#"{"kind":"LEAF","transform":{"name":"CAST","fieldRef":{"index":0,"name":"id","type":"INT"},"type":"BIGINT"},"function":"GREATER_THAN","literals":[10]}"#.to_string(),
            // NULL transform with a field function (TRUE/FALSE is accepted).
            r#"{"kind":"LEAF","transform":{"name":"NULL"},"function":"EQUAL","literals":[5]}"#.to_string(),
            // A constant leaf must still carry a well-formed NULL transform;
            // accepting a malformed one as TRUE would be allow-all.
            r#"{"kind":"LEAF","function":"TRUE","literals":[]}"#.to_string(),
            r#"{"kind":"LEAF","transform":{"name":"BOGUS"},"function":"TRUE","literals":[]}"#.to_string(),
            r#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"id","type":"INT"}},"function":"TRUE","literals":[]}"#.to_string(),
            r#"{"kind":"LEAF","transform":{"name":"LOWER","inputs":[{"index":2,"name":"f2","type":"STRING"}]},"function":"STARTS_WITH","literals":["abc"]}"#.to_string(),
            r#"{"kind":"LEAF","transform":{"name":"CONCAT_WS","inputs":["|",{"index":1,"name":"f1","type":"STRING"},"X",null,{"index":2,"name":"f2","type":"STRING"}]},"function":"ENDS_WITH","literals":["z"]}"#.to_string(),
            // Unknown kind, malformed JSON, type-mismatched literal.
            r#"{"kind":"CUSTOM"}"#.to_string(),
            "not json".to_string(),
            rest_leaf_json("EQUAL", "id", "[\"text\"]"),
        ] {
            assert!(
                Predicate::from_rest_json(&json, &fields).is_err(),
                "must reject: {json}"
            );
        }
    }

    /// Wire strings below are taken verbatim from Java `TransformJsonSerdeTest`.
    #[test]
    fn test_transform_from_rest_json_matches_java_wire_format() {
        let fields = vec![
            DataField::new(0, "f0".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "f1".to_string(),
                DataType::VarChar(VarCharType::default()),
            ),
            DataField::new(
                2,
                "f2".to_string(),
                DataType::VarChar(VarCharType::default()),
            ),
        ];
        let cases: Vec<(&str, Transform)> = vec![
            (
                r#"{"name":"FIELD_REF","fieldRef":{"index":0,"name":"f0","type":"INT"}}"#,
                Transform::FieldRef(0),
            ),
            (
                r#"{"name":"CAST","fieldRef":{"index":0,"name":"f0","type":"INT"},"type":"BIGINT"}"#,
                Transform::Cast(0, DataType::BigInt(BigIntType::new())),
            ),
            (
                r#"{"name":"UPPER","inputs":[{"index":1,"name":"f1","type":"STRING"}]}"#,
                Transform::Upper(vec![TransformInput::Field(1)]),
            ),
            (
                r#"{"name":"CONCAT","inputs":[{"index":1,"name":"f1","type":"STRING"},"-",{"index":2,"name":"f2","type":"STRING"},null]}"#,
                Transform::Concat(vec![
                    TransformInput::Field(1),
                    TransformInput::Literal(Some("-".to_string())),
                    TransformInput::Field(2),
                    TransformInput::Literal(None),
                ]),
            ),
            (
                r#"{"name":"CONCAT_WS","inputs":["|",{"index":1,"name":"f1","type":"STRING"},"X",null,{"index":2,"name":"f2","type":"STRING"}]}"#,
                Transform::ConcatWs(vec![
                    TransformInput::Literal(Some("|".to_string())),
                    TransformInput::Field(1),
                    TransformInput::Literal(Some("X".to_string())),
                    TransformInput::Literal(None),
                    TransformInput::Field(2),
                ]),
            ),
            (
                r#"{"name":"LOWER","inputs":[{"index":1,"name":"f1","type":"STRING"}]}"#,
                Transform::Lower(vec![TransformInput::Field(1)]),
            ),
            (r#"{"name":"NULL"}"#, Transform::Null),
        ];
        for (json, expected) in cases {
            assert_eq!(
                Transform::from_rest_json(json, &fields).unwrap(),
                expected,
                "for {json}"
            );
        }

        // A CAST parses structurally (its applicability is checked when the
        // mask is applied, via arrow cast + output-type equality).
        assert!(Transform::from_rest_json(
            r#"{"name":"CAST","fieldRef":{"index":0,"name":"f0","type":"INT"},"type":"STRING"}"#,
            &fields
        )
        .is_ok());

        // Rejections: unknown transform name (verbatim from the Java test),
        // unknown field, non-string/-null/-fieldRef input.
        for json in [
            r#"{"name":"invalid"}"#,
            r#"{"name":"FIELD_REF","fieldRef":{"index":0,"name":"missing","type":"INT"}}"#,
            r#"{"name":"CONCAT","inputs":[42]}"#,
            r#"{"name":"CAST","fieldRef":{"index":0,"name":"f0","type":"INT"}}"#,
            // Java constructor rules: UPPER/LOWER take exactly one input,
            // CONCAT_WS at least two, field inputs must be string-typed.
            r#"{"name":"UPPER","inputs":[{"index":1,"name":"f1","type":"STRING"},{"index":2,"name":"f2","type":"STRING"}]}"#,
            r#"{"name":"CONCAT_WS","inputs":["|"]}"#,
            r#"{"name":"CONCAT","inputs":[{"index":0,"name":"f0","type":"INT"}]}"#,
        ] {
            assert!(
                Transform::from_rest_json(json, &fields).is_err(),
                "must reject: {json}"
            );
        }
    }

    #[test]
    fn test_transform_collect_field_indices() {
        let mut indices = std::collections::HashSet::new();
        Transform::Null.collect_field_indices(&mut indices);
        assert!(indices.is_empty());
        Transform::Cast(3, DataType::Int(IntType::new())).collect_field_indices(&mut indices);
        Transform::Concat(vec![
            TransformInput::Field(1),
            TransformInput::Literal(Some("-".to_string())),
            TransformInput::Field(2),
        ])
        .collect_field_indices(&mut indices);
        assert_eq!(indices, std::collections::HashSet::from([1, 2, 3]));
    }

    #[test]
    fn test_collect_leaf_field_indices() {
        let fields = test_fields();
        let pb = PredicateBuilder::new(&fields);
        let pred = Predicate::and(vec![
            pb.equal("id", Datum::Int(1)).unwrap(),
            Predicate::or(vec![
                pb.is_null("name").unwrap(),
                Predicate::Not(Box::new(pb.equal("hr", Datum::Int(2)).unwrap())),
            ]),
            Predicate::AlwaysTrue,
        ]);
        let mut indices = std::collections::HashSet::new();
        pred.collect_leaf_field_indices(&mut indices);
        assert_eq!(indices, std::collections::HashSet::from([0, 1, 3]));
    }
}
