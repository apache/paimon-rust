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

use super::{validate_datum_matches_type, Datum, Predicate, PredicateOperator};
use crate::spec::data_type_casts::supports_cast;
use crate::spec::{ArrayType, DataField, DataType};

pub(crate) fn array_child(root: &DataField, id: i32) -> Option<&DataField> {
    let DataType::Array(array) = root.data_type() else {
        return None;
    };
    let DataType::Row(row) = array.element_type() else {
        return None;
    };
    row.fields().iter().find(|field| field.id() == id)
}

/// Whether a well-formed literal of this type cannot equal any stored value.
pub(crate) fn impossible_array_literal(literal: &Datum, ty: &DataType) -> bool {
    match (literal, ty) {
        (
            Datum::Decimal {
                unscaled, scale, ..
            },
            DataType::Decimal(ty),
        ) if *unscaled != 0 => {
            let Some(factor) = 10i128.checked_pow(scale.abs_diff(ty.scale())) else {
                return true;
            };
            let at_scale = if *scale <= ty.scale() {
                unscaled.checked_mul(factor)
            } else if unscaled % factor == 0 {
                Some(unscaled / factor)
            } else {
                None
            };
            at_scale.is_none_or(|value| value.unsigned_abs() >= 10u128.pow(ty.precision()))
        }
        (Datum::Timestamp { nanos, .. }, DataType::Timestamp(ty)) => {
            ty.precision() <= 3 && *nanos != 0
        }
        (Datum::LocalZonedTimestamp { nanos, .. }, DataType::LocalZonedTimestamp(ty)) => {
            ty.precision() <= 3 && *nanos != 0
        }
        _ => false,
    }
}

impl Predicate {
    /// Rebind saved array membership predicates before both planning and
    /// residual evaluation. The field names can change while the IDs survive.
    pub(crate) fn rebind_array_membership(mut self, fields: &[DataField]) -> Self {
        match &mut self {
            Self::And(children) | Self::Or(children) => {
                *children = std::mem::take(children)
                    .into_iter()
                    .map(|child| child.rebind_array_membership(fields))
                    .collect();
            }
            Self::Not(child) => {
                **child = std::mem::replace(child.as_mut(), Self::AlwaysTrue)
                    .rebind_array_membership(fields);
            }
            Self::NestedLeaf {
                root,
                index,
                path,
                op:
                    op @ (PredicateOperator::ArrayContains
                    | PredicateOperator::ArraysOverlap
                    | PredicateOperator::ArrayContainsAll),
                literals,
            } => {
                let [projected] = path.as_mut_slice() else {
                    return self;
                };
                let Some((position, parent)) = fields
                    .iter()
                    .enumerate()
                    .find(|(_, field)| field.id() == root.id())
                else {
                    return self;
                };
                if parent == root.as_ref() && position == *index {
                    return self;
                }
                let (DataType::Array(previous), Some(child)) =
                    (projected.data_type(), array_child(parent, projected.id()))
                else {
                    return self;
                };
                let from = previous.element_type();
                let Ok(to) = child.data_type().copy_with_nullable(true) else {
                    return self;
                };
                if from != &to && !literals.is_empty() {
                    if !preserves_equality(from, &to) {
                        return self;
                    }
                    let mut widened = Vec::with_capacity(literals.len());
                    for literal in literals.iter() {
                        let Some(converted) = widen_literal(literal, from, &to) else {
                            return self;
                        };
                        if !impossible_array_literal(literal, from) {
                            widened.push(converted);
                        }
                    }
                    if *op != PredicateOperator::ArraysOverlap && widened.len() != literals.len() {
                        // Keep the child reference and its coverage while
                        // preserving the original no-match membership result.
                        *op = PredicateOperator::ArraysOverlap;
                        widened.clear();
                    }
                    *literals = widened;
                }
                *index = position;
                **root = parent.clone();
                *projected = child
                    .clone()
                    .with_data_type(DataType::Array(ArrayType::new(to)));
            }
            _ => {}
        }
        self
    }
}

fn preserves_equality(from: &DataType, to: &DataType) -> bool {
    let integer = |ty: &DataType| {
        matches!(
            ty,
            DataType::TinyInt(_) | DataType::SmallInt(_) | DataType::Int(_) | DataType::BigInt(_)
        )
    };
    if from.equals_ignore_nullable(to) {
        return true;
    }
    if integer(from) && integer(to) {
        return supports_cast(from, to, false);
    }
    match (from, to) {
        (DataType::TinyInt(_) | DataType::SmallInt(_), DataType::Float(_))
        | (
            DataType::TinyInt(_) | DataType::SmallInt(_) | DataType::Int(_) | DataType::Float(_),
            DataType::Double(_),
        ) => true,
        (DataType::Decimal(from), DataType::Decimal(to)) => {
            to.scale() >= from.scale()
                && to.precision() - to.scale() >= from.precision() - from.scale()
        }
        (DataType::Char(from), DataType::VarChar(to)) => to.length() as usize >= from.length(),
        (DataType::VarChar(from), DataType::VarChar(to)) => to.length() >= from.length(),
        (DataType::Binary(from), DataType::VarBinary(to)) => to.length() as usize >= from.length(),
        (DataType::VarBinary(from), DataType::VarBinary(to)) => to.length() >= from.length(),
        (DataType::Timestamp(from), DataType::Timestamp(to)) => to.precision() >= from.precision(),
        (DataType::LocalZonedTimestamp(from), DataType::LocalZonedTimestamp(to)) => {
            to.precision() >= from.precision()
        }
        _ => false,
    }
}

fn widen_literal(value: &Datum, from: &DataType, to: &DataType) -> Option<Datum> {
    validate_datum_matches_type(value, from).ok()?;
    if matches!(
        value,
        Datum::Timestamp { nanos, .. } | Datum::LocalZonedTimestamp { nanos, .. }
            if !(0..1_000_000).contains(nanos)
    ) {
        return None;
    }
    let widened = match (value, to) {
        (Datum::TinyInt(value), DataType::SmallInt(_)) => Datum::SmallInt(i16::from(*value)),
        (Datum::TinyInt(value), DataType::Int(_)) => Datum::Int(i32::from(*value)),
        (Datum::SmallInt(value), DataType::Int(_)) => Datum::Int(i32::from(*value)),
        (Datum::TinyInt(value), DataType::BigInt(_)) => Datum::Long(i64::from(*value)),
        (Datum::SmallInt(value), DataType::BigInt(_)) => Datum::Long(i64::from(*value)),
        (Datum::Int(value), DataType::BigInt(_)) => Datum::Long(i64::from(*value)),
        (Datum::TinyInt(value), DataType::Float(_)) => Datum::Float(f32::from(*value)),
        (Datum::SmallInt(value), DataType::Float(_)) => Datum::Float(f32::from(*value)),
        (Datum::TinyInt(value), DataType::Double(_)) => Datum::Double(f64::from(*value)),
        (Datum::SmallInt(value), DataType::Double(_)) => Datum::Double(f64::from(*value)),
        (Datum::Int(value), DataType::Double(_)) => Datum::Double(f64::from(*value)),
        (Datum::Float(value), DataType::Double(_)) => Datum::Double(f64::from(*value)),
        _ => value.clone(),
    };
    validate_datum_matches_type(&widened, to).ok()?;
    Some(widened)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{DecimalType, PredicateBuilder, RowType};

    #[test]
    fn array_row_widening_keeps_previously_impossible_literals_from_matching() {
        let fields = |precision, scale| {
            [DataField::new(
                1,
                "items".into(),
                DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
                    DataField::new(
                        2,
                        "amount".into(),
                        DataType::Decimal(DecimalType::new(precision, scale).unwrap()),
                    ),
                ])))),
            )]
        };
        let old = fields(8, 2);
        let current = fields(9, 3);
        let builder = PredicateBuilder::new(&old);
        let child = builder.nested_field("items", &["amount"]).unwrap();
        let filter = builder
            .array_contains(
                &child,
                Datum::Decimal {
                    unscaled: 1001,
                    precision: 8,
                    scale: 3,
                },
            )
            .unwrap()
            .rebind_array_membership(&current);
        assert!(matches!(
            filter,
            Predicate::NestedLeaf { op: PredicateOperator::ArraysOverlap, literals, .. }
                if literals.is_empty()
        ));
    }
}
