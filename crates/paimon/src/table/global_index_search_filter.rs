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

//! Exact row-ID filtering shared by global index searches.

use crate::spec::{DataType, Predicate, ROW_ID_FIELD_NAME};
use crate::table::{RowRange, Table};
use arrow_array::{Array, Int64Array};
use futures::TryStreamExt;
use roaring::RoaringTreemap;
use std::collections::HashSet;

/// Row-ID indexes survive DE compaction. Active files alone cannot tell us
/// whether an index key was cast from an ORC LTZ column in another zone.
/// Follow stable field IDs through the cached schema history. Stop at field
/// creation, and retain candidates if part of the history is unavailable.
pub(super) async fn historical_ltz_fields(table: &Table, predicates: &[Predicate]) -> HashSet<i32> {
    let schema = table.schema();
    let mut affected = HashSet::new();
    if schema.id() == 0 {
        return affected;
    }
    let ids = super::table_scan::scan_predicate_field_ids(predicates, schema.fields());
    let ltz = DataType::LocalZonedTimestamp(Default::default());
    let mut pending = schema
        .fields()
        .iter()
        .filter(|field| {
            ids.contains(&field.id())
                && !field.data_type().contains_ltz()
                && crate::arrow::nested_evolution::supports_column_cast(&ltz, field.data_type())
        })
        .map(|field| field.id())
        .collect::<HashSet<_>>();
    for version in (0..schema.id()).rev() {
        if pending.is_empty() {
            break;
        }
        let Ok(source) = table.schema_manager().schema(version).await else {
            affected.extend(pending);
            break;
        };
        pending.retain(|id| {
            let Some(field) = source.fields().iter().find(|field| field.id() == *id) else {
                return false;
            };
            if field.data_type().contains_ltz() {
                affected.insert(*id);
                return false;
            }
            true
        });
    }
    affected
}

pub(super) async fn needs_ltz_refinement(table: Option<&Table>, filter: &Predicate) -> bool {
    if filters_current_ltz(filter) {
        return true;
    }
    match table {
        Some(table) => !historical_ltz_fields(table, std::slice::from_ref(filter))
            .await
            .is_empty(),
        None => false,
    }
}

/// Row-ID indexes (including centroid sidecars) do not identify the ORC
/// reader zone used to materialize a key. Nullness is zone-independent.
fn filters_current_ltz(filter: &Predicate) -> bool {
    use crate::spec::PredicateOperator::{IsNotNull, IsNull};
    match filter {
        Predicate::Leaf { data_type, op, .. } => {
            !matches!(op, IsNull | IsNotNull) && data_type.contains_ltz()
        }
        Predicate::NestedLeaf { path, op, .. } => {
            !matches!(op, IsNull | IsNotNull)
                && path.last().is_some_and(|f| f.data_type().contains_ltz())
        }
        Predicate::And(children) | Predicate::Or(children) => {
            children.iter().any(filters_current_ltz)
        }
        Predicate::Not(child) => filters_current_ltz(child),
        Predicate::AlwaysTrue | Predicate::AlwaysFalse => false,
    }
}

pub(super) async fn matching_row_ids_for_filter(
    table: &Table,
    filter: &Predicate,
    ranges: Option<Vec<RowRange>>,
) -> crate::Result<RoaringTreemap> {
    let mut read_builder = table.new_read_builder();
    read_builder
        .with_projection(&[ROW_ID_FIELD_NAME])?
        .with_filter(filter.clone());
    if let Some(ranges) = ranges {
        read_builder.with_row_ranges(ranges);
    }
    let plan = read_builder.new_scan().plan().await?;
    let read = read_builder.new_read()?;
    let mut stream = read.to_arrow(plan.splits())?;
    let mut row_ids = RoaringTreemap::new();
    while let Some(batch) = stream.try_next().await? {
        let index =
            batch
                .schema()
                .index_of(ROW_ID_FIELD_NAME)
                .map_err(|_| crate::Error::DataInvalid {
                    message: format!("global index row filter read is missing {ROW_ID_FIELD_NAME}"),
                    source: None,
                })?;
        let values = batch
            .column(index)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!("global index row filter {ROW_ID_FIELD_NAME} column is not Int64"),
                source: None,
            })?;
        for row in 0..values.len() {
            if values.is_null(row) {
                return Err(crate::Error::DataInvalid {
                    message: format!("global index row filter produced a null {ROW_ID_FIELD_NAME}"),
                    source: None,
                });
            }
            let row_id = values.value(row);
            let row_id = u64::try_from(row_id).map_err(|_| crate::Error::DataInvalid {
                message: format!(
                    "global index row filter produced a negative {ROW_ID_FIELD_NAME}: {row_id}"
                ),
                source: None,
            })?;
            row_ids.insert(row_id);
        }
    }
    Ok(row_ids)
}
