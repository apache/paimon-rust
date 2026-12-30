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

use crate::spec::{DataField, DataType, Predicate, ROW_ID_FIELD_NAME};
use crate::table::{RowRange, Table};
use arrow_array::{Array, Int64Array};
use futures::{StreamExt, TryStreamExt};
use roaring::RoaringTreemap;
use std::collections::HashSet;

pub(super) async fn historical_ltz_fields(table: &Table, predicates: &[Predicate]) -> HashSet<i32> {
    if table.schema().id() == 0 {
        return HashSet::new();
    }
    let mut ids = HashSet::new();
    for predicate in predicates {
        collect_index_keys(predicate, table.schema().fields(), &mut ids);
    }
    historical_ltz_keys(table, ids).await
}

// The binary multivalue key identifies the child, not its ARRAY<ROW> parent.
// A sibling that is still LTZ must not mask a cast of this child.
fn collect_index_keys(predicate: &Predicate, fields: &[DataField], ids: &mut HashSet<i32>) {
    match predicate {
        Predicate::Leaf { column, .. } => {
            if let Some(id) = super::find_field_id_by_name(fields, column) {
                ids.insert(id);
            }
        }
        Predicate::NestedLeaf { path, .. } => {
            if let Some(child) = path.last() {
                ids.insert(child.id());
            }
        }
        Predicate::And(children) | Predicate::Or(children) => {
            for child in children {
                collect_index_keys(child, fields, ids);
            }
        }
        Predicate::Not(inner) => collect_index_keys(inner, fields, ids),
        Predicate::AlwaysTrue | Predicate::AlwaysFalse => {}
    }
}

fn index_fields(fields: &[DataField]) -> impl Iterator<Item = &DataField> {
    fields.iter().flat_map(|field| {
        let children = super::index_build::array_row::row_element(field)
            .into_iter()
            .flat_map(|row| row.fields());
        std::iter::once(field).chain(children)
    })
}

/// Row-ID indexes survive DE compaction. Active files alone cannot tell us
/// whether an index key was cast from an ORC LTZ column in another zone.
/// Follow stable field IDs through the cached schema history. Stop at field
/// creation, and retain candidates if part of the history is unavailable.
pub(super) async fn historical_ltz_keys(table: &Table, mut pending: HashSet<i32>) -> HashSet<i32> {
    let schema = table.schema();
    let mut affected = HashSet::new();
    let ltz = DataType::LocalZonedTimestamp(Default::default());
    pending.retain(|id| {
        index_fields(schema.fields())
            .find(|field| field.id() == *id)
            .is_some_and(|field| {
                // A primitive multivalue index stores elements under the
                // array's field ID. ARRAY<ROW> child IDs are already scalar.
                let key = match field.data_type() {
                    DataType::Array(array) => array.element_type(),
                    ty => ty,
                };
                !key.contains_ltz()
                    && crate::arrow::nested_evolution::supports_column_cast(&ltz, key)
            })
    });
    let manager = table.schema_manager();
    pending.retain(|id| {
        let Some(had_ltz) = manager.cached_ltz_history(schema.id(), *id) else {
            return true;
        };
        if had_ltz {
            affected.insert(*id);
        }
        false
    });
    if pending.is_empty() {
        return affected;
    }

    // Overlap cold reads, but consume versions newest first so a missing
    // schema before field creation cannot affect that field.
    const HISTORY_CONCURRENCY: usize = 8;
    let uncached = pending.clone();
    let mut history = futures::stream::iter((0..schema.id()).rev())
        .map(|version| manager.schema(version))
        .buffered(HISTORY_CONCURRENCY);
    while !pending.is_empty() {
        let Some(source) = history.next().await else {
            break;
        };
        let Ok(source) = source else {
            // A transient failure must not pin an inconclusive result.
            affected.extend(pending);
            return affected;
        };
        pending.retain(|id| {
            let Some(field) = index_fields(source.fields()).find(|field| field.id() == *id) else {
                return false;
            };
            if field.data_type().contains_ltz() {
                affected.insert(*id);
                return false;
            }
            true
        });
    }
    manager.cache_ltz_history(
        schema.id(),
        uncached.into_iter().map(|id| (id, affected.contains(&id))),
    );
    affected
}

pub(super) async fn needs_ltz_refinement(
    table: Option<&super::SnapshotRead>,
    filter: &Predicate,
) -> bool {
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
    table: &super::SnapshotRead,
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
