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

//! Check scalar index key types against the build schema.

use super::global_index_types::{
    normalize_queryable_global_index_type, sorted_index_key, sparse_sorted_runs,
    BITMAP_GLOBAL_INDEX_TYPE, MULTIVALUE_GLOBAL_INDEX_TYPE,
};
use crate::spec::{
    DataEvolutionIndexSourceMeta, DataField, DataType, IndexFileMeta, IndexManifestEntry,
    Predicate, PredicateOperator, TableSchema,
};
use crate::table::Table;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const UNKNOWN_SCHEMA_ID: i64 = DataEvolutionIndexSourceMeta::UNKNOWN_SCHEMA_ID;

enum BitmapLookup {
    VerifyBuildSchema,
    IncompatiblePredicate,
}

fn requires_bitmap_key_order(op: PredicateOperator) -> bool {
    use PredicateOperator::*;
    matches!(
        op,
        Eq | NotEq
            | In
            | NotIn
            | Lt
            | LtEq
            | Gt
            | GtEq
            | Between
            | NotBetween
            | ArrayContains
            | ArraysOverlap
            | ArrayContainsAll
    )
}

/// One query or build shares its source schema loads and per-field checks.
pub(super) struct GlobalIndexSchema<'a> {
    table: &'a Table,
    data_evolution_enabled: bool,
    row_tracked_append: bool,
    source_schemas: HashMap<i64, Option<Arc<TableSchema>>>,
    field_compatibility: HashMap<(i64, i32), bool>,
    bitmap_lookup_fields: HashMap<i32, BitmapLookup>,
}

impl<'a> GlobalIndexSchema<'a> {
    pub(super) fn new(table: &'a Table) -> Self {
        let schema = table.schema();
        let options = schema.core_options();
        let data_evolution_enabled = options.data_evolution_enabled();
        let row_tracked_append = !data_evolution_enabled
            && schema.primary_keys().is_empty()
            && options.row_tracking_enabled();
        Self {
            table,
            data_evolution_enabled,
            row_tracked_append,
            source_schemas: HashMap::new(),
            field_compatibility: HashMap::new(),
            bitmap_lookup_fields: HashMap::new(),
        }
    }

    pub(super) fn require_bitmap_schema(&mut self, field_id: i32) {
        self.bitmap_lookup_fields
            .entry(field_id)
            .or_insert(BitmapLookup::VerifyBuildSchema);
    }

    fn check_bitmap_predicate(&mut self, field: &DataField, data_type: &DataType) {
        // A reused predicate can carry a comparator from another schema. A
        // mismatch in any branch disqualifies this field for the whole query.
        if field.data_type().equals_ignore_nullable(data_type) {
            self.require_bitmap_schema(field.id());
        } else {
            self.bitmap_lookup_fields
                .insert(field.id(), BitmapLookup::IncompatiblePredicate);
        }
    }

    fn collect_bitmap_lookup_fields(&mut self, predicate: &Predicate) {
        let fields = self.table.schema().fields();
        match predicate {
            Predicate::Leaf {
                column,
                data_type,
                op,
                ..
            } if requires_bitmap_key_order(*op) => {
                if let Some(field) = fields.iter().find(|field| field.name() == column) {
                    self.check_bitmap_predicate(field, data_type);
                }
            }
            Predicate::NestedLeaf { root, op, .. } if requires_bitmap_key_order(*op) => {
                if let Some(field) = fields.iter().find(|field| field.id() == root.id()) {
                    self.check_bitmap_predicate(field, root.data_type());
                }
            }
            Predicate::And(children) | Predicate::Or(children) => {
                for child in children {
                    self.collect_bitmap_lookup_fields(child);
                }
            }
            Predicate::Not(child) => self.collect_bitmap_lookup_fields(child),
            _ => {}
        }
    }

    pub(super) async fn filter_entries(
        mut self,
        entries: Vec<IndexManifestEntry>,
        predicates: &[Predicate],
    ) -> Vec<IndexManifestEntry> {
        for predicate in predicates {
            self.collect_bitmap_lookup_fields(predicate);
        }
        // A sorted shard can span multiple files split by key. A surviving
        // piece alone cannot establish coverage of the shared row range.
        let mut excluded_runs = HashSet::new();
        let mut compatible = Vec::with_capacity(entries.len());
        for entry in entries {
            if self.compatible(&entry.index_file).await {
                compatible.push(entry);
            } else if let Some(key) = sorted_index_key(&entry) {
                excluded_runs.insert(key);
            }
        }
        // Spark may omit rows masked by deletion vectors. If the reader
        // disables those masks, let the data scan cover the whole run.
        let options = self.table.schema().core_options();
        if self.data_evolution_enabled && !options.deletion_vectors_enabled() {
            excluded_runs.extend(sparse_sorted_runs(compatible.iter()));
        }
        if !excluded_runs.is_empty() {
            compatible.retain(|entry| {
                !sorted_index_key(entry).is_some_and(|key| excluded_runs.contains(&key))
            });
        }
        compatible
    }

    pub(super) async fn compatible(&mut self, file: &IndexFileMeta) -> bool {
        let Some(kind) = normalize_queryable_global_index_type(&file.index_type) else {
            return true;
        };
        let Some(meta) = &file.global_index_meta else {
            // The scanner reports missing index metadata.
            return true;
        };
        let lookup = match kind {
            BITMAP_GLOBAL_INDEX_TYPE | MULTIVALUE_GLOBAL_INDEX_TYPE => {
                self.bitmap_lookup_fields.get(&meta.index_field_id)
            }
            _ => None,
        };
        if matches!(lookup, Some(BitmapLookup::IncompatiblePredicate)) {
            return false;
        }
        // Row-tracked append tables and DE share the same Bitmap writer.
        // PK indexes have their own source-file type checks in pk_sorted_index_scan.
        let append_lookup = self.row_tracked_append && lookup.is_some();
        if !self.data_evolution_enabled && !append_lookup {
            return true;
        }
        let read_schema = self.table.schema();
        let source_schema_id = match meta.source_meta.as_deref() {
            Some(bytes) if DataEvolutionIndexSourceMeta::is_data_evolution_meta(Some(bytes)) => {
                match DataEvolutionIndexSourceMeta::deserialize(bytes) {
                    Ok(source) => source.source_schema_id(),
                    Err(_) => return false,
                }
            }
            _ => UNKNOWN_SCHEMA_ID,
        };
        // Old keys can decode successfully in a different order. Exclude only
        // unverified shards before using file bounds or computing coverage.
        if source_schema_id == UNKNOWN_SCHEMA_ID && lookup.is_some() {
            return false;
        }
        // A child ID alone cannot establish the encoding of a key after type evolution.
        if source_schema_id == UNKNOWN_SCHEMA_ID
            && super::global_index_scanner::is_array_row_multivalue(file, read_schema.fields())
        {
            return false;
        }
        let source_fields =
            if source_schema_id == UNKNOWN_SCHEMA_ID || source_schema_id == read_schema.id() {
                None
            } else {
                if let Entry::Vacant(entry) = self.source_schemas.entry(source_schema_id) {
                    entry.insert(
                        self.table
                            .schema_manager()
                            .schema(source_schema_id)
                            .await
                            .ok()
                            .filter(|schema| schema.id() == source_schema_id),
                    );
                }
                let Some(schema) = &self.source_schemas[&source_schema_id] else {
                    return false;
                };
                Some(schema.fields())
            };
        std::iter::once(meta.index_field_id)
            .chain(meta.extra_field_ids.iter().flatten().copied())
            .all(|field_id| {
                *self
                    .field_compatibility
                    .entry((source_schema_id, field_id))
                    .or_insert_with(|| {
                        let Some(field) = read_schema.fields().iter().find(|f| f.id() == field_id)
                        else {
                            return false;
                        };
                        source_fields.is_none_or(|fields| {
                            fields.iter().any(|source| {
                                source.id() == field_id
                                    && source.data_type().equals_ignore_nullable(field.data_type())
                            })
                        })
                    })
            })
    }
}
