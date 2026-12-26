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

//! Shared field declarations and native options for global-index maintenance and raw reads.

use crate::spec::{CoreOptions, DataField, TableSchema};
use crate::table::global_index_types::normalize_global_index_type;
use crate::table::{GlobalIndexBuildBuilder, Table};
use crate::Result;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};

pub(super) struct Definition {
    pub(super) column: String,
    pub(super) index_type: String,
    pub(super) options: HashMap<String, String>,
}

impl Definition {
    pub(super) fn builder<'a>(&self, table: &'a Table) -> GlobalIndexBuildBuilder<'a> {
        let mut builder = table.new_global_index_build_builder();
        builder
            .with_index_column(&self.column)
            .with_index_type(&self.index_type)
            .with_options(self.options.clone());
        builder
    }
}

/// Ownership is shared by maintenance and both table modes' read paths.
pub(super) fn declarations(schema: &TableSchema) -> Result<Vec<Definition>> {
    declarations_impl(schema.options(), Some(schema.fields()))
}

/// Read planning can encounter unresolved legacy schema properties. Ignore
/// blank/unmatched declarations, while still rejecting competing column owners.
pub(super) fn declarations_for_read(
    options: &HashMap<String, String>,
) -> Result<Vec<(String, String)>> {
    Ok(declarations_impl(options, None)?
        .into_iter()
        .map(|definition| (definition.column, definition.index_type))
        .collect())
}

fn declarations_impl(
    options: &HashMap<String, String>,
    fields: Option<&[DataField]>,
) -> Result<Vec<Definition>> {
    let strict = fields.is_some();
    let core = CoreOptions::new(options);
    for kind in core.global_index_types() {
        if strict && kind != "vector" && normalize_global_index_type(&kind).is_none() {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Unsupported global index type: {kind}"),
            });
        }
    }
    let mut result = Vec::new();
    let mut owners = HashSet::new();
    for family in [
        "btree",
        "bitmap",
        "multivalue",
        "fm",
        "rtree",
        "full-text",
        "vector",
    ] {
        let columns = if family == "vector" {
            core.vector_index_columns()
        } else {
            core.global_index_columns(family)
        };
        let mut unique = HashSet::new();
        for column in columns {
            if column.is_empty() && !strict {
                continue;
            }
            if column.is_empty() || !unique.insert(column.clone()) {
                return Err(crate::Error::ConfigInvalid { message: format!("global-index.{family}.index-columns (legacy pk-{family}.index.columns) contains an empty or duplicate column '{column}'") });
            }
            if !owners.insert(column.clone()) {
                return Err(crate::Error::ConfigInvalid { message: format!("Column '{column}' can own at most one primary-key index or automatically maintained global index") });
            }
            let (kind, resolved) = if let ("vector", Some(fields)) = (family, fields) {
                let default_metric = fields
                    .iter()
                    .find(|field| field.name() == column)
                    .is_none_or(|field| {
                        crate::vindex::multi_vector::embedding_type(field.data_type()).is_none()
                    });
                let resolved = core.vector_index_options(None, &column, default_metric)?;
                let kind = resolved
                    .index_type
                    .ok_or_else(|| crate::Error::ConfigInvalid {
                        message: format!(
                            "Vector index implementation is not configured for '{column}'"
                        ),
                    })?;
                let kind = normalize_global_index_type(&kind)
                    .filter(|kind| crate::vindex::is_vindex_index_type(kind))
                    .ok_or_else(|| crate::Error::ConfigInvalid {
                        message: format!("Unsupported vector index type for {column}: {kind}"),
                    })?;
                (kind, resolved.options)
            } else {
                (
                    family,
                    if strict {
                        core.global_index_options(family, &column)?
                    } else {
                        HashMap::new()
                    },
                )
            };
            result.push(Definition {
                column,
                index_type: kind.into(),
                options: resolved
                    .into_iter()
                    .filter(|(key, value)| options.get(key) != Some(value))
                    .collect(),
            });
        }
    }
    Ok(result)
}

pub(super) fn definitions(table: &Table) -> Result<Vec<Definition>> {
    let options = table.schema().options();
    let owners = declarations(table.schema())?
        .into_iter()
        .map(|definition| (definition.column.clone(), definition))
        .collect::<HashMap<_, _>>();
    for column in owners.keys() {
        if !table.schema().fields().iter().any(|f| f.name() == column) {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Global index contains unknown column '{column}'"),
            });
        }
    }
    let mut result = Vec::with_capacity(owners.len());
    for field in table.schema().fields() {
        let Some(definition) = owners.get(field.name()) else {
            continue;
        };
        let definition = Definition {
            column: field.name().into(),
            index_type: definition.index_type.clone(),
            options: definition.options.clone(),
        };
        let mut merged = options.clone();
        merged.extend(definition.options.clone());
        crate::table::universal_compaction::UniversalCompaction::from_options(
            &merged,
            "global-index.",
        )?;
        result.push(definition);
    }
    Ok(result)
}

/// Strict native adapters receive resolved overrides without unrelated table properties.
pub(super) fn field_index_options(
    table_options: &HashMap<String, String>,
    column: &str,
    _family: &str,
    index_type: &str,
) -> Result<HashMap<String, String>> {
    field_index_option_overrides(table_options, column, index_type, true)
}

fn field_index_option_overrides(
    table_options: &HashMap<String, String>,
    column: &str,
    index_type: &str,
    default_vector_metric: bool,
) -> Result<HashMap<String, String>> {
    let core = CoreOptions::new(table_options);
    let resolved = if crate::vector_index::is_vector_index_type(index_type) {
        core.vector_index_options(Some(index_type), column, default_vector_metric)?
            .options
    } else {
        core.global_index_options(index_type, column)?
    };
    Ok(resolved
        .into_iter()
        .filter(|(key, value)| table_options.get(key) != Some(value))
        .collect())
}

/// Native frontends can echo the entire effective schema in build options.
/// Unchanged schema entries keep table precedence and validation semantics;
/// a standalone procedure map retains the native parameter aliases.
pub(super) fn build_procedure_options<'a>(
    table: &HashMap<String, String>,
    user: &'a HashMap<String, String>,
) -> Cow<'a, HashMap<String, String>> {
    // Pinned worker tables add read selectors that are absent from the original
    // frontend map. These selectors do not identify a build option source.
    let mut schema_keys = table
        .keys()
        .filter(|key| !key.starts_with("scan.") && !key.starts_with("incremental-"))
        .peekable();
    if schema_keys.peek().is_none() || !schema_keys.all(|key| user.contains_key(key)) {
        return Cow::Borrowed(user);
    }
    Cow::Owned(
        user.iter()
            .filter(|(key, value)| table.get(*key) != Some(*value))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
    )
}

/// A procedure's declarations and JSON replace the corresponding schema source.
/// Flat procedure parameters keep their own precedence layer and cannot create
/// false conflicts with legacy JSON in the table source.
pub(super) fn build_table_options(
    table: &HashMap<String, String>,
    user: &HashMap<String, String>,
    column: &str,
) -> HashMap<String, String> {
    let mut effective = table.clone();
    effective.extend(
        user.iter()
            .filter(|(key, _)| build_definition_option(key, column))
            .map(|(key, value)| (key.clone(), value.clone())),
    );
    effective
}

fn build_definition_option(key: &str, column: &str) -> bool {
    key.strip_prefix(&format!("fields.{column}."))
        .is_some_and(|suffix| {
            suffix == "index-options"
                || suffix.ends_with(".index-options")
                || suffix.ends_with(".index.options")
                || matches!(
                    suffix,
                    "pk-vector.index.type" | "global-index.vector.index-type"
                )
        })
        || (key.starts_with("global-index.")
            && (key.ends_with(".index-columns") || key.ends_with(".index-column")))
        || (key.starts_with("pk-") && key.ends_with(".index.columns"))
}

/// Parse a procedure's original option map without treating table properties as
/// native vector parameters. Keep the original map in captured build plans.
pub(super) fn build_options(
    options: &HashMap<String, String>,
    column: &str,
    kind: &str,
) -> Result<HashMap<String, String>> {
    let core = CoreOptions::new(options);
    if crate::vector_index::is_vector_index_type(kind) {
        // Declarations establish defaults in the schema layer. A procedure
        // without a metric must not replace an existing table metric with IP.
        let mut resolved = core.vector_index_options(Some(kind), column, false)?;
        // The shared result also retains the former Rust family's metric
        // priority. Apply it to explicit metric parameters without injecting
        // an unspecified procedure metric.
        for key in [
            format!("{kind}.metric"),
            format!("{kind}.distance.metric"),
            format!("fields.{column}.metric"),
            format!("fields.{column}.distance.metric"),
        ] {
            if let Some(metric) = resolved.options.get_mut(&key) {
                *metric = resolved.metric.clone();
            }
        }
        Ok(resolved.options)
    } else {
        core.global_index_options(kind, column)
    }
}

pub(super) fn declares_column(
    options: &HashMap<String, String>,
    column: &str,
    family: &str,
) -> bool {
    let core = CoreOptions::new(options);
    let columns = if family == "vector" {
        core.vector_index_columns()
    } else {
        core.global_index_columns(family)
    };
    columns.iter().any(|c| c == column)
}

pub(super) fn declared_options(
    options: &HashMap<String, String>,
    column: &str,
    family: &str,
    index_type: &str,
    default_vector_metric: bool,
) -> Result<HashMap<String, String>> {
    let prefixes = [
        format!("fields.{column}.global-index.{family}."),
        format!("fields.{column}.pk-{family}."),
    ];
    if declares_column(options, column, family)
        || crate::vector_index::factory(index_type).is_some()
        || options.contains_key(&format!("fields.{column}.index-options"))
        || options
            .keys()
            .any(|key| prefixes.iter().any(|prefix| key.starts_with(prefix)))
    {
        field_index_option_overrides(options, column, index_type, default_vector_metric)
    } else {
        Ok(HashMap::new())
    }
}
