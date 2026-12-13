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

use std::collections::{HashMap, HashSet};

use super::partial_update::{
    PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP_OPTION, SEQUENCE_GROUP_SORT_ORDER_SUFFIX,
};
use crate::spec::core_options::IGNORE_DELETE_FALLBACK_KEYS;
use crate::spec::{CoreOptions, DataField, DataType, TableSchema, VarCharType};

const MERGE_ENGINE_OPTION: &str = "merge-engine";
const AGGREGATION_ENGINE: &str = "aggregation";
const IGNORE_DELETE_SUFFIX: &str = ".ignore-delete";
const AGGREGATION_REMOVE_RECORD_ON_DELETE_OPTION: &str = "aggregation.remove-record-on-delete";
const FIELDS_DEFAULT_AGG_FUNCTION_OPTION: &str = "fields.default-aggregate-function";
const FIELDS_PREFIX: &str = "fields.";
const AGG_FUNCTION_SUFFIX: &str = ".aggregate-function";
const LIST_AGG_DELIMITER_SUFFIX: &str = ".list-agg-delimiter";
const IGNORE_RETRACT_SUFFIX: &str = ".ignore-retract";
const DISTINCT_SUFFIX: &str = ".distinct";
const SEQUENCE_GROUP_SUFFIX: &str = ".sequence-group";
const NESTED_KEY_SUFFIX: &str = ".nested-key";
const NESTED_SEQUENCE_FIELD_SUFFIX: &str = ".nested-sequence-field";
const NESTED_KEY_NULL_STRATEGY_SUFFIX: &str = ".nested-key-null-strategy";
const COUNT_LIMIT_SUFFIX: &str = ".count-limit";
const MAP_STORAGE_LAYOUT_SUFFIX: &str = ".map.storage-layout";
const MAP_SHARED_SHREDDING_MAX_COLUMNS_SUFFIX: &str = ".map.shared-shredding.max-columns";
const MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY_SUFFIX: &str =
    ".map.shared-shredding.column-placement-policy";

/// Aggregation merge mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AggregationMode {
    Basic,
}

/// Aggregation-merge-engine option inspection and validation.
///
/// Supports Java's per-field aggregate functions and their field options,
/// including retracts and `aggregation.remove-record-on-delete`. Sequence
/// groups belong to partial update and are rejected for this engine.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AggregationConfig<'a> {
    options: &'a HashMap<String, String>,
}

impl<'a> AggregationConfig<'a> {
    pub(crate) fn new(options: &'a HashMap<String, String>) -> Self {
        Self { options }
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.options
            .get(MERGE_ENGINE_OPTION)
            .is_some_and(|value| value.eq_ignore_ascii_case(AGGREGATION_ENGINE))
    }

    pub(crate) fn remove_record_on_delete(&self) -> bool {
        self.options
            .get(AGGREGATION_REMOVE_RECORD_ON_DELETE_OPTION)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    }

    /// Validate options at CREATE TABLE time, using the schema's fields and
    /// primary keys to reject typo'd column names, unknown aggregate
    /// functions, and function/type pairs that the runtime would refuse.
    ///
    /// Java upstream rejects unknown columns and unknown function names in
    /// `SchemaValidation.validateFieldsPrefix` + `validateMergeFunctionFactory`;
    /// the function/type compatibility check is stricter than Java, which
    /// defers it to `FieldAggregatorFactory#create` at runtime.  Catching all
    /// three at CREATE TABLE keeps invalid metadata from being persisted.
    pub(crate) fn validate_create_mode(
        &self,
        primary_keys: &[String],
        fields: &[DataField],
    ) -> crate::Result<Option<AggregationMode>> {
        let mode = match self.validated_mode(!primary_keys.is_empty()) {
            Ok(mode) => mode,
            Err(unsupported_options) => {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "merge-engine=aggregation has unsupported options: {}",
                        unsupported_options.join(", ")
                    ),
                });
            }
        };
        if mode.is_some() {
            self.validate_field_scoped_options(fields, primary_keys)?;
        }
        Ok(mode)
    }

    /// Validate options at read/write runtime.
    pub(crate) fn validate_runtime_mode(
        &self,
        has_primary_keys: bool,
        table_name: &str,
    ) -> crate::Result<Option<AggregationMode>> {
        match self.validated_mode(has_primary_keys) {
            Ok(mode) => Ok(mode),
            Err(unsupported_options) => Err(crate::Error::Unsupported {
                message: format!(
                    "Table '{table_name}' uses merge-engine=aggregation options not supported by this build: {}",
                    unsupported_options.join(", ")
                ),
            }),
        }
    }

    fn validated_mode(
        &self,
        has_primary_keys: bool,
    ) -> std::result::Result<Option<AggregationMode>, Vec<String>> {
        if !has_primary_keys || !self.is_enabled() {
            return Ok(None);
        }

        let unsupported_options = self.unsupported_option_keys();
        if !unsupported_options.is_empty() {
            return Err(unsupported_options);
        }

        Ok(Some(AggregationMode::Basic))
    }

    fn unsupported_option_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self
            .options
            .keys()
            .filter(|key| is_unsupported_aggregation_option(key))
            .cloned()
            .collect();
        keys.sort();
        keys
    }

    /// Per-field aggregate function configured via `fields.<col>.aggregate-function`.
    pub(crate) fn agg_function_for_field(&self, field_name: &str) -> Option<&str> {
        let key = format!("{FIELDS_PREFIX}{field_name}{AGG_FUNCTION_SUFFIX}");
        self.options.get(&key).map(String::as_str)
    }

    /// Default aggregate function from `fields.default-aggregate-function`.
    pub(crate) fn default_agg_function(&self) -> Option<&str> {
        self.options
            .get(FIELDS_DEFAULT_AGG_FUNCTION_OPTION)
            .map(String::as_str)
    }

    /// Schema-aware checks run by [`validate_create_mode`] once the engine is
    /// confirmed active.  For every `fields.<col>.<known-suffix>` key
    /// (currently `aggregate-function` and `list-agg-delimiter`):
    /// * the `<col>` segment must name an existing schema field; this catches
    ///   typo'd column names that would otherwise silently fall back to the
    ///   default function / default delimiter at read time.
    ///
    /// For `aggregate-function` keys additionally:
    /// * the function name must be one of the supported aggregators
    /// * the field must not be listed in `sequence.field` — Java rejects
    ///   aggregation definitions on sequence fields during schema validation.
    /// * the function must accept the field's declared data type — except for
    ///   primary-key columns (no aggregator; copied through), where the
    ///   configured function is ignored by the merge function's priority
    ///   order (Java `AggregateMergeFunction#getAggFuncName`), so only the
    ///   function name is validated.
    ///
    /// `fields.default-aggregate-function` only has its name validated;
    /// per-column type compatibility for the default is deferred to runtime
    /// because the default applies broadly across columns.
    fn validate_field_scoped_options(
        &self,
        fields: &[DataField],
        primary_keys: &[String],
    ) -> crate::Result<()> {
        for (key, value) in self.options {
            let Some((col, kind)) = parse_field_scoped_option_key(key) else {
                continue;
            };
            let Some(field) = fields.iter().find(|f| f.name() == col) else {
                let mut available: Vec<&str> = fields.iter().map(DataField::name).collect();
                available.sort();
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Aggregation field '{col}' referenced by '{key}' is not declared in \
                         the table schema; available columns: [{}]",
                        available.join(", ")
                    ),
                });
            };
            if matches!(kind, FieldScopedOptionKind::AggregateFunction) {
                if primary_keys.iter().any(|pk| pk == col) {
                    if !is_known_aggregator_name(value) {
                        return Err(crate::Error::ConfigInvalid {
                            message: format!(
                                "Unknown aggregate function '{value}' for field '{col}'; \
                                 {SUPPORTED_AGGREGATOR_NAMES_HINT}"
                            ),
                        });
                    }
                    continue;
                }

                validate_aggregator_for_type(value, col, field.data_type())?;
            }
        }

        if let Some(default) = self
            .options
            .get(FIELDS_DEFAULT_AGG_FUNCTION_OPTION)
            .map(String::as_str)
        {
            if !is_known_aggregator_name(default) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Unknown aggregate function '{default}' configured via \
                         '{FIELDS_DEFAULT_AGG_FUNCTION_OPTION}'; {SUPPORTED_AGGREGATOR_NAMES_HINT}"
                    ),
                });
            }
        }

        Ok(())
    }
}

/// Field-scoped option suffixes that schema-aware validation recognizes.
/// Each variant maps to a single `fields.<col>.<suffix>` key shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FieldScopedOptionKind {
    AggregateFunction,
    ListAggDelimiter,
    Distinct,
    NestedKey,
    NestedSequenceField,
    NestedKeyNullStrategy,
    CountLimit,
    IgnoreRetract,
}

/// Parse the `<col>` segment and option kind out of a
/// `fields.<col>.<known-suffix>` key, or return `None` if `key` doesn't
/// match any known field-scoped option suffix.
fn parse_field_scoped_option_key(key: &str) -> Option<(&str, FieldScopedOptionKind)> {
    let inner = key.strip_prefix(FIELDS_PREFIX)?;
    for (suffix, kind) in [
        (
            AGG_FUNCTION_SUFFIX,
            FieldScopedOptionKind::AggregateFunction,
        ),
        (
            LIST_AGG_DELIMITER_SUFFIX,
            FieldScopedOptionKind::ListAggDelimiter,
        ),
        (DISTINCT_SUFFIX, FieldScopedOptionKind::Distinct),
        (NESTED_KEY_SUFFIX, FieldScopedOptionKind::NestedKey),
        (
            NESTED_SEQUENCE_FIELD_SUFFIX,
            FieldScopedOptionKind::NestedSequenceField,
        ),
        (
            NESTED_KEY_NULL_STRATEGY_SUFFIX,
            FieldScopedOptionKind::NestedKeyNullStrategy,
        ),
        (COUNT_LIMIT_SUFFIX, FieldScopedOptionKind::CountLimit),
        (IGNORE_RETRACT_SUFFIX, FieldScopedOptionKind::IgnoreRetract),
    ] {
        if let Some(col) = inner.strip_suffix(suffix) {
            if col.is_empty() {
                // `fields..<suffix>` is malformed; treat as "no match" so the
                // caller surfaces a typo-style error elsewhere.
                continue;
            }
            return Some((col, kind));
        }
    }
    None
}

/// Field-scoped option suffixes whose key names a single column
/// (`fields.<col>.<suffix>`) while the value carries no column names, so the
/// column rename/drop path can keep them in sync with the schema by rewriting
/// the key only.  Mirrors case 2 of Java
/// `SchemaManager.applyRenameColumnsToOptions` (Java's case-2 list; the
/// aggregation/partial-update engines do not accept every entry at create
/// time, but the keys can still arrive in Java-written metadata).
const FIELD_SCOPED_RENAMEABLE_SUFFIXES: [&str; 7] = [
    AGG_FUNCTION_SUFFIX,
    IGNORE_RETRACT_SUFFIX,
    DISTINCT_SUFFIX,
    LIST_AGG_DELIMITER_SUFFIX,
    MAP_STORAGE_LAYOUT_SUFFIX,
    MAP_SHARED_SHREDDING_MAX_COLUMNS_SUFFIX,
    MAP_SHARED_SHREDDING_COLUMN_PLACEMENT_POLICY_SUFFIX,
];

/// Field-scoped option suffixes where BOTH the key's comma-separated field
/// list and the value may name columns (`fields.<col,col,...>.<suffix>`).
/// Mirrors case 3 of Java `SchemaManager.applyRenameColumnsToOptions`.
const FIELD_SCOPED_FIELD_LIST_SUFFIXES: [&str; 2] = [SEQUENCE_GROUP_SUFFIX, NESTED_KEY_SUFFIX];

/// Rename a column inside field-scoped option keys (and, for field-list
/// options, values), mirroring Java `SchemaManager.applyRenameColumnsToOptions`:
///
/// - case 2: `fields.<old>.<suffix>` -> `fields.<new>.<suffix>`, value kept
/// - case 3 (`sequence-group`, `nested-key`): rename column references in the key and value;
///   active sequence groups also recognize spacing around list entries
/// - `sequence-group.sort-order`: rename the key's field list only
pub(crate) fn rename_field_scoped_options(
    options: &mut HashMap<String, String>,
    old: &str,
    new: &str,
    sequence_group_fields: Option<&[DataField]>,
    groups: &mut HashMap<String, SequenceGroupOption>,
) -> crate::Result<()> {
    if old == new {
        return Ok(());
    }
    for suffix in FIELD_SCOPED_RENAMEABLE_SUFFIXES {
        let old_key = format!("{FIELDS_PREFIX}{old}{suffix}");
        if let Some(value) = options.remove(&old_key) {
            options.insert(format!("{FIELDS_PREFIX}{new}{suffix}"), value);
        }
    }

    // Collect first: mutating the map while iterating it is not allowed, and
    // options that don't reference `old` must stay untouched.
    let mut rewritten = Vec::new();
    for (key, value) in options.iter() {
        let (new_key, new_value) = if let Some(group) = groups.get_mut(key) {
            group.rename(key, value, old, new, sequence_group_fields)?
        } else {
            let Some(suffix) = FIELD_SCOPED_FIELD_LIST_SUFFIXES
                .iter()
                .chain(std::iter::once(&SEQUENCE_GROUP_SORT_ORDER_SUFFIX))
                .find(|suffix| key.starts_with(FIELDS_PREFIX) && key.ends_with(**suffix))
            else {
                continue;
            };
            let key_fields = &key[FIELDS_PREFIX.len()..key.len() - suffix.len()];
            let key_fields = rename_in_field_list(key_fields, old, new);
            let new_value = if *suffix == SEQUENCE_GROUP_SORT_ORDER_SUFFIX {
                value.clone()
            } else {
                rename_in_field_list(value, old, new)
            };
            (format!("{FIELDS_PREFIX}{key_fields}{suffix}"), new_value)
        };
        if new_key != *key || new_value != *value {
            rewritten.push((key.clone(), new_key, new_value));
        }
    }
    for (old_key, new_key, new_value) in rewritten {
        options.remove(&old_key);
        if sequence_group_fields.is_some()
            && groups.contains_key(&old_key)
            && options.contains_key(&new_key)
        {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Cannot rename '{old}' to '{new}': option '{new_key}' already exists"
                ),
            });
        }
        if let Some(group) = groups.remove(&old_key) {
            groups.insert(new_key.clone(), group);
        }
        options.insert(new_key, new_value);
    }
    Ok(())
}

fn sequence_group_key_fields(key: &str) -> Option<&str> {
    key.strip_prefix(FIELDS_PREFIX)?
        .strip_suffix(SEQUENCE_GROUP_SUFFIX)
}

/// Keep members separate until publication: a temporary column name in an
/// atomic ALTER may itself contain whitespace or a comma.
struct GroupMember {
    name: String,
    field_id: Option<i32>,
    renamed: bool,
}

impl GroupMember {
    fn needs_final_name(&self) -> bool {
        self.renamed
            && (self.name.is_empty() || self.name.trim() != self.name || self.name.contains(','))
    }
}

pub(super) fn field_ids(fields: &[DataField]) -> HashMap<&str, i32> {
    fields.iter().map(|f| (f.name(), f.id())).collect()
}

fn resolve_member(name: &str, fields: &HashMap<&str, i32>) -> Option<i32> {
    // Rust trims list entries. Java-written metadata may only have the literal field.
    fields
        .get(name.trim())
        .or_else(|| fields.get(name))
        .copied()
}

fn bind_members(list: &str, fields: &HashMap<&str, i32>) -> Vec<GroupMember> {
    list.split(',')
        .map(|name| GroupMember {
            name: name.to_owned(),
            field_id: resolve_member(name, fields),
            renamed: false,
        })
        .collect()
}

pub(crate) struct SequenceGroupOption {
    original_key: String,
    // A fixed option key (the delete selector) has no ordering fields in its key.
    suffix: Option<&'static str>,
    ordering: Vec<GroupMember>,
    value_fields: Vec<GroupMember>,
}

impl SequenceGroupOption {
    pub(super) fn set(
        groups: &mut HashMap<String, Self>,
        key: &str,
        value: &str,
        previous: Option<&str>,
        fields: &HashMap<&str, i32>,
    ) {
        let scope = key.strip_prefix(FIELDS_PREFIX).and_then(|inner| {
            [SEQUENCE_GROUP_SUFFIX, SEQUENCE_GROUP_SORT_ORDER_SUFFIX]
                .into_iter()
                .find_map(|suffix| inner.strip_suffix(suffix).map(|list| (list, suffix)))
        });
        if scope.is_none() && key != PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP_OPTION {
            return;
        }

        let group = groups.entry(key.to_owned()).or_insert_with(|| Self {
            original_key: key.to_owned(),
            suffix: scope.map(|(_, suffix)| suffix),
            ordering: Vec::new(),
            value_fields: Vec::new(),
        });
        // A restored option takes its bindings from this SET, while its old
        // published key still determines the original retraction order.
        if previous.is_none() {
            if let Some((list, _)) = scope {
                group.ordering = bind_members(list, fields);
            }
        }
        // SET parses its own CSV list, even if a temporary name such as "x,y"
        // serializes exactly like the two newly configured members.
        if group.suffix != Some(SEQUENCE_GROUP_SORT_ORDER_SUFFIX)
            && (previous != Some(value)
                || group.value_fields.iter().any(GroupMember::needs_final_name))
        {
            group.value_fields = bind_members(value, fields);
        }
    }

    fn rename(
        &mut self,
        key: &str,
        value: &str,
        old: &str,
        new: &str,
        fields: Option<&[DataField]>,
    ) -> crate::Result<(String, String)> {
        if self.suffix.is_none() && fields.is_none() {
            return Ok((key.to_owned(), value.to_owned()));
        }
        for member in self.ordering.iter_mut().chain(&mut self.value_fields) {
            let raw = member.name.as_str();
            let trimmed = raw.trim();
            let match_trimmed = fields.is_some() && !member.renamed;
            if raw != old && (!match_trimmed || trimmed != old) {
                continue;
            }
            let other = if old == raw { trimmed } else { raw };
            if !member.renamed
                && other != old
                && fields.is_some_and(|fs| fs.iter().any(|f| f.name() == other))
            {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("Cannot rename '{old}': ambiguous entry '{raw}' in '{key}' matches both '{raw}' and '{trimmed}'"),
                });
            }
            // A SET can refer to a column added later in this batch.
            if member.field_id.is_none() {
                member.field_id = fields
                    .and_then(|fs| fs.iter().find(|f| f.name() == old))
                    .map(DataField::id);
            }
            member.name = new.to_owned();
            member.renamed = true;
        }
        let join = |members: &[GroupMember]| {
            members
                .iter()
                .map(|m| m.name.as_str())
                .collect::<Vec<_>>()
                .join(",")
        };
        let new_key = match self.suffix {
            Some(suffix) => format!("{FIELDS_PREFIX}{}{suffix}", join(&self.ordering)),
            None => key.to_owned(),
        };
        let new_value = if self.value_fields.is_empty() {
            value.to_owned()
        } else {
            join(&self.value_fields)
        };
        Ok((new_key, new_value))
    }
}

/// Compare the two published schemas. An intermediate rename in a batch need
/// not preserve the order of groups if the final rename restores it.
pub(super) fn validate_sequence_group_renames(
    before: &TableSchema,
    after: &TableSchema,
    groups: &HashMap<String, SequenceGroupOption>,
    renamed_ids: &HashSet<i32>,
) -> crate::Result<()> {
    if renamed_ids.is_empty()
        || groups.is_empty()
        || !super::PartialUpdateConfig::new(after.options()).is_enabled()
    {
        return Ok(());
    }
    let before_ids = field_ids(before.fields());
    let after_ids = field_ids(after.fields());
    let check_retracts = super::PartialUpdateConfig::new(before.options()).is_enabled()
        && !after.core_options().ignore_delete();
    let mut ordering = Vec::new();
    let mut protected = HashMap::new();
    for (key, group) in groups {
        if !after.options().contains_key(key) {
            continue;
        }
        for member in group.ordering.iter().chain(&group.value_fields) {
            let name = member.name.as_str();
            if member.needs_final_name() {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Cannot represent column '{name}' in sequence-group option '{key}'"
                    ),
                });
            }
            if let (Some(expected), Some(actual)) =
                (member.field_id, resolve_member(name, &after_ids))
            {
                if expected != actual
                    && (renamed_ids.contains(&expected) || renamed_ids.contains(&actual))
                {
                    return Err(crate::Error::ConfigInvalid { message: format!(
                        "Cannot rename: a member of sequence-group option '{key}' would change field ID from {expected} to {actual}"
                    )});
                }
            }
        }
        if !check_retracts {
            continue;
        }
        let old_key = group.original_key.as_str();
        let Some(old_ordering) = sequence_group_key_fields(old_key) else {
            continue;
        };
        let Some(old_value) = before.options().get(old_key) else {
            continue;
        };
        let key_pair = (old_key, key.as_str());
        for (is_ordering, old_list, members) in [
            (true, old_ordering, &group.ordering),
            (false, old_value.as_str(), &group.value_fields),
        ] {
            let existing: HashSet<_> = old_list
                .split(',')
                .filter_map(|s| resolve_member(s, &before_ids))
                .collect();
            for id in members
                .iter()
                .filter_map(|m| resolve_member(&m.name, &after_ids))
                .filter(|id| existing.contains(id))
            {
                if is_ordering {
                    ordering.push((id, key_pair));
                } else {
                    protected.insert(id, key_pair);
                }
            }
        }
    }
    // On a retract, the ordering group sets the shared field and its protecting
    // group clears it. The reader visits groups in raw option-key order.
    for (id, (old_order, new_order)) in ordering {
        let Some(&(old_protect, new_protect)) = protected.get(&id) else {
            continue;
        };
        if old_order.cmp(old_protect) != new_order.cmp(new_protect) {
            return Err(crate::Error::ConfigInvalid { message: format!(
                "Cannot rename: sequence-group retraction order would change for '{new_order}' and '{new_protect}'"
            )});
        }
    }
    Ok(())
}

/// Rename exact matches of `old` inside a comma-separated field list,
/// preserving order and any entries that don't match.
fn rename_in_field_list(list: &str, old: &str, new: &str) -> String {
    list.split(',')
        .map(|field| if field == old { new } else { field })
        .collect::<Vec<_>>()
        .join(",")
}

/// Remove a dropped column's field-scoped aggregation option keys so no
/// orphaned `fields.<col>.*` options remain after the column is gone.
pub(crate) fn remove_field_scoped_options(options: &mut HashMap<String, String>, col: &str) {
    for suffix in FIELD_SCOPED_RENAMEABLE_SUFFIXES {
        options.remove(&format!("{FIELDS_PREFIX}{col}{suffix}"));
    }
}

const SUPPORTED_AGGREGATOR_NAMES_HINT: &str = "supported: sum, product, min, max, last_value, \
    first_value, last_non_null_value, first_non_null_value, bool_and, bool_or, listagg, collect, merge_map, merge_map_with_keytime, nested_update, nested_partial_update, rbm32, rbm64, hll_sketch, theta_sketch, primary-key";

/// Java keeps `first_not_null_value` registered as an SPI alias of
/// `first_non_null_value`: `FieldFirstNonNullValueAggLegacyFactory` is listed in
/// `paimon-core/src/main/resources/META-INF/services/org.apache.paimon.factories.Factory`
/// next to the canonical factory, and both build the same
/// `FieldFirstNonNullValueAgg`. The alias survives from the switch-case to SPI
/// refactor and is deliberately undocumented, so a Java-written schema can carry
/// it even though nothing suggests it — which is why it is resolved here but
/// stays out of [`SUPPORTED_AGGREGATOR_NAMES_HINT`].
///
/// Matching is exact: Java's `FactoryUtil#discoverFactory` selects a factory
/// with `identifier().equals(identifier)`, so neither case nor `-`/`_` is
/// normalised.
pub(crate) fn canonical_aggregator_name(name: &str) -> &str {
    match name {
        "first_not_null_value" => "first_non_null_value",
        other => other,
    }
}

/// Whether `name` matches one of the basic-mode aggregator identifiers.  Must
/// stay in sync with the `match` arms in
/// `crate::table::aggregator::new_aggregator`.  Both resolve the name through
/// [`canonical_aggregator_name`] first; `tests::validation_table_matches_constructors`
/// guards the type table below rather than this predicate.
pub(crate) fn is_known_aggregator_name(name: &str) -> bool {
    matches!(
        canonical_aggregator_name(name),
        "sum"
            | "product"
            | "min"
            | "max"
            | "last_value"
            | "first_value"
            | "last_non_null_value"
            | "first_non_null_value"
            | "bool_and"
            | "bool_or"
            | "listagg"
            | "collect"
            | "merge_map"
            | "merge_map_with_keytime"
            | "nested_update"
            | "nested_partial_update"
            | "rbm32"
            | "rbm64"
            | "hll_sketch"
            | "theta_sketch"
            | "primary-key"
    )
}

/// Mirror of the per-aggregator type checks in `crate::table::aggregator::*`.
/// `Ok(())` means the runtime `*Agg::new` constructor will accept the given
/// `(name, data_type)` pair.  Must stay in sync — guarded by
/// `tests::validation_table_matches_constructors`.
pub(crate) fn validate_aggregator_for_type(
    name: &str,
    field_name: &str,
    dt: &DataType,
) -> crate::Result<()> {
    // Errors below echo the caller's `name`, not the canonical one, so a user
    // never reads back a function name they did not write.
    let ok = match canonical_aggregator_name(name) {
        "sum" => matches!(
            dt,
            DataType::TinyInt(_)
                | DataType::SmallInt(_)
                | DataType::Int(_)
                | DataType::BigInt(_)
                | DataType::Float(_)
                | DataType::Double(_)
                | DataType::Decimal(_)
        ),
        "product" => matches!(
            dt,
            DataType::TinyInt(_)
                | DataType::SmallInt(_)
                | DataType::Int(_)
                | DataType::BigInt(_)
                | DataType::Float(_)
                | DataType::Double(_)
                | DataType::Decimal(_)
        ),
        // Java `FieldMinAggFactory` / `FieldMaxAggFactory` accept anything
        // `TypeCheckUtils#isComparable` allows, i.e. everything except MAP,
        // MULTISET, ROW, ARRAY, VECTOR, VARIANT and BLOB.
        "min" | "max" => matches!(
            dt,
            DataType::Boolean(_)
                | DataType::TinyInt(_)
                | DataType::SmallInt(_)
                | DataType::Int(_)
                | DataType::BigInt(_)
                | DataType::Float(_)
                | DataType::Double(_)
                | DataType::Decimal(_)
                | DataType::Date(_)
                | DataType::Time(_)
                | DataType::Timestamp(_)
                | DataType::LocalZonedTimestamp(_)
                | DataType::Char(_)
                | DataType::VarChar(_)
                | DataType::Binary(_)
                | DataType::VarBinary(_)
        ),
        "bool_and" | "bool_or" => matches!(dt, DataType::Boolean(_)),
        // Java `FieldListaggAggFactory` only accepts unbounded VARCHAR (STRING);
        // CHAR and bounded VARCHAR(n) are rejected.
        "listagg" => matches!(dt, DataType::VarChar(v) if v.length() == VarCharType::MAX_LENGTH),
        "collect" => matches!(dt, DataType::Array(_)),
        "merge_map" => matches!(dt, DataType::Map(_)),
        "merge_map_with_keytime" => {
            matches!(dt, DataType::Map(map) if matches!(map.value_type(), DataType::Row(row) if row.fields().len() >= 2))
        }
        "nested_update" | "nested_partial_update" => {
            matches!(dt, DataType::Array(array) if matches!(array.element_type(), DataType::Row(_)))
        }
        "rbm32" | "rbm64" | "hll_sketch" | "theta_sketch" => matches!(dt, DataType::VarBinary(_)),
        "last_value"
        | "first_value"
        | "last_non_null_value"
        | "first_non_null_value"
        | "primary-key" => true,
        _ => {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Unknown aggregate function '{name}' for field '{field_name}'; \
                     {SUPPORTED_AGGREGATOR_NAMES_HINT}"
                ),
            });
        }
    };
    if ok {
        Ok(())
    } else {
        Err(crate::Error::ConfigInvalid {
            message: format!(
                "Aggregate function '{name}' does not support data type {dt:?} for field \
                 '{field_name}'"
            ),
        })
    }
}

/// Reject `fields.<col>.aggregate-function` on a column listed in
/// `sequence.field`, mirroring Java `SchemaValidation#validateSequenceField`,
/// which checks `options.fieldAggFunc(field) == null` for every sequence field
/// regardless of the configured merge engine.
pub(crate) fn validate_no_aggregation_on_sequence_field(
    options: &HashMap<String, String>,
) -> crate::Result<()> {
    let core_options = CoreOptions::new(options);
    let sequence_fields = core_options.sequence_fields();
    if sequence_fields.is_empty() {
        return Ok(());
    }

    for field in sequence_fields {
        let key = format!("{FIELDS_PREFIX}{field}{AGG_FUNCTION_SUFFIX}");
        if options.contains_key(&key) {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Should not define aggregation on sequence field: '{field}'."),
            });
        }
    }

    Ok(())
}

fn is_unsupported_aggregation_option(key: &str) -> bool {
    // Global ignore-delete and its Java aliases filter rows before aggregation.
    // Field-level aggregation uses ignore-retract instead.
    (key.ends_with(IGNORE_DELETE_SUFFIX) && !IGNORE_DELETE_FALLBACK_KEYS.contains(&key))
        || is_fields_option_with_suffix(key, SEQUENCE_GROUP_SUFFIX)
}

fn is_fields_option_with_suffix(key: &str, suffix: &str) -> bool {
    key.starts_with(FIELDS_PREFIX) && key.ends_with(suffix)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{IntType, VarCharType};
    use crate::table::aggregator::new_aggregator;

    fn aggregation_options(extra: &[(&str, &str)]) -> HashMap<String, String> {
        let mut options = HashMap::from([(
            MERGE_ENGINE_OPTION.to_string(),
            AGGREGATION_ENGINE.to_string(),
        )]);
        options.extend(
            extra
                .iter()
                .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
        );
        options
    }

    fn pk() -> Vec<String> {
        vec!["id".to_string()]
    }

    fn sample_fields() -> Vec<DataField> {
        // String columns are unbounded VARCHAR (STRING): that is what Java
        // `listagg` requires, and what DataFusion produces for `STRING`.
        vec![
            DataField::new(0, "id".into(), DataType::Int(IntType::new())),
            DataField::new(1, "price".into(), DataType::Int(IntType::new())),
            DataField::new(2, "amount".into(), DataType::Int(IntType::new())),
            DataField::new(
                3,
                "tag".into(),
                DataType::VarChar(VarCharType::string_type()),
            ),
            DataField::new(
                4,
                "tags".into(),
                DataType::VarChar(VarCharType::string_type()),
            ),
            DataField::new(
                5,
                "payload".into(),
                DataType::VarChar(VarCharType::string_type()),
            ),
        ]
    }

    #[test]
    fn test_validate_create_mode_accepts_basic_pk_aggregation() {
        let options = aggregation_options(&[
            ("fields.price.aggregate-function", "sum"),
            ("fields.default-aggregate-function", "last_non_null_value"),
            ("fields.tags.list-agg-delimiter", ";"),
        ]);
        let config = AggregationConfig::new(&options);

        assert_eq!(
            config
                .validate_create_mode(&pk(), &sample_fields())
                .unwrap(),
            Some(AggregationMode::Basic)
        );
    }

    #[test]
    fn test_aggregation_accepts_global_ignore_delete_and_java_aliases() {
        for key in
            std::iter::once("ignore-delete").chain(IGNORE_DELETE_FALLBACK_KEYS.iter().copied())
        {
            for value in ["true", "false"] {
                let options = aggregation_options(&[(key, value)]);
                let config = AggregationConfig::new(&options);
                assert_eq!(
                    config
                        .validate_create_mode(&pk(), &sample_fields())
                        .unwrap(),
                    Some(AggregationMode::Basic),
                    "{key}={value}"
                );
                assert_eq!(
                    config.validate_runtime_mode(true, "default.t").unwrap(),
                    Some(AggregationMode::Basic),
                    "{key}={value}"
                );
            }
        }
    }

    #[test]
    fn test_validate_create_mode_ignores_non_pk_tables() {
        let options = aggregation_options(&[("fields.x.ignore-retract", "true")]);
        let config = AggregationConfig::new(&options);

        assert_eq!(
            config.validate_create_mode(&[], &sample_fields()).unwrap(),
            None
        );
    }

    #[test]
    fn test_is_enabled_disabled_for_other_engines() {
        let options = HashMap::from([(MERGE_ENGINE_OPTION.to_string(), "partial-update".into())]);
        let config = AggregationConfig::new(&options);
        assert!(!config.is_enabled());
        assert_eq!(
            config
                .validate_create_mode(&pk(), &sample_fields())
                .unwrap(),
            None
        );
    }

    #[test]
    fn test_validate_create_mode_rejects_unsupported_options() {
        for key in [
            "aggregation.ignore-delete",
            "fields.price.ignore-delete",
            "fields.price.sequence-group",
        ] {
            let options = aggregation_options(&[(key, "value")]);
            let config = AggregationConfig::new(&options);
            let err = config
                .validate_create_mode(&pk(), &sample_fields())
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message } if message.contains(key)),
                "expected create-time rejection to mention '{key}', got {err:?}"
            );
        }
    }

    #[test]
    fn test_validate_runtime_mode_rejects_unsupported_options() {
        let options = aggregation_options(&[("fields.price.sequence-group", "true")]);
        let config = AggregationConfig::new(&options);
        let err = config.validate_runtime_mode(true, "default.t").unwrap_err();

        assert!(
            matches!(err, crate::Error::Unsupported { ref message } if message.contains("fields.price.sequence-group")),
            "expected runtime rejection to mention the unsupported option, got {err:?}"
        );
    }

    #[test]
    fn test_validate_create_mode_rejects_unknown_field() {
        // typo: `amout` instead of `amount`
        let options = aggregation_options(&[("fields.amout.aggregate-function", "sum")]);
        let err = AggregationConfig::new(&options)
            .validate_create_mode(&pk(), &sample_fields())
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("amout")
                    && message.contains("fields.amout.aggregate-function")
                    && message.contains("amount")),
            "expected unknown-field error to surface the typo + available columns, got {err:?}"
        );
    }

    #[test]
    fn test_validate_create_mode_rejects_unknown_field_for_list_agg_delimiter() {
        // typo: `tga` instead of `tag`; without this check `listagg` on `tag`
        // would silently fall back to the default delimiter at read time.
        let options = aggregation_options(&[
            ("fields.tag.aggregate-function", "listagg"),
            ("fields.tga.list-agg-delimiter", "|"),
        ]);
        let err = AggregationConfig::new(&options)
            .validate_create_mode(&pk(), &sample_fields())
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("tga")
                    && message.contains("fields.tga.list-agg-delimiter")
                    && message.contains("tag")),
            "expected unknown-field error for list-agg-delimiter typo, got {err:?}"
        );
    }

    #[test]
    fn test_validate_create_mode_rejects_unknown_function_name() {
        let options = aggregation_options(&[("fields.amount.aggregate-function", "sume")]);
        let err = AggregationConfig::new(&options)
            .validate_create_mode(&pk(), &sample_fields())
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("sume") && message.contains("amount")),
            "expected unknown-function error, got {err:?}"
        );
    }

    #[test]
    fn test_validate_create_mode_rejects_incompatible_function_type() {
        // sum on a VarChar column.
        let options = aggregation_options(&[("fields.tag.aggregate-function", "sum")]);
        let err = AggregationConfig::new(&options)
            .validate_create_mode(&pk(), &sample_fields())
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("sum") && message.contains("tag")),
            "expected incompatible-type error, got {err:?}"
        );
    }

    /// Java registers `first_not_null_value` as an SPI alias of
    /// `first_non_null_value`, so a Java-written schema can carry it on all three
    /// name-keyed paths: a non-primary-key column (type-checked), a primary-key
    /// column (name-only), and `fields.default-aggregate-function`.
    #[test]
    fn test_legacy_first_not_null_value_alias_is_accepted() {
        for (key, value) in [
            ("fields.amount.aggregate-function", "first_not_null_value"),
            ("fields.id.aggregate-function", "first_not_null_value"),
            (FIELDS_DEFAULT_AGG_FUNCTION_OPTION, "first_not_null_value"),
        ] {
            let options = aggregation_options(&[(key, value)]);
            AggregationConfig::new(&options)
                .validate_create_mode(&pk(), &sample_fields())
                .unwrap_or_else(|err| panic!("'{key}' = '{value}' should be accepted: {err:?}"));
        }
    }

    /// The alias resolves by exact match, mirroring Java's
    /// `FactoryUtil#discoverFactory`, which compares identifiers with `equals`.
    /// Neither case nor `-`/`_` is normalised, and the reported name is the one
    /// the user wrote.
    #[test]
    fn test_legacy_alias_near_misses_are_still_rejected() {
        for name in [
            "first_not_null_valu",
            "first-not-null-value",
            "FIRST_NOT_NULL_VALUE",
            "not_null_value",
        ] {
            let options = aggregation_options(&[("fields.amount.aggregate-function", name)]);
            let err = AggregationConfig::new(&options)
                .validate_create_mode(&pk(), &sample_fields())
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message }
                    if message.contains(name) && message.contains("amount")),
                "'{name}' should be rejected and echoed back verbatim, got {err:?}"
            );
        }
    }

    #[test]
    fn test_rejects_aggregation_on_sequence_field_for_every_merge_engine() {
        // Java rejects aggregation definitions on sequence fields inside
        // `validateSequenceField`, which runs for every merge engine; the
        // runtime still forces sequence fields to last_value when reading old
        // or externally-created metadata.
        for engine in [
            None,
            Some("deduplicate"),
            Some("first-row"),
            Some("partial-update"),
            Some("aggregation"),
        ] {
            let mut options = HashMap::from([
                ("sequence.field".to_string(), "amount".to_string()),
                (
                    "fields.amount.aggregate-function".to_string(),
                    "listagg".to_string(),
                ),
            ]);
            if let Some(engine) = engine {
                options.insert(MERGE_ENGINE_OPTION.to_string(), engine.to_string());
            }

            let err = validate_no_aggregation_on_sequence_field(&options).unwrap_err();
            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message }
                    if message.contains("sequence field") && message.contains("amount")),
                "merge-engine={engine:?} should reject aggregation on a sequence field, got {err:?}"
            );
        }
    }

    #[test]
    fn test_accepts_aggregation_on_a_non_sequence_field() {
        // Guard against over-rejecting: only the sequence field itself is
        // off limits, other columns may carry an aggregate function.
        let options = aggregation_options(&[
            ("sequence.field", "amount"),
            ("fields.price.aggregate-function", "sum"),
        ]);
        assert!(validate_no_aggregation_on_sequence_field(&options).is_ok());
    }

    #[test]
    fn test_accepts_options_without_a_sequence_field() {
        let options = aggregation_options(&[("fields.amount.aggregate-function", "sum")]);
        assert!(validate_no_aggregation_on_sequence_field(&options).is_ok());
    }

    #[test]
    fn test_validate_create_mode_skips_type_check_for_primary_key() {
        // `id` is an INT primary key; the runtime copies PK columns through
        // without an aggregator, so the incompatible `listagg` is ignored.
        let options = aggregation_options(&[("fields.id.aggregate-function", "listagg")]);
        let config = AggregationConfig::new(&options);

        assert_eq!(
            config
                .validate_create_mode(&pk(), &sample_fields())
                .unwrap(),
            Some(AggregationMode::Basic)
        );
    }

    #[test]
    fn test_validate_create_mode_rejects_unknown_function_on_primary_key() {
        // Primary-key fields are copied through at runtime, but a configured
        // aggregation function name still must be valid so typos fail fast.
        let options = aggregation_options(&[("fields.id.aggregate-function", "lisstagg")]);
        let err = AggregationConfig::new(&options)
            .validate_create_mode(&pk(), &sample_fields())
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("lisstagg") && message.contains("id")),
            "expected unknown-function error on primary-key field, got {err:?}"
        );
    }

    #[test]
    fn test_validate_create_mode_rejects_unknown_default_function() {
        let options =
            aggregation_options(&[("fields.default-aggregate-function", "totally_made_up")]);
        let err = AggregationConfig::new(&options)
            .validate_create_mode(&pk(), &sample_fields())
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("totally_made_up")
                    && message.contains("fields.default-aggregate-function")),
            "expected unknown-default-function error, got {err:?}"
        );
    }

    /// Lock the type-compatibility table in this module against the actual
    /// constructors in `crate::table::aggregator`.  Adding or removing a
    /// supported type in one place but not the other will break this test.
    #[test]
    fn validation_table_matches_constructors() {
        use crate::spec::{
            ArrayType, BigIntType, BinaryType, BlobType, BooleanType, DateType, DecimalType,
            DoubleType, FloatType, LocalZonedTimestampType, MapType, RowType, SmallIntType,
            TimeType, TimestampType, TinyIntType, VarBinaryType,
        };

        let names = [
            "sum",
            "product",
            "min",
            "max",
            "last_value",
            "first_value",
            "last_non_null_value",
            "first_non_null_value",
            // Java's SPI alias of the entry above; both sides must resolve it
            // identically, which is exactly what this test locks.
            "first_not_null_value",
            "bool_and",
            "bool_or",
            "listagg",
            "collect",
            "merge_map",
            "merge_map_with_keytime",
            "nested_update",
            "nested_partial_update",
            "rbm32",
            "rbm64",
            "hll_sketch",
            "theta_sketch",
            "primary-key",
        ];

        let sample_types: Vec<DataType> = vec![
            DataType::Boolean(BooleanType::new()),
            DataType::TinyInt(TinyIntType::new()),
            DataType::SmallInt(SmallIntType::new()),
            DataType::Int(IntType::new()),
            DataType::BigInt(BigIntType::new()),
            DataType::Float(FloatType::new()),
            DataType::Double(DoubleType::new()),
            DataType::Decimal(DecimalType::new(10, 2).unwrap()),
            DataType::Date(DateType::new()),
            DataType::Time(TimeType::new(3).unwrap()),
            DataType::Timestamp(TimestampType::new(6).unwrap()),
            // Carries a timezone in Arrow, unlike TIMESTAMP — min/max must build a
            // result array that still matches the schema.
            DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
            DataType::Binary(BinaryType::new(4).unwrap()),
            DataType::VarBinary(VarBinaryType::new(8).unwrap()),
            // Maps to the same Arrow Binary as the two above, but Java's
            // `isComparable` excludes it, so min/max must keep rejecting it.
            DataType::Blob(BlobType::new()),
            // Bounded VARCHAR (listagg must reject) and unbounded STRING
            // (listagg must accept) — exercises both sides of the listagg rule.
            DataType::VarChar(VarCharType::new(255).unwrap()),
            DataType::VarChar(VarCharType::string_type()),
            DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
                DataField::new(1, "id".into(), DataType::Int(IntType::new())),
                DataField::new(2, "value".into(), DataType::Int(IntType::new())),
            ])))),
            DataType::Map(MapType::new(
                DataType::VarChar(VarCharType::string_type()),
                DataType::Int(IntType::new()),
            )),
            DataType::Map(MapType::new(
                DataType::VarChar(VarCharType::string_type()),
                DataType::Row(RowType::new(vec![
                    DataField::new(1, "value".into(), DataType::Int(IntType::new())),
                    DataField::new(
                        2,
                        "timestamp".into(),
                        DataType::VarChar(VarCharType::string_type()),
                    ),
                ])),
            )),
        ];

        let opts: HashMap<String, String> =
            HashMap::from([("fields.field.nested-key".to_string(), "id".to_string())]);
        for name in names {
            for dt in &sample_types {
                let from_validator = validate_aggregator_for_type(name, "field", dt);
                let from_constructor = new_aggregator(name, "field", dt, &opts).map(|_| ());
                assert_eq!(
                    from_validator.is_ok(),
                    from_constructor.is_ok(),
                    "validate_aggregator_for_type and new_aggregator disagree on \
                     ({name}, {dt:?}): validator={from_validator:?} constructor={from_constructor:?}"
                );
            }
        }
    }

    #[test]
    fn test_rename_field_scoped_options_case2_rewrites_key_only() {
        let mut options: HashMap<String, String> = [
            ("fields.a.aggregate-function", "sum"),
            ("fields.a.ignore-retract", "true"),
            ("fields.a.distinct", "true"),
            ("fields.a.list-agg-delimiter", ";"),
            ("fields.a.map.storage-layout", "shared-shredding"),
            ("fields.a.map.shared-shredding.max-columns", "64"),
            (
                "fields.a.map.shared-shredding.column-placement-policy",
                "even",
            ),
            // Same leading characters but a different column: must not move.
            ("fields.ab.aggregate-function", "max"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();

        rename_field_scoped_options(&mut options, "a", "b", None, &mut HashMap::new()).unwrap();

        for (suffix, value) in [
            ("aggregate-function", "sum"),
            ("ignore-retract", "true"),
            ("distinct", "true"),
            ("list-agg-delimiter", ";"),
            ("map.storage-layout", "shared-shredding"),
            ("map.shared-shredding.max-columns", "64"),
            ("map.shared-shredding.column-placement-policy", "even"),
        ] {
            assert_eq!(
                options
                    .get(&format!("fields.b.{suffix}"))
                    .map(String::as_str),
                Some(value),
                "expected fields.b.{suffix} to carry the original value"
            );
            assert!(
                !options.contains_key(&format!("fields.a.{suffix}")),
                "old key fields.a.{suffix} should be gone"
            );
        }
        assert_eq!(
            options
                .get("fields.ab.aggregate-function")
                .map(String::as_str),
            Some("max")
        );
    }

    #[test]
    fn test_rename_field_scoped_options_case3_rewrites_key_and_value() {
        let mut options: HashMap<String, String> = [
            // Rename hits both the key's field list and the value.
            ("fields.g1,g2.sequence-group", "g2,price"),
            // No reference to the renamed column: must stay untouched.
            ("fields.other.sequence-group", "price"),
            // nested-key: the column can appear in the key and in the value.
            ("fields.g2.nested-key", "g2"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect();

        rename_field_scoped_options(&mut options, "g2", "g3", None, &mut HashMap::new()).unwrap();

        assert_eq!(
            options
                .get("fields.g1,g3.sequence-group")
                .map(String::as_str),
            Some("g3,price")
        );
        assert_eq!(
            options
                .get("fields.other.sequence-group")
                .map(String::as_str),
            Some("price")
        );
        assert_eq!(
            options.get("fields.g3.nested-key").map(String::as_str),
            Some("g3")
        );
        assert!(!options.contains_key("fields.g1,g2.sequence-group"));
        assert!(!options.contains_key("fields.g2.nested-key"));
    }
}
