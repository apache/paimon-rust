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
use std::sync::Arc;

use super::{
    PartialUpdateConfig, AGGREGATION_FUNCTION_SUFFIX, FIELDS_DEFAULT_AGG_FUNCTION_OPTION,
    FIELDS_PREFIX, PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE_OPTION,
    PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP_OPTION, SEQUENCE_GROUP_SUFFIX,
};
use crate::spec::aggregation::aggregation_option_field;
use crate::spec::{TableSchema, SEQUENCE_FIELD_OPTION};

/// A scan may need old column names and old merge rules. Keep the loaded schema
/// so another selection or a writer can undo just the changes made for this scan.
#[derive(Debug)]
pub(crate) struct HistoricalSequenceGroups {
    source: Arc<TableSchema>,
    restored: HashSet<String>,
    inherited: HashSet<String>,
}

impl HistoricalSequenceGroups {
    fn new(source: Arc<TableSchema>) -> Self {
        Self {
            source,
            restored: HashSet::new(),
            inherited: HashSet::new(),
        }
    }

    /// Keep the original group bindings before a copy overrides a field option.
    /// The same copy or a later one can select a historical snapshot.
    pub(crate) fn before_overrides(
        schema: &TableSchema,
        extra: &HashMap<String, String>,
    ) -> Option<Arc<Self>> {
        (extra.keys().any(|k| k.starts_with(FIELDS_PREFIX))
            && PartialUpdateConfig::new(schema.options()).is_enabled())
        .then(|| Arc::new(Self::new(Arc::new(schema.clone()))))
    }

    pub(crate) fn restore(
        current: &TableSchema,
        historical: &TableSchema,
        previous: Option<&Self>,
        overrides: &HashSet<String>,
        options: &mut HashMap<String, String>,
    ) -> Option<Arc<Self>> {
        if let Some(previous) = previous {
            previous.reset(options, overrides);
        }
        if historical.primary_keys().is_empty()
            || !PartialUpdateConfig::new(historical.options()).is_enabled()
            || !PartialUpdateConfig::new(options).is_enabled()
        {
            return None;
        }

        let source = previous.map_or_else(|| Arc::new(current.clone()), |p| Arc::clone(&p.source));
        // An intermediate schema can have no affected groups at all. The next
        // snapshot must still be compared to the initially loaded schema.
        let mut state = Self::new(source);
        if state.source.id() != historical.id() {
            state.apply(historical, overrides, options);
        }
        Some(Arc::new(state))
    }

    fn apply(
        &mut self,
        historical: &TableSchema,
        overrides: &HashSet<String>,
        options: &mut HashMap<String, String>,
    ) {
        let source = self.source.as_ref();
        let (groups, renamed) = affected_groups(source, historical);
        if groups.is_empty() {
            return;
        }

        // A sibling's rename doesn't move an unchanged field to a different group.
        // Ordering columns themselves may have new names but the same IDs.
        let before = ordering_ids(historical, &groups);
        let after = ordering_ids(source, &groups);
        let mut changed = renamed.clone();
        for &field in before.keys().chain(after.keys()) {
            if before.get(field) != after.get(field) {
                changed.insert(field);
            }
        }

        let keys = &mut self.restored;
        for &group in &groups {
            keys.insert(group.to_owned());
            if !source.options().contains_key(group)
                || !historical.options().contains_key(group)
                || fields(ordering_fields(group).unwrap()).any(|f| renamed.contains(f))
            {
                keys.insert(format!("{group}.sort-order"));
            }
            if historical.options().contains_key(group) && !overrides.contains(group) {
                // A restored group and whole-row deletion are mutually exclusive.
                keys.insert(PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE_OPTION.to_owned());
            }
        }
        for schema in [source, historical] {
            for (key, value) in schema.options() {
                if aggregation_option_field(key).is_some_and(|f| changed.contains(f))
                    || (key == PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP_OPTION
                        && fields(value).any(|f| changed.contains(f)))
                {
                    keys.insert(key.clone());
                }
            }
            if schema
                .core_options()
                .sequence_fields()
                .iter()
                .any(|f| renamed.contains(f))
            {
                keys.insert(SEQUENCE_FIELD_OPTION.to_owned());
            }
        }
        // A field with an explicit aggregate cannot also be a sequence field.
        if source.core_options().sequence_fields().iter().any(|field| {
            let key = format!("{FIELDS_PREFIX}{field}{AGGREGATION_FUNCTION_SUFFIX}");
            keys.contains(&key)
                && historical.options().contains_key(&key)
                && !overrides.contains(&key)
        }) {
            keys.insert(SEQUENCE_FIELD_OPTION.to_owned());
        }
        // Keep even identical bindings. After a name swap the same option
        // text can refer to different column IDs on the two sides.
        for key in keys.difference(overrides) {
            replace_option(options, historical.options(), key);
        }
        self.inherited = inherit_defaults(historical, &changed, overrides, options, keys);
    }

    /// Undo only the option changes made by the scan, keeping explicit overrides.
    pub(crate) fn reset(&self, options: &mut HashMap<String, String>, overrides: &HashSet<String>) {
        for key in self.restored.iter().chain(&self.inherited) {
            if !overrides.contains(key) {
                replace_option(options, self.source.options(), key);
            }
        }
    }

    pub(crate) fn apply_overrides(
        &self,
        schema: &TableSchema,
        overrides: &HashSet<String>,
        extra: HashMap<String, String>,
    ) -> TableSchema {
        if self.inherited.is_empty() || !extra.contains_key(FIELDS_DEFAULT_AGG_FUNCTION_OPTION) {
            return schema.copy_with_options(extra);
        }
        let mut options = schema.options().clone();
        options.retain(|key, _| !self.inherited.contains(key) || overrides.contains(key));
        options.extend(extra);
        schema.copy_with_replaced_dynamic_options(options)
    }
}

/// A group without an aggregate accepts NULL updates. If the defaults
/// differ, expand only the one that cannot be represented by the global
/// option. Keep these keys separate from explicit per-field aggregates.
fn inherit_defaults(
    historical: &TableSchema,
    changed: &HashSet<&str>,
    overrides: &HashSet<String>,
    options: &mut HashMap<String, String>,
    restored: &mut HashSet<String>,
) -> HashSet<String> {
    let mut inherited = HashSet::new();
    let default = FIELDS_DEFAULT_AGG_FUNCTION_OPTION;
    let old = historical.options().get(default);
    if overrides.contains(default) || old == options.get(default) {
        return inherited;
    }
    // An absent historical default cannot be expressed as a field override.
    // In that case scope the current default to unaffected members instead.
    let function = match old {
        Some(function) => function.clone(),
        None => {
            restored.insert(default.to_owned());
            options.remove(default).unwrap()
        }
    };
    // Defaults also apply to ungrouped value fields, including a column
    // that swapped names with a protected member.
    let excluded: HashSet<_> = historical
        .primary_keys()
        .iter()
        .map(String::as_str)
        .chain(
            options
                .keys()
                .filter_map(|key| ordering_fields(key))
                .flat_map(fields),
        )
        .collect();
    for field in historical.fields() {
        let name = field.name();
        if excluded.contains(name) || changed.contains(name) != old.is_some() {
            continue;
        }
        let key = format!("{FIELDS_PREFIX}{name}{AGGREGATION_FUNCTION_SUFFIX}");
        if !options.contains_key(&key) {
            inherited.insert(key);
        }
    }
    options.extend(inherited.iter().map(|k| (k.clone(), function.clone())));
    inherited
}

fn replace_option(
    options: &mut HashMap<String, String>,
    source: &HashMap<String, String>,
    key: &str,
) {
    if let Some(value) = source.get(key) {
        options.insert(key.to_owned(), value.clone());
    } else {
        options.remove(key);
    }
}

fn fields(list: &str) -> impl Iterator<Item = &str> {
    list.split(',').map(str::trim)
}

fn ordering_fields(key: &str) -> Option<&str> {
    key.strip_prefix(FIELDS_PREFIX)?
        .strip_suffix(SEQUENCE_GROUP_SUFFIX)
}

/// Include unchanged names so an absent mapping always means a missing ID,
/// even when a different column has taken the same name.
fn field_names_by_id<'a>(from: &'a TableSchema, to: &'a TableSchema) -> HashMap<&'a str, &'a str> {
    let target: HashMap<_, _> = to.fields().iter().map(|f| (f.id(), f.name())).collect();
    from.fields()
        .iter()
        .filter_map(|f| target.get(&f.id()).map(|&name| (f.name(), name)))
        .collect()
}

/// A protected field can move between groups. Follow references in both
/// schemas so the new group cannot keep claiming the restored field.
fn affected_groups<'a>(
    source: &'a TableSchema,
    historical: &'a TableSchema,
) -> (HashSet<&'a str>, HashSet<&'a str>) {
    let mut fields_by_key = HashMap::<&str, Vec<&str>>::new();
    let mut keys_by_field = HashMap::<&str, Vec<&str>>::new();
    for (key, value) in historical.options().iter().chain(source.options()) {
        if let Some(ordering) = ordering_fields(key) {
            for field in fields(ordering).chain(fields(value)) {
                fields_by_key.entry(key).or_default().push(field);
                keys_by_field.entry(field).or_default().push(key);
            }
        }
    }
    let mut affected = HashSet::new();
    let mut renamed = HashSet::new();
    if keys_by_field.is_empty() {
        return (affected, renamed);
    }
    for (new, old) in field_names_by_id(source, historical) {
        if new != old && (keys_by_field.contains_key(new) || keys_by_field.contains_key(old)) {
            renamed.extend([new, old]);
        }
    }
    let mut pending: Vec<_> = renamed.iter().copied().collect();
    while let Some(field) = pending.pop() {
        for key in keys_by_field.remove(field).unwrap_or_default() {
            if affected.insert(key) {
                pending.extend(fields_by_key.remove(key).unwrap_or_default());
            }
        }
    }
    (affected, renamed)
}

fn ordering_ids<'a>(
    schema: &'a TableSchema,
    groups: &HashSet<&'a str>,
) -> HashMap<&'a str, Vec<i32>> {
    let ids: HashMap<_, _> = schema.fields().iter().map(|f| (f.name(), f.id())).collect();
    let mut bindings = HashMap::new();
    for &key in groups {
        if let Some(value) = schema.options().get(key) {
            let ordering = ordering_fields(key).unwrap();
            let binding: Vec<_> = fields(ordering)
                .filter_map(|f| ids.get(f).copied())
                .collect();
            for name in fields(ordering).chain(fields(value)) {
                bindings.insert(name, binding.clone());
            }
        }
    }
    bindings
}
