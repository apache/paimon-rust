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

//! Resolve a pair of system-table reads in partition preference order.
use crate::table::Table;
use crate::Result;
use std::collections::HashMap;

// Partition ownership uses the batch scan's level visibility, even
// when the system table subsequently enumerates all file levels.
pub(in crate::table) fn skip_level_zero(table: &Table) -> bool {
    let options = table.schema().core_options();
    !options.has_incremental_scan()
        && crate::table::table_scan::should_skip_level_zero_for_scan(
            false,
            !table.schema().primary_keys().is_empty(),
            options.deletion_vectors_enabled(),
            options.deletion_vectors_merge_on_read(),
            options.merge_engine(),
        )
}

pub(in crate::table) async fn branch_pair(table: &Table) -> Result<Option<(Table, Table)>> {
    let options = table.schema().options();
    let (branch, other_first) = match (
        options
            .get("scan.primary-branch")
            .filter(|s| !s.trim().is_empty()),
        options
            .get("scan.fallback-branch")
            .filter(|s| !s.trim().is_empty()),
    ) {
        (None, None) => return Ok(None),
        (Some(branch), None) => (branch, true),
        (None, Some(branch)) => (branch, false),
        (Some(_), Some(_)) => {
            return Err(super::invalid(
                "Cannot set both scan.primary-branch and scan.fallback-branch",
            ))
        }
    };
    let table = if table.travel_snapshot.is_none()
        && table.schema().core_options().has_time_travel_selector()
    {
        table.copy_with_time_travel_strict(HashMap::new()).await?
    } else {
        table.clone()
    };
    let options = table.schema().core_options();
    options.validate_scan_options()?;
    let Some(mut other) = table.try_copy_with_branch(branch, true).await? else {
        log::warn!(
            "Ignoring missing read branch '{branch}' for {}",
            table.identifier().full_name()
        );
        return Ok(None);
    };
    other.schema().core_options().ensure_read_authorized()?;
    // FileStoreTableFactory forwards dynamic read options. A persisted
    // bucket, creation cutoff or incremental window stays on its own branch.
    let window = options.incremental_or_creation_time_option();
    let overrides = table
        .schema()
        .options()
        .iter()
        .filter(|(key, _)| {
            table.applied_dynamic_option_keys.contains(*key)
                && (key.as_str() == "scan.bucket"
                    || window.is_some_and(|selector| {
                        key.as_str() == selector
                            || key.as_str() == "scan.mode"
                            || key.starts_with("incremental-between")
                    }))
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<HashMap<_, _>>();
    if !overrides.is_empty() {
        other = other.copy_with_options(overrides);
    }
    if let Some(current) = table.travel_snapshot() {
        let options = table.schema().options();
        let version = options.get("scan.version");
        let numeric_version = version.filter(|v| v.bytes().all(|b| b.is_ascii_digit()));
        let numeric_tag = match numeric_version {
            Some(v) => table.tag_manager().get_for_scan(v).await?.is_some(),
            None => false,
        };
        if options.contains_key("scan.snapshot-id") || (numeric_version.is_some() && !numeric_tag) {
            // Only branch-local IDs use the selected commit as the cutoff.
            let cutoff = current.time_millis() as i64;
            let manager = other.snapshot_manager();
            let mut snapshot = manager.earlier_or_equal_time_millis(cutoff).await?;
            if snapshot.is_none() {
                if let Some(first) = manager.earliest_snapshot(None).await? {
                    if !table
                        .schema()
                        .options()
                        .get("scan.fallback-branch.allow-earliest-snapshot")
                        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
                    {
                        return Err(super::invalid(format!(
                            "No snapshot on branch '{branch}' at or before snapshot {}",
                            current.id()
                        )));
                    }
                    snapshot = Some(first);
                }
            }
            other = match snapshot {
                Some(snapshot) => other.copy_with_resolved_snapshot(&snapshot).await?,
                None => other.copy_with_pinned_snapshot(None),
            };
        } else if let Some((key, value)) = crate::spec::TIME_TRAVEL_KEYS
            .iter()
            .find_map(|&key| options.get(key).map(|value| (key, value)))
        {
            // Resolve nonnumeric versions on each branch independently.
            // Only a numeric tag must be disambiguated before forwarding.
            let key = if numeric_tag { "scan.tag-name" } else { key };
            other = other
                .copy_with_time_travel_strict(HashMap::from([(key.into(), value.clone())]))
                .await?;
        }
    } else if table.travel_snapshot.is_some() {
        other = other.copy_with_pinned_snapshot(None);
    }

    // Java validates row types by position, ignoring outer nullability.
    if !matches!(
        other.travel_snapshot,
        Some(crate::table::ReadSnapshot::Empty)
    ) {
        let left = table.schema().fields();
        let right = other.schema().fields();
        if left.len() != right.len()
            || left
                .iter()
                .zip(right)
                .any(|(a, b)| !a.data_type().equals_ignore_nullable(b.data_type()))
        {
            return Err(super::invalid(format!(
                "Branch {} and {branch} do not have the same row type",
                table.branch()
            )));
        }
        if table.schema().partition_keys() != other.schema().partition_keys() {
            return Err(super::invalid(
                "Incompatible partition keys across branches",
            ));
        }
    }
    Ok(Some(if other_first {
        (other, table)
    } else {
        (table, other)
    }))
}
