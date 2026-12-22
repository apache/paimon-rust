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

pub(in crate::table) async fn branch_pair(table: &Table) -> Result<Option<(Table, Table)>> {
    let options = table.schema().options();
    let (branch, other_first) = match (
        options.get("scan.primary-branch"),
        options.get("scan.fallback-branch"),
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
    // Catalog options and restored schemas can carry a selector without a
    // cached snapshot. Resolve it once before deriving the other branch's view.
    let table = if table.travel_snapshot.is_none()
        && table.schema().core_options().has_time_travel_selector()
    {
        table.copy_with_time_travel_strict(HashMap::new()).await?
    } else {
        table.clone()
    };
    let options = table.schema().core_options();
    options.validate_scan_options()?;
    let mut other = table.copy_with_branch(branch).await?;
    other.schema().core_options().ensure_read_authorized()?;
    if options.has_incremental_scan() {
        // Like FallbackReadFileStoreTable, resolve the same event window
        // independently on each branch, including each branch's latest delta.
        let window = table
            .schema()
            .options()
            .iter()
            .filter(|(key, _)| {
                key.as_str() == "scan.mode" || key.starts_with("incremental-between")
            })
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        other = other.copy_with_options(window);
    }
    if let Some(current) = table.travel_snapshot() {
        let options = table.schema().options();
        // Like FallbackReadFileStoreTable, preserve tag names on the other
        // branch. Even a numeric version can refer to a tag on this branch.
        let selector = match options.get("scan.version") {
            Some(version) if table.tag_manager().get_for_scan(version).await?.is_some() => {
                Some(("scan.tag-name", version.as_str()))
            }
            Some(version) => version
                .strip_prefix("watermark-")
                .map(|w| ("scan.watermark", w)),
            None => ["scan.tag-name", "scan.watermark"]
                .into_iter()
                .find_map(|key| options.get(key).map(|value| (key, value.as_str()))),
        };
        if let Some((key, value)) = selector {
            other = other
                .copy_with_time_travel_strict(HashMap::from([(key.into(), value.into())]))
                .await?;
        } else {
            // Only branch-local IDs use the selected commit as the cutoff.
            let cutoff = if options.contains_key(crate::spec::SCAN_TIMESTAMP_MILLIS_OPTION)
                || options.contains_key(crate::spec::SCAN_TIMESTAMP_OPTION)
            {
                match table.schema().core_options().try_time_travel_selector()? {
                    Some(crate::spec::TimeTravelSelector::TimestampMillis(ts)) => ts,
                    _ => current.time_millis() as i64,
                }
            } else {
                current.time_millis() as i64
            };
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
