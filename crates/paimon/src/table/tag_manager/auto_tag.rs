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

use super::{parse_tag_time_retained, TagManager, TAG_READ_CONCURRENCY};
use crate::Error;
use futures::stream::{self, StreamExt, TryStreamExt};
use jiff::civil::DateTime;
use std::collections::HashMap;

/// Name formats recognized by Java's TagPeriodHandler.
#[derive(Debug, Clone, Copy)]
pub(super) enum AutoTagFormat {
    Daily(&'static str),
    DateTime(&'static str),
}

impl AutoTagFormat {
    pub(super) fn from_options(options: &HashMap<String, String>) -> Result<Option<Self>, String> {
        let option = |key: &str| options.get(key).map(|value| value.to_ascii_lowercase());
        let mode = option("tag.automatic-creation");
        match mode.as_deref().unwrap_or("none") {
            "none" | "batch" => return Ok(None),
            "process-time" | "watermark" => {}
            mode => return Err(format!("Invalid tag.automatic-creation: {mode}")),
        }

        Self::period(options).map(Some)
    }

    fn period(options: &HashMap<String, String>) -> Result<Self, String> {
        let option = |key: &str| options.get(key).map(|value| value.to_ascii_lowercase());
        // A custom period takes precedence over both the period and formatter.
        if let Some(duration) = options.get("tag.creation-period-duration") {
            parse_tag_time_retained(duration)
                .ok_or_else(|| format!("Invalid tag.creation-period-duration: {duration}"))?;
            return Ok(Self::DateTime("%Y%m%d%H%M"));
        }
        let period = option("tag.creation-period");
        let formatter = option("tag.period-formatter");
        let format = match (
            period.as_deref().unwrap_or("daily"),
            formatter.as_deref().unwrap_or("with_dashes"),
        ) {
            ("daily", "with_dashes") => Self::Daily("%Y-%m-%d"),
            ("daily", "without_dashes" | "without_dashes_and_spaces") => Self::Daily("%Y%m%d"),
            ("hourly", "with_dashes") | ("two-hours", _) => Self::DateTime("%Y-%m-%d %H"),
            ("hourly", "without_dashes") => Self::DateTime("%Y%m%d %H"),
            ("hourly", "without_dashes_and_spaces") => Self::DateTime("%Y%m%d%H"),
            ("daily" | "hourly", value) => {
                return Err(format!("Invalid tag.period-formatter: {value}"))
            }
            (value, _) => return Err(format!("Invalid tag.creation-period: {value}")),
        };
        Ok(format)
    }

    fn matches(self, name: &str) -> bool {
        self.parse(name).is_some()
    }

    fn parse(self, name: &str) -> Option<DateTime> {
        let (pattern, value) = match self {
            // DailyTagPeriodHandler parses only the part before the first space.
            Self::Daily(pattern) => (pattern, name.split(' ').next().unwrap_or_default()),
            Self::DateTime(pattern) => (pattern, name),
        };
        // Java requires fixed-width fields and literal separators.
        DateTime::strptime(pattern, value)
            .ok()
            .filter(|dt| dt.year() >= 0 && dt.strftime(pattern).to_string() == value)
    }
}

impl TagManager {
    /// Java selects the most recent earlier period, including manually named
    /// tags, even when automatic tag creation is disabled.
    pub(crate) async fn auto_tag_window(
        &self,
        options: &HashMap<String, String>,
        end: &str,
    ) -> crate::Result<Option<(crate::spec::Snapshot, crate::spec::Snapshot)>> {
        let format =
            AutoTagFormat::period(options).map_err(|message| Error::ConfigInvalid { message })?;
        let time = format.parse(end).ok_or_else(|| Error::DataInvalid {
            message: format!("Specified tag '{end}' is not an auto-created tag."),
            source: None,
        })?;
        let Some(after) = self.get_for_scan(end).await? else {
            return Ok(None);
        };
        let previous = self
            .list_all_names()
            .await?
            .into_iter()
            .filter_map(|name| Some((format.parse(&name)?, name)))
            .filter(|(t, _)| *t < time)
            .max();
        let Some((_, name)) = previous else {
            return Ok(None);
        };
        Ok(self
            .get_for_scan(&name)
            .await?
            .map(|before| (before, after)))
    }

    /// Java TagManager.validateNoAutoTag compares snapshots by ID on this branch.
    pub(super) async fn validate_no_auto_tag(
        &self,
        name: &str,
        snapshot_id: i64,
    ) -> crate::Result<()> {
        let format = self
            .auto_tag_format
            .clone()
            .map_err(|message| Error::ConfigInvalid { message })?;
        let Some(format) = format.filter(|format| format.matches(name)) else {
            return Ok(());
        };

        let names = self.list_all_names().await?;
        let mut tags = stream::iter(names.into_iter().filter(|name| format.matches(name)))
            .map(|name| async move { self.get(&name).await.map(|tag| (name, tag)) })
            .buffered(TAG_READ_CONCURRENCY);
        let mut conflicts = Vec::new();
        while let Some((name, tag)) = tags.try_next().await? {
            // A concurrent delete may have removed a tag since the listing.
            if tag.is_some_and(|tag| tag.id() == snapshot_id) {
                conflicts.push(name);
            }
        }
        if !conflicts.is_empty() {
            return Err(Error::DataInvalid {
                message: format!(
                    "Snapshot {snapshot_id} is already auto-tagged with [{}].",
                    conflicts.join(", ")
                ),
                source: None,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn java_tag_period_formats() {
        let mut options = HashMap::new();
        assert!(AutoTagFormat::from_options(&options).unwrap().is_none());
        options.insert("tag.automatic-creation".into(), "batch".into());
        assert!(AutoTagFormat::from_options(&options).unwrap().is_none());

        options.insert("tag.automatic-creation".into(), "WATERMARK".into());
        let daily = AutoTagFormat::from_options(&options).unwrap().unwrap();
        assert!(daily.matches("2024-02-29 12"));
        assert!(!daily.matches("2023-02-29"));
        assert!(!daily.matches("2024-2-29"));
        for (period, formatter, valid, invalid) in [
            ("daily", "without_dashes", "20240229", "2024-02-29"),
            ("hourly", "with_dashes", "2024-02-29 23", "2024-02-29 24"),
            ("hourly", "without_dashes", "20240229 23", "2024022923"),
            (
                "hourly",
                "without_dashes_and_spaces",
                "2024022923",
                "20240229 23",
            ),
            (
                "two-hours",
                "without_dashes",
                "2024-02-29 13",
                "20240229 13",
            ),
        ] {
            options.insert("tag.creation-period".into(), period.into());
            options.insert("tag.period-formatter".into(), formatter.into());
            let format = AutoTagFormat::from_options(&options).unwrap().unwrap();
            assert!(format.matches(valid), "{valid}");
            assert!(!format.matches(invalid), "{invalid}");
        }
        options.insert("tag.creation-period-duration".into(), "30 min".into());
        let custom = AutoTagFormat::from_options(&options).unwrap().unwrap();
        assert!(custom.matches("202402292330"));
        assert!(!custom.matches("202402292360"));
        assert!(!custom.matches("2024-02-29 23"));
    }
}
