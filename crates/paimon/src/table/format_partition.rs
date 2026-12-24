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

//! Format Table partition names, paths and values, shared by the scan, the catalog
//! registrations it reads and the SQL statements that administer them.

use std::collections::HashMap;

use chrono::NaiveDate;

use super::parse_partition_spec_value;
use crate::common::number::parse_java_float;
use crate::io::FileIO;
use crate::spec::{
    escape_path_name, format_java_double, format_java_float, is_java_whitespace_only,
    unescape_path_name, DataType, Datum,
};

const UNIX_EPOCH_DAYS_FROM_CE: i32 = 719_163;

/// Generates canonical names and physical paths for Format Table partitions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatTablePartitionPaths {
    partition_keys: Vec<String>,
    only_value_in_path: bool,
}

impl FormatTablePartitionPaths {
    /// Create a helper for the declared partition-key order and physical layout.
    pub fn new<I, S>(partition_keys: I, only_value_in_path: bool) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            partition_keys: partition_keys.into_iter().map(Into::into).collect(),
            only_value_in_path,
        }
    }

    /// Return the canonical logical partition name (`key=value/...`).
    pub fn partition_name(&self, spec: &HashMap<String, String>) -> crate::Result<String> {
        let values = self.ordered_values(spec)?;
        Ok(self
            .partition_keys
            .iter()
            .zip(values)
            .map(|(key, value)| format!("{}={}", escape_path_name(key), escape_path_name(value)))
            .collect::<Vec<_>>()
            .join("/"))
    }

    /// Build the partition-name pattern that selects the partitions whose leading values
    /// are `leading_values`, to push down to a partition-managing catalog.
    ///
    /// Pattern contract, shared by every engine talking to the catalog: partition names are
    /// the escaped `key=value` form joined by `/`, `%` is the only wildcard and has no
    /// escape sequence, and `_` stays literal. Values covering every partition key give the
    /// one exact name; a shorter prefix is suffixed with `%`.
    ///
    /// `None` means pushdown has to be skipped and the caller must list every partition:
    /// there are no leading values, one of them is blank, or escaping produced a literal
    /// `%` that the contract cannot express.
    ///
    /// Mirrors Java `PartitionPathUtils.buildPartitionNamePrefixPattern`.
    pub(crate) fn name_prefix_pattern(&self, leading_values: &[String]) -> Option<String> {
        if leading_values.is_empty() || leading_values.len() > self.partition_keys.len() {
            return None;
        }
        let mut segments = Vec::with_capacity(leading_values.len());
        for (key, value) in self.partition_keys.iter().zip(leading_values) {
            // A value that folds to the default partition name (Java
            // `StringUtils.isNullOrWhitespaceOnly`) is not stored under its
            // literal spelling, so a prefix pattern built from it would miss the
            // data; skip pushdown and let the caller list every partition.
            // Mirrors Java `buildPartitionNamePrefixPattern`, which returns null
            // for such a value; `str::trim` folds a different whitespace set.
            if is_java_whitespace_only(value) {
                return None;
            }
            segments.push(format!(
                "{}={}",
                escape_path_name(key),
                escape_path_name(value)
            ));
        }
        let pattern = segments.join("/");
        if pattern.contains('%') {
            return None;
        }
        if leading_values.len() == self.partition_keys.len() {
            Some(pattern)
        } else {
            Some(format!("{pattern}/%"))
        }
    }

    /// Return the physical partition path relative to the table location.
    pub fn relative_path(&self, spec: &HashMap<String, String>) -> crate::Result<String> {
        if !self.only_value_in_path {
            return self.partition_name(spec);
        }
        Ok(self
            .ordered_values(spec)?
            .into_iter()
            .map(escape_path_name)
            .collect::<Vec<_>>()
            .join("/"))
    }

    /// Physical path for a leading static partition prefix. Java creates this
    /// directory even when an overwrite writes no rows. An empty spec denotes
    /// the table root; a gap or an unknown key is rejected.
    pub(crate) fn relative_prefix_path(
        &self,
        spec: &HashMap<String, String>,
    ) -> crate::Result<String> {
        if spec.len() > self.partition_keys.len() {
            return Err(crate::Error::DataInvalid {
                message: "Static partition is not a leading prefix".into(),
                source: None,
            });
        }
        let mut segments = Vec::with_capacity(spec.len());
        for key in self.partition_keys.iter().take(spec.len()) {
            let value = spec.get(key).ok_or_else(|| crate::Error::DataInvalid {
                message: format!("Static partition is missing leading key '{key}'"),
                source: None,
            })?;
            if value.is_empty() || (self.only_value_in_path && matches!(value.as_str(), "." | ".."))
            {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Partition value {value:?} cannot be used as a path component"
                    ),
                    source: None,
                });
            }
            let segment = if self.only_value_in_path {
                escape_path_name(value)
            } else {
                format!("{}={}", escape_path_name(key), escape_path_name(value))
            };
            segments.push(segment);
        }
        Ok(segments.join("/"))
    }

    /// Discover complete raw partition specs from the table directory, sorted and deduplicated.
    /// Skips hidden or non-matching entries; a malformed or non-canonical segment is an error.
    pub async fn discover(
        &self,
        file_io: &FileIO,
        table_path: &str,
        default_partition_name: &str,
    ) -> crate::Result<Vec<HashMap<String, String>>> {
        let default_partition_path_name = self
            .only_value_in_path
            .then(|| escape_path_name(default_partition_name));
        let mut frontier = vec![(table_path.trim_end_matches('/').to_string(), HashMap::new())];
        for key in &self.partition_keys {
            let mut next = Vec::new();
            for (path, spec) in frontier {
                let statuses = match file_io.list_status(&path).await {
                    Ok(statuses) => statuses,
                    Err(error) if is_storage_not_found(&error) => continue,
                    Err(error) => return Err(error),
                };
                for status in statuses {
                    if !status.is_dir {
                        continue;
                    }
                    let Some(segment) = last_path_segment(&status.path) else {
                        continue;
                    };
                    let is_value_only_default =
                        default_partition_path_name.as_deref() == Some(segment);
                    if (segment.starts_with('.') || segment.starts_with('_'))
                        && !is_value_only_default
                    {
                        continue;
                    }
                    let Some(value) = self.partition_value_from_segment(key, segment)? else {
                        continue;
                    };
                    let mut child_spec = spec.clone();
                    child_spec.insert(key.clone(), value);
                    next.push((status.path.trim_end_matches('/').to_string(), child_spec));
                }
            }
            frontier = next;
        }

        let mut partitions = frontier
            .into_iter()
            .map(|(_, spec)| Ok((self.partition_name(&spec)?, spec)))
            .collect::<crate::Result<Vec<_>>>()?;
        partitions.sort_by(|left, right| left.0.cmp(&right.0));
        partitions.dedup_by(|left, right| left.0 == right.0);
        Ok(partitions.into_iter().map(|(_, spec)| spec).collect())
    }

    fn ordered_values<'a>(&self, spec: &'a HashMap<String, String>) -> crate::Result<Vec<&'a str>> {
        if spec.len() != self.partition_keys.len() {
            return Err(crate::Error::DataInvalid {
                message: self.invalid_partition_keys_message(spec),
                source: None,
            });
        }

        let mut values = Vec::with_capacity(self.partition_keys.len());
        for key in &self.partition_keys {
            let Some(value) = spec.get(key).map(String::as_str) else {
                return Err(crate::Error::DataInvalid {
                    message: self.invalid_partition_keys_message(spec),
                    source: None,
                });
            };
            if value.is_empty() || (self.only_value_in_path && matches!(value, "." | "..")) {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Partition value {value:?} cannot be used as a partition path component"
                    ),
                    source: None,
                });
            }
            values.push(value);
        }
        Ok(values)
    }

    fn invalid_partition_keys_message(&self, spec: &HashMap<String, String>) -> String {
        let mut actual_keys = spec.keys().collect::<Vec<_>>();
        actual_keys.sort();
        format!(
            "Partition spec must contain exactly keys {:?}, but contains {actual_keys:?}",
            self.partition_keys
        )
    }

    fn partition_value_from_segment(
        &self,
        key: &str,
        segment: &str,
    ) -> crate::Result<Option<String>> {
        let value = if self.only_value_in_path {
            decode_canonical_path_name(segment)?
        } else {
            let Some((segment_key, value)) = segment.split_once('=') else {
                return Ok(None);
            };
            let decoded_key = decode_canonical_path_name(segment_key)?;
            if decoded_key != key {
                return Ok(None);
            }
            decode_canonical_path_name(value)?
        };
        Ok(Some(value))
    }
}

fn decode_canonical_path_name(value: &str) -> crate::Result<String> {
    let decoded = unescape_path_name(value).ok_or_else(|| crate::Error::DataInvalid {
        message: format!("Invalid escaped partition path segment {value:?}"),
        source: None,
    })?;
    let canonical = escape_path_name(&decoded);
    if canonical != value {
        return Err(crate::Error::DataInvalid {
            message: format!(
                "Partition path segment {value:?} cannot round-trip through catalog metadata; \
                 its canonical escaped form is {canonical:?}"
            ),
            source: None,
        });
    }
    Ok(decoded)
}

/// Parse a raw Format Table partition value from a path or catalog registration.
pub fn parse_format_partition_value(value: &str, data_type: &DataType) -> Option<Datum> {
    match data_type {
        DataType::Boolean(_) => parse_partition_bool(value).map(Datum::Bool),
        DataType::TinyInt(_) => value.parse::<i8>().ok().map(Datum::TinyInt),
        DataType::SmallInt(_) => value.parse::<i16>().ok().map(Datum::SmallInt),
        DataType::Int(_) => value.parse::<i32>().ok().map(Datum::Int),
        DataType::BigInt(_) => value.parse::<i64>().ok().map(Datum::Long),
        DataType::Float(_) => parse_partition_spec_value(value, data_type).ok().flatten(),
        DataType::Double(_) => parse_java_float(value, false).ok().map(Datum::Double),
        DataType::Char(_) | DataType::VarChar(_) => Some(Datum::String(value.to_string())),
        DataType::Date(_) => parse_partition_date(value).map(Datum::Date),
        DataType::Binary(_)
        | DataType::VarBinary(_)
        | DataType::Decimal(_)
        | DataType::Time(_)
        | DataType::Timestamp(_)
        | DataType::LocalZonedTimestamp(_) => {
            parse_partition_spec_value(value, data_type).ok().flatten()
        }
        _ => None,
    }
}

/// Format a typed value for Format Table partition metadata and paths.
pub fn format_partition_value(
    datum: &Datum,
    data_type: &DataType,
    default_partition_name: &str,
    legacy_partition_name: bool,
) -> Option<String> {
    match (datum, data_type) {
        (Datum::Bool(value), DataType::Boolean(_)) => Some(value.to_string()),
        (Datum::TinyInt(value), DataType::TinyInt(_)) => Some(value.to_string()),
        (Datum::SmallInt(value), DataType::SmallInt(_)) => Some(value.to_string()),
        (Datum::Int(value), DataType::Int(_)) => Some(value.to_string()),
        (Datum::Long(value), DataType::BigInt(_)) => Some(value.to_string()),
        (Datum::Float(value), DataType::Float(_)) => Some(format_java_float(*value)),
        (Datum::Double(value), DataType::Double(_)) => Some(format_java_double(*value)),
        (Datum::String(value), DataType::Char(_) | DataType::VarChar(_)) => {
            // Fold to the default partition name exactly when Java
            // `InternalRowPartitionComputer` does (`isNullOrWhitespaceOnly`), so
            // the directory matches cross-engine; `str::trim` uses a different
            // whitespace set (folds NBSP, keeps U+001C-U+001F).
            if is_java_whitespace_only(value) {
                Some(default_partition_name.to_string())
            } else {
                Some(value.clone())
            }
        }
        (Datum::Date(value), DataType::Date(_)) => {
            if legacy_partition_name {
                Some(value.to_string())
            } else {
                format_partition_date(*value)
            }
        }
        (Datum::Decimal { .. } | Datum::Decimal256 { .. }, DataType::Decimal(_))
        | (Datum::Time(_), DataType::Time(_))
        | (Datum::Timestamp { .. }, DataType::Timestamp(_))
        | (Datum::LocalZonedTimestamp { .. }, DataType::LocalZonedTimestamp(_)) => {
            // Writer, scan pruning and commit must agree on the same path,
            // including the default time zone and legacy partition names.
            let mut row = crate::spec::BinaryRowBuilder::new(1);
            row.write_datum(0, datum, data_type);
            crate::spec::format_row_partition_value(
                &row.build(),
                0,
                data_type,
                default_partition_name,
                legacy_partition_name,
            )
            .ok()
        }
        _ => None,
    }
}

/// Accept the boolean spellings Java accepts, so a partition another engine registered as
/// `TRUE`, `t`, `yes` or `1` reads back here instead of failing as invalid metadata.
///
/// Mirrors Java `BinaryStringUtils.toBoolean`.
fn parse_partition_bool(value: &str) -> Option<bool> {
    const TRUE_VALUES: [&str; 5] = ["t", "true", "y", "yes", "1"];
    const FALSE_VALUES: [&str; 5] = ["f", "false", "n", "no", "0"];
    if TRUE_VALUES
        .iter()
        .any(|candidate| value.eq_ignore_ascii_case(candidate))
    {
        return Some(true);
    }
    if FALSE_VALUES
        .iter()
        .any(|candidate| value.eq_ignore_ascii_case(candidate))
    {
        return Some(false);
    }
    None
}

fn parse_partition_date(value: &str) -> Option<i32> {
    if let Ok(epoch_days) = value.parse::<i32>() {
        return Some(epoch_days);
    }
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d").ok()?;
    let epoch = NaiveDate::from_num_days_from_ce_opt(UNIX_EPOCH_DAYS_FROM_CE)?;
    date.signed_duration_since(epoch).num_days().try_into().ok()
}

fn format_partition_date(epoch_days: i32) -> Option<String> {
    NaiveDate::from_num_days_from_ce_opt(epoch_days.checked_add(UNIX_EPOCH_DAYS_FROM_CE)?)
        .map(|date| date.format("%Y-%m-%d").to_string())
}

pub(crate) fn is_storage_not_found(error: &crate::Error) -> bool {
    matches!(
        error,
        crate::Error::IoUnexpected { source, .. }
            if source.kind() == opendal::ErrorKind::NotFound
    )
}

fn last_path_segment(path: &str) -> Option<&str> {
    path.trim_end_matches('/').rsplit('/').next()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{BooleanType, DateType, DoubleType, FloatType, VarCharType};

    #[test]
    fn temporal_format_partitions_round_trip() {
        use crate::spec::{LocalZonedTimestampType, TimeType, TimestampType};
        for (ty, value) in [
            (DataType::Time(TimeType::new(3).unwrap()), "12:34:56.123"),
            (
                DataType::Timestamp(TimestampType::new(6).unwrap()),
                "2024-01-01 00:00:00.123456",
            ),
            (
                DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3).unwrap()),
                "2024-01-01 12:34:56.123",
            ),
        ] {
            let datum = parse_format_partition_value(value, &ty).unwrap();
            assert_eq!(
                format_partition_value(&datum, &ty, "DEFAULT", false).as_deref(),
                Some(value)
            );
        }
        let time = DataType::Time(TimeType::new(3).unwrap());
        assert_eq!(
            parse_format_partition_value("1001", &time),
            Some(Datum::Time(1001))
        );
        assert_eq!(
            format_partition_value(&Datum::Time(1001), &time, "DEFAULT", true).as_deref(),
            Some("1001")
        );
    }

    #[test]
    fn test_parse_format_partition_value() {
        let bytes = DataType::VarBinary(crate::spec::VarBinaryType::new(32).unwrap());
        assert_eq!(
            parse_format_partition_value("abc", &bytes),
            Some(Datum::Bytes(b"abc".to_vec()))
        );
        assert_eq!(
            parse_format_partition_value("true", &DataType::Boolean(BooleanType::new())),
            Some(Datum::Bool(true))
        );
        assert_eq!(
            parse_format_partition_value("2026-07-22", &DataType::Date(DateType::new())),
            Some(Datum::Date(20_656))
        );
        assert_eq!(
            parse_format_partition_value("20656", &DataType::Date(DateType::new())),
            Some(Datum::Date(20_656))
        );
        let float = DataType::Float(FloatType::new());
        let double = DataType::Double(DoubleType::new());
        for (text, value) in [("0.1", 0.1), ("1.0E-4", 0.0001), ("-2.5", -2.5)] {
            assert_eq!(
                parse_format_partition_value(text, &float),
                Some(Datum::Float(value as f32))
            );
            assert_eq!(
                parse_format_partition_value(text, &double),
                Some(Datum::Double(value))
            );
        }
        assert_eq!(
            parse_format_partition_value("0.10000000149011612", &float),
            Some(Datum::Float(0.1))
        );
        for (text, value) in [
            ("16777217", 16_777_217.0),
            ("1.23456789", 1.23456789),
            ("1e39", 1e39),
            ("1e-50", 1e-50),
        ] {
            assert_eq!(parse_format_partition_value(text, &float), None, "{text}");
            assert_eq!(
                parse_format_partition_value(text, &double),
                Some(Datum::Double(value))
            );
        }
        assert_eq!(parse_format_partition_value("invalid", &float), None);
        assert_eq!(parse_format_partition_value("invalid", &double), None);
    }

    #[test]
    fn test_parse_format_partition_bool_accepts_every_java_spelling() {
        let boolean = DataType::Boolean(BooleanType::new());
        for value in ["t", "T", "true", "TRUE", "True", "y", "YES", "1"] {
            assert_eq!(
                parse_format_partition_value(value, &boolean),
                Some(Datum::Bool(true)),
                "{value} should read as true"
            );
        }
        for value in ["f", "F", "false", "FALSE", "False", "n", "NO", "0"] {
            assert_eq!(
                parse_format_partition_value(value, &boolean),
                Some(Datum::Bool(false)),
                "{value} should read as false"
            );
        }
        for value in ["", "2", "tru", "yes please", "null"] {
            assert_eq!(
                parse_format_partition_value(value, &boolean),
                None,
                "{value} is not a boolean"
            );
        }
    }

    #[test]
    fn test_partition_paths_escape_values_and_honor_layout() {
        let spec = HashMap::from([
            ("dt".to_string(), "2026/07=22".to_string()),
            ("hour".to_string(), "10".to_string()),
        ]);

        let keyed = FormatTablePartitionPaths::new(["dt", "hour"], false);
        assert_eq!(
            keyed.partition_name(&spec).unwrap(),
            "dt=2026%2F07%3D22/hour=10"
        );
        assert_eq!(
            keyed.relative_path(&spec).unwrap(),
            "dt=2026%2F07%3D22/hour=10"
        );

        let value_only = FormatTablePartitionPaths::new(["dt", "hour"], true);
        assert_eq!(
            value_only.partition_name(&spec).unwrap(),
            "dt=2026%2F07%3D22/hour=10"
        );
        assert_eq!(
            value_only.relative_path(&spec).unwrap(),
            "2026%2F07%3D22/10"
        );

        // A spec that does not name exactly the partition keys has no path.
        let missing_hour = HashMap::from([("dt".to_string(), "a".to_string())]);
        assert!(keyed.relative_path(&missing_hour).is_err());
        let traversal = HashMap::from([
            ("dt".to_string(), "..".to_string()),
            ("hour".to_string(), "10".to_string()),
        ]);
        assert!(value_only.relative_path(&traversal).is_err());
    }

    #[test]
    fn test_relative_static_partition_prefix_path() {
        let keyed = FormatTablePartitionPaths::new(["dt", "hour"], false);
        let values = FormatTablePartitionPaths::new(["dt", "hour"], true);
        let empty = HashMap::new();
        assert_eq!(keyed.relative_prefix_path(&empty).unwrap(), "");
        assert_eq!(values.relative_prefix_path(&empty).unwrap(), "");
        let prefix = HashMap::from([("dt".to_string(), "a/b".to_string())]);
        assert_eq!(keyed.relative_prefix_path(&prefix).unwrap(), "dt=a%2Fb");
        assert_eq!(values.relative_prefix_path(&prefix).unwrap(), "a%2Fb");
        let gap = HashMap::from([("hour".to_string(), "12".to_string())]);
        assert!(keyed.relative_prefix_path(&gap).is_err());
        let unknown = HashMap::from([("other".to_string(), "x".to_string())]);
        assert!(values.relative_prefix_path(&unknown).is_err());
        let invalid = HashMap::from([("dt".to_string(), "..".to_string())]);
        assert!(values.relative_prefix_path(&invalid).is_err());
    }

    #[test]
    fn test_name_prefix_pattern() {
        let paths = FormatTablePartitionPaths::new(["dt".to_string(), "hh".to_string()], false);

        // A complete prefix names one partition, a shorter one takes the wildcard.
        assert_eq!(
            paths.name_prefix_pattern(&["20260722".to_string(), "10".to_string()]),
            Some("dt=20260722/hh=10".to_string())
        );
        assert_eq!(
            paths.name_prefix_pattern(&["20260722".to_string()]),
            Some("dt=20260722/%".to_string())
        );

        // The physical layout never changes the pattern: catalog names are always key=value.
        let value_only = FormatTablePartitionPaths::new(["dt".to_string(), "hh".to_string()], true);
        assert_eq!(
            value_only.name_prefix_pattern(&["20260722".to_string()]),
            Some("dt=20260722/%".to_string())
        );

        // Nothing to push down.
        assert_eq!(paths.name_prefix_pattern(&[]), None);
        assert_eq!(paths.name_prefix_pattern(&["  ".to_string()]), None);
        assert_eq!(
            paths.name_prefix_pattern(&["a".to_string(), "b".to_string(), "c".to_string()]),
            None
        );

        // Escaping a value would inject the pattern's only wildcard, so pushdown is skipped
        // rather than silently widened.
        assert_eq!(paths.name_prefix_pattern(&["2026/07".to_string()]), None);
    }

    #[test]
    fn test_storage_not_found_matches_only_not_found() {
        for (kind, expected) in [
            (opendal::ErrorKind::NotFound, true),
            (opendal::ErrorKind::PermissionDenied, false),
        ] {
            let error = crate::Error::IoUnexpected {
                message: "list partition directory".to_string(),
                source: Box::new(opendal::Error::new(kind, "test")),
            };
            assert_eq!(is_storage_not_found(&error), expected);
        }
    }

    #[test]
    fn test_format_floating_point_partition_values() {
        let float = DataType::Float(FloatType::new());
        let double = DataType::Double(DoubleType::new());
        let default = "__DEFAULT_PARTITION__";
        for (value, expected) in [
            (0.1, "0.1"),
            (0.0001, "1.0E-4"),
            (1.0, "1.0"),
            (-0.0, "-0.0"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            assert_eq!(
                format_partition_value(&Datum::Float(value as f32), &float, default, false),
                Some(expected.to_string())
            );
            assert_eq!(
                format_partition_value(&Datum::Double(value), &double, default, false),
                Some(expected.to_string())
            );
        }
    }

    #[test]
    fn test_format_partition_value_folds_java_whitespace_only() {
        let varchar = DataType::VarChar(VarCharType::string_type());
        let default = "__DEFAULT_PARTITION__";

        // U+00A0 (non-breaking space) is not `Character.isWhitespace` in Java, so
        // it stays a real partition value. `str::trim` would wrongly fold it to
        // the default and diverge from a Java-written directory.
        assert_eq!(
            format_partition_value(
                &Datum::String("\u{00A0}".to_string()),
                &varchar,
                default,
                false
            ),
            Some("\u{00A0}".to_string())
        );

        // U+001C (file separator) is `Character.isWhitespace` in Java, so it folds
        // to the default. `str::trim` keeps it, which would produce a literal
        // directory Java never writes.
        assert_eq!(
            format_partition_value(
                &Datum::String("\u{001C}".to_string()),
                &varchar,
                default,
                false
            ),
            Some(default.to_string())
        );

        // U+180E is whitespace only on legacy JDK 8 (Unicode 6.2); a modern JVM
        // (Java 11/17) treats it as a format character and keeps it literal, so a
        // `dt=<U+180E>` directory written by a modern JVM stays matchable.
        assert_eq!(
            format_partition_value(
                &Datum::String("\u{180E}".to_string()),
                &varchar,
                default,
                false
            ),
            Some("\u{180E}".to_string())
        );

        // An ASCII-blank value folds under both rules; a normal value is kept.
        assert_eq!(
            format_partition_value(&Datum::String("   ".to_string()), &varchar, default, false),
            Some(default.to_string())
        );
        assert_eq!(
            format_partition_value(&Datum::String("dt".to_string()), &varchar, default, false),
            Some("dt".to_string())
        );
    }
}
