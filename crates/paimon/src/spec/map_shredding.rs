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

//! Table-level MAP layout validation, mirroring Java SchemaValidation.

use super::{CoreOptions, DataField, DataType};
use crate::{Error, Result};
use std::collections::{HashMap, HashSet};

// Bound both configured physical schemas and untrusted footer metadata.
pub(crate) const MAX_SHARED_SHREDDING_NUM_COLUMNS: usize = 16 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ColumnPlacement {
    Plain,
    Sequential,
    Lru,
}

pub(crate) fn column_placement(
    options: &HashMap<String, String>,
    name: &str,
) -> Result<ColumnPlacement> {
    let key = format!("fields.{name}.map.shared-shredding.column-placement-policy");
    match options
        .get(&key)
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
        .unwrap_or("lru")
    {
        "plain" => Ok(ColumnPlacement::Plain),
        "sequential" => Ok(ColumnPlacement::Sequential),
        "lru" => Ok(ColumnPlacement::Lru),
        value => Err(invalid(format!(
            "Invalid value '{value}' for {key}: expected plain, sequential or lru"
        ))),
    }
}

pub(crate) fn max_columns(options: &HashMap<String, String>, name: &str) -> Result<usize> {
    let key = format!("fields.{name}.map.shared-shredding.max-columns");
    let value = options.get(&key).map(String::as_str).unwrap_or("256");
    let columns = value
        .parse::<i32>()
        .ok()
        .filter(|&n| n > 0)
        .map(|n| n as usize)
        .ok_or_else(|| invalid(format!("{key} must be a positive integer, got '{value}'")))?;
    if columns > MAX_SHARED_SHREDDING_NUM_COLUMNS {
        return Err(invalid(format!(
            "{key} exceeds the supported maximum of {MAX_SHARED_SHREDDING_NUM_COLUMNS}: {columns}"
        )));
    }
    Ok(columns)
}

pub(crate) fn validate(fields: &[DataField], options: &HashMap<String, String>) -> Result<()> {
    validate_with_format(fields, options, |key, value| {
        if !value.is_empty()
            && !value.eq_ignore_ascii_case("parquet")
            && !value.eq_ignore_ascii_case("orc")
        {
            return Err(invalid(format!(
                "MAP shared-shredding only supports parquet/orc file formats, but {key} is {}.",
                value.to_ascii_lowercase()
            )));
        }
        Ok(())
    })
}

pub(crate) fn validate_write(
    fields: &[DataField],
    options: &HashMap<String, String>,
) -> Result<()> {
    validate_with_format(fields, options, validate_write_format)
}

fn validate_with_format(
    fields: &[DataField],
    options: &HashMap<String, String>,
    validate_format: fn(&str, &str) -> Result<()>,
) -> Result<()> {
    let mut active = false;
    for (key, value) in options {
        let Some(name) = key
            .strip_prefix("fields.")
            .and_then(|s| s.strip_suffix(".map.storage-layout"))
        else {
            continue;
        };
        let field = fields.iter().find(|f| f.name() == name)
            .ok_or_else(|| invalid(format!("Column '{name}' is configured with map.storage-layout but does not exist in table schema")))?;
        let DataType::Map(map) = field.data_type() else {
            return Err(invalid(format!(
                "Column '{name}' is configured with map.storage-layout but its type is not MAP"
            )));
        };
        match value.to_ascii_lowercase().as_str() {
            "default" => continue,
            "shared-shredding" => {}
            _ => {
                return Err(invalid(format!(
                    "Invalid value '{value}' for {key}: expected default or shared-shredding"
                )))
            }
        }
        active = true;
        if !matches!(map.key_type(), DataType::VarChar(_)) {
            return Err(invalid(format!(
                "Column '{name}' shared-shredding requires MAP<STRING NOT NULL, T>"
            )));
        }
        if map.key_type().is_nullable() {
            return Err(invalid(format!(
                "Column '{name}' shared-shredding map key type is nullable"
            )));
        }
        max_columns(options, name)?;
        column_placement(options, name)?;
        for (label, predicate) in [
            ("BLOB", is_blob as fn(&DataType) -> bool),
            ("VECTOR", is_vector as fn(&DataType) -> bool),
        ] {
            if contains(map.value_type(), predicate) {
                return Err(invalid(format!(
                    "MAP shared-shredding cannot contain {label} fields"
                )));
            }
        }
    }
    if !active {
        return Ok(());
    }
    for (label, predicate) in [
        ("Variant", is_variant as fn(&DataType) -> bool),
        ("MULTISET", is_multiset as fn(&DataType) -> bool),
    ] {
        if fields.iter().any(|f| contains(f.data_type(), predicate)) {
            return Err(invalid(format!(
                "MAP shared-shredding cannot be used with {label} fields"
            )));
        }
    }
    if CoreOptions::new(options).bucket() == -2 {
        return Err(invalid(
            "MAP shared-shredding does not support postpone bucket mode",
        ));
    }
    validate_file_options(options, "file.format", validate_format)?;
    validate_file_options(options, "file.compression", validate_compression)
}

pub(super) fn validate_file_options(
    options: &HashMap<String, String>,
    key: &str,
    validate: fn(&str, &str) -> Result<()>,
) -> Result<()> {
    // Java compares scalar formats case-insensitively without trimming them.
    if let Some(value) = options.get(key) {
        // Java resolves a factory for the main format even when explicitly empty.
        if key == "file.format" && value.is_empty() {
            return Err(invalid("file.format must not be empty"));
        }
        validate(key, value)?;
    }

    let per_level = format!("{key}.per.level");
    let mut seen = HashSet::new();
    let mut validate_level = |level: &str, value: &str| {
        let level = level
            .parse::<i32>()
            .map_err(|_| invalid(format!("Invalid level '{level}' in {per_level}")))?;
        if !seen.insert(level) {
            return Err(invalid(format!("Duplicate level {level} in {per_level}")));
        }
        validate(&format!("{per_level}.{level}"), value)
    };
    // Java Options gives the inline map precedence over all prefixed entries.
    if let Some(raw) = options.get(&per_level) {
        let malformed = || {
            invalid(format!(
                "Could not parse value '{raw}' for key '{per_level}'."
            ))
        };
        for entry in split_escaped(raw, ',').ok_or_else(malformed)? {
            let pair = split_escaped(&entry, ':').ok_or_else(malformed)?;
            let [level, value] = pair.as_slice() else {
                return Err(malformed());
            };
            validate_level(level, value)?;
        }
    } else {
        let prefix = format!("{per_level}.");
        for (name, value) in options {
            if let Some(level) = name.strip_prefix(&prefix) {
                validate_level(level, value)?;
            }
        }
    }

    let changelog = format!("changelog-{key}");
    if let Some(value) = options.get(&changelog) {
        validate(&changelog, value)?;
    }
    Ok(())
}

// Java StructuredOptionsSplitter trims unquoted tokens and escapes quotes by doubling them.
fn split_escaped(mut input: &str, delimiter: char) -> Option<Vec<String>> {
    let mut tokens = Vec::new();
    input = input.trim_start();
    while let Some(first) = input.chars().next() {
        if first == delimiter {
            input = input[first.len_utf8()..].trim_start();
            if input.starts_with(delimiter) {
                tokens.push(String::new());
            }
        } else if matches!(first, '\'' | '"') {
            let mut token = String::new();
            input = &input[1..];
            loop {
                let (part, rest) = input.split_once(first)?;
                token.push_str(part);
                if let Some(tail) = rest.strip_prefix(first) {
                    token.push(first);
                    input = tail;
                } else {
                    input = rest.trim_start();
                    break;
                }
            }
            if !input.is_empty() && !input.starts_with(delimiter) {
                return None;
            }
            tokens.push(token);
        } else {
            let (token, rest) = input.split_at(input.find(delimiter).unwrap_or(input.len()));
            tokens.push(token.trim_end().to_owned());
            input = rest;
        }
    }
    Some(tokens)
}

// Rust can read Java's ORC layout but only writes shared-shredding MAPs to Parquet.
pub(crate) fn validate_write_format(key: &str, value: &str) -> Result<()> {
    if !value.is_empty() && !value.eq_ignore_ascii_case("parquet") {
        return Err(invalid(format!(
            "Rust MAP shared-shredding only supports parquet file format, but {key} is {value}"
        )));
    }
    Ok(())
}

fn validate_compression(key: &str, value: &str) -> Result<()> {
    if !matches!(
        value.to_ascii_lowercase().as_str(),
        "" | "none" | "lz4" | "zstd"
    ) {
        return Err(invalid(format!(
            "MAP shared-shredding only supports none/lz4/zstd compression, but {key} is {value}"
        )));
    }
    Ok(())
}

fn is_blob(t: &DataType) -> bool {
    matches!(t, DataType::Blob(_))
}
fn is_vector(t: &DataType) -> bool {
    matches!(t, DataType::Vector(_))
}
fn is_variant(t: &DataType) -> bool {
    matches!(t, DataType::Variant(_))
}
fn is_multiset(t: &DataType) -> bool {
    matches!(t, DataType::Multiset(_))
}

pub(super) fn contains(t: &DataType, predicate: fn(&DataType) -> bool) -> bool {
    if predicate(t) {
        return true;
    }
    match t {
        DataType::Array(a) => contains(a.element_type(), predicate),
        DataType::Multiset(m) => contains(m.element_type(), predicate),
        DataType::Map(m) => {
            contains(m.key_type(), predicate) || contains(m.value_type(), predicate)
        }
        DataType::Row(r) => r
            .fields()
            .iter()
            .any(|f| contains(f.data_type(), predicate)),
        _ => false,
    }
}

fn invalid(message: impl Into<String>) -> Error {
    Error::ConfigInvalid {
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{IntType, MapType, Schema, VarCharType};

    fn fields() -> Vec<DataField> {
        vec![
            DataField::new(0, "id".into(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "tags".into(),
                DataType::Map(MapType::new(
                    DataType::VarChar(VarCharType::string_type())
                        .copy_with_nullable(false)
                        .unwrap(),
                    DataType::Int(IntType::new()),
                )),
            ),
        ]
    }
    fn options() -> HashMap<String, String> {
        HashMap::from([
            (
                "fields.tags.map.storage-layout".into(),
                "shared-shredding".into(),
            ),
            ("file.compression".into(), "zstd".into()),
        ])
    }
    #[test]
    fn rejects_invalid_map_table_options() {
        for (key, value, expected) in [
            (
                "fields.missing.map.storage-layout",
                "default",
                "does not exist",
            ),
            ("fields.id.map.storage-layout", "default", "not MAP"),
            ("fields.tags.map.storage-layout", "typo", "expected default"),
            (
                "fields.tags.map.shared-shredding.max-columns",
                "0",
                "positive integer",
            ),
            (
                "fields.tags.map.shared-shredding.max-columns",
                "-1",
                "positive integer",
            ),
            (
                "fields.tags.map.shared-shredding.max-columns",
                "2147483648",
                "positive integer",
            ),
            (
                "fields.tags.map.shared-shredding.column-placement-policy",
                "random",
                "plain, sequential or lru",
            ),
            (
                "fields.tags.map.shared-shredding.max-columns",
                "16385",
                "supported maximum of 16384",
            ),
            ("bucket", "-2", "postpone"),
            ("file.format", "", "file.format must not be empty"),
            ("file.format", "avro", "only supports parquet"),
            ("changelog-file.format", "csv", "changelog-file.format"),
            ("file.format", " ORC ", "file.format is  orc ."),
            ("changelog-file.format", " ORC ", "only supports parquet"),
            (
                "file.format.per.level",
                "0:parquet,1:avro",
                "file.format.per.level.1 is avro",
            ),
            ("file.format.per.level.1", "avro", "only supports parquet"),
            ("file.format.per.level.0", " ORC ", "only supports parquet"),
            ("file.compression", "snappy", "none/lz4/zstd"),
            (
                "changelog-file.compression",
                "gzip",
                "changelog-file.compression",
            ),
            (
                "file.compression.per.level",
                "0:lz4,1:snappy",
                "file.compression.per.level.1 is snappy",
            ),
            ("file.compression.per.level.1", "gzip", "none/lz4/zstd"),
        ] {
            let mut options = options();
            options.insert(key.into(), value.into());
            let error = validate(&fields(), &options).unwrap_err();
            assert!(
                error.to_string().contains(expected),
                "{key}={value}: {error}"
            );
        }
    }
    #[test]
    fn validates_map_key_and_nested_value_types() {
        use crate::spec::{ArrayType, BlobType, MultisetType, VariantType};
        let mut f = fields();
        f[1] = DataField::new(
            1,
            "tags".into(),
            DataType::Map(MapType::new(
                DataType::VarChar(VarCharType::string_type()),
                DataType::Int(IntType::new()),
            )),
        );
        assert!(validate(&f, &options())
            .unwrap_err()
            .to_string()
            .contains("nullable"));
        f[1] = DataField::new(
            1,
            "tags".into(),
            DataType::Map(MapType::new(
                DataType::Int(IntType::new()),
                DataType::Int(IntType::new()),
            )),
        );
        assert!(validate(&f, &options())
            .unwrap_err()
            .to_string()
            .contains("STRING NOT NULL"));
        for (data_type, message) in [
            (DataType::Blob(BlobType::new()), "BLOB"),
            (DataType::Variant(VariantType::new()), "Variant"),
            (
                DataType::Multiset(MultisetType::new(DataType::Int(IntType::new()))),
                "MULTISET",
            ),
        ] {
            f[1] = DataField::new(
                1,
                "tags".into(),
                DataType::Map(MapType::new(
                    DataType::VarChar(VarCharType::string_type())
                        .copy_with_nullable(false)
                        .unwrap(),
                    DataType::Array(ArrayType::new(data_type)),
                )),
            );
            assert!(validate(&f, &options())
                .unwrap_err()
                .to_string()
                .contains(message));
        }
    }
    #[test]
    fn accepts_valid_map_schema_and_policies() {
        let mut builder = Schema::builder();
        for field in fields() {
            builder = builder.column(field.name(), field.data_type().clone());
        }
        for (key, value) in options() {
            builder = builder.option(key, value);
        }
        assert!(builder.build().is_ok());
        assert_eq!(
            column_placement(&HashMap::new(), "tags").unwrap(),
            ColumnPlacement::Lru
        );
        for policy in ["plain", "sequential", "lru", "LRU"] {
            let mut options = options();
            options.insert(
                "fields.tags.map.shared-shredding.column-placement-policy".into(),
                policy.into(),
            );
            validate(&fields(), &options).unwrap();
        }
        let mut uppercase = options();
        uppercase.insert(
            "file.format.per.level".into(),
            "0: PARQUET ,1: parquet".into(),
        );
        uppercase.insert(
            "file.compression.per.level".into(),
            "0: LZ4 ,1: ZSTD".into(),
        );
        uppercase.insert(
            "fields.tags.map.shared-shredding.max-columns".into(),
            "16384".into(),
        );
        validate(&fields(), &uppercase).unwrap();
        let mut inactive = options();
        inactive.insert("fields.tags.map.storage-layout".into(), "default".into());
        inactive.insert("file.compression".into(), "snappy".into());
        inactive.insert("file.format".into(), "orc".into());
        validate(&fields(), &inactive).unwrap();
    }

    #[test]
    fn rejects_invalid_level_maps() {
        for (key, value) in [
            ("file.format.per.level", "hot:orc"),
            ("file.format.per.level", "0:orc,1"),
            ("file.format.per.level", "1:parquet,1:orc"),
            ("file.format.per.level", "0:"),
            ("file.format.per.level", "0:orc,,1:parquet"),
            ("file.format.per.level", "0:'orc"),
            ("file.format.per.level", "0:'orc'x"),
            ("file.format.per.level", "0:' orc '"),
            ("file.format.per.level.hot", "parquet"),
            ("file.compression.per.level", "1:lz4,01:zstd"),
            ("file.compression.per.level.2147483648", "zstd"),
        ] {
            let mut options = options();
            options.insert(key.into(), value.into());
            let error = validate(&fields(), &options).unwrap_err();
            assert!(
                error.to_string().contains("per.level"),
                "{key}={value}: {error}"
            );
        }
    }

    #[test]
    fn empty_format_overrides_are_allowed() {
        let mut options = options();
        options.insert("changelog-file.format".into(), String::new());
        options.insert("file.format.per.level.0".into(), String::new());
        validate(&fields(), &options).unwrap();
        validate_write(&fields(), &options).unwrap();
    }

    #[test]
    fn inline_level_maps_take_precedence_over_prefixed_options() {
        let mut options = options();
        options.insert("file.format.per.level".into(), "0:parquet".into());
        options.insert("file.format.per.level.1".into(), "orc".into());
        options.insert("file.compression.per.level".into(), "1:lz4".into());
        options.insert("file.compression.per.level.2".into(), "snappy".into());
        validate(&fields(), &options).unwrap();
        validate_write(&fields(), &options).unwrap();
    }

    #[test]
    fn orc_map_shredding_is_valid_for_catalogs_but_not_writes() {
        for (key, value) in [
            ("file.format", "orc"),
            ("changelog-file.format", "orc"),
            ("file.format.per.level", "0:parquet,1: ORC"),
            ("file.format.per.level", "1:'orc'"),
            ("file.format.per.level", "'0:''ORC''',1:\"parquet\""),
            ("file.format.per.level.0", "ORC"),
        ] {
            let mut builder = Schema::builder();
            for field in fields() {
                builder = builder.column(field.name(), field.data_type().clone());
            }
            for (option, value) in options() {
                builder = builder.option(option, value);
            }
            let schema = builder.option(key, value).build().unwrap();
            let error = validate_write(schema.fields(), schema.options()).unwrap_err();
            assert!(
                error.to_string().contains("only supports parquet"),
                "{error}"
            );
        }
    }
}
