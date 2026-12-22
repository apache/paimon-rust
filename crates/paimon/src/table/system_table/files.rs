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

//! Mirrors Java [FilesTable](https://github.com/apache/paimon/blob/release-1.4/paimon-core/src/main/java/org/apache/paimon/table/system/FilesTable.java).

use std::collections::{hash_map::Entry, BTreeMap, HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use crate::spec::{BinaryRow, DataField, DataFileMeta, DataType, TableSchema};
use crate::table::{DataSplit, Table};
use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::{
    ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMillisecondArray,
};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef, TimeUnit};

use super::row_string_cast::{
    format_row_as_java_array_string, format_row_as_java_cast_string,
    format_row_field_as_java_object_string,
};

use crate::Result;

pub(super) fn key_ranges_schema() -> SchemaRef {
    let files = files_schema();
    let mut fields = files.fields()[..10].to_vec();
    fields.push(files.field(18).clone().into());
    Arc::new(Schema::new(fields))
}

pub(super) fn files_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("partition", ArrowDataType::Utf8, true),
                Field::new("bucket", ArrowDataType::Int32, false),
                Field::new("file_path", ArrowDataType::Utf8, false),
                Field::new("file_format", ArrowDataType::Utf8, false),
                Field::new("schema_id", ArrowDataType::Int64, false),
                Field::new("level", ArrowDataType::Int32, false),
                Field::new("record_count", ArrowDataType::Int64, false),
                Field::new("file_size_in_bytes", ArrowDataType::Int64, false),
                Field::new("min_key", ArrowDataType::Utf8, true),
                Field::new("max_key", ArrowDataType::Utf8, true),
                Field::new("null_value_counts", ArrowDataType::Utf8, false),
                Field::new("min_value_stats", ArrowDataType::Utf8, false),
                Field::new("max_value_stats", ArrowDataType::Utf8, false),
                Field::new("min_sequence_number", ArrowDataType::Int64, true),
                Field::new("max_sequence_number", ArrowDataType::Int64, true),
                Field::new(
                    "creation_time",
                    ArrowDataType::Timestamp(TimeUnit::Millisecond, None),
                    true,
                ),
                Field::new("deleteRowCount", ArrowDataType::Int64, true),
                Field::new("file_source", ArrowDataType::Utf8, true),
                Field::new("first_row_id", ArrowDataType::Int64, true),
                Field::new(
                    "write_cols",
                    ArrowDataType::List(Arc::new(Field::new("item", ArrowDataType::Utf8, true))),
                    true,
                ),
            ]))
        })
        .clone()
}

#[derive(Clone, Copy)]
struct FileProjection {
    min_key: bool,
    max_key: bool,
    stats: bool,
}

pub(super) async fn read(
    table: &Table,
    key_ranges: bool,
    projection: Option<&[usize]>,
    roots: Option<&FilePathRoots>,
) -> Result<RecordBatch> {
    let schema = if key_ranges {
        key_ranges_schema()
    } else {
        files_schema()
    };
    // The projection includes columns used only by the residual predicate.
    let needed = |name: &str| {
        projection.is_none_or(|indices| indices.iter().any(|&i| schema.field(i).name() == name))
    };
    let fields = FileProjection {
        min_key: needed("min_key"),
        max_key: needed("max_key"),
        stats: !key_ranges
            && (needed("null_value_counts")
                || needed("min_value_stats")
                || needed("max_value_stats")),
    };
    let rows = collect_file_rows(table, key_ranges, fields, roots).await?;
    let batch = if key_ranges {
        let mut columns = common_file_columns(&rows);
        columns.push(Arc::new(Int64Array::from_iter(
            rows.iter().map(|row| row.first_row_id),
        )));
        super::record_batch(schema.clone(), columns)?
    } else {
        file_rows_to_record_batch(&rows, fields.stats)?
    };

    Ok(batch)
}

#[derive(Debug)]
struct FileRow {
    partition: Option<String>,
    bucket: i32,
    file_path: String,
    file_format: String,
    schema_id: i64,
    level: i32,
    record_count: i64,
    file_size_in_bytes: i64,
    min_key: Option<String>,
    max_key: Option<String>,
    stats: Option<FormattedStats>,
    min_sequence_number: Option<i64>,
    max_sequence_number: Option<i64>,
    creation_time: Option<i64>,
    delete_row_count: Option<i64>,
    file_source: Option<String>,
    first_row_id: Option<i64>,
    write_cols: Option<Vec<String>>,
}

pub(super) async fn plan_files(table: &Table) -> Result<crate::table::Plan> {
    let mut scan = table.new_read_builder().new_scan().with_scan_all_files();
    if let Some(bucket) = table.schema().core_options().scan_bucket()? {
        scan = scan.with_bucket(bucket)?;
    }
    scan.plan().await
}

async fn collect_file_rows(
    table: &Table,
    key_ranges: bool,
    fields: FileProjection,
    roots: Option<&FilePathRoots>,
) -> crate::Result<Vec<FileRow>> {
    let options = table.schema().options();
    let primary = options.get("scan.primary-branch");
    let fallback = options.get("scan.fallback-branch");
    if !key_ranges {
        if let Some(branch) = primary.or(fallback) {
            if primary.is_some() && fallback.is_some() {
                return Err(super::invalid(
                    "Cannot set both scan.primary-branch and scan.fallback-branch",
                ));
            }
            return branch_file_rows(table, branch, primary.is_some(), fields, roots).await;
        }
    }
    let scan = plan_files(table).await?;
    split_rows(table, scan.splits().iter(), fields, roots, None).await
}

// A creation timestamp either selects a snapshot or filters files at the
// captured head. Defer the latter until after partition ownership is known.
async fn creation_view(table: &Table, source: &Table) -> Result<(Table, Option<i64>)> {
    let (snapshot, since) = crate::table::time_travel::apply_creation_time(
        table,
        source.schema().core_options(),
        table.resolve_read_snapshot().await?,
    )
    .await?;
    // A creation-time filter changes the scan window, not the read schema.
    Ok((table.copy_with_pinned_snapshot(snapshot.as_ref()), since))
}

/// A partition belongs to one branch. Determine ownership before applying
/// bucket, level or residual filters, even when the winning files are filtered out.
async fn branch_file_rows(
    table: &Table,
    branch: &str,
    other_first: bool,
    fields: FileProjection,
    roots: Option<&FilePathRoots>,
) -> Result<Vec<FileRow>> {
    // Catalog options and restored schemas can carry a selector without a
    // cached snapshot. Resolve it once before deriving the other branch's view.
    let resolved;
    let table = if table.travel_snapshot.is_none()
        && table.schema().core_options().has_time_travel_selector()
    {
        resolved = table.copy_with_time_travel_strict(HashMap::new()).await?;
        &resolved
    } else {
        table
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
    // Resolve an explicit timestamp on both branches independently. For a
    // branch-local snapshot ID the selected commit itself defines the cutoff.
    if let Some(current) = table.travel_snapshot() {
        // scan.version may already have overridden a same-kind selector.
        let options = table.schema().options();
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
    } else if table.travel_snapshot.is_some() {
        return Ok(Vec::new());
    }
    let bucket = options.scan_bucket()?;
    let captured;
    let (table, since, other_since) = if options.scan_file_creation_time_millis()?.is_some()
        || options.scan_creation_time_millis()?.is_some()
    {
        let ((current, since), (backup, other_since)) =
            tokio::try_join!(creation_view(table, table), creation_view(&other, table))?;
        captured = current;
        other = backup;
        (&captured, since, other_since)
    } else {
        (table, None, None)
    };
    if table.schema().partition_keys() != other.schema().partition_keys()
        || table
            .schema()
            .partition_fields()
            .iter()
            .zip(other.schema().partition_fields())
            .any(|(a, b)| a.data_type() != b.data_type())
    {
        return Err(super::invalid(
            "Incompatible partition keys across branches",
        ));
    }
    let ((first, first_since), (second, second_since)) = if other_first {
        ((&other, other_since), (table, since))
    } else {
        ((table, since), (&other, other_since))
    };
    let first_scan = first.new_read_builder().new_scan().with_scan_all_files();
    let second_scan = second.new_read_builder().new_scan().with_scan_all_files();
    let (preferred, remaining) = tokio::try_join!(first_scan.plan(), second_scan.plan())?;
    let owned: HashSet<_> = preferred
        .splits()
        .iter()
        .map(|s| s.partition().to_serialized_bytes())
        .collect();
    let selected = |s: &&DataSplit| bucket.is_none_or(|b| b == s.bucket());
    let mut rows = split_rows(
        first,
        preferred.splits().iter().filter(selected),
        fields,
        roots,
        first_since,
    )
    .await?;
    let extra = remaining
        .splits()
        .iter()
        .filter(selected)
        .filter(|s| !owned.contains(&s.partition().to_serialized_bytes()));
    rows.extend(split_rows(second, extra, fields, roots, second_since).await?);
    Ok(rows)
}

async fn split_rows<'a>(
    table: &Table,
    splits: impl Iterator<Item = &'a DataSplit>,
    fields: FileProjection,
    roots: Option<&FilePathRoots>,
    since: Option<i64>,
) -> Result<Vec<FileRow>> {
    let zone = since.map(|_| jiff::tz::TimeZone::system());
    let partition_fields = table.schema().partition_fields();
    let mut schema_cache = HashMap::new();

    let mut rows = Vec::new();
    for split in splits {
        rows.extend(
            data_split_rows(
                table,
                split,
                &partition_fields,
                &mut schema_cache,
                fields,
                roots,
                since.zip(zone.as_ref()),
            )
            .await?,
        );
    }
    Ok(rows)
}

async fn data_split_rows(
    table: &Table,
    split: &DataSplit,
    partition_fields: &[DataField],
    schema_cache: &mut HashMap<i64, Arc<TableSchema>>,
    fields: FileProjection,
    roots: Option<&FilePathRoots>,
    creation_filter: Option<(i64, &jiff::tz::TimeZone)>,
) -> crate::Result<Vec<FileRow>> {
    let partition = format_partition(split.partition(), partition_fields)?;
    let mut rows = Vec::with_capacity(split.data_files().len());
    for file in split.data_files() {
        if let Some((since, zone)) = creation_filter {
            let time = file
                .creation_time_epoch_millis_in_zone(zone)?
                .ok_or_else(|| {
                    super::invalid(format!(
                        "Missing creation time for data file '{}'",
                        file.file_name
                    ))
                })?;
            if time < since {
                continue;
            }
        }
        let mut min_key = None;
        let mut max_key = None;
        let mut stats = None;
        if fields.min_key || fields.max_key || fields.stats {
            let schema = schema_for_id(table, schema_cache, file.schema_id).await?;
            if fields.min_key || fields.max_key {
                let key_fields = key_fields_for_schema(schema);
                if fields.min_key {
                    min_key = format_key(&file.min_key, &key_fields)?;
                }
                if fields.max_key {
                    max_key = format_key(&file.max_key, &key_fields)?;
                }
            }
            if fields.stats {
                stats = Some(format_file_value_stats(
                    table.schema().fields(),
                    schema,
                    file,
                )?);
            }
        }

        rows.push(FileRow {
            partition: partition.clone(),
            bucket: split.bucket(),
            file_path: file_path(split, file, roots),
            file_format: data_file_format_identifier(&file.file_name)?,
            schema_id: file.schema_id,
            level: file.level,
            record_count: file.row_count,
            file_size_in_bytes: file.file_size,
            min_key,
            max_key,
            stats,
            min_sequence_number: Some(file.min_sequence_number),
            max_sequence_number: Some(file.max_sequence_number),
            creation_time: file.creation_time.map(|t| t.timestamp_millis()),
            delete_row_count: file.delete_row_count,
            file_source: file_source_to_string(file.file_source),
            first_row_id: file.first_row_id,
            write_cols: file.write_cols.clone(),
        });
    }
    Ok(rows)
}

async fn schema_for_id<'a>(
    table: &'a Table,
    schema_cache: &'a mut HashMap<i64, Arc<TableSchema>>,
    schema_id: i64,
) -> crate::Result<&'a TableSchema> {
    if schema_id == table.schema().id() {
        return Ok(table.schema());
    }
    let schema = match schema_cache.entry(schema_id) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => entry.insert(table.schema_manager().schema(schema_id).await?),
    };
    Ok(schema)
}

pub(super) fn format_partition(
    partition: &BinaryRow,
    partition_fields: &[DataField],
) -> crate::Result<Option<String>> {
    if partition_fields.is_empty() {
        return Ok(Some("{}".to_string()));
    }
    format_row_as_java_cast_string(partition, partition_fields).map(Some)
}

fn key_fields_for_schema(schema: &TableSchema) -> Vec<DataField> {
    let trimmed_primary_keys = schema.trimmed_primary_keys();
    if trimmed_primary_keys.is_empty() {
        return schema.fields().to_vec();
    }

    trimmed_primary_keys
        .iter()
        .filter_map(|name| {
            schema
                .fields()
                .iter()
                .find(|field| field.name() == name)
                .cloned()
        })
        .collect()
}

fn format_key(bytes: &[u8], key_fields: &[DataField]) -> crate::Result<Option<String>> {
    if bytes.is_empty() {
        return Ok(None);
    }
    let row = BinaryRow::from_serialized_bytes(bytes)?;
    if row.arity() <= 0 {
        return Ok(None);
    }
    format_row_as_java_array_string(&row, key_fields).map(Some)
}

#[derive(Debug, Default)]
struct FormattedStats {
    null_value_counts: String,
    min_value_stats: String,
    max_value_stats: String,
}

fn format_file_value_stats(
    table_fields: &[DataField],
    file_schema: &TableSchema,
    file: &DataFileMeta,
) -> crate::Result<FormattedStats> {
    let physical_fields = file_schema.data_file_fields(file.write_cols.as_deref());
    let data_fields = physical_fields.as_slice();
    let field_mapping = table_to_data_field_mapping(table_fields, data_fields);
    let dense_mapping = dense_stats_mapping(data_fields, file.value_stats_cols.as_deref());
    let min_row = decode_stats_row(file.value_stats.min_values())?;
    let max_row = decode_stats_row(file.value_stats.max_values())?;

    let mut null_counts = BTreeMap::new();
    let mut lower_bounds = BTreeMap::new();
    let mut upper_bounds = BTreeMap::new();

    for (table_index, table_field) in table_fields.iter().enumerate() {
        let data_index = field_mapping.get(table_index).copied().flatten();
        let stats_index =
            data_index.and_then(|idx| stats_index_for_data_field(idx, &dense_mapping));

        let null_count = match (data_index, stats_index) {
            (None, _) => Some(file.row_count),
            (Some(_), Some(idx)) => file.value_stats.null_counts().get(idx).copied().flatten(),
            (Some(_), None) => None,
        };
        null_counts.insert(table_field.name().to_string(), null_count);

        let value_type = data_index
            .and_then(|idx| data_fields.get(idx))
            .map(DataField::data_type)
            .unwrap_or_else(|| table_field.data_type());
        lower_bounds.insert(
            table_field.name().to_string(),
            format_stats_value(
                min_row.as_ref(),
                stats_index,
                value_type,
                table_field.data_type(),
            )?,
        );
        upper_bounds.insert(
            table_field.name().to_string(),
            format_stats_value(
                max_row.as_ref(),
                stats_index,
                value_type,
                table_field.data_type(),
            )?,
        );
    }

    Ok(FormattedStats {
        null_value_counts: format_java_map(&null_counts, |v| {
            v.map(|count| count.to_string())
                .unwrap_or_else(|| "null".to_string())
        }),
        min_value_stats: format_java_map(&lower_bounds, |v| {
            v.clone().unwrap_or_else(|| "null".to_string())
        }),
        max_value_stats: format_java_map(&upper_bounds, |v| {
            v.clone().unwrap_or_else(|| "null".to_string())
        }),
    })
}

fn table_to_data_field_mapping(
    table_fields: &[DataField],
    data_fields: &[DataField],
) -> Vec<Option<usize>> {
    let data_field_index: HashMap<i32, usize> = data_fields
        .iter()
        .enumerate()
        .map(|(idx, field)| (field.id(), idx))
        .collect();
    let mapping: Vec<Option<usize>> = table_fields
        .iter()
        .map(|field| data_field_index.get(&field.id()).copied())
        .collect();

    let identity = mapping.len() == data_fields.len()
        && mapping
            .iter()
            .enumerate()
            .all(|(idx, mapped)| *mapped == Some(idx));
    if identity {
        (0..table_fields.len()).map(Some).collect()
    } else {
        mapping
    }
}

fn dense_stats_mapping(
    data_fields: &[DataField],
    dense_fields: Option<&[String]>,
) -> Option<Vec<Option<usize>>> {
    dense_fields.map(|dense_fields| {
        let dense_index: HashMap<&str, usize> = dense_fields
            .iter()
            .enumerate()
            .map(|(idx, name)| (name.as_str(), idx))
            .collect();
        data_fields
            .iter()
            .map(|field| dense_index.get(field.name()).copied())
            .collect()
    })
}

fn stats_index_for_data_field(
    data_index: usize,
    dense_mapping: &Option<Vec<Option<usize>>>,
) -> Option<usize> {
    match dense_mapping {
        None => Some(data_index),
        Some(mapping) => mapping.get(data_index).copied().flatten(),
    }
}

fn decode_stats_row(bytes: &[u8]) -> crate::Result<Option<BinaryRow>> {
    if bytes.is_empty() {
        Ok(None)
    } else {
        BinaryRow::from_serialized_bytes(bytes).map(Some)
    }
}

fn format_stats_value(
    row: Option<&BinaryRow>,
    stats_index: Option<usize>,
    data_type: &DataType,
    target_type: &DataType,
) -> crate::Result<Option<String>> {
    let Some(row) = row else {
        return Ok(None);
    };
    let Some(stats_index) = stats_index else {
        return Ok(None);
    };
    if stats_index >= row.arity() as usize {
        return Ok(None);
    }
    // Float arrays have the same BinaryArray layout across nullability changes.
    let same_float_array_layout = matches!(
        (data_type, target_type),
        (DataType::Array(source), DataType::Array(target))
            if matches!((source.element_type(), target.element_type()), (DataType::Float(_), DataType::Float(_)))
    );
    if data_type == target_type || same_float_array_layout {
        return format_row_field_as_java_object_string(row, stats_index, data_type);
    }
    let source = row.field_to_arrow(stats_index, data_type)?;
    let target = crate::arrow::cast_array_for_schema_evolution(&source, data_type, target_type)?;
    let fields = [DataField::new(0, "value".to_string(), target_type.clone())];
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        target.data_type().clone(),
        true,
    )]));
    let batch =
        super::record_batch(schema, vec![target]).map_err(|error| crate::Error::DataInvalid {
            message: format!("Invalid evolved file statistics: {error}"),
            source: Some(Box::new(error)),
        })?;
    let row = BinaryRow::from_arrow(&batch, 0, &[0], &fields)?;
    format_row_field_as_java_object_string(&row, 0, target_type)
}

fn format_java_map<T, F>(map: &BTreeMap<String, T>, value_to_string: F) -> String
where
    F: Fn(&T) -> String,
{
    let mut out = String::from("{");
    for (idx, (key, value)) in map.iter().enumerate() {
        if idx > 0 {
            out.push_str(", ");
        }
        out.push_str(key);
        out.push('=');
        out.push_str(&value_to_string(value));
    }
    out.push('}');
    out
}

#[derive(Debug, Clone)]
pub(super) struct FilePathRoots {
    physical: String,
    catalog: String,
}

impl FilePathRoots {
    pub(super) fn new(table: &Table, catalog_location: &str) -> Self {
        let options = table.schema().core_options();
        Self {
            physical: table.data_file_location(),
            catalog: crate::spec::data_file_path(
                catalog_location,
                options.data_file_path_directory(),
            ),
        }
    }
}

pub(super) fn file_path(
    split: &DataSplit,
    file: &DataFileMeta,
    roots: Option<&FilePathRoots>,
) -> String {
    file.external_path
        .clone()
        .unwrap_or_else(|| display_path(&split.data_file_path(file), roots))
}

pub(super) fn display_path(path: &str, roots: Option<&FilePathRoots>) -> String {
    if let Some(roots) = roots {
        if let Some(suffix) = path
            .strip_prefix(roots.physical.trim_end_matches('/'))
            .filter(|s| s.starts_with('/'))
        {
            return format!("{}{suffix}", roots.catalog.trim_end_matches('/'));
        }
    }
    java_file_path(path)
}

fn java_file_path(path: &str) -> String {
    if let Some((scheme, tail)) = path.split_once(":///") {
        format!("{scheme}:/{tail}")
    } else {
        path.to_string()
    }
}

fn data_file_format_identifier(file_name: &str) -> crate::Result<String> {
    crate::table::data_file_path_factory::data_file_format_identifier(file_name)
        .map(str::to_owned)
        .ok_or_else(|| crate::Error::DataInvalid {
            message: format!("{file_name} is not a legal file name."),
            source: None,
        })
}

fn file_source_to_string(file_source: Option<i32>) -> Option<String> {
    file_source.map(|source| match source {
        0 => "APPEND".to_string(),
        1 => "COMPACT".to_string(),
        other => other.to_string(),
    })
}

fn common_file_columns(rows: &[FileRow]) -> Vec<ArrayRef> {
    vec![
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.partition.as_deref()),
        )),
        Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.bucket))),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.file_path.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.file_format.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.schema_id),
        )),
        Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.level))),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.record_count),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.file_size_in_bytes),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.min_key.as_deref()),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter().map(|r| r.max_key.as_deref()),
        )),
    ]
}

fn file_rows_to_record_batch(rows: &[FileRow], include_stats: bool) -> Result<RecordBatch> {
    let n = rows.len();
    let mut null_value_counts = Vec::with_capacity(n);
    let mut min_value_stats = Vec::with_capacity(n);
    let mut max_value_stats = Vec::with_capacity(n);
    let mut min_sequence_numbers = Vec::with_capacity(n);
    let mut max_sequence_numbers = Vec::with_capacity(n);
    let mut creation_times = Vec::with_capacity(n);
    let mut delete_row_counts = Vec::with_capacity(n);
    let mut file_sources = Vec::with_capacity(n);
    let mut first_row_ids = Vec::with_capacity(n);
    let mut write_cols = ListBuilder::new(StringBuilder::new());

    // SystemRead filters a full-width batch before projecting. Use non-null
    // placeholders only when no filter or output can observe these columns.
    let unused = FormattedStats::default();
    for row in rows {
        let stats = if include_stats {
            row.stats
                .as_ref()
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: "Files table requires value statistics".to_string(),
                    source: None,
                })?
        } else {
            &unused
        };
        null_value_counts.push(stats.null_value_counts.as_str());
        min_value_stats.push(stats.min_value_stats.as_str());
        max_value_stats.push(stats.max_value_stats.as_str());
        min_sequence_numbers.push(row.min_sequence_number);
        max_sequence_numbers.push(row.max_sequence_number);
        creation_times.push(row.creation_time);
        delete_row_counts.push(row.delete_row_count);
        file_sources.push(row.file_source.clone());
        first_row_ids.push(row.first_row_id);
        match &row.write_cols {
            Some(cols) => {
                for col in cols {
                    write_cols.values().append_value(col);
                }
                write_cols.append(true);
            }
            None => write_cols.append(false),
        }
    }

    let mut columns = common_file_columns(rows);
    columns.extend(vec![
        Arc::new(StringArray::from(null_value_counts)) as ArrayRef,
        Arc::new(StringArray::from(min_value_stats)),
        Arc::new(StringArray::from(max_value_stats)),
        Arc::new(Int64Array::from(min_sequence_numbers)),
        Arc::new(Int64Array::from(max_sequence_numbers)),
        Arc::new(TimestampMillisecondArray::from(creation_times)),
        Arc::new(Int64Array::from(delete_row_counts)),
        Arc::new(StringArray::from(file_sources)),
        Arc::new(Int64Array::from(first_row_ids)),
        Arc::new(write_cols.finish()),
    ]);
    super::record_batch(files_schema(), columns)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stats_file(columns: Option<Vec<String>>) -> DataFileMeta {
        use crate::spec::{BinaryTableStats, DataType, Datum, IntType};
        let typ = DataType::Int(IntType::new());
        let value = Datum::Int(42);
        let row = BinaryRow::from_datums(&[(Some(&value), &typ)]).to_serialized_bytes();
        DataFileMeta {
            file_name: "data.parquet".to_string(),
            file_size: 100,
            row_count: 2,
            min_key: vec![],
            max_key: vec![],
            key_stats: BinaryTableStats::empty(),
            value_stats: BinaryTableStats::new(row.clone(), row, vec![Some(0)]),
            min_sequence_number: 0,
            max_sequence_number: 1,
            schema_id: 0,
            level: 0,
            extra_files: vec![],
            creation_time: None,
            delete_row_count: None,
            embedded_index: None,
            file_source: None,
            value_stats_cols: None,
            external_path: None,
            first_row_id: None,
            write_cols: columns,
            column_max_sequence_numbers: None,
        }
    }

    #[test]
    fn file_stats_follow_physical_columns_and_schema_casts() {
        use crate::spec::{DataType, DecimalType, IntType, Schema as PaimonSchema};
        let schema = PaimonSchema::builder()
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let schema = TableSchema::new(0, &schema);
        let mut file = stats_file(Some(vec!["b".to_string()]));
        let result = format_file_value_stats(schema.fields(), &schema, &file).unwrap();
        assert_eq!(result.min_value_stats, "{a=null, b=42}");
        assert_eq!(result.null_value_counts, "{a=2, b=0}");
        // Missing dense stats are unknown; missing physical fields are all NULL.
        file.value_stats_cols = Some(vec![]);
        let result = format_file_value_stats(schema.fields(), &schema, &file).unwrap();
        assert_eq!(result.min_value_stats, "{a=null, b=null}");
        assert_eq!(result.null_value_counts, "{a=2, b=null}");
        file.value_stats_cols = None;
        let target = vec![DataField::new(
            1,
            "renamed".to_string(),
            DataType::Decimal(DecimalType::new(10, 2).unwrap()),
        )];
        let result = format_file_value_stats(&target, &schema, &file).unwrap();
        assert_eq!(result.min_value_stats, "{renamed=42.00}");
    }

    #[test]
    fn stats_cast_overflow_is_nullable_even_for_a_required_field() {
        use crate::spec::{DataType, DecimalType, IntType};
        let source_type = DataType::Int(IntType::new());
        let value = crate::spec::Datum::Int(42);
        let row = BinaryRow::from_datums(&[(Some(&value), &source_type)]);
        let target = DataType::Decimal(DecimalType::with_nullable(false, 1, 0).unwrap());
        assert_eq!(
            format_stats_value(Some(&row), Some(0), &source_type, &target).unwrap(),
            None
        );
    }

    #[test]
    fn file_stats_include_float_array_bounds() {
        use crate::spec::{ArrayType, BinaryRowBuilder, BinaryTableStats, DataType, FloatType};

        let array_type = DataType::Array(ArrayType::with_nullable(
            false,
            DataType::Float(FloatType::new()),
        ));
        let schema = crate::spec::Schema::builder()
            .column("embedding", array_type.clone())
            .build()
            .unwrap();
        let schema = TableSchema::new(0, &schema);
        let evolved_fields = [DataField::new(
            schema.fields()[0].id(),
            "embedding".to_string(),
            array_type.copy_with_nullable(true).unwrap(),
        )];

        // Java BinaryArrayWriter: element count, null bitmap, float slots and padding.
        let mut array = [0; 24];
        array[..4].copy_from_slice(&3_i32.to_le_bytes());
        array[4] = 0b010;
        array[8..12].copy_from_slice(&1.25_f32.to_le_bytes());
        array[16..20].copy_from_slice(&(-2_f32).to_le_bytes());
        let mut min = BinaryRowBuilder::new(1);
        min.write_binary(0, &array);
        let mut max = BinaryRowBuilder::new(1);
        max.write_binary(0, &[0; 8]);

        let mut file = stats_file(None);
        file.value_stats = BinaryTableStats::new(
            min.build_serialized(),
            max.build_serialized(),
            vec![Some(0)],
        );
        for fields in [schema.fields(), &evolved_fields] {
            let result = format_file_value_stats(fields, &schema, &file).unwrap();
            assert_eq!(result.null_value_counts, "{embedding=0}");
            assert_eq!(result.min_value_stats, "{embedding=[1.25, null, -2.0]}");
            assert_eq!(result.max_value_stats, "{embedding=[]}");
        }
    }

    #[test]
    fn key_range_batch_does_not_require_value_statistics() {
        let row = FileRow {
            partition: Some("{}".into()),
            bucket: 0,
            file_path: "s3://bucket/data.parquet".into(),
            file_format: "parquet".into(),
            schema_id: 0,
            level: 0,
            record_count: 2,
            file_size_in_bytes: 100,
            min_key: Some("[1, a]".into()),
            max_key: Some("[2, b]".into()),
            stats: None,
            min_sequence_number: None,
            max_sequence_number: None,
            creation_time: None,
            delete_row_count: None,
            file_source: None,
            first_row_id: Some(8),
            write_cols: None,
        };
        let rows = [row];
        let mut columns = common_file_columns(&rows);
        columns.push(Arc::new(Int64Array::from(vec![Some(8)])));
        let batch = RecordBatch::try_new(key_ranges_schema(), columns).unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 11);
        assert!(file_rows_to_record_batch(&rows, true).is_err());
        assert_eq!(
            java_file_path("file:///tmp/data.parquet"),
            "file:/tmp/data.parquet"
        );
        assert_eq!(
            java_file_path("s3://bucket/data.parquet"),
            "s3://bucket/data.parquet"
        );
    }

    #[test]
    fn test_data_file_format_identifier() {
        assert_eq!(
            data_file_format_identifier("part-0.parquet").unwrap(),
            "parquet"
        );
        assert_eq!(data_file_format_identifier("part-0.csv.gz").unwrap(), "csv");
        assert_eq!(
            data_file_format_identifier("part-0.orc.zst").unwrap(),
            "orc"
        );
    }

    #[test]
    fn test_format_java_map() {
        let mut map = BTreeMap::new();
        map.insert("b".to_string(), Some(2));
        map.insert("a".to_string(), None);
        assert_eq!(
            format_java_map(&map, |v| v
                .map(|v| v.to_string())
                .unwrap_or_else(|| "null".to_string())),
            "{a=null, b=2}"
        );
    }
}
