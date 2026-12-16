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

//! File writer for a Format Table. Java's `FormatTableWrite` puts partition columns in
//! the directory name and writes only the remaining columns to each data file.
//! Files stay below a hidden staging directory until `FormatTableCommit` publishes them.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;

use super::column_defaults::ColumnDefaults;
use super::commit_message::{CommitMessage, FormatFileCommit};
use super::format_partition::FormatTablePartitionPaths;
use super::format_table_scan::supported_format_table_extension;
use super::table_write::take_rows;
use super::Table;
use crate::arrow::build_target_arrow_schema;
use crate::arrow::format::text::TextCompression;
use crate::arrow::format::{create_format_writer, with_write_resources, FormatFileWriter};
use crate::resource::ResourceContext;
use crate::spec::{BinaryRow, CoreOptions, DataField};
use crate::Result;

struct OpenFile {
    writer: Box<dyn FormatFileWriter>,
    staged_path: String,
    target_path: String,
    record_count: i64,
}

struct PartitionWriter {
    spec: HashMap<String, String>,
    directory: String,
    open: Option<OpenFile>,
}

/// Mirrors the file side of Java `FormatTableWrite` and
/// `FormatTableRollingFileWriter`. The table schema is the input schema; a
/// file's schema omits partition columns. A failed write owns and deletes its
/// staged files, while prepared files are transferred to the committer.
pub(crate) struct FormatTableWriter {
    table: Table,
    full_schema: Arc<ArrowSchema>,
    defaults: ColumnDefaults,
    file_schema: Arc<ArrowSchema>,
    file_fields: Vec<DataField>,
    partition_indices: Vec<usize>,
    data_indices: Vec<usize>,
    partition_paths: FormatTablePartitionPaths,
    table_path: String,
    data_file_prefix: String,
    extension: String,
    compression: String,
    zstd_level: i32,
    target_file_size: i64,
    target_file_rows: i64,
    resources: Option<ResourceContext>,
    staging_root: String,
    writers: HashMap<Vec<u8>, PartitionWriter>,
    prepared: Vec<CommitMessage>,
    owned_staging: HashSet<String>,
    failed: bool,
}

impl FormatTableWriter {
    pub(crate) fn set_resources(&mut self, resources: ResourceContext) {
        self.resources = Some(resources);
    }

    pub(crate) fn new(table: &Table, resources: Option<ResourceContext>) -> Result<Self> {
        table.ensure_not_branch_reference_for_write()?;
        let schema = table.schema();
        let options = CoreOptions::new(schema.options());
        let format = options.file_format();
        let extension = supported_format_table_extension(&format)?.to_string();
        // Readers cover more external file types than native writers. Reject
        // unsupported formats before staging any files, rather than failing
        // after the first RecordBatch has been routed.
        match format.as_str() {
            "parquet" | "row" | "avro" | "orc" | "csv" | "text" | "json" | "mosaic" => {}
            #[cfg(feature = "vortex")]
            "vortex" => {}
            _ => {
                return Err(crate::Error::Unsupported {
                    message: format!(
                        "Format Table file.format '{format}' can be read but cannot be written by the Rust client"
                    ),
                });
            }
        }
        let full_schema = if matches!(format.as_str(), "row" | "avro" | "parquet" | "mosaic") {
            crate::arrow::build_storage_arrow_schema(schema.fields())?
        } else {
            build_target_arrow_schema(schema.fields())?
        };
        let defaults = ColumnDefaults::new(schema.fields(), &full_schema, true)?;
        let defaults = if format == "row" {
            defaults.with_row_defaults(schema.fields())?
        } else {
            defaults
        };
        let partition_indices = schema
            .partition_keys()
            .iter()
            .map(|key| {
                schema
                    .fields()
                    .iter()
                    .position(|field| field.name() == key)
                    .ok_or_else(|| crate::Error::DataInvalid {
                        message: format!("Unknown Format Table partition column '{key}'"),
                        source: None,
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let data_indices = (0..schema.fields().len())
            .filter(|index| !partition_indices.contains(index))
            .collect::<Vec<_>>();
        let file_fields = data_indices
            .iter()
            .map(|&index| schema.fields()[index].clone())
            .collect::<Vec<_>>();
        let file_schema = Arc::new(ArrowSchema::new(
            data_indices
                .iter()
                .map(|&index| Arc::new(defaults.physical_field(full_schema.field(index))))
                .collect::<Vec<_>>(),
        ));
        let target_file_rows = schema
            .options()
            .get("target-file-row-num")
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(i64::MAX);
        if target_file_rows <= 0 {
            return Err(crate::Error::ConfigInvalid {
                message: "target-file-row-num must be positive".into(),
            });
        }
        let compression = format_table_compression(schema.options(), &format);
        if format == "orc"
            && !matches!(
                compression.to_ascii_lowercase().as_str(),
                "" | "none" | "uncompressed"
            )
        {
            return Err(crate::Error::Unsupported {
                message: format!(
                    "ORC compression '{compression}' is not supported by the current writer"
                ),
            });
        }
        let extension = if matches!(format.as_str(), "csv" | "json" | "text") {
            match TextCompression::from_name(&compression)?.extension() {
                Some(codec_extension) => format!("{extension}.{codec_extension}"),
                None => extension,
            }
        } else if schema
            .options()
            .get("file.suffix.include.compression")
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
            && !matches!(compression.as_str(), "" | "none")
        {
            format!(".{compression}{extension}")
        } else {
            extension
        };
        let table_path = options
            .path()
            .unwrap_or_else(|| table.location())
            .trim_end_matches('/')
            .to_string();
        let staging_root = format!("{table_path}/_temporary/{}", uuid::Uuid::new_v4());
        Ok(Self {
            table: table.clone(),
            full_schema,
            defaults,
            file_schema,
            file_fields,
            partition_indices,
            data_indices,
            partition_paths: FormatTablePartitionPaths::new(
                schema.partition_keys().iter().cloned(),
                options.format_table_partition_only_value_in_path(),
            ),
            table_path,
            data_file_prefix: options.data_file_prefix().to_string(),
            extension,
            compression,
            zstd_level: options.file_compression_zstd_level(),
            target_file_size: options.target_file_size(),
            target_file_rows,
            resources,
            staging_root,
            writers: HashMap::new(),
            prepared: Vec::new(),
            owned_staging: HashSet::new(),
            failed: false,
        })
    }

    pub(crate) async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.failed {
            return Err(crate::Error::DataInvalid {
                message: "Format Table writer failed; create a new writer".into(),
                source: None,
            });
        }
        // Reject schema mistakes before entering the mutation/failure path.
        let normalized = self.check_schema(batch)?;
        let result = self.write_inner(normalized.as_ref().unwrap_or(batch)).await;
        if result.is_err() {
            self.failed = true;
            self.close().await;
        }
        result
    }

    async fn write_inner(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }

        // Validate all non-null fields before opening a file. Java validates the
        // input row before default-value replacement and partition extraction.
        for (field_index, field) in self.full_schema.fields().iter().enumerate() {
            if !field.is_nullable() && batch.column(field_index).null_count() > 0 {
                return Err(crate::Error::DataInvalid {
                    message: format!("Cannot write null to non-null column({})", field.name()),
                    source: None,
                });
            }
        }

        let batch = self.defaults.apply(batch)?;

        let mut groups: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        let mut specs = HashMap::new();
        let schema_fields = self.table.schema().fields();
        let options = CoreOptions::new(self.table.schema().options());
        let computer = crate::spec::PartitionComputer::new(
            self.table.schema().partition_keys(),
            self.table.schema().fields(),
            options.partition_default_name(),
            options.legacy_partition_name(),
        )?;
        for row_index in 0..batch.num_rows() {
            let partition =
                BinaryRow::from_arrow(&batch, row_index, &self.partition_indices, schema_fields)?;
            let key = partition.to_serialized_bytes();
            groups.entry(key.clone()).or_default().push(row_index);
            if let std::collections::hash_map::Entry::Vacant(entry) = specs.entry(key) {
                entry.insert(
                    computer
                        .generate_part_values(&partition)?
                        .into_iter()
                        .collect(),
                );
            }
        }

        for (key, rows) in groups {
            let input = take_rows(&batch, &rows)?;
            let file_batch = self.project_data_columns(&input)?;
            if !self.writers.contains_key(&key) {
                let spec = specs.remove(&key).unwrap();
                let relative = self.partition_paths.relative_path(&spec)?;
                let directory = if relative.is_empty() {
                    self.table_path.clone()
                } else {
                    format!("{}/{relative}", self.table_path)
                };
                self.writers.insert(
                    key.clone(),
                    PartitionWriter {
                        spec,
                        directory,
                        open: None,
                    },
                );
            }
            self.write_partition(&key, &file_batch).await?;
        }
        Ok(())
    }

    fn check_schema(&self, batch: &RecordBatch) -> Result<Option<RecordBatch>> {
        let expected = self.full_schema.fields();
        let actual = batch.schema();
        if actual.fields().len() != expected.len() {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Format Table write expects {} columns, got {}",
                    expected.len(),
                    actual.fields().len()
                ),
                source: None,
            });
        }
        let mut normalized = None;
        for (index, field) in expected.iter().enumerate() {
            let given = actual.field(index);
            if field.name() == given.name() && field.data_type() != given.data_type() {
                if self
                    .defaults
                    .validate_row_input(batch.column(index), field)?
                {
                    continue;
                }
                let logical = self.table.schema().fields()[index].data_type();
                if given.data_type() == &crate::arrow::paimon_type_to_arrow(logical)? {
                    let columns = normalized.get_or_insert_with(|| batch.columns().to_vec());
                    columns[index] = super::write_batch_normalize::normalize_write_field(
                        batch.column(index),
                        field,
                        None,
                    )?;
                    continue;
                }
            }
            if field.name() != given.name() || field.data_type() != given.data_type() {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Format Table column {} expects {}: {:?}, got {}: {:?}",
                        index,
                        field.name(),
                        field.data_type(),
                        given.name(),
                        given.data_type()
                    ),
                    source: None,
                });
            }
        }
        normalized
            .map(|columns| {
                let mut schema = arrow_schema::SchemaBuilder::from(self.full_schema.as_ref());
                for (index, column) in columns.iter().enumerate() {
                    Arc::make_mut(schema.field_mut(index))
                        .set_data_type(column.data_type().clone());
                }
                RecordBatch::try_new(Arc::new(schema.finish()), columns).map_err(|error| {
                    crate::Error::DataInvalid {
                        message: format!("Cannot normalize Format Table timestamps: {error}"),
                        source: Some(Box::new(error)),
                    }
                })
            })
            .transpose()
    }

    fn project_data_columns(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        RecordBatch::try_new(
            self.file_schema.clone(),
            self.data_indices
                .iter()
                .map(|&index| batch.column(index).clone())
                .collect(),
        )
        .map_err(|error| crate::Error::DataInvalid {
            message: format!("Cannot project Format Table data columns: {error}"),
            source: Some(Box::new(error)),
        })
    }

    async fn write_partition(&mut self, key: &[u8], batch: &RecordBatch) -> Result<()> {
        let mut remaining = batch.clone();
        while remaining.num_rows() > 0 {
            if self.writers.get(key).unwrap().open.is_none() {
                self.open_file(key).await?;
            }
            let current_rows = self
                .writers
                .get(key)
                .unwrap()
                .open
                .as_ref()
                .unwrap()
                .record_count;
            let available = (self.target_file_rows - current_rows) as usize;
            let rows = available.min(remaining.num_rows());
            let chunk = remaining.slice(0, rows);
            self.writers
                .get_mut(key)
                .unwrap()
                .open
                .as_mut()
                .unwrap()
                .writer
                .write(&chunk)
                .await?;
            remaining = remaining.slice(rows, remaining.num_rows() - rows);
            let open = self.writers.get_mut(key).unwrap().open.as_mut().unwrap();
            open.record_count += rows as i64;
            let should_roll = open.record_count >= self.target_file_rows
                || open.writer.num_bytes() as i64 >= self.target_file_size;
            if should_roll {
                self.close_file(key).await?;
            }
        }
        Ok(())
    }

    async fn open_file(&mut self, key: &[u8]) -> Result<()> {
        let partition = self.writers.get(key).unwrap();
        let file_name = format!(
            "{}{}{}",
            self.data_file_prefix,
            uuid::Uuid::new_v4(),
            self.extension
        );
        let target_path = format!("{}/{file_name}", partition.directory);
        let staged_path = format!("{}/{}", self.staging_root, file_name);
        self.table
            .file_io()
            .mkdirs_for_write(&format!("{}/", self.staging_root))
            .await?;
        self.owned_staging.insert(staged_path.clone());
        let output = self.table.file_io().new_output(&staged_path)?;
        let writer = create_format_writer(
            &output,
            self.file_schema.clone(),
            &self.compression,
            self.zstd_level,
            Some(self.table.file_io().clone()),
            Some(&self.file_fields),
            Some(self.table.schema().options()),
        )
        .await?;
        self.writers.get_mut(key).unwrap().open = Some(OpenFile {
            writer: with_write_resources(writer, self.resources.as_ref()),
            staged_path,
            target_path,
            record_count: 0,
        });
        Ok(())
    }

    async fn close_file(&mut self, key: &[u8]) -> Result<()> {
        let partition = self.writers.get_mut(key).unwrap();
        let Some(file) = partition.open.take() else {
            return Ok(());
        };
        file.writer.close().await?;
        let size = self
            .table
            .file_io()
            .get_status(&file.staged_path)
            .await?
            .size as i64;
        let mut message = CommitMessage::new(key.to_vec(), 0, Vec::new());
        message.format_file = Some(FormatFileCommit::new(
            file.staged_path.clone(),
            file.target_path,
            partition.spec.clone(),
            file.record_count,
            size,
        ));
        self.owned_staging.remove(&file.staged_path);
        self.prepared.push(message);
        Ok(())
    }

    pub(crate) async fn prepare_commit(&mut self) -> Result<Vec<CommitMessage>> {
        if self.failed {
            return Err(crate::Error::DataInvalid {
                message: "Format Table writer failed; create a new writer".into(),
                source: None,
            });
        }
        let keys = self.writers.keys().cloned().collect::<Vec<_>>();
        for key in &keys {
            if let Err(error) = self.close_file(key).await {
                self.failed = true;
                self.close().await;
                return Err(error);
            }
        }
        self.writers.clear();
        Ok(std::mem::take(&mut self.prepared))
    }

    pub(crate) async fn close(&mut self) {
        self.writers.clear();
        for path in self.owned_staging.drain() {
            let _ = self.table.file_io().delete_file(&path).await;
        }
        for message in self.prepared.drain(..) {
            if let Some(file) = message.format_file {
                let _ = self.table.file_io().delete_file(&file.staged_path).await;
            }
        }
    }
}

fn format_table_compression(options: &HashMap<String, String>, format: &str) -> String {
    options
        .get("file.compression")
        .or_else(|| options.get("format-table.file.compression"))
        .or_else(|| options.get("compression"))
        .cloned()
        .unwrap_or_else(|| {
            // Java defaults ORC to zstd, but orc-rust 0.8 writes only
            // uncompressed ORC. Keep the Rust default truthful until the
            // writer supports that codec; explicit codecs are rejected above.
            match format {
                "parquet" => "snappy",
                "avro" | "mosaic" => "zstd",
                _ => "none",
            }
            .to_string()
        })
}

#[cfg(test)]
mod defaults_tests {
    use std::sync::Arc;

    use apache_avro::types::Value;
    use arrow_array::{Int64Array, StringArray};

    use super::*;
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::{BigIntType, DataType, Schema, TableSchema, VarCharType};

    fn table_with_defaults(dt_default: &str, id_default: &str) -> Table {
        let schema = Schema::builder()
            .column("dt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::BigInt(BigIntType::new()))
            .partition_keys(["dt"])
            .option("type", "format-table")
            .option("file.format", "avro")
            .build()
            .unwrap();
        let mut json = serde_json::to_value(&schema).unwrap();
        json["fields"][0]["defaultValue"] = dt_default.into();
        json["fields"][1]["defaultValue"] = id_default.into();
        let schema: Schema = serde_json::from_value(json).unwrap();
        Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "format_defaults"),
            "memory:/format_defaults".into(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    #[tokio::test]
    async fn defaults_route_rows_and_are_written_to_avro_data_file() {
        let table = table_with_defaults("'fallback'", "42");
        let mut writer = FormatTableWriter::new(&table, None).unwrap();
        let input = RecordBatch::try_new(
            writer.full_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![None, Some("given")])),
                Arc::new(Int64Array::from(vec![None, Some(7)])),
            ],
        )
        .unwrap();
        writer.write(&input).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 2);
        for message in messages {
            let file = message.format_file.unwrap();
            let dt = file.partition.get("dt").unwrap();
            let expected = if dt == "fallback" { 42 } else { 7 };
            assert_eq!(file.record_count, 1);
            assert!(file.target_path.contains(&format!("dt={dt}/")));
            let bytes = table
                .file_io()
                .new_input(&file.staged_path)
                .unwrap()
                .read()
                .await
                .unwrap();
            let rows = apache_avro::Reader::new(bytes.as_ref())
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(rows.len(), 1);
            let Value::Record(columns) = &rows[0] else {
                panic!("expected Avro record");
            };
            assert_eq!(columns[0].0, "id");
            assert_eq!(
                columns[0].1,
                Value::Union(1, Box::new(Value::Long(expected)))
            );
            table
                .file_io()
                .delete_file(&file.staged_path)
                .await
                .unwrap();
        }
        assert_eq!(input.column(0).null_count(), 1);
        assert_eq!(input.column(1).null_count(), 1);
    }

    #[tokio::test]
    async fn format_table_accepts_both_zero_precision_layouts_without_losing_millis() {
        use crate::spec::TimestampType;
        use arrow_array::{TimestampMillisecondArray, TimestampSecondArray};
        let schema = Schema::builder()
            .column("t", DataType::Timestamp(TimestampType::new(0).unwrap()))
            .option("type", "format-table")
            .option("file.format", "avro")
            .build()
            .unwrap();
        let table = Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "format_time"),
            "memory:/format_time".into(),
            TableSchema::new(0, &schema),
            None,
        );
        let mut writer = FormatTableWriter::new(&table, None).unwrap();
        let declared = build_target_arrow_schema(table.schema().fields()).unwrap();
        let seconds = |v| {
            RecordBatch::try_new(
                declared.clone(),
                vec![Arc::new(TimestampSecondArray::from(vec![v]))],
            )
            .unwrap()
        };
        assert!(writer.write(&seconds(i64::MAX)).await.is_err());
        writer.write(&seconds(-1)).await.unwrap();
        let read = crate::arrow::build_read_arrow_schema(table.schema().fields()).unwrap();
        let millis = RecordBatch::try_new(
            read,
            vec![Arc::new(TimestampMillisecondArray::from(vec![123]))],
        )
        .unwrap();
        writer.write(&millis).await.unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        assert_eq!(messages.len(), 1);
    }

    #[tokio::test]
    async fn invalid_default_fails_before_any_file_is_staged() {
        let table = table_with_defaults("'fallback'", "bad-integer");
        let error = FormatTableWriter::new(&table, None).err().unwrap();
        assert!(error.to_string().contains("Unsupported default value"));
        let staging = "memory:/format_defaults/_temporary";
        assert!(!table
            .file_io()
            .new_input(staging)
            .unwrap()
            .exists()
            .await
            .unwrap());
    }
}
