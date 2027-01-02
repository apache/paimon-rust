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

//! Read-only metadata tables shared by Native bindings and query engines.

use crate::spec::{CoreOptions, DataField, Predicate, RowType};
use crate::table::Table;
use crate::{Error, Result};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Schema, SchemaRef};
use std::sync::Arc;

mod aggregation_fields;
pub(super) mod branch_scan;
mod branches;
mod buckets;
mod consumers;
mod file_indexes;
mod files;
mod logs;
pub(super) use logs::{binlog_stream, pack_binlog_split, wrap_data_fields};
pub(super) mod manifests;
mod options;
mod partitions;
mod physical_files_size;
mod row_ranges;
mod row_string_cast;
mod schemas;
mod snapshots;
mod statistics;
mod table_indexes;
mod tags;

const NAMES: &[&str] = &[
    "aggregation_fields",
    "audit_log",
    "binlog",
    "branches",
    "buckets",
    "consumers",
    "file_indexes",
    "files",
    "file_key_ranges",
    "manifests",
    "options",
    "partitions",
    "physical_files_size",
    "row_ranges",
    "schemas",
    "snapshots",
    "statistics",
    "table_indexes",
    "tags",
];

fn canonical_name(name: &str) -> Option<&'static str> {
    NAMES
        .iter()
        .copied()
        .find(|candidate| candidate.eq_ignore_ascii_case(name))
}

/// Reads a system table in one batch using the resolved table environment.
#[derive(Debug, Clone)]
pub struct SystemRead {
    table: super::SnapshotRead,
    name: &'static str,
    full_schema: SchemaRef,
    fields: Vec<DataField>,
    projection: Option<Vec<usize>>,
    predicate: Option<Predicate>,
    limit: Option<usize>,
    file_path_roots: Option<files::FilePathRoots>,
}

impl SystemRead {
    /// Select the same data snapshot for all metadata reads in this request.
    pub fn with_snapshot(&mut self, snapshot: Option<&crate::spec::Snapshot>) -> &mut Self {
        self.table.selection = Some(super::ReadSnapshot::new(snapshot));
        self
    }

    pub(super) fn new(table: Table, name: &str, catalog_location: Option<&str>) -> Result<Self> {
        let options = CoreOptions::new(table.schema().options());
        if options.table_type()?.requires_table_engine() {
            return Err(invalid("System tables require a Paimon table"));
        }
        options.ensure_read_authorized()?;
        let name = canonical_name(name).ok_or_else(|| {
            invalid(format!(
                "System table '{name}' requires a catalog or is unknown"
            ))
        })?;
        if name == "row_ranges" && !options.data_evolution_enabled() {
            return Err(invalid(
                "System table 'row_ranges' requires a Data Evolution table.",
            ));
        }
        let (fields, full_schema) = if matches!(name, "audit_log" | "binlog") {
            logs::schema(&table, name == "binlog")?
        } else {
            let schema = schema_for_name(name)?;
            let fields = logical_fields(&schema)?;
            (fields, schema)
        };
        let file_path_roots =
            catalog_location.map(|location| files::FilePathRoots::new(&table, location));
        Ok(Self {
            table: super::SnapshotRead::new(table),
            name,
            fields,
            full_schema,
            projection: None,
            predicate: None,
            limit: None,
            file_path_roots,
        })
    }

    /// Static metadata only. No table, snapshot, or read authorization is acquired.
    /// Audit and binlog schemas depend on the source table and require a reader.
    pub fn declared_fields(name: &str) -> Result<Vec<DataField>> {
        let name = canonical_name(name).unwrap_or(name);
        logical_fields(&schema_for_name(name)?)
    }

    /// Full logical schema used to resolve predicates, including unprojected columns.
    pub fn full_row_type(&self) -> RowType {
        RowType::with_nullable(false, self.fields.clone())
    }

    /// Logical output fields, preserving the requested order and repeated columns.
    pub fn read_type(&self) -> Vec<DataField> {
        match &self.projection {
            Some(indices) => indices
                .iter()
                .map(|&index| self.fields[index].clone())
                .collect(),
            None => self.fields.clone(),
        }
    }

    /// Declared output schema, including an explicitly empty projection.
    pub fn schema(&self) -> SchemaRef {
        let schema = self.full_schema.clone();
        match &self.projection {
            Some(indices) => Arc::new(Schema::new(
                indices
                    .iter()
                    .map(|&index| schema.field(index).clone())
                    .collect::<Vec<_>>(),
            )),
            None => schema,
        }
    }

    /// Select output columns by name. An empty list selects zero columns.
    pub fn with_projection(&mut self, columns: &[&str]) -> Result<&mut Self> {
        let schema = self.full_schema.clone();
        self.projection = Some(
            columns
                .iter()
                .map(|name| schema.index_of(name).map_err(arrow_error))
                .collect::<Result<_>>()?,
        );
        Ok(self)
    }

    /// Filter metadata using the full schema, before output projection and limit.
    pub fn with_filter(&mut self, predicate: Predicate) -> Result<&mut Self> {
        self.predicate = Some(normalize_predicate(predicate, &self.fields)?);
        Ok(self)
    }

    /// Limit returned rows after filtering.
    pub fn with_limit(&mut self, limit: usize) -> &mut Self {
        self.limit = Some(limit);
        self
    }

    /// Materialize the system table once per call. The returned batch is independent of
    /// the catalog and file IO, and retains its declared schema even when empty.
    pub async fn read(&self) -> Result<RecordBatch> {
        if self.limit == Some(0) {
            return Ok(RecordBatch::new_empty(self.schema()));
        }
        let mut needed = self.projection.clone();
        if let (Some(indices), Some(predicate)) = (&mut needed, &self.predicate) {
            let mut leaves = Vec::new();
            crate::arrow::residual::collect_predicate_leaf_refs(predicate, &mut leaves);
            for (column, _) in leaves {
                let index = self.full_schema.index_of(column).map_err(arrow_error)?;
                if !indices.contains(&index) {
                    indices.push(index);
                }
            }
        }
        let batch = match self.name {
            "aggregation_fields" => aggregation_fields::read(&self.table)?,
            "audit_log" | "binlog" => return self.read_log(needed).await,
            "branches" => {
                branches::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?
            }
            "buckets" => {
                buckets::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?
            }
            "consumers" => {
                consumers::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?
            }
            "file_indexes" => {
                file_indexes::read(
                    &self.table,
                    self.predicate.as_ref(),
                    &self.fields,
                    self.file_path_roots.as_ref(),
                )
                .await?
            }
            "files" | "file_key_ranges" => {
                files::read(
                    &self.table,
                    self.name == "file_key_ranges",
                    needed.as_deref(),
                    self.file_path_roots.as_ref(),
                )
                .await?
            }
            "manifests" => {
                manifests::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?
            }
            "options" => {
                options::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?
            }
            "partitions" => partitions::read(&self.table, needed.as_deref()).await?,
            "physical_files_size" => physical_files_size::read(&self.table).await?,
            "row_ranges" => row_ranges::read(&self.table).await?,
            "schemas" => {
                schemas::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?
            }
            "snapshots" => {
                snapshots::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?
            }
            "statistics" => statistics::read(&self.table).await?,
            "table_indexes" => {
                table_indexes::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?
            }
            "tags" => tags::read(&self.table, needed.as_deref(), self.predicate.as_ref()).await?,
            _ => unreachable!("validated system-table name"),
        };
        self.finish_batch(batch, self.projection.as_deref(), self.limit)
    }

    fn finish_batch(
        &self,
        mut batch: RecordBatch,
        projection: Option<&[usize]>,
        limit: Option<usize>,
    ) -> Result<RecordBatch> {
        if let Some(predicate) = &self.predicate {
            let mask = crate::arrow::residual::evaluate_predicates_mask(
                &batch,
                std::slice::from_ref(predicate),
                &self.fields,
                &self.fields,
            )?
            .ok_or_else(|| invalid("System-table predicate could not be evaluated exactly"))?;
            batch =
                arrow_select::filter::filter_record_batch(&batch, &mask).map_err(arrow_error)?;
        }
        if let Some(indices) = projection {
            batch = batch.project(indices).map_err(arrow_error)?;
        }
        if let Some(limit) = limit {
            batch = batch.slice(0, limit.min(batch.num_rows()));
        }
        Ok(batch)
    }
}

fn normalize_predicate(predicate: Predicate, fields: &[DataField]) -> Result<Predicate> {
    Ok(match predicate {
        Predicate::Leaf {
            column,
            op,
            literals,
            ..
        } => {
            let (index, field) = fields
                .iter()
                .enumerate()
                .find(|(_, field)| field.name() == column)
                .ok_or_else(|| invalid(format!("Unknown system-table filter column '{column}'")))?;
            Predicate::Leaf {
                column,
                index,
                data_type: field.data_type().clone(),
                op,
                literals,
            }
        }
        Predicate::And(children) => Predicate::And(
            children
                .into_iter()
                .map(|p| normalize_predicate(p, fields))
                .collect::<Result<_>>()?,
        ),
        Predicate::Or(children) => Predicate::Or(
            children
                .into_iter()
                .map(|p| normalize_predicate(p, fields))
                .collect::<Result<_>>()?,
        ),
        Predicate::Not(child) => Predicate::Not(Box::new(normalize_predicate(*child, fields)?)),
        other => other,
    })
}

fn logical_fields(schema: &SchemaRef) -> Result<Vec<DataField>> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            Ok(DataField::new(
                index as i32,
                field.name().clone(),
                crate::arrow::arrow_to_paimon_type(field.data_type(), field.is_nullable())?,
            ))
        })
        .collect::<Result<_>>()
}

fn schema_for_name(name: &str) -> Result<SchemaRef> {
    Ok(match name {
        "aggregation_fields" => aggregation_fields::schema(),
        "branches" => branches::branches_schema(),
        "buckets" => buckets::buckets_schema(),
        "consumers" => consumers::consumers_schema(),
        "files" => files::files_schema(),
        "file_indexes" => file_indexes::schema(),
        "file_key_ranges" => files::key_ranges_schema(),
        "manifests" => manifests::manifests_schema(),
        "options" => options::options_schema(),
        "partitions" => partitions::partitions_schema(),
        "physical_files_size" => physical_files_size::schema(),
        "row_ranges" => row_ranges::schema(),
        "schemas" => schemas::schemas_schema(),
        "snapshots" => snapshots::snapshots_schema(),
        "statistics" => statistics::schema(),
        "table_indexes" => table_indexes::table_indexes_schema(),
        "tags" => tags::tags_schema(),
        _ => {
            return Err(invalid(format!(
                "System table '{name}' has no static schema"
            )))
        }
    })
}

fn record_batch(schema: SchemaRef, columns: Vec<ArrayRef>) -> Result<RecordBatch> {
    RecordBatch::try_new(schema, columns).map_err(arrow_error)
}

fn local_timestamp_column(
    values: impl Into<arrow_array::TimestampMillisecondArray>,
) -> Result<ArrayRef> {
    use crate::spec::{DataType, LocalZonedTimestampType, TimestampType};
    let values: ArrayRef = Arc::new(values.into());
    crate::arrow::cast_array_for_schema_evolution(
        &values,
        &DataType::LocalZonedTimestamp(LocalZonedTimestampType::new(3)?),
        &DataType::Timestamp(TimestampType::new(3)?),
    )
}

fn invalid(message: impl Into<String>) -> Error {
    Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}
fn arrow_error(error: arrow_schema::ArrowError) -> Error {
    Error::DataInvalid {
        message: error.to_string(),
        source: Some(Box::new(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{
        DataType, Datum, IntType, PredicateOperator, Schema as PaimonSchema, TableSchema,
    };
    use arrow_array::StringArray;

    async fn table() -> Table {
        let schema = PaimonSchema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("a", "skip")
            .option("b", "match")
            .option("c", "match")
            .build()
            .unwrap();
        table_with_schema(schema).await
    }

    async fn table_with_schema(schema: PaimonSchema) -> Table {
        let file_io = crate::io::FileIO::from_path("memory:///")
            .unwrap()
            .build()
            .unwrap();
        let schema = TableSchema::new(0, &schema);
        file_io
            .new_output("memory:///metadata/schema/schema-0")
            .unwrap()
            .write(serde_json::to_vec(&schema).unwrap().into())
            .await
            .unwrap();
        Table::from_resolved_schema(
            file_io,
            crate::catalog::Identifier::new("default", "metadata"),
            "memory:///metadata".to_string(),
            schema,
            "main",
        )
        .unwrap()
    }

    async fn aggregation_table() -> Table {
        use crate::spec::BigIntType;

        let schema = PaimonSchema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column_with_description(
                "total",
                DataType::BigInt(BigIntType::new()),
                Some("Sum".into()),
            )
            .primary_key(["id"])
            .option("bucket", "1")
            .option("merge-engine", "aggregation")
            .option("fields.total.aggregate-function", "sum")
            .build()
            .unwrap();
        table_with_schema(schema).await
    }

    #[tokio::test]
    async fn aggregation_fields_use_the_resolved_schema() -> Result<()> {
        use arrow_array::cast::AsArray;

        let table = aggregation_table().await;
        let read = table.new_system_read("aggregation_fields")?;
        let batch = read.read().await?;
        assert_eq!(batch.schema(), read.schema());
        let fields = read.read_type();
        let expected = [
            ("field_name", false, [Some("id"), Some("total")]),
            ("field_type", false, [Some("INT NOT NULL"), Some("BIGINT")]),
            ("function", true, [Some("[]"), Some("[sum]")]),
            (
                "function_options",
                true,
                [Some("[]"), Some("[fields.total.aggregate-function]")],
            ),
            ("comment", true, [None, Some("Sum")]),
        ];
        assert_eq!(batch.num_columns(), expected.len());
        for (i, (name, nullable, values)) in expected.into_iter().enumerate() {
            assert_eq!(fields[i].id(), i as i32);
            assert_eq!(fields[i].name(), name);
            assert_eq!(batch.schema().field(i).is_nullable(), nullable);
            assert_eq!(
                batch.column(i).as_string::<i32>(),
                &StringArray::from_iter(values)
            );
        }

        let table =
            table.copy_with_options([("fields.total.ignore-retract".into(), "true".into())].into());
        let batch = table.new_system_read("aggregation_fields")?.read().await?;
        assert_eq!(batch.column(2).as_string::<i32>().value(1), "[sum, true]");
        assert_eq!(
            batch.column(3).as_string::<i32>().value(1),
            "[fields.total.aggregate-function, fields.total.ignore-retract]"
        );
        Ok(())
    }

    #[tokio::test]
    async fn aggregation_fields_filter_before_projection_and_limit() -> Result<()> {
        use crate::spec::PredicateBuilder;
        use arrow_array::cast::AsArray;

        let table = aggregation_table().await;
        let mut read = table.new_system_read("aggregation_fields")?;
        let predicates = PredicateBuilder::new(read.full_row_type().fields());
        read.with_projection(&["function"])?;
        read.with_filter(predicates.equal("field_name", Datum::String("total".into()))?)?
            .with_limit(1);
        let batch = read.read().await?;
        assert_eq!(batch.num_columns(), 1);
        assert_eq!(
            batch.column(0).as_string::<i32>(),
            &StringArray::from(vec!["[sum]"])
        );
        read.with_projection(&[])?;
        let batch = read.read().await?;
        assert_eq!((batch.num_columns(), batch.num_rows()), (0, 1));
        read.with_filter(predicates.equal("field_name", Datum::String("missing".into()))?)?;
        assert_eq!(read.read().await?.num_rows(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn filter_precedes_projection_and_limit() {
        let mut read = table().await.new_system_read("options").unwrap();
        read.with_projection(&["key"]).unwrap();
        read.with_filter(Predicate::Leaf {
            column: "value".into(),
            index: 999,
            data_type: DataType::Int(IntType::new()),
            op: PredicateOperator::Eq,
            literals: vec![Datum::String("match".into())],
        })
        .unwrap();
        read.with_limit(1);
        let batch = read.read().await.unwrap();
        assert_eq!(batch.schema(), read.schema());
        assert_eq!(read.read_type()[0].name(), "key");
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "b"
        );
        read.with_limit(0);
        let batch = read.read().await.unwrap();
        assert_eq!(batch.schema(), read.schema());
        assert_eq!(batch.num_rows(), 0);
    }

    #[tokio::test]
    async fn empty_and_repeated_projections_preserve_rows() {
        let mut read = table().await.new_system_read("options").unwrap();
        read.with_projection(&[]).unwrap();
        let batch = read.read().await.unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(batch.num_columns(), 0);
        assert!(read.read_type().is_empty());
        read.with_projection(&["value", "key", "value"]).unwrap();
        let batch = read.read().await.unwrap();
        assert_eq!(batch.num_rows(), 3);
        assert_eq!(
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>(),
            ["value", "key", "value"]
        );
        assert_eq!(batch.column(0), batch.column(2));
        assert!(read.with_projection(&["missing"]).is_err());
    }

    #[tokio::test]
    async fn unknown_filter_column_is_rejected() {
        let mut read = table().await.new_system_read("options").unwrap();
        assert!(read
            .with_filter(Predicate::Leaf {
                column: "missing".into(),
                index: 0,
                data_type: DataType::Int(IntType::new()),
                op: PredicateOperator::IsNull,
                literals: vec![],
            })
            .is_err());
    }
}
