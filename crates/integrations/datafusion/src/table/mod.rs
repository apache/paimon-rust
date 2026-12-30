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

//! Paimon table provider for DataFusion.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{
    DataType as ArrowDataType, Field, Schema, SchemaRef as ArrowSchemaRef,
};
use datafusion::catalog::Session;
use datafusion::common::{DFSchemaRef, ScalarValue};
use datafusion::datasource::sink::DataSinkExec;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::dml::{InsertOp, MergeIntoClause};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use paimon::spec::{
    BigIntType, CoreOptions, DataField, DataType, Predicate, PredicateOperator, ROW_ID_FIELD_ID,
    ROW_ID_FIELD_NAME,
};
use paimon::table::Table;

use crate::physical_plan::PaimonDataSink;
use crate::BlobReaderRegistry;

use crate::error::{to_datafusion_error, to_datafusion_table_error};
#[cfg(test)]
use crate::filter_pushdown::build_pushed_predicate;
use crate::filter_pushdown::{
    analyze_filters_with_spatial_envelope, classify_filter_pushdown_with_spatial_envelope,
};
use crate::physical_plan::PaimonTableScan;
use crate::runtime::await_with_runtime;

mod map_selected_keys;
mod nested_projection;
mod object;
pub(crate) use map_selected_keys::PushDownMapSelectedKeys;
pub(crate) use nested_projection::PushDownNestedProjection;
pub(crate) use object::ObjectTableProvider;

const PARQUET_FIELD_ID_META_KEY: &str = "PARQUET:field_id";

pub(crate) fn allows_spatial_envelope(table: &Table) -> bool {
    let options = table.schema().core_options();
    options.data_evolution_enabled() && !options.query_auth_enabled()
}

pub(crate) fn datafusion_read_fields(table: &Table) -> Vec<DataField> {
    let mut fields = table.schema().fields().to_vec();
    if CoreOptions::new(table.schema().options()).data_evolution_enabled() {
        fields.push(DataField::new(
            ROW_ID_FIELD_ID,
            ROW_ID_FIELD_NAME.to_string(),
            DataType::BigInt(BigIntType::with_nullable(true)),
        ));
    }
    fields
}

pub(crate) fn datafusion_arrow_schema(
    fields: &[DataField],
    schema_force_view_types: bool,
) -> DFResult<ArrowSchemaRef> {
    let paimon_schema =
        paimon::arrow::build_target_arrow_schema(fields).map_err(to_datafusion_error)?;
    let fields = paimon_schema
        .fields()
        .iter()
        .map(|field| {
            let mut metadata = field.metadata().clone();
            metadata.remove(PARQUET_FIELD_ID_META_KEY);
            let data_type = match field.data_type() {
                ArrowDataType::Utf8 if schema_force_view_types => ArrowDataType::Utf8View,
                data_type => data_type.clone(),
            };
            Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(data_type)
                    .with_metadata(metadata),
            )
        })
        .collect::<Vec<_>>();

    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        paimon_schema.metadata().clone(),
    )))
}

/// The schema visible to SQL before authorization is fetched.
fn query_auth_output_schema(table: &Table, schema: ArrowSchemaRef) -> ArrowSchemaRef {
    if !table.schema().core_options().query_auth_enabled() {
        return schema;
    }
    // Authorization is fetched while planning, after logical optimization.
    // A mask can null a NOT NULL table column, so optimizers must not fold
    // IS NULL beforehand. Keep physical read fields canonical and unchanged.
    Arc::new(Schema::new_with_metadata(
        schema
            .fields()
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

/// Table provider for Paimon scans, INSERT, and native MERGE execution.
///
/// Supports full table scan, column projection, and predicate pushdown for
/// planning. Partition predicates prune splits eagerly, while supported
/// non-partition data predicates may also be reused by the Parquet read path
/// for row-group pruning and partial decode-time filtering.
///
/// DataFusion still treats pushed filters as inexact because unsupported
/// predicates and non-Parquet reads remain residual filters.
#[derive(Debug, Clone)]
pub struct PaimonTableProvider {
    table: Table,
    pub(crate) snapshot: Option<paimon::table::ReadSnapshot>,
    schema: ArrowSchemaRef,
    // Scan-local read type for selected MAP keys and projected ROW children.
    selected_read_fields: Option<Vec<DataField>>,
    schema_force_view_types: bool,
    table_definition: Option<String>,
    column_defaults: HashMap<String, Expr>,
}

impl PaimonTableProvider {
    /// Create a table provider from a Paimon table.
    ///
    /// Loads the table schema and converts it to Arrow for DataFusion.
    pub fn try_new(table: Table) -> DFResult<Self> {
        let table_definition = build_table_definition(&table).ok();
        Self::try_new_with_table_definition(table, table_definition)
    }

    fn try_new_with_table_definition(
        table: Table,
        table_definition: Option<String>,
    ) -> DFResult<Self> {
        let identifier = table.identifier().clone();
        crate::table_loader::ensure_paimon_served(&table, &identifier)?;
        let fields = datafusion_read_fields(&table);
        let schema_force_view_types = true;
        let schema = query_auth_output_schema(
            &table,
            datafusion_arrow_schema(&fields, schema_force_view_types)?,
        );
        let column_defaults = insert_column_defaults(&table);
        Ok(Self {
            table,
            snapshot: None,
            selected_read_fields: None,
            schema,
            schema_force_view_types,
            table_definition,
            column_defaults,
        })
    }

    pub fn try_new_with_blob_reader_registry(
        table: Table,
        blob_reader_registry: BlobReaderRegistry,
    ) -> DFResult<Self> {
        let identifier = table.identifier().clone();
        crate::table_loader::ensure_paimon_served(&table, &identifier)?;
        blob_reader_registry.register_location_if_absent(table.location(), table.file_io().clone());
        Self::try_new(table)
    }

    pub(crate) fn try_new_with_blob_reader_registry_and_definition(
        table: Table,
        blob_reader_registry: BlobReaderRegistry,
        table_definition: Option<String>,
    ) -> DFResult<Self> {
        let identifier = table.identifier().clone();
        crate::table_loader::ensure_paimon_served(&table, &identifier)?;
        blob_reader_registry.register_location_if_absent(table.location(), table.file_io().clone());
        Self::try_new_with_table_definition(table, table_definition)
    }

    fn read_fields(&self) -> Vec<DataField> {
        self.selected_read_fields
            .clone()
            .unwrap_or_else(|| datafusion_read_fields(&self.table))
    }

    pub(crate) fn with_schema_force_view_types(
        mut self,
        schema_force_view_types: bool,
    ) -> DFResult<Self> {
        if self.schema_force_view_types == schema_force_view_types {
            return Ok(self);
        }
        let fields = self.read_fields();
        self.schema = query_auth_output_schema(
            &self.table,
            datafusion_arrow_schema(&fields, schema_force_view_types)?,
        );
        self.schema_force_view_types = schema_force_view_types;
        Ok(self)
    }

    pub(crate) fn schema_force_view_types(&self) -> bool {
        self.schema_force_view_types
    }

    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Read a complete snapshot with the schema from logical planning.
    pub fn with_snapshot(mut self, snapshot: impl Into<paimon::table::ReadSnapshot>) -> Self {
        self.snapshot = Some(snapshot.into());
        self
    }

    fn ensure_writable(&self) -> DFResult<()> {
        if self.snapshot.is_some() {
            return Err(datafusion::error::DataFusionError::Plan(
                "Cannot write through a snapshot read".into(),
            ));
        }
        Ok(())
    }

    pub(crate) fn with_merge_on_read(mut self) -> Self {
        self.table = self.table.copy_with_options(HashMap::from([(
            "deletion-vectors.merge-on-read".into(),
            "true".into(),
        )]));
        self
    }

    pub(crate) fn with_full_scalar_index_search(mut self) -> Self {
        self.table = self.table.copy_with_options(HashMap::from([(
            "scalar-index.search-mode".into(),
            "FULL".into(),
        )]));
        self
    }
}

fn is_sparse_update(table: &Table) -> bool {
    let schema = table.schema();
    !schema.primary_keys().is_empty()
        && schema
            .core_options()
            .merge_engine()
            .is_ok_and(|engine| engine == paimon::spec::MergeEngine::SparseUpdate)
}

/// Defaults the INSERT planner fills in for omitted columns.
///
/// The sink checks NOT NULL before the Paimon writer applies its defaults, so
/// an omitted NOT NULL column needs its default in the plan. Sparse-update
/// tables are left out because they must know which columns were omitted.
fn insert_column_defaults(table: &Table) -> HashMap<String, Expr> {
    if is_sparse_update(table) {
        return HashMap::new();
    }
    table
        .schema()
        .fields()
        .iter()
        .filter_map(|field| {
            // The writer handles stored defaults that cannot be decoded here.
            let value = paimon::table::column_default_value(field).ok()??;
            let value = ScalarValue::try_from_array(&value, 0).ok()?;
            Some((field.name().to_string(), Expr::Literal(value, None)))
        })
        .collect()
}

/// Build a `CREATE TABLE` DDL string for a Paimon table.
///
/// Mirrors the syntax accepted by `SQLContext::handle_create_table`:
/// `CREATE TABLE <db>.<table> (<col> <type>, ..., PRIMARY KEY (...)) [PARTITIONED BY (...)] [WITH ('k'='v', ...)]`.
pub(crate) fn build_table_definition(table: &Table) -> DFResult<String> {
    let identifier = table.identifier();
    let schema = table.schema();
    let mut ddl = String::new();
    let _ = write!(
        ddl,
        "CREATE TABLE {}.{} (",
        quote_identifier(identifier.database()),
        quote_identifier(identifier.object())
    );

    for (i, field) in schema.fields().iter().enumerate() {
        if field.generation_expression().is_some() {
            return Err(DataFusionError::NotImplemented(format!(
                "SHOW CREATE TABLE cannot reproduce generated column '{}' in Paimon SQL",
                field.name()
            )));
        }
        if i > 0 {
            ddl.push_str(", ");
        }
        // `NOT NULL` is a column constraint; render it here at the column
        // level rather than inside nested type arguments (see `data_type_to_sql`).
        let ty = data_type_to_sql(field.data_type())?;
        if field.data_type().is_nullable() {
            let _ = write!(ddl, "{} {}", quote_identifier(field.name()), ty);
        } else {
            let _ = write!(ddl, "{} {} NOT NULL", quote_identifier(field.name()), ty);
        }
        if let Some(default) = field.default_value() {
            let default = default
                .strip_prefix('\'')
                .and_then(|text| text.strip_suffix('\''))
                .unwrap_or(default);
            let _ = write!(ddl, " DEFAULT {}", quote_string_literal(default));
        }
    }

    let pks = schema.primary_keys();
    if !pks.is_empty() {
        ddl.push_str(", PRIMARY KEY (");
        for (i, pk) in pks.iter().enumerate() {
            if i > 0 {
                ddl.push_str(", ");
            }
            let _ = write!(ddl, "{}", quote_identifier(pk));
        }
        ddl.push(')');
    }
    ddl.push(')');

    let partition_keys = schema.partition_keys();
    if !partition_keys.is_empty() {
        ddl.push_str(" PARTITIONED BY (");
        for (i, pk) in partition_keys.iter().enumerate() {
            if i > 0 {
                ddl.push_str(", ");
            }
            let _ = write!(ddl, "{}", quote_identifier(pk));
        }
        ddl.push(')');
    }

    let mut options: Vec<_> = schema.options().iter().collect();
    options.sort_by_key(|(left, _)| *left);
    if !options.is_empty() {
        ddl.push_str(" WITH (");
        for (i, (k, v)) in options.iter().enumerate() {
            if i > 0 {
                ddl.push_str(", ");
            }
            let _ = write!(
                ddl,
                "{} = {}",
                quote_string_literal(k),
                quote_string_literal(v)
            );
        }
        ddl.push(')');
    }

    Ok(ddl)
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn quote_string_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Render a Paimon [`DataType`] as a SQL type string matching the syntax
/// accepted by paimon-rust's `CREATE TABLE` parser.
///
/// `NOT NULL` is a column constraint, not a type modifier — it is only valid
/// at the top of a column definition, not nested inside `MAP`, `ARRAY`, or
/// `STRUCT` arguments. Nested VECTORs and their elements accept `NOT NULL`.
/// Callers that render a column should append `NOT NULL` themselves when the
/// field is non-nullable; recursive calls below must not.
pub(crate) fn data_type_to_sql(data_type: &DataType) -> DFResult<String> {
    match data_type {
        DataType::Boolean(_) => Ok("BOOLEAN".to_string()),
        DataType::TinyInt(_) => Ok("TINYINT".to_string()),
        DataType::SmallInt(_) => Ok("SMALLINT".to_string()),
        DataType::Int(_) => Ok("INT".to_string()),
        DataType::BigInt(_) => Ok("BIGINT".to_string()),
        DataType::Decimal(t) => Ok(format!("DECIMAL({}, {})", t.precision(), t.scale())),
        DataType::Double(_) => Ok("DOUBLE".to_string()),
        DataType::Float(_) => Ok("FLOAT".to_string()),
        DataType::Binary(t) => Ok(format!("BINARY({})", t.length())),
        DataType::VarBinary(t) => Ok(format!("VARBINARY({})", t.length())),
        DataType::Blob(_) => Ok("BLOB".to_string()),
        DataType::Geometry(t) => Ok(format!("GEOMETRY('{}')", t.crs().replace('\'', "''"))),
        DataType::Geography(t) => Ok(format!(
            "GEOGRAPHY('{}', {})",
            t.crs().replace('\'', "''"),
            t.algorithm()
        )),
        DataType::Char(t) => Ok(format!("CHAR({})", t.length())),
        DataType::VarChar(t) => Ok(format!("VARCHAR({})", t.length())),
        DataType::Date(_) => Ok("DATE".to_string()),
        DataType::Time(_) => Err(unsupported_show_create_table_type("TIME")),
        DataType::Timestamp(t) => Ok(format!("TIMESTAMP({})", t.precision())),
        DataType::Variant(_) => Ok("VARIANT".to_string()),
        DataType::LocalZonedTimestamp(t) => {
            Ok(format!("TIMESTAMP({}) WITH TIME ZONE", t.precision()))
        }
        DataType::Array(t) => Ok(format!(
            "ARRAY<{}>",
            nested_data_type_to_sql(t.element_type())?
        )),
        DataType::Map(t) => Ok(format!(
            "MAP({}, {})",
            nested_data_type_to_sql(t.key_type())?,
            nested_data_type_to_sql(t.value_type())?
        )),
        DataType::Multiset(_) => Err(unsupported_show_create_table_type("MULTISET")),
        DataType::Row(t) => {
            let inner: Vec<String> = t
                .fields()
                .iter()
                .map(|f| {
                    let ty = nested_data_type_to_sql(f.data_type())?;
                    if f.name().is_empty() {
                        Ok(ty)
                    } else {
                        Ok(format!("{} {}", quote_identifier(f.name()), ty))
                    }
                })
                .collect::<DFResult<_>>()?;
            Ok(format!("STRUCT<{}>", inner.join(", ")))
        }
        DataType::Vector(t) => Ok(format!(
            "VECTOR<{}{}, {}>",
            data_type_to_sql(t.element_type())?,
            if t.element_type().is_nullable() {
                ""
            } else {
                " NOT NULL"
            },
            t.length()
        )),
    }
}

fn nested_data_type_to_sql(data_type: &DataType) -> DFResult<String> {
    let mut sql = data_type_to_sql(data_type)?;
    if matches!(data_type, DataType::Vector(_)) && !data_type.is_nullable() {
        sql.push_str(" NOT NULL");
    }
    Ok(sql)
}

fn unsupported_show_create_table_type(type_name: &str) -> DataFusionError {
    DataFusionError::NotImplemented(format!(
        "SHOW CREATE TABLE does not support {type_name} columns because paimon-rust cannot round-trip this type in CREATE TABLE"
    ))
}

/// Distribute `items` into `num_buckets` groups using round-robin assignment.
pub(crate) fn bucket_round_robin<T>(items: Vec<T>, num_buckets: usize) -> Vec<Vec<T>> {
    let mut buckets: Vec<Vec<T>> = (0..num_buckets).map(|_| Vec::new()).collect();
    for (index, item) in items.into_iter().enumerate() {
        buckets[index % num_buckets].push(item);
    }
    buckets
}

/// Build parameters for [`PaimonTableScan`].
pub(crate) struct PaimonScanBuilder<'a> {
    pub(crate) table: &'a Table,
    pub(crate) schema: &'a ArrowSchemaRef,
    pub(crate) plan: paimon::table::Plan,
    pub(crate) projection: Option<&'a Vec<usize>>,
    pub(crate) pushed_predicate: Option<paimon::spec::Predicate>,
    pub(crate) limit: Option<usize>,
    pub(crate) target_partitions: usize,
    pub(crate) filter_exact: bool,
    /// Column-name case sensitivity, carried into the physical scan so execute()
    /// resolves names the same way planning did.
    pub(crate) case_sensitive: bool,
}

impl PaimonScanBuilder<'_> {
    /// Build a [`PaimonTableScan`] from the configured parameters.
    pub(crate) fn build(self) -> DFResult<Arc<dyn ExecutionPlan>> {
        let read_fields = datafusion_read_fields(self.table);
        self.build_with_read_fields(read_fields)
    }

    /// Build using an internal read schema which may contain hidden system fields.
    pub(crate) fn build_with_read_fields(
        self,
        read_fields: Vec<DataField>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(self.build_scan(read_fields)?))
    }

    pub(crate) fn build_scan(self, read_fields: Vec<DataField>) -> DFResult<PaimonTableScan> {
        let (projected_schema, read_type) = if let Some(indices) = self.projection {
            let fields: Vec<Field> = indices
                .iter()
                .map(|&i| self.schema.field(i).clone())
                .collect();
            let read_type = indices
                .iter()
                .map(|&i| read_fields[i].clone())
                .collect::<Vec<_>>();
            (Arc::new(Schema::new(fields)), read_type)
        } else {
            (self.schema.clone(), read_fields)
        };

        let scan_stats = Some(self.plan.stats().clone());
        let splits = self.plan.into_splits();
        let planned_partitions: Vec<Arc<[_]>> = if splits.is_empty() {
            vec![Arc::from(Vec::new())]
        } else {
            let num_partitions = splits.len().min(self.target_partitions.max(1));
            bucket_round_robin(splits, num_partitions)
                .into_iter()
                .map(Arc::from)
                .collect()
        };

        PaimonTableScan::try_new(
            projected_schema,
            self.table.clone(),
            read_type,
            self.pushed_predicate,
            planned_partitions,
            self.limit,
            self.filter_exact,
            scan_stats,
            None,
            self.case_sensitive,
        )
    }
}

// The reader checks upstream validity exactly. Keeping a redundant DataFusion
// residual would project and download the payload. This is a read-time filter,
// so it cannot make the split row counts exact.
pub(crate) fn is_exact_read_filter(table: &Table, predicate: &Predicate) -> bool {
    if table.new_read_builder().is_exact_filter_pushdown(predicate) {
        return true;
    }
    match predicate {
        Predicate::Leaf {
            column,
            op: PredicateOperator::IsNull | PredicateOperator::IsNotNull,
            ..
        } => {
            let options = table.schema().core_options();
            !options.query_auth_enabled()
                && options.blob_view_resolve_enabled()
                && options.blob_view_fields().contains(column)
        }
        Predicate::And(children) => children
            .iter()
            .all(|child| is_exact_read_filter(table, child)),
        _ => false,
    }
}

#[async_trait]
impl TableProvider for PaimonTableProvider {
    fn schema(&self) -> ArrowSchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn get_table_definition(&self) -> Option<&str> {
        self.table_definition.as_deref()
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.column_defaults.get(column)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        // Column-name matching is case-sensitive on the DataFusion path.
        //
        // DataFusion resolves projection/filter columns against the provider
        // schema (`schema()`, which exposes the original field casing) during
        // logical planning, *before* `scan` is called. `enable_ident_normalization`
        // only lowercases unquoted identifiers at parse time; it does not make
        // schema resolution case-insensitive. So a genuine case mismatch
        // (`SELECT name` against a `Name` field) already fails at planning and
        // never reaches this code — see the negative test in `tests/read_tables.rs`.
        // Case-insensitive column matching is therefore offered only through the
        // direct ReadBuilder API (core / C / Python), not via SQL.
        let case_sensitive = true;
        // Plan splits eagerly so we know partition count upfront.
        let read_fields = self.read_fields();
        let core_options = self.table.schema().core_options();
        // Row ID lookups use range pruning. Mixed predicates keep the regular
        // scan path and DataFusion evaluates the row ID filter on its results.
        let filter_fields = if core_options.data_evolution_enabled()
            && filters.iter().all(|filter| {
                filter
                    .column_refs()
                    .iter()
                    .all(|column| column.name == ROW_ID_FIELD_NAME)
            }) {
            read_fields.as_slice()
        } else {
            self.table.schema().fields()
        };
        let filter_analysis = analyze_filters_with_spatial_envelope(
            filters,
            filter_fields,
            case_sensitive,
            allows_spatial_envelope(&self.table),
        );
        let mut read_builder = self.table.new_read_builder();
        if let Some(head) = &self.snapshot {
            read_builder.with_snapshot(head.clone()).with_full_scan();
        }
        read_builder.with_case_sensitive(case_sensitive);
        if let Some(indices) = projection {
            let read_type = indices
                .iter()
                .map(|&i| read_fields[i].clone())
                .collect::<Vec<_>>();
            read_builder.with_read_type(read_type);
        } else if self.selected_read_fields.is_some() {
            read_builder.with_read_type(read_fields.clone());
        }
        if let Some(filter) = filter_analysis.scan_predicate {
            read_builder.with_filter(filter);
        }
        let pushed_limit = limit.filter(|_| !filter_analysis.requires_residual);
        if let Some(limit) = pushed_limit {
            read_builder.with_limit(limit);
        }
        let scan = read_builder.new_scan();
        // DataFusion's Python FFI may poll `TableProvider::scan()` without an active
        // Tokio runtime. `scan.plan()` can reach OpenDAL/Tokio filesystem calls while
        // reading Paimon metadata, so we must provide a runtime here instead of
        // assuming the caller already entered one.
        let plan = await_with_runtime(scan.plan())
            .await
            .map_err(|error| to_datafusion_table_error(error, self.table.identifier()))?;

        let target = state.config_options().execution.target_partitions;
        let filter_exact = !filter_analysis.requires_residual
            && filter_analysis
                .pushed_predicate
                .as_ref()
                .is_none_or(|p| read_builder.is_exact_filter_pushdown(p));
        PaimonScanBuilder {
            table: &self.table,
            schema: &self.schema,
            plan,
            projection,
            pushed_predicate: filter_analysis.pushed_predicate,
            limit: pushed_limit,
            target_partitions: target,
            filter_exact,
            case_sensitive,
        }
        .build_with_read_fields(read_fields)
    }

    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.ensure_writable()?;
        if self.table.is_branch_reference() {
            return Err(datafusion::error::DataFusionError::NotImplemented(format!(
                "Writing to Paimon branch '{}' is not supported",
                self.table.branch()
            )));
        }
        let overwrite = match insert_op {
            InsertOp::Append => false,
            InsertOp::Overwrite => true,
            other => {
                return Err(datafusion::error::DataFusionError::NotImplemented(format!(
                    "{other} is not supported for Paimon tables"
                )));
            }
        };
        let write_schema = if is_sparse_update(&self.table) {
            input.schema()
        } else {
            self.schema.clone()
        };
        let sink = PaimonDataSink::new(self.table.clone(), write_schema, overwrite);
        Ok(Arc::new(DataSinkExec::new(input, Arc::new(sink), None)))
    }

    async fn merge_into(
        &self,
        state: &dyn Session,
        source: Arc<dyn ExecutionPlan>,
        merge_schema: DFSchemaRef,
        on: Expr,
        clauses: Vec<MergeIntoClause>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.ensure_writable()?;
        crate::merge_into::plan_merge(state, self.table.clone(), source, merge_schema, on, clauses)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        let fields = datafusion_read_fields(&self.table);
        // SQL reads resolve columns case-sensitively (see `scan`), so classify
        // pushdown the same way.
        let case_sensitive = true;
        let allow_spatial_envelope = allows_spatial_envelope(&self.table);

        Ok(filters
            .iter()
            .map(|filter| {
                classify_filter_pushdown_with_spatial_envelope(
                    filter,
                    &fields,
                    case_sensitive,
                    allow_spatial_envelope,
                    |predicate| is_exact_read_filter(&self.table, predicate),
                )
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use datafusion::datasource::TableProvider;
    use datafusion::logical_expr::{col, lit, Expr};
    use datafusion::prelude::{SessionConfig, SessionContext};
    use paimon::catalog::Identifier;
    use paimon::spec::{ArrayType, MapType, RowType, VarCharType};
    use paimon::{Catalog, DataSplit};

    use crate::golden_warehouse::{test_catalog as create_catalog, TestWarehouse};
    use crate::physical_plan::PaimonTableScan;

    #[test]
    fn test_bucket_round_robin_distributes_evenly() {
        let result = bucket_round_robin(vec![0, 1, 2, 3, 4], 3);
        assert_eq!(result, vec![vec![0, 3], vec![1, 4], vec![2]]);
    }

    #[test]
    fn test_bucket_round_robin_fewer_items_than_buckets() {
        let result = bucket_round_robin(vec![10, 20], 2);
        assert_eq!(result, vec![vec![10], vec![20]]);
    }

    #[test]
    fn test_bucket_round_robin_single_bucket() {
        let result = bucket_round_robin(vec![1, 2, 3], 1);
        assert_eq!(result, vec![vec![1, 2, 3]]);
    }

    async fn create_provider(table_name: &str) -> (TestWarehouse, PaimonTableProvider) {
        let (warehouse, catalog) = create_catalog();
        let identifier = Identifier::new("default", table_name);
        let table = catalog
            .get_table(&identifier)
            .await
            .expect("Failed to get table");

        let provider =
            PaimonTableProvider::try_new(table).expect("Failed to create table provider");
        (warehouse, provider)
    }

    #[tokio::test]
    async fn snapshot_provider_cannot_be_a_merge_target() {
        let (_warehouse, provider) = create_provider("partitioned_log_table").await;
        let snapshot = provider
            .table()
            .resolve_read_snapshot()
            .await
            .unwrap()
            .unwrap();
        for head in [Some(&snapshot), None] {
            let ctx = SessionContext::new();
            let target = PaimonTableProvider::try_new(provider.table().clone())
                .unwrap()
                .with_snapshot(head);
            ctx.register_table("pinned", Arc::new(target)).unwrap();
            let df = ctx.sql("MERGE INTO pinned t USING (VALUES (1)) s(id) ON t.id = s.id WHEN MATCHED THEN DELETE").await.unwrap();
            let error = df.create_physical_plan().await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("Cannot write through a snapshot read"),
                "{error}"
            );
        }
    }

    async fn plan_partitions(
        provider: &PaimonTableProvider,
        filters: Vec<Expr>,
        limit: Option<usize>,
    ) -> Vec<Arc<[DataSplit]>> {
        let plan = plan_scan(provider, filters, limit).await;
        let scan = plan
            .downcast_ref::<PaimonTableScan>()
            .expect("Expected PaimonTableScan");

        scan.planned_partitions().to_vec()
    }

    async fn plan_scan(
        provider: &PaimonTableProvider,
        filters: Vec<Expr>,
        limit: Option<usize>,
    ) -> Arc<dyn ExecutionPlan> {
        let config = SessionConfig::new().with_target_partitions(8);
        let ctx = SessionContext::new_with_config(config);
        let state = ctx.state();
        provider
            .scan(&state, None, &filters, limit)
            .await
            .expect("scan() should succeed")
    }

    fn extract_dt_partition_set(planned_partitions: &[Arc<[DataSplit]>]) -> BTreeSet<String> {
        planned_partitions
            .iter()
            .flat_map(|splits| splits.iter())
            .map(|split| {
                split
                    .partition()
                    .get_string(0)
                    .expect("Failed to decode dt")
                    .to_string()
            })
            .collect()
    }

    fn extract_dt_hr_partition_set(
        planned_partitions: &[Arc<[DataSplit]>],
    ) -> BTreeSet<(String, i32)> {
        planned_partitions
            .iter()
            .flat_map(|splits| splits.iter())
            .map(|split| {
                let partition = split.partition();
                (
                    partition
                        .get_string(0)
                        .expect("Failed to decode dt")
                        .to_string(),
                    partition.get_int(1).expect("Failed to decode hr"),
                )
            })
            .collect()
    }

    fn empty_binary_stats_json() -> serde_json::Value {
        let row = paimon::spec::EMPTY_SERIALIZED_ROW.as_slice().to_vec();
        serde_json::json!({
            "_MIN_VALUES": row,
            "_MAX_VALUES": row,
            "_NULL_COUNTS": [],
        })
    }

    fn data_evolution_file(
        file_name: &str,
        file_size: i64,
        row_count: i64,
        first_row_id: i64,
        write_cols: &[&str],
    ) -> paimon::spec::DataFileMeta {
        serde_json::from_value(serde_json::json!({
            "_FILE_NAME": file_name,
            "_FILE_SIZE": file_size,
            "_ROW_COUNT": row_count,
            "_MIN_KEY": [],
            "_MAX_KEY": [],
            "_KEY_STATS": empty_binary_stats_json(),
            "_VALUE_STATS": empty_binary_stats_json(),
            "_MIN_SEQUENCE_NUMBER": 0,
            "_MAX_SEQUENCE_NUMBER": 0,
            "_SCHEMA_ID": 0,
            "_LEVEL": 1,
            "_EXTRA_FILES": [],
            "_CREATION_TIME": null,
            "_DELETE_ROW_COUNT": null,
            "_EMBEDDED_FILE_INDEX": null,
            "_FILE_SOURCE": null,
            "_VALUE_STATS_COLS": null,
            "_FIRST_ROW_ID": first_row_id,
            "_WRITE_COLS": write_cols,
            "_EXTERNAL_PATH": null,
        }))
        .expect("test data file should deserialize")
    }

    fn manifest_file_meta(
        file_name: &str,
        file_size: i64,
        num_added_files: i64,
    ) -> paimon::spec::ManifestFileMeta {
        serde_json::from_value(serde_json::json!({
            "_VERSION": 2,
            "_FILE_NAME": file_name,
            "_FILE_SIZE": file_size,
            "_NUM_ADDED_FILES": num_added_files,
            "_NUM_DELETED_FILES": 0,
            "_PARTITION_STATS": empty_binary_stats_json(),
            "_SCHEMA_ID": 0,
        }))
        .expect("test manifest file meta should deserialize")
    }

    async fn data_evolution_projection_pruning_provider() -> PaimonTableProvider {
        use paimon::io::FileIOBuilder;
        use paimon::spec::{
            CommitKind, DataType, FileKind, IntType, Manifest, ManifestEntry, ManifestList,
            Schema as PaimonSchema, Snapshot, TableSchema,
        };
        use paimon::table::{SnapshotManager, Table};

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = format!("memory:/df_de_projection_pruning_{}", uuid::Uuid::new_v4());
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();

        let schema = PaimonSchema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::Int(IntType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        let table = Table::new(
            file_io.clone(),
            Identifier::new("default", "df_de_projection_pruning"),
            table_path.clone(),
            table_schema,
            None,
        );

        let partition = paimon::spec::EMPTY_SERIALIZED_ROW.as_slice().to_vec();
        let entries = vec![
            ManifestEntry::new(
                FileKind::Add,
                partition.clone(),
                0,
                1,
                data_evolution_file("id.parquet", 11, 10, 0, &["id"]),
                2,
            ),
            ManifestEntry::new(
                FileKind::Add,
                partition,
                0,
                1,
                data_evolution_file("name.parquet", 13, 10, 0, &["name"]),
                2,
            ),
        ];

        let manifest_name = "manifest-de-projection-0";
        let manifest_path = format!("{table_path}/manifest/{manifest_name}");
        Manifest::write(&file_io, &manifest_path, &entries)
            .await
            .unwrap();
        let manifest_size = file_io
            .new_input(&manifest_path)
            .unwrap()
            .metadata()
            .await
            .unwrap()
            .size;

        let base_list_name = "base-list-de-projection";
        let delta_list_name = "delta-list-de-projection";
        ManifestList::write(
            &file_io,
            &format!("{table_path}/manifest/{base_list_name}"),
            &[manifest_file_meta(
                manifest_name,
                manifest_size as i64,
                entries.len() as i64,
            )],
        )
        .await
        .unwrap();
        ManifestList::write(
            &file_io,
            &format!("{table_path}/manifest/{delta_list_name}"),
            &[],
        )
        .await
        .unwrap();

        let snapshot = Snapshot::builder()
            .version(3)
            .id(1)
            .schema_id(0)
            .base_manifest_list(base_list_name.to_string())
            .delta_manifest_list(delta_list_name.to_string())
            .commit_user("test-user".to_string())
            .commit_identifier(1)
            .commit_kind(CommitKind::APPEND)
            .time_millis(1)
            .total_record_count(Some(10))
            .delta_record_count(Some(10))
            .build();
        let snapshot_manager = SnapshotManager::new(file_io, table_path);
        assert!(snapshot_manager.commit_snapshot(&snapshot).await.unwrap());

        PaimonTableProvider::try_new(table).expect("provider should be created")
    }

    #[tokio::test]
    async fn test_datafusion_schema_hides_paimon_field_ids() {
        let provider = data_evolution_projection_pruning_provider().await;

        for field in provider.schema().fields() {
            assert!(
                !field.metadata().contains_key("PARQUET:field_id"),
                "storage field id leaked through DataFusion schema for {}",
                field.name()
            );
        }
    }

    #[test]
    fn test_datafusion_schema_uses_views_only_for_top_level_strings() {
        let string_type = || DataType::VarChar(VarCharType::string_type());
        let schema = datafusion_arrow_schema(
            &[
                DataField::new(0, "plain".to_string(), string_type()),
                DataField::new(
                    1,
                    "array".to_string(),
                    DataType::Array(ArrayType::new(string_type())),
                ),
                DataField::new(
                    2,
                    "map".to_string(),
                    DataType::Map(MapType::new(string_type(), string_type())),
                ),
                DataField::new(
                    3,
                    "row".to_string(),
                    DataType::Row(RowType::new(vec![DataField::new(
                        4,
                        "nested".to_string(),
                        string_type(),
                    )])),
                ),
            ],
            true,
        )
        .expect("DataFusion schema should be created");

        assert_eq!(schema.field(0).data_type(), &ArrowDataType::Utf8View);

        let ArrowDataType::List(element) = schema.field(1).data_type() else {
            panic!("array field should map to an Arrow List");
        };
        assert_eq!(element.data_type(), &ArrowDataType::Utf8);

        let ArrowDataType::Map(entries, _) = schema.field(2).data_type() else {
            panic!("map field should map to an Arrow Map");
        };
        let ArrowDataType::Struct(map_fields) = entries.data_type() else {
            panic!("map entries should map to an Arrow Struct");
        };
        assert_eq!(map_fields[0].data_type(), &ArrowDataType::Utf8);
        assert_eq!(map_fields[1].data_type(), &ArrowDataType::Utf8);

        let ArrowDataType::Struct(row_fields) = schema.field(3).data_type() else {
            panic!("row field should map to an Arrow Struct");
        };
        assert_eq!(row_fields[0].data_type(), &ArrowDataType::Utf8);
    }

    #[test]
    fn test_datafusion_schema_uses_declared_nullability() {
        let decimal =
            DataType::Decimal(paimon::spec::DecimalType::with_nullable(false, 3, 2).unwrap());
        let fields = vec![
            DataField::new(0, "value".into(), decimal.clone()),
            DataField::new(1, "values".into(), DataType::Array(ArrayType::new(decimal))),
        ];
        let schema = datafusion_arrow_schema(&fields, false).unwrap();
        assert!(!schema.field(0).is_nullable());
        let ArrowDataType::List(child) = schema.field(1).data_type() else {
            panic!()
        };
        assert!(!child.is_nullable());
    }

    fn planned_file_names(scan: &PaimonTableScan) -> Vec<String> {
        let mut names = scan
            .planned_partitions()
            .iter()
            .flat_map(|partition| partition.iter())
            .flat_map(|split| split.data_files().iter())
            .map(|file| file.file_name.clone())
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    #[tokio::test]
    async fn test_scan_partition_filter_plans_matching_partition_set() {
        let (_warehouse, provider) = create_provider("partitioned_log_table").await;
        let planned_partitions =
            plan_partitions(&provider, vec![col("dt").eq(lit("2024-01-01"))], None).await;

        assert_eq!(
            extract_dt_partition_set(&planned_partitions),
            BTreeSet::from(["2024-01-01".to_string()]),
        );
    }

    #[tokio::test]
    async fn test_scan_mixed_and_filter_keeps_partition_pruning() {
        let (_warehouse, provider) = create_provider("partitioned_log_table").await;
        let planned_partitions = plan_partitions(
            &provider,
            vec![col("dt").eq(lit("2024-01-01")).and(col("id").gt(lit(1)))],
            None,
        )
        .await;

        assert_eq!(
            extract_dt_partition_set(&planned_partitions),
            BTreeSet::from(["2024-01-01".to_string()]),
        );
    }

    #[tokio::test]
    async fn test_scan_multi_partition_filter_plans_exact_partition_set() {
        let (_warehouse, provider) = create_provider("multi_partitioned_log_table").await;

        let dt_only_partitions =
            plan_partitions(&provider, vec![col("dt").eq(lit("2024-01-01"))], None).await;
        let dt_hr_partitions = plan_partitions(
            &provider,
            vec![col("dt").eq(lit("2024-01-01")).and(col("hr").eq(lit(10)))],
            None,
        )
        .await;

        assert_eq!(
            extract_dt_hr_partition_set(&dt_only_partitions),
            BTreeSet::from([
                ("2024-01-01".to_string(), 10),
                ("2024-01-01".to_string(), 20),
            ]),
        );
        assert_eq!(
            extract_dt_hr_partition_set(&dt_hr_partitions),
            BTreeSet::from([("2024-01-01".to_string(), 10)]),
        );
    }

    #[tokio::test]
    async fn test_scan_partially_translated_not_filter_prunes_partitions_but_skips_limit_hint() {
        let (_warehouse, provider) = create_provider("multi_partitioned_log_table").await;
        let filter = col("dt")
            .eq(lit("2024-01-01"))
            .and(Expr::Not(Box::new(col("hr").eq(lit(10)))));
        let full_plan = plan_partitions(&provider, vec![filter.clone()], None).await;
        let plan = plan_scan(&provider, vec![filter], Some(1)).await;
        let scan = plan
            .downcast_ref::<PaimonTableScan>()
            .expect("Expected PaimonTableScan");

        assert_eq!(scan.limit(), None);
        assert_eq!(
            extract_dt_hr_partition_set(scan.planned_partitions()),
            BTreeSet::from([("2024-01-01".to_string(), 20)]),
        );
        assert_eq!(
            scan.planned_partitions()
                .iter()
                .map(|partition| partition.len())
                .sum::<usize>(),
            full_plan
                .iter()
                .map(|partition| partition.len())
                .sum::<usize>()
        );
    }

    #[tokio::test]
    async fn test_scan_keeps_pushed_predicate_for_execute() {
        let (_warehouse, provider) = create_provider("partitioned_log_table").await;
        let filter = col("id").gt(lit(1));

        let config = SessionConfig::new().with_target_partitions(8);
        let ctx = SessionContext::new_with_config(config);
        let state = ctx.state();
        let plan = provider
            .scan(&state, None, std::slice::from_ref(&filter), None)
            .await
            .expect("scan() should succeed");
        let scan = plan
            .downcast_ref::<PaimonTableScan>()
            .expect("Expected PaimonTableScan");

        let expected = build_pushed_predicate(&[filter], provider.table().schema().fields())
            .expect("data filter should translate");

        assert_eq!(scan.pushed_predicate(), Some(&expected));
    }

    #[tokio::test]
    async fn test_scan_pushes_not_as_inexact_and_skips_limit_hint() {
        let provider = data_evolution_projection_pruning_provider().await;
        let filter = Expr::Not(Box::new(col("id").eq(lit(1))));
        let plan = plan_scan(&provider, vec![filter.clone()], Some(1)).await;
        let scan = plan
            .downcast_ref::<PaimonTableScan>()
            .expect("Expected PaimonTableScan");

        let expected = build_pushed_predicate(&[filter], provider.table().schema().fields())
            .expect("NOT filter should translate as inexact pushdown");

        assert_eq!(scan.pushed_predicate(), Some(&expected));
        assert!(!scan.filter_exact());
        assert_eq!(scan.limit(), None);
    }

    #[tokio::test]
    async fn test_scan_applies_projection_to_data_evolution_planning() {
        let provider = data_evolution_projection_pruning_provider().await;
        let config = SessionConfig::new().with_target_partitions(8);
        let ctx = SessionContext::new_with_config(config);
        let state = ctx.state();

        let full_plan = provider
            .scan(&state, None, &[], None)
            .await
            .expect("full scan should succeed");
        let full_scan = full_plan
            .downcast_ref::<PaimonTableScan>()
            .expect("Expected PaimonTableScan");
        assert_eq!(
            planned_file_names(full_scan),
            vec!["id.parquet".to_string(), "name.parquet".to_string()]
        );

        let projection = vec![1];
        let projected_plan = provider
            .scan(&state, Some(&projection), &[], None)
            .await
            .expect("projected scan should succeed");
        let projected_scan = projected_plan
            .downcast_ref::<PaimonTableScan>()
            .expect("Expected PaimonTableScan");

        assert_eq!(
            planned_file_names(projected_scan),
            vec!["name.parquet".to_string()]
        );
    }

    #[tokio::test]
    async fn test_scan_applies_limit_hint_only_when_safe() {
        let (_warehouse, provider) = create_provider("partitioned_log_table").await;
        let full_plan = plan_partitions(&provider, vec![], None).await;
        let plan = plan_scan(&provider, vec![], Some(1)).await;
        let scan = plan
            .downcast_ref::<PaimonTableScan>()
            .expect("Expected PaimonTableScan");

        assert_eq!(scan.limit(), Some(1));
        assert!(
            scan.planned_partitions()
                .iter()
                .map(|partition| partition.len())
                .sum::<usize>()
                < full_plan
                    .iter()
                    .map(|partition| partition.len())
                    .sum::<usize>()
        );
    }

    #[tokio::test]
    async fn test_scan_keeps_limit_but_skips_limit_pruning_for_data_filters() {
        let (_warehouse, provider) = create_provider("partitioned_log_table").await;
        let filter = col("id").gt(lit(1));
        let full_plan = plan_partitions(&provider, vec![filter.clone()], None).await;
        let plan = plan_scan(&provider, vec![filter], Some(1)).await;
        let scan = plan
            .downcast_ref::<PaimonTableScan>()
            .expect("Expected PaimonTableScan");

        assert_eq!(scan.limit(), Some(1));
        assert_eq!(
            scan.planned_partitions()
                .iter()
                .map(|partition| partition.len())
                .sum::<usize>(),
            full_plan
                .iter()
                .map(|partition| partition.len())
                .sum::<usize>()
        );
    }

    #[tokio::test]
    async fn test_insert_into_and_read_back() {
        use paimon::io::FileIOBuilder;
        use paimon::spec::{DataType, IntType, Schema as PaimonSchema, TableSchema};

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/test_df_insert_into";
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();

        let schema = PaimonSchema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        let table = paimon::table::Table::new(
            file_io,
            Identifier::new("default", "test_insert"),
            table_path.to_string(),
            table_schema,
            None,
        );

        let provider = PaimonTableProvider::try_new(table).unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider)).unwrap();

        // INSERT INTO
        let result = ctx
            .sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Verify count output
        let count_array = result[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            .unwrap();
        assert_eq!(count_array.value(0), 3);

        // Read back
        let batches = ctx
            .sql("SELECT id, value FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            let vals = batch
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((ids.value(i), vals.value(i)));
            }
        }
        assert_eq!(rows, vec![(1, 10), (2, 20), (3, 30)]);
    }

    #[tokio::test]
    async fn test_insert_overwrite() {
        use paimon::io::FileIOBuilder;
        use paimon::spec::{DataType, IntType, Schema as PaimonSchema, TableSchema, VarCharType};

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/test_df_insert_overwrite";
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();

        let schema = PaimonSchema::builder()
            .column("pt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        let table = paimon::table::Table::new(
            file_io,
            Identifier::new("default", "test_overwrite"),
            table_path.to_string(),
            table_schema,
            None,
        );

        let provider = PaimonTableProvider::try_new(table).unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider)).unwrap();

        // Initial INSERT: partition "a" and "b"
        ctx.sql("INSERT INTO t VALUES ('a', 1), ('a', 2), ('b', 3), ('b', 4)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // INSERT OVERWRITE with only partition "a" data
        // Should overwrite partition "a" but leave partition "b" intact
        ctx.sql("INSERT OVERWRITE t VALUES ('a', 10), ('a', 20)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Read back
        let batches = ctx
            .sql("SELECT pt, id FROM t ORDER BY pt, id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for batch in &batches {
            let pts = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::StringViewArray>()
                .unwrap();
            let ids = batch
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((pts.value(i).to_string(), ids.value(i)));
            }
        }
        // Partition "a" overwritten with new data, partition "b" untouched
        assert_eq!(
            rows,
            vec![
                ("a".to_string(), 10),
                ("a".to_string(), 20),
                ("b".to_string(), 3),
                ("b".to_string(), 4),
            ]
        );
    }

    #[tokio::test]
    async fn test_insert_overwrite_unpartitioned() {
        use paimon::io::FileIOBuilder;
        use paimon::spec::{DataType, IntType, Schema as PaimonSchema, TableSchema};

        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_path = "memory:/test_df_insert_overwrite_unpart";
        file_io
            .mkdirs(&format!("{table_path}/snapshot/"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{table_path}/manifest/"))
            .await
            .unwrap();

        let schema = PaimonSchema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        let table = paimon::table::Table::new(
            file_io,
            Identifier::new("default", "test_overwrite_unpart"),
            table_path.to_string(),
            table_schema,
            None,
        );

        let provider = PaimonTableProvider::try_new(table).unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(provider)).unwrap();

        // Initial INSERT
        ctx.sql("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // INSERT OVERWRITE on unpartitioned table — full table overwrite
        ctx.sql("INSERT OVERWRITE t VALUES (4, 40), (5, 50)")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let batches = ctx
            .sql("SELECT id, value FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let mut rows = Vec::new();
        for batch in &batches {
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            let vals = batch
                .column(1)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int32Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((ids.value(i), vals.value(i)));
            }
        }
        // Old data fully replaced
        assert_eq!(rows, vec![(4, 40), (5, 50)]);
    }

    /// An INSERT of 8 in-memory batches with 2 rows each into a memory table
    /// with columns `id`, `value` and `pt`.
    struct EightBatchInsert<'a> {
        name: &'a str,
        options: &'a [(&'a str, &'a str)],
        primary_keys: &'a [&'a str],
        partition_keys: &'a [&'a str],
        overwrite: bool,
        target_partitions: usize,
    }

    /// Outcome of an [`EightBatchInsert`].
    #[derive(Debug)]
    struct InsertOutcome {
        /// Row count reported by the INSERT.
        count: u64,
        latest_snapshot_id: Option<i64>,
        /// Row counts of the committed data files, sorted.
        file_rows: Vec<i64>,
        /// `(id, value, pt)` read back, sorted.
        rows: Vec<(i32, i32, i32)>,
    }

    impl EightBatchInsert<'_> {
        fn new(name: &str) -> EightBatchInsert<'_> {
            EightBatchInsert {
                name,
                options: &[],
                primary_keys: &[],
                partition_keys: &[],
                overwrite: false,
                // Fixed so that the writer cap does not depend on the host's cores.
                target_partitions: 8,
            }
        }

        /// The source is one in-memory partition; batch `i` holds ids `2i` and
        /// `2i + 1`, with `value = id * 10` and `pt = id % 2`.
        async fn run(&self) -> DFResult<InsertOutcome> {
            use datafusion::arrow::array::{Int32Array, UInt64Array};
            use datafusion::arrow::datatypes::{DataType as ArrowType, Field, Schema};
            use datafusion::arrow::record_batch::RecordBatch;
            use datafusion::datasource::MemTable;
            use paimon::io::FileIOBuilder;
            use paimon::spec::{DataType, IntType, Schema as PaimonSchema, TableSchema};

            let file_io = FileIOBuilder::new("memory").build().unwrap();
            let table_path = format!("memory:/{}", self.name);
            for dir in ["snapshot", "manifest"] {
                file_io
                    .mkdirs(&format!("{table_path}/{dir}/"))
                    .await
                    .unwrap();
            }
            let mut builder = PaimonSchema::builder()
                .column("id", DataType::Int(IntType::with_nullable(false)))
                .column("value", DataType::Int(IntType::new()))
                .column("pt", DataType::Int(IntType::with_nullable(false)))
                .primary_key(self.primary_keys.iter().copied())
                .partition_keys(self.partition_keys.iter().copied());
            for (key, value) in self.options {
                builder = builder.option(*key, *value);
            }
            let table = paimon::table::Table::new(
                file_io,
                Identifier::new("default", self.name),
                table_path,
                TableSchema::new(0, &builder.build().unwrap()),
                None,
            );

            let schema = Arc::new(Schema::new(vec![
                Field::new("id", ArrowType::Int32, false),
                Field::new("value", ArrowType::Int32, true),
                Field::new("pt", ArrowType::Int32, false),
            ]));
            let batches = (0..8)
                .map(|i| {
                    RecordBatch::try_new(
                        schema.clone(),
                        vec![
                            Arc::new(Int32Array::from(vec![2 * i, 2 * i + 1])),
                            Arc::new(Int32Array::from(vec![20 * i, 20 * i + 10])),
                            Arc::new(Int32Array::from(vec![0, 1])),
                        ],
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            let config = SessionConfig::new().with_target_partitions(self.target_partitions);
            let ctx = SessionContext::new_with_config(config);
            ctx.register_table("src", Arc::new(MemTable::try_new(schema, vec![batches])?))?;
            ctx.register_table("t", Arc::new(PaimonTableProvider::try_new(table.clone())?))?;

            let verb = if self.overwrite {
                "INSERT OVERWRITE"
            } else {
                "INSERT INTO"
            };
            let result = ctx
                .sql(&format!("{verb} t SELECT id, value, pt FROM src"))
                .await?
                .collect()
                .await?;
            let count = result[0]
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0);

            let latest_snapshot_id = table
                .snapshot_manager()
                .get_latest_snapshot_id()
                .await
                .unwrap();
            let plan = table.new_read_builder().new_scan().plan().await.unwrap();
            let mut file_rows = plan
                .splits()
                .iter()
                .flat_map(|split| split.data_files().iter().map(|file| file.row_count))
                .collect::<Vec<_>>();
            file_rows.sort();

            let mut rows = Vec::new();
            for batch in ctx
                .sql("SELECT id, value, pt FROM t")
                .await?
                .collect()
                .await?
            {
                let column = |index: usize| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap()
                        .clone()
                };
                let (ids, values, pts) = (column(0), column(1), column(2));
                rows.extend(
                    (0..batch.num_rows()).map(|i| (ids.value(i), values.value(i), pts.value(i))),
                );
            }
            rows.sort();
            Ok(InsertOutcome {
                count,
                latest_snapshot_id,
                file_rows,
                rows,
            })
        }
    }

    /// The 16 source rows of an [`EightBatchInsert`].
    fn expected_rows() -> Vec<(i32, i32, i32)> {
        (0..16).map(|id| (id, id * 10, id % 2)).collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_insert_into_parallel_writers_commit_once() {
        let outcome = EightBatchInsert {
            options: &[("sink.parallelism", "4")],
            ..EightBatchInsert::new("test_df_parallel_insert")
        }
        .run()
        .await
        .unwrap();

        assert_eq!(outcome.count, 16);
        assert_eq!(outcome.rows, expected_rows());
        // All writers' messages go into one commit, so one snapshot.
        assert_eq!(outcome.latest_snapshot_id, Some(1));
        // 8 batches dealt round-robin to 4 writers: each writer receives
        // 2 batches (4 rows) and closes one file. A single writer would
        // leave one file of 16 rows.
        assert_eq!(outcome.file_rows, vec![4, 4, 4, 4]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_insert_into_parallel_writers_on_partitioned_table() {
        let outcome = EightBatchInsert {
            options: &[("sink.parallelism", "4")],
            partition_keys: &["pt"],
            ..EightBatchInsert::new("test_df_parallel_partitioned_insert")
        }
        .run()
        .await
        .unwrap();

        assert_eq!(outcome.count, 16);
        assert_eq!(outcome.rows, expected_rows());
        assert_eq!(outcome.latest_snapshot_id, Some(1));
        // Every batch holds one row of each of the 2 partitions, so each of
        // the 4 writers writes a 2-row file in both partitions: 4 x 2 files.
        assert_eq!(outcome.file_rows, vec![2; 4 * 2]);
    }

    #[tokio::test]
    async fn test_insert_into_caps_writers_at_target_partitions() {
        let outcome = EightBatchInsert {
            options: &[("sink.parallelism", "4")],
            target_partitions: 2,
            ..EightBatchInsert::new("test_df_capped_parallel_insert")
        }
        .run()
        .await
        .unwrap();

        assert_eq!(outcome.rows, expected_rows());
        // min(4, 2) writers, each receiving 4 batches (8 rows).
        assert_eq!(outcome.file_rows, vec![8, 8]);
    }

    #[tokio::test]
    async fn test_insert_into_without_sink_parallelism_uses_one_writer() {
        let outcome = EightBatchInsert::new("test_df_default_insert")
            .run()
            .await
            .unwrap();

        assert_eq!(outcome.count, 16);
        assert_eq!(outcome.rows, expected_rows());
        assert_eq!(outcome.latest_snapshot_id, Some(1));
        assert_eq!(outcome.file_rows, vec![16]);
    }

    #[tokio::test]
    async fn test_sink_parallelism_keeps_single_writer_outside_unaware_append_insert() {
        let parallel: &[(&str, &str)] = &[("sink.parallelism", "4")];
        let fixed_bucket: &[(&str, &str)] = &[
            ("bucket", "1"),
            ("bucket-key", "id"),
            ("sink.parallelism", "4"),
        ];
        let cases = [
            // A fixed bucket is owned by one writer.
            EightBatchInsert {
                options: fixed_bucket,
                ..EightBatchInsert::new("test_df_single_writer_fixed_bucket")
            },
            // A primary-key table with the default dynamic bucket (-1).
            EightBatchInsert {
                options: parallel,
                primary_keys: &["id"],
                ..EightBatchInsert::new("test_df_single_writer_primary_key")
            },
            // INSERT OVERWRITE into a bucket-unaware append-only table.
            EightBatchInsert {
                options: parallel,
                overwrite: true,
                ..EightBatchInsert::new("test_df_single_writer_overwrite")
            },
        ];
        for case in cases {
            let outcome = case.run().await.unwrap();
            assert_eq!(outcome.count, 16, "{}", case.name);
            assert_eq!(outcome.rows, expected_rows(), "{}", case.name);
            assert_eq!(outcome.latest_snapshot_id, Some(1), "{}", case.name);
            // One writer leaves one file with all 16 rows; 4 writers would
            // leave 4 files.
            assert_eq!(outcome.file_rows, vec![16], "{}", case.name);
        }
    }

    #[tokio::test]
    async fn test_sink_parallelism_minus_one_keeps_single_writer() {
        // -1 is Flink's PARALLELISM_DEFAULT, and Java FlinkSinkBuilder treats
        // null or -1 as an unset sink parallelism. A table configured that
        // way for Flink stays writable and keeps the single writer, as
        // without the option.
        let minus_one: &[(&str, &str)] = &[("sink.parallelism", "-1")];
        let fixed_bucket: &[(&str, &str)] = &[
            ("bucket", "1"),
            ("bucket-key", "id"),
            ("sink.parallelism", "-1"),
        ];
        let cases = [
            EightBatchInsert {
                options: minus_one,
                ..EightBatchInsert::new("test_df_minus_one_append")
            },
            EightBatchInsert {
                options: fixed_bucket,
                ..EightBatchInsert::new("test_df_minus_one_fixed_bucket")
            },
            EightBatchInsert {
                options: minus_one,
                primary_keys: &["id"],
                ..EightBatchInsert::new("test_df_minus_one_primary_key")
            },
            EightBatchInsert {
                options: minus_one,
                overwrite: true,
                ..EightBatchInsert::new("test_df_minus_one_overwrite")
            },
        ];
        for case in cases {
            let outcome = case.run().await.unwrap();
            assert_eq!(outcome.count, 16, "{}", case.name);
            assert_eq!(outcome.rows, expected_rows(), "{}", case.name);
            assert_eq!(outcome.latest_snapshot_id, Some(1), "{}", case.name);
            assert_eq!(outcome.file_rows, vec![16], "{}", case.name);
        }
    }

    #[tokio::test]
    async fn test_insert_into_rejects_invalid_sink_parallelism() {
        // Java Integer.parseInt rejects " 4", and Flink accepts only a
        // positive parallelism or -1 (OperatorValidationUtils). The option is
        // checked before deciding whether it applies, so a primary-key table
        // fails too.
        let cases: [(&str, &str, &[&str]); 4] = [
            ("test_df_invalid_parallelism_zero", "0", &[]),
            ("test_df_invalid_parallelism_negative", "-2", &[]),
            ("test_df_invalid_parallelism_space", " 4", &[]),
            ("test_df_invalid_parallelism_primary_key", "0", &["id"]),
        ];
        for (name, value, primary_keys) in cases {
            let error = EightBatchInsert {
                options: &[("sink.parallelism", value)],
                primary_keys,
                ..EightBatchInsert::new(name)
            }
            .run()
            .await
            .unwrap_err();

            assert!(
                error
                    .to_string()
                    .contains("'sink.parallelism' must be a positive integer or -1"),
                "{name}: {error}"
            );
        }
    }
}
