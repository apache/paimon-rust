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

//! Unstable execution bridge for the repository's language bindings and benchmarks.
//!
//! Source plans are the public input to search readers. Candidate and scoring
//! requests below are internal execution stages: Core owns their ordering and
//! global result coordination. Writer adapters forward their existing commit
//! identifiers through the same bridge. This module is available only with `internal-api`.

mod manifest;
pub use manifest::{read_index_manifest, read_manifest, read_manifest_list, read_snapshot_entries};

/// A worker may receive newer files than the schema captured by its reader.
/// Only check columns actually read from these Data Evolution files.
pub async fn validate_split_schema(
    read: &super::TableRead<'_>,
    splits: &[crate::DataSplit],
) -> crate::Result<()> {
    use crate::spec::DataType;
    let table = read.table();
    let schema = table.schema();
    if !schema.core_options().data_evolution_enabled() || !schema.primary_keys().is_empty() {
        return Ok(());
    }
    let splits = read.splits_for_schema_validation(splits)?;
    let mut seen = std::collections::HashSet::new();
    let requested = std::cell::OnceCell::new();
    for file in splits.iter().flat_map(crate::DataSplit::data_files) {
        if file.schema_id <= schema.id()
            || !seen.insert((file.schema_id, file.write_cols.as_deref()))
        {
            continue;
        }
        let ids = requested.get_or_init(|| {
            let mut ids = super::read_builder::projected_read_field_ids_with_predicates(
                Some(read.read_type()),
                read.data_predicates(),
                schema.fields(),
            )?;
            // A restricted read requires the same grant on every split.
            if let Some(grant) = splits
                .iter()
                .filter_map(crate::DataSplit::query_auth_grant)
                .find(|grant| !grant.is_unrestricted())
            {
                grant.extend_read_field_ids(table, read.data_predicates(), &mut ids);
            }
            Some(ids)
        });
        let newer = table.schema_manager().schema(file.schema_id).await?;
        let written = super::data_evolution_reader::resolve_field_ids(file, newer.fields())?;
        for field in newer.fields() {
            if ids.as_ref().is_some_and(|ids| !ids.contains(&field.id()))
                || !written.contains(&field.id())
            {
                continue;
            }
            let Some(old) = schema.fields().iter().find(|old| old.id() == field.id()) else {
                continue;
            };
            let types = match (old.data_type(), field.data_type()) {
                (DataType::Array(a), DataType::Array(b)) => (a.element_type(), b.element_type()),
                types => types,
            };
            if matches!(
                types,
                (DataType::Int(_), DataType::BigInt(_)) | (DataType::Float(_), DataType::Double(_))
            ) {
                return Err(crate::Error::DataInvalid {
                    message: format!("Table {} uses an older schema for widened column {} ({} versus {}). Reload the table before reading newer files.", table.identifier().full_name(), old.name(), old.data_type(), field.data_type()),
                    source: None,
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn stale_reader_checks_hidden_rule_columns_in_partial_files() {
    use super::query_auth::{QueryAuthGrant, Rules};
    use super::table_read::tests::{file, split};
    use crate::spec::{
        BigIntType, DataType, Datum, IntType, PredicateBuilder, Schema, TableSchema,
    };
    use std::sync::Arc;

    let schema = |id, score| {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("score", score)
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        TableSchema::new(id, &schema)
    };
    let table = Table::new(
        crate::io::FileIOBuilder::new("memory").build().unwrap(),
        crate::catalog::Identifier::new("db", "t"),
        "memory:/stale".into(),
        schema(0, DataType::Int(IntType::new())),
        None,
    );
    let newer = schema(1, DataType::BigInt(BigIntType::new()));
    table
        .file_io()
        .new_output(&table.schema_manager().schema_path(1))
        .unwrap()
        .write(serde_json::to_vec(&newer).unwrap().into())
        .await
        .unwrap();
    let fields = table.schema().fields();
    let read = super::TableRead::new(&table, vec![fields[0].clone()], vec![]);
    let filter = PredicateBuilder::new(fields)
        .equal("score", Datum::Int(1))
        .unwrap();
    let mask = Rules::parse(
        &crate::api::AuthTableQueryResponse {
            filter: None,
            column_masking: Some(std::collections::HashMap::from([(
                "id".into(),
                r#"{"name":"FIELD_REF","fieldRef":{"index":1,"name":"score","type":"INT"}}"#.into(),
            )])),
        },
        fields,
    )
    .unwrap();
    for rules in [
        Rules {
            filters: vec![filter.into()],
            masks: vec![],
        },
        mask,
    ] {
        let grant = Arc::new(QueryAuthGrant::new(1, None, rules));
        let partial = |column: &str| {
            let mut data = file(column, 0, None);
            data.schema_id = 1;
            data.write_cols = Some(vec![column.into()]);
            split(vec![data], false).planned(Some(grant.clone()))
        };
        validate_split_schema(&read, &[partial("id")])
            .await
            .unwrap();
        let err = validate_split_schema(&read, &[partial("id"), partial("score")])
            .await
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("older schema for widened column score"));
    }
}

mod split_output;
pub use split_output::{split_output_requirements, SplitOutputRequirements};

pub use super::blob_resolver::batch::{stream_blobs, BlobBatchStream};
pub use super::search_task::{SearchTask, SearchTaskExecutor, SearchTaskResult};
pub use super::update_input::parse_timestamp_text;
use super::{
    BatchVectorRead, CommitMessage, GlobalIndexResult, HybridSearchBuilder, SystemRead, Table,
    TableWrite, VectorRead, VectorScanPlan,
};

/// The resolved view travels with a table, while authorization and snapshot verification
/// always belong to the receiving process.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct TableView {
    branch_reference: bool,
    time_traveled: bool,
    snapshot: Option<crate::spec::Snapshot>,
    dynamic_keys: std::collections::HashSet<String>,
    has_session: bool,
}

impl TableView {
    pub fn capture(table: &Table) -> Self {
        Self {
            branch_reference: table.branch_reference,
            time_traveled: table.time_traveled,
            snapshot: table.travel_snapshot().cloned(),
            dynamic_keys: table.applied_dynamic_option_keys.clone(),
            has_session: table.query_auth_session.is_some(),
        }
    }

    pub fn apply(self, table: &mut Table) {
        table.branch_reference = self.branch_reference;
        table.time_traveled = self.time_traveled;
        table.travel_snapshot = self
            .snapshot
            .as_ref()
            .map(|s| super::ReadSnapshot::new(Some(s)));
        table.applied_dynamic_option_keys = self.dynamic_keys;
        if !self.has_session {
            table.query_auth_session = None;
        }
    }
}

pub fn cached_table_token(table: &Table) -> Option<crate::catalog::RESTToken> {
    let io = table
        .object_table()
        .map_or_else(|| table.file_io(), |object| object.file_io());
    io.provider_as::<crate::catalog::RESTTokenFileIO>()?
        .cached_token()
}

/// Physical layout of the requested BLOBs.
pub enum BlobReadLayout {
    NoBlob,
    Descriptors,
    ViewDescriptors,
    Budgeted,
    Unknown,
}

/// Classify BLOB reads without loading historical schemas.
pub fn blob_read_layout(
    read: &super::TableRead<'_>,
    splits: &[super::DataSplit],
) -> BlobReadLayout {
    use super::managed_blob_writer::managed_blob_kind;
    use super::read_execution::{is_video_file, BlobOutputBudget};
    use crate::arrow::format::decodes_full_record;

    if !read
        .read_type()
        .iter()
        .any(|field| managed_blob_kind(field.data_type()).is_some())
    {
        return BlobReadLayout::NoBlob;
    }
    let table = read.table();
    let schema = table.schema();
    let options = schema.core_options();
    if options.is_format_table()
        || splits.iter().any(|split| {
            split.data_files().iter().any(|file| {
                decodes_full_record(&split.data_file_path(file))
                    || file
                        .extra_files
                        .iter()
                        .any(|name| decodes_full_record(name))
            })
        })
    {
        return BlobReadLayout::Unknown;
    }
    let views = options.blob_view_fields();
    let resolves_view =
        table.has_blob_view_catalog() && options.blob_view_resolve_enabled() && !views.is_empty();
    if options.blob_as_descriptor() {
        return if resolves_view {
            BlobReadLayout::ViewDescriptors
        } else {
            BlobReadLayout::Descriptors
        };
    }
    // Local file sizes cannot bound external payloads.
    if resolves_view || !options.blob_descriptor_fields().is_empty() {
        return BlobReadLayout::Unknown;
    }
    // Authorization and filters can add hidden payload columns.
    let mut fields = options.blob_fields();
    fields.extend(
        schema
            .fields()
            .iter()
            .filter(|field| managed_blob_kind(field.data_type()).is_some())
            .map(|field| field.name().to_owned()),
    );
    fields.retain(|name| !views.contains(name));
    // Older files may still store the view column as a payload.
    if !views.is_empty()
        && splits
            .iter()
            .flat_map(super::DataSplit::data_files)
            .any(|file| {
                file.schema_id != schema.id()
                    || (file.file_name.ends_with(".blob")
                        && file
                            .write_cols
                            .as_ref()
                            .is_none_or(|cols| cols.iter().any(|name| views.contains(name))))
            })
    {
        return BlobReadLayout::Unknown;
    }
    if fields.is_empty() {
        return BlobReadLayout::Descriptors;
    }
    let Ok(max_bytes) = options.blob_output_max_buffered_bytes() else {
        return BlobReadLayout::Unknown;
    };
    // Treat implicit writes as potential BLOB payloads.
    let budget = BlobOutputBudget::new(
        max_bytes,
        fields,
        schema,
        table.schema_manager().clone(),
        true,
    );
    let mut layout = BlobReadLayout::Descriptors;
    for file in splits.iter().flat_map(super::DataSplit::data_files) {
        if file.file_name.ends_with(".blob") {
            if file.file_size <= 0 {
                return BlobReadLayout::Unknown;
            }
            layout = BlobReadLayout::Budgeted;
        } else if !is_video_file(file) && budget.writes_blob_columns(file) {
            return BlobReadLayout::Unknown;
        }
    }
    layout
}

/// Authorize a mutation before external work such as starting a distributed job.
/// Planning and each transported read still acquire their own grants.
pub async fn authorize_update(table: &Table) -> crate::Result<()> {
    table
        .new_read_builder()
        .new_scan()
        .authorize_all_files()
        .await?;
    Ok(())
}

/// Distributed MERGE uses the same physical-row scan as the local writer.
pub async fn plan_for_merge(scan: &super::TableScan<'_>) -> crate::Result<super::Plan> {
    scan.plan_for_update().await
}

/// Only the mutation reader may consume the canonical row ID under a whole-table grant.
pub fn read_for_merge<'a>(read: super::TableRead<'a>) -> super::TableRead<'a> {
    read.for_update()
}

/// Read system metadata using the catalog URI for managed file paths when the
/// binding decoded the table location for FileIO.
pub fn new_system_read_with_catalog_location(
    table: &Table,
    name: &str,
    catalog_location: &str,
) -> crate::Result<SystemRead> {
    SystemRead::new(table.clone(), name, Some(catalog_location))
}

/// Final location of a staged Format Table file. Ordinary manifest messages
/// have no single publication target.
pub fn format_target_path(message: &CommitMessage) -> Option<&str> {
    message
        .format_file
        .as_ref()
        .map(|file| file.target_path.as_str())
}

/// Row count and size in bytes recorded when the staged Format Table file was closed.
pub fn format_file_stats(message: &CommitMessage) -> Option<(i64, i64)> {
    message
        .format_file
        .as_ref()
        .map(|file| (file.record_count, file.file_size))
}

/// Opaque same-version state for transferring a prepared Format Table write
/// to a worker. Java's manifest message serializer cannot encode a staged file.
pub fn format_message_state(message: &CommitMessage) -> crate::Result<Vec<u8>> {
    let file = message
        .format_file
        .as_ref()
        .ok_or_else(|| crate::Error::DataInvalid {
            message: "Expected a Format Table commit message".into(),
            source: None,
        })?;
    serde_json::to_vec(&(&message.partition, file)).map_err(|err| crate::Error::DataInvalid {
        message: format!("Cannot serialize Format Table message: {err}"),
        source: None,
    })
}

/// Restore the file, including the abort decision shared by commit message clones.
pub fn format_message_from_state(state: &[u8], location: &str) -> crate::Result<CommitMessage> {
    let (partition, file): (Vec<u8>, super::commit_message::FormatFileCommit) =
        serde_json::from_slice(state).map_err(|err| crate::Error::DataInvalid {
            message: format!("Invalid Format Table message: {err}"),
            source: None,
        })?;
    let root = location.trim_end_matches('/');
    if !file.staged_path.starts_with(&format!("{root}/_temporary/"))
        || !file.target_path.starts_with(&format!("{root}/"))
        || [&file.staged_path, &file.target_path]
            .iter()
            .any(|path| path.split(['/', '\\']).any(|part| part == ".."))
    {
        return Err(crate::Error::DataInvalid {
            message: "Format Table message does not belong to this table".into(),
            source: None,
        });
    }
    let mut message = CommitMessage::new(partition, 0, vec![]);
    message.format_file = Some(file);
    Ok(message)
}

/// A worker can supply an already resolved head. Check selectors without
/// looking the snapshot up again (its snapshot file may have expired).
pub async fn validate_read_snapshot(table: &Table) -> crate::Result<()> {
    let options = table.schema().core_options();
    options.validate_scan_options()?;
    if options.has_time_travel_selector() {
        let (adapted, _) =
            super::time_travel::adapt_version(&table.tag_manager(), table.schema().options())
                .await?;
        crate::spec::CoreOptions::new(&adapted).try_time_travel_selector()?;
    }
    Ok(())
}

/// Resolve the specified scan selectors with the loaded table's metadata managers.
/// An empty selector set leaves the choice of a default snapshot to the caller.
pub async fn snapshot_for_scan(
    table: &Table,
    selectors: &std::collections::HashMap<String, String>,
) -> crate::Result<Option<crate::spec::Snapshot>> {
    let options = crate::spec::CoreOptions::new(selectors);
    options.validate_scan_options()?;
    let snapshots = table.snapshot_manager();
    if options.scan_creation_time_millis()?.is_some()
        || options.scan_file_creation_time_millis()?.is_some()
    {
        let head = snapshots.get_latest_snapshot().await?;
        return Ok(
            super::time_travel::apply_creation_time(table, options, head)
                .await?
                .0,
        );
    }
    super::time_travel::travel_to_snapshot(&snapshots, &table.tag_manager(), selectors).await
}

/// Validate a branch override before resolving snapshot paths. Keep the shared
/// hint when the lookup stays on the table's current branch.
pub fn snapshot_manager_for_branch(
    table: &Table,
    branch: Option<&str>,
) -> crate::Result<super::SnapshotManager> {
    let manager = table.snapshot_manager();
    match branch {
        Some(name) if name != table.branch() => {
            crate::catalog::validate_branch_name(name)?;
            Ok(manager.with_branch(name))
        }
        _ => Ok(manager),
    }
}

/// Resolve consumer paths relative to the original table, even on a branch handle.
pub fn consumer_manager_for_branch(
    table: &Table,
    branch: Option<&str>,
) -> crate::Result<super::ConsumerManager> {
    if branch.is_none_or(|name| name == table.branch()) {
        return Ok(table.consumer_manager());
    }
    let snapshots = snapshot_manager_for_branch(table, branch)?;
    Ok(super::ConsumerManager::new(
        table.file_io().clone(),
        snapshots.branch_path(),
    ))
}

/// Resolve a tag's snapshot using the filesystem catalog's retained-tag fallback.
pub async fn resolve_tag_snapshot(
    table: &Table,
    snapshot_id: Option<i64>,
) -> crate::Result<crate::spec::Snapshot> {
    crate::catalog::resolve_tag_snapshot(table, snapshot_id).await
}

/// Preserve the loaded table's schema cache only when staying on its branch.
pub fn schema_manager_for_branch(
    table: &Table,
    branch: Option<&str>,
) -> crate::Result<super::SchemaManager> {
    match branch {
        Some(name) if name != table.branch() => {
            let snapshots = snapshot_manager_for_branch(table, Some(name))?;
            Ok(super::SchemaManager::new(
                table.file_io().clone(),
                snapshots.branch_path(),
            ))
        }
        _ => Ok(table.schema_manager().clone()),
    }
}

/// Low-level packed video encoder for language bindings. The caller owns the
/// output stream and publication; table writers should use the normal write API.
pub struct PackedVideoWriter {
    inner: Option<Box<crate::arrow::format::video::writer::VideoFormatWriter>>,
}

impl PackedVideoWriter {
    pub const DEFAULT_COPY_BUFFER_SIZE: usize =
        crate::spec::CoreOptions::DEFAULT_BLOB_COPY_BUFFER_SIZE;

    pub fn new(
        output: Box<dyn crate::io::FileWrite>,
        file_io: Option<crate::io::FileIO>,
        uri_reader_factory: Option<std::sync::Arc<dyn crate::io::UriReaderFactory>>,
        copy_buffer_size: usize,
    ) -> crate::Result<Self> {
        Ok(Self {
            inner: Some(Box::new(
                crate::arrow::format::video::writer::VideoFormatWriter::new(
                    output,
                    file_io,
                    uri_reader_factory,
                    copy_buffer_size,
                )?,
            )),
        })
    }

    pub async fn write(&mut self, batch: &arrow_array::RecordBatch) -> crate::Result<()> {
        use crate::arrow::format::FormatFileWriter;
        self.inner
            .as_mut()
            .ok_or_else(|| crate::Error::DataInvalid {
                message: "Video writer is closed".into(),
                source: None,
            })?
            .write(batch)
            .await
    }

    pub fn num_bytes(&self) -> usize {
        use crate::arrow::format::FormatFileWriter;
        self.inner.as_ref().map_or(0, |writer| writer.num_bytes())
    }

    pub async fn close(&mut self) -> crate::Result<u64> {
        use crate::arrow::format::FormatFileWriter;
        let writer = self.inner.take().ok_or_else(|| crate::Error::DataInvalid {
            message: "Video writer is closed".into(),
            source: None,
        })?;
        Ok(writer.close().await?.file_size)
    }

    pub async fn abort(&mut self) -> crate::Result<()> {
        if let Some(writer) = self.inner.take() {
            writer.abort().await?;
        }
        Ok(())
    }
}

pub async fn execute_search_task(
    table: &Table,
    task: &[u8],
    context: &[u8],
) -> crate::Result<Vec<u8>> {
    table.execute_search_task(task, context).await
}

pub async fn read_vector_with_executor(
    reader: &VectorRead,
    plan: VectorScanPlan,
    executor: &dyn SearchTaskExecutor,
) -> crate::Result<GlobalIndexResult> {
    reader.read_with_executor(plan, executor).await
}

pub async fn read_batch_vector_with_executor(
    reader: &BatchVectorRead,
    plan: VectorScanPlan,
    executor: &dyn SearchTaskExecutor,
) -> crate::Result<Vec<GlobalIndexResult>> {
    reader.read_with_executor(plan, executor).await
}

pub async fn read_full_text_with_executor(
    reader: &super::FullTextRead,
    plan: super::FullTextScanPlan,
    executor: &dyn SearchTaskExecutor,
) -> crate::Result<GlobalIndexResult> {
    reader.read_with_executor(plan, executor).await
}

/// Run the exhaustive reference collector for benchmarks without a table option.
pub async fn read_full_text_exhaustive(
    reader: &super::FullTextRead,
    plan: super::FullTextScanPlan,
) -> crate::Result<GlobalIndexResult> {
    reader.read_exhaustive(plan, None).await
}

pub async fn execute_hybrid_with_executor(
    builder: &HybridSearchBuilder<'_>,
    executor: &dyn SearchTaskExecutor,
) -> crate::Result<GlobalIndexResult> {
    builder.execute_with_executor(executor).await
}

/// Forward an identifier already supplied by the batch or stream facade.
pub async fn prepare_commit_with_identifier(
    writer: &mut TableWrite,
    commit_identifier: i64,
) -> crate::Result<Vec<CommitMessage>> {
    writer
        .prepare_commit_with_identifier(commit_identifier)
        .await
}

/// Resolve named partitions with the schema and options used by the scan.
/// Only the resulting values travel with a split, never a table or its credentials.
#[derive(Clone)]
pub struct SplitPartitions(Option<crate::spec::PartitionComputer>);

impl SplitPartitions {
    pub fn new(schema: &crate::spec::TableSchema) -> crate::Result<Self> {
        if schema.partition_keys().is_empty() {
            return Ok(Self(None));
        }
        let options = schema.core_options();
        Ok(Self(Some(crate::spec::PartitionComputer::new(
            schema.partition_keys(),
            schema.fields(),
            options.partition_default_name(),
            options.legacy_partition_name(),
        )?)))
    }

    pub fn capture(&self, split: &mut super::DataSplit) -> crate::Result<()> {
        if let Some(computer) = &self.0 {
            split.partition_spec = Some(computer.generate_part_values(split.partition())?.into());
        } else if split.partition().arity() != 0 {
            return Err(crate::Error::DataInvalid {
                message: "Partitioned split requires a partitioned schema".into(),
                source: None,
            });
        }
        Ok(())
    }

    pub fn capture_plan(&self, mut plan: super::Plan) -> crate::Result<super::Plan> {
        if self.0.is_some() {
            for split in &mut plan.splits {
                self.capture(split)?;
            }
        }
        Ok(plan)
    }
}

/// Java split frames carry the binary row without partition field names or types.
pub fn split_partition(split: &super::DataSplit) -> Option<&[(String, String)]> {
    if split.partition().arity() == 0 {
        Some(&[])
    } else {
        split.partition_spec.as_deref()
    }
}

/// Preserve an absent bucket count (the reader uses a default of one).
pub fn split_bucket_count(split: &super::DataSplit) -> Option<i32> {
    split.declared_total_buckets()
}

/// Transported rules are metadata only. They never convey a live grant.
pub fn split_authorization(
    split: &super::DataSplit,
) -> crate::Result<Option<&crate::api::AuthTableQueryResponse>> {
    if !split.query_auth_required() {
        return Ok(None);
    }
    split
        .query_auth_response()
        .map(Some)
        .ok_or_else(|| super::query_auth::unsupported("the split has no live wire authorization"))
}

// Only primary-key search sources expose a nested data split.
fn capture_search_partitions(
    table: &Table,
    sources: &mut [super::SearchScanSplit],
) -> crate::Result<()> {
    let partitions = SplitPartitions::new(table.schema())?;
    for source in sources {
        if let super::SearchScanSplit::PrimaryKey { data_split, .. } = source {
            partitions.capture(data_split)?;
        }
    }
    Ok(())
}

pub async fn plan_vector_with_partitions(
    scan: &super::VectorScan,
) -> crate::Result<VectorScanPlan> {
    let mut plan = scan.plan().await?;
    capture_search_partitions(&scan.table, &mut plan.splits)?;
    Ok(plan)
}

pub async fn plan_full_text_with_partitions(
    scan: &super::FullTextScan,
) -> crate::Result<super::FullTextScanPlan> {
    let mut plan = scan.scan().await?;
    capture_search_partitions(&scan.table, &mut plan.splits)?;
    Ok(plan)
}

/// Reuse a REST session only after matching the read schema to catalog metadata.
/// A captured read may intentionally use a newer schema than its snapshot.
pub async fn copy_with_resolved_schema(
    table: &Table,
    schema: crate::spec::TableSchema,
    branch: &str,
) -> crate::Result<Table> {
    if branch == table.branch()
        && schema.id() != table.schema().id()
        && schema.core_options().query_auth_enabled()
    {
        // A worker can restore a captured schema without any startup selector.
        // Match it against the branch's schema file before retaining the session.
        let mut resolved = table.clone();
        resolved.use_snapshot_schema(schema.id()).await?;
        return resolved.copy_with_resolved_schema(schema, branch);
    }
    table.copy_with_resolved_schema(schema, branch)
}

/// Apply Java's dynamic options, including removals, and resolve the selected schema.
pub async fn copy_with_dynamic_options(
    table: &Table,
    mut changes: std::collections::HashMap<String, Option<String>>,
) -> crate::Result<Table> {
    check_immutable_options(table.schema(), &changes)?;
    let current = table.schema().options();
    let branch = changes
        .get("branch")
        .map(|name| name.as_deref().unwrap_or("main"));
    let switched = if let Some(branch) = branch.filter(|name| *name != table.branch()) {
        let target = table.copy_with_branch(branch).await?;
        for key in &table.applied_dynamic_option_keys {
            changes
                .entry(key.clone())
                .or_insert_with(|| current.get(key).cloned());
        }
        Some(target)
    } else {
        None
    };
    let base = switched.as_ref().unwrap_or(table);
    let mut view = base.clone();
    if switched.is_some() && current.contains_key("path") {
        changes.insert("path".into(), Some(base.location().into()));
    }
    view.applied_dynamic_option_keys
        .extend(changes.keys().cloned());
    view.schema = copy_schema_with_options(base.schema(), changes)?;
    let options = view.schema.options();
    if base.object_table.is_some() {
        view.object_table_for_read()?;
        return Ok(view);
    }
    base.schema()
        .core_options()
        .ensure_type_paimon_served(&base.identifier().full_name())?;
    if base.is_format_table() {
        base.ensure_format_table_partition_options_unchanged(options)?;
    }
    if crate::spec::scan_selectors().any(|key| base.schema().options().get(key) != options.get(key))
    {
        view.travel_snapshot = None;
    }
    // Java Table.copy keeps unresolved selectors for scan planning.
    view.resolve_time_travel(false).await
}

/// Change options on a resolved schema without opening a catalog or resolving a branch.
pub fn copy_schema_with_options(
    schema: &crate::spec::TableSchema,
    changes: std::collections::HashMap<String, Option<String>>,
) -> crate::Result<crate::spec::TableSchema> {
    check_immutable_options(schema, &changes)?;
    let mut options = schema.options().clone();
    for (key, value) in changes {
        if let Some(value) = value {
            options.insert(key, value);
        } else {
            options.remove(&key);
        }
    }
    Ok(schema.copy_with_replaced_dynamic_options(options))
}

fn check_immutable_options(
    schema: &crate::spec::TableSchema,
    changes: &std::collections::HashMap<String, Option<String>>,
) -> crate::Result<()> {
    let current = schema.options();
    for (key, value) in changes {
        if current.get(key) == value.as_ref() {
            continue;
        }
        let enabled = |s: Option<&String>| s.is_some_and(|s| s.eq_ignore_ascii_case("true"));
        let message = match key.as_str() {
            "type" if value.as_ref().is_some_and(|v| v.eq_ignore_ascii_case(
                current.get(key).map_or("table", String::as_str))) => continue,
            "type" => "Cannot change table type dynamically".to_string(),
            "query-auth.enabled" if enabled(current.get(key)) && !enabled(value.as_ref()) =>
                format!("Option '{key}' is not allowed to be disabled dynamically"),
            "bucket" if value.as_ref().and_then(|s| s.parse().ok()) != Some(schema.core_options().bucket()) =>
                "Cannot change bucket number".to_string(),
            "video-frame-field" | "data-file.path-directory" | "index-file-in-data-file-dir" =>
                format!("Cannot change immutable option {key}"),
            "partial-update.remove-record-on-delete" if enabled(current.get(key)) != enabled(value.as_ref()) =>
                format!("Option '{key}' cannot be changed by dynamic options, please use ALTER TABLE instead."),
            _ => continue,
        };
        return Err(crate::Error::DataInvalid {
            message,
            source: None,
        });
    }

    Ok(())
}
