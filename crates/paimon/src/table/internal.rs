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
pub use manifest::FileColumns;

mod raw_files;
pub use raw_files::RawFileProjection;

/// Physical format of a file before external path resolution.
pub fn raw_file_format(file: &crate::spec::DataFileMeta) -> Option<&str> {
    super::data_file_path_factory::data_file_format_identifier(&file.file_name)
}

mod range_distribution;
pub use range_distribution::{group_by_range, RangeGroup, RangeInput};

mod split_output;
pub use split_output::{split_output_requirements, SplitOutputRequirements};

pub use super::blob_resolver::batch::{read_blob_descriptors, stream_blobs, BlobBatchStream};
pub use super::blob_resolver::{read_range_views, BlobReadSpan};
pub use super::branch_manager::create_branch;
pub use super::chunk_shuffle::PythonRandom;
pub use super::data_file_path_factory::BucketPaths;
pub use super::full_text_search_builder::FullTextSearchState;
pub use super::global_index_build_plan::index_build_source;
pub use super::postpone_bucket_planner::postpone_input_statistics;
pub use super::search_task::{SearchTask, SearchTaskExecutor, SearchTaskResult};
pub use super::source::row_id_plan_for_scan;
pub use super::stats_filter::split_min_max;
pub use super::table_merge_into::can_self_merge;
pub use super::table_read::index_batch::read_plans;
pub use super::update_input::parse_timestamp_text;
pub use super::vector_search_builder::VectorSearchState;
pub use super::write_builder::new_commit_user;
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
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    hive_external: bool,
}

impl TableView {
    pub fn capture(table: &Table) -> Self {
        Self {
            branch_reference: table.branch_reference,
            time_traveled: table.time_traveled,
            snapshot: table.travel_snapshot().cloned(),
            dynamic_keys: table.applied_dynamic_option_keys.clone(),
            has_session: table.query_auth_session.is_some(),
            hive_external: table.hive_external,
        }
    }

    pub fn apply(self, table: &mut Table) {
        table.hive_external = self.hive_external;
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

#[cfg(feature = "hive")]
pub fn is_hive_external(table: &Table) -> bool {
    table.hive_external
}

#[cfg(feature = "hive")]
pub fn hive_table_file_io(
    catalog: &crate::catalog::HiveCatalog,
    path: &str,
) -> crate::Result<crate::io::FileIO> {
    catalog.table_file_io(path)
}

pub fn data_file_io(table: &Table) -> &crate::io::FileIO {
    table
        .object_table()
        .map_or_else(|| table.file_io(), |object| object.file_io())
}

pub fn cached_table_token(table: &Table) -> Option<crate::catalog::RESTToken> {
    data_file_io(table)
        .provider_as::<crate::catalog::RESTTokenFileIO>()?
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
    let mut budget = BlobOutputBudget::new(
        max_bytes,
        fields,
        schema,
        table.schema_manager().clone(),
        true,
    );
    budget.register_cached_schemas(splits);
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

impl super::Plan {
    /// Regroup complete splits without re-planning or changing the captured read.
    pub async fn group_by_bucket(
        &self,
        table: &Table,
    ) -> crate::Result<std::collections::HashMap<i32, Self>> {
        use std::collections::HashMap;

        let options = table.schema().core_options();
        if options.query_auth_enabled() {
            // A projection may be readable even when inspecting the layout is not.
            table
                .new_read_builder()
                .new_scan()
                .authorize_all_files()
                .await?;
            if self
                .splits()
                .iter()
                .any(super::DataSplit::has_query_auth_rules)
            {
                return Err(super::query_auth::unsupported(
                    "Bucket grouping requires unrestricted splits",
                ));
            }
        }
        let expected = options.bucket();
        if expected <= 0 {
            return Err(crate::Error::DataInvalid {
                message: "Bucket grouping requires a fixed positive bucket count".into(),
                source: None,
            });
        }
        if !self.splits().is_empty() && self.snapshot_bucket_count != Some(expected) {
            return Err(crate::Error::DataInvalid {
                message: format!("Expected a snapshot with {expected} buckets (rescale in progress or split-based input)"),
                source: None,
            });
        }
        let mut buckets: HashMap<i32, Vec<_>> = HashMap::new();
        for split in self.splits() {
            buckets
                .entry(split.bucket())
                .or_default()
                .push(split.clone());
        }
        Ok(buckets
            .into_iter()
            .map(|(bucket, splits)| (bucket, self.with_splits(splits)))
            .collect())
    }
}

/// Open a table stream and describe its output without polling any batches.
pub fn read_arrow(
    read: &super::TableRead<'_>,
    splits: &[super::DataSplit],
    include_row_kind: bool,
) -> crate::Result<(arrow_schema::SchemaRef, super::ArrowRecordBatchStream)> {
    let stream = if include_row_kind {
        read.to_arrow_with_row_kind(splits)?
    } else {
        read.to_arrow(splits)?
    };
    let mut fields = std::borrow::Cow::Borrowed(read.read_type());
    if include_row_kind {
        fields
            .to_mut()
            .insert(0, super::table_read::row_kind_field());
    }
    let mut schema = crate::arrow::build_target_arrow_schema(&fields)?;
    // The reader has verified that any restricted grant is shared by every split.
    if let Some(grant) = splits.first().and_then(super::DataSplit::query_auth_grant) {
        let masks = &grant.rules().masks;
        if !masks.is_empty() {
            schema =
                super::query_auth::mask_schema(&schema, masks, grant.fields(read.table()), &fields);
        }
    } else if splits.is_empty() && read.table().schema().core_options().query_auth_enabled() {
        // An empty plan carries no grant, so any selected field may be masked.
        schema = std::sync::Arc::new(arrow_schema::Schema::new(
            schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
    }
    Ok((schema, stream))
}

/// The shard reader consumes its extra row ID internally.
pub fn shard_arrow_reader(
    updater: &mut super::ShardTableUpdater,
) -> crate::Result<(arrow_schema::SchemaRef, super::ArrowRecordBatchStream)> {
    let schema = crate::arrow::build_target_arrow_schema(&updater.read_type)?;
    Ok((schema, updater.arrow_reader()?))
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

/// Compare the roots retained by a writer and committer using Java Path
/// resolution, preserving URI authorities and literal path characters.
pub fn same_table_location(left: &str, right: &str) -> bool {
    left == right
        || crate::spec::data_file_path(left, Some("."))
            == crate::spec::data_file_path(right, Some("."))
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

/// Resolve the table's read snapshot with the same creation-time rule as a batch scan.
pub async fn resolve_snapshot(table: &Table) -> crate::Result<Option<crate::spec::Snapshot>> {
    let options = table.schema().core_options();
    options.validate_scan_options()?;
    let selected = table.resolve_read_snapshot().await?;
    let (snapshot, _) = super::time_travel::apply_creation_time(table, options, selected).await?;
    Ok(snapshot)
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

/// Order and limit retained IDs before doing any snapshot file reads.
/// Use the same concurrency and expiration handling as SnapshotManager::list_all.
pub async fn list_snapshots(
    manager: &super::SnapshotManager,
    ascending: bool,
    limit: Option<usize>,
) -> crate::Result<Vec<crate::spec::Snapshot>> {
    if limit == Some(0) {
        return Ok(Vec::new());
    }
    let mut ids = manager.list_all_ids().await?;
    if !ascending {
        ids.reverse();
    }
    if let Some(limit) = limit {
        ids.truncate(limit);
    }
    manager.load_snapshots_sorted(ids).await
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

/// Narrow a captured split in the table's read coordinates, retaining its snapshot and files.
pub fn select_split(
    table: &Table,
    split: super::DataSplit,
    ranges: Option<Vec<super::RowRange>>,
    slices: &std::collections::HashMap<String, (i64, i64)>,
) -> crate::Result<super::DataSplit> {
    if table.object_table().is_some() || table.is_format_table() {
        return Err(crate::Error::Unsupported {
            message: "Row selection is unsupported for object and format tables".into(),
        });
    }
    let options = table.schema().core_options();
    super::row_position_selection::select_split(
        split,
        ranges,
        slices,
        options.row_tracking_enabled() || options.data_evolution_enabled(),
    )
}

/// Resolve named partitions with the schema and options used by the scan.
/// Only the resulting values travel with a split, never a table or its credentials.
#[derive(Clone)]
pub struct SplitPartitions {
    computer: Option<crate::spec::PartitionComputer>,
    fields: std::sync::Arc<[crate::spec::DataField]>,
}

#[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct SplitPartition {
    fields: std::sync::Arc<[crate::spec::DataField]>,
    values: Vec<(String, String)>,
}

impl SplitPartitions {
    pub fn new(schema: &crate::spec::TableSchema) -> crate::Result<Self> {
        Ok(Self {
            computer: super::data_file_path_factory::partition_computer(schema)?,
            fields: schema.partition_fields().into(),
        })
    }

    /// Partition names and formatted values in schema order.
    pub fn values(&self, row: &crate::spec::BinaryRow) -> crate::Result<Vec<(String, String)>> {
        match &self.computer {
            Some(computer) => computer.generate_part_values(row),
            None if row.arity() == 0 => Ok(Vec::new()),
            None => Err(crate::Error::DataInvalid {
                message: "Partitioned split requires a partitioned schema".into(),
                source: None,
            }),
        }
    }

    fn capture(&self, split: &mut super::DataSplit) -> crate::Result<()> {
        let values = self.values(split.partition())?;
        if !values.is_empty() {
            split.partition_spec = Some(std::sync::Arc::new(SplitPartition {
                fields: self.fields.clone(),
                values,
            }));
        }
        Ok(())
    }
}

/// Physical schema and selection travel together with a planned split.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct SplitFileColumns {
    schemas: std::collections::BTreeMap<i64, std::sync::Arc<FileColumns>>,
    /// An empty set means the scan retained all columns. Java split bytes
    /// carry no projection information and cannot prove raw DE coverage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retained: Option<std::sync::Arc<std::collections::HashSet<i32>>>,
}

impl SplitFileColumns {
    pub(super) fn for_scan(fields: Option<&std::collections::HashSet<i32>>) -> Self {
        Self {
            retained: Some(std::sync::Arc::new(fields.cloned().unwrap_or_default())),
            ..Default::default()
        }
    }
}

/// Rebuild typed metadata for Java split frames and primary-key search results
/// when only the supplied schema is available. This never reads schema files.
pub fn capture_split_schema(
    schema: &crate::spec::TableSchema,
    splits: &mut [super::DataSplit],
) -> crate::Result<()> {
    let partitions = SplitPartitions::new(schema)?;
    if splits.is_empty() {
        return Ok(());
    }
    let current = std::sync::Arc::new(FileColumns::from_schema(schema)?);
    let keys = FileColumns::keys_only(schema);
    for split in splits {
        partitions.capture(split)?;
        let mut columns = SplitFileColumns::default();
        for file in split.data_files() {
            if file.schema_id == schema.id() {
                columns
                    .schemas
                    .entry(file.schema_id)
                    .or_insert_with(|| current.clone());
            } else if let Some(keys) = &keys {
                columns
                    .schemas
                    .entry(file.schema_id)
                    .or_insert_with(|| keys.clone());
            }
        }
        if !columns.schemas.is_empty() {
            split.file_columns = Some(columns.into());
        }
    }
    Ok(())
}

/// Attach partition values and the file schemas needed to inspect a plan on a worker.
/// The splits retain neither the table nor its options.
pub async fn capture_plan(table: &Table, plan: &mut super::Plan) -> crate::Result<()> {
    capture_splits(table, &mut plan.splits).await
}

async fn capture_splits<'a>(
    table: &Table,
    splits: impl IntoIterator<Item = &'a mut super::DataSplit>,
) -> crate::Result<()> {
    let partitions = SplitPartitions::new(table.schema())?;
    let mut schemas = std::collections::HashMap::new();
    for split in splits {
        partitions.capture(split)?;
        let mut columns = SplitFileColumns {
            retained: split.file_columns.as_ref().and_then(|c| c.retained.clone()),
            ..Default::default()
        };
        for file in split.data_files() {
            if let Some(fields) = FileColumns::resolve(table, file.schema_id, &mut schemas).await? {
                columns.schemas.entry(file.schema_id).or_insert(fields);
            }
        }
        if !columns.schemas.is_empty() {
            split.file_columns = Some(columns.into());
        }
    }
    Ok(())
}

/// Return planned files together with the schema used for their statistics.
/// Java frames without a source schema carry only the raw file metadata.
pub fn split_data_files(
    split: &super::DataSplit,
) -> impl Iterator<
    Item = (
        &crate::spec::DataFileMeta,
        Option<std::sync::Arc<FileColumns>>,
    ),
> {
    split.data_files().iter().map(|file| {
        let columns = split
            .file_columns
            .as_ref()
            .and_then(|columns| columns.schemas.get(&file.schema_id));
        (file, columns.cloned())
    })
}

pub use super::data_file_path_factory::validate_unpartitioned_input;

/// Format the same serialized partition accepted by bucket_path.
pub fn partition_spec(table: &Table, partition: &[u8]) -> crate::Result<Vec<(String, String)>> {
    super::data_file_path_factory::BucketPaths::for_schema(table.location(), table.schema())?
        .values(partition)
}

/// Resolve a serialized partition using the same path factory as manifest entries.
pub fn bucket_path(
    table: &Table,
    partition: &[u8],
    bucket: i32,
    relative: bool,
) -> crate::Result<String> {
    use super::data_file_path_factory::{java_file_path, BucketPaths};
    let paths = BucketPaths::for_schema(table.location(), table.schema())?;
    if relative {
        paths.relative(
            partition,
            bucket,
            table.schema().core_options().data_file_path_directory(),
        )
    } else {
        paths
            .resolve(partition, bucket)
            .map(|path| java_file_path(&path))
    }
}

/// Java split frames carry the binary row without partition field names or types.
pub fn split_partition(split: &super::DataSplit) -> Option<&[(String, String)]> {
    if split.partition().arity() == 0 {
        Some(&[])
    } else {
        split
            .partition_spec
            .as_ref()
            .map(|part| part.values.as_slice())
    }
}

/// Typed fields for the binary partition row, before path formatting.
pub fn split_partition_fields(split: &super::DataSplit) -> Option<&[crate::spec::DataField]> {
    if split.partition().arity() == 0 {
        Some(&[])
    } else {
        split
            .partition_spec
            .as_ref()
            .map(|part| part.fields.as_ref())
    }
}

/// Decode the typed partition columns in split order, including repeated buckets.
/// Adjacent splits in the same partition share one decode per column.
pub fn plan_partition_values(
    plan: &super::Plan,
) -> crate::Result<Option<arrow_array::RecordBatch>> {
    let splits = plan.splits();
    let Some(first) = splits.first() else {
        return Ok(None);
    };
    let fields = split_partition_fields(first).ok_or_else(|| crate::Error::ConfigInvalid {
        message: "Partition values require the source schema".into(),
    })?;
    if splits
        .iter()
        .any(|split| split_partition_fields(split) != Some(fields))
    {
        return Err(crate::Error::ConfigInvalid {
            message: "Inconsistent partition fields across splits".into(),
        });
    }
    if fields.is_empty() {
        return Ok(None);
    }
    let schema = crate::arrow::build_target_arrow_schema(fields)?;
    let mut columns = Vec::with_capacity(fields.len());
    for (index, field) in fields.iter().enumerate() {
        let mut chunks = Vec::new();
        for group in splits.chunk_by(|a, b| a.partition() == b.partition()) {
            chunks.push(crate::arrow::partition::partition_array(
                group[0].partition(),
                index,
                field.data_type(),
                group.len(),
            )?);
        }
        let column = if chunks.len() == 1 {
            chunks.remove(0)
        } else {
            arrow_select::concat::concat(&chunks.iter().map(|a| a.as_ref()).collect::<Vec<_>>())
                .map_err(|err| crate::Error::DataInvalid {
                    message: err.to_string(),
                    source: None,
                })?
        };
        columns.push(column);
    }
    Ok(Some(
        arrow_array::RecordBatch::try_new(schema, columns).map_err(|err| {
            crate::Error::DataInvalid {
                message: err.to_string(),
                source: None,
            }
        })?,
    ))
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
async fn capture_search_splits(
    table: &Table,
    sources: &mut [super::SearchScanSplit],
) -> crate::Result<()> {
    let splits = sources.iter_mut().filter_map(|source| match source {
        super::SearchScanSplit::PrimaryKey { data_split, .. } => Some(data_split),
        _ => None,
    });
    capture_splits(table, splits).await
}

/// Retain only the scalar-only coverage of this raw vector source.
pub fn scalar_only_ranges(
    rows: &[super::RowRange],
    scalar: &[super::RowRange],
) -> Vec<super::RowRange> {
    if scalar.is_empty() {
        return Vec::new();
    }
    super::row_id_predicate::intersect_sorted_ranges(
        &super::merge_row_ranges(rows.to_vec()),
        &super::merge_row_ranges(scalar.to_vec()),
    )
}

/// A row requested for scoring by any raw source must still be scored.
pub fn merge_scalar_only_ranges<'a>(
    sources: impl Iterator<Item = (&'a [super::RowRange], &'a [super::RowRange])>,
) -> Vec<super::RowRange> {
    use super::source::exclude_row_ranges;
    let mut raw = Vec::new();
    let mut scoring = Vec::new();
    for (ranges, scalar_only) in sources {
        raw.extend_from_slice(ranges);
        scoring.extend(exclude_row_ranges(ranges, scalar_only));
    }
    exclude_row_ranges(&raw, &scoring)
}

pub async fn plan_vector_with_partitions(
    scan: &super::VectorScan,
) -> crate::Result<VectorScanPlan> {
    let mut plan = scan.plan().await?;
    capture_search_splits(&scan.table, &mut plan.splits).await?;
    Ok(plan)
}

pub async fn plan_full_text_with_partitions(
    scan: &super::FullTextScan,
) -> crate::Result<super::FullTextScanPlan> {
    let mut plan = scan.scan().await?;
    capture_search_splits(&scan.table, &mut plan.splits).await?;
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

/// Use the captured schema for a read. The read builder supplies the snapshot
/// and full-scan mode separately, just as it does for the current schema.
pub async fn with_snapshot_schema(
    table: &Table,
    snapshot: &crate::spec::Snapshot,
) -> crate::Result<Table> {
    let mut view = table.with_snapshot_schema(snapshot).await?;
    view.time_traveled |= snapshot.schema_id() != table.schema().id();
    // The builder replaces the point selector. Keep independent startup windows
    // and modes so they can still be validated before the full scan.
    if view.schema().core_options().has_time_travel_selector() {
        let options = view.schema().options();
        let mut removals: std::collections::HashMap<_, _> = crate::spec::TIME_TRAVEL_KEYS
            .iter()
            .copied()
            .filter(|key| options.contains_key(*key))
            .map(|key| (key.to_owned(), None))
            .collect();
        if options.get("scan.mode").is_some_and(|mode| {
            matches!(
                mode.to_ascii_lowercase().as_str(),
                "from-snapshot" | "from-snapshot-full" | "from-timestamp"
            )
        }) {
            removals.insert("scan.mode".into(), None);
        }
        view = copy_without_time_travel(&view, removals).await?;
    }
    // Reuse only the original session's proof for the same captured read.
    view.travel_snapshot = table
        .travel_snapshot
        .as_ref()
        .filter(|known| {
            known
                .snapshot()
                .is_some_and(|s| s.has_same_read_metadata(snapshot))
        })
        .cloned();
    Ok(view)
}

/// Apply Java's dynamic options, including removals, and resolve the selected schema.
pub async fn copy_with_dynamic_options(
    table: &Table,
    changes: std::collections::HashMap<String, Option<String>>,
) -> crate::Result<Table> {
    // Preserve a point-in-time view for read-only overrides. An explicit selector
    // (even the same ID), a branch change or a mutable tag/version must resolve again.
    let preserve_id = !changes.contains_key("branch")
        && !crate::spec::TIME_TRAVEL_KEYS
            .iter()
            .any(|&key| changes.contains_key(key));
    let view = copy_without_time_travel(table, changes).await?;
    if view.object_table.is_some() {
        return Ok(view);
    }
    if preserve_id
        && view.travel_snapshot().is_some_and(|snapshot| {
            snapshot.schema_id() == view.schema().id()
                && matches!(
                    view.schema().core_options().try_time_travel_selector(),
                    Ok(Some(crate::spec::TimeTravelSelector::SnapshotId { value, .. }))
                        if value.parse::<i64>() == Ok(snapshot.id())
                )
        })
    {
        return Ok(view);
    }
    // Java Table.copy keeps unresolved selectors for scan planning.
    view.resolve_time_travel(false).await
}

/// Like Java FileStoreTable.copyWithoutTimeTravel, apply dynamic options to
/// the branch schema without resolving a new snapshot or replacing its fields.
pub async fn copy_without_time_travel(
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
    if let Some(snapshot) = base.travel_snapshot() {
        // A scan mode change leaves the point-in-time selection intact. A reader
        // can also replace a tag or timestamp with the ID it already resolved.
        let selector_changed = crate::spec::TIME_TRAVEL_KEYS
            .iter()
            .any(|&key| base.schema().options().get(key) != options.get(key));
        if selector_changed
            && !matches!(
                view.schema.core_options().try_time_travel_selector(),
                Ok(Some(crate::spec::TimeTravelSelector::SnapshotId { value, .. }))
                    if value.parse::<i64>() == Ok(snapshot.id())
            )
        {
            view.travel_snapshot = None;
        }
    }
    Ok(view)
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

/// Add rows and report retained input positions if buffered upsert rows were
/// compacted. Callers can release resources attached to superseded rows.
pub fn add_upsert_batch(
    writer: &mut super::TableUpsert,
    batch: arrow_array::RecordBatch,
) -> crate::Result<Option<Vec<usize>>> {
    writer.add_batch_with_selection(batch)
}

/// Complete the key pass and borrow the surviving key batches in source order.
pub fn select_upsert_keys(
    writer: &mut super::TableUpsert,
) -> crate::Result<(&[arrow_array::RecordBatch], Option<Vec<usize>>)> {
    writer.select_keys()
}

/// Attach payloads without changing the selected keys or their order. Splitting
/// a batch by supplied fields preserves absent columns versus explicit NULLs.
pub fn attach_upsert_payloads(
    writer: &mut super::TableUpsert,
    batches: Vec<arrow_array::RecordBatch>,
) -> crate::Result<()> {
    writer.attach_payloads(batches)
}
