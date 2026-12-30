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

//! Table API for Apache Paimon

pub(crate) mod aggregator;
mod audit_log_table;
#[cfg(test)]
mod authorized_write_tests;
mod batch_vector_search_builder;
pub(crate) mod bin_pack;
mod bitmap_global_index_format;
mod bitmap_global_index_reader;
mod bitmap_global_index_writer;
#[cfg(test)]
mod blob_consumer_tests;
mod blob_resolver;
#[cfg(test)]
mod blob_uri_reader_tests;
mod branch_manager;
#[cfg(test)]
mod branch_write_tests;
mod bucket_assigner;
mod bucket_assigner_constant;
mod bucket_assigner_cross;
mod bucket_assigner_fixed;
mod bucket_filter;
mod bucket_function;
mod bucket_router;
mod centroid_index;
mod centroid_scalar;
mod changelog_manager;
mod chunk_shuffle;
mod column_defaults;
mod commit_callback;
mod commit_message;
mod compact;
mod consumer_manager;
pub(crate) mod cow_writer;
mod data_evolution_fields;
mod data_evolution_nested;
mod data_evolution_reader;
pub mod data_evolution_writer;
mod data_file_index_writer;
mod data_file_path_factory;
mod data_file_reader;
mod data_file_writer;
mod de_vector_read;
mod de_vector_scan;
mod dedicated_format_file_writer;
mod deletion_vector_index;
mod dynamic_bucket_assigner;
mod dynamic_bucket_assigner_router;
mod dynamic_bucket_index;
mod external_path;
mod fast_forward;
mod file_pruning;
mod format_partition;
mod format_partition_location;
mod format_partition_stats;
mod format_partition_truncate;
mod format_read_builder;
mod format_table_commit;
mod format_table_read;
mod format_table_scan;
#[cfg(test)]
mod format_table_write_tests;
mod format_table_writer;
mod format_write_builder;
mod full_text_index_adapter;
mod full_text_index_build_builder;
mod full_text_search_builder;
mod global_index_build_builder;
pub(crate) mod global_index_build_common;
mod global_index_build_plan;
mod global_index_drop_builder;
mod global_index_freshness;
mod global_index_options;
mod global_index_result;
pub(crate) mod global_index_scanner;
mod global_index_schema;
mod global_index_search_filter;
mod global_index_types;
mod hybrid_search_builder;
mod incremental_scan;
mod index_build;
mod indexed_lookup;
pub(crate) use index_build::array_row::validate_array_row_index_options;
pub(crate) mod index_file_path;
mod inline_blob;
mod instant;
mod kv_data_file_writer;
mod kv_file_reader;
mod kv_file_writer;
#[cfg(test)]
mod maintenance_test_utils;
mod managed_blob_reader;
mod managed_blob_reference;
#[cfg(test)]
mod managed_blob_table_tests;
mod managed_blob_writer;
pub(crate) mod manifest_aggregate;
#[cfg(test)]
mod map_shredding_write_tests;
pub(crate) mod merge_tree_split_generator;
#[cfg(test)]
mod mosaic_table_write_tests;
mod object_table;
mod object_table_read;
#[cfg(test)]
mod orc_write_tests;
mod partition_filter;
mod partition_row_count;
mod partition_spec;
mod partition_stat;
mod pk_full_text_bucket_search;
mod pk_full_text_bucket_state;
mod pk_full_text_read;
mod pk_full_text_scan;
mod pk_index_maintenance;
mod pk_index_options;
mod pk_index_schema;
pub(crate) mod pk_search_filter;
mod pk_search_position;
mod pk_search_ranker;
mod pk_sorted_index_scan;
mod pk_vector_bucket_split;
mod pk_vector_data_file_reader;
mod pk_vector_indexed_split_read;
mod pk_vector_orchestrator;
mod pk_vector_position_read;
mod pk_vector_read;
mod pk_vector_scan;
mod pk_vector_search_params;
mod postpone_bucket_plan;
mod postpone_bucket_planner;
mod postpone_file_writer;
mod postpone_fixed_bucket_router;
mod postpone_fixed_bucket_write;
mod postpone_fixed_bucket_write_builder;
mod postpone_retract;
mod prepared_files;
mod query_auth;
mod rtree_manifest;
mod system_table;
pub use system_table::SystemRead;

mod key_normalization;
mod read_builder;
mod read_execution;
mod read_limit;
pub mod referenced_files;
pub(crate) mod rest_env;
mod rollback;
pub(crate) mod row_id_predicate;
mod row_id_read_index;
mod row_kind_generator;
mod row_position_selection;
mod row_sidecar;
mod scan_stats;
pub(crate) mod schema_manager;
mod search_scan_split;
mod search_task;
pub(crate) use search_task::SearchTask;
pub(crate) use search_task::SearchTaskExecutor;
#[cfg(test)]
pub(crate) use search_task::SearchTaskResult;
#[cfg(feature = "internal-api")]
#[doc(hidden)]
pub mod internal;
mod sequence_order;
mod shard_table_updater;
pub(crate) mod snapshot_commit;
mod snapshot_manager;
mod snapshot_manifest;
mod sort_merge;
mod sorted_global_index_build_builder;
mod sorted_global_index_options;
mod source;
mod sparse_update;
mod stats_filter;
mod stream_table_scan;
pub(crate) mod table_commit;
mod table_merge_input;
mod table_merge_into;
#[cfg(test)]
mod table_merge_into_tests;
mod table_read;
mod table_scan;
mod table_update;
mod table_update_by_row_id;
mod table_update_delete;
mod table_update_predicate;
mod table_upsert;
pub(crate) mod table_write;
mod tag_manager;
pub(crate) mod time_travel;
mod universal_compaction;
mod update_assignment;
mod update_input;
mod upsert_key_matcher;
mod vector_read;
mod vector_scan;
mod vector_search_builder;
mod vector_search_common;
#[cfg(test)]
mod vector_search_test_utils;
mod vindex_index_build_builder;
mod write_batch_normalize;
pub use write_batch_normalize::normalize_write_array;
mod write_builder;

pub use crate::vector_search::VectorDistanceRange;
use crate::Result;
use arrow_array::RecordBatch;
pub use audit_log_table::AuditLogTable;
pub use batch_vector_search_builder::BatchVectorSearchBuilder;
pub use blob_resolver::{BlobReader, BlobStream, PresignedBlobRequest};
pub use branch_manager::BranchManager;
pub use bucket_router::BucketRouter;
pub use changelog_manager::ChangelogManager;
pub use column_defaults::column_default_value;
pub(crate) use column_defaults::validate_default_value;
pub use commit_callback::{CommitCallback, CommitCallbackContext};
pub use commit_message::{CommitMessage, COMMIT_MESSAGE_SERIALIZER_VERSION};
pub use compact::{
    CompactBuilder, CompactExecutor, CompactMetrics, CompactPlan, CompactPlanner, CompactResult,
    CompactTask,
};
pub use consumer_manager::ConsumerManager;
pub use cow_writer::{CopyOnWriteMergeWriter, FileInfo};
pub use data_evolution_writer::{DataEvolutionDeleteWriter, DataEvolutionWriter};
pub use de_vector_scan::PreparedVectorSearchFilter;
pub use dynamic_bucket_assigner::{DynamicBucketAssigner, DynamicBucketAssignerBuilder};
pub use dynamic_bucket_assigner_router::{
    DynamicBucketAssignerRouter, DynamicBucketAssignerRouting,
};
pub use format_partition::{
    format_partition_value, parse_format_partition_value, FormatTablePartitionPaths,
};
pub use format_partition_stats::FormatTablePartitionStatsCollector;
pub use format_partition_truncate::FormatTableTruncator;
pub use full_text_search_builder::{
    FullTextRead, FullTextScan, FullTextScanPlan, FullTextSearchBuilder,
};
use futures::stream::BoxStream;
pub use global_index_build_builder::GlobalIndexBuildBuilder;
pub use global_index_build_plan::{GlobalIndexBuildPlan, GlobalIndexBuildShard};
pub use global_index_drop_builder::GlobalIndexDropBuilder;
pub use global_index_result::{
    GlobalIndexResult, GlobalIndexResultReadBuilder, PrimaryKeySearchPosition,
};
pub use global_index_types::{normalize_global_index_type, SUPPORTED_GLOBAL_INDEX_TYPES_FOR_DROP};
pub use hybrid_search_builder::{
    HybridSearchBuilder, HybridSearchRanker, HybridSearchRoute, HybridSearchRouteBuilder,
    HybridSearchRouteKind, HybridSearchRouteResult, HybridSearchWeightedResult,
};
pub use incremental_scan::{
    IncrementalPlan, IncrementalScan, IncrementalScanMode, IncrementalSplit,
};
pub use indexed_lookup::IndexedLookup;
pub use instant::Instant;
pub use object_table::{ObjectEntry, ObjectTable};
pub use partition_row_count::PartitionRowCount;
pub use partition_spec::parse_partition_spec_value;
pub use partition_stat::PartitionStat;
pub use pk_vector_bucket_split::{BucketVectorPayload, BucketVectorSearchSplit};
pub use postpone_bucket_plan::{PostponeBucketPlan, POSTPONE_BUCKET_PLAN_TOTAL_BUCKETS_FIELD};
pub use postpone_bucket_planner::{
    PostponeBucketPlanner, POSTPONE_STATISTICS_DATA_SIZE_FIELD, POSTPONE_STATISTICS_ROW_COUNT_FIELD,
};
pub use postpone_fixed_bucket_write::{
    PostponeFixedBucketTableCommit, PostponeFixedBucketTableWrite,
};
pub use postpone_fixed_bucket_write_builder::PostponeFixedBucketWriteBuilder;
pub(crate) use read_builder::SnapshotRead;
pub use read_builder::{ReadBuilder, ReadSnapshot};
pub use rest_env::{RESTEnv, RestTableMetadata};
pub use row_id_read_index::RowIdReadIndex;
pub use scan_stats::ScanStats;
pub use schema_manager::SchemaManager;
pub use search_scan_split::SearchScanSplit;
pub use shard_table_updater::ShardTableUpdater;
pub use snapshot_commit::{RESTSnapshotCommit, RenamingSnapshotCommit, SnapshotCommit};
pub use snapshot_manager::SnapshotManager;
pub use source::{
    merge_row_ranges, DataSplit, DataSplitBuilder, DeletionFile, PartitionBucket, Plan, RowRange,
};
pub use stream_table_scan::StreamTableScan;
pub use table_commit::{RowIdRewriteGroup, RowIdRewritePlan, TableCommit};
pub use table_merge_into::{
    evaluate_merge_actions, MergeActionOutput, MergeActions, MergeAssignment, MergeCondition,
    MergeSource, WhenMatched, WhenNotMatched,
};
pub use table_read::{AuditLogRead, TableRead};
pub use table_scan::{AuditLogScan, FileScanPlan, TableScan};
pub use table_update::TableUpdate;
pub use table_update_by_row_id::{RowIdPlan, TableUpdateByRowId};
pub use table_write::TableWrite;
pub(crate) use tag_manager::TagCache;
pub use tag_manager::TagManager;
pub use update_assignment::UpdateAssignment;
pub use vector_read::{BatchVectorRead, VectorRead};
pub use vector_scan::{VectorScan, VectorScanPlan};
pub use vector_search_builder::VectorSearchBuilder;
pub use write_builder::WriteBuilder;

use crate::catalog::{validate_branch_name, FileSystemCatalog, Identifier, DEFAULT_MAIN_BRANCH};
use crate::io::FileIO;
use crate::spec::{scan_selectors, CoreOptions, DataField, Snapshot, TableSchema};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Table represents a table in the catalog.
#[derive(Debug, Clone)]
pub struct Table {
    file_io: FileIO,
    identifier: Identifier,
    location: String,
    schema: TableSchema,
    schema_manager: SchemaManager,
    snapshot_hint: Arc<std::sync::atomic::AtomicI64>,
    branch: String,
    branch_reference: bool,
    /// Minted only by [`RESTEnv::build_table`]; a [`Table::new`] handle cannot
    /// replay a grant.
    query_auth_session: Option<u64>,
    rest_env: Option<RESTEnv>,
    object_table: Option<ObjectTable>,
    // Retain the issuing catalog for BLOB view dependencies. A standalone
    // resolved table has no catalog and keeps the serialized view values.
    filesystem_catalog: Option<Arc<FileSystemCatalog>>,
    #[cfg(feature = "jdbc")]
    jdbc_catalog: Option<Arc<crate::JdbcCatalog>>,
    external_rest_uuid: Option<String>,
    pub(crate) hive_external: bool,
    /// True for a time-traveled or captured read view. Scans and row matching
    /// use its selected snapshot. Writers retain its schema; commits publish
    /// against latest state.
    time_traveled: bool,
    /// Captured snapshot or empty view, so scans don't resolve latest again.
    /// Cleared when [`Table::copy_with_options`] changes the selector.
    travel_snapshot: Option<ReadSnapshot>,
    /// Explicit options remain overrides across later time-travel copies.
    applied_dynamic_option_keys: HashSet<String>,
}

impl Table {
    /// Create a new table.
    pub fn new(
        file_io: FileIO,
        identifier: Identifier,
        location: String,
        schema: TableSchema,
        rest_env: Option<RESTEnv>,
    ) -> Self {
        let schema_manager = SchemaManager::new(file_io.clone(), location.clone());
        let branch = DEFAULT_MAIN_BRANCH.to_string();
        Self {
            file_io,
            identifier,
            location,
            schema,
            schema_manager,
            snapshot_hint: Arc::default(),
            branch,
            branch_reference: false,
            query_auth_session: None,
            rest_env,
            object_table: None,
            filesystem_catalog: None,
            #[cfg(feature = "jdbc")]
            jdbc_catalog: None,
            external_rest_uuid: None,
            hive_external: false,
            time_traveled: false,
            travel_snapshot: None,
            applied_dynamic_option_keys: HashSet::new(),
        }
    }

    pub(crate) fn with_filesystem_catalog(mut self, catalog: &FileSystemCatalog) -> Self {
        self.filesystem_catalog = Some(Arc::new(catalog.clone()));
        self
    }

    #[cfg(feature = "jdbc")]
    pub(crate) fn with_jdbc_catalog(mut self, catalog: &crate::JdbcCatalog) -> Self {
        self.filesystem_catalog = None;
        self.jdbc_catalog = Some(Arc::new(catalog.clone()));
        self
    }

    fn has_blob_view_catalog(&self) -> bool {
        #[cfg(feature = "jdbc")]
        if self.jdbc_catalog.is_some() {
            return true;
        }
        self.rest_env.is_some() || self.filesystem_catalog.is_some()
    }

    /// Create a table from an already resolved schema without loading a catalog.
    ///
    /// The supplied schema is preserved as-is (no normalization). Its structural
    /// invariants are validated — primary-key/partition columns must exist and
    /// field names/ids must be unique — so a malformed external schema is
    /// rejected here instead of panicking or reading the wrong column later. The
    /// branch selects the metadata managers for subsequent reads and writes.
    /// Filesystem writes require the supplied schema to exist in that branch.
    pub fn from_resolved_schema(
        file_io: FileIO,
        identifier: Identifier,
        location: String,
        schema: TableSchema,
        branch: impl Into<String>,
    ) -> Result<Self> {
        let branch = branch.into();
        identifier.validate()?;
        validate_branch_name(&branch)?;
        schema.validate_resolved_structure()?;
        if schema.core_options().is_object_table() {
            if branch != DEFAULT_MAIN_BRANCH {
                return Err(crate::Error::Unsupported {
                    message: "Object tables do not support branch reads".into(),
                });
            }
            let object = ObjectTable::try_new_with_default_location(
                file_io,
                identifier,
                &schema,
                Some(&location),
            )?;
            return Ok(Self::from_object_table(object, None));
        }
        let schema_manager = SchemaManager::new(file_io.clone(), location.clone());
        let schema_manager = if branch == DEFAULT_MAIN_BRANCH {
            schema_manager
        } else {
            schema_manager.with_branch(&branch)
        };
        let branch_reference = branch != DEFAULT_MAIN_BRANCH;

        Ok(Self {
            file_io,
            identifier,
            location,
            schema,
            schema_manager,
            snapshot_hint: Arc::default(),
            branch,
            branch_reference,
            query_auth_session: None,
            rest_env: None,
            object_table: None,
            filesystem_catalog: None,
            #[cfg(feature = "jdbc")]
            jdbc_catalog: None,
            external_rest_uuid: None,
            hive_external: false,
            time_traveled: false,
            travel_snapshot: None,
            applied_dynamic_option_keys: HashSet::new(),
        })
    }

    pub(crate) fn from_object_table(object: ObjectTable, rest_uuid: Option<String>) -> Self {
        let schema = object
            .schema()
            .clone()
            .with_unkeyed_fields(ObjectTable::fields());
        let mut table = Self::new(
            object.metadata_file_io(),
            object.identifier().clone(),
            object.location().to_string(),
            schema,
            None,
        );
        table.external_rest_uuid = rest_uuid;
        table.object_table = Some(object);
        table
    }

    pub(crate) fn object_table(&self) -> Option<&ObjectTable> {
        self.object_table.as_ref()
    }

    pub(super) fn object_table_for_read(&self) -> Result<&ObjectTable> {
        let object = self
            .object_table()
            .ok_or_else(|| crate::Error::Unsupported {
                message: "The table has no object directory".into(),
            })?;
        let options = self.schema.core_options();
        options.ensure_engine_can_serve(&self.identifier.full_name())?;
        if self.is_time_traveled() {
            return Err(crate::Error::Unsupported {
                message: "Object tables do not support snapshot views".into(),
            });
        }
        if self
            .schema
            .options()
            .get("branch")
            .is_some_and(|branch| branch != DEFAULT_MAIN_BRANCH)
        {
            return Err(crate::Error::Unsupported {
                message: "Object tables do not support branch reads".into(),
            });
        }
        if options.path() != Some(object.location()) {
            return Err(crate::Error::Unsupported {
                message: "Object tables use the directory captured when the table was opened"
                    .into(),
            });
        }
        Ok(object)
    }

    pub(crate) fn into_loaded_table(mut self) -> crate::catalog::LoadedTable {
        use crate::catalog::LoadedTable;
        match self.object_table.take() {
            Some(object) => LoadedTable::Object(object),
            None => LoadedTable::Paimon(Box::new(self)),
        }
    }

    /// Get the table's identifier.
    pub fn identifier(&self) -> &Identifier {
        &self.identifier
    }

    /// Get the table's location.
    pub fn location(&self) -> &str {
        if self.is_format_table() {
            if let Some(path) = self.schema.options().get(crate::spec::PATH_OPTION) {
                return path;
            }
        }
        &self.location
    }

    /// Root for bucket data. Metadata continues to use `location()`.
    pub(crate) fn data_file_location(&self) -> String {
        crate::spec::data_file_path(
            self.location(),
            self.schema().core_options().data_file_path_directory(),
        )
    }

    /// Get the table's schema.
    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }

    /// Java PrimaryKeyFileStoreTable permits deduplication DELETEs to omit
    /// non-key values. Only the physical KV row uses this relaxed declaration.
    fn delete_not_null_fields(&self) -> Result<Option<HashSet<String>>> {
        let schema = self.schema();
        let options = schema.core_options();
        if schema.primary_keys().is_empty()
            || options.merge_engine()? != crate::spec::MergeEngine::Deduplicate
            || schema
                .partition_keys()
                .iter()
                .any(|field| !schema.primary_keys().contains(field))
        {
            return Ok(None);
        }
        let mut fields: HashSet<_> = schema.primary_keys().iter().cloned().collect();
        fields.extend(options.sequence_fields().into_iter().map(str::to_owned));
        Ok(Some(fields))
    }

    pub(crate) fn data_fields_extractor(
        &self,
    ) -> impl Fn(&[DataField]) -> Result<Vec<DataField>> + Send + Sync + 'static {
        let primary_key = !self.schema.primary_keys().is_empty();
        let key_value_fields = kv_file_reader::key_value_fields_extractor(
            self.schema.fields(),
            &self.schema.trimmed_primary_keys(),
            self.schema
                .core_options()
                .merge_engine()
                .is_ok_and(|engine| engine == crate::spec::MergeEngine::SparseUpdate),
        );
        move |fields| {
            if primary_key {
                key_value_fields(fields)
            } else {
                Ok(fields.to_vec())
            }
        }
    }

    /// Get the FileIO instance for this table.
    pub fn file_io(&self) -> &FileIO {
        &self.file_io
    }

    /// Get the SchemaManager for this table.
    pub fn schema_manager(&self) -> &SchemaManager {
        &self.schema_manager
    }

    pub fn branch(&self) -> &str {
        &self.branch
    }

    pub fn is_main_branch(&self) -> bool {
        self.branch == DEFAULT_MAIN_BRANCH
    }

    pub fn is_branch_reference(&self) -> bool {
        self.branch_reference
    }

    pub(crate) fn ensure_not_branch_reference_for_write(&self) -> Result<()> {
        if self.is_branch_reference() {
            Err(crate::Error::Unsupported {
                message: format!(
                    "Writing to Paimon branch '{}' is not supported",
                    self.branch()
                ),
            })
        } else {
            Ok(())
        }
    }

    pub fn snapshot_manager(&self) -> SnapshotManager {
        SnapshotManager::for_table(self)
    }

    /// Select the snapshot publisher for this table's catalog.
    fn new_snapshot_commit(&self, manager: &SnapshotManager) -> Arc<dyn SnapshotCommit> {
        #[cfg(feature = "jdbc")]
        if let Some(catalog) = &self.jdbc_catalog {
            return catalog.snapshot_commit(&self.identifier, manager);
        }
        match &self.rest_env {
            Some(env) => env.snapshot_commit(),
            None => Arc::new(RenamingSnapshotCommit::new(manager.clone())),
        }
    }

    pub fn tag_manager(&self) -> TagManager {
        TagManager::for_table(self)
    }

    /// Access the long-lived changelogs of the current branch.
    pub fn changelog_manager(&self) -> ChangelogManager {
        ChangelogManager::new(self.snapshot_manager())
    }

    pub fn consumer_manager(&self) -> ConsumerManager {
        let manager = ConsumerManager::new(self.file_io.clone(), self.location.clone());
        if self.is_main_branch() {
            manager
        } else {
            manager.with_branch(&self.branch)
        }
    }

    /// Whether this handle reads a schema other than the one the server rules
    /// on: a time-travel option, a travelled or branch view, or a `$branch_x` /
    /// `$files` name that reads the base table's files.
    pub(crate) fn reads_another_schema(&self) -> Result<bool> {
        let travels = self.schema.core_options().has_time_travel_selector();
        let decorated = self.identifier.branch_name()?.is_some()
            || self.identifier.system_table_name()?.is_some();
        Ok(travels || self.time_traveled || self.branch_reference || decorated)
    }

    /// Whether this user may read this table; `None` when it is not
    /// `query-auth.enabled`. `query_auth` is the loaded option, as in Java;
    /// `select` is what the read touches, `None` for the whole table.
    pub(crate) async fn authorize_read(
        &self,
        query_auth: bool,
        select: Option<Vec<String>>,
    ) -> Result<Option<std::sync::Arc<query_auth::QueryAuthGrant>>> {
        let local = CoreOptions::new(self.schema.options());
        let Some(rest_env) = &self.rest_env else {
            // Only a REST catalog can authorize.
            return if local.query_auth_enabled() {
                Err(query_auth::unsupported(
                    "it requires a REST catalog to authorize the query",
                ))
            } else {
                Ok(None)
            };
        };

        // No freshness assertion yet — an ordinary table must not inherit one.
        if !query_auth {
            return Ok(None);
        }
        if self.identifier.system_table_name()?.is_some()
            || rest_env
                .identifier()
                .branch_name()?
                .as_deref()
                .unwrap_or(DEFAULT_MAIN_BRANCH)
                != self.branch
        {
            return Err(query_auth::unsupported(
                "the REST authorization identifier does not address this data table and branch",
            ));
        }

        // Before any RPC: only the catalog mints a session, so an assembled
        // handle stops here.
        let session = self.query_auth_session.ok_or_else(|| {
            query_auth::unsupported("this table handle was assembled rather than loaded")
        })?;

        let (response, current) = rest_env
            .table_query_auth(self.schema.id(), self.schema.fields(), select.clone())
            .await?;
        if let Some(view) = &self.travel_snapshot {
            view.verify(self).await?;
        }
        let fields =
            query_auth::historical_rule_fields(&response, current.fields(), self.schema.fields())?;
        Ok(Some(std::sync::Arc::new(
            query_auth::QueryAuthGrant::parse(&response, session, select, &fields)?.bind(
                self,
                fields,
                (current.id(), current.fields()),
            ),
        )))
    }

    /// Handed out once per catalog-managed table; wraps only after 2^64 loads.
    pub(crate) fn with_query_auth_session(mut self) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        self.query_auth_session = Some(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        self
    }

    pub(crate) fn query_auth_session(&self) -> Option<u64> {
        self.query_auth_session
    }

    /// Get the environment for a catalog-managed REST table.
    pub fn rest_env(&self) -> Option<&RESTEnv> {
        self.rest_env.as_ref()
    }

    /// Java AbstractFileStoreTable.uuid uses the registered UUID when available.
    /// Otherwise the earliest schema file distinguishes successive tables at one path.
    pub async fn uuid(&self) -> Result<String> {
        if let Some(uuid) = self.rest_table_uuid() {
            return Ok(uuid.to_owned());
        }
        // Java FormatTable and ObjectTable use Table.uuid() without consulting
        // the file-store schema history, which a directory need not have.
        if self.object_table.is_some() || self.is_format_table() {
            return Ok(self.identifier.full_name());
        }
        // The physical identifier and branch were separated at load time.
        // Parsing the directory name again would strip literal '$' suffixes.
        let mut name = self.identifier.full_name();
        if !self.is_main_branch() {
            name.push_str("$branch_");
            name.push_str(self.branch());
        }
        let created = self.schema_manager.earliest_creation_time().await?;
        Ok(format!("{name}.{created}"))
    }

    /// The registration UUID supplied by a REST catalog, including for external tables.
    pub fn rest_table_uuid(&self) -> Option<&str> {
        self.rest_env()
            .map(RESTEnv::uuid)
            .or(self.external_rest_uuid.as_deref())
    }

    pub(crate) fn is_format_table(&self) -> bool {
        CoreOptions::new(self.schema.options()).is_format_table()
    }

    /// Whether this table uses catalog-managed Format Table partitions: a Format Table loaded
    /// from a REST catalog with `metastore.partitioned-table=true`.
    pub fn has_catalog_managed_partitions(&self) -> bool {
        let options = CoreOptions::new(self.schema.options());
        self.rest_env.is_some()
            && options.is_format_table()
            && options.partitioned_table_in_metastore()
    }

    /// Read a small system table using this table's resolved environment.
    pub fn new_system_read(&self, name: &str) -> Result<SystemRead> {
        SystemRead::new(self.clone(), name, None)
    }

    /// Create a read builder for scan/read.
    ///
    /// Reference: [pypaimon FileStoreTable.new_read_builder](https://github.com/apache/paimon/blob/release-1.3/paimon-python/pypaimon/table/file_store_table.py).
    pub fn new_read_builder(&self) -> ReadBuilder<'_> {
        ReadBuilder::new(self)
    }

    /// Create a stateful streaming scan. Configure filters through a read builder.
    pub fn new_stream_scan(&self) -> Result<StreamTableScan> {
        self.new_read_builder().new_stream_scan()
    }

    /// Create a full-text search builder.
    ///
    /// Reference: [FullTextSearchBuilderImpl](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/source/FullTextSearchBuilderImpl.java)
    pub fn new_full_text_search_builder(&self) -> FullTextSearchBuilder<'_> {
        FullTextSearchBuilder::new(self)
    }

    /// Create a hybrid search builder.
    ///
    /// Reference: [HybridSearchBuilderImpl](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/source/HybridSearchBuilderImpl.java)
    pub fn new_hybrid_search_builder(&self) -> HybridSearchBuilder<'_> {
        HybridSearchBuilder::new(self)
    }

    pub fn new_vector_search_builder(&self) -> VectorSearchBuilder<'_> {
        VectorSearchBuilder::new(self)
    }

    pub fn new_batch_vector_search_builder(&self) -> BatchVectorSearchBuilder<'_> {
        BatchVectorSearchBuilder::new(self)
    }

    /// Build global index files selected by index type, without publishing them.
    pub fn new_global_index_build_builder(&self) -> GlobalIndexBuildBuilder<'_> {
        GlobalIndexBuildBuilder::new(self)
    }

    pub fn new_global_index_drop_builder(&self) -> GlobalIndexDropBuilder<'_> {
        GlobalIndexDropBuilder::new(self)
    }

    /// Create a write builder for write/commit.
    ///
    /// Reference: [pypaimon FileStoreTable.new_write_builder](https://github.com/apache/paimon/blob/master/paimon-python/pypaimon/table/file_store_table.py).
    pub fn new_write_builder(&self) -> WriteBuilder<'_> {
        WriteBuilder::new(self)
    }

    /// Plan and execute append, data-evolution or fixed/dynamic bucket PK compaction.
    pub fn new_compact_builder(&self) -> CompactBuilder<'_> {
        CompactBuilder::new(self)
    }

    /// Create a one-shot fixed-bucket builder for a postpone table.
    pub fn new_postpone_fixed_bucket_write_builder(
        &self,
    ) -> Result<PostponeFixedBucketWriteBuilder<'_>> {
        PostponeFixedBucketWriteBuilder::new(self)
    }

    /// Create a copy of this table with extra options merged into the schema.
    ///
    /// This never switches the schema version; it corresponds to Java
    /// `FileStoreTable.copyWithoutTimeTravel`. Use
    /// [`Table::copy_with_time_travel`] when the options may select a
    /// historical snapshot whose schema should be used for reading.
    pub fn copy_with_options(&self, extra: HashMap<String, String>) -> Self {
        let mut applied_dynamic_option_keys = self.applied_dynamic_option_keys.clone();
        applied_dynamic_option_keys.extend(extra.keys().cloned());
        // Changing the time-travel selector invalidates the resolved snapshot
        // (a time-travelled schema then has no matching snapshot anymore, and
        // scans of such a copy fail until `copy_with_time_travel` re-resolves
        // it). Unrelated options keep the snapshot/schema pair intact.
        let selector_changed = scan_selectors().any(|key| extra.contains_key(key));
        Self {
            file_io: self.file_io.clone(),
            identifier: self.identifier.clone(),
            location: self.location.clone(),
            schema: self.schema.copy_with_options(extra),
            schema_manager: self.schema_manager.clone(),
            snapshot_hint: Arc::clone(&self.snapshot_hint),
            branch: self.branch.clone(),
            branch_reference: self.branch_reference,
            query_auth_session: self.query_auth_session,
            rest_env: self.rest_env.clone(),
            object_table: self.object_table.clone(),
            filesystem_catalog: self.filesystem_catalog.clone(),
            #[cfg(feature = "jdbc")]
            jdbc_catalog: self.jdbc_catalog.clone(),
            external_rest_uuid: self.external_rest_uuid.clone(),
            hive_external: self.hive_external,
            time_traveled: self.time_traveled,
            applied_dynamic_option_keys,
            travel_snapshot: if selector_changed {
                None
            } else {
                self.travel_snapshot.clone()
            },
        }
    }

    /// Replace the complete schema with one already resolved by an external caller.
    ///
    /// Like `from_resolved_schema`, this preserves field IDs and options exactly
    /// and does not perform time travel. Unlike that constructor, it retains the
    /// FileIO provider, REST environment and identity of this table. The branch
    /// selects its metadata namespace without loading a different schema.
    /// An options-only replacement of the catalog-loaded schema keeps the
    /// stored immutable options and any REST authorization session.
    /// Changing a snapshot selector discards its cached resolution. Unchanged
    /// selectors retain a verified historical snapshot and its schema.
    pub fn copy_with_resolved_schema(&self, schema: TableSchema, branch: &str) -> Result<Self> {
        if self.object_table.is_some() {
            // Java ObjectTable.copy retains the fixed row type, directory and FileIO.
            // REST may omit the fixed fields in the original table response.
            let schema = if schema.fields().is_empty()
                && schema.partition_keys().is_empty()
                && schema.primary_keys().is_empty()
            {
                schema.with_unkeyed_fields(ObjectTable::fields())
            } else {
                schema
            };
            if branch != self.branch || !self.schema.has_same_definition(&schema) {
                return Err(crate::Error::Unsupported {
                    message: "Object tables cannot change schema or branch".into(),
                });
            }
            let table = Self {
                schema: self
                    .schema
                    .copy_with_replaced_dynamic_options(schema.options().clone()),
                ..self.clone()
            };
            table.object_table_for_read()?;
            return Ok(table);
        }
        schema.validate_resolved_structure()?;
        validate_branch_name(branch)?;
        if self.is_format_table() {
            self.ensure_format_table_partition_options_unchanged(schema.options())?;
            if branch != self.branch || !self.schema.has_same_definition(&schema) {
                return Err(crate::Error::Unsupported {
                    message: "Format tables cannot change schema or branch".into(),
                });
            }
            return Ok(Self {
                schema: self
                    .schema
                    .copy_with_replaced_dynamic_options(schema.options().clone()),
                ..self.clone()
            });
        }
        // A restored options-only view carries the caller's overrides too.
        // Keep unchanged catalog defaults local to their owning branch.
        let options_only = branch == self.branch && schema.has_same_definition(&self.schema);
        let mut applied_dynamic_option_keys = HashSet::new();
        if options_only {
            for key in scan_selectors().chain([
                "scan.bucket",
                "incremental-between-scan-mode",
                "incremental-between-tag-to-snapshot",
            ]) {
                if let Some(value) = schema.options().get(key) {
                    if self.applied_dynamic_option_keys.contains(key)
                        || self.schema.options().get(key) != Some(value)
                    {
                        applied_dynamic_option_keys.insert(key.to_string());
                    }
                }
            }
        }
        // An options-only copy still reads the exact schema loaded by the
        // catalog. Preserve its stored options and any session through the
        // dynamic-option path when fields, IDs, keys, comments and branch match.
        // REST synthesizes creation times independently in different clients.
        if (self.query_auth_session.is_some() || self.external_rest_uuid.is_some()) && options_only
        {
            let schema = self
                .schema
                .copy_with_replaced_dynamic_options(schema.options().clone());
            let changed = scan_selectors()
                .any(|key| schema.options().get(key) != self.schema.options().get(key));
            return Ok(Self {
                schema,
                travel_snapshot: if changed {
                    None
                } else {
                    self.travel_snapshot.clone()
                },
                applied_dynamic_option_keys,
                ..self.clone()
            });
        }
        let schema_manager = SchemaManager::new(self.file_io.clone(), self.location.clone());
        let schema_manager = if branch == DEFAULT_MAIN_BRANCH {
            schema_manager
        } else {
            schema_manager.with_branch(branch)
        };
        Ok(Self {
            schema,
            schema_manager,
            snapshot_hint: Arc::default(),
            branch: branch.to_string(),
            branch_reference: self.branch_reference || branch != DEFAULT_MAIN_BRANCH,
            time_traveled: false,
            travel_snapshot: None,
            // Not the schema the catalog loaded, so not a handle it authorizes.
            query_auth_session: None,
            applied_dynamic_option_keys,
            ..self.clone()
        })
    }

    /// Refresh the schema on this branch, retaining the current options, storage,
    /// authorization session and any time-travel selection.
    pub async fn copy_with_latest_schema(&self) -> Result<Self> {
        let Some(schema) = self.schema_manager.latest().await? else {
            return Ok(self.clone());
        };
        // Java AbstractFileStoreTable.copyWithLatestSchema overlays the current
        // options on the latest schema, including defaults absent from this view.
        // Persisted immutable options on the latest schema always take precedence
        // over conflicting options carried by this handle.
        let mut options = schema.options().clone();
        options.extend(self.schema.options().clone());
        Ok(Self {
            schema: schema.copy_with_replaced_dynamic_options(options),
            ..self.clone()
        })
    }

    /// Resolve the historical row type independently of the batch scan.
    async fn with_snapshot_schema(&self, snapshot: &Snapshot) -> Result<Self> {
        let mut table = self.clone();
        if snapshot.schema_id() != self.schema.id() {
            table.use_snapshot_schema(snapshot.schema_id()).await?;
        }
        Ok(table)
    }

    /// Create a copy of this table with extra options merged in, switching to
    /// the schema of the time-travelled snapshot when the merged options
    /// select one.
    ///
    /// Mirrors Java `AbstractFileStoreTable.copy(dynamicOptions)` →
    /// `tryTimeTravel`: if the merged options contain a time-travel selector
    /// (`scan.version` / `scan.timestamp-millis` / `scan.timestamp` / `scan.watermark` /
    /// `scan.snapshot-id` / `scan.tag-name`) that resolves to a snapshot, the
    /// table's fields and keys come from that snapshot's schema while the
    /// runtime options stay merged. Column declarations follow the historical
    /// schema unless explicitly overridden, as in Java.
    /// A different `branch` option first loads that branch's schema and, for
    /// catalog-managed tables, its identity. The copy retains the bound FileIO
    /// and preceding dynamic overrides.
    /// Like Java, keep the current schema if the selector cannot be resolved.
    /// Scan planning reports invalid selectors.
    pub async fn copy_with_time_travel(&self, extra: HashMap<String, String>) -> Result<Self> {
        self.copy_with_time_travel_mode(extra, false).await
    }

    /// Like [`Self::copy_with_time_travel`], but propagates selector resolution
    /// failures. Services should use this variant so a missing or unreadable
    /// snapshot cannot silently fall back to the current schema.
    pub async fn copy_with_time_travel_strict(
        &self,
        extra: HashMap<String, String>,
    ) -> Result<Self> {
        self.copy_with_time_travel_mode(extra, true).await
    }

    /// A Format Table copy must keep its partition source and any catalog-managed layout.
    /// Validate the complete option set so restoring a schema also checks removed options.
    ///
    /// Mirrors Java `FormatTable.copy`. Java also fixes a Format Table's type, location and
    /// format when the table is loaded; this table reads them from its options, so changing
    /// them is refused here too.
    fn ensure_format_table_partition_options_unchanged(
        &self,
        options: &HashMap<String, String>,
    ) -> Result<()> {
        let current = self.schema.core_options();
        let merged = CoreOptions::new(options);
        let managed = current.partitioned_table_in_metastore();
        let changed = if merged.partitioned_table_in_metastore() != managed {
            Some("metastore.partitioned-table")
        } else if !managed {
            None
        } else if !merged.is_format_table() {
            Some("type")
        } else if merged.format_table_partition_only_value_in_path()
            != current.format_table_partition_only_value_in_path()
        {
            Some("format-table.partition-path-only-value")
        } else if merged.format_table_implementation_is_engine() {
            Some("format-table.implementation")
        } else if merged.path() != current.path() {
            Some("path")
        } else if merged.file_format() != current.file_format() {
            Some("file.format")
        } else {
            None
        };
        match changed {
            Some(key) => Err(crate::Error::DataInvalid {
                message: format!(
                    "Dynamic option '{key}' cannot change where Format Table {} takes its \
                     partitions from, or how it reads them",
                    self.identifier.full_name()
                ),
                source: None,
            }),
            None => Ok(()),
        }
    }

    async fn copy_with_time_travel_mode(
        &self,
        extra: HashMap<String, String>,
        strict: bool,
    ) -> Result<Self> {
        if self.object_table.is_some() {
            let table = self.copy_with_options(extra);
            table.object_table_for_read()?;
            return Ok(table);
        }
        // Resolution reads Paimon snapshot paths, so refuse before any IO.
        CoreOptions::new(self.schema.options())
            .ensure_type_paimon_served(&self.identifier.full_name())?;
        if self.is_format_table() {
            let mut options = self.schema.options().clone();
            options.extend(extra.clone());
            self.ensure_format_table_partition_options_unchanged(&options)?;
        }
        // Resolve a different branch before applying dynamic read options so
        // its schema, REST identity and metadata namespace stay consistent.
        let table = match extra.get("branch") {
            Some(branch) if branch != self.branch() => {
                let target = self.copy_with_branch(branch).await?;
                // Earlier copy() overrides remain in effect on the new branch;
                // other defaults come from its own schema.
                let mut dynamic: HashMap<_, _> = self
                    .applied_dynamic_option_keys
                    .iter()
                    .filter_map(|key| {
                        self.schema
                            .options()
                            .get(key)
                            .map(|value| (key.clone(), value.clone()))
                    })
                    .collect();
                dynamic.extend(extra);
                target.copy_with_options(dynamic)
            }
            _ => self.copy_with_options(extra),
        };
        // Reject unimplemented scan options on the merged view before any IO, so
        // both table-level and per-read options are covered.
        table.schema().core_options().validate_scan_options()?;
        table.resolve_time_travel(strict).await
    }

    async fn resolve_time_travel(mut self, strict: bool) -> Result<Self> {
        if !self.schema().core_options().has_time_travel_selector() {
            return Ok(self);
        }
        let resolved = time_travel::travel_to_snapshot(
            &self.snapshot_manager(),
            &self.tag_manager(),
            self.schema.options(),
        )
        .await;
        let snapshot = if strict {
            resolved?
        } else {
            resolved.ok().flatten()
        };
        if let Some(snapshot) = snapshot {
            if snapshot.schema_id() != self.schema.id() {
                self.use_snapshot_schema(snapshot.schema_id()).await?;
                self.time_traveled = true;
            }
            // Resolved by this table's snapshot/tag manager rather than supplied
            // by a caller; its origin is already known.
            self.travel_snapshot = Some(ReadSnapshot::resolved(snapshot, self.query_auth_session));
        }
        Ok(self)
    }

    async fn use_snapshot_schema(&mut self, id: i64) -> Result<()> {
        let schema = self.schema_manager.schema(id).await?;
        self.schema = schema.copy_with_replaced_options(self.historical_field_options(&schema));
        Ok(())
    }

    fn historical_field_options(&self, historical_schema: &TableSchema) -> HashMap<String, String> {
        use crate::spec::{
            BLOB_DESCRIPTOR_FIELD_FALLBACK, BLOB_DESCRIPTOR_FIELD_OPTION, BLOB_FIELD_OPTION,
            BLOB_VIEW_FIELD_OPTION, SEQUENCE_FIELD_OPTION, VIDEO_FRAME_FIELD_OPTION,
        };
        let mut options = self.schema.options().clone();
        // Keep the current merge engine and other runtime options, even when
        // the selected snapshot was written with a different engine.
        // Canonical and fallback keys form one override group in Java
        // AbstractFileStoreTable.excludeCurrentSchemaFieldOptions.
        for keys in [
            // A renamed sequence column must use its name in the selected schema.
            &[SEQUENCE_FIELD_OPTION][..],
            &["vector-field"][..],
            &[BLOB_FIELD_OPTION][..],
            &[BLOB_DESCRIPTOR_FIELD_OPTION, BLOB_DESCRIPTOR_FIELD_FALLBACK][..],
            &[BLOB_VIEW_FIELD_OPTION][..],
            &[VIDEO_FRAME_FIELD_OPTION][..],
        ] {
            if keys
                .iter()
                .any(|key| self.applied_dynamic_option_keys.contains(*key))
            {
                continue;
            }
            for key in keys {
                if let Some(value) = historical_schema.options().get(*key) {
                    options.insert((*key).to_string(), value.clone());
                } else {
                    options.remove(*key);
                }
            }
        }
        options
    }

    pub async fn copy_with_branch(&self, branch_name: &str) -> Result<Self> {
        self.try_copy_with_branch(branch_name, false)
            .await?
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!("Branch '{branch_name}' does not exist."),
                source: None,
            })
    }

    // An optional fallback may be absent. Keep invalid names and failed
    // metadata reads distinct from a branch with no schema.
    async fn try_copy_with_branch(
        &self,
        branch_name: &str,
        optional: bool,
    ) -> Result<Option<Self>> {
        // The branch schema replaces this one wholesale and could drop the
        // declared type, so refuse before any branch I/O.
        CoreOptions::new(self.schema.options())
            .ensure_type_paimon_served(&self.identifier.full_name())?;
        let branch = if branch_name.trim().is_empty() {
            return Err(crate::Error::DataInvalid {
                message: "Branch name cannot be empty.".to_string(),
                source: None,
            });
        } else {
            validate_branch_name(branch_name)?;
            branch_name.to_string()
        };
        if let Some(env) = &self.rest_env {
            // Catalog branches may have no schema directory in the data store.
            // Load their schema and identity through the same catalog. A table
            // copy retains the original FileIO, including its bound FUSE mount.
            let identifier = env.identifier().with_branch(&branch)?;
            let (current, table) = tokio::join!(env.current_table_identity_checked(), async {
                match env.get_table(&identifier).await {
                    Ok(table) => Ok(Some(table)),
                    Err(
                        crate::Error::TableNotExist { .. } | crate::Error::BranchNotExist { .. },
                    ) if optional => Ok(None),
                    Err(e) => Err(e),
                }
            });
            let Some(mut table) = table? else {
                current?;
                return Ok(None);
            };
            if table.location() != self.location()
                || current?.path.as_deref() != Some(self.location())
            {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Branch '{branch}' no longer belongs to the loaded table '{}' (different table location); reload the table before switching branches",
                        self.identifier.full_name()
                    ),
                    source: None,
                });
            }
            table.file_io = self.file_io.clone();
            if let Some(target) = &mut table.rest_env {
                target.file_io_identifier = Some(
                    env.file_io_identifier
                        .as_ref()
                        .unwrap_or(env.identifier())
                        .clone(),
                );
            }
            let schema_manager = SchemaManager::new(table.file_io.clone(), table.location.clone());
            table.schema_manager = if branch == DEFAULT_MAIN_BRANCH {
                schema_manager
            } else {
                schema_manager.with_branch(&branch)
            };
            let mut options = table.schema.options().clone();
            options.insert("branch".to_string(), branch);
            table.schema = table.schema.copy_with_replaced_options(options);
            return Ok(Some(table));
        }
        let schema_manager = if branch == DEFAULT_MAIN_BRANCH {
            SchemaManager::new(self.file_io.clone(), self.location.clone())
        } else {
            SchemaManager::new(self.file_io.clone(), self.location.clone()).with_branch(&branch)
        };
        let Some(schema) = schema_manager.latest().await? else {
            return Ok(None);
        };
        let mut options = schema.options().clone();
        options.insert("branch".to_string(), branch.clone());
        Ok(Some(Self {
            file_io: self.file_io.clone(),
            identifier: self.identifier.clone(),
            location: self.location.clone(),
            schema: schema.copy_with_replaced_options(options),
            schema_manager,
            snapshot_hint: Arc::default(),
            branch,
            branch_reference: true,
            query_auth_session: self.query_auth_session,
            rest_env: self.rest_env.clone(),
            object_table: self.object_table.clone(),
            filesystem_catalog: self.filesystem_catalog.clone(),
            #[cfg(feature = "jdbc")]
            jdbc_catalog: self.jdbc_catalog.clone(),
            external_rest_uuid: self.external_rest_uuid.clone(),
            hive_external: self.hive_external,
            time_traveled: false,
            travel_snapshot: None,
            applied_dynamic_option_keys: HashSet::new(),
        }))
    }

    /// Whether this table resolves a historical schema via time-travel options.
    /// Batch snapshots belong to reads and do not change this flag.
    pub fn is_time_traveled(&self) -> bool {
        self.time_traveled
    }

    /// Whether a time-travel selector in this copy's options resolved to a
    /// snapshot. Lets external callers (e.g. the Python binding) distinguish
    /// "selector set but unresolved" (silent fallback to latest) from a real
    /// travelled read, so they can reject the former instead of reading latest.
    pub fn has_resolved_travel_snapshot(&self) -> bool {
        self.travel_snapshot().is_some()
    }

    /// The snapshot resolved by [`Table::copy_with_time_travel`] from this
    /// copy's options, if any. Lets scans skip re-resolving the selector.
    pub fn travel_snapshot(&self) -> Option<&Snapshot> {
        self.travel_snapshot
            .as_ref()
            .and_then(ReadSnapshot::snapshot)
    }

    /// Resolve the selected read view, reusing complete cached metadata or an
    /// a dynamic selector. A batch read may independently choose a snapshot.
    pub async fn resolve_read_snapshot(&self) -> Result<Option<Snapshot>> {
        self.schema
            .core_options()
            .ensure_type_paimon_served(&self.identifier.full_name())?;
        time_travel::resolve_snapshot(self).await
    }

    /// Ensure a primary-key table handle's `sequence.snapshot-ordering` matches
    /// the persisted schema for the snapshot being planned.
    ///
    /// Dynamic copies preserve this immutable option, while callers may still
    /// supply an external schema via `copy_with_resolved_schema`, `Table::new`,
    /// or `from_resolved_schema`. Validating against the cached persisted
    /// schema before planning rejects a mismatched handle before it can affect
    /// reads or compaction.
    pub(crate) async fn ensure_snapshot_ordering_matches_persisted_schema(
        &self,
        schema_id: i64,
    ) -> Result<()> {
        if self.schema.primary_keys().is_empty() {
            return Ok(());
        }
        let effective = self.schema.core_options().snapshot_sequence_ordering()?;
        let Some(persisted_schema) = self.schema_manager.schema_if_exists(schema_id).await? else {
            return Ok(());
        };
        let persisted = persisted_schema
            .core_options()
            .snapshot_sequence_ordering()?;
        if effective != persisted {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Table handle 'sequence.snapshot-ordering' = {effective} does not match persisted schema value {persisted}"
                ),
                source: None,
            });
        }
        Ok(())
    }

    /// A changed selector needs to be resolved again. Removing it releases the
    /// snapshot but keeps the historical schema and its authorization boundary.
    pub(crate) fn ensure_read_snapshot_current(&self) -> Result<()> {
        if self.is_time_traveled()
            && self.travel_snapshot.is_none()
            && self.schema.core_options().has_time_travel_selector()
        {
            return Err(crate::Error::DataInvalid {
                message: "Table options changed after time travel; \
                          use copy_with_time_travel to re-resolve the snapshot and schema"
                    .to_string(),
                source: None,
            });
        }
        Ok(())
    }
}

/// A stream of arrow [`RecordBatch`]es.
pub type ArrowRecordBatchStream = BoxStream<'static, Result<RecordBatch>>;

pub(crate) fn find_field_id_by_name(fields: &[DataField], name: &str) -> Option<i32> {
    fields.iter().find(|f| f.name() == name).map(|f| f.id())
}

/// A `query-auth.enabled` table wired to its own REST session.
#[cfg(test)]
pub(crate) async fn rest_query_auth_table() -> Table {
    use crate::api::rest_api::RESTApi;
    use crate::common::{CatalogOptions, Options};

    let mut options = Options::default();
    options.set(CatalogOptions::URI, "http://127.0.0.1:1");
    options.set("token.provider", "bear");
    options.set("token", "test_token");
    let api = std::sync::Arc::new(RESTApi::new(options.clone(), false).await.unwrap());
    let file_io_cache = crate::io::FileIOCacheContext::from_props(options.to_map()).unwrap();
    let table = query_auth_table();
    Table {
        rest_env: Some(RESTEnv::new(
            table.identifier.clone(),
            "uuid-1".to_string(),
            api,
            options,
            false,
            None,
            file_io_cache,
        )),
        ..table
    }
    .with_query_auth_session()
}

/// A minimal table with `query-auth.enabled = true`, for the fail-closed read guard.
#[cfg(test)]
pub(crate) fn query_auth_table() -> Table {
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::{DataType, IntType, Schema, TableSchema};

    let file_io = FileIOBuilder::new("file").build().unwrap();
    let table_schema = TableSchema::new(
        0,
        &Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("query-auth.enabled", "true")
            .build()
            .unwrap(),
    );
    Table::new(
        file_io,
        Identifier::new("default", "auth_t"),
        "/tmp/test-query-auth-table".to_string(),
        table_schema,
        None,
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::Table;
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::{DataType, IntType, Schema, TableSchema};

    /// The value every reader and writer of a bucket-local index file consults.
    ///
    /// Each consumer resolves its own path from it — deletion vectors in
    /// `table_scan` and `data_evolution_writer`, primary-key ANN segments in
    /// `pk_vector_scan`, full-text archives, the dynamic-bucket hash index, and
    /// `TableCommit::abort` — and each of those resolutions is covered where it
    /// lives. What a copy must not do is hand them a different value than the one
    /// the files on disk were written under.
    #[test]
    fn a_dynamic_copy_reads_the_stored_index_layout() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let stored = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("index-file-in-data-file-dir", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            "memory:/t".to_string(),
            stored,
            None,
        );

        let copied = table.copy_with_options(HashMap::from([(
            "index-file-in-data-file-dir".to_string(),
            "false".to_string(),
        )]));
        assert!(
            copied.schema().core_options().index_file_in_data_file_dir(),
            "a read through a copied table must resolve index files under the stored layout"
        );

        // The copy is otherwise a normal copy.
        let copied = table.copy_with_options(HashMap::from([(
            "scan.snapshot-id".to_string(),
            "3".to_string(),
        )]));
        assert_eq!(
            copied.schema().options().get("scan.snapshot-id"),
            Some(&"3".to_string())
        );
    }

    #[tokio::test]
    async fn resolved_and_latest_schema_copies_validate_and_preserve_snapshot_ordering() {
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let location = "memory:/immutable_schema_copies";

        // 1. Snapshot-ordered table persisted on disk.
        let ordered_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("sequence.snapshot-ordering", "true")
                .option("write-only", "true")
                .build()
                .unwrap(),
        );
        let ordered = Table::new(
            file_io.clone(),
            Identifier::new("default", "ordered"),
            format!("{location}/ordered"),
            ordered_schema.clone(),
            None,
        );
        file_io
            .new_output(&ordered.schema_manager().schema_path(0))
            .unwrap()
            .write(serde_json::to_vec(&ordered_schema).unwrap().into())
            .await
            .unwrap();

        let mut flipped_to_false = ordered_schema.options().clone();
        flipped_to_false.insert("sequence.snapshot-ordering".into(), "false".into());
        flipped_to_false.insert("write-only".into(), "false".into());
        let resolved_false = ordered
            .copy_with_resolved_schema(
                ordered_schema.copy_with_replaced_options(flipped_to_false.clone()),
                "main",
            )
            .unwrap();
        let err = resolved_false
            .ensure_snapshot_ordering_matches_persisted_schema(0)
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("sequence.snapshot-ordering")),
            "expected DataInvalid on mismatched resolved schema, got: {err:?}"
        );

        // `copy_with_latest_schema` restores the persisted immutable option
        // while keeping mutable runtime options.
        let refreshed = resolved_false.copy_with_latest_schema().await.unwrap();
        assert!(refreshed
            .schema()
            .core_options()
            .snapshot_sequence_ordering()
            .unwrap());
        assert_eq!(
            refreshed
                .schema()
                .options()
                .get("write-only")
                .map(String::as_str),
            Some("false")
        );
        refreshed
            .ensure_snapshot_ordering_matches_persisted_schema(0)
            .await
            .unwrap();

        let forged_false = Table::new(
            file_io.clone(),
            ordered.identifier().clone(),
            ordered.location().to_string(),
            ordered_schema.copy_with_replaced_options(flipped_to_false),
            None,
        );
        let refreshed = forged_false.copy_with_latest_schema().await.unwrap();
        assert!(refreshed
            .schema()
            .core_options()
            .snapshot_sequence_ordering()
            .unwrap());
        assert_eq!(
            refreshed
                .schema()
                .options()
                .get("write-only")
                .map(String::as_str),
            Some("false")
        );

        // 2. Normal table persisted on disk without snapshot ordering.
        let normal_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .build()
                .unwrap(),
        );
        let normal = Table::new(
            file_io.clone(),
            Identifier::new("default", "normal"),
            format!("{location}/normal"),
            normal_schema.clone(),
            None,
        );
        file_io
            .new_output(&normal.schema_manager().schema_path(0))
            .unwrap()
            .write(serde_json::to_vec(&normal_schema).unwrap().into())
            .await
            .unwrap();

        let mut flipped_to_true = normal_schema.options().clone();
        flipped_to_true.insert("sequence.snapshot-ordering".into(), "true".into());
        let resolved_true = normal
            .copy_with_resolved_schema(
                normal_schema.copy_with_replaced_options(flipped_to_true.clone()),
                "main",
            )
            .unwrap();
        let err = resolved_true
            .ensure_snapshot_ordering_matches_persisted_schema(0)
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("sequence.snapshot-ordering")),
            "expected DataInvalid on mismatched resolved schema, got: {err:?}"
        );
        let refreshed = resolved_true.copy_with_latest_schema().await.unwrap();
        assert!(!refreshed
            .schema()
            .core_options()
            .snapshot_sequence_ordering()
            .unwrap());
        refreshed
            .ensure_snapshot_ordering_matches_persisted_schema(0)
            .await
            .unwrap();

        let forged_true = Table::new(
            file_io,
            normal.identifier().clone(),
            normal.location().to_string(),
            normal_schema.copy_with_replaced_options(flipped_to_true),
            None,
        );
        let refreshed = forged_true.copy_with_latest_schema().await.unwrap();
        assert!(!refreshed
            .schema()
            .core_options()
            .snapshot_sequence_ordering()
            .unwrap());

        // Dynamic option helper explicitly rejects flipping `sequence.snapshot-ordering`.
        #[cfg(feature = "internal-api")]
        {
            let err = super::internal::copy_schema_with_options(
                &ordered_schema,
                HashMap::from([("sequence.snapshot-ordering".into(), Some("false".into()))]),
            )
            .unwrap_err();
            assert!(
                matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("sequence.snapshot-ordering")),
                "expected DataInvalid when dynamically flipping sequence.snapshot-ordering, got: {err:?}"
            );
            let err = super::internal::copy_schema_with_options(
                &normal_schema,
                HashMap::from([("sequence.snapshot-ordering".into(), Some("true".into()))]),
            )
            .unwrap_err();
            assert!(
                matches!(err, crate::Error::DataInvalid { ref message, .. } if message.contains("sequence.snapshot-ordering")),
                "expected DataInvalid when dynamically enabling sequence.snapshot-ordering, got: {err:?}"
            );
        }
    }
}
