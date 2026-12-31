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

use std::collections::HashMap;
use std::time::Instant;

use super::full_text_index_build_builder::FullTextIndexBuildBuilder;
use super::global_index_build_common::{
    commit_index_changes, ensure_index_head, resolve_index_fields, GlobalIndexBuildView,
    IndexBuildRead, IndexColumns,
};
use super::global_index_build_plan::{GlobalIndexBuildPlan, GlobalIndexBuildShard};
use super::global_index_types::{
    normalize_global_index_type, normalize_queryable_global_index_type, BTREE_GLOBAL_INDEX_TYPE,
    FULL_TEXT_GLOBAL_INDEX_TYPE, RTREE_GLOBAL_INDEX_TYPE,
};
use super::sorted_global_index_build_builder::SortedGlobalIndexBuildBuilder;
use super::vindex_index_build_builder::timing::{
    vector_index_build_timing_enabled, VectorIndexBuildTiming,
};
use super::vindex_index_build_builder::VindexIndexBuildBuilder;
use super::{CommitMessage, Table};
use crate::spec::{CoreOptions, Predicate};
use crate::{Error, Result};

/// Build global indexes by type, like Java's `GlobalIndexer.create`.
/// Sorting and native writer selection are internal implementation details.
/// Global builds require a row-tracked unaware-bucket table. Data evolution
/// and the query-side global-index optimization may both be disabled.
/// Indexes cover physical row IDs. Queries apply deletion vectors from their
/// selected snapshot.
pub struct GlobalIndexBuildBuilder<'a> {
    table: &'a Table,
    columns: Option<IndexColumns>,
    index_type: String,
    options: HashMap<String, String>,
    partition_filter: Option<Predicate>,
}

struct PreparedBuild {
    messages: Vec<CommitMessage>,
    vector_timings: Vec<VectorIndexBuildTiming>,
}

impl From<Vec<CommitMessage>> for PreparedBuild {
    fn from(messages: Vec<CommitMessage>) -> Self {
        Self {
            messages,
            vector_timings: vec![],
        }
    }
}

impl<'a> GlobalIndexBuildBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table,
            columns: None,
            index_type: BTREE_GLOBAL_INDEX_TYPE.into(),
            options: HashMap::new(),
            partition_filter: None,
        }
    }

    /// Whether this build includes a writer for the requested index type.
    pub fn supports_index_type(index_type: &str) -> bool {
        normalize_global_index_type(index_type.trim()).is_some()
    }

    pub fn with_index_column(&mut self, column: &str) -> &mut Self {
        self.columns = Some(IndexColumns::Column(column.into()));
        self
    }

    /// Select columns in physical tuple-key order; only BTree supports multiple columns.
    pub fn with_index_columns(&mut self, columns: &[&str]) -> &mut Self {
        self.columns = Some(IndexColumns::Columns(
            columns.iter().map(|column| (*column).into()).collect(),
        ));
        self
    }

    pub fn with_index_type(&mut self, index_type: &str) -> &mut Self {
        self.index_type = index_type.into();
        self
    }

    /// Overrides table options for this build. BTree, Bitmap, full-text and vindex builds use
    /// `global-index.build.parallelism` to bound concurrent shards (default: 1).
    pub fn with_options(&mut self, options: HashMap<String, String>) -> &mut Self {
        self.options = options;
        self
    }

    fn resolve_columns(&self, index_type: &str) -> Result<Vec<&str>> {
        if !crate::vindex::is_vindex_index_type(index_type)
            && self.options.contains_key("extra_fields")
        {
            return Err(Error::ConfigInvalid {
                message: "'extra_fields' is supported by centroid vector indexes".into(),
            });
        }
        let columns = self.columns.as_ref().ok_or_else(|| Error::DataInvalid {
            message: "Global index column is required".into(),
            source: None,
        })?;
        let fields = resolve_index_fields(self.table, columns, index_type)?;
        Ok(fields.into_iter().map(|field| field.name()).collect())
    }

    fn configured_table(&self, columns: &[&str], index_type: &str) -> Result<Table> {
        if columns.len() != 1 || index_type == RTREE_GLOBAL_INDEX_TYPE {
            return Ok(self.table.clone());
        }
        let overrides = super::global_index_options::build_table_options(
            self.table.schema().options(),
            &self.options,
            columns[0],
        )
        .into_iter()
        .filter(|(key, value)| self.table.schema().options().get(key) != Some(value))
        .collect();
        let effective = self.table.copy_with_options(overrides);
        let defaults = super::global_index_options::declared_options(
            effective.schema().options(),
            columns[0],
            index_type,
            index_type,
            true,
        )?;
        Ok(effective.copy_with_options(defaults))
    }

    fn scalar_builder_inputs(
        &self,
        columns: &[&str],
        index_type: &str,
    ) -> Result<(Table, HashMap<String, String>)> {
        let table = self.configured_table(columns, index_type)?;
        let options = if index_type == RTREE_GLOBAL_INDEX_TYPE {
            // Java resolves R-tree field options after merging table and procedure options.
            let table_options = table.schema().options();
            let mut merged = table_options.clone();
            merged.extend(self.options.clone());
            CoreOptions::new(&merged)
                .global_index_options(index_type, columns[0])?
                .into_iter()
                .filter(|(key, value)| table_options.get(key) != Some(value))
                .collect()
        } else if columns.len() == 1 {
            super::global_index_options::build_options(&self.options, columns[0], index_type)?
        } else {
            self.options.clone()
        };
        Ok((table, options))
    }

    /// Restrict the build to partitions. Repeated calls combine filters with AND.
    pub fn with_partition_filter(&mut self, filter: Predicate) -> Result<&mut Self> {
        super::partition_filter::validate_partition_filter(self.table, &filter)?;
        self.partition_filter = Some(match self.partition_filter.take() {
            Some(previous) => Predicate::and(vec![previous, filter]),
            None => filter,
        });
        Ok(self)
    }

    /// Prepare files without publishing a snapshot. The caller owns the returned messages.
    /// A rebuild may return removals even when there are no new files to build.
    pub async fn build(&self) -> Result<Vec<CommitMessage>> {
        Ok(self.prepare().await?.messages)
    }

    /// Capture independently executable shards for any supported global index without writing files.
    ///
    /// The plan owns its snapshot, schema and build options. Workers execute a
    /// shard rather than replanning the table or publishing its commit messages.
    pub async fn plan(&self) -> Result<GlobalIndexBuildPlan> {
        ensure_index_head(self.table)?;
        let read = IndexBuildRead::authorize(self.table).await?;
        self.table.ensure_not_branch_reference_for_write()?;
        let index_type = normalize_global_index_type(self.index_type.trim()).ok_or_else(|| {
            Error::Unsupported {
                message: format!("Unsupported global index type: {}", self.index_type),
            }
        })?;
        let columns = self.resolve_columns(index_type)?;
        if normalize_queryable_global_index_type(index_type).is_some() {
            let (table, options) = self.scalar_builder_inputs(&columns, index_type)?;
            let mut builder = SortedGlobalIndexBuildBuilder::new(&table);
            builder
                .with_index_columns(&columns)
                .with_index_type(index_type)
                .with_options(options);
            if let Some(filter) = &self.partition_filter {
                builder.with_partition_filter(filter.clone())?;
            }
            return builder.plan().await;
        }
        if index_type == FULL_TEXT_GLOBAL_INDEX_TYPE {
            let mut builder = FullTextIndexBuildBuilder::new(self.table);
            builder
                .with_index_column(columns[0])
                .with_options(self.options.clone());
            builder.partition_filter = self.partition_filter.clone();
            builder.read = read;
            return builder.plan().await;
        }
        let mut builder = VindexIndexBuildBuilder::new(self.table, index_type);
        builder
            .with_index_column(columns[0])
            .with_options(self.options.clone());
        builder.partition_filter = self.partition_filter.clone();
        builder.read = read;
        builder.plan().await
    }

    /// Build only the files and physical row range captured by this shard.
    /// Builder settings do not replace the plan's schema or index options.
    pub async fn build_shard(&self, shard: &GlobalIndexBuildShard) -> Result<Vec<CommitMessage>> {
        Ok(shard
            .build(self.table, None)
            .await?
            .into_iter()
            .map(|(message, _)| message)
            .collect())
    }

    /// Prepare once and commit against the latest compatible sources.
    pub async fn execute(&self) -> Result<usize> {
        let prepared = self.prepare().await?;
        if prepared.messages.is_empty() {
            return Ok(0);
        }
        let count = prepared
            .messages
            .iter()
            .map(|message| message.new_index_files.len())
            .sum();
        let commit_start = vector_index_build_timing_enabled().then(Instant::now);
        commit_index_changes(self.table, prepared.messages).await?;
        if let Some(start) = commit_start {
            let elapsed = start.elapsed();
            for timing in prepared.vector_timings {
                timing.log(self.index_type.trim(), elapsed);
            }
        }
        // Once submitted, messages may have been committed even if an error is returned.
        // Never abort their files on a failed or uncertain commit.
        Ok(count)
    }

    async fn centroid_builder(
        &self,
    ) -> Result<(VindexIndexBuildBuilder<'a>, &'a crate::spec::DataField)> {
        ensure_index_head(self.table)?;
        let read = IndexBuildRead::authorize(self.table).await?;
        self.table.ensure_not_branch_reference_for_write()?;
        super::write_builder::ensure_table_write_authorized(self.table)?;
        let index_type = normalize_global_index_type(self.index_type.trim())
            .filter(|kind| crate::vindex::is_vindex_index_type(kind))
            .ok_or_else(|| Error::Unsupported {
                message: format!("Unsupported centroid index type: '{}'", self.index_type),
            })?;
        let columns = self.columns.as_ref().ok_or_else(|| Error::DataInvalid {
            message: "Global index column is required".into(),
            source: None,
        })?;
        let fields = resolve_index_fields(self.table, columns, index_type)?;
        let mut builder = VindexIndexBuildBuilder::new(self.table, index_type);
        builder.with_options(self.options.clone());
        builder.partition_filter = self.partition_filter.clone();
        builder.read = read;
        Ok((builder, fields[0]))
    }

    /// Build shards for uncovered rows in partitions with a centroid index.
    ///
    /// Adjacent rows extend the preceding range and reuse its files. Gaps start
    /// a new index range. The return value counts newly written index files.
    pub async fn append_shards(&self) -> Result<usize> {
        let (builder, field) = self.centroid_builder().await?;
        let snapshot = self.table.snapshot_manager().get_latest_snapshot().await?;
        let (messages, count) = builder.prepare_centroid_append(field, snapshot).await?;
        commit_index_changes(self.table, messages).await?;
        Ok(count)
    }

    /// Add the Bitmap or Full Text columns in `extra_fields` to existing
    /// centroid scalar indexes. Returns the number of new scalar files.
    pub async fn add_fields(&self) -> Result<usize> {
        let (builder, field) = self.centroid_builder().await?;
        let (messages, count) = builder.prepare_centroid_fields(field, true).await?;
        commit_index_changes(self.table, messages).await?;
        Ok(count)
    }

    /// Remove the columns in `extra_fields`, retaining at least one scalar
    /// column per affected range. Returns the number of retired scalar files.
    pub async fn drop_fields(&self) -> Result<usize> {
        let (builder, field) = self.centroid_builder().await?;
        let (messages, count) = builder.prepare_centroid_fields(field, false).await?;
        commit_index_changes(self.table, messages).await?;
        Ok(count)
    }

    async fn prepare(&self) -> Result<PreparedBuild> {
        ensure_index_head(self.table)?;
        self.prepare_with_view(None).await
    }

    /// Check the complete writer configuration without scanning or creating files.
    pub(crate) async fn validate(&self) -> Result<()> {
        self.prepare_with_view(Some(GlobalIndexBuildView::default()))
            .await
            .map(|_| ())
    }

    pub(crate) async fn build_with_view(
        &self,
        view: GlobalIndexBuildView,
    ) -> Result<Vec<CommitMessage>> {
        Ok(self.prepare_with_view(Some(view)).await?.messages)
    }

    async fn prepare_with_view(&self, view: Option<GlobalIndexBuildView>) -> Result<PreparedBuild> {
        // Maintenance views do not originate from a user-authorized scan.
        let kind = normalize_global_index_type(self.index_type.trim());
        if view.is_some() {
            self.table
                .schema()
                .core_options()
                .ensure_read_authorized()?;
        }
        let read = IndexBuildRead::authorize(self.table).await?;
        self.table.ensure_not_branch_reference_for_write()?;
        let index_type = kind.ok_or_else(|| Error::Unsupported {
            message: format!("Unsupported global index type: '{}'", self.index_type),
        })?;
        let columns = self.resolve_columns(index_type)?;
        if normalize_queryable_global_index_type(index_type).is_some() {
            let (table, options) = self.scalar_builder_inputs(&columns, index_type)?;
            let mut builder = SortedGlobalIndexBuildBuilder::new(&table);
            builder.view = view;
            builder
                .with_index_columns(&columns)
                .with_index_type(index_type)
                .with_options(options);
            if let Some(filter) = &self.partition_filter {
                builder.with_partition_filter(filter.clone())?;
            }
            return Ok(builder.prepare(&read).await?.into());
        }
        if index_type == FULL_TEXT_GLOBAL_INDEX_TYPE {
            let mut builder = FullTextIndexBuildBuilder::new(self.table);
            builder.view = view;
            builder
                .with_index_column(columns[0])
                .with_options(self.options.clone());
            builder.partition_filter = self.partition_filter.clone();
            builder.read = read;
            return Ok(builder.prepare().await?.into());
        }
        let mut builder = VindexIndexBuildBuilder::new(self.table, index_type);
        builder.view = view;
        builder
            .with_index_column(columns[0])
            .with_options(self.options.clone());
        builder.partition_filter = self.partition_filter.clone();
        builder.read = read;
        let (messages, vector_timings) = builder.prepare().await?;
        Ok(PreparedBuild {
            messages,
            vector_timings,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::{ArrayType, DataType, FloatType, IntType, Schema, TableSchema, VarCharType};

    fn empty_table() -> Table {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("text", DataType::VarChar(VarCharType::string_type()))
            .column(
                "vector",
                DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
            )
            .options(HashMap::from([
                ("row-tracking.enabled".into(), "true".into()),
                ("data-evolution.enabled".into(), "true".into()),
                ("global-index.enabled".into(), "true".into()),
            ]))
            .build()
            .unwrap();
        Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "empty"),
            "memory:/empty_global_index".into(),
            TableSchema::new(0, &schema),
            None,
        )
    }

    #[tokio::test]
    async fn index_changes_reject_historical_and_partial_views_before_planning() {
        for (key, value) in [
            ("scan.snapshot-id", "1"),
            ("scan.tag-name", "original"),
            ("incremental-between", "1,2"),
            ("scan.mode", "latest-delta"),
        ] {
            let table =
                empty_table().copy_with_options(HashMap::from([(key.into(), value.into())]));
            let mut build = table.new_global_index_build_builder();
            build.with_index_column("id");
            let mut drop = table.new_global_index_drop_builder();
            drop.with_index_column("id").with_dry_run(true);
            for error in [
                build.build().await.unwrap_err(),
                build.plan().await.unwrap_err(),
                build.execute().await.unwrap_err(),
                drop.build().await.unwrap_err(),
                drop.execute().await.unwrap_err(),
            ] {
                assert!(error.to_string().contains("branch head"), "{key}: {error}");
            }
        }
    }

    #[tokio::test]
    async fn all_index_families_share_empty_build_and_execute_contract() {
        let table = empty_table();
        for (kind, column) in [
            ("btree", "id"),
            ("bitmap", "id"),
            ("multivalue", "vector"),
            ("fm", "text"),
            ("full-text", "text"),
            ("ivf-flat", "vector"),
            ("ivf-pq", "vector"),
            ("ivf-sq", "vector"),
            ("ivf-rq", "vector"),
            ("diskann", "vector"),
        ] {
            assert!(GlobalIndexBuildBuilder::supports_index_type(kind), "{kind}");
            let mut options = HashMap::from([(format!("{kind}.dimension"), "2".into())]);
            if kind == "ivf-pq" {
                options.insert("ivf-pq.pq.m".into(), "1".into());
            }
            options.insert("global-index.row-count-per-shard".into(), "4".into());
            let mut builder = table.new_global_index_build_builder();
            builder
                .with_index_column(column)
                .with_index_type(&format!(" {} ", kind.to_uppercase()))
                .with_options(options);
            assert!(builder.build().await.unwrap().is_empty(), "{kind}");
            assert_eq!(builder.execute().await.unwrap(), 0, "{kind}");
        }
        assert!(table
            .snapshot_manager()
            .get_latest_snapshot()
            .await
            .unwrap()
            .is_none());
    }

    fn with_table_options(table: &Table, options: HashMap<String, String>) -> Table {
        Table::new(
            table.file_io().clone(),
            table.identifier().clone(),
            table.location().to_string(),
            table.schema().copy_with_replaced_options(options),
            None,
        )
    }

    #[tokio::test]
    async fn vector_build_ignores_opaque_parameters_and_validates_known_parameters() {
        let table = empty_table();
        for kind in ["ivf-flat", "ivf-pq"] {
            let mut options = HashMap::from([
                (format!("{kind}.index.dimension"), "2".into()),
                (format!("{kind}.ignored-option"), "ignored".into()),
                ("fields.vector.metric".into(), "l2".into()),
                ("metric".into(), "invalid".into()),
                ("dimension".into(), "999".into()),
            ]);
            let mut builder = table.new_global_index_build_builder();
            builder
                .with_index_column("vector")
                .with_index_type(kind)
                .with_options(options.clone());
            assert!(builder.build().await.unwrap().is_empty());
            options.insert("fields.vector.metric".into(), "invalid".into());
            let error = builder
                .with_options(options.clone())
                .build()
                .await
                .unwrap_err();
            assert!(error.to_string().contains("metric"), "{error}");
            if kind == "ivf-flat" {
                options.insert("fields.vector.metric".into(), "l2".into());
                options.insert("ivf-flat.ivf.pq-encoding".into(), "canonical".into());
                let error = builder.with_options(options).build().await.unwrap_err();
                assert!(
                    error.to_string().contains("ivf-flat.ivf.pq-encoding"),
                    "{error}"
                );
            }
        }
    }

    #[tokio::test]
    async fn build_eligibility_uses_table_row_tracking_not_read_optimizations() {
        for (evolution, enabled) in [(false, true), (true, false), (false, false)] {
            let original = empty_table();
            let mut options = original.schema().options().clone();
            options.insert("data-evolution.enabled".into(), evolution.to_string());
            options.insert("global-index.enabled".into(), enabled.to_string());
            let table = with_table_options(&original, options);
            for (kind, column) in [
                ("btree", "id"),
                ("bitmap", "id"),
                ("full-text", "text"),
                ("ivf-flat", "vector"),
                ("ivf-pq", "vector"),
                ("ivf-sq", "vector"),
                ("ivf-rq", "vector"),
                ("diskann", "vector"),
            ] {
                let mut build_options = HashMap::from([(format!("{kind}.dimension"), "2".into())]);
                if kind == "ivf-pq" {
                    build_options.insert("ivf-pq.pq.m".into(), "1".into());
                }
                if ["btree", "bitmap", "full-text"].contains(&kind) {
                    // Procedure options tune index generation, not table identity.
                    build_options.insert("row-tracking.enabled".into(), "false".into());
                    build_options.insert("bucket".into(), "5".into());
                }
                let mut builder = table.new_global_index_build_builder();
                builder
                    .with_index_column(column)
                    .with_index_type(kind)
                    .with_options(build_options);
                assert!(builder.build().await.unwrap().is_empty(), "{kind}");
            }
        }
    }

    #[tokio::test]
    async fn build_options_cannot_enable_row_tracking_or_change_table_bucket() {
        for kind in ["btree", "bitmap", "full-text", "ivf-flat"] {
            for (key, value, error) in [
                ("row-tracking.enabled", "false", "row-tracking.enabled"),
                ("bucket", "4", "unaware-bucket"),
            ] {
                let original = empty_table();
                let mut options = original.schema().options().clone();
                options.insert("data-evolution.enabled".into(), "false".into());
                options.insert(key.into(), value.into());
                let table = with_table_options(&original, options);
                let result = table
                    .new_global_index_build_builder()
                    .with_index_type(kind)
                    .with_index_column(if kind == "ivf-flat" { "vector" } else { "text" })
                    .with_options(HashMap::from([
                        ("row-tracking.enabled".into(), "true".into()),
                        ("bucket".into(), "-1".into()),
                        ("ivf-flat.dimension".into(), "2".into()),
                    ]))
                    .build()
                    .await;
                assert!(
                    result.unwrap_err().to_string().contains(error),
                    "{kind}: {error}"
                );
            }
        }
    }

    #[tokio::test]
    async fn column_validation_precedes_any_index_io() {
        let table = empty_table();
        for kind in ["bitmap", "fm", "full-text", "ivf-flat", "diskann"] {
            let mut builder = table.new_global_index_build_builder();
            builder
                .with_index_columns(&["id", "text"])
                .with_index_type(kind);
            assert!(
                matches!(builder.build().await, Err(Error::Unsupported { message }) if message.contains("multiple index columns"))
            );
        }
        for columns in [vec![], vec![""], vec!["id", "id"]] {
            assert!(table
                .new_global_index_build_builder()
                .with_index_columns(&columns)
                .build()
                .await
                .is_err());
        }
        assert!(matches!(
            table
                .new_global_index_build_builder()
                .with_index_column("missing")
                .build()
                .await,
            Err(Error::ColumnNotExist { .. })
        ));
        assert!(matches!(
            table
                .new_global_index_build_builder()
                .with_index_type("unknown")
                .build()
                .await,
            Err(Error::Unsupported { .. })
        ));
        assert!(!GlobalIndexBuildBuilder::supports_index_type("unknown"));
    }
}

#[cfg(test)]
#[path = "global_index_build_builder/parallel_tests.rs"]
mod parallel_tests;
