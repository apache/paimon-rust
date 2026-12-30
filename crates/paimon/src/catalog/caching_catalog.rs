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

//! Catalog wrapper sharing the tag cache with the tables it loads.

use super::*;
use crate::common::Options;
use crate::table::TagCache;
use std::sync::Arc;

/// A catalog wrapper sharing cached tag lookups across native table reads.
/// Direct catalog lookups are delegated without caching.
///
/// Enabled by default, matching Java CatalogOptions (`cache-enabled`).
/// Entries expire after access or write, so hot tags cannot hide external
/// changes indefinitely. Catalog
/// mutations and explicit invalidation discard in-flight entries as well.
/// Query authorization is never cached. Instances do not share credentials or
/// entries with other catalogs.
pub struct CachingCatalog {
    wrapped: Arc<dyn Catalog>,
    tags: Arc<TagCache>,
}

impl CachingCatalog {
    /// Wrap a catalog when enabled, otherwise return it unchanged.
    pub fn wrap(wrapped: Arc<dyn Catalog>, options: &Options) -> Result<Arc<dyn Catalog>> {
        Ok(match TagCache::from_options(options)? {
            Some(tags) => Arc::new(Self { wrapped, tags }),
            None => wrapped,
        })
    }

    /// Discard cached tags, including entries being loaded concurrently.
    pub fn invalidate_all(&self) {
        self.tags.invalidate_all();
    }
}

#[async_trait]
impl Catalog for CachingCatalog {
    fn invalidate_table(&self, identifier: &Identifier) {
        self.invalidate_all();
        self.wrapped.invalidate_table(identifier);
    }

    fn as_any(&self) -> Option<&dyn std::any::Any> {
        self.wrapped.as_any()
    }

    async fn list_databases(&self) -> Result<Vec<String>> {
        self.wrapped.list_databases().await
    }

    async fn create_database(
        &self,
        name: &str,
        ignore_if_exists: bool,
        properties: HashMap<String, String>,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_database(name, ignore_if_exists, properties)
            .await
    }

    async fn get_database(&self, name: &str) -> Result<Database> {
        self.wrapped.get_database(name).await
    }

    async fn drop_database(
        &self,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .drop_database(name, ignore_if_not_exists, cascade)
            .await
    }

    async fn get_table(&self, identifier: &Identifier) -> Result<Table> {
        Ok(self
            .wrapped
            .get_table(identifier)
            .await?
            .with_tag_cache(Some(self.tags.clone())))
    }

    #[cfg(feature = "internal-api")]
    async fn table_from_rest_metadata(
        &self,
        metadata: crate::table::RestTableMetadata,
        token: Option<super::RESTToken>,
    ) -> Result<Table> {
        self.wrapped
            .table_from_rest_metadata(metadata, token)
            .await
            .map(|table| table.with_tag_cache(Some(self.tags.clone())))
    }

    async fn load_table(&self, identifier: &Identifier) -> Result<LoadedTable> {
        let loaded = self.wrapped.load_table(identifier).await?;
        Ok(match loaded {
            LoadedTable::Paimon(table) => {
                LoadedTable::Paimon(Box::new((*table).with_tag_cache(Some(self.tags.clone()))))
            }
            other => other,
        })
    }

    async fn list_tables(&self, database_name: &str) -> Result<Vec<String>> {
        self.wrapped.list_tables(database_name).await
    }

    async fn create_table(
        &self,
        identifier: &Identifier,
        creation: Schema,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_table(identifier, creation, ignore_if_exists)
            .await
    }

    async fn drop_table(&self, identifier: &Identifier, ignore_if_not_exists: bool) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .drop_table(identifier, ignore_if_not_exists)
            .await
    }

    async fn rename_table(
        &self,
        from: &Identifier,
        to: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .rename_table(from, to, ignore_if_not_exists)
            .await
    }

    async fn alter_table(
        &self,
        identifier: &Identifier,
        changes: Vec<SchemaChange>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .alter_table(identifier, changes, ignore_if_not_exists)
            .await
    }

    async fn create_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_tag(identifier, tag_name, snapshot_id, ignore_if_exists)
            .await
    }

    async fn create_tag_with_retention(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        snapshot_id: Option<i64>,
        time_retained: Option<&str>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_tag_with_retention(
                identifier,
                tag_name,
                snapshot_id,
                time_retained,
                ignore_if_exists,
            )
            .await
    }

    async fn get_tag(&self, identifier: &Identifier, tag_name: &str) -> Result<GetTagResponse> {
        // A direct catalog lookup has no bound table identity. Preserve the
        // delegate's lightweight path and typed errors; only table-bound native
        // reads use the UUID-scoped cache.
        self.wrapped.get_tag(identifier, tag_name).await
    }

    async fn delete_tag(
        &self,
        identifier: &Identifier,
        tag_name: &str,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .delete_tag(identifier, tag_name, ignore_if_not_exists)
            .await
    }

    async fn load_snapshot(
        &self,
        identifier: &Identifier,
    ) -> Result<Option<crate::api::TableSnapshot>> {
        self.wrapped.load_snapshot(identifier).await
    }

    async fn rollback_to(
        &self,
        identifier: &Identifier,
        instant: &crate::table::Instant,
        from_snapshot: Option<i64>,
        table_uuid: Option<&str>,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .rollback_to(identifier, instant, from_snapshot, table_uuid)
            .await
    }

    async fn list_tags_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<i32>,
        page_token: Option<&str>,
        tag_name_prefix: Option<&str>,
    ) -> Result<PagedList<String>> {
        self.wrapped
            .list_tags_paged(identifier, max_results, page_token, tag_name_prefix)
            .await
    }

    async fn create_branch(
        &self,
        identifier: &Identifier,
        branch_name: &str,
        from_tag: Option<&str>,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_branch(identifier, branch_name, from_tag)
            .await
    }

    async fn drop_branch(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped.drop_branch(identifier, branch_name).await
    }

    async fn fast_forward(&self, identifier: &Identifier, branch_name: &str) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped.fast_forward(identifier, branch_name).await
    }

    async fn list_branches(&self, identifier: &Identifier) -> Result<Vec<String>> {
        self.wrapped.list_branches(identifier).await
    }

    async fn create_view(
        &self,
        identifier: &Identifier,
        schema: ViewSchema,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_view(identifier, schema, ignore_if_exists)
            .await
    }

    async fn alter_view(
        &self,
        identifier: &Identifier,
        changes: Vec<ViewChange>,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .alter_view(identifier, changes, ignore_if_not_exists)
            .await
    }

    async fn rename_view(
        &self,
        source: &Identifier,
        destination: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .rename_view(source, destination, ignore_if_not_exists)
            .await
    }

    async fn drop_view(&self, identifier: &Identifier, ignore_if_not_exists: bool) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .drop_view(identifier, ignore_if_not_exists)
            .await
    }

    async fn list_views(&self, database_name: &str) -> Result<Vec<String>> {
        self.wrapped.list_views(database_name).await
    }

    async fn get_view(&self, identifier: &Identifier) -> Result<View> {
        self.wrapped.get_view(identifier).await
    }

    async fn create_function(&self, function: &Function, ignore_if_exists: bool) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_function(function, ignore_if_exists)
            .await
    }

    async fn drop_function(
        &self,
        identifier: &Identifier,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .drop_function(identifier, ignore_if_not_exists)
            .await
    }

    async fn list_functions(&self, database_name: &str) -> Result<Vec<String>> {
        self.wrapped.list_functions(database_name).await
    }

    async fn get_function(&self, identifier: &Identifier) -> Result<Function> {
        self.wrapped.get_function(identifier).await
    }

    async fn create_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_partitions(identifier, partition_specs, ignore_if_exists)
            .await
    }

    async fn create_partitions_with_statistics(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
        ignore_if_exists: bool,
        statistics: Option<Vec<crate::spec::PartitionStatistics>>,
        replace_statistics: bool,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .create_partitions_with_statistics(
                identifier,
                partition_specs,
                ignore_if_exists,
                statistics,
                replace_statistics,
            )
            .await
    }

    async fn drop_partitions(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<()> {
        let _invalidate = self.tags.invalidate_on_drop();
        self.wrapped
            .drop_partitions(identifier, partition_specs)
            .await
    }

    async fn list_partitions_by_names(
        &self,
        identifier: &Identifier,
        partition_specs: Vec<HashMap<String, String>>,
    ) -> Result<Vec<Partition>> {
        self.wrapped
            .list_partitions_by_names(identifier, partition_specs)
            .await
    }

    async fn list_partitions(&self, identifier: &Identifier) -> Result<Vec<Partition>> {
        self.wrapped.list_partitions(identifier).await
    }

    async fn list_partitions_paged(
        &self,
        identifier: &Identifier,
        max_results: Option<u32>,
        page_token: Option<&str>,
    ) -> Result<PagedList<Partition>> {
        self.wrapped
            .list_partitions_paged(identifier, max_results, page_token)
            .await
    }
}
