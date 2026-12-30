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

//! REST API resource paths.

use crate::common::{CatalogOptions, Options};

use super::rest_util::RESTUtil;

/// Resource paths for REST API endpoints.
#[derive(Clone)]
pub struct ResourcePaths {
    base_path: String,
    semantic_view_base: Option<String>,
}

impl ResourcePaths {
    const V1: &'static str = "v1";
    const DATABASES: &'static str = "databases";
    const TABLES: &'static str = "tables";
    const TABLE_DETAILS: &'static str = "table-details";
    const PARTITIONS: &'static str = "partitions";
    const TAGS: &'static str = "tags";
    const VIEWS: &'static str = "views";
    const FUNCTIONS: &'static str = "functions";
    const PERMISSIONS: &'static str = "permissions";
    const POLICIES: &'static str = "policies";

    /// Create a new ResourcePaths with the given prefix.
    pub fn new(prefix: &str) -> Self {
        // Existing Rust clients and servers both strip slashes around the prefix.
        // Keep their routes stable when only one side has been upgraded.
        let legacy_prefix = prefix.trim_matches('/');
        let base_path = if prefix.is_empty() {
            format!("/{}", Self::V1)
        } else {
            format!("/{}/{}", Self::V1, RESTUtil::encode_string(legacy_prefix))
        };
        // Semantic views use the entire server-supplied prefix as one opaque segment.
        let semantic_view_base = (legacy_prefix != prefix || matches!(prefix, "." | ".."))
            .then(|| format!("/{}/{}", Self::V1, Self::semantic_segment(prefix)));
        Self {
            base_path,
            semantic_view_base,
        }
    }

    /// Create ResourcePaths from catalog options.
    pub fn for_catalog_properties(options: &Options) -> Self {
        let prefix = options
            .get(CatalogOptions::PREFIX)
            .map(|s| s.as_str())
            .unwrap_or("");
        Self::new(prefix)
    }

    /// Get the base path.
    pub fn base_path(&self) -> &str {
        &self.base_path
    }

    /// Get the config endpoint path.
    pub fn config() -> String {
        format!("/{}/config", Self::V1)
    }

    /// Get the databases endpoint path.
    pub fn databases(&self) -> String {
        format!("{}/{}", self.base_path, Self::DATABASES)
    }

    /// Get a specific database endpoint path.
    pub fn database(&self, name: &str) -> String {
        format!(
            "{}/{}/{}",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(name)
        )
    }

    /// Model collection scoped to a database.
    pub fn models(&self, database: &str) -> String {
        format!("{}/models", self.database(database))
    }

    /// A single model name is one path segment.
    pub fn model(&self, database: &str, name: &str) -> String {
        format!(
            "{}/{}",
            self.models(database),
            RESTUtil::encode_string(name)
        )
    }

    /// Get the tables endpoint path.
    pub fn tables(&self, database_name: Option<&str>) -> String {
        if let Some(db_name) = database_name {
            format!(
                "{}/{}/{}/{}",
                self.base_path,
                Self::DATABASES,
                RESTUtil::encode_string(db_name),
                Self::TABLES
            )
        } else {
            format!("{}/{}", self.base_path, Self::TABLES)
        }
    }

    /// Get a specific table endpoint path.
    pub fn table(&self, database_name: &str, table_name: &str) -> String {
        format!(
            "{}/{}/{}/{}/{}",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(database_name),
            Self::TABLES,
            RESTUtil::encode_string(table_name)
        )
    }

    /// Resolve a table by its catalog UUID.
    pub fn table_by_id(&self, id: &str) -> String {
        format!(
            "{}/id/{}",
            self.tables(None),
            RESTUtil::encode_string(id).replace("%7E", "~")
        )
    }

    /// Get the latest table snapshot endpoint path, including an optional branch suffix.
    pub fn table_snapshot(&self, database_name: &str, table_name: &str) -> String {
        format!("{}/snapshot", self.table(database_name, table_name))
    }

    /// Get the branch collection for a table.
    pub fn branches(&self, database_name: &str, table_name: &str) -> String {
        format!("{}/branches", self.table(database_name, table_name))
    }

    /// Get one branch, encoding its name as a single path component.
    pub fn branch(&self, database_name: &str, table_name: &str, branch_name: &str) -> String {
        format!(
            "{}/{}",
            self.branches(database_name, table_name),
            RESTUtil::encode_string(branch_name)
        )
    }

    /// Get the fast-forward endpoint for a branch.
    pub fn forward_branch(
        &self,
        database_name: &str,
        table_name: &str,
        branch_name: &str,
    ) -> String {
        format!(
            "{}/forward",
            self.branch(database_name, table_name, branch_name)
        )
    }

    /// Preserve dot-only names in every semantic-view path segment, including the prefix.
    pub fn semantic_views(&self, database: &str) -> String {
        let base = self
            .semantic_view_base
            .as_deref()
            .unwrap_or(&self.base_path);
        format!(
            "{base}/databases/{}/semantic-views",
            Self::semantic_segment(database)
        )
    }

    /// A semantic view has its own endpoint, independent of persistent SQL views.
    pub fn semantic_view(&self, database: &str, name: &str) -> String {
        format!(
            "{}/{}",
            self.semantic_views(database),
            Self::semantic_segment(name)
        )
    }

    fn semantic_segment(value: &str) -> String {
        match value {
            "." | ".." => value.replace('.', "%2E"),
            _ => RESTUtil::encode_string(value),
        }
    }

    /// Get the views endpoint path for a database.
    pub fn views(&self, database_name: &str) -> String {
        format!(
            "{}/{}/{}/{}",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(database_name),
            Self::VIEWS
        )
    }

    /// Get a specific view endpoint path.
    pub fn view(&self, database_name: &str, view_name: &str) -> String {
        format!(
            "{}/{}",
            self.views(database_name),
            RESTUtil::encode_string(view_name)
        )
    }

    /// Rename a persistent view across databases.
    pub fn rename_view(&self) -> String {
        format!("{}/{}/rename", self.base_path, Self::VIEWS)
    }

    /// List functions across databases.
    pub fn global_functions(&self) -> String {
        format!("{}/{}", self.base_path, Self::FUNCTIONS)
    }

    /// List function definitions in one database.
    pub fn function_details(&self, database_name: &str) -> String {
        format!("{}/function-details", self.database(database_name))
    }

    /// Get the functions endpoint path for a database.
    pub fn functions(&self, database_name: &str) -> String {
        format!(
            "{}/{}/{}/{}",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(database_name),
            Self::FUNCTIONS
        )
    }

    /// Get a specific function endpoint path.
    pub fn function(&self, database_name: &str, function_name: &str) -> String {
        format!(
            "{}/{}",
            self.functions(database_name),
            RESTUtil::encode_string(function_name)
        )
    }

    /// Get the auth-table-query endpoint path (`.../tables/{table}/auth`).
    pub fn auth_table(&self, database_name: &str, table_name: &str) -> String {
        format!("{}/auth", self.table(database_name, table_name))
    }

    /// Get the table details endpoint path.
    pub fn table_details(&self, database_name: &str) -> String {
        format!(
            "{}/{}/{}/{}",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(database_name),
            Self::TABLE_DETAILS
        )
    }

    /// Get the table token endpoint path.
    pub fn table_token(&self, database_name: &str, table_name: &str) -> String {
        format!(
            "{}/{}/{}/{}/{}/token",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(database_name),
            Self::TABLES,
            RESTUtil::encode_string(table_name)
        )
    }

    /// Get the rename table endpoint path.
    pub fn rename_table(&self) -> String {
        format!("{}/{}/rename", self.base_path, Self::TABLES)
    }

    /// Get the commit table endpoint path.
    pub fn commit_table(&self, database_name: &str, table_name: &str) -> String {
        format!(
            "{}/{}/{}/{}/{}/commit",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(database_name),
            Self::TABLES,
            RESTUtil::encode_string(table_name)
        )
    }

    /// Get the rollback endpoint path for a table.
    pub fn rollback(&self, database_name: &str, table_name: &str) -> String {
        format!(
            "{}/{}/{}/{}/{}/rollback",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(database_name),
            Self::TABLES,
            RESTUtil::encode_string(table_name)
        )
    }

    /// Get the tags endpoint path for a table.
    pub fn tags(&self, database_name: &str, table_name: &str) -> String {
        format!("{}/{}", self.table(database_name, table_name), Self::TAGS)
    }

    /// Get the endpoint path for a table tag.
    pub fn tag(&self, database_name: &str, table_name: &str, tag_name: &str) -> String {
        format!(
            "{}/{}",
            self.tags(database_name, table_name),
            RESTUtil::encode_string(tag_name)
        )
    }

    /// Get the partitions endpoint path for a table.
    pub fn partitions(&self, database_name: &str, table_name: &str) -> String {
        format!(
            "{}/{}/{}/{}/{}/{}",
            self.base_path,
            Self::DATABASES,
            RESTUtil::encode_string(database_name),
            Self::TABLES,
            RESTUtil::encode_string(table_name),
            Self::PARTITIONS
        )
    }

    /// Get the endpoint path for dropping table partitions.
    pub fn drop_partitions(&self, database_name: &str, table_name: &str) -> String {
        format!("{}/drop", self.partitions(database_name, table_name))
    }

    /// Get the endpoint path for looking up table partitions by their specs.
    pub fn list_partitions_by_names(&self, database_name: &str, table_name: &str) -> String {
        format!(
            "{}/list-by-names",
            self.partitions(database_name, table_name)
        )
    }

    /// Get the endpoint path for listing table partitions matching a predicate.
    pub fn list_partitions_by_filter(&self, database_name: &str, table_name: &str) -> String {
        format!(
            "{}/list-by-filter",
            self.partitions(database_name, table_name)
        )
    }

    /// Get the permission collection of the catalog (`{base}/permissions`).
    pub fn permissions(&self) -> String {
        format!("{}/{}", self.base_path, Self::PERMISSIONS)
    }

    /// Get the action endpoint that grants or replaces one permission assignment.
    pub fn grant_permission(&self) -> String {
        format!("{}/grant", self.permissions())
    }

    /// Get the action endpoint that revokes one permission assignment.
    pub fn revoke_permission(&self) -> String {
        format!("{}/revoke", self.permissions())
    }

    /// Get the policy collection nested below its table (`.../tables/{table}/policies`).
    pub fn policies(&self, database_name: &str, table_name: &str) -> String {
        format!(
            "{}/{}",
            self.table(database_name, table_name),
            Self::POLICIES
        )
    }

    /// Get the action endpoint that drops one policy from its table.
    pub fn drop_policy(&self, database_name: &str, table_name: &str) -> String {
        format!("{}/drop", self.policies(database_name, table_name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resource_paths_basic() {
        let paths = ResourcePaths::new("");
        assert_eq!(paths.databases(), "/v1/databases");
        assert_eq!(paths.tables(None), "/v1/tables");
    }

    #[test]
    fn test_resource_paths_with_prefix() {
        let paths = ResourcePaths::new("my-catalog");
        assert_eq!(paths.databases(), "/v1/my-catalog/databases");
        assert_eq!(
            paths.database("test-db"),
            "/v1/my-catalog/databases/test-db"
        );
    }

    #[test]
    fn test_legacy_and_semantic_view_prefixes() {
        for (prefix, legacy, semantic) in [
            ("", "/v1", "/v1"),
            ("tenant", "/v1/tenant", "/v1/tenant"),
            ("catalog/id", "/v1/catalog%2Fid", "/v1/catalog%2Fid"),
            ("/tenant/", "/v1/tenant", "/v1/%2Ftenant%2F"),
            ("//a/b/", "/v1/a%2Fb", "/v1/%2F%2Fa%2Fb%2F"),
            ("/", "/v1/", "/v1/%2F"),
            (".", "/v1/.", "/v1/%2E"),
            ("..", "/v1/..", "/v1/%2E%2E"),
        ] {
            let paths = ResourcePaths::new(prefix);
            assert_eq!(paths.databases(), format!("{legacy}/databases"));
            assert_eq!(
                paths.table("db", "t"),
                format!("{legacy}/databases/db/tables/t")
            );
            assert_eq!(
                paths.semantic_view("db", "v"),
                format!("{semantic}/databases/db/semantic-views/v")
            );
        }
    }

    #[test]
    fn test_resource_paths_encodes_prefix() {
        assert_eq!(
            ResourcePaths::new("clg=paimon").databases(),
            "/v1/clg%3Dpaimon/databases"
        );
        assert_eq!(
            ResourcePaths::new("clg&paimon").databases(),
            "/v1/clg%26paimon/databases"
        );
    }

    #[test]
    fn test_resource_paths_table() {
        let paths = ResourcePaths::new("");
        let table_path = paths.table("my-db", "my-table");
        assert!(table_path.contains("my-db"));
        assert!(table_path.contains("my-table"));
    }

    #[test]
    fn test_auth_table_path_encodes_names() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(
            paths.auth_table("analytics db", "user events"),
            "/v1/catalog/databases/analytics+db/tables/user+events/auth"
        );
    }

    #[test]
    fn test_tag_paths_encode_names() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(
            paths.tags("analytics db", "events/table"),
            "/v1/catalog/databases/analytics+db/tables/events%2Ftable/tags"
        );
        assert_eq!(
            paths.tag("analytics db", "events/table", "release/1"),
            "/v1/catalog/databases/analytics+db/tables/events%2Ftable/tags/release%2F1"
        );
    }

    #[test]
    fn test_config_path() {
        assert_eq!(ResourcePaths::config(), "/v1/config");
    }

    #[test]
    fn test_views_path_encodes_database() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(
            paths.views("analytics db"),
            "/v1/catalog/databases/analytics+db/views"
        );
    }

    #[test]
    fn test_view_path_encodes_object_name() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(
            paths.view("analytics", "active ids"),
            "/v1/catalog/databases/analytics/views/active+ids"
        );
    }

    #[test]
    fn test_functions_path_encodes_database() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(
            paths.functions("analytics db"),
            "/v1/catalog/databases/analytics+db/functions"
        );
    }

    #[test]
    fn test_function_path_encodes_object_name() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(
            paths.function("analytics", "rectangle area"),
            "/v1/catalog/databases/analytics/functions/rectangle+area"
        );
    }

    #[test]
    fn test_drop_partitions_path_encodes_names() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(
            paths.drop_partitions("analytics db", "user events"),
            "/v1/catalog/databases/analytics+db/tables/user+events/partitions/drop"
        );
    }

    #[test]
    fn test_permission_paths_hang_off_the_catalog_prefix() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(paths.permissions(), "/v1/catalog/permissions");
        assert_eq!(paths.grant_permission(), "/v1/catalog/permissions/grant");
        assert_eq!(paths.revoke_permission(), "/v1/catalog/permissions/revoke");
    }

    #[test]
    fn test_policy_paths_nest_under_the_table_and_encode_names() {
        let paths = ResourcePaths::new("catalog");
        assert_eq!(
            paths.policies("sales db", "orders/all"),
            "/v1/catalog/databases/sales+db/tables/orders%2Fall/policies"
        );
        assert_eq!(
            paths.drop_policy("sales db", "orders/all"),
            "/v1/catalog/databases/sales+db/tables/orders%2Fall/policies/drop"
        );
    }
}
