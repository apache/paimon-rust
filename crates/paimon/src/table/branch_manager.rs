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

//! Branch manager for reading and managing branch metadata using FileIO.
//!
//! Reference: [org.apache.paimon.utils.BranchManager](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/BranchManager.java)
//! and [org.apache.paimon.utils.FileSystemBranchManager](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/FileSystemBranchManager.java)

use crate::catalog::DEFAULT_MAIN_BRANCH;
use crate::common::number::java_decimal_digit;
use crate::io::FileIO;
use crate::table::{SchemaManager, SnapshotManager, Table, TagManager};
use opendal::raw::get_basename;
use std::collections::HashMap;

/// Table option a reader falls back to when the primary branch has no data.
const SCAN_FALLBACK_BRANCH: &str = "scan.fallback-branch";
/// Table option naming the branch a reader treats as primary.
const SCAN_PRIMARY_BRANCH: &str = "scan.primary-branch";

const BRANCH_DIR: &str = "branch";
const BRANCH_PREFIX: &str = "branch-";

impl Table {
    /// Use the loaded filesystem table as the source for branch operations.
    pub fn filesystem_branch_manager(&self) -> crate::Result<BranchManager> {
        self.schema()
            .core_options()
            .ensure_type_paimon_served(&self.identifier().full_name())?;
        if self.is_format_table() {
            return Err(crate::Error::Unsupported {
                message: "Format tables do not support branches.".into(),
            });
        }
        if self.rest_env().is_some() {
            return Err(crate::Error::Unsupported {
                message: "Manage REST branches through the catalog".into(),
            });
        }
        Ok(BranchManager {
            file_io: self.file_io().clone(),
            table_path: self.location().to_string(),
            source_branch: self.branch().to_string(),
        })
    }

    /// Check both the loaded view and main's current read dependencies before deletion.
    pub async fn drop_branch(&self, name: &str) -> crate::Result<()> {
        let manager = self.filesystem_branch_manager()?;
        BranchManager::validate_existing_branch_name(name)?;
        BranchManager::ensure_branch_deletable(self.schema().options(), name)?;
        // A sibling branch or an older main handle may predate an ALTER on main.
        let main = SchemaManager::new(self.file_io().clone(), self.location().to_owned())
            .latest()
            .await?
            .ok_or_else(|| crate::Error::TableNotExist {
                full_name: self.identifier().full_name(),
            })?;
        BranchManager::ensure_branch_deletable(main.options(), name)?;
        manager.drop_branch(name).await
    }

    /// Create a sibling filesystem branch from the current branch's schema or tag.
    /// Java FileSystemBranchManager uses the source table's metadata managers.
    pub async fn create_branch(
        &self,
        branch_name: &str,
        from_tag: Option<&str>,
    ) -> crate::Result<()> {
        create_branch(self, branch_name, from_tag, false).await
    }
}

/// Java checks an ignored duplicate before validating the name or source tag.
pub async fn create_branch(
    table: &Table,
    branch_name: &str,
    from_tag: Option<&str>,
    ignore_if_exists: bool,
) -> crate::Result<()> {
    let manager = table.filesystem_branch_manager()?;
    if ignore_if_exists && manager.branch_exists(branch_name).await? {
        return Ok(());
    }
    BranchManager::validate_branch_name(branch_name)?;
    if !ignore_if_exists && manager.branch_exists(branch_name).await? {
        return Err(crate::Error::BranchAlreadyExist {
            full_name: table.identifier().full_name(),
            branch_name: branch_name.to_string(),
        });
    }
    match from_tag {
        Some(tag) => {
            if !table.tag_manager().tag_exists(tag).await? {
                return Err(crate::Error::TagNotExist {
                    tag_name: tag.to_string(),
                });
            }
            manager.copy_tag(branch_name, tag).await
        }
        None => manager.copy_latest_schema(branch_name).await,
    }
}

/// Manager for branch directories using unified FileIO.
///
/// Branches are stored as sub-directories at `{table_path}/branch/branch-{name}`.
///
/// Reference: [org.apache.paimon.utils.BranchManager](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/utils/BranchManager.java)
#[derive(Debug, Clone)]
pub struct BranchManager {
    file_io: FileIO,
    table_path: String,
    source_branch: String,
}

impl BranchManager {
    pub fn new(file_io: FileIO, table_path: String) -> Self {
        Self {
            file_io,
            table_path,
            source_branch: DEFAULT_MAIN_BRANCH.to_string(),
        }
    }

    /// Path to the branch directory (e.g. `table_path/branch`).
    pub fn branch_directory(&self) -> String {
        format!("{}/{}", self.table_path, BRANCH_DIR)
    }

    /// Path to the branch sub-directory for the given name (e.g. `branch/branch-my_branch`).
    pub fn branch_path(&self, branch_name: &str) -> String {
        format!(
            "{}/{}{}",
            self.branch_directory(),
            BRANCH_PREFIX,
            branch_name
        )
    }

    /// [`branch_path`](Self::branch_path) in directory form (`branch/branch-my_branch/`).
    ///
    /// OpenDAL trims whitespace from both ends of a path, and a recursive delete
    /// the backend cannot do natively lists by key prefix. The trailing `/` keeps
    /// `prod ` from resolving to `prod`, and `b1` from also matching `b10/`.
    pub(super) fn branch_dir(&self, branch_name: &str) -> String {
        format!("{}/", self.branch_path(branch_name))
    }

    /// Validate a new branch name as Java's BranchManager.validateBranch does.
    pub fn validate_branch_name(branch_name: &str) -> crate::Result<()> {
        Self::validate_name(branch_name, |c| java_decimal_digit(c).is_some())
    }

    /// Older Rust writers rejected only ASCII digits. Keep their branches
    /// addressable for rename, deletion and fast-forward.
    pub fn validate_existing_branch_name(branch_name: &str) -> crate::Result<()> {
        Self::validate_name(branch_name, |c| c.is_ascii_digit())
    }

    fn validate_name(branch_name: &str, is_digit: impl Fn(char) -> bool) -> crate::Result<()> {
        // Enforce the same name contract the catalog/table reader applies
        // (`copy_with_branch` and `$branch_...` resolution): reject blank,
        // `.`/`..`, path separators and control characters. A name accepted here
        // must be openable by a reader; otherwise create/rename/delete would move
        // metadata under a directory the table API can never resolve.
        crate::catalog::validate_branch_name(branch_name)?;
        if branch_name == DEFAULT_MAIN_BRANCH {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Branch name '{}' is the default branch and cannot be used.",
                    DEFAULT_MAIN_BRANCH
                ),
                source: None,
            });
        }
        if branch_name.chars().all(is_digit) {
            return Err(crate::Error::DataInvalid {
                message: format!(
                    "Branch name cannot be pure numeric string but is '{}'.",
                    branch_name
                ),
                source: None,
            });
        }
        Ok(())
    }

    /// Validate branch name and ensure it does not already exist.
    pub async fn validate_branch(&self, branch_name: &str) -> crate::Result<()> {
        Self::validate_branch_name(branch_name)?;
        if self.branch_exists(branch_name).await? {
            return Err(crate::Error::DataInvalid {
                message: format!("Branch name '{}' already exists.", branch_name),
                source: None,
            });
        }
        Ok(())
    }

    /// Check if a branch exists. Invalid names cannot identify a branch.
    pub async fn branch_exists(&self, branch_name: &str) -> crate::Result<bool> {
        if branch_name == DEFAULT_MAIN_BRANCH {
            return self.file_io.exists_dir(&self.table_path).await;
        }
        // Never probe a nested path such as `dev/schema` as a branch.
        // Mutations validate their arguments separately and report the error.
        if crate::catalog::validate_branch_name(branch_name).is_err() {
            return Ok(false);
        }
        self.file_io.exists(&self.branch_dir(branch_name)).await
    }

    /// List all branch names sorted ascending. Returns an empty vector when the
    /// branch directory does not exist.
    pub async fn list_all(&self) -> crate::Result<Vec<String>> {
        let branch_dir = self.branch_directory();
        // OpenDAL's local lister calls normalize_path before appending the
        // directory slash. It turns two distinct branch names, "dev" and
        // "dev ", into "dev". Preserve the directory entries verbatim.
        #[cfg(feature = "storage-fs")]
        if let Ok((op, relative)) = self.file_io.create_static(&branch_dir) {
            if op.info().scheme() == "fs" {
                use opendal::raw::{new_std_io_error, normalize_path};
                let path = std::path::Path::new(&op.info().root()).join(normalize_path(&relative));
                let mut entries = match tokio::fs::read_dir(path).await {
                    Ok(entries) => entries,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                    Err(e) => return Err(new_std_io_error(e).into()),
                };
                let mut names = Vec::new();
                while let Some(entry) = entries.next_entry().await.map_err(new_std_io_error)? {
                    if let Some(name) = entry
                        .file_name()
                        .to_string_lossy()
                        .strip_prefix(BRANCH_PREFIX)
                    {
                        if entry.file_type().await.map_err(new_std_io_error)?.is_dir() {
                            names.push(name.to_string());
                        }
                    }
                }
                names.sort_unstable();
                return Ok(names);
            }
        }
        let statuses = match self.file_io.list_status(&branch_dir).await {
            Ok(s) => s,
            Err(crate::Error::IoUnexpected { ref source, .. })
                if source.kind() == opendal::ErrorKind::NotFound =>
            {
                return Ok(Vec::new());
            }
            Err(e) => return Err(e),
        };
        let mut names: Vec<String> = statuses
            .into_iter()
            .filter(|s| s.is_dir)
            .filter_map(|s| {
                get_basename(&s.path)
                    .strip_suffix("/")
                    .and_then(|base| base.strip_prefix(BRANCH_PREFIX))
                    .map(str::to_string)
            })
            .collect();
        names.sort_unstable();
        Ok(names)
    }

    fn source_schemas(&self) -> SchemaManager {
        let schemas = SchemaManager::new(self.file_io.clone(), self.table_path.clone());
        if self.source_branch == DEFAULT_MAIN_BRANCH {
            schemas
        } else {
            schemas.with_branch(&self.source_branch)
        }
    }

    /// Create a new branch by copying the latest schema to the branch directory.
    pub async fn create_branch(&self, branch_name: &str) -> crate::Result<()> {
        self.validate_branch(branch_name).await?;
        self.copy_latest_schema(branch_name).await
    }

    async fn copy_latest_schema(&self, branch_name: &str) -> crate::Result<()> {
        let schema_manager = self.source_schemas();
        let Some(latest) = schema_manager.latest().await? else {
            return Err(crate::Error::DataInvalid {
                message: format!("No schema found for table '{}'.", self.table_path),
                source: None,
            });
        };
        self.copy_schemas_to_branch(branch_name, latest.id()).await
    }

    /// Create a new branch from a tag by copying the tag, snapshot and schemas.
    pub async fn create_branch_from_tag(
        &self,
        branch_name: &str,
        tag_name: &str,
    ) -> crate::Result<()> {
        self.validate_branch(branch_name).await?;
        self.copy_tag(branch_name, tag_name).await
    }

    async fn copy_tag(&self, branch_name: &str, tag_name: &str) -> crate::Result<()> {
        let tag_manager = TagManager::new(self.file_io.clone(), self.table_path.clone())
            .with_branch(&self.source_branch);
        let Some((snapshot, tag_bytes)) = tag_manager.get_with_bytes(tag_name).await? else {
            return Err(crate::Error::DataInvalid {
                message: format!("Tag '{tag_name}' does not exist."),
                source: None,
            });
        };

        // A retained tag can outlive a snapshot, but its schema must still be readable.
        // Check before writing any files that would make the branch visible.
        self.source_schemas().schema(snapshot.schema_id()).await?;

        // Reopening the source path could copy a concurrent replacement of the tag.
        let tag_dst = tag_manager.with_branch(branch_name).tag_path(tag_name);
        self.file_io
            .new_output(&tag_dst)?
            .write(tag_bytes.clone())
            .await?;

        // Copy the live snapshot, or restore an expired snapshot from the tag.
        let snapshot_manager = SnapshotManager::new(self.file_io.clone(), self.table_path.clone())
            .with_branch(&self.source_branch);
        let snap_src = snapshot_manager.snapshot_path(snapshot.id());
        let snap_dst = snapshot_manager
            .with_branch(branch_name)
            .snapshot_path(snapshot.id());
        if self.file_io.exists(&snap_src).await? {
            self.file_io.copy_file(&snap_src, &snap_dst).await?;
        } else {
            self.file_io
                .new_output(&snap_dst)?
                .write(TagManager::trim_to_snapshot(tag_name, &tag_bytes)?)
                .await?;
        }

        // Copy schemas to branch
        self.copy_schemas_to_branch(branch_name, snapshot.schema_id())
            .await?;

        Ok(())
    }

    /// Drop an existing branch.
    pub async fn drop_branch(&self, branch_name: &str) -> crate::Result<()> {
        Self::validate_existing_branch_name(branch_name)?;
        if !self.branch_exists(branch_name).await? {
            return Err(crate::Error::DataInvalid {
                message: format!("Branch name '{}' doesn't exist.", branch_name),
                source: None,
            });
        }
        // Delete the same directory form that `branch_exists` checked.
        self.file_io
            .delete_dir(&self.branch_dir(branch_name))
            .await?;
        Ok(())
    }

    /// Reject deleting a branch a reader is configured to consult.
    ///
    /// A branch named by `scan.primary-branch` or `scan.fallback-branch` is part
    /// of a table's read path; dropping it would break reads that fall back to
    /// it. Mirrors Java `AbstractFileStoreTable.deleteBranch`, which refuses the
    /// deletion and asks the caller to unset the option first. Callers pass the
    /// table options because these keys live on the schema, not the manager.
    pub fn ensure_branch_deletable(
        options: &HashMap<String, String>,
        branch_name: &str,
    ) -> crate::Result<()> {
        for key in [SCAN_PRIMARY_BRANCH, SCAN_FALLBACK_BRANCH] {
            if options
                .get(key)
                .is_some_and(|configured| configured == branch_name)
            {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Cannot delete branch '{branch_name}' because it is configured as '{key}'. Unset '{key}' first."
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }

    /// Rename an existing branch.
    pub async fn rename_branch(&self, from: &str, to: &str) -> crate::Result<()> {
        if from == DEFAULT_MAIN_BRANCH {
            return Err(crate::Error::DataInvalid {
                message: "Cannot rename the main branch.".to_string(),
                source: None,
            });
        }
        // Validate the source name before touching the filesystem: a malformed
        // logical name like `b1/schema` would otherwise rename a branch's inner
        // directory, not the branch, orphaning its metadata.
        Self::validate_existing_branch_name(from)?;
        if !self.branch_exists(from).await? {
            return Err(crate::Error::DataInvalid {
                message: format!("Branch name '{}' doesn't exist.", from),
                source: None,
            });
        }
        Self::validate_branch_name(to)?;
        if self.branch_exists(to).await? {
            return Err(crate::Error::DataInvalid {
                message: format!("Branch name '{}' already exists.", to),
                source: None,
            });
        }
        let src = self.branch_path(from);
        let dst = self.branch_path(to);
        // OpenDAL rename trims both paths and rejects directory suffixes.
        // Use the directory copy fallback if trimming would select another branch.
        if src.trim_end() == src && dst.trim_end() == dst {
            match self.file_io.rename(&src, &dst).await {
                Err(crate::Error::IoUnexpected { ref source, .. })
                    if source.kind() == opendal::ErrorKind::Unsupported => {}
                result => return result,
            }
        }
        let src_dir = self.branch_dir(from);
        self.copy_dir_recursive(&src_dir, &self.branch_dir(to))
            .await?;
        self.file_io.delete_dir(&src_dir).await
    }

    /// Recursively copy a directory tree from src to dst.
    async fn copy_dir_recursive(&self, src: &str, dst: &str) -> crate::Result<()> {
        use std::collections::VecDeque;

        self.file_io.mkdirs(dst).await?;
        let mut queue = VecDeque::new();
        queue.push_back((src.to_string(), dst.to_string()));

        while let Some((current_src, current_dst)) = queue.pop_front() {
            self.file_io.mkdirs(&current_dst).await?;
            let statuses = self.file_io.list_status(&current_src).await?;
            for status in statuses {
                let name = get_basename(&status.path).trim_end_matches('/');
                let src_path = format!("{}/{}", current_src.trim_end_matches('/'), name);
                let dst_path = format!("{}/{}", current_dst.trim_end_matches('/'), name);
                if status.is_dir {
                    queue.push_back((src_path, dst_path));
                } else {
                    self.file_io.copy_file(&src_path, &dst_path).await?;
                }
            }
        }
        Ok(())
    }

    /// Copy all schemas with id <= schema_id to the branch directory.
    async fn copy_schemas_to_branch(&self, branch_name: &str, schema_id: i64) -> crate::Result<()> {
        let schema_manager = self.source_schemas();
        let ids = schema_manager.list_all_ids().await?;
        let branch_schema_manager =
            SchemaManager::new(self.file_io.clone(), self.table_path.clone())
                .with_branch(branch_name);
        for id in ids {
            if id <= schema_id {
                let src = schema_manager.schema_path(id);
                let dst = branch_schema_manager.schema_path(id);
                self.file_io.copy_file(&src, &dst).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;
    use crate::spec::{CommitKind, Schema, Snapshot, TableSchema};
    use bytes::Bytes;

    fn test_file_io() -> FileIO {
        FileIOBuilder::new("memory").build().unwrap()
    }

    fn test_schema() -> TableSchema {
        let schema = Schema::builder().build().unwrap();
        TableSchema::new(0, &schema)
    }

    fn test_snapshot(id: i64) -> Snapshot {
        Snapshot::builder()
            .version(3)
            .id(id)
            .schema_id(0)
            .base_manifest_list("base-list".to_string())
            .delta_manifest_list("delta-list".to_string())
            .commit_user("test-user".to_string())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(1000 * id as u64)
            .build()
    }

    async fn write_schema(file_io: &FileIO, schema_manager: &SchemaManager, schema: &TableSchema) {
        let path = schema_manager.schema_path(schema.id());
        let json = serde_json::to_string(schema).unwrap();
        let output = file_io.new_output(&path).unwrap();
        output.write(Bytes::from(json)).await.unwrap();
    }

    async fn write_snapshot(
        file_io: &FileIO,
        snapshot_manager: &SnapshotManager,
        snapshot: &Snapshot,
    ) {
        let path = snapshot_manager.snapshot_path(snapshot.id());
        let json = serde_json::to_string(snapshot).unwrap();
        let output = file_io.new_output(&path).unwrap();
        output.write(Bytes::from(json)).await.unwrap();
    }

    async fn write_tag(
        file_io: &FileIO,
        tag_manager: &TagManager,
        name: &str,
        snapshot: &Snapshot,
    ) {
        let path = tag_manager.tag_path(name);
        let json = serde_json::to_string(snapshot).unwrap();
        let output = file_io.new_output(&path).unwrap();
        output.write(Bytes::from(json)).await.unwrap();
    }

    #[tokio::test]
    async fn test_list_all_missing_dir_returns_empty() {
        let file_io = test_file_io();
        let bm = BranchManager::new(file_io, "memory:/test_branch_missing".to_string());
        assert!(bm.list_all().await.unwrap().is_empty());
    }

    #[cfg(all(feature = "storage-fs", not(windows)))]
    #[tokio::test]
    async fn list_local_branches_preserves_trailing_spaces() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_string_lossy().into_owned();
        let io = FileIO::from_path(&path).unwrap().build().unwrap();
        let manager = BranchManager::new(io, path);
        for name in ["dev", "dev "] {
            std::fs::create_dir_all(manager.branch_path(name)).unwrap();
        }
        assert_eq!(manager.list_all().await.unwrap(), vec!["dev", "dev "]);
    }

    #[tokio::test]
    async fn test_list_all_sorted() {
        let file_io = test_file_io();
        let table_path = "memory:/test_branch_sorted".to_string();
        let branch_dir = format!("{table_path}/branch");
        file_io.mkdirs(&branch_dir).await.unwrap();

        for name in ["b", "a", "c"] {
            let path = format!("{branch_dir}/branch-{name}");
            file_io.mkdirs(&path).await.unwrap();
        }

        let bm = BranchManager::new(file_io, table_path);
        assert_eq!(bm.list_all().await.unwrap(), vec!["a", "b", "c"]);
    }

    #[tokio::test]
    async fn test_branch_exists() {
        let file_io = test_file_io();
        let table_path = "memory:/test_branch_exists".to_string();
        let branch_dir = format!("{table_path}/branch");
        file_io.mkdirs(&branch_dir).await.unwrap();
        file_io
            .mkdirs(&format!("{branch_dir}/branch-foo"))
            .await
            .unwrap();
        file_io
            .mkdirs(&format!("{branch_dir}/branch-foo/schema"))
            .await
            .unwrap();

        let bm = BranchManager::new(file_io, table_path);
        assert!(bm.branch_exists("foo").await.unwrap());
        assert!(!bm.branch_exists("bar").await.unwrap());
        assert!(!bm.branch_exists("foo/schema").await.unwrap());
    }

    #[tokio::test]
    async fn test_validate_branch_name_rejects_main() {
        let result = BranchManager::validate_branch_name("main");
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("main"));
    }

    #[test]
    fn test_validate_branch_name_rejects_blank() {
        for name in ["", "  "] {
            let err = BranchManager::validate_branch_name(name).unwrap_err();
            assert!(matches!(err, crate::Error::IdentifierInvalid { .. }));
            assert!(err.to_string().contains("cannot be empty or whitespace"));
        }
    }

    #[test]
    fn test_validate_branch_name_rejects_numeric() {
        for name in ["123", "１２３", "١٢٣", "1２٣"] {
            let err = BranchManager::validate_branch_name(name).unwrap_err();
            assert!(err.to_string().contains("numeric"), "{name}: {err}");
        }
    }

    #[tokio::test]
    async fn test_validate_branch_name_accepts_valid() {
        assert!(BranchManager::validate_branch_name("my_branch").is_ok());
        assert!(BranchManager::validate_branch_name("branch-1").is_ok());
        // Java String.chars() sees a supplementary digit as two UTF-16 surrogates.
        for name in ["dev１２３", "²", "𝟙"] {
            assert!(BranchManager::validate_branch_name(name).is_ok(), "{name}");
        }
    }

    #[tokio::test]
    async fn test_validate_branch_name_rejects_path_separator() {
        // A '/'-bearing rename target creates an unlistable, orphaned branch.
        for name in ["b1/hidden", "a\\b"] {
            let result = BranchManager::validate_branch_name(name);
            assert!(result.is_err(), "'{name}' should be rejected");
            let msg = format!("{}", result.unwrap_err());
            assert!(msg.contains("path separator"), "got: {msg}");
        }
    }

    #[tokio::test]
    async fn test_validate_branch_name_rejects_reader_unopenable_names() {
        // Names the catalog/table reader rejects (`.`, `..`, control chars) must
        // also be rejected here, so a created/renamed branch is always openable
        // via `copy_with_branch` / `$branch_...`.
        for name in [".", "..", "a\u{0007}b", "a\u{001C}b"] {
            assert!(
                BranchManager::validate_branch_name(name).is_err(),
                "{name:?} should be rejected"
            );
        }
    }

    #[tokio::test]
    async fn test_create_branch() {
        let file_io = test_file_io();
        let table_path = "memory:/test_create_branch".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        write_schema(&file_io, &schema_manager, &test_schema()).await;

        let bm = BranchManager::new(file_io.clone(), table_path.clone());
        assert!(bm.branch_exists(DEFAULT_MAIN_BRANCH).await.unwrap());
        assert!(bm.drop_branch(DEFAULT_MAIN_BRANCH).await.is_err());
        bm.create_branch("my_branch").await.unwrap();

        assert!(bm.branch_exists("my_branch").await.unwrap());
        // Verify schema was copied
        let branch_schema_manager = schema_manager.with_branch("my_branch");
        let schemas = branch_schema_manager.list_all().await.unwrap();
        assert_eq!(schemas.len(), 1);
        assert_eq!(schemas[0].id(), 0);
    }

    #[tokio::test]
    async fn test_create_branch_already_exists() {
        let file_io = test_file_io();
        let table_path = "memory:/test_create_branch_exists".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        write_schema(&file_io, &schema_manager, &test_schema()).await;

        let bm = BranchManager::new(file_io, table_path);
        bm.create_branch("my_branch").await.unwrap();
        let result = bm.create_branch("my_branch").await;
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("already exists"));
    }

    #[tokio::test]
    async fn test_create_branch_from_tag() {
        let file_io = test_file_io();
        let table_path = "memory:/test_create_branch_from_tag".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        let snapshot_manager = SnapshotManager::new(file_io.clone(), table_path.clone());
        let tag_manager = TagManager::new(file_io.clone(), table_path.clone());

        write_schema(&file_io, &schema_manager, &test_schema()).await;
        let snap = test_snapshot(1);
        write_snapshot(&file_io, &snapshot_manager, &snap).await;
        write_tag(&file_io, &tag_manager, "v1", &snap).await;

        let bm = BranchManager::new(file_io.clone(), table_path.clone());
        bm.create_branch_from_tag("my_branch", "v1").await.unwrap();

        assert!(bm.branch_exists("my_branch").await.unwrap());

        // Verify snapshot was copied
        let branch_snap_manager = snapshot_manager.with_branch("my_branch");
        let copied = branch_snap_manager.get_snapshot(1).await.unwrap();
        assert_eq!(copied.id(), 1);

        // Verify tag was copied
        let branch_tag_manager = tag_manager.with_branch("my_branch");
        let tag_snap = branch_tag_manager.get("v1").await.unwrap();
        assert!(tag_snap.is_some());

        // Verify schema was copied
        let branch_schema_manager = schema_manager.with_branch("my_branch");
        let schemas = branch_schema_manager.list_all().await.unwrap();
        assert_eq!(schemas.len(), 1);
    }

    #[tokio::test]
    async fn test_drop_branch() {
        let file_io = test_file_io();
        let table_path = "memory:/test_drop_branch".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        write_schema(&file_io, &schema_manager, &test_schema()).await;

        let bm = BranchManager::new(file_io, table_path);
        bm.create_branch("to_drop").await.unwrap();
        assert!(bm.branch_exists("to_drop").await.unwrap());

        bm.drop_branch("to_drop").await.unwrap();
        assert!(!bm.branch_exists("to_drop").await.unwrap());
    }

    #[tokio::test]
    async fn test_drop_branch_deletes_only_the_named_directory() {
        // The memory backend deletes recursively by key prefix, as S3 and OSS do.
        let file_io = test_file_io();
        let table_path = "memory:/test_drop_branch_exact".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        write_schema(&file_io, &schema_manager, &test_schema()).await;

        let bm = BranchManager::new(file_io, table_path);
        for name in ["b1", "b10", "prod", "prod "] {
            bm.create_branch(name).await.unwrap();
        }
        bm.drop_branch("b1").await.unwrap();
        bm.drop_branch("prod ").await.unwrap();

        assert_eq!(bm.list_all().await.unwrap(), vec!["b10", "prod"]);
    }

    #[tokio::test]
    async fn test_drop_nonexistent_branch() {
        let file_io = test_file_io();
        let bm = BranchManager::new(file_io, "memory:/test_drop_none".to_string());
        let result = bm.drop_branch("nonexistent").await;
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("doesn't exist"));
    }

    #[test]
    fn test_ensure_branch_deletable_rejects_scan_branches() {
        for key in ["scan.primary-branch", "scan.fallback-branch"] {
            let mut options = HashMap::new();
            options.insert(key.to_string(), "prod".to_string());

            // The branch the option points at is part of a read path.
            let err = BranchManager::ensure_branch_deletable(&options, "prod").unwrap_err();
            let msg = format!("{err}");
            assert!(msg.contains("prod"), "{msg}");
            assert!(msg.contains(key), "{msg}");

            // A different branch is unaffected even while the option is set,
            // so the guard keys on the configured value, not its mere presence.
            BranchManager::ensure_branch_deletable(&options, "feature").unwrap();
        }
    }

    #[test]
    fn test_ensure_branch_deletable_without_scan_options() {
        let options = HashMap::new();
        BranchManager::ensure_branch_deletable(&options, "any").unwrap();
    }

    #[tokio::test]
    async fn test_rename_branch() {
        let file_io = test_file_io();
        let table_path = "memory:/test_rename_branch".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        write_schema(&file_io, &schema_manager, &test_schema()).await;

        let bm = BranchManager::new(file_io, table_path);
        bm.create_branch("old_branch").await.unwrap();
        assert!(bm.branch_exists("old_branch").await.unwrap());

        bm.rename_branch("old_branch", "new_branch").await.unwrap();
        assert!(!bm.branch_exists("old_branch").await.unwrap());
        assert!(bm.branch_exists("new_branch").await.unwrap());

        let branches = bm.list_all().await.unwrap();
        assert!(branches.contains(&"new_branch".to_string()));
        assert!(!branches.contains(&"old_branch".to_string()));
    }

    #[tokio::test]
    async fn rename_preserves_distinct_branch_names_with_trailing_spaces() {
        async fn check(io: FileIO, path: String) {
            let schemas = SchemaManager::new(io.clone(), path.clone());
            write_schema(&io, &schemas, &test_schema()).await;
            let manager = BranchManager::new(io, path);
            for name in ["dev", "dev "] {
                manager.create_branch(name).await.unwrap();
            }
            manager.rename_branch("dev ", "renamed ").await.unwrap();
            assert_eq!(manager.list_all().await.unwrap(), ["dev", "renamed "]);
            for name in ["dev", "renamed "] {
                assert!(schemas.with_branch(name).latest().await.unwrap().is_some());
            }
        }
        check(test_file_io(), "memory:/rename_spaces".into()).await;
        #[cfg(all(feature = "storage-fs", not(windows)))]
        {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().to_string_lossy().into_owned();
            check(FileIO::from_path(&path).unwrap().build().unwrap(), path).await;
        }
    }

    #[tokio::test]
    async fn test_rename_nonexistent_branch() {
        let file_io = test_file_io();
        let bm = BranchManager::new(file_io, "memory:/test_rename_none".to_string());
        let result = bm.rename_branch("nonexistent", "new_name").await;
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("doesn't exist"));
    }

    #[tokio::test]
    async fn test_rename_to_existing_branch() {
        let file_io = test_file_io();
        let table_path = "memory:/test_rename_to_existing".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        write_schema(&file_io, &schema_manager, &test_schema()).await;

        let bm = BranchManager::new(file_io, table_path);
        bm.create_branch("branch1").await.unwrap();
        bm.create_branch("branch2").await.unwrap();

        let result = bm.rename_branch("branch1", "branch2").await;
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("already exists"));
    }

    #[tokio::test]
    async fn test_rename_main_branch_should_fail() {
        let file_io = test_file_io();
        let bm = BranchManager::new(file_io, "memory:/test_rename_main".to_string());
        let result = bm.rename_branch("main", "new_name").await;
        assert!(result.is_err());
        let msg = format!("{}", result.unwrap_err());
        assert!(msg.contains("Cannot rename the main branch"));
    }

    #[tokio::test]
    async fn test_rename_branch_multiple_times() {
        let file_io = test_file_io();
        let table_path = "memory:/test_rename_multi".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        write_schema(&file_io, &schema_manager, &test_schema()).await;

        let bm = BranchManager::new(file_io, table_path);
        bm.create_branch("branch1").await.unwrap();
        bm.rename_branch("branch1", "branch2").await.unwrap();
        bm.rename_branch("branch2", "branch3").await.unwrap();

        assert!(!bm.branch_exists("branch1").await.unwrap());
        assert!(!bm.branch_exists("branch2").await.unwrap());
        assert!(bm.branch_exists("branch3").await.unwrap());
    }

    #[tokio::test]
    async fn test_rename_branch_fallback_deletes_only_the_source_directory() {
        // The memory backend has no native rename, so this takes the copy and
        // recursive delete fallback that S3 and OSS take.
        let file_io = test_file_io();
        let table_path = "memory:/test_rename_fallback_exact".to_string();
        let schema_manager = SchemaManager::new(file_io.clone(), table_path.clone());
        write_schema(&file_io, &schema_manager, &test_schema()).await;

        let bm = BranchManager::new(file_io, table_path);
        bm.create_branch("b1").await.unwrap();
        bm.create_branch("b10").await.unwrap();
        bm.rename_branch("b1", "renamed").await.unwrap();

        assert_eq!(bm.list_all().await.unwrap(), vec!["b10", "renamed"]);
    }
}
