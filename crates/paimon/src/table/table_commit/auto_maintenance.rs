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

use super::*;
use crate::table::compact::{CompactBuckets, CompactPlan};
use sha2::{Digest, Sha256};

/// Only automatic rounds own their unpublished files and can replace the plan.
/// Keep the original baseline for validation and advance the checked interval
/// only after inspecting every intervening COMPACT and OVERWRITE.
pub(super) struct AutomaticCompaction {
    results: Vec<crate::table::CompactResult>,
    checked_through: i64,
    overwrite: bool,
}

impl AutomaticCompaction {
    /// Return the buckets to replan only when another compactor retired an
    /// input. Unrelated changes continue through the usual commit validation.
    pub(super) async fn check_inputs(
        &mut self,
        commit: &TableCommit,
        entries: &[ManifestEntry],
        latest: &Snapshot,
        publication_uncertain: bool,
    ) -> Result<Option<CompactBuckets>> {
        if latest.id() < self.checked_through {
            return Err(crate::Error::DataInvalid {
                message: "Table rolled back after compaction was planned".into(),
                source: None,
            });
        }
        if latest.id() == self.checked_through {
            return Ok(None);
        }
        let deletes = entries.iter().filter(|e| *e.kind() == FileKind::Delete);
        let inputs = deletes
            .clone()
            .map(commit_file_identifier)
            .collect::<HashSet<_>>();
        let buckets = deletes
            .clone()
            .map(|e| (physical_partition(e.partition()), e.bucket()))
            .collect::<HashSet<_>>();
        let pk_dv =
            commit.deletion_vectors_enabled && !commit.table.schema().primary_keys().is_empty();
        let mut replaced = false;
        for id in self.checked_through + 1..=latest.id() {
            let loaded;
            let snapshot = if id == latest.id() {
                latest
            } else {
                loaded = commit.snapshot_manager.get_snapshot(id).await?;
                &loaded
            };
            if !matches!(
                snapshot.commit_kind(),
                CommitKind::COMPACT | CommitKind::OVERWRITE
            ) {
                continue;
            }
            let changes = commit.read_delta_entries(None, snapshot).await?;
            // Java SnapshotConflictChecker protects the entire bucket for PK
            // deletion vectors. Overwrite changelog suppression also belongs
            // to its originating write, even when the latest head is an append.
            if pk_dv || self.overwrite || snapshot.commit_kind() == &CommitKind::OVERWRITE {
                if changes
                    .iter()
                    .any(|e| buckets.contains(&(physical_partition(e.partition()), e.bucket())))
                    || (pk_dv && commit.bucket_indexes_changed(snapshot, &buckets).await?)
                {
                    if !publication_uncertain {
                        let _ = commit.abort_compact(&self.results).await;
                    }
                    return Err(crate::Error::DataInvalid {
                        message: format!(
                            "Concurrent compaction conflict: {} snapshot {} by user {} modified the same partition and bucket. Reload the bucket and recompute compaction.",
                            snapshot.commit_kind(), id, snapshot.commit_user()
                        ),
                        source: None,
                    });
                }
            } else if changes.iter().any(|e| {
                *e.kind() == FileKind::Delete && inputs.contains(&commit_file_identifier(e))
            }) {
                replaced = true;
            }
        }
        self.checked_through = latest.id();
        if !replaced || publication_uncertain {
            return Ok(None);
        }
        commit.abort_compact(&self.results).await?;
        Ok(Some(
            deletes
                .map(|e| (e.partition().to_vec(), e.bucket(), e.total_buckets()))
                .collect(),
        ))
    }
}

fn physical_partition(partition: &[u8]) -> &[u8] {
    if is_empty_partition(partition) {
        &[]
    } else {
        partition
    }
}

impl TableCommit {
    // Java CommitScanner compares both sides to catch index-only DV removals.
    async fn bucket_indexes_changed(
        &self,
        snapshot: &Snapshot,
        buckets: &HashSet<(&[u8], i32)>,
    ) -> Result<bool> {
        let previous = self
            .snapshot_manager
            .get_snapshot(snapshot.id() - 1)
            .await?;
        if previous.index_manifest() == snapshot.index_manifest() {
            return Ok(false);
        }
        let read = |snapshot: &Snapshot| {
            let path = snapshot
                .index_manifest()
                .map(|name| self.snapshot_manager.manifest_path(name));
            async move {
                let Some(path) = path else {
                    return Ok::<_, crate::Error>(Vec::new());
                };
                let mut entries = IndexManifest::read(self.table.file_io(), &path).await?;
                entries.retain(|e| buckets.contains(&(physical_partition(&e.partition), e.bucket)));
                entries
                    .sort_unstable_by(|a, b| a.index_file.file_name.cmp(&b.index_file.file_name));
                Ok(entries)
            }
        };
        Ok(read(&previous).await? != read(snapshot).await?)
    }

    pub(super) fn auto_compaction_enabled(&self, has_new_files: bool) -> Result<bool> {
        if self.table.schema().core_options().write_only()? || !has_new_files {
            return Ok(false);
        }
        // Modes outside the compact API retain their existing write support.
        match crate::table::compact::ensure_supported(&self.table) {
            Ok(()) => {}
            Err(crate::Error::Unsupported { .. }) => return Ok(false),
            Err(error) => return Err(error),
        }
        // Validate planner configuration before publishing data. Executor
        // resources are created only when this write has eligible work.
        let builder = self.table.new_compact_builder();
        builder.new_planner()?;
        self.validate_auto_compaction_policy()?;
        Ok(true)
    }

    fn validate_auto_compaction_policy(&self) -> Result<()> {
        self.table
            .schema()
            .core_options()
            .write_compaction_parallelism()?;
        if !self.table.schema().primary_keys().is_empty() {
            let options = self.table.schema().core_options();
            options.compaction_force_up_level0()?;
            let merge_engine = options.merge_engine()?;
            let lookup = options.try_changelog_producer()?
                == crate::spec::ChangelogProducer::Lookup
                || merge_engine == crate::spec::MergeEngine::FirstRow
                || (merge_engine == crate::spec::MergeEngine::SparseUpdate
                    && crate::table::sparse_update::force_lookup(self.table.schema().options()))
                || options.deletion_vectors_enabled();
            if lookup {
                match self.table.schema().options().get("lookup-compact").map(|value| value.to_ascii_lowercase()).as_deref() {
                    None | Some("radical") => {}
                    Some("gentle") => return Err(crate::Error::Unsupported {
                        message: "Automatic compaction does not support lookup-compact=gentle trigger intervals; use write-only=true with dedicated compaction".into(),
                    }),
                    Some(value) => return Err(crate::Error::ConfigInvalid {
                        message: format!("Invalid lookup-compact: {value}"),
                    }),
                }
            }
        }
        Ok(())
    }

    pub(super) async fn commit_with_maintenance(
        &self,
        plan: CommitEntriesPlan,
        expected_snapshot_id: Option<i64>,
        commit_identifier: i64,
        filter_committed: bool,
    ) -> Result<()> {
        let entries = match &plan {
            CommitEntriesPlan::Direct { entries, .. } => entries,
            CommitEntriesPlan::Overwrite { new_entries, .. } => new_entries,
            CommitEntriesPlan::Compact { .. } => unreachable!(),
        };
        let has_new_files = entries.iter().any(|e| *e.kind() == FileKind::Add);
        let enabled = self.auto_compaction_enabled(has_new_files)?;
        let index_enabled = self.auto_index_enabled(has_new_files).await?;
        let buckets = enabled.then(|| self.written_buckets(entries));
        let kind = plan.commit_kind_hint();
        let outcome = self
            .try_commit(
                plan,
                expected_snapshot_id,
                commit_identifier,
                filter_committed,
            )
            .await?;
        match outcome {
            CommitOutcome::Published(written) => {
                if let Some(buckets) = buckets {
                    self.compact_after_write(&written, buckets).await?;
                }
                if index_enabled {
                    self.index_after_write(&written).await?;
                }
                Ok(())
            }
            CommitOutcome::Filtered if enabled || index_enabled => {
                self.recover_maintenance_after_write(commit_identifier, &kind)
                    .await
            }
            _ => Ok(()),
        }
    }

    fn written_buckets(&self, entries: &[ManifestEntry]) -> CompactBuckets {
        entries
            .iter()
            .filter(|entry| *entry.kind() == FileKind::Add)
            .map(|entry| {
                (
                    if self.table.schema().partition_keys().is_empty() {
                        EMPTY_SERIALIZED_ROW.clone()
                    } else {
                        entry.partition().to_vec()
                    },
                    entry.bucket(),
                    entry.total_buckets(),
                )
            })
            .collect()
    }

    fn auto_compact_user(&self, written: &Snapshot) -> String {
        // The data manifest's random identity avoids collisions with legal writer names.
        let mut identity = Sha256::new();
        identity.update(self.table.location().as_bytes());
        identity.update(self.table.branch().as_bytes());
        identity.update(written.delta_manifest_list().as_bytes());
        format!(
            "{}-auto-compact-{}",
            self.commit_user,
            hex::encode(identity.finalize())
        )
    }

    pub(super) async fn recover_maintenance_after_write(
        &self,
        identifier: i64,
        kind: &CommitKind,
    ) -> Result<()> {
        // Only recovery reconstructs ownership from persisted metadata. Its
        // messages can reference source files already compacted or expired.
        let recovered: Result<()> = async {
            let latest = self.snapshot_manager.get_latest_snapshot().await?;
            let earliest = self
                .snapshot_manager
                .earliest_snapshot_id()
                .await?
                .unwrap_or(1);
            let Some(written) = self
                .find_duplicate_commit(earliest, &latest, identifier, kind)
                .await?
            else {
                return Ok(());
            };
            // Completed compaction must not suppress an interrupted index round.
            // Completion checks in each phase happen before reading its inputs.
            if self.auto_compaction_enabled(true)? {
                let mut compact = self.clone();
                compact.commit_user = self.auto_compact_user(&written);
                let latest = self.snapshot_manager.get_latest_snapshot().await?;
                if !compact
                    .is_committed_identifier_since(&latest, written.id(), Some(written.id() + 1))
                    .await?
                {
                    let entries = self.read_delta_entries(None, &written).await?;
                    self.compact_after_write(&written, self.written_buckets(&entries))
                        .await?;
                }
            }
            if self.auto_index_enabled(true).await? {
                self.index_after_write(&written).await?;
            }
            Ok(())
        }
        .await;
        recovered.map_err(|error| crate::Error::UnexpectedError {
            message: format!("Data commit {identifier} succeeded, but automatic maintenance recovery failed; retry with the same commit user and identifier"),
            source: Some(Box::new(error)),
        })
    }

    pub(super) async fn post_commit_table(&self, snapshot: Option<&Snapshot>) -> Result<Table> {
        // A historical writer can publish old-schema files against a newer
        // schema. Post-commit maintenance must use the current field layout.
        let current_schema = if let Some(env) = &self.table.rest_env {
            let response = env.current_table_identity_checked().await?;
            let schema_id = response
                .schema_id
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: "REST table response is missing schemaId".into(),
                    source: None,
                })?;
            let schema = response.schema.ok_or_else(|| crate::Error::DataInvalid {
                message: "REST table response is missing schema".into(),
                source: None,
            })?;
            let schema = crate::spec::TableSchema::new(schema_id, &schema);
            self.table
                .schema_manager()
                .cache_resolved_schema(schema.clone());
            (schema_id != self.table.schema().id()).then_some(schema)
        } else {
            let schema_id = self.latest_schema_id().await?;
            if schema_id == self.table.schema().id() {
                None
            } else {
                Some(
                    self.table
                        .schema_manager()
                        .schema(schema_id)
                        .await?
                        .as_ref()
                        .clone(),
                )
            }
        };
        let table = if let Some(schema) = current_schema {
            let overrides = self
                .table
                .applied_dynamic_option_keys
                .iter()
                .filter_map(|key| {
                    self.table
                        .schema()
                        .options()
                        .get(key)
                        .map(|value| (key.clone(), value.clone()))
                })
                .collect();
            self.table.copy_with_resolved_schema(
                schema.copy_with_options(overrides),
                self.table.branch(),
            )?
        } else {
            self.table.clone()
        };
        let table = table.copy_with_pinned_snapshot(snapshot);
        if self.table.rest_env.is_some() {
            table
                .schema_manager()
                .inherit_cached_schemas(self.table.schema_manager())?;
        }
        Ok(table)
    }

    async fn compact_after_write(
        &self,
        written: &Snapshot,
        mut buckets: CompactBuckets,
    ) -> Result<()> {
        let result = async {
            if buckets.is_empty() {
                return Ok(());
            }
            let latest = self.snapshot_manager.get_latest_snapshot().await?;
            let commit_user = self.auto_compact_user(written);
            let overwrite = *written.commit_kind() == CommitKind::OVERWRITE;
            if latest
                .as_ref()
                .is_some_and(|latest| latest.id() > written.id())
            {
                // Another recovery can finish while the data commit is still
                // waiting in a callback or response.
                let mut completed = self.clone();
                completed.commit_user = commit_user.clone();
                if completed
                    .is_committed_identifier_since(&latest, written.id(), Some(written.id() + 1))
                    .await?
                {
                    return Ok(());
                }
            }
            let latest = latest
                .as_ref()
                .filter(|s| s.id() >= written.id())
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: "Cannot compact after rollback below the data commit".into(),
                    source: None,
                })?;
            // A recovered append must not publish lookup changes for files
            // introduced by a subsequent overwrite of its buckets.
            if !overwrite && latest.id() > written.id() {
                self.exclude_overwritten_buckets(written.id(), latest, &mut buckets)
                    .await?;
                if buckets.is_empty() {
                    return Ok(());
                }
            }
            // Suppression must never consume a later append's pending lookup events.
            let snapshot = if overwrite { written } else { latest };
            let table = self.post_commit_table(Some(snapshot)).await?;
            let mut compact = Self::new(table, commit_user);
            compact.snapshot_commit = self.snapshot_commit.clone();
            compact.snapshot_properties = self.snapshot_properties.clone();
            compact.commit_callbacks = self.commit_callbacks.clone();
            match crate::table::compact::ensure_supported(&compact.table) {
                Ok(()) => {}
                Err(crate::Error::Unsupported { .. }) => return Ok(()),
                Err(error) => return Err(error),
            }
            compact.validate_auto_compaction_policy()?;
            let Some(plan) = compact
                .prepare_auto_compaction(
                    &compact.table,
                    buckets,
                    overwrite.then_some((written, latest)),
                )
                .await?
            else {
                return Ok(());
            };
            compact
                .try_commit(plan, None, written.id(), true)
                .await
                .map(|_| ())
        }
        .await;
        result.map_err(|error| auto_compaction_error(written.commit_identifier(), error))
    }

    pub(super) async fn prepare_auto_compaction(
        &self,
        table: &Table,
        buckets: CompactBuckets,
        overwrite: Option<(&Snapshot, &Snapshot)>,
    ) -> Result<Option<CommitEntriesPlan>> {
        let builder = table.new_compact_builder();
        let plan = match builder.new_planner()?.for_write(buckets).plan().await {
            Ok(plan) => plan,
            // Some limitations depend on snapshot metadata, for example
            // global indexes outside Data Evolution mode.
            Err(crate::Error::Unsupported { .. }) => return Ok(None),
            Err(error) => return Err(error),
        };
        if plan.tasks().is_empty() {
            return Ok(None);
        }
        if let Some((written, latest)) = overwrite {
            if self
                .overwrite_inputs_replaced(written, latest, &plan)
                .await?
            {
                return Ok(None);
            }
        }
        let executor = builder.new_auto_executor()?;
        let executor = if overwrite.is_some() {
            executor.without_changelog()
        } else {
            executor
        };
        let options = table.schema().core_options();
        let plain_stateful = !table.schema().primary_keys().is_empty()
            && matches!(
                options.merge_engine()?,
                crate::spec::MergeEngine::PartialUpdate | crate::spec::MergeEngine::Aggregation
            )
            && options.try_changelog_producer()? != crate::spec::ChangelogProducer::Lookup;
        let (prepared, results) = match crate::table::compact::execute_auto_plan(
            table,
            &plan,
            &executor,
            options.write_compaction_parallelism()?,
        )
        .await
        {
            Ok(prepared) => prepared,
            // These valid raw states have no lossless compact encoding.
            // Lookup errors must still propagate to preserve changelog delivery.
            Err(crate::Error::Unsupported { .. }) if plain_stateful => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(Some(CommitEntriesPlan::Compact {
            entries: prepared.entries,
            changelog_entries: prepared.changelog_entries,
            deletion_vector_updates: prepared.deletion_vector_updates,
            index_entries: prepared.index_entries,
            schema_id: prepared.schema_id,
            read_snapshot: prepared.read_snapshot,
            planned_snapshot_id: prepared.snapshot_id,
            automatic: Some(AutomaticCompaction {
                results,
                overwrite: overwrite.is_some(),
                checked_through: prepared.snapshot_id,
            }),
        }))
    }

    async fn exclude_overwritten_buckets(
        &self,
        from: i64,
        latest: &Snapshot,
        buckets: &mut CompactBuckets,
    ) -> Result<()> {
        for id in from + 1..=latest.id() {
            let loaded;
            let snapshot = if id == latest.id() {
                latest
            } else {
                loaded = self.snapshot_manager.get_snapshot(id).await?;
                &loaded
            };
            if snapshot.commit_kind() == &CommitKind::OVERWRITE {
                let changes = self.read_delta_entries(None, snapshot).await?;
                let touched = changes
                    .iter()
                    .map(|e| (physical_partition(e.partition()), e.bucket()))
                    .collect::<HashSet<_>>();
                buckets.retain(|(partition, bucket, _)| {
                    !touched.contains(&(physical_partition(partition), *bucket))
                });
            }
        }
        Ok(())
    }

    async fn overwrite_inputs_replaced(
        &self,
        written: &Snapshot,
        latest: &Snapshot,
        plan: &CompactPlan,
    ) -> Result<bool> {
        if latest.id() != written.id() {
            let active = crate::table::snapshot_manifest::read_snapshot_entries(
                &self.snapshot_manager,
                latest,
                None,
            )
            .await?;
            let active = active
                .iter()
                .map(|entry| {
                    (
                        (
                            if self.table.schema().partition_keys().is_empty() {
                                EMPTY_SERIALIZED_ROW.clone()
                            } else {
                                entry.partition().to_vec()
                            },
                            entry.bucket(),
                            entry.total_buckets(),
                            entry.file().file_name.clone(),
                        ),
                        entry.file(),
                    )
                })
                .collect::<HashMap<_, _>>();
            if plan.tasks().iter().any(|task| {
                task.files().iter().any(|file| {
                    active
                        .get(&(
                            task.partition().to_vec(),
                            task.bucket(),
                            task.total_buckets(),
                            file.file_name.clone(),
                        ))
                        .is_none_or(|current| *current != file)
                })
            }) {
                // Another rewrite already replaced these inputs. Replaying
                // old overwrite work must not resurrect them or consume
                // newer records while trying to suppress their changelog.
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn auto_compaction_error(identifier: i64, error: crate::Error) -> crate::Error {
    crate::Error::UnexpectedError {
        message: format!("Data commit {identifier} succeeded, but automatic compaction failed; retry through the corresponding recovery API with the same commit user and identifier"),
        source: Some(Box::new(error)),
    }
}
