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

//! ReadBuilder and TableRead for table read API.
//!
//! Reference: [Java ReadBuilder.withProjection](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/source/ReadBuilder.java)
//! and [TypeUtils.project](https://github.com/apache/paimon/blob/master/paimon-common/src/main/java/org/apache/paimon/utils/TypeUtils.java).

use super::bucket_filter::{extract_predicate_for_keys, split_partition_and_data_predicates};
use super::format_read_builder::FormatReadBuilder;
use super::incremental_scan::{IncrementalScan, IncrementalScanMode};
use super::partition_filter::PartitionFilter;
use super::table_read::{configured_parquet_read_budget, TableRead};
use super::{Table, TableScan};
use crate::resource::ResourceContext;
use crate::spec::{CoreOptions, DataField, Predicate, Snapshot};
use crate::table::source::RowRange;
use crate::{Error, Result};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

#[derive(Debug, Clone, Default)]
struct NormalizedFilter {
    partition_predicate: Option<Predicate>,
    data_predicates: Vec<Predicate>,
    bucket_predicate: Option<Predicate>,
}

/// Whether a translated predicate is exact at the table-provider boundary.
///
/// Exact filters are fully enforced by paimon-core scan planning using only
/// partition-owned semantics, without requiring residual filtering above the
/// scan.
pub(super) fn is_exact_filter_pushdown_for_schema(
    fields: &[DataField],
    partition_keys: &[String],
    filter: &Predicate,
) -> bool {
    if partition_keys.is_empty() {
        return false;
    }

    let (_, data_predicates) =
        split_partition_and_data_predicates(filter.clone(), fields, partition_keys);
    data_predicates.is_empty()
}

pub(super) fn split_scan_predicates(
    table: &Table,
    filter: Predicate,
) -> (Option<Predicate>, Vec<Predicate>) {
    let partition_keys = table.schema().partition_keys();
    // Auth rules may mask partition keys; retain the full read predicate.
    if partition_keys.is_empty() || table.schema().core_options().query_auth_enabled() {
        (None, filter.split_and())
    } else {
        split_partition_and_data_predicates(filter, table.schema().fields(), partition_keys)
    }
}

fn bucket_predicate(table: &Table, filter: &Predicate) -> Option<Predicate> {
    let core_options = CoreOptions::new(table.schema().options());
    if core_options.bucket() < 1 && core_options.bucket() != -2 {
        return None;
    }
    let bucket_keys = core_options.bucket_key().unwrap_or_else(|| {
        if table.schema().trimmed_primary_keys().is_empty() {
            Vec::new()
        } else {
            table.schema().trimmed_primary_keys()
        }
    });
    if bucket_keys.is_empty() {
        return None;
    }

    let mut referenced = std::collections::HashSet::new();
    filter.collect_leaf_field_indices(&mut referenced);
    let has_all_bucket_fields = bucket_keys.iter().all(|key| {
        table
            .schema()
            .fields()
            .iter()
            .enumerate()
            .any(|(index, field)| field.name() == key && referenced.contains(&index))
    });
    if !has_all_bucket_fields {
        return None;
    }

    // Preserve partition leaves until the entry's concrete partition is known.
    Some(filter.clone())
}

fn normalize_filter(table: &Table, filter: Predicate) -> NormalizedFilter {
    let (partition_predicate, data_predicates) = split_scan_predicates(table, filter.clone());
    NormalizedFilter {
        partition_predicate,
        data_predicates,
        bucket_predicate: bucket_predicate(table, &filter),
    }
}

/// The head visible to one batch read. An explicit empty head stays empty
/// after a concurrent commit. Clones share verification, never query grants.
#[derive(Clone, Debug)]
pub struct ReadSnapshot {
    snapshot: Option<Arc<Snapshot>>,
    verified: Arc<tokio::sync::OnceCell<u64>>,
}

impl From<Option<&Snapshot>> for ReadSnapshot {
    fn from(snapshot: Option<&Snapshot>) -> Self {
        Self::new(snapshot)
    }
}

impl ReadSnapshot {
    pub fn new(snapshot: Option<&Snapshot>) -> Self {
        Self {
            snapshot: snapshot.cloned().map(Arc::new),
            verified: Arc::default(),
        }
    }

    pub(super) fn resolved(snapshot: Snapshot, session: Option<u64>) -> Self {
        Self {
            snapshot: Some(Arc::new(snapshot)),
            verified: Arc::new(tokio::sync::OnceCell::new_with(session)),
        }
    }

    pub fn snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.as_deref()
    }

    /// A captured snapshot supplied across the API boundary is metadata, not
    /// proof that its manifest lists belong to this table and branch. Verify
    /// it once while the authoritative snapshot is available, then retain the
    /// verified view even if the snapshot file expires during the query.
    pub(super) async fn verify(&self, table: &Table) -> Result<()> {
        let (Some(snapshot), Some(session), Some(rest_env)) = (
            self.snapshot(),
            table.query_auth_session(),
            table.rest_env(),
        ) else {
            return Ok(());
        };
        // A token can be passed to another builder, including one on another
        // branch. Only the catalog session that verified it can reuse that proof.
        let verify = || async {
            // Time travel may have already verified this commit on this handle.
            // The Python transport omits log offsets, which do not affect reads.
            if table.travel_snapshot.as_ref().is_some_and(|known| {
                known.verified.get() == Some(&session)
                    && known
                        .snapshot()
                        .is_some_and(|stored| snapshot.has_same_read_metadata(stored))
            }) {
                return Ok(session);
            }
            match table.snapshot_manager().get_snapshot(snapshot.id()).await {
                Ok(stored) if snapshot.has_same_read_metadata(&stored) => return Ok(session),
                Ok(_) | Err(crate::Error::SnapshotNotExist { .. }) => (),
                Err(error) => return Err(error),
            }
            // A tag can retain a view after expiration or after rollback
            // reuses its snapshot id for a different commit.
            // Cached tags cannot prove current snapshot retention.
            let retained = table.tag_manager().list_all().await;
            if retained.as_ref().is_ok_and(|tags| {
                tags.iter()
                    .any(|(_, stored)| snapshot.has_same_read_metadata(stored))
            }) {
                return Ok(session);
            }
            if rest_env
                .load_snapshot(&table.branch)
                .await?
                .as_ref()
                .is_some_and(|stored| snapshot.has_same_read_metadata(stored))
            {
                return Ok(session);
            }
            // Failure of one optional source must not block a matching
            // authoritative source. Preserve its error if none can verify.
            retained?;
            Err(super::query_auth::unsupported(
                "cannot verify the pinned snapshot against this table and branch",
            ))
        };
        if *self.verified.get_or_try_init(verify).await? != session {
            verify().await?;
        }
        Ok(())
    }
}

/// Shared input of a multi-stage read. The catalog table supplies metadata
/// only. Each stage gets a fresh builder bound to the same file selection.
/// An absent selection keeps the table's configured startup scan.
#[derive(Clone, Debug)]
pub(crate) struct SnapshotRead {
    pub(crate) table: Arc<Table>,
    pub(crate) selection: Option<ReadSnapshot>,
}

impl std::ops::Deref for SnapshotRead {
    type Target = Table;

    fn deref(&self) -> &Table {
        &self.table
    }
}

impl SnapshotRead {
    pub(crate) fn new(table: impl Into<Arc<Table>>) -> Self {
        Self {
            table: table.into(),
            selection: None,
        }
    }

    pub(crate) fn with_snapshot(mut self, snapshot: Option<&Snapshot>) -> Self {
        self.selection = Some(ReadSnapshot::new(snapshot));
        self
    }

    /// Override scan settings without losing the operation's target selection.
    pub(super) fn with_options(&self, options: std::collections::HashMap<String, String>) -> Self {
        Self {
            table: Arc::new(self.table.copy_with_options(options)),
            selection: self.selection.clone(),
        }
    }

    pub(crate) fn snapshot(&self) -> Option<&Snapshot> {
        match &self.selection {
            Some(head) => head.snapshot(),
            None => self.table.travel_snapshot(),
        }
    }

    /// Select a full target once before consulting its indexes or manifests.
    pub(super) async fn capture(&mut self) -> Result<()> {
        if let Some(head) = &self.selection {
            return head.verify(&self.table).await;
        }
        let snapshot = self.table.resolve_read_snapshot().await?;
        self.selection = Some(ReadSnapshot::new(snapshot.as_ref()));
        Ok(())
    }

    pub(crate) async fn resolve_read_snapshot(&self) -> Result<Option<Snapshot>> {
        match &self.selection {
            Some(head) => Ok(head.snapshot().cloned()),
            None => self.table.resolve_read_snapshot().await,
        }
    }

    pub(crate) fn new_read_builder(&self) -> ReadBuilder<'_> {
        let mut builder = self.table.new_read_builder();
        if let Some(head) = &self.selection {
            builder.with_snapshot(head.clone()).with_full_scan();
        }
        builder
    }
}

/// Builder for table scan and table read (new_scan, new_read).
///
/// Rust keeps a names-based projection API for ergonomics, while aligning the
/// resulting read semantics with Java Paimon's order-preserving projection.
#[derive(Debug, Clone)]
pub struct ReadBuilder<'a> {
    kind: ReadBuilderKind<'a>,
    snapshot: Option<ReadSnapshot>,
    full_scan: bool,
    update_read: bool,
    resources: Option<ResourceContext>,
}

#[derive(Debug, Clone)]
enum ReadBuilderKind<'a> {
    Paimon(PaimonReadBuilder<'a>),
    Format(FormatReadBuilder<'a>),
}

impl<'a> ReadBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        let kind = if table.is_format_table() {
            ReadBuilderKind::Format(FormatReadBuilder::new(table))
        } else {
            ReadBuilderKind::Paimon(PaimonReadBuilder::new(table))
        };
        Self {
            kind,
            snapshot: None,
            full_scan: false,
            update_read: false,
            resources: None,
        }
    }

    /// Bound this read by a captured head without changing the table's schema
    /// or startup options. None selects an empty batch, even for latest-delta.
    pub fn with_snapshot(&mut self, snapshot: impl Into<ReadSnapshot>) -> &mut Self {
        self.snapshot = Some(snapshot.into());
        self
    }

    /// Read the selected snapshot's complete state (Java ScanMode.ALL).
    /// Bypass startup windows without changing table options or the schema.
    pub fn with_full_scan(&mut self) -> &mut Self {
        self.full_scan = true;
        self
    }

    /// Share Parquet working-memory reservations across reads.
    ///
    /// Row-group data reads draw from this context; callers account for retained outputs.
    /// See [`ResourceContext`] for the estimate-based accounting contract.
    /// When admission fails, the stream returns a resource-exhausted error and ends.
    pub fn with_resources(&mut self, resources: ResourceContext) -> &mut Self {
        self.resources = Some(resources);
        self
    }

    /// Set column projection by name. Output order follows the caller-specified order.
    /// An empty list is a valid zero-column projection.
    ///
    /// Name resolution is deferred to scan/read build time (order-independent with
    /// [`with_case_sensitive`](Self::with_case_sensitive)). As a convenience, a
    /// column that cannot match under any case sensitivity (an obvious typo) is
    /// rejected here; case-dependent outcomes — a name that matches only
    /// case-insensitively, or a case-fold duplicate/ambiguity — surface from
    /// [`new_read`](Self::new_read) using the effective case sensitivity.
    pub fn with_projection(&mut self, columns: &[&str]) -> Result<&mut Self> {
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => {
                builder.with_projection(columns)?;
            }
            ReadBuilderKind::Format(builder) => {
                builder.with_projection(columns)?;
            }
        }
        Ok(self)
    }

    /// Set whether column-name matching (projection and predicate column
    /// resolution) is case-sensitive. Defaults to `true` (exact match). When set
    /// to `false`, names are matched by ASCII case-folding and an ambiguous
    /// (case-colliding) request errors. This mirrors the per-read case
    /// sensitivity engines like Spark drive from `spark.sql.caseSensitive`,
    /// rather than being a table property.
    ///
    /// Projection resolution is lazy, so this affects a projection set via
    /// [`with_projection`](Self::with_projection) regardless of call order (the
    /// projected names are resolved at scan/read build time using the flag
    /// effective then). Predicates built via `PredicateBuilder` capture case
    /// sensitivity at their own construction time, so this flag does not
    /// retroactively change a predicate already passed to
    /// [`with_filter`](Self::with_filter).
    pub fn with_case_sensitive(&mut self, case_sensitive: bool) -> &mut Self {
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => {
                builder.with_case_sensitive(case_sensitive);
            }
            ReadBuilderKind::Format(builder) => {
                builder.with_case_sensitive(case_sensitive);
            }
        }
        self
    }

    /// Set the full read type, including nested field pruning or connector-defined
    /// logical read types such as Variant extractions.
    pub fn with_read_type(&mut self, read_type: Vec<DataField>) -> &mut Self {
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => {
                builder.with_read_type(read_type);
            }
            ReadBuilderKind::Format(builder) => {
                builder.with_read_type(read_type);
            }
        }
        self
    }

    /// Set a filter predicate for scan planning and conservative read pruning.
    pub fn with_filter(&mut self, filter: Predicate) -> &mut Self {
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => {
                builder.with_filter(filter);
            }
            ReadBuilderKind::Format(builder) => {
                builder.with_filter(filter);
            }
        }
        self
    }

    /// Select partitions at scan time, independently of the row filter.
    ///
    /// The predicate uses table-field indices and may reference only partition
    /// keys. Like Java's `ReadBuilder.withPartitionFilter`, this replaces the
    /// partition pruning derived from `with_filter`; the row filter still applies
    /// during reading. `None` restores derived partition pruning. Query-auth
    /// scans reject selectors on masked keys because they cannot be checked
    /// against the masked values after scanning.
    pub fn with_partition_filter(&mut self, filter: Option<Predicate>) -> Result<&mut Self> {
        let table = self.source();
        if let Some(filter) = &filter {
            super::partition_filter::validate_partition_filter(table, filter)?;
            if table.schema().core_options().query_auth_enabled() {
                super::query_auth::reject_noncanonical_leaves(
                    std::slice::from_ref(filter),
                    table.schema().fields(),
                )?;
            }
        }
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => builder.partition_filter = filter.map(Box::new),
            ReadBuilderKind::Format(builder) => builder.partition_filter = filter.map(Box::new),
        }
        Ok(self)
    }

    /// Whether a translated predicate is exact at the table-provider boundary.
    pub fn is_exact_filter_pushdown(&self, filter: &Predicate) -> bool {
        match &self.kind {
            ReadBuilderKind::Paimon(builder) => builder.is_exact_filter_pushdown(filter),
            ReadBuilderKind::Format(builder) => builder.is_exact_filter_pushdown(filter),
        }
    }

    /// Set Data Evolution row ID ranges `[from, to]` (inclusive).
    /// An empty vector selects no rows. Format tables are not supported.
    pub fn with_row_ranges(&mut self, ranges: Vec<RowRange>) -> &mut Self {
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => {
                builder.with_row_ranges(ranges);
            }
            ReadBuilderKind::Format(builder) => {
                builder.with_row_ranges(ranges);
            }
        }
        self
    }

    /// Push a row-limit hint down to scan planning. Data-evolution reads also
    /// enforce this limit before resolving BLOB payloads.
    pub fn with_limit(&mut self, limit: usize) -> &mut Self {
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => {
                builder.with_limit(limit);
            }
            ReadBuilderKind::Format(builder) => {
                builder.with_limit(limit);
            }
        }
        self
    }

    /// Set the maximum number of concurrent BLOB range reads across split workers.
    pub fn with_blob_parallelism(&mut self, blob_parallelism: usize) -> Result<&mut Self> {
        if blob_parallelism == 0 {
            return Err(Error::DataInvalid {
                message: "BLOB read parallelism must be greater than zero".to_string(),
                source: None,
            });
        }
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => {
                builder.with_blob_parallelism(blob_parallelism);
            }
            ReadBuilderKind::Format(builder) => {
                builder.with_blob_parallelism(blob_parallelism);
            }
        }
        Ok(self)
    }

    /// Inject a Parquet budget shared with sibling scan partitions.
    #[doc(hidden)]
    pub fn with_parquet_read_budget(&mut self, budget: Arc<crate::arrow::ReadBudget>) -> &mut Self {
        match &mut self.kind {
            ReadBuilderKind::Paimon(builder) => {
                builder.with_parquet_read_budget(budget);
            }
            ReadBuilderKind::Format(builder) => {
                builder.with_parquet_read_budget(budget);
            }
        }
        self
    }

    /// Read original rows for an update. Both planning and worker reads require
    /// unrestricted whole-table authorization, even for a narrow projection.
    pub fn for_update(&mut self) -> &mut Self {
        self.update_read = true;
        self
    }

    /// Create a table scan. Call [TableScan::plan] to get splits.
    pub fn new_scan(&self) -> TableScan<'a> {
        match &self.kind {
            ReadBuilderKind::Paimon(builder) => builder
                .new_scan()
                .with_read_snapshot(self.snapshot.clone(), self.full_scan)
                .with_update_read(self.update_read),
            ReadBuilderKind::Format(builder) => builder.new_scan(),
        }
    }

    /// Create a stateful streaming scan using the configured filter and read type.
    pub fn new_stream_scan(&self) -> Result<super::StreamTableScan> {
        super::StreamTableScan::new(self.new_scan())
    }

    /// Create a batch incremental scan over snapshot id range
    /// `(start_exclusive, end_inclusive]`.
    ///
    /// Filters and projection configured on this builder are pushed into the
    /// incremental plan (including partition / bucket pruning).
    /// Use [`IncrementalScan::plan_combined`] to pack DELTA or CHANGELOG files
    /// across the range into one batch plan.
    pub fn new_incremental_scan(
        &self,
        mode: IncrementalScanMode,
        start_exclusive: i64,
        end_inclusive: i64,
    ) -> IncrementalScan<'a> {
        match &self.kind {
            ReadBuilderKind::Paimon(builder) => IncrementalScan::new(
                builder.table,
                self.new_scan(),
                mode,
                start_exclusive,
                end_inclusive,
            ),
            // Format tables share the API surface; planning fails with Unsupported.
            ReadBuilderKind::Format(builder) => {
                IncrementalScan::for_table(builder.table(), mode, start_exclusive, end_inclusive)
            }
        }
    }

    fn source(&self) -> &Table {
        match &self.kind {
            ReadBuilderKind::Paimon(builder) => builder.table,
            ReadBuilderKind::Format(builder) => builder.table(),
        }
    }

    /// Prepare the predicate once for all batches of a lateral join.
    pub async fn try_prepare_indexed_vector_search_filter(
        &self,
        filter: Predicate,
    ) -> Result<Option<super::PreparedVectorSearchFilter>> {
        let table = self.source();
        table
            .prepare_indexed_filter_at(filter, self.snapshot.clone())
            .await
    }

    /// Count from the same selected manifests as a fallback data scan.
    pub async fn exact_partition_row_counts_with_filter(
        &self,
        filter: Option<Predicate>,
    ) -> Result<Option<Vec<super::PartitionRowCount>>> {
        let table = self.source();
        table
            .read_partition_row_counts(filter, true, self.snapshot.as_ref())
            .await
    }

    /// Validate lookup index coverage at this read's head before dispatching
    /// a join. Key selection and payload projection are separate stages.
    pub async fn plan_indexed_lookup(&self, key: &str) -> Result<super::IndexedLookupPlan> {
        super::IndexedLookupPlan::capture(self.source(), key, self.snapshot.as_ref()).await
    }

    /// Open the same snapshot-bound plan locally without transporting it.
    pub async fn new_indexed_lookup(&self, key: &str) -> Result<super::IndexedLookup> {
        self.plan_indexed_lookup(key).await?.open(self.source())
    }

    /// Create a table read for consuming splits (e.g. from a scan plan).
    pub fn new_read(&self) -> Result<TableRead<'a>> {
        let mut read = match &self.kind {
            ReadBuilderKind::Paimon(builder) => builder.new_read(),
            ReadBuilderKind::Format(builder) => builder.new_read(),
        }?;
        read.snapshot = self.snapshot.clone();
        read.full_scan = self.full_scan;
        if self.update_read {
            read = read.for_update();
        }
        Ok(match &self.resources {
            Some(resources) => read.with_resources(resources.clone()),
            None => read,
        })
    }
}

#[derive(Debug, Clone)]
struct PaimonReadBuilder<'a> {
    table: &'a Table,
    read_type: Option<Vec<DataField>>,
    /// Deferred projection column names. Resolved to `read_type` lazily at
    /// scan/read build time so `with_projection` and `with_case_sensitive`
    /// can be called in any order. Mutually exclusive with `read_type`
    /// ("last projection setter wins").
    projection_names: Option<Vec<String>>,
    filter: NormalizedFilter,
    partition_filter: Option<Box<Predicate>>,
    limit: Option<usize>,
    /// Ranges the caller set. Each `with_row_ranges` replaces them.
    explicit_row_ranges: Option<Vec<RowRange>>,
    /// Ranges the current filter yields, recomputed whenever it is replaced.
    /// Kept apart so neither setter discards the other's constraint.
    derived_row_ranges: Option<Vec<RowRange>>,
    case_sensitive: bool,
    parquet_read_budget: Option<Arc<crate::arrow::ReadBudget>>,
    blob_parallelism: Option<usize>,
}

impl<'a> PaimonReadBuilder<'a> {
    pub(crate) fn new(table: &'a Table) -> Self {
        Self {
            table,
            read_type: None,
            projection_names: None,
            filter: NormalizedFilter::default(),
            partition_filter: None,
            limit: None,
            explicit_row_ranges: None,
            derived_row_ranges: None,
            case_sensitive: true,
            parquet_read_budget: None,
            blob_parallelism: None,
        }
    }

    /// Set column projection by name. Output order follows the caller-specified order.
    /// An empty list is a valid zero-column projection.
    ///
    /// Name resolution is deferred: the names are stored and resolved against the
    /// schema at scan/read build time using the case sensitivity effective then,
    /// so `with_projection` and `with_case_sensitive` are order-independent. As a
    /// convenience, columns that cannot match under any case sensitivity (a clear
    /// typo) are rejected here; case-dependent errors (case-only matches,
    /// duplicates, or ambiguity) surface from [`new_read`](Self::new_read).
    pub fn with_projection(&mut self, columns: &[&str]) -> Result<&mut Self> {
        let projection_names: Vec<String> = columns.iter().map(|c| (*c).to_string()).collect();
        validate_projection_possible(
            self.table.identifier().full_name(),
            &self.table.schema.fields_with_read_metadata(),
            &projection_names,
        )?;
        self.projection_names = Some(projection_names);
        // A names projection supersedes any previously set read type.
        self.read_type = None;
        Ok(self)
    }

    /// Set whether column-name matching is case-sensitive. Defaults to `true`.
    pub fn with_case_sensitive(&mut self, case_sensitive: bool) -> &mut Self {
        self.case_sensitive = case_sensitive;
        self
    }

    /// Set the full read type, including nested field pruning or connector-defined
    /// logical read types such as Variant extractions.
    pub fn with_read_type(&mut self, read_type: Vec<DataField>) -> &mut Self {
        self.read_type = Some(read_type);
        // An explicit read type supersedes any pending names projection.
        self.projection_names = None;
        self
    }

    /// Set a filter predicate for scan planning and conservative read pruning.
    ///
    /// The predicate should use table schema field indices (as produced by
    /// [`PredicateBuilder`]). During [`TableScan::plan`], partition-only
    /// conjuncts are used for partition pruning and supported data conjuncts
    /// may be used for conservative file-stats pruning.
    ///
    /// Stats pruning is per file. Files with a different `schema_id`,
    /// incompatible stats layout, or inconclusive stats are kept.
    ///
    /// [`TableRead`] may use supported non-partition data predicates on formats
    /// with reader pruning for conservative row-group pruning. Parquet may also
    /// use native row filtering. Row-level exactness is enforced on all read
    /// paths: format readers apply an exact residual filter on append reads
    /// (see `FormatFileReader::read_batch_stream` for per-format exceptions),
    /// data-evolution reads filter batches exactly before yielding, and
    /// primary-key merge reads push key conjuncts below the merge and enforce
    /// the full predicate with an exact post-merge residual filter.
    pub fn with_filter(&mut self, filter: Predicate) -> &mut Self {
        self.filter = normalize_filter(self.table, filter);
        self.derived_row_ranges = None;
        self.try_extract_row_id_ranges();
        self
    }

    /// Whether a translated predicate is exact at the table-provider boundary.
    ///
    /// Exact filters are fully enforced by paimon-core scan planning, without
    /// requiring residual filtering above the scan.
    pub fn is_exact_filter_pushdown(&self, filter: &Predicate) -> bool {
        // Masked partition predicates may need a read-side residual.
        !self.table.schema().core_options().query_auth_enabled()
            && is_exact_filter_pushdown_for_schema(
                self.table.schema().fields(),
                self.table.schema().partition_keys(),
                filter,
            )
    }

    /// Set row ID ranges `[from, to]` (inclusive). An empty vector selects no rows.
    pub fn with_row_ranges(&mut self, ranges: Vec<RowRange>) -> &mut Self {
        self.explicit_row_ranges = Some(super::merge_row_ranges(ranges));
        self
    }

    /// Both are independent restrictions, so a scan honours their intersection.
    /// `None` on a side means unconstrained by it.
    fn effective_row_ranges(&self) -> Option<Vec<RowRange>> {
        match (&self.explicit_row_ranges, &self.derived_row_ranges) {
            (Some(explicit), Some(derived)) => Some(
                super::row_id_predicate::intersect_sorted_ranges(explicit, derived),
            ),
            (Some(only), None) | (None, Some(only)) => Some(only.clone()),
            (None, None) => None,
        }
    }

    /// Derive row ranges from the `_ROW_ID` conjuncts. Independent of any
    /// explicit ranges — the two compose.
    fn try_extract_row_id_ranges(&mut self) {
        if self.filter.data_predicates.is_empty() {
            return;
        }
        // Ranges select by `first_row_id`, which only row tracking assigns.
        // Without it nothing enforces a derived range, so a conjunct handed over
        // and dropped from the residual would return every row.
        let core_options = CoreOptions::new(self.table.schema().options());
        if !core_options.row_tracking_enabled() && !core_options.data_evolution_enabled() {
            return;
        }
        let combined = Predicate::and(self.filter.data_predicates.clone());
        if let Some(ranges) = super::row_id_predicate::extract_row_id_ranges(&combined) {
            self.derived_row_ranges = Some(ranges);
        }
    }

    /// Configure a row limit for scan planning and reads.
    ///
    /// This allows paimon-core scan planning to generate fewer splits when the
    /// current scan state keeps split-level `merged_row_count()` conservative.
    ///
    /// A [`TableRead`] created by this builder also enforces the final limit
    /// across splits after filtering and row selection. Data-evolution reads
    /// enforce it before BLOB resolution.
    pub fn with_limit(&mut self, limit: usize) -> &mut Self {
        self.limit = Some(limit);
        self
    }

    fn with_parquet_read_budget(&mut self, budget: Arc<crate::arrow::ReadBudget>) -> &mut Self {
        self.parquet_read_budget = Some(budget);
        self
    }

    fn with_blob_parallelism(&mut self, blob_parallelism: usize) -> &mut Self {
        self.blob_parallelism = Some(blob_parallelism);
        self
    }

    /// Create a table scan. Call [TableScan::plan] to get splits.
    ///
    /// Projection names are resolved here on a best-effort basis: the resolved
    /// read type only feeds the data-evolution `projected_read_field_ids`
    /// planning optimization, and a scan does not surface `Result`. If a pending
    /// names projection fails to resolve (unknown/ambiguous/duplicate column),
    /// the scan conservatively plans with no projection pushdown (correct, just
    /// less selective); the same projection resolution runs in `new_read`, which
    /// does return `Result` and surfaces the error to the caller. This keeps the
    /// scan infallible without silently discarding an error that a read would hit.
    pub fn new_scan(&self) -> TableScan<'a> {
        let partition_predicate = match &self.partition_filter {
            Some(filter) => extract_predicate_for_keys(
                filter,
                self.table.schema().fields(),
                self.table.schema().partition_keys(),
            ),
            None => self.filter.partition_predicate.clone(),
        };
        let partition_filter = partition_predicate.map(|pred| {
            PartitionFilter::from_predicate(pred, &self.table.schema().partition_fields())
        });
        let read_type = self.resolve_read_type().unwrap_or(None);
        let data_predicates = self.scan_data_predicates();
        let scan_predicates =
            super::managed_blob_reader::scan_predicates(self.table, &data_predicates);
        // A payload predicate is evaluated after descriptor resolution. A
        // scan limit must not count rows which may fail that residual filter.
        let scan_limit = if scan_predicates.len() == data_predicates.len() {
            self.limit
        } else {
            None
        };
        TableScan::new(
            self.table,
            partition_filter,
            scan_predicates,
            self.filter.bucket_predicate.clone(),
            scan_limit,
            self.effective_row_ranges(),
        )
        .with_projected_read_field_ids(projected_read_field_ids_with_predicates(
            read_type.as_deref(),
            &data_predicates,
            self.table.schema().fields(),
        ))
    }

    /// Create a table read for consuming splits (e.g. from a scan plan).
    pub fn new_read(&self) -> Result<TableRead<'a>> {
        if self.table.object_table().is_some() {
            self.table.object_table_for_read()?;
            let fields = self
                .resolve_read_type()?
                .unwrap_or_else(|| self.table.schema().fields().to_vec());
            return Ok(
                TableRead::new(self.table, fields, self.filter.data_predicates.clone())
                    .with_limit(self.limit),
            );
        }
        // The declared type needs no grant; only query-auth moved to `to_arrow`.
        let core_options = self.table.schema.core_options();
        core_options.ensure_type_paimon_served(&self.table.identifier().full_name())?;
        core_options.validate_data_file_path_directory()?;
        self.table.schema().validate_sequence_field()?;
        // A handle no catalog loaded holds no grant; refused here too, as bindings
        // skip `to_arrow` for an empty split list.
        if core_options.query_auth_enabled() && self.table.query_auth_session().is_none() {
            return Err(super::query_auth::unsupported(
                "this table handle was assembled rather than loaded",
            ));
        }
        let read_type = match self.resolve_read_type()? {
            None => self.table.schema.fields().to_vec(),
            Some(fields) => fields,
        };

        crate::spec::validate_selected_map_fields(self.table.schema.fields(), &read_type)?;

        // Pass the FULL data predicate through (including `And`/`Or`/`Not`).
        // Pushdown/stats skip compound nodes; the residual pass enforces the full
        // predicate exactly. Pruning here would drop compound predicates.
        let parquet_read_budget = match &self.parquet_read_budget {
            Some(budget) => Arc::clone(budget),
            None => configured_parquet_read_budget(self.table)?,
        };
        let read = TableRead::new(self.table, read_type, self.filter.data_predicates.clone())
            .with_partition_predicate(self.filter.partition_predicate.clone())
            .with_parquet_read_budget(parquet_read_budget)
            .with_limit(self.limit);
        match self.blob_parallelism {
            Some(limit) => read.with_blob_parallelism(limit),
            None => Ok(read),
        }
    }

    /// An explicit selector replaces derived partition pruning. Retain the
    /// ordinary partition conjuncts for safe stats/LIMIT decisions, rebound from
    /// the partition row to the table layout (partition order may differ).
    fn scan_data_predicates(&self) -> Vec<Predicate> {
        // Range extraction replaces exact scan conjuncts only. A reader can
        // consume splits from another plan, so retain its complete predicate.
        let mut predicates = self
            .filter
            .data_predicates
            .iter()
            .filter(|conjunct| {
                self.derived_row_ranges.is_none()
                    || !super::row_id_predicate::ranges_represent_conjunct(conjunct)
            })
            .cloned()
            .collect::<Vec<_>>();
        if self.partition_filter.is_none() {
            return predicates;
        }
        if let Some(partition) = &self.filter.partition_predicate {
            let mapping = self
                .table
                .schema()
                .partition_keys()
                .iter()
                .map(|name| {
                    self.table
                        .schema()
                        .fields()
                        .iter()
                        .position(|field| field.name() == name)
                })
                .collect::<Vec<_>>();
            predicates.push(
                partition
                    .remap_field_index(&mapping)
                    .expect("partition fields belong to the table schema"),
            );
        }
        predicates
    }

    /// Resolve the effective read type, deferring projection name resolution to
    /// the case sensitivity effective at build time (order-independent with
    /// `with_case_sensitive`).
    fn resolve_read_type(&self) -> Result<Option<Vec<DataField>>> {
        if let Some(read_type) = &self.read_type {
            return Ok(Some(read_type.clone()));
        }
        if let Some(names) = &self.projection_names {
            return Ok(Some(self.resolve_projected_fields(names)?));
        }
        Ok(None)
    }

    pub(super) fn resolve_projected_fields(
        &self,
        projection_names: &[String],
    ) -> Result<Vec<DataField>> {
        resolve_projected_fields(
            self.table.identifier().full_name(),
            &self.table.schema.fields_with_read_metadata(),
            projection_names,
            self.case_sensitive,
        )
    }
}

/// Best-effort early validation for `with_projection`: reject only columns that
/// cannot match the schema under *any* case sensitivity, so an obvious typo
/// (e.g. `foo`) fails fast at call time. Case-dependent outcomes (a name that
/// matches only case-insensitively, or a case-fold ambiguity) are left to the
/// final resolution in `new_scan`/`new_read`, which uses the effective
/// `case_sensitive` — keeping `with_projection` and `with_case_sensitive`
/// order-independent.
pub(super) fn validate_projection_possible(
    full_name: String,
    fields: &[DataField],
    projection_names: &[String],
) -> Result<()> {
    // Fold the schema names once (O(fields)) so validation is O(fields +
    // projections) rather than scanning the whole schema per projected name.
    let folded_names: HashSet<String> = fields
        .iter()
        .map(|f| f.name().to_ascii_lowercase())
        .collect();
    for name in projection_names {
        if !folded_names.contains(&name.to_ascii_lowercase()) {
            return Err(Error::ColumnNotExist {
                full_name: full_name.clone(),
                column: name.clone(),
            });
        }
    }
    Ok(())
}

pub(super) fn resolve_projected_fields(
    full_name: String,
    fields: &[DataField],
    projection_names: &[String],
    case_sensitive: bool,
) -> Result<Vec<DataField>> {
    if projection_names.is_empty() {
        return Ok(Vec::new());
    }

    // Build the name index once (O(fields)) so resolution is O(fields +
    // projections) rather than scanning the whole schema per projected name.
    // Case-sensitive: exact name -> field. Case-insensitive: ASCII-folded name
    // -> the unique field, or `None` when two or more fields collide under
    // folding (ambiguous, mirroring Spark's `AMBIGUOUS` behavior).
    let sensitive_index: HashMap<&str, &DataField> = if case_sensitive {
        fields.iter().map(|f| (f.name(), f)).collect()
    } else {
        HashMap::new()
    };
    let mut folded_index: HashMap<String, Option<&DataField>> = HashMap::new();
    if !case_sensitive {
        for f in fields {
            folded_index
                .entry(f.name().to_ascii_lowercase())
                .and_modify(|slot| *slot = None)
                .or_insert(Some(f));
        }
    }

    let mut seen: HashSet<String> = HashSet::with_capacity(projection_names.len());
    let mut resolved = Vec::with_capacity(projection_names.len());

    for name in projection_names {
        // Dedup under the same case sensitivity used for resolution: with
        // `case-sensitive=false`, `["Name","name"]` must flag a duplicate rather
        // than resolve the same field twice.
        let dedup_key = if case_sensitive {
            name.clone()
        } else {
            name.to_ascii_lowercase()
        };
        if !seen.insert(dedup_key) {
            return Err(Error::ConfigInvalid {
                message: format!("Duplicate projection column '{name}' for table {full_name}"),
            });
        }

        let field = if case_sensitive {
            sensitive_index.get(name.as_str()).copied()
        } else {
            match folded_index.get(&name.to_ascii_lowercase()) {
                Some(Some(f)) => Some(*f),
                Some(None) => {
                    return Err(Error::ConfigInvalid {
                        message: format!(
                            "Ambiguous projection column '{name}' for table {full_name}: multiple fields match case-insensitively"
                        ),
                    });
                }
                None => None,
            }
        };
        let field = field.ok_or_else(|| Error::ColumnNotExist {
            full_name: full_name.clone(),
            column: name.clone(),
        })?;
        resolved.push(field.clone());
    }

    Ok(resolved)
}

fn projected_read_field_ids_from_fields(fields: &[DataField]) -> HashSet<i32> {
    fields
        .iter()
        .filter(|field| {
            field.id() == crate::spec::SEQUENCE_NUMBER_FIELD_ID
                || !is_system_projection_field(field.id())
        })
        .map(|field| field.id())
        .collect::<HashSet<_>>()
}

pub(super) fn projected_read_field_ids_with_predicates(
    read_type: Option<&[DataField]>,
    predicates: &[Predicate],
    table_fields: &[DataField],
) -> Option<HashSet<i32>> {
    let mut field_ids = projected_read_field_ids_from_fields(read_type?);
    let mut refs = Vec::new();
    for predicate in predicates {
        crate::arrow::residual::collect_predicate_leaf_refs(predicate, &mut refs);
    }
    for (name, index) in refs {
        if name == crate::spec::SEQUENCE_NUMBER_FIELD_NAME {
            // The version provider need not write any projected user column.
            field_ids.insert(crate::spec::SEQUENCE_NUMBER_FIELD_ID);
            continue;
        }
        // Not in `table_fields`, and excluded from this set anyway — files never
        // list it in `write_cols`.
        if crate::spec::is_row_tracking_column(name) {
            continue;
        }
        let Some(field) = table_fields.get(index) else {
            // A malformed predicate must not make scan planning discard files.
            return None;
        };
        if !is_system_projection_field(field.id()) {
            field_ids.insert(field.id());
        }
    }
    Some(field_ids)
}

pub(super) fn is_system_projection_field(field_id: i32) -> bool {
    matches!(
        field_id,
        crate::spec::ROW_ID_FIELD_ID
            | crate::spec::SEQUENCE_NUMBER_FIELD_ID
            | crate::spec::VALUE_KIND_FIELD_ID
    )
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn test_new_read_refuses_an_assembled_query_auth_handle_but_not_a_loaded_one() {
        let assembled = crate::table::query_auth_table();
        let err = assembled.new_read_builder().new_read().unwrap_err();
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("query-auth.enabled")),
            "{err:?}"
        );
        let loaded = crate::table::rest_query_auth_table().await;
        assert!(loaded.new_read_builder().new_read().is_ok());
    }

    use super::{PaimonReadBuilder, ReadBuilder, ReadBuilderKind};
    use crate::table::TableRead;
    mod test_utils {
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/test_utils.rs"));
    }

    use crate::catalog::Identifier;
    use crate::deletion_vector::DeletionVector;
    use crate::io::FileIOBuilder;
    use crate::spec::{
        BinaryRow, DataField, DataType, IntType, Predicate, PredicateBuilder, Schema, TableSchema,
        VarCharType,
    };
    use crate::table::{query_auth_table, DataSplitBuilder, DeletionFile, Table};
    use arrow_array::{Int32Array, RecordBatch};
    use bytes::Bytes;
    use futures::TryStreamExt;
    use roaring::RoaringBitmap;
    use std::collections::{HashMap, HashSet};
    use std::fs;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tempfile::tempdir;
    use test_utils::{local_file_path, test_data_file, write_int_parquet_file};

    fn paimon_builder<'a, 'b>(builder: &'b ReadBuilder<'a>) -> &'b PaimonReadBuilder<'a> {
        match &builder.kind {
            ReadBuilderKind::Paimon(inner) => inner,
            ReadBuilderKind::Format(_) => panic!("expected Paimon read builder"),
        }
    }

    fn collect_int_column(batches: &[RecordBatch], column_name: &str) -> Vec<i32> {
        batches
            .iter()
            .flat_map(|batch| {
                let column_index = batch.schema().index_of(column_name).unwrap();
                let array = batch.column(column_index);
                let values = array.as_any().downcast_ref::<Int32Array>().unwrap();
                (0..values.len())
                    .map(|index| values.value(index))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    async fn write_test_deletion_file(
        file_io: &crate::io::FileIO,
        path: &str,
        deleted_rows: &[u32],
    ) -> DeletionFile {
        let bitmap = deleted_rows.iter().copied().collect::<RoaringBitmap>();
        let bytes = DeletionVector::from_bitmap(bitmap)
            .serialize_to_bytes()
            .unwrap();
        let bitmap_length = i32::from_be_bytes(bytes[0..4].try_into().unwrap());
        file_io
            .new_output(path)
            .unwrap()
            .write(Bytes::from(bytes))
            .await
            .unwrap();

        DeletionFile::new(
            path.to_string(),
            0,
            bitmap_length as i64,
            Some(deleted_rows.len() as i64),
        )
    }

    fn row_id_table(row_tracking: bool, data_evolution: bool) -> Table {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let mut builder = Schema::builder()
            .column("dt", DataType::VarChar(VarCharType::string_type()))
            .column("id", DataType::Int(IntType::new()))
            .partition_keys(["dt"]);
        if row_tracking {
            builder = builder.option("row-tracking.enabled", "true");
        }
        if data_evolution {
            builder = builder.option("data-evolution.enabled", "true");
        }
        Table::new(
            file_io,
            Identifier::new("default", "t"),
            "/tmp/test-read-builder-rowid".to_string(),
            TableSchema::new(0, &builder.build().unwrap()),
            None,
        )
    }

    fn simple_table() -> Table {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("dt", DataType::VarChar(VarCharType::string_type()))
                .column("id", DataType::Int(IntType::new()))
                .partition_keys(["dt"])
                .build()
                .unwrap(),
        );
        Table::new(
            file_io,
            Identifier::new("default", "t"),
            "/tmp/test-read-builder".to_string(),
            table_schema,
            None,
        )
    }

    #[test]
    fn test_with_empty_row_ranges_is_preserved() {
        let table = simple_table();
        let mut builder = table.new_read_builder();
        builder.with_row_ranges(Vec::new());

        assert_eq!(
            paimon_builder(&builder).effective_row_ranges(),
            Some(Vec::new())
        );
    }

    #[tokio::test]
    async fn test_format_table_rejects_row_ranges() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("type", "format-table")
            .option("file.format", "parquet")
            .build()
            .unwrap();
        let table = Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "format_t"),
            "memory:/format_t".to_string(),
            TableSchema::new(0, &schema),
            None,
        );

        let mut builder = table.new_read_builder();
        builder.with_row_ranges(Vec::new());
        let error = builder.new_scan().plan().await.unwrap_err();
        assert!(
            matches!(error, crate::Error::Unsupported { ref message } if message.contains("format tables"))
        );

        let error = table
            .new_read_builder()
            .new_scan()
            .with_row_ranges(Vec::new())
            .plan()
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::Error::Unsupported { ref message } if message.contains("format tables"))
        );

        // `new_read` must reject too: a caller that skips planning would otherwise
        // read every row instead of the requested ranges.
        let mut builder = table.new_read_builder();
        builder.with_row_ranges(Vec::new());
        let error = builder.new_read().unwrap_err();
        assert!(
            matches!(error, crate::Error::Unsupported { ref message } if message.contains("format tables"))
        );
    }

    fn dv_pk_table(table_path: &str, merge_engine: &str) -> Table {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", merge_engine)
                .option("deletion-vectors.enabled", "true")
                .build()
                .unwrap(),
        );
        Table::new(
            file_io,
            Identifier::new("default", "partial_update_dv_t"),
            table_path.to_string(),
            table_schema,
            None,
        )
    }

    async fn read_compacted_dv_table(merge_engine: &str, merge_on_read: bool) -> Vec<RecordBatch> {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        let index_dir = tempdir.path().join("index");
        fs::create_dir_all(&bucket_dir).unwrap();
        fs::create_dir_all(&index_dir).unwrap();

        let data_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(
            &data_path,
            vec![("id", vec![1, 2, 3]), ("value", vec![10, 20, 30])],
            None,
        );
        let file_size = fs::metadata(&data_path).unwrap().len() as i64;
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let deletion_file =
            write_test_deletion_file(&file_io, &local_file_path(&index_dir.join("dv")), &[1]).await;

        let table = dv_pk_table(&table_path, merge_engine);
        let table = if merge_on_read {
            table.copy_with_options(HashMap::from([(
                "deletion-vectors.merge-on-read".to_string(),
                "true".to_string(),
            )]))
        } else {
            table
        };
        let mut data_file =
            test_data_file::<crate::spec::DataFileMeta>("data.parquet", 3, file_size);
        data_file.delete_row_count = Some(0);
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![data_file])
            .with_data_deletion_files(vec![Some(deletion_file)])
            .build()
            .unwrap();

        TableRead::new(&table, table.schema().fields().to_vec(), Vec::new())
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
    }

    #[test]
    fn test_read_fails_closed_when_query_auth_enabled() {
        let table = query_auth_table();
        // An assembled handle is refused at construction; a loaded one at the read.
        let err = match table.new_read_builder().new_read() {
            Err(err) => err,
            Ok(read) => ungranted_read_error(&read),
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message } if message.contains("query-auth.enabled")),
            "reading a query-auth.enabled table without a grant must fail closed"
        );
    }

    fn ungranted_read_error(read: &crate::table::TableRead<'_>) -> crate::Error {
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("memory:/t/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(Vec::new())
            .build()
            .unwrap();
        match read.to_arrow(&[split]) {
            Ok(_) => panic!("reading without a grant must fail closed"),
            Err(err) => err,
        }
    }

    #[test]
    fn test_dynamic_option_cannot_disable_query_auth() {
        // Copying the table with the option off must not weaken a stored `true`.
        let table = query_auth_table().copy_with_options(HashMap::from([(
            "query-auth.enabled".to_string(),
            "false".to_string(),
        )]));
        // An assembled handle is refused at construction; a loaded one at the read.
        let err = match table.new_read_builder().new_read() {
            Err(err) => err,
            Ok(read) => ungranted_read_error(&read),
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message } if message.contains("query-auth.enabled")),
            "a dynamic override must not disable query-auth"
        );
    }

    #[test]
    fn test_projected_read_field_ids_uses_projection_ids() {
        let read_type = vec![DataField::new(
            1,
            "id".to_string(),
            DataType::Int(IntType::new()),
        )];

        assert_eq!(
            super::projected_read_field_ids_from_fields(&read_type),
            HashSet::from([1])
        );
    }

    #[test]
    fn test_projected_read_field_ids_ignores_system_only_projection() {
        let read_type = vec![DataField::new(
            crate::spec::ROW_ID_FIELD_ID,
            crate::spec::ROW_ID_FIELD_NAME.to_string(),
            DataType::Int(IntType::new()),
        )];

        assert_eq!(
            super::projected_read_field_ids_from_fields(&read_type),
            HashSet::new()
        );
    }

    #[test]
    fn test_projected_read_field_ids_include_predicate_only_fields() {
        let fields = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "payload".to_string(), DataType::Int(IntType::new())),
        ];
        let read_type = &fields[..1];
        let predicate = PredicateBuilder::new(&fields).is_null("payload").unwrap();

        assert_eq!(
            super::projected_read_field_ids_with_predicates(Some(read_type), &[predicate], &fields),
            Some(HashSet::from([1, 2]))
        );
    }

    use crate::table::RowRange;

    fn row_id_leaf(op: crate::spec::PredicateOperator, v: i64) -> Predicate {
        crate::spec::row_id_leaf(op, vec![crate::spec::Datum::Long(v)])
    }

    #[test]
    fn test_replacing_a_filter_drops_the_range_it_derived() {
        use crate::spec::PredicateOperator;
        let table = row_id_table(true, false);
        let mut builder = PaimonReadBuilder::new(&table);

        builder.with_filter(row_id_leaf(PredicateOperator::Eq, 10));
        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(10, 10)])
        );

        builder.with_filter(
            PredicateBuilder::new(table.schema().fields())
                .equal("id", crate::spec::Datum::Int(7))
                .unwrap(),
        );
        assert_eq!(builder.effective_row_ranges(), None);
    }

    #[test]
    fn test_range_setters_do_not_consume_each_other() {
        use crate::spec::PredicateOperator;
        let table = row_id_table(true, false);
        let mut builder = PaimonReadBuilder::new(&table);

        builder.with_filter(row_id_leaf(PredicateOperator::GtEq, 10));
        builder.with_row_ranges(vec![RowRange::new(0, 20)]);
        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(10, 20)])
        );

        builder.with_row_ranges(vec![RowRange::new(0, 30)]);
        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(10, 30)])
        );

        builder.with_filter(
            PredicateBuilder::new(table.schema().fields())
                .equal("id", crate::spec::Datum::Int(7))
                .unwrap(),
        );
        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(0, 30)])
        );
    }

    #[test]
    fn test_an_explicit_range_survives_a_filter_replacement() {
        use crate::spec::PredicateOperator;
        let table = row_id_table(true, false);
        let mut builder = PaimonReadBuilder::new(&table);

        builder.with_row_ranges(vec![RowRange::new(0, 20)]);
        builder.with_filter(row_id_leaf(PredicateOperator::Eq, 10));
        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(10, 10)])
        );

        builder.with_filter(
            PredicateBuilder::new(table.schema().fields())
                .equal("id", crate::spec::Datum::Int(7))
                .unwrap(),
        );
        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(0, 20)])
        );
    }

    #[test]
    fn test_inexactly_extracted_row_id_conjuncts_stay_residuals() {
        use crate::spec::PredicateOperator;
        let table = row_id_table(true, false);
        let mut builder = PaimonReadBuilder::new(&table);

        let contradiction = Predicate::and(vec![
            row_id_leaf(PredicateOperator::Eq, 1),
            row_id_leaf(PredicateOperator::NotEq, 1),
        ]);
        builder.with_filter(contradiction);
        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(1, 1)])
        );
        assert_eq!(
            builder.scan_data_predicates(),
            vec![row_id_leaf(PredicateOperator::NotEq, 1)]
        );

        let mut exact = PaimonReadBuilder::new(&table);
        exact.with_filter(row_id_leaf(PredicateOperator::GtEq, 10));
        assert_eq!(
            exact.effective_row_ranges(),
            Some(vec![RowRange::new(10, i64::MAX)])
        );
        assert!(exact.scan_data_predicates().is_empty());
        assert_eq!(exact.new_read().unwrap().data_predicates().len(), 1);
    }

    #[test]
    fn test_a_mixed_conjunct_is_never_replaced_by_ranges() {
        use crate::spec::{Datum, PredicateOperator};
        let table = row_id_table(true, false);
        let pb = PredicateBuilder::new(table.schema().fields());
        let disjunction = Predicate::or(vec![
            Predicate::and(vec![
                row_id_leaf(PredicateOperator::Eq, 1),
                pb.equal("id", Datum::Int(7)).unwrap(),
            ]),
            pb.equal("dt", Datum::String("x".into())).unwrap(),
        ]);
        let mut builder = PaimonReadBuilder::new(&table);
        builder.with_filter(Predicate::and(vec![
            row_id_leaf(PredicateOperator::GtEq, 10),
            disjunction.clone(),
        ]));

        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(10, i64::MAX)])
        );
        assert_eq!(builder.scan_data_predicates(), vec![disjunction]);
    }

    #[test]
    fn test_a_nested_empty_row_id_branch_does_not_widen_the_ranges() {
        use crate::spec::PredicateOperator;
        let table = row_id_table(true, false);
        let unsatisfiable = Predicate::or(vec![
            row_id_leaf(PredicateOperator::Gt, i64::MAX),
            row_id_leaf(PredicateOperator::Lt, 0),
        ]);
        let mut builder = PaimonReadBuilder::new(&table);
        builder.with_filter(Predicate::or(vec![
            Predicate::and(vec![row_id_leaf(PredicateOperator::Eq, 6), unsatisfiable]),
            row_id_leaf(PredicateOperator::Eq, 7),
        ]));

        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(7, 7)])
        );
        assert!(builder.scan_data_predicates().is_empty());
        assert_eq!(builder.new_read().unwrap().data_predicates().len(), 1);
    }

    #[test]
    fn test_a_format_table_rejects_a_row_id_filter() {
        use crate::spec::PredicateOperator;
        let file_io = FileIOBuilder::new("memory").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("type", "format-table")
                .option("file.format", "parquet")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "ft"),
            "memory:/ft".to_string(),
            table_schema,
            None,
        );
        let mut builder = ReadBuilder::new(&table);
        builder.with_filter(row_id_leaf(PredicateOperator::NotEq, 5));
        let err = builder
            .new_read()
            .unwrap()
            .to_arrow(&[])
            .err()
            .expect("a _ROW_ID filter must be rejected");

        assert!(matches!(err, crate::Error::Unsupported { .. }));
    }

    #[test]
    fn test_an_empty_row_id_disjunction_stays_a_residual() {
        use crate::spec::PredicateOperator;
        let table = row_id_table(true, false);
        let unsatisfiable = Predicate::or(vec![
            row_id_leaf(PredicateOperator::Gt, i64::MAX),
            row_id_leaf(PredicateOperator::Lt, 0),
        ]);
        let mut builder = PaimonReadBuilder::new(&table);
        builder.with_filter(Predicate::and(vec![
            row_id_leaf(PredicateOperator::Eq, 5),
            unsatisfiable.clone(),
        ]));

        assert_eq!(builder.effective_row_ranges(), Some(Vec::new()));
        assert_eq!(builder.scan_data_predicates(), vec![unsatisfiable]);
    }

    #[test]
    fn test_extraction_needs_a_table_whose_files_carry_row_ids() {
        use crate::spec::PredicateOperator;
        let plain_table = row_id_table(false, false);
        let mut plain = PaimonReadBuilder::new(&plain_table);
        plain.with_filter(row_id_leaf(PredicateOperator::GtEq, 102));
        assert_eq!(
            plain.effective_row_ranges(),
            None,
            "nothing to derive ranges from"
        );
        assert_eq!(
            plain.filter.data_predicates.len(),
            1,
            "the conjunct must stay so the read can reject it"
        );

        for (row_tracking, data_evolution) in [(true, false), (true, true)] {
            let table = row_id_table(row_tracking, data_evolution);
            let mut builder = PaimonReadBuilder::new(&table);
            builder.with_filter(row_id_leaf(PredicateOperator::GtEq, 102));
            assert_eq!(
                builder.effective_row_ranges(),
                Some(vec![RowRange::new(102, i64::MAX)]),
                "row_tracking={row_tracking} data_evolution={data_evolution}"
            );
            assert!(builder.scan_data_predicates().is_empty());
            assert_eq!(builder.new_read().unwrap().data_predicates().len(), 1);
        }
    }

    #[test]
    fn test_an_explicit_range_intersects_a_derived_one() {
        use crate::spec::PredicateOperator;
        let table = row_id_table(true, false);
        let mut builder = PaimonReadBuilder::new(&table);
        builder.with_filter(Predicate::or(vec![
            row_id_leaf(PredicateOperator::Eq, 1),
            row_id_leaf(PredicateOperator::Eq, 8),
        ]));
        assert!(
            builder.scan_data_predicates().is_empty(),
            "handed to ranges"
        );

        builder.with_row_ranges(vec![RowRange::new(0, 5)]);

        assert_eq!(
            builder.effective_row_ranges(),
            Some(vec![RowRange::new(1, 1)]),
            "row 8 is outside the explicit range, row 1 satisfies both"
        );
    }

    #[test]
    fn test_row_id_filter_never_projects_onto_a_partition_key() {
        let table = simple_table();
        let row_id = crate::spec::row_id_leaf(
            crate::spec::PredicateOperator::GtEq,
            vec![crate::spec::Datum::Long(10)],
        );

        let (partition_predicate, data_predicates) =
            super::split_scan_predicates(&table, row_id.clone());
        assert_eq!(partition_predicate, None);
        assert_eq!(data_predicates, vec![row_id.clone()]);

        assert!(!ReadBuilder::new(&table).is_exact_filter_pushdown(&row_id));
    }

    #[test]
    fn test_projected_read_field_ids_ignore_system_predicate_fields() {
        let fields = vec![
            DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(2, "payload".to_string(), DataType::Int(IntType::new())),
        ];
        let read_type = &fields[1..];
        let row_id = crate::spec::row_id_leaf(
            crate::spec::PredicateOperator::Eq,
            vec![crate::spec::Datum::Long(1)],
        );

        assert_eq!(
            super::projected_read_field_ids_with_predicates(Some(read_type), &[row_id], &fields),
            Some(HashSet::from([2]))
        );
    }

    #[test]
    fn test_with_projection_validates_unknown_projection() {
        // A column that cannot match under any case sensitivity is an obvious
        // typo and is rejected early by with_projection (possible-validation).
        let table = simple_table();
        let mut builder = ReadBuilder::new(&table);
        let err = builder.with_projection(&["missing"]).unwrap_err();

        assert!(matches!(
            err,
            crate::Error::ColumnNotExist {
                full_name,
                column,
            } if full_name == "default.t" && column == "missing"
        ));
    }

    #[test]
    fn test_with_projection_validates_duplicate_projection() {
        // Resolution is deferred: the duplicate error surfaces at new_read().
        let table = simple_table();
        let mut builder = ReadBuilder::new(&table);
        builder.with_projection(&["id", "id"]).unwrap();
        let err = builder.new_read().unwrap_err();

        assert!(matches!(
            err,
            crate::Error::ConfigInvalid { message }
                if message.contains("Duplicate projection column 'id'")
        ));
    }

    fn mixed_case_table() -> Table {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("Name", DataType::VarChar(VarCharType::new(50).unwrap()))
                .build()
                .unwrap(),
        );
        Table::new(
            file_io,
            Identifier::new("default", "t"),
            "/tmp/test-read-builder-ci".to_string(),
            table_schema,
            None,
        )
    }

    #[test]
    fn test_read_builder_default_case_sensitive_rejects_wrong_case() {
        // Default (case-sensitive=true): a wrong-case projection must not resolve.
        // Resolution is deferred, so the error surfaces at new_read().
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        builder.with_projection(&["NAME"]).unwrap();
        let err = builder.new_read().unwrap_err();
        assert!(matches!(err, crate::Error::ColumnNotExist { .. }));
    }

    #[test]
    fn test_read_builder_with_case_sensitive_false_resolves_to_canonical() {
        // After with_case_sensitive(false), a wrong-case projection resolves to
        // the canonical schema field name.
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        builder
            .with_case_sensitive(false)
            .with_projection(&["nAmE"])
            .unwrap();
        let read_type = paimon_builder(&builder)
            .resolve_read_type()
            .unwrap()
            .unwrap();
        assert_eq!(read_type.len(), 1);
        assert_eq!(read_type[0].name(), "Name");
    }

    #[test]
    fn test_projection_then_case_sensitive_false_is_order_independent() {
        // with_projection BEFORE with_case_sensitive(false): the wrong-case name
        // still resolves case-insensitively because resolution is deferred.
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        builder.with_projection(&["name"]).unwrap();
        builder.with_case_sensitive(false);
        let read = builder.new_read().unwrap();
        assert_eq!(read.read_type().len(), 1);
        assert_eq!(read.read_type()[0].name(), "Name");
    }

    #[test]
    fn test_case_sensitive_false_then_projection_is_order_independent() {
        // with_case_sensitive(false) BEFORE with_projection: same result.
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        builder.with_case_sensitive(false);
        builder.with_projection(&["name"]).unwrap();
        let read = builder.new_read().unwrap();
        assert_eq!(read.read_type().len(), 1);
        assert_eq!(read.read_type()[0].name(), "Name");
    }

    #[test]
    fn test_default_case_sensitive_wrong_case_errors_at_new_read() {
        // Default (no with_case_sensitive) + wrong-case projection errors at read.
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        builder.with_projection(&["name"]).unwrap();
        let err = builder.new_read().unwrap_err();
        assert!(matches!(err, crate::Error::ColumnNotExist { .. }));
    }

    #[test]
    fn test_new_scan_defers_projection_error_to_new_read() {
        // Contract: new_scan is infallible — an unresolved projection degrades to
        // no projection pushdown (correct, less selective) rather than erroring,
        // while the same resolution surfaces the error from new_read.
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        builder.with_projection(&["name"]).unwrap(); // case-only match, default sensitive
        let _scan = builder.new_scan(); // must not panic / must succeed
        let err = builder.new_read().unwrap_err();
        assert!(matches!(err, crate::Error::ColumnNotExist { .. }));
    }

    #[test]
    fn test_case_only_match_passes_early_validation() {
        // Hybrid: a name matching only case-insensitively (`name` vs schema
        // `Name`) is NOT rejected by with_projection — its outcome depends on the
        // final case sensitivity, so it is deferred. Only names that cannot match
        // under any case sensitivity fail early (covered by
        // test_with_projection_validates_unknown_projection).
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        assert!(builder.with_projection(&["name"]).is_ok());
    }

    #[test]
    fn test_read_type_after_projection_wins() {
        // with_read_type after with_projection: the explicit read type wins and
        // the pending names projection is cleared.
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        builder.with_projection(&["id"]).unwrap();
        builder.with_read_type(vec![DataField::new(
            1,
            "Name".to_string(),
            DataType::VarChar(VarCharType::new(50).unwrap()),
        )]);
        let read_type = paimon_builder(&builder)
            .resolve_read_type()
            .unwrap()
            .unwrap();
        assert_eq!(read_type.len(), 1);
        assert_eq!(read_type[0].name(), "Name");
    }

    #[test]
    fn test_projection_after_read_type_wins() {
        // with_projection after with_read_type: the names projection wins and the
        // explicit read type is cleared.
        let table = mixed_case_table();
        let mut builder = ReadBuilder::new(&table);
        builder.with_read_type(vec![DataField::new(
            1,
            "Name".to_string(),
            DataType::VarChar(VarCharType::new(50).unwrap()),
        )]);
        builder.with_projection(&["id"]).unwrap();
        let read_type = paimon_builder(&builder)
            .resolve_read_type()
            .unwrap()
            .unwrap();
        assert_eq!(read_type.len(), 1);
        assert_eq!(read_type[0].name(), "id");
    }

    fn ci_fields() -> Vec<DataField> {
        vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "Name".to_string(),
                DataType::VarChar(VarCharType::new(50).unwrap()),
            ),
        ]
    }

    #[test]
    fn test_resolve_projection_case_sensitive_exact() {
        // Default (case-sensitive): exact names resolve, wrong case does not.
        let out = super::resolve_projected_fields(
            "db.t".to_string(),
            &ci_fields(),
            &["Name".into()],
            true,
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].name(), "Name");

        let err = super::resolve_projected_fields(
            "db.t".to_string(),
            &ci_fields(),
            &["NAME".into()],
            true,
        )
        .unwrap_err();
        assert!(matches!(err, crate::Error::ColumnNotExist { .. }));
    }

    #[test]
    fn test_resolve_projection_case_insensitive_matches_and_keeps_canonical() {
        // Case-insensitive: wrong-case request resolves to the canonical field.
        let out = super::resolve_projected_fields(
            "db.t".to_string(),
            &ci_fields(),
            &["nAmE".into()],
            false,
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].name(), "Name", "canonical schema name is preserved");
        assert_eq!(out[0].id(), 1);
    }

    #[test]
    fn test_resolve_projection_case_insensitive_ambiguous_errors() {
        let fields = vec![
            DataField::new(0, "Col".to_string(), DataType::Int(IntType::new())),
            DataField::new(1, "col".to_string(), DataType::Int(IntType::new())),
        ];
        let err =
            super::resolve_projected_fields("db.t".to_string(), &fields, &["COL".into()], false)
                .unwrap_err();
        assert!(matches!(err, crate::Error::ConfigInvalid { .. }));
    }

    #[test]
    fn test_metadata_projection_case_insensitive_collision_is_ambiguous() {
        for (user, metadata) in [
            ("_sequence_number", "_SEQUENCE_NUMBER"),
            ("_row_id", "_ROW_ID"),
        ] {
            let untracked = TableSchema::new(
                0,
                &Schema::builder()
                    .column(user, DataType::Int(IntType::new()))
                    .build()
                    .unwrap(),
            );
            let tracked = untracked.copy_with_options(HashMap::from([(
                "row-tracking.enabled".into(),
                "true".into(),
            )]));
            let fields = tracked.fields_with_read_metadata();
            let metadata_fields = fields
                .iter()
                .filter(|field| field.id() != 0)
                .cloned()
                .collect::<Vec<_>>();
            for name in [user, metadata] {
                let err =
                    super::resolve_projected_fields("db.t".into(), &fields, &[name.into()], false)
                        .unwrap_err();
                assert!(
                    matches!(err, crate::Error::ConfigInvalid { message } if message.contains("Ambiguous"))
                );
                let resolved = super::resolve_projected_fields(
                    "db.t".into(),
                    &metadata_fields,
                    &[name.into()],
                    false,
                )
                .unwrap();
                assert_eq!(resolved[0].name(), metadata);
                let resolved = super::resolve_projected_fields(
                    "db.t".into(),
                    &untracked.fields_with_read_metadata(),
                    &[name.into()],
                    false,
                )
                .unwrap();
                assert_eq!(resolved[0].name(), user);
                assert_eq!(resolved[0].id(), 0);
            }
            let fields = super::resolve_projected_fields(
                "db.t".into(),
                &fields,
                &[user.into(), metadata.into()],
                true,
            )
            .unwrap();
            assert_eq!(fields[0].id(), 0);
            assert_ne!(fields[1].id(), 0);
        }
    }

    #[test]
    fn test_resolve_projection_case_insensitive_dedups_by_folded_name() {
        // With case-insensitive matching, `["Name","name"]` both resolve to the
        // canonical `Name` field, so it must be flagged as a duplicate rather
        // than returning the column twice.
        let err = super::resolve_projected_fields(
            "db.t".to_string(),
            &ci_fields(),
            &["Name".into(), "name".into()],
            false,
        )
        .unwrap_err();
        assert!(matches!(err, crate::Error::ConfigInvalid { message }
            if message.contains("Duplicate projection column")));

        // A single request still resolves cleanly.
        let out = super::resolve_projected_fields(
            "db.t".to_string(),
            &ci_fields(),
            &["Name".into()],
            false,
        )
        .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].name(), "Name");
    }

    #[test]
    fn test_exact_filter_pushdown_is_true_for_partition_only_filter() {
        let table = simple_table();
        let predicate = PredicateBuilder::new(table.schema().fields())
            .equal("dt", crate::spec::Datum::String("2024-01-01".to_string()))
            .unwrap();

        let builder = table.new_read_builder();

        assert!(builder.is_exact_filter_pushdown(&predicate));
    }

    #[test]
    fn test_exact_filter_pushdown_is_false_for_data_filter() {
        let table = simple_table();
        let predicate = PredicateBuilder::new(table.schema().fields())
            .greater_than("id", crate::spec::Datum::Int(1))
            .unwrap();

        let builder = table.new_read_builder();

        assert!(!builder.is_exact_filter_pushdown(&predicate));
    }

    #[tokio::test]
    async fn test_new_read_pushes_filter_to_reader_when_filter_column_not_projected() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(
            &parquet_path,
            vec![("id", vec![1, 2, 3, 4]), ("value", vec![1, 2, 20, 30])],
            Some(2),
        );
        let file_size = fs::metadata(&parquet_path).unwrap().len() as i64;

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 4, file_size)])
            .build()
            .unwrap();

        let predicate = PredicateBuilder::new(table.schema().fields())
            .greater_or_equal("value", crate::spec::Datum::Int(10))
            .unwrap();

        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_column(&batches, "id"), vec![3, 4]);
    }

    #[tokio::test]
    async fn test_direct_table_read_with_filter_pushes_filter_to_reader() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(
            &parquet_path,
            vec![("id", vec![1, 2, 3, 4]), ("value", vec![1, 2, 20, 30])],
            Some(2),
        );
        let file_size = fs::metadata(&parquet_path).unwrap().len() as i64;

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 4, file_size)])
            .build()
            .unwrap();

        let predicate = PredicateBuilder::new(table.schema().fields())
            .greater_or_equal("value", crate::spec::Datum::Int(10))
            .unwrap();
        let read = TableRead::new(&table, vec![table.schema().fields()[0].clone()], Vec::new())
            .with_filter(predicate);
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_column(&batches, "id"), vec![3, 4]);
    }

    #[tokio::test]
    async fn test_direct_raw_read_falls_back_when_external_row_filter_fails() {
        #[derive(Debug)]
        struct CountingFactory(Arc<AtomicUsize>);

        impl crate::arrow::RowFilterFactory for CountingFactory {
            fn create(
                &self,
                _context: crate::arrow::RowFilterContext<'_>,
            ) -> crate::Result<Vec<Box<dyn crate::arrow::RowFilter>>> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Err(crate::Error::UnexpectedError {
                    message: "test decoder-filter failure".to_string(),
                    source: None,
                })
            }
        }

        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();
        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(&parquet_path, vec![("id", vec![1, 2])], None);
        let file_size = fs::metadata(&parquet_path).unwrap().len() as i64;

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 2, file_size)])
            .build()
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));

        let batches = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new())
            .with_row_filter_factory(Arc::new(CountingFactory(Arc::clone(&calls))))
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert_eq!(collect_int_column(&batches, "id"), vec![1, 2]);
    }

    #[tokio::test]
    async fn test_new_read_row_filter_filters_rows_within_matching_row_group() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(
            &parquet_path,
            vec![("id", vec![1, 2, 3, 4]), ("value", vec![5, 20, 30, 40])],
            Some(2),
        );
        let file_size = fs::metadata(&parquet_path).unwrap().len() as i64;

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 4, file_size)])
            .build()
            .unwrap();

        let predicate = PredicateBuilder::new(table.schema().fields())
            .greater_or_equal("value", crate::spec::Datum::Int(10))
            .unwrap();

        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_column(&batches, "id"), vec![2, 3, 4]);
    }

    /// Real-path regression: an `Or` predicate must be applied exactly through the
    /// public ReadBuilder/TableRead path. The data predicate set is no longer
    /// pruned before the reader, so the residual pass receives the full `Or` and
    /// filters exactly. Single row group so stats pruning cannot exclude anything.
    #[tokio::test]
    async fn test_new_read_applies_or_predicate_exactly_via_public_path() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        let parquet_path = bucket_dir.join("data.parquet");
        write_int_parquet_file(
            &parquet_path,
            vec![("id", vec![1, 2, 3, 4]), ("value", vec![5, 20, 30, 40])],
            None,
        );
        let file_size = fs::metadata(&parquet_path).unwrap().len() as i64;

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );

        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 4, file_size)])
            .build()
            .unwrap();

        // id = 1 OR value = 40  ->  rows {id=1} and {id=4}.
        let pb = PredicateBuilder::new(table.schema().fields());
        let predicate = crate::spec::Predicate::or(vec![
            pb.equal("id", crate::spec::Datum::Int(1)).unwrap(),
            pb.equal("value", crate::spec::Datum::Int(40)).unwrap(),
        ]);

        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_column(&batches, "id"), vec![1, 4]);
    }

    #[tokio::test]
    async fn test_reader_pruning_ignores_partition_conjuncts() {
        let tempdir = tempdir().unwrap();
        let table_path = local_file_path(tempdir.path());
        let bucket_dir = tempdir.path().join("dt=2024-01-01").join("bucket-0");
        fs::create_dir_all(&bucket_dir).unwrap();

        write_int_parquet_file(
            &bucket_dir.join("data.parquet"),
            vec![("id", vec![1, 2, 3, 4]), ("value", vec![1, 2, 20, 30])],
            Some(2),
        );
        let file_size = fs::metadata(bucket_dir.join("data.parquet")).unwrap().len() as i64;

        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("dt", DataType::VarChar(VarCharType::string_type()))
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .partition_keys(["dt"])
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            table_path,
            table_schema,
            None,
        );

        let mut partition = crate::spec::BinaryRowBuilder::new(1);
        partition.write_string(0, "2024-01-01");
        let split = DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(partition.build())
            .with_bucket(0)
            .with_bucket_path(local_file_path(&bucket_dir))
            .with_total_buckets(1)
            .with_data_files(vec![test_data_file("data.parquet", 4, file_size)])
            .build()
            .unwrap();

        let predicate = Predicate::and(vec![
            PredicateBuilder::new(table.schema().fields())
                .equal("dt", crate::spec::Datum::String("2024-01-01".to_string()))
                .unwrap(),
            PredicateBuilder::new(table.schema().fields())
                .greater_or_equal("value", crate::spec::Datum::Int(10))
                .unwrap(),
        ]);

        let mut builder = table.new_read_builder();
        builder
            .with_projection(&["id"])
            .unwrap()
            .with_filter(predicate);
        let read = builder.new_read().unwrap();
        let batches = read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(collect_int_column(&batches, "id"), vec![3, 4]);
    }

    #[test]
    fn test_with_filter_extracts_row_id_ranges() {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            "/tmp/test".to_string(),
            table_schema,
            None,
        );

        let mut builder = table.new_read_builder();
        let filter = Predicate::and(vec![
            Predicate::Leaf {
                column: crate::spec::ROW_ID_FIELD_NAME.to_string(),
                index: 0,
                data_type: DataType::BigInt(crate::spec::BigIntType::new()),
                op: crate::spec::PredicateOperator::GtEq,
                literals: vec![crate::spec::Datum::Long(10)],
            },
            Predicate::Leaf {
                column: crate::spec::ROW_ID_FIELD_NAME.to_string(),
                index: 0,
                data_type: DataType::BigInt(crate::spec::BigIntType::new()),
                op: crate::spec::PredicateOperator::LtEq,
                literals: vec![crate::spec::Datum::Long(20)],
            },
            PredicateBuilder::new(table.schema().fields())
                .equal("value", crate::spec::Datum::Int(42))
                .unwrap(),
        ]);
        builder.with_filter(filter);

        // _ROW_ID predicates should be extracted into row_ranges
        let inner = paimon_builder(&builder);
        assert!(inner.effective_row_ranges().is_some());
        let ranges = inner.effective_row_ranges().unwrap();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].from(), 10);
        assert_eq!(ranges[0].to(), 20);

        // Only scan predicates omit exact ranges. Independent readers retain
        // the full filter even when their supplied splits were not filtered.
        assert!(inner
            .filter
            .data_predicates
            .iter()
            .any(super::super::row_id_predicate::references_row_id));
        let scan_predicates = inner.scan_data_predicates();
        assert!(!scan_predicates.is_empty());
        for p in &scan_predicates {
            if let Predicate::Leaf { column, .. } = p {
                assert_ne!(column, crate::spec::ROW_ID_FIELD_NAME);
            }
        }
    }

    #[test]
    fn test_with_filter_skips_extraction_when_row_ranges_set() {
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let table = Table::new(
            file_io,
            Identifier::new("default", "t"),
            "/tmp/test".to_string(),
            table_schema,
            None,
        );

        let mut builder = table.new_read_builder();
        builder.with_row_ranges(vec![crate::table::source::RowRange::new(0, 5)]);

        let filter = Predicate::Leaf {
            column: crate::spec::ROW_ID_FIELD_NAME.to_string(),
            index: 0,
            data_type: DataType::BigInt(crate::spec::BigIntType::new()),
            op: crate::spec::PredicateOperator::GtEq,
            literals: vec![crate::spec::Datum::Long(10)],
        };
        builder.with_filter(filter);

        // Explicit row_ranges should be preserved, not overwritten
        let ranges = paimon_builder(&builder).effective_row_ranges().unwrap();
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].from(), 0);
        assert_eq!(ranges[0].to(), 5);
    }

    #[tokio::test]
    async fn test_direct_table_read_reads_compacted_partial_update_with_deletion_vectors() {
        let batches = read_compacted_dv_table("partial-update", false).await;

        assert_eq!(collect_int_column(&batches, "id"), vec![1, 3]);
        assert_eq!(collect_int_column(&batches, "value"), vec![10, 30]);
    }

    #[tokio::test]
    async fn test_direct_table_read_reads_compacted_aggregation_with_deletion_vectors() {
        let batches = read_compacted_dv_table("aggregation", false).await;

        assert_eq!(collect_int_column(&batches, "id"), vec![1, 3]);
        assert_eq!(collect_int_column(&batches, "value"), vec![10, 30]);
    }

    #[tokio::test]
    async fn test_direct_table_read_supports_partial_update_and_aggregation_dv_merge_on_read() {
        for engine in ["partial-update", "aggregation"] {
            let batches = read_compacted_dv_table(engine, true).await;
            assert_eq!(collect_int_column(&batches, "id"), vec![1, 3]);
            assert_eq!(collect_int_column(&batches, "value"), vec![10, 30]);
        }
    }
}
