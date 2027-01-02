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

use super::blob_resolver::BlobReadLimiter;
use super::data_evolution_reader::{BlobViewCatalog, BlobViewResolver, DataEvolutionReader};
use super::data_file_reader::{DataFileReadTiming, DataFileReader};
use super::dedicated_format_file_writer::is_blob_or_video_file_name;
use super::format_table_read::FormatTableRead;
use super::incremental_scan::{IncrementalPlan, IncrementalScanMode, IncrementalSplit};
use super::kv_file_reader::{KeyValueFileReader, KeyValueReadConfig};
use super::object_table_read::ObjectTableRead;
use super::read_builder::{projected_read_field_ids_with_predicates, split_scan_predicates};
use super::{ArrowRecordBatchStream, Table};
use crate::arrow::format::blob::DEFAULT_BLOB_READ_PARALLELISM;
use crate::arrow::format::MosaicPrefetchOptions;
use crate::arrow::ReadBudget;
use crate::resource::ResourceContext;
use crate::spec::{
    BigIntType, CoreOptions, DataField, DataType, MergeEngine, Predicate, TinyIntType,
    ROW_KIND_FIELD_ID, ROW_KIND_FIELD_NAME, SEQUENCE_NUMBER_FIELD_ID, SEQUENCE_NUMBER_FIELD_NAME,
    VALUE_KIND_FIELD_ID, VALUE_KIND_FIELD_NAME,
};
use crate::DataSplit;
use arrow_array::{
    builder::StringBuilder, Array, ArrayRef, FixedSizeListArray, ListArray, MapArray, RecordBatch,
    RecordBatchOptions, StringArray, StructArray,
};
use arrow_schema::Schema as ArrowSchema;
use arrow_select::interleave::interleave;
use futures::{stream, StreamExt, TryStreamExt};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::sync::Arc;

#[cfg(feature = "internal-api")]
#[path = "index_batch.rs"]
pub(super) mod index_batch;

#[path = "scored_split_read.rs"]
mod scored_split;

#[path = "audit_log_table/read.rs"]
mod audit;
pub use audit::AuditLogRead;

pub(super) const MAX_MERGE_INPUT_STREAMS: usize = 256;
const MAX_TOTAL_BLOB_READS: usize = 64;
const MAX_DESCRIPTOR_COALESCE_BYTES: usize = 32 * 1024 * 1024;

/// Combine whole batches in stream order, passing oversized batches through.
fn coalesce_batches(
    mut input: ArrowRecordBatchStream,
    target: usize,
    max_bytes: usize,
) -> ArrowRecordBatchStream {
    fn flush(pending: &mut Vec<RecordBatch>) -> crate::Result<RecordBatch> {
        if pending.len() == 1 {
            return Ok(pending.pop().unwrap());
        }
        let schema = pending[0].schema();
        arrow_select::concat::concat_batches(&schema, &std::mem::take(pending)).map_err(|err| {
            crate::Error::DataInvalid {
                message: format!("Failed to combine descriptor batches: {err}"),
                source: None,
            }
        })
    }

    Box::pin(async_stream::try_stream! {
        let mut pending = Vec::new();
        let (mut rows, mut bytes) = (0usize, 0usize);
        while let Some(result) = input.next().await {
            let batch = match result {
                Ok(batch) => batch,
                Err(error) => {
                    drop(input);
                    if !pending.is_empty() {
                        yield flush(&mut pending)?;
                    }
                    Err(error)?;
                    return;
                }
            };
            if batch.num_rows() == 0 {
                continue;
            }
            let size = batch.get_array_memory_size();
            if !pending.is_empty() && (size > max_bytes - bytes || batch.num_rows() > target - rows) {
                yield flush(&mut pending)?;
                rows = 0;
                bytes = 0;
            }
            if size >= max_bytes {
                yield batch;
                continue;
            }
            rows += batch.num_rows();
            bytes += size;
            pending.push(batch);
            if rows >= target || bytes == max_bytes {
                yield flush(&mut pending)?;
                rows = 0;
                bytes = 0;
            }
        }
        if !pending.is_empty() {
            yield flush(&mut pending)?;
        }
    })
}

fn reject_object_splits(splits: &[DataSplit]) -> crate::Result<()> {
    if splits.iter().any(|split| split.object_location().is_some()) {
        return Err(crate::Error::DataInvalid {
            message: "Object table splits require an object table reader".into(),
            source: None,
        });
    }
    Ok(())
}

/// Table read: reads data from splits (e.g. produced by [TableScan::plan]).
///
/// Reference: [pypaimon PythonTableRead](https://github.com/apache/paimon-rust/blob/main/paimon-python/pypaimon/execution/python/read/table_read.py)
#[derive(Debug, Clone)]
pub struct TableRead<'a> {
    kind: TableReadKind<'a>,
    pub(super) snapshot: Option<super::ReadSnapshot>,
    pub(super) full_scan: bool,
    parallelism: usize,
    ordered: bool,
}

#[derive(Debug, Clone)]
enum TableReadKind<'a> {
    Paimon(PaimonTableRead<'a>),
    Format(FormatTableRead<'a>),
    Object(ObjectTableRead<'a>),
}

pub(super) fn configured_parquet_read_budget(table: &Table) -> crate::Result<Arc<ReadBudget>> {
    let options = table.schema().core_options();
    Ok(Arc::new(ReadBudget::new(
        options.parquet_row_group_parallelism()?,
        options.parquet_row_group_max_inflight_bytes()?,
    )?))
}

pub(crate) fn configured_mosaic_prefetch(table: &Table) -> crate::Result<MosaicPrefetchOptions> {
    let options = table.schema().core_options();
    Ok(MosaicPrefetchOptions {
        row_groups: options.mosaic_read_prefetch_row_groups()?,
        max_bytes: usize::try_from(options.mosaic_read_prefetch_max_bytes()?).unwrap_or(usize::MAX),
    })
}

impl<'a> TableRead<'a> {
    /// Internal mutation readers need stable row IDs to match and preserve
    /// original rows. This does not authorize a read: every split must still
    /// carry a whole-table unrestricted grant issued to this exact handle.
    pub(super) fn for_update(mut self) -> Self {
        if let TableReadKind::Paimon(read) = &mut self.kind {
            read.update_read = true;
        }
        self
    }

    /// Create a new TableRead with a specific read type (projected fields).
    pub fn new(
        table: &'a Table,
        read_type: Vec<DataField>,
        data_predicates: Vec<Predicate>,
    ) -> Self {
        if table.object_table().is_some() {
            Self {
                snapshot: None,
                full_scan: false,
                kind: TableReadKind::Object(ObjectTableRead {
                    table,
                    fields: read_type,
                    predicates: data_predicates,
                    limit: None,
                }),
                parallelism: 1,
                ordered: false,
            }
        } else if table.is_format_table() {
            Self::new_format(table, read_type, data_predicates, None)
        } else {
            Self {
                snapshot: None,
                full_scan: false,
                kind: TableReadKind::Paimon(PaimonTableRead::new(
                    table,
                    read_type,
                    data_predicates,
                )),
                parallelism: 1,
                ordered: false,
            }
        }
    }

    pub(crate) fn new_format(
        table: &'a Table,
        read_type: Vec<DataField>,
        data_predicates: Vec<Predicate>,
        limit: Option<usize>,
    ) -> Self {
        Self {
            snapshot: None,
            full_scan: false,
            kind: TableReadKind::Format(FormatTableRead::new(
                table,
                read_type,
                data_predicates,
                limit,
            )),
            parallelism: 1,
            ordered: false,
        }
    }

    /// Schema (fields) that this read will produce.
    pub fn read_type(&self) -> &[DataField] {
        match &self.kind {
            TableReadKind::Paimon(read) => read.read_type(),
            TableReadKind::Format(read) => read.read_type(),
            TableReadKind::Object(read) => &read.fields,
        }
    }

    /// Data predicates for read-side pruning.
    pub fn data_predicates(&self) -> &[Predicate] {
        match &self.kind {
            TableReadKind::Paimon(read) => read.data_predicates(),
            TableReadKind::Format(read) => read.data_predicates(),
            TableReadKind::Object(read) => &read.predicates,
        }
    }

    /// Table for this read.
    pub fn table(&self) -> &Table {
        match &self.kind {
            TableReadKind::Paimon(read) => read.table(),
            TableReadKind::Format(read) => read.table(),
            TableReadKind::Object(read) => read.table,
        }
    }

    /// Share Parquet working-memory reservations with other consumers.
    ///
    /// Callers account for output batches they retain. Budget exhaustion is a
    /// terminal stream error. See [`ResourceContext`] for the accounting scope.
    pub fn with_resources(mut self, resources: ResourceContext) -> Self {
        match &mut self.kind {
            TableReadKind::Paimon(read) => read.resources = Some(resources),
            TableReadKind::Format(read) => read.with_resources(resources),
            TableReadKind::Object(_) => {}
        }
        self
    }

    /// Bound estimated Parquet byte-array output for automatic split reads.
    /// Unsupported layouts and ordered reads stay serial.
    #[cfg(any(test, feature = "internal-api"))]
    #[doc(hidden)]
    pub fn with_split_output_budget(mut self) -> Self {
        if let TableReadKind::Paimon(read) = &mut self.kind {
            read.budget_split_output = true;
        }
        self
    }

    /// Read independent splits concurrently, with at most one ready batch per worker.
    ///
    /// Applies to [`Self::to_arrow`] and [`Self::to_arrow_with_row_kind`] on
    /// Paimon tables. Incremental diff and audit readers keep their own execution.
    /// Multiple groups run on Tokio workers; poll parallel reads in a Tokio runtime.
    /// The default is one worker. All workers share the same Parquet resource
    /// budget. Reads that resolve BLOB values before a finite limit remain
    /// sequential so unused payloads are never fetched speculatively.
    ///
    /// For filtered Data Evolution batch scans projecting BLOB descriptors,
    /// `read.batch-size` above 1024 allows parallel workers' outputs to be
    /// combined before delivery. This can delay the first batch. Scans with a
    /// limit or shared resource context keep their original batch boundaries.
    pub fn with_parallelism(mut self, parallelism: usize) -> crate::Result<Self> {
        if parallelism == 0 {
            return Err(crate::Error::DataInvalid {
                message: "Read parallelism must be greater than zero".into(),
                source: None,
            });
        }
        self.parallelism = parallelism;
        Ok(self)
    }

    /// Control whether output follows the supplied split order.
    ///
    /// When true, batches follow the supplied split order while reads remain
    /// concurrent. When false (the default), ready split groups can emit first.
    /// Rows within a split keep that split reader's existing order in both modes.
    /// Ordered parallel reads disable background Parquet row-group prefetch so
    /// a later group cannot retain scheduling permits needed by an earlier one.
    /// Foreground reads still share memory admission from [`Self::with_resources`].
    /// With shared resources, ordered splits are read one at a time so a
    /// speculative split cannot exhaust the current split's memory.
    pub fn with_ordered(mut self, ordered: bool) -> Self {
        self.ordered = ordered;
        self
    }

    /// Compare external descriptors before resolving their payloads. Dedicated
    /// BLOB files (including nested values) still use the ordinary value reader.
    pub(super) fn defer_external_blobs(mut self) -> Self {
        if let TableReadKind::Paimon(read) = &mut self.kind {
            read.defer_external_blobs = true;
        }
        self
    }

    fn map_kind(mut self, map: impl FnOnce(TableReadKind<'a>) -> TableReadKind<'a>) -> Self {
        self.kind = map(self.kind);
        self
    }

    /// Set a filter predicate.
    pub fn with_filter(self, filter: Predicate) -> Self {
        self.map_kind(|kind| match kind {
            TableReadKind::Paimon(read) => TableReadKind::Paimon(read.with_filter(filter)),
            TableReadKind::Format(read) => TableReadKind::Format(read.with_filter(filter)),
            TableReadKind::Object(mut read) => {
                read.predicates.push(filter);
                TableReadKind::Object(read)
            }
        })
    }

    /// Ordinary partition conjuncts are evaluated against split metadata,
    /// since partition columns may be absent from physical data files. The
    /// predicate uses partition-row indices, not table-field indices.
    pub(crate) fn with_partition_predicate(self, predicate: Option<Predicate>) -> Self {
        self.map_kind(|kind| match kind {
            TableReadKind::Paimon(read) => {
                TableReadKind::Paimon(read.with_partition_predicate(predicate))
            }
            other => other,
        })
    }

    /// Set the maximum number of concurrent BLOB range reads across split workers.
    /// Workers divide this limit evenly, so some capacity may remain unused.
    pub fn with_blob_parallelism(self, blob_parallelism: usize) -> crate::Result<Self> {
        if blob_parallelism == 0 {
            return Err(crate::Error::DataInvalid {
                message: "BLOB read parallelism must be greater than zero".to_string(),
                source: None,
            });
        }
        Ok(self.map_kind(|kind| match kind {
            TableReadKind::Paimon(read) => {
                TableReadKind::Paimon(read.with_blob_parallelism(blob_parallelism))
            }
            TableReadKind::Format(read) => {
                TableReadKind::Format(read.with_blob_parallelism(blob_parallelism))
            }
            other => other,
        }))
    }

    /// Pass the limit to Data Evolution and primary-key readers. These paths
    /// apply it after merging/filtering and before output BLOB resolution.
    pub(crate) fn with_limit(self, limit: Option<usize>) -> Self {
        self.map_kind(|kind| match kind {
            TableReadKind::Paimon(mut read) => {
                read.limit = limit;
                TableReadKind::Paimon(read)
            }
            TableReadKind::Object(mut read) => {
                read.limit = limit;
                TableReadKind::Object(read)
            }
            other => other,
        })
    }

    /// Attach an engine-specific Parquet decoder-filter factory.
    ///
    /// The hook is used only by schema-identical raw reads. Callers must still
    /// enforce the expression after the scan because an individual file may not
    /// be able to build a decoder filter. A `query-auth.enabled` read refuses it.
    pub fn with_row_filter_factory(self, factory: Arc<dyn crate::arrow::RowFilterFactory>) -> Self {
        self.map_kind(|kind| match kind {
            TableReadKind::Paimon(read) => {
                TableReadKind::Paimon(read.with_row_filter_factory(factory))
            }
            TableReadKind::Format(read) => {
                TableReadKind::Format(read.with_row_filter_factory(factory))
            }
            other => other,
        })
    }

    /// Override the Parquet resource budget shared by this read.
    #[doc(hidden)]
    pub fn with_parquet_read_budget(self, budget: Arc<ReadBudget>) -> Self {
        self.map_kind(|kind| match kind {
            TableReadKind::Paimon(read) => {
                TableReadKind::Paimon(read.with_parquet_read_budget(budget))
            }
            TableReadKind::Format(read) => {
                TableReadKind::Format(read.with_parquet_read_budget(budget))
            }
            other => other,
        })
    }

    pub(crate) fn with_data_file_read_timing(self, timing: Arc<DataFileReadTiming>) -> Self {
        self.map_kind(|kind| match kind {
            TableReadKind::Paimon(read) => {
                TableReadKind::Paimon(read.with_data_file_read_timing(timing))
            }
            other => other,
        })
    }

    /// Restore catalog authorization for transported or externally planned splits.
    /// Bytes never grant access: obtain a fresh grant for this reader's columns.
    /// Captured rules must match it, or be retained under a current unrestricted
    /// whole-table grant (e.g. the policy was relaxed after planning).
    pub async fn authorize_splits(&self, splits: &[DataSplit]) -> crate::Result<Vec<DataSplit>> {
        use super::query_auth::{historical_rule_fields, leaf_names, unsupported, QueryAuthGrant};
        let required = self.table().schema().core_options().query_auth_enabled()
            || splits.iter().any(DataSplit::query_auth_required);
        if !required {
            return Ok(splits.to_vec());
        }
        let mutation = match &self.kind {
            TableReadKind::Paimon(read) if read.update_read => Some(read),
            _ => None,
        };
        // Empty mutation batches carry no live grant. They still need the
        // worker's authorization, just like transported batches.
        if (mutation.is_none() || !splits.is_empty())
            && splits
                .iter()
                .all(|split| split.query_auth_grant().is_some())
        {
            if let Some(read) = mutation {
                read.ensure_authorized_by_splits(&self.table().schema().core_options(), splits)?;
            }
            return Ok(splits.to_vec());
        }
        // A MERGE worker needs the same grant as its planner. _ROW_ID is
        // internal metadata, never a user column to send in a SELECT request.
        let select = if mutation.is_some() {
            None
        } else {
            let mut select: Vec<String> = self
                .read_type()
                .iter()
                .map(|field| field.name().into())
                .collect();
            select.extend(leaf_names(self.data_predicates()));
            if let TableReadKind::Paimon(read) = &self.kind {
                if let Some(predicate) = &read.partition_predicate {
                    select.extend(leaf_names(std::slice::from_ref(predicate)));
                }
            }
            select.sort();
            select.dedup();
            Some(select)
        };
        let fresh = self
            .table()
            .authorize_read(true, select)
            .await?
            .ok_or_else(|| unsupported("transported splits require REST authorization"))?;
        if mutation.is_some() && !fresh.is_unrestricted_whole_table() {
            return Err(unsupported(
                "MERGE requires unrestricted whole-table query authorization",
            ));
        }
        let (id, current) = fresh
            .current_schema()
            .ok_or_else(|| unsupported("authorization has no current schema"))?;
        let mut whole_table = None;
        let mut restored = Vec::with_capacity(splits.len());
        for split in splits {
            if split.query_auth_grant().is_some() {
                restored.push(split.clone());
                continue;
            }
            if mutation.is_some() {
                if split
                    .query_auth_response()
                    .is_some_and(|response| !response.is_unrestricted())
                {
                    return Err(unsupported("MERGE cannot reuse a restricted query plan"));
                }
                restored.push(split.clone().planned(Some(Arc::clone(&fresh))));
                continue;
            }
            let grant = if let Some(response) = split.query_auth_response() {
                let fields =
                    historical_rule_fields(response, current, self.table().schema().fields())?;
                let captured = QueryAuthGrant::parse(
                    response,
                    self.table().query_auth_session().unwrap(),
                    fresh.select().map(<[String]>::to_vec),
                    &fields,
                )?
                .bind(self.table(), fields, (id, current));
                if !captured.rules().same_policy(fresh.rules()) {
                    if !fresh.is_unrestricted() {
                        return Err(unsupported(
                            "transported rules differ from the current policy; re-plan the scan",
                        ));
                    }
                    if whole_table.is_none() {
                        whole_table = self.table().authorize_read(true, None).await?;
                    }
                    if !whole_table.as_ref().is_some_and(|grant| {
                        grant.is_unrestricted() && grant.current_schema() == fresh.current_schema()
                    }) {
                        return Err(unsupported(
                            "captured rules require an unrestricted whole-table grant",
                        ));
                    }
                }
                Arc::new(captured)
            } else {
                Arc::clone(&fresh)
            };
            restored.push(split.clone().planned(Some(grant)));
        }
        let TableReadKind::Paimon(read) = &self.kind else {
            return Err(unsupported(
                "only Paimon data splits carry query authorization",
            ));
        };
        read.ensure_authorized_by_splits(&self.table().schema().core_options(), &restored)?;
        let mut fields = self.read_type().to_vec();
        let operands = leaf_names(self.data_predicates());
        fields.extend(
            self.table()
                .schema()
                .fields()
                .iter()
                .filter(|field| {
                    operands.contains(field.name())
                        && !self.read_type().iter().any(|f| f.id() == field.id())
                })
                .cloned(),
        );
        let mut builder = self.table().new_read_builder();
        if let Some(head) = &self.snapshot {
            head.verify(self.table()).await?;
            builder.with_snapshot(head.clone());
        }
        if self.full_scan {
            builder.with_full_scan();
        }
        builder.with_read_type(fields);
        // A key predicate can prune even overlapping runs when only one
        // of them contains the requested key. Replay the reader's pruning
        // under the same masking rules when proving merge inputs.
        if !self.table().schema().primary_keys().is_empty() && !self.data_predicates().is_empty() {
            builder.with_filter(Predicate::and(self.data_predicates().to_vec()));
        }
        let grant = restored
            .iter()
            .find_map(DataSplit::query_auth_grant)
            .unwrap_or(&fresh);
        builder
            .new_scan()
            .validate_transported_splits(&restored, grant)
            .await
    }

    /// Returns an [`ArrowRecordBatchStream`].
    ///
    /// A `query-auth.enabled` table reads only splits from this handle's plan;
    /// re-plan after a permission change.
    pub fn to_arrow(&self, data_splits: &[DataSplit]) -> crate::Result<ArrowRecordBatchStream> {
        if !matches!(&self.kind, TableReadKind::Object(_)) {
            reject_object_splits(data_splits)?;
        }
        match &self.kind {
            TableReadKind::Paimon(read) => read.with_blob_view_names(|read| {
                read.execute_splits(data_splits, self.parallelism, self.ordered, false)
            }),
            TableReadKind::Format(read) => read.to_arrow(data_splits),
            TableReadKind::Object(read) => read.to_arrow(data_splits),
        }
    }

    /// Returns rows with a leading `rowkind` column.
    ///
    /// Materialized snapshot rows are inserts (`+I`). Streaming primary-key
    /// splits retain their physical `_VALUE_KIND` values so change events are
    /// exposed as `+I`, `-U`, `+U`, or `-D` without merge reconciliation.
    pub fn to_arrow_with_row_kind(
        &self,
        data_splits: &[DataSplit],
    ) -> crate::Result<ArrowRecordBatchStream> {
        // Decided from the splits by the `to_arrow` each branch ends in.
        if !matches!(&self.kind, TableReadKind::Object(_)) {
            reject_object_splits(data_splits)?;
        }
        match &self.kind {
            TableReadKind::Paimon(read) => read.with_blob_view_names(|read| {
                read.execute_splits(data_splits, self.parallelism, self.ordered, true)
            }),
            TableReadKind::Format(read) => {
                let schema = audit_schema_for_read_type(read.read_type(), false)?;
                prepend_insert_row_kind_stream(read.to_arrow(data_splits)?, schema)
            }
            TableReadKind::Object(read) => {
                let schema = audit_schema_for_read_type(&read.fields, false)?;
                prepend_insert_row_kind_stream(read.to_arrow(data_splits)?, schema)
            }
        }
    }

    /// Returns an [`ArrowRecordBatchStream`] for an incremental scan plan.
    ///
    /// Delta/Changelog use [`IncrementalSplit::Data`]. Diff uses
    /// [`IncrementalSplit::DiffPair`] and emits after-image rows only.
    pub fn to_incremental_arrow(
        &self,
        plan: &IncrementalPlan,
    ) -> crate::Result<ArrowRecordBatchStream> {
        self.ensure_query_auth_allowed(plan)?;
        plan.validate()?;
        match &self.kind {
            TableReadKind::Paimon(read) => {
                read.with_blob_view_names(|read| read.to_incremental_arrow(plan))
            }
            TableReadKind::Format(_) => Err(crate::Error::Unsupported {
                message: "Format tables do not support incremental batch read".to_string(),
            }),
            TableReadKind::Object(_) => Err(crate::Error::Unsupported {
                message: "Object tables do not support incremental batch read".into(),
            }),
        }
    }

    /// Returns an audit-log [`ArrowRecordBatchStream`] for an incremental plan.
    ///
    /// Output schema is `rowkind` (+ optional `_SEQUENCE_NUMBER`) followed by
    /// the projected user columns. Primary-key Delta and Changelog rows take
    /// kinds from `_VALUE_KIND`; append-only Delta rows are `+I`. Diff emits
    /// `+I`/`-U`/`+U`/`-D` from before/after image comparison.
    pub fn to_audit_log_arrow(
        &self,
        plan: &IncrementalPlan,
    ) -> crate::Result<ArrowRecordBatchStream> {
        self.ensure_query_auth_allowed(plan)?;
        plan.validate()?;
        match &self.kind {
            TableReadKind::Paimon(read) => {
                read.with_blob_view_names(|read| read.to_audit_log_arrow(plan))
            }
            TableReadKind::Format(_) => Err(crate::Error::Unsupported {
                message: "Format tables do not support audit log batch read".to_string(),
            }),
            TableReadKind::Object(_) => Err(crate::Error::Unsupported {
                message: "Object tables do not support audit log batch read".into(),
            }),
        }
    }

    /// Projected streaming binlog fields. Only user columns are arrays.
    pub fn streaming_binlog_read_type(&self) -> crate::Result<Vec<DataField>> {
        let mut fields = audit_fields(
            self.read_type(),
            audit_sequence_number_enabled(self.table()),
        );
        super::system_table::wrap_data_fields(&mut fields)?;
        Ok(fields)
    }

    /// Pack physical Delta or Changelog events in order within each streaming
    /// DataSplit. A trailing update-before never consumes the next split.
    pub fn to_streaming_binlog_arrow(
        &self,
        plan: &IncrementalPlan,
    ) -> crate::Result<ArrowRecordBatchStream> {
        self.ensure_query_auth_allowed(plan)?;
        plan.validate()?;
        let TableReadKind::Paimon(read) = &self.kind else {
            return Err(crate::Error::Unsupported {
                message: "Streaming binlog requires a Paimon table".into(),
            });
        };
        if !read.data_predicates.is_empty()
            || read.partition_predicate.is_some()
            || read.row_filter_factory.is_some()
            || read.limit.is_some()
        {
            return Err(crate::Error::Unsupported {
                message: "Apply filters and limits after binlog pairing".into(),
            });
        }
        let has_value_kind = match plan.mode() {
            IncrementalScanMode::Delta => !read.table.schema().primary_keys().is_empty(),
            IncrementalScanMode::Changelog => true,
            _ => {
                return Err(crate::Error::Unsupported {
                    message: "Streaming binlog requires Delta or Changelog".into(),
                })
            }
        };
        let splits = plan.data_splits();
        // A physical selection could remove one image and make unrelated
        // events adjacent. Keep every row in the producer's stream.
        if splits.iter().any(|split| {
            !split.is_streaming()
                || split.row_ranges().is_some()
                || split
                    .data_deletion_files()
                    .is_some_and(|files| files.iter().any(Option::is_some))
        }) {
            return Err(crate::Error::DataInvalid {
                message: "Binlog requires complete streaming DataSplits".into(),
                source: None,
            });
        }
        let schema = crate::arrow::build_target_arrow_schema(&self.streaming_binlog_read_type()?)?;
        let table = read.table.clone();
        let fields = read.read_type.clone();
        let budget = read.parquet_read_budget()?;
        let parallelism = read.blob_parallelism();
        let include_sequence = audit_sequence_number_enabled(&table);
        Ok(Box::pin(async_stream::try_stream! {
            let read = PaimonTableRead::new(&table, fields, vec![])
                .with_parquet_read_budget(budget)
                .with_blob_parallelism(parallelism);
            for split in splits {
                let events = read.with_blob_view_names(|read| {
                    read.audit_raw_data_splits(std::slice::from_ref(&split), has_value_kind, include_sequence)
                })?;
                let mut packed = super::system_table::pack_binlog_split(events, schema.clone());
                while let Some(batch) = packed.try_next().await? {
                    yield batch;
                }
            }
        }))
    }

    /// The split's marker carries the plan's decision.
    fn ensure_query_auth_allowed(&self, plan: &IncrementalPlan) -> crate::Result<()> {
        let core_options = CoreOptions::new(self.table().schema().options());
        core_options.ensure_type_paimon_served(&self.table().identifier().full_name())?;
        // Diff pairs too, which `data_splits()` leaves out.
        let marked = plan.splits().iter().any(|split| match split {
            IncrementalSplit::Data(split) => split.query_auth_required(),
            IncrementalSplit::DiffPair { before, after } => before
                .iter()
                .chain(after)
                .any(DataSplit::query_auth_required),
        });
        if core_options.query_auth_enabled() || marked {
            return Err(super::query_auth::unsupported(
                "an incremental read cannot apply a row filter or column masking",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct PaimonTableRead<'a> {
    table: &'a Table,
    read_type: Vec<DataField>,
    data_predicates: Vec<Predicate>,
    partition_predicate: Option<Predicate>,
    row_filter_factory: Option<Arc<dyn crate::arrow::RowFilterFactory>>,
    parquet_read_budget: Option<Arc<ReadBudget>>,
    resources: Option<ResourceContext>,
    data_file_read_timing: Option<Arc<DataFileReadTiming>>,
    blob_parallelism: Option<usize>,
    shared_blob_limiter: Option<BlobReadLimiter>,
    limit: Option<usize>,
    update_read: bool,
    defer_external_blobs: bool,
    budget_split_output: bool,
    #[cfg(feature = "internal-api")]
    shared_files: Option<Arc<index_batch::SharedFiles>>,
}

// The default is per worker. An explicit limit applies to the entire read,
// including when it happens to equal the default.
fn blob_reads_per_worker(configured: Option<usize>, workers: usize) -> usize {
    match configured {
        Some(limit) => (limit.min(MAX_TOTAL_BLOB_READS) / workers).max(1),
        None => (MAX_TOTAL_BLOB_READS / workers).clamp(1, DEFAULT_BLOB_READ_PARALLELISM),
    }
}

// A sparse batch can concentrate many independent reads in just a few splits.
// Divide spare slots equally without reducing the normal per-worker allowance.
fn sparse_blob_reads_per_worker(workers: usize, cpus: usize) -> usize {
    let total = cpus
        .saturating_mul(DEFAULT_BLOB_READ_PARALLELISM)
        .min(MAX_TOTAL_BLOB_READS);
    blob_reads_per_worker(None, workers).max(total / workers)
}

fn is_sparse_blob_split(split: &DataSplit) -> bool {
    let Some(ranges) = split.row_ranges() else {
        return false;
    };
    if ranges.len() <= DEFAULT_BLOB_READ_PARALLELISM
        || split.is_streaming()
        || split.diff_before.is_some()
        || !split
            .data_files()
            .iter()
            .any(|file| file.file_name.ends_with(".blob"))
    {
        return false;
    }
    // Dense selections also have many ranges, but nearby entries are merged
    // into larger reads. Keep the usual budget when selected rows outnumber gaps.
    let span = i128::from(ranges[ranges.len() - 1].to()) - i128::from(ranges[0].from()) + 1;
    let selected: i128 = ranges.iter().map(|r| i128::from(r.count())).sum();
    selected * 2 < span
}

// A projected BLOB can be entirely absent from these splits. Conversely, a
// reused scan plan can include dedicated files for other BLOB columns.
fn may_read_blob_ranges(
    table: &Table,
    splits: &[DataSplit],
    fields: &std::collections::HashSet<String>,
) -> bool {
    if fields.is_empty() {
        return false;
    }
    let schema = table.schema();
    let options = schema.core_options();
    // PK readers resolve descriptors after merging. Only Data Evolution
    // separates ordinary managed BLOBs from inline descriptors.
    if !options.blob_as_descriptor()
        && (!options.data_evolution_enabled() || !schema.primary_keys().is_empty())
    {
        return true;
    }
    let inline = options.blob_descriptor_fields();
    let resolve_inline = !options.blob_as_descriptor() && !fields.is_disjoint(&inline);
    splits.iter().flat_map(DataSplit::data_files).any(|file| {
        let dedicated = is_blob_or_video_file_name(&file.file_name)
            || file
                .external_path
                .as_deref()
                .is_some_and(is_blob_or_video_file_name);
        if !dedicated && !resolve_inline {
            return false;
        }
        let Some(columns) = &file.write_cols else {
            return true;
        };
        let needed = |name: &str| fields.contains(name) && (dedicated || inline.contains(name));
        if file.schema_id == schema.id() {
            return columns.iter().any(|name| needed(name));
        }
        // write_cols uses historical names. Never skip a possible request
        // when the file schema is unavailable or a path cannot be resolved.
        let Some(source) = table.schema_manager().cached_schema(file.schema_id) else {
            return true;
        };
        super::data_evolution_reader::resolve_field_ids(file, source.fields()).map_or(true, |ids| {
            schema
                .fields()
                .iter()
                .any(|field| ids.contains(&field.id()) && needed(field.name()))
        })
    })
}

fn execution_parallelism(
    parallelism: usize,
    limit: Option<usize>,
    unfiltered: bool,
    resolves_blob: bool,
) -> usize {
    let parallelism = if resolves_blob {
        parallelism.min(MAX_TOTAL_BLOB_READS)
    } else {
        parallelism
    };
    match limit {
        Some(_) if resolves_blob => 1,
        Some(limit) if unfiltered => parallelism.min(limit.max(1)),
        _ => parallelism,
    }
}

impl<'a> PaimonTableRead<'a> {
    /// Create a new TableRead with a specific read type (projected fields).
    pub fn new(
        table: &'a Table,
        read_type: Vec<DataField>,
        data_predicates: Vec<Predicate>,
    ) -> Self {
        Self {
            table,
            read_type,
            data_predicates,
            partition_predicate: None,
            row_filter_factory: None,
            parquet_read_budget: None,
            resources: None,
            data_file_read_timing: None,
            blob_parallelism: None,
            shared_blob_limiter: None,
            limit: None,
            update_read: false,
            defer_external_blobs: false,
            budget_split_output: false,
            #[cfg(feature = "internal-api")]
            shared_files: None,
        }
    }

    fn execute_splits(
        &self,
        splits: &[DataSplit],
        parallelism: usize,
        ordered: bool,
        include_row_kind: bool,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let schema = self.table.schema();
        let options = schema.core_options();
        // Validate the complete grant set before splitting the work. Per-worker
        // validation alone could accept incompatible restricted policies.
        let grant = self.ensure_authorized_by_splits(&options, splits)?;
        let splits = self.matching_splits(splits)?;
        let budget = self.parquet_read_budget()?;
        // Preserve eager schema/configuration errors (including restricted
        // extraction validation). Constructing the streams performs no file I/O.
        // Reuse the existing readers' checks instead of duplicating their rules.
        let mut validation = self.clone();
        validation.parquet_read_budget = Some(Arc::clone(&budget));
        validation.resources = None;
        if include_row_kind {
            drop(validation.to_arrow_with_row_kind(&splits)?);
        } else {
            drop(validation.to_arrow(&splits)?);
        }
        let mut blob_fields = options.blob_fields();
        blob_fields.extend(
            schema
                .fields()
                .iter()
                .filter(|field| {
                    super::managed_blob_writer::managed_blob_kind(field.data_type()).is_some()
                })
                .map(|field| field.name().to_string()),
        );
        let views = options.blob_view_fields();
        let operands = super::query_auth::leaf_names(&self.data_predicates);
        // Captured masks and row policies may introduce hidden BLOB operands.
        if grant.is_none() && (!blob_fields.is_empty() || !views.is_empty()) {
            // A predicate can use an alias while the residual reader resolves
            // its table index. Use the same field IDs as split planning.
            if let Some(ids) = projected_read_field_ids_with_predicates(
                Some(&self.read_type),
                &self.data_predicates,
                schema.fields(),
            ) {
                let names: std::collections::HashSet<_> = schema
                    .fields()
                    .iter()
                    .filter(|field| ids.contains(&field.id()))
                    .map(DataField::name)
                    .collect();
                blob_fields.retain(|name| names.contains(name.as_str()) || operands.contains(name));
            }
        }
        if !self.table.has_blob_view_catalog() || !options.blob_view_resolve_enabled() {
            blob_fields.retain(|name| !views.contains(name));
        }
        // View descriptors still require upstream resolution in descriptor mode.
        let resolves_views = !blob_fields.is_disjoint(&views);
        let resolves_blob_payload = !options.blob_as_descriptor() && !blob_fields.is_empty();
        let resolves_blob = resolves_views || resolves_blob_payload;
        // Reserve at least one request slot per worker for projected BLOB
        // ranges before assigning workers to splits and independent files.
        let parallelism = match self.blob_parallelism {
            Some(limit)
                if resolves_views || may_read_blob_ranges(self.table, &splits, &blob_fields) =>
            {
                parallelism.min(limit).min(MAX_TOTAL_BLOB_READS)
            }
            _ => parallelism,
        };
        let parallelism = execution_parallelism(
            parallelism,
            self.limit,
            self.data_predicates.is_empty() && self.partition_predicate.is_none(),
            resolves_blob,
        );
        let serial_output = self.budget_split_output
            && (ordered
                || !schema.primary_keys().is_empty()
                || !options.data_evolution_enabled()
                || self.update_read
                || grant.is_some()
                || !splits
                    .iter()
                    .all(DataEvolutionReader::supports_split_output_budget));
        // A speculative split can hold shared memory while its output waits
        // for the current split, which may need that memory to proceed.
        let parallelism = if serial_output || (ordered && budget.has_resources()) {
            1
        } else {
            parallelism
        };
        let blob_output_budget = resolves_blob_payload
            .then(|| {
                options.blob_output_max_buffered_bytes().map(|max_bytes| {
                    super::read_execution::BlobOutputBudget::new(
                        max_bytes,
                        blob_fields,
                        schema,
                        self.table.schema_manager().clone(),
                        options.blob_output_budget_serializes_unknown(),
                    )
                })
            })
            .transpose()?;
        let blob_output_budget = blob_output_budget.filter(|budget| {
            self.limit.is_none()
                && super::read_execution::blob_budget_applies_to_splits(&splits, budget)
        });
        let output_budget_active = blob_output_budget.is_some();
        let independent_reads = options.data_evolution_enabled()
            && !self.budget_split_output
            && !self.update_read
            && !budget.has_resources();
        let file_groups = if independent_reads {
            super::read_execution::independent_file_groups(
                &splits,
                parallelism,
                blob_output_budget.as_ref(),
            )
        } else {
            None
        };
        let work_count = file_groups
            .as_ref()
            .map(super::read_execution::IndependentFilePlan::worker_count)
            .unwrap_or(splits.len());
        let workers = parallelism.min(work_count).max(1);
        // Prefetch slots must not be held across output-budget waits or
        // while ordered groups wait for an earlier group to finish.
        let budget = if workers > 1 && (ordered || output_budget_active || file_groups.is_some()) {
            Arc::new(budget.without_prefetch())
        } else {
            budget
        };
        let target =
            self.descriptor_batch_target(&options, &splits, workers, &budget, include_row_kind)?;
        // The output budget only applies to payload reads without a row limit.
        let allow_sparse_blob = independent_reads
            && output_budget_active
            && !include_row_kind
            && !resolves_views
            && self.blob_parallelism.is_none()
            && workers < MAX_TOTAL_BLOB_READS / DEFAULT_BLOB_READ_PARALLELISM;
        let factory = self.execution_factory(include_row_kind, budget, workers, allow_sparse_blob);
        let stream = match file_groups {
            Some(groups) => super::read_execution::execute_file_groups(
                groups,
                ordered,
                self.limit,
                factory,
                blob_output_budget,
            ),
            None => super::read_execution::execute(
                splits.into_owned(),
                parallelism,
                ordered,
                self.limit,
                factory,
                blob_output_budget,
            ),
        };
        Ok(match target {
            Some(rows) => coalesce_batches(stream, rows, MAX_DESCRIPTOR_COALESCE_BYTES),
            None => stream,
        })
    }

    // DE aligns columns in small batches. Combine descriptors only after filtering.
    fn descriptor_batch_target(
        &self,
        options: &CoreOptions<'_>,
        splits: &[DataSplit],
        workers: usize,
        budget: &ReadBudget,
        include_row_kind: bool,
    ) -> crate::Result<Option<usize>> {
        if workers > 1
            && !budget.has_resources()
            && options.data_evolution_enabled()
            && options.blob_as_descriptor()
            && self
                .read_type
                .iter()
                .any(|field| matches!(field.data_type(), DataType::Blob(_)))
            && !self.data_predicates.is_empty()
            && !include_row_kind
            && !self.update_read
            && self.limit.is_none()
            && !splits.iter().any(DataSplit::is_streaming)
        {
            let rows = options.read_batch_size()?;
            Ok((rows > super::data_evolution_reader::MAX_MERGE_BATCH_ROWS).then_some(rows))
        } else {
            Ok(None)
        }
    }

    fn execution_factory(
        &self,
        include_row_kind: bool,
        budget: Arc<ReadBudget>,
        workers: usize,
        allow_sparse_blob: bool,
    ) -> super::read_execution::SplitReader {
        let pool = (self.budget_split_output && workers > 1).then(ReadBudget::split_output_pool);
        // The returned streams own their table/configuration; neither this
        // TableRead nor its caller needs to outlive asynchronous execution.
        let table = self.table.clone();
        let read_type = self.read_type.clone();
        let data_predicates = self.data_predicates.clone();
        let partition_predicate = self.partition_predicate.clone();
        let row_filter_factory = self.row_filter_factory.clone();
        let data_file_read_timing = self.data_file_read_timing.clone();
        let update_read = self.update_read;
        let blob_parallelism = blob_reads_per_worker(self.blob_parallelism, workers);
        // Detect available CPUs once, only if a split can use the spare slots.
        let sparse_parallelism = std::sync::LazyLock::new(move || {
            let cpus = std::thread::available_parallelism().map_or(1, usize::from);
            sparse_blob_reads_per_worker(workers, cpus)
        });
        // Readers can open indexes even without a projected BLOB. When the
        // workers outnumber request slots, they must borrow slots on demand.
        let shared_blob_limiter = self
            .blob_parallelism
            .map(|limit| limit.min(MAX_TOTAL_BLOB_READS))
            .filter(|&limit| workers > limit)
            .map(|limit| BlobReadLimiter::for_workers(limit, blob_parallelism));
        let defer_external_blobs = self.defer_external_blobs;
        #[cfg(feature = "internal-api")]
        let shared_files = self.shared_files.clone();
        Arc::new(move |splits, limit| {
            let blob_parallelism = if allow_sparse_blob && splits.iter().any(is_sparse_blob_split) {
                *sparse_parallelism
            } else {
                blob_parallelism
            };
            let split_budget = pool
                .as_ref()
                .map(|pool| Arc::new(budget.for_split(Arc::clone(pool))));
            let read = PaimonTableRead {
                table: &table,
                read_type: read_type.clone(),
                data_predicates: data_predicates.clone(),
                partition_predicate: partition_predicate.clone(),
                row_filter_factory: row_filter_factory.clone(),
                parquet_read_budget: Some(Arc::clone(split_budget.as_ref().unwrap_or(&budget))),
                // The shared budget already carries this read's resources.
                resources: None,
                data_file_read_timing: data_file_read_timing.clone(),
                blob_parallelism: Some(blob_parallelism),
                shared_blob_limiter: shared_blob_limiter.clone(),
                limit,
                update_read,
                defer_external_blobs,
                budget_split_output: false,
                #[cfg(feature = "internal-api")]
                shared_files: shared_files.clone(),
            };
            let stream = if include_row_kind {
                read.to_arrow_with_row_kind(splits)
            } else {
                read.to_arrow(splits)
            }?;
            let Some(hold) = split_budget else {
                return Ok(stream);
            };
            Ok(Box::pin(async_stream::try_stream! {
                let _reservation = hold;
                let mut stream = stream;
                while let Some(batch) = stream.next().await {
                    yield batch?;
                }
            }))
        })
    }

    /// Schema (fields) that this read will produce.
    pub fn read_type(&self) -> &[DataField] {
        &self.read_type
    }

    /// Data predicates for read-side pruning.
    pub fn data_predicates(&self) -> &[Predicate] {
        &self.data_predicates
    }

    /// Table for this read.
    pub fn table(&self) -> &Table {
        self.table
    }

    /// Set a filter predicate. Used conservatively for read-side pruning and
    /// enforced exactly by residual filtering on append, data-evolution, and
    /// primary-key merge read paths (see
    /// [`ReadBuilder::with_filter`](crate::table::ReadBuilder::with_filter)
    /// for per-format exceptions).
    pub fn with_filter(mut self, filter: Predicate) -> Self {
        let (partition_predicate, data_predicates) = split_scan_predicates(self.table, filter);
        self.partition_predicate = partition_predicate;
        // Keep the FULL data predicate (including `And`/`Or`/`Not`). Native
        // pushdown / stats pruning skip compound nodes they cannot use, and the
        // residual pass applies the full predicate exactly. Pruning here would
        // drop compound predicates before the residual could enforce them.
        self.data_predicates = data_predicates;
        self
    }

    fn with_partition_predicate(mut self, predicate: Option<Predicate>) -> Self {
        self.partition_predicate = predicate;
        self
    }

    /// Clone split metadata only if at least one split is rejected. Authorization
    /// must be checked against the original list before calling this method.
    pub(super) fn matching_splits<'s>(
        &self,
        splits: &'s [DataSplit],
    ) -> crate::Result<Cow<'s, [DataSplit]>> {
        let Some(predicate) = &self.partition_predicate else {
            return Ok(Cow::Borrowed(splits));
        };
        let mut retained: Option<Vec<DataSplit>> = None;
        for (index, split) in splits.iter().enumerate() {
            if crate::spec::eval_row(predicate, split.partition())? {
                if let Some(retained) = &mut retained {
                    retained.push(split.clone());
                }
            } else {
                retained.get_or_insert_with(|| splits[..index].to_vec());
            }
        }
        Ok(retained.map_or(Cow::Borrowed(splits), Cow::Owned))
    }

    fn with_row_filter_factory(mut self, factory: Arc<dyn crate::arrow::RowFilterFactory>) -> Self {
        self.row_filter_factory = Some(factory);
        self
    }

    fn with_parquet_read_budget(mut self, budget: Arc<ReadBudget>) -> Self {
        self.parquet_read_budget = Some(budget);
        self
    }

    fn with_data_file_read_timing(mut self, timing: Arc<DataFileReadTiming>) -> Self {
        self.data_file_read_timing = Some(timing);
        self
    }

    fn with_blob_parallelism(mut self, blob_parallelism: usize) -> Self {
        self.blob_parallelism = Some(blob_parallelism);
        self
    }

    fn blob_parallelism(&self) -> usize {
        self.blob_parallelism
            .unwrap_or(DEFAULT_BLOB_READ_PARALLELISM)
    }

    fn parquet_read_budget(&self) -> crate::Result<Arc<ReadBudget>> {
        let budget = match &self.parquet_read_budget {
            Some(budget) => Arc::clone(budget),
            None => configured_parquet_read_budget(self.table)?,
        };
        Ok(match &self.resources {
            Some(resources) => Arc::new(budget.with_resources(resources.clone())),
            None => budget,
        })
    }

    /// Returns an [`ArrowRecordBatchStream`] for an incremental scan plan.
    pub fn to_incremental_arrow(
        &self,
        plan: &IncrementalPlan,
    ) -> crate::Result<ArrowRecordBatchStream> {
        if plan.mode() == IncrementalScanMode::Diff {
            return self.diff_stream(diff_pairs(plan)?, DiffOutput::AfterImage);
        }

        let mut data_splits = Vec::new();
        for split in plan.splits() {
            match split {
                IncrementalSplit::Data(data) => data_splits.push(data.clone()),
                IncrementalSplit::DiffPair { .. } => {
                    return Err(crate::Error::UnexpectedError {
                        message: "DiffPair appeared in non-Diff incremental plan".to_string(),
                        source: None,
                    });
                }
            }
        }
        self.read_incremental_splits(&data_splits)
    }

    /// Delta and changelog readers preserve physical primary-key events. Append-only
    /// Data Evolution aligns the column files within each planned split.
    fn read_incremental_splits(
        &self,
        data_splits: &[DataSplit],
    ) -> crate::Result<ArrowRecordBatchStream> {
        let append_only = self.table.schema().primary_keys().is_empty();
        if append_only
            && (self.reads_blob_views()
                || self.table.schema().core_options().data_evolution_enabled())
        {
            return self.to_arrow(data_splits);
        }
        let data_splits = self.matching_splits(data_splits)?;
        if append_only {
            return self.read_raw(&data_splits);
        }
        if self.resolves_inline_views() {
            return self.read_inline_views(|read| read.read_raw(&data_splits));
        }
        self.resolving_primary_key_blobs(&self.table.schema().core_options(), |read| {
            read.new_data_file_reader()?
                .with_blob_as_descriptor(true)
                .read(&data_splits)
        })
    }

    /// Returns an audit-log stream for a planned incremental scan.
    pub fn to_audit_log_arrow(
        &self,
        plan: &IncrementalPlan,
    ) -> crate::Result<ArrowRecordBatchStream> {
        match plan.mode() {
            IncrementalScanMode::Diff => self.diff_stream(diff_pairs(plan)?, DiffOutput::AuditLog),
            IncrementalScanMode::Delta => {
                self.audit_raw_stream(plan, !self.table.schema().primary_keys().is_empty())
            }
            IncrementalScanMode::Changelog => self.audit_raw_stream(plan, true),
            IncrementalScanMode::Auto => Err(crate::Error::DataInvalid {
                message: "Incremental plan mode Auto must be resolved before consumption"
                    .to_string(),
                source: None,
            }),
        }
    }

    fn to_arrow_with_row_kind(
        &self,
        data_splits: &[DataSplit],
    ) -> crate::Result<ArrowRecordBatchStream> {
        let grant =
            self.ensure_authorized_by_splits(&self.table.schema.core_options(), data_splits)?;
        if data_splits.iter().any(|s| s.diff_before.is_some()) {
            return self.read_diff_splits(data_splits, true);
        }
        let data_splits = self.matching_splits(data_splits)?;
        if let Some(grant) = grant {
            let mut read = self.clone();
            // The metadata column travels with the Arrow batch through filters
            // and masks, but is never an authorization operand or physical field.
            read.read_type.insert(0, row_kind_field());
            return read.read_restricted(&data_splits, &grant, true);
        }
        if self.resolves_inline_views() {
            let mut read = self.clone();
            read.read_type.insert(0, row_kind_field());
            return read.read_inline_views(|inner| {
                let mut inner = inner.clone();
                inner.read_type.remove(0);
                inner.read_row_kind_splits(&data_splits)
            });
        }
        self.read_row_kind_splits(&data_splits)
    }

    /// Read the already-authorized file set, preserving physical change kinds.
    fn read_row_kind_splits(
        &self,
        data_splits: &[DataSplit],
    ) -> crate::Result<ArrowRecordBatchStream> {
        let schema = audit_schema_for_read_type(&self.read_type, false)?;
        let (streaming, materialized): (Vec<_>, Vec<_>) = data_splits
            .iter()
            .cloned()
            .partition(DataSplit::is_streaming);
        if self.limit.is_some() && !streaming.is_empty() && !materialized.is_empty() {
            return self.limited_mixed_row_kind_stream(materialized, streaming);
        }
        let mut streams = Vec::with_capacity(2);
        if !materialized.is_empty() {
            streams.push(prepend_insert_row_kind_stream(
                self.read_splits(&materialized, &self.table.schema.core_options())?,
                Arc::clone(&schema),
            )?);
        }
        if !streaming.is_empty() {
            if self.table.schema().primary_keys().is_empty() {
                streams.push(prepend_insert_row_kind_stream(
                    self.read_splits(&streaming, &self.table.schema.core_options())?,
                    Arc::clone(&schema),
                )?);
            } else {
                streams.push(self.audit_raw_data_splits(&streaming, true, false)?);
            }
        }
        Ok(Box::pin(stream::select_all(streams)))
    }

    /// Open each kind of split only after the preceding group consumed its
    /// quota. Truncating two independently limited streams afterward could
    /// fetch BLOB payloads from a group whose rows will never be returned.
    fn limited_mixed_row_kind_stream(
        &self,
        materialized: Vec<DataSplit>,
        streaming: Vec<DataSplit>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let table = self.table.clone();
        let read_type = self.read_type.clone();
        let data_predicates = self.data_predicates.clone();
        let partition_predicate = self.partition_predicate.clone();
        let row_filter_factory = self.row_filter_factory.clone();
        let parquet_read_budget = self.parquet_read_budget()?;
        let resources = self.resources.clone();
        let data_file_read_timing = self.data_file_read_timing.clone();
        let blob_parallelism = self.blob_parallelism;
        let shared_blob_limiter = self.shared_blob_limiter.clone();
        let limit = self.limit;
        let update_read = self.update_read;
        let defer_external_blobs = self.defer_external_blobs;
        Ok(Box::pin(async_stream::try_stream! {
            let mut remaining = limit;
            for group in [materialized, streaming] {
                if remaining == Some(0) { break; }
                let read = PaimonTableRead {
                    table: &table,
                    read_type: read_type.clone(),
                    data_predicates: data_predicates.clone(),
                    partition_predicate: partition_predicate.clone(),
                    row_filter_factory: row_filter_factory.clone(),
                    parquet_read_budget: Some(parquet_read_budget.clone()),
                    resources: resources.clone(),
                    data_file_read_timing: data_file_read_timing.clone(),
                    blob_parallelism,
                    shared_blob_limiter: shared_blob_limiter.clone(),
                    limit: remaining,
                    update_read,
                    defer_external_blobs,
                    budget_split_output: false,
                    #[cfg(feature = "internal-api")]
                    shared_files: None,
                };
                let mut stream = read.to_arrow_with_row_kind(&group)?;
                while remaining != Some(0) {
                    let Some(batch) = stream.next().await else { break };
                    yield super::read_limit::take_limited_batch(batch?, &mut remaining);
                }
            }
        }))
    }

    fn audit_raw_stream(
        &self,
        plan: &IncrementalPlan,
        has_value_kind: bool,
    ) -> crate::Result<ArrowRecordBatchStream> {
        plan.validate()?;
        let data_splits = plan.data_splits();
        self.audit_raw_data_splits(
            &data_splits,
            has_value_kind,
            audit_sequence_number_enabled(self.table),
        )
    }

    fn audit_raw_data_splits(
        &self,
        data_splits: &[DataSplit],
        has_value_kind: bool,
        include_sequence: bool,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let user_read_type = self.read_type.clone();
        let audit_schema = audit_schema_for_read_type(&user_read_type, include_sequence)?;

        let mut read_type = user_read_type.clone();
        if include_sequence {
            read_type.insert(0, sequence_number_field());
        }
        if has_value_kind {
            read_type.push(DataField::new(
                VALUE_KIND_FIELD_ID,
                VALUE_KIND_FIELD_NAME.to_string(),
                DataType::TinyInt(TinyIntType::new()),
            ));
        }

        let mut read = self.clone();
        read.read_type = read_type;
        let raw_stream = read.read_incremental_splits(data_splits)?;

        Ok(Box::pin(async_stream::try_stream! {
            futures::pin_mut!(raw_stream);
            while let Some(batch) = raw_stream.next().await {
                let batch = batch?;
                let rowkind_col: ArrayRef = if has_value_kind {
                    let col = batch
                        .column_by_name(VALUE_KIND_FIELD_NAME)
                        .ok_or_else(|| crate::Error::DataInvalid {
                            message: "Changelog audit read missing _VALUE_KIND column".to_string(),
                            source: None,
                        })?;
                    Arc::new(rowkind_array_from_column(col)?)
                } else {
                    let inserts: Vec<&'static str> = (0..batch.num_rows()).map(|_| "+I").collect();
                    Arc::new(StringArray::from(inserts))
                };

                let mut columns: Vec<ArrayRef> = vec![rowkind_col];
                if include_sequence {
                    let seq_col = batch
                        .column_by_name(SEQUENCE_NUMBER_FIELD_NAME)
                        .ok_or_else(|| crate::Error::DataInvalid {
                            message: "Audit read missing _SEQUENCE_NUMBER column".to_string(),
                            source: None,
                        })?;
                    columns.push(seq_col.clone());
                }
                for field in &user_read_type {
                    let col = batch
                        .column_by_name(field.name())
                        .ok_or_else(|| crate::Error::DataInvalid {
                            message: format!(
                                "Audit read missing column '{}'",
                                field.name()
                            ),
                            source: None,
                        })?;
                    columns.push(col.clone());
                }
                yield RecordBatch::try_new(audit_schema.clone(), columns).map_err(|e| {
                    crate::Error::UnexpectedError {
                        message: format!("Failed to build audit log batch: {e}"),
                        source: Some(Box::new(e)),
                    }
                })?;
            }
        }))
    }

    fn read_diff_splits(
        &self,
        splits: &[DataSplit],
        row_kind: bool,
    ) -> crate::Result<ArrowRecordBatchStream> {
        // A diff reads the complete before and after state.
        self.table
            .schema()
            .core_options()
            .ensure_read_authorized()?;
        let mut pairs = Vec::with_capacity(splits.len());
        for split in splits {
            let mut end = split.clone();
            let before = end
                .diff_before
                .take()
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: "Cannot mix snapshot splits and incremental diff pairs".into(),
                    source: None,
                })?;
            super::incremental_scan::validate_diff_pair(&before, std::slice::from_ref(&end))?;
            pairs.push((before.to_vec(), vec![end]));
        }
        let mut stream = self.diff_stream(pairs, DiffOutput::AfterImage)?;
        if let Some(limit) = self.limit {
            stream = limit_rows(stream, limit);
        }
        if row_kind {
            return prepend_insert_row_kind_stream(
                stream,
                audit_schema_for_read_type(&self.read_type, false)?,
            );
        }
        Ok(stream)
    }

    fn diff_stream(
        &self,
        pairs: Vec<(Vec<DataSplit>, Vec<DataSplit>)>,
        output: DiffOutput,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let parallel = CoreOptions::new(self.table.schema().options()).diff_parallelism();
        let table = self.table.clone();
        let fields = self.read_type.clone();
        let data_predicates = self.data_predicates.clone();
        let partition_predicate = self.partition_predicate.clone();
        let parquet_read_budget = self.parquet_read_budget()?;
        let blob_parallelism = self.blob_parallelism();
        if pairs.is_empty() {
            return Ok(Box::pin(stream::empty()));
        }

        Ok(Box::pin(async_stream::try_stream! {
            let diff = Arc::new(DiffRead::new(&table, fields, output)?);
            let read = PaimonTableRead::new(&table, diff.read_type.clone(), data_predicates)
                .with_partition_predicate(partition_predicate)
                .with_parquet_read_budget(parquet_read_budget)
                .with_blob_parallelism(blob_parallelism);
            let options = CoreOptions::new(table.schema().options());
            let mut workers = stream::iter(pairs.into_iter().map(|(before, after)| {
                let before = read.read_pk_sorted_for_diff(&before, &options)?;
                let after = read.read_pk_sorted_for_diff(&after, &options)?;
                Ok::<_, crate::Error>(Arc::clone(&diff).read_pair(before, after))
            }))
            .try_flatten_unordered(parallel);
            while let Some(batch) = workers.next().await {
                yield batch?;
            }
        }))
    }

    fn read_pk_sorted_for_diff(
        &self,
        splits: &[DataSplit],
        core_options: &CoreOptions,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let splits = self.matching_splits(splits)?;
        if splits.is_empty() {
            return Ok(Box::pin(futures::stream::empty()));
        }
        let budget = self.parquet_read_budget()?;
        let parquet_read_budget = budget
            .has_resources()
            .then(|| Arc::new(budget.without_prefetch()));
        let reader = KeyValueFileReader::new(
            self.table.file_io.clone(),
            KeyValueReadConfig {
                table_name: self.table.identifier().full_name(),
                table_options: self.table.schema().options().clone(),
                schema_manager: self.table.schema_manager().clone(),
                table_schema_id: self.table.schema().id(),
                table_fields: self.table.schema.fields().to_vec(),
                read_type: self.read_type.clone(),
                predicates: self.data_predicates.clone(),
                primary_keys: self.table.schema.trimmed_primary_keys(),
                partition_fields: self.table.schema.partition_fields(),
                table_primary_keys: self.table.schema.primary_keys().to_vec(),
                delete_not_null_fields: self.table.delete_not_null_fields()?,
                merge_engine: core_options.merge_engine()?,
                sequence_fields: core_options
                    .sequence_fields()
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
                read_batch_size: core_options.read_batch_size()?,
                merge_splits: true,
                max_merge_input_streams: Some(MAX_MERGE_INPUT_STREAMS),
                // Diff advances before/after in lockstep. Disable prefetch so
                // neither side waits on shared slots, but keep memory admission.
                parquet_read_budget,
                mosaic_prefetch: configured_mosaic_prefetch(self.table)?,
            },
        );
        reader.read(&splits)
    }

    /// Every split must carry this handle's grant; returns it when it restricts
    /// the read. Nothing is fetched here, so a split without one fails closed.
    fn ensure_authorized_by_splits(
        &self,
        core_options: &CoreOptions,
        data_splits: &[DataSplit],
    ) -> crate::Result<Option<Arc<super::query_auth::QueryAuthGrant>>> {
        // Unconditional: unrelated to query-auth.
        core_options.ensure_type_paimon_served(&self.table.identifier().full_name())?;
        // Decided at plan time, as in Java: a split predating the option, or built
        // by hand, carries neither flag and is read on the caller's word.
        let required = core_options.query_auth_enabled()
            || data_splits.iter().any(|s| s.query_auth_required());
        if !required {
            return Ok(None);
        }
        // Its filters pick their own columns and run before any rule; an
        // expression failing on a dropped row would put the value in its error.
        if self.row_filter_factory.is_some() {
            return Err(super::query_auth::unsupported(
                "an engine decoder filter would run outside the server's grant",
            ));
        }
        // Only the catalog mints a session, so a handle without one holds no grant.
        if self.table.query_auth_session().is_none() {
            return Err(super::query_auth::unsupported(
                "this table handle was assembled rather than loaded",
            ));
        }
        // The read's own scope: a caller can plan clean, then read differently.
        let mut filter_columns = super::query_auth::leaf_names(&self.data_predicates);
        if let Some(predicate) = &self.partition_predicate {
            super::query_auth::reject_noncanonical_leaves(
                std::slice::from_ref(predicate),
                &self.table.schema().partition_fields(),
            )?;
            filter_columns.extend(super::query_auth::leaf_names(std::slice::from_ref(
                predicate,
            )));
        }
        super::query_auth::reject_system_columns(
            self.read_type
                .iter()
                .map(|f| f.name())
                .filter(|name| !self.update_read || *name != "_ROW_ID"),
        )?;
        super::query_auth::reject_system_columns(
            filter_columns.iter().map(String::as_str).filter(|name| {
                !self.update_read || !matches!(*name, "_ROW_ID" | "_SEQUENCE_NUMBER")
            }),
        )?;
        if self.update_read
            && self.read_type.iter().any(|field| {
                field.name() == "_ROW_ID" && field != &crate::spec::row_id_data_field()
            })
        {
            return Err(super::query_auth::unsupported(
                "the mutation read requires the canonical _ROW_ID field",
            ));
        }
        // By id and name: older files resolve by id, so a dropped field passed
        // to `with_read_type` would read an uncovered column.
        super::query_auth::reject_noncanonical_fields(
            &self.read_type,
            self.table.schema().fields(),
        )?;
        let mutation_fields = self
            .update_read
            .then(|| self.table.schema().fields_with_read_metadata());
        super::query_auth::reject_noncanonical_leaves(
            &self.data_predicates,
            mutation_fields
                .as_deref()
                .unwrap_or(self.table.schema().fields()),
        )?;
        // Per split, as Java binds one `QueryAuthSplit` each; one read applies one
        // rule set, so a restricted split's grant must cover them all.
        let mut restricted: Option<&Arc<super::query_auth::QueryAuthGrant>> = None;
        for split in data_splits {
            let Some(grant) = split.query_auth_grant() else {
                return Err(super::query_auth::unsupported(
                    "the split carries no authorization; it was built directly, or serialized, \
                     which drops the grant — re-plan the scan",
                ));
            };
            if !grant.matches_table(self.table) {
                return Err(super::query_auth::unsupported(
                    "the grant was issued for a different table, schema or session; re-plan the \
                     scan",
                ));
            }
            if self.update_read && !grant.is_unrestricted_whole_table() {
                return Err(super::query_auth::unsupported(
                    "mutation reads require unrestricted whole-table query authorization",
                ));
            }
            if let Some(predicate) = &self.partition_predicate {
                let names = super::query_auth::leaf_names(std::slice::from_ref(predicate));
                if grant
                    .rules()
                    .masks
                    .iter()
                    .any(|mask| names.contains(grant.fields(self.table)[mask.column].name()))
                {
                    return Err(super::query_auth::unsupported(
                        "a partition selector cannot test raw values of a masked column",
                    ));
                }
            }
            // The server ruled on these columns only, whether or not it set rules.
            if let Some(select) = grant.select() {
                if let Some(outside) = self
                    .read_type
                    .iter()
                    .map(|f| f.name())
                    .chain(filter_columns.iter().map(String::as_str))
                    .find(|name| !select.iter().any(|s| s == name))
                {
                    return Err(super::query_auth::unsupported(&format!(
                        "'{outside}' is outside the columns this plan was authorized for; plan \
                         with it"
                    )));
                }
            }
            if !grant.is_unrestricted() && restricted.is_none() {
                restricted = Some(grant);
            }
        }
        if let Some(grant) = restricted {
            if data_splits
                .iter()
                .any(|s| s.query_auth_grant().is_none_or(|g| **g != **grant))
            {
                return Err(super::query_auth::unsupported(
                    "the splits were planned under different rules; re-plan the scan",
                ));
            }
        }
        Ok(restricted.cloned())
    }

    /// Returns an [`ArrowRecordBatchStream`].
    pub fn to_arrow(&self, data_splits: &[DataSplit]) -> crate::Result<ArrowRecordBatchStream> {
        let core_options = self.table.schema.core_options();
        let grant = self.ensure_authorized_by_splits(&core_options, data_splits)?;
        if data_splits.iter().any(|s| s.diff_before.is_some()) {
            return self.read_diff_splits(data_splits, false);
        }
        let data_splits = self.matching_splits(data_splits)?;
        match grant {
            Some(grant) => self.read_restricted(&data_splits, &grant, false),
            None if self.resolves_inline_views() => self.read_inline_views(|inner| {
                inner.read_splits(&data_splits, &inner.table.schema.core_options())
            }),
            None => self.read_splits(&data_splits, &core_options),
        }
    }

    /// Filter rows, apply masks, then evaluate predicates on masked columns.
    fn read_restricted(
        &self,
        data_splits: &[DataSplit],
        grant: &super::query_auth::QueryAuthGrant,
        include_row_kind: bool,
    ) -> crate::Result<ArrowRecordBatchStream> {
        use super::query_auth::{filter_batch, mask_batch, mask_inputs, unsupported};
        use crate::arrow::format::FilePredicates;
        use crate::arrow::residual::{filter_record_batch_by_predicates, widen_scan_fields};
        use std::collections::HashSet;

        let schema_fields = grant.fields(self.table).to_vec();
        let rules = grant.rules();
        super::query_auth::reject_throwing_extractions(&self.read_type)?;

        let masked = rules.masked_columns();
        let columns_of = |predicate: &Predicate| {
            let mut columns = HashSet::new();
            predicate.collect_leaf_field_indices(&mut columns);
            columns
        };
        let (after_mask, raw): (Vec<Predicate>, Vec<Predicate>) = self
            .data_predicates
            .iter()
            .cloned()
            .partition(|p| !columns_of(p).is_disjoint(&masked));
        let after_mask_columns: HashSet<usize> = after_mask.iter().flat_map(columns_of).collect();
        let index_of = |field: &DataField| schema_fields.iter().position(|s| s.id() == field.id());
        let mut needed = rules.filter_columns();
        let core_options = self.table.schema.core_options();
        let view_fields = core_options.blob_view_fields();
        if core_options.blob_view_resolve_enabled() && self.table.has_blob_view_catalog() {
            if let Some(field) = needed
                .iter()
                .map(|i| &schema_fields[*i])
                .find(|f| view_fields.contains(f.name()))
            {
                return Err(unsupported(&format!(
                    "the server's row filter reads resolving BLOB view '{}'; its stored \
                     nullness can differ from the resolved value",
                    field.name(),
                )));
            }
        }
        let visible: HashSet<usize> = self
            .read_type
            .iter()
            .filter_map(index_of)
            .chain(after_mask_columns.iter().copied())
            .collect();
        let masks: Vec<_> = rules
            .masks
            .iter()
            .filter(|m| visible.contains(&m.column))
            .cloned()
            .collect();
        needed.extend(&after_mask_columns);
        masks.iter().for_each(|m| needed.extend(mask_inputs(m)));
        // Rules require complete inputs. Widening result nullability retains
        // every input field and its type, including nested rule operands.
        for field in &self.read_type {
            if let Some(index) = index_of(field) {
                if (needed.contains(&index) || masked.contains(&index))
                    && !crate::spec::matches_read_nullability(
                        schema_fields[index].data_type(),
                        field.data_type(),
                    )
                {
                    return Err(unsupported(&format!(
                        "the server's rules involve '{}', which the read projects only in part",
                        field.name()
                    )));
                }
            }
        }

        let mut physical = self.read_type.clone();
        let mut needed: Vec<usize> = needed.into_iter().collect();
        needed.sort_unstable();
        for index in needed {
            let field = &schema_fields[index];
            if !physical.iter().any(|f| f.id() == field.id()) {
                physical.push(field.clone());
            }
        }
        let mut predicates = FilePredicates {
            predicates: self.data_predicates.clone(),
            row_filter_factory: None,
            file_fields: schema_fields.clone(),
        };
        physical = widen_scan_fields(&physical, Some(&predicates));
        let mut inner = self.clone();
        inner.read_type = physical.clone();
        inner.data_predicates = raw;
        inner.limit = None;
        let has_blobs = physical.iter().any(|f| f.data_type().is_blob_file_field());
        let (before_mask, pending): (Vec<_>, Vec<_>) =
            predicates.predicates.into_iter().partition(|predicate| {
                has_blobs
                    && columns_of(predicate).iter().all(|i| {
                        !masked.contains(i) && !schema_fields[*i].data_type().is_blob_file_field()
                    })
            });
        predicates.predicates = before_mask;
        let unresolved_table;
        if has_blobs {
            // Keep payload predicates above authorization too: they can open
            // a descriptor belonging to a row the server excludes.
            inner.data_predicates.clear();
            unresolved_table = self
                .table
                .copy_with_options(std::collections::HashMap::from([
                    ("blob-as-descriptor".to_string(), "true".to_string()),
                    ("blob-view.resolve.enabled".to_string(), "false".to_string()),
                ]));
            inner.table = &unresolved_table;
        }
        let stream = if include_row_kind {
            // The source creates rowkind from _VALUE_KIND (or +I for snapshot
            // rows); do not ask the physical format reader to load it.
            inner.read_type.remove(0);
            inner.read_row_kind_splits(data_splits)?
        } else {
            inner.read_splits(data_splits, &inner.table.schema.core_options())?
        };

        let filters = rules.filters.clone();
        let batch_fields = physical.clone();
        let after_mask = FilePredicates {
            predicates: after_mask,
            row_filter_factory: None,
            file_fields: schema_fields.clone(),
        };
        let blob_options = has_blobs.then(|| self.masked_blob_options(&masks, &schema_fields));
        let stream = stream.map(move |batch| {
            let batch = batch?;
            let names_match = batch.num_columns() == physical.len()
                && batch
                    .schema()
                    .fields()
                    .iter()
                    .zip(&physical)
                    .all(|(column, field)| column.name() == field.name());
            if !names_match {
                return Err(unsupported(
                    "the read returned columns the rules cannot address",
                ));
            }
            let batch = filter_batch(&batch, &filters, &schema_fields, &physical)?;
            // Safe ordinary conjuncts avoid masking rows the caller excludes.
            let batch = filter_record_batch_by_predicates(batch, &predicates, &physical)?;
            // BLOB masks copy references; consumers resolve payloads lazily.
            let batch = mask_batch(&batch, &masks, &schema_fields, &physical)?;
            if has_blobs {
                Ok(batch)
            } else {
                filter_record_batch_by_predicates(batch, &after_mask, &physical)
            }
        });
        let stream: ArrowRecordBatchStream = Box::pin(stream);
        if let Some(options) = blob_options {
            return self.finish_blob_read(stream, &batch_fields, &pending, options, false);
        }
        let stream = project_authorized_stream(stream, &batch_fields, &self.read_type)?;
        Ok(match self.limit {
            None => Box::pin(stream),
            Some(limit) => limit_rows(Box::pin(stream), limit),
        })
    }

    /// Copy the source's BLOB representation along with its references.
    fn masked_blob_options(
        &self,
        masks: &[super::query_auth::ColumnMask],
        fields: &[DataField],
    ) -> std::collections::HashMap<String, String> {
        use crate::spec::Transform;

        let copies: Vec<_> = masks
            .iter()
            .filter_map(|mask| {
                let source = match mask.transform.expression() {
                    Transform::FieldRef(index) | Transform::Cast(index, _) => &fields[*index],
                    _ => return None,
                };
                let target = &fields[mask.column];
                (source.data_type().is_blob_file_field()
                    && target.data_type().is_blob_file_field()
                    && source.name() != target.name())
                .then(|| (source.name(), target.name()))
            })
            .collect();
        let mut options = self.table.schema().options().clone();
        if copies.is_empty() {
            return options;
        }
        let core_options = self.table.schema().core_options();
        for (key, original) in [
            (
                "blob-descriptor-field",
                core_options.blob_descriptor_fields(),
            ),
            ("blob-view-field", core_options.blob_view_fields()),
            ("video-frame-field", core_options.video_frame_fields()),
        ] {
            let mut selected = original.clone();
            for &(source, target) in &copies {
                if original.contains(source) {
                    selected.insert(target.to_string());
                } else {
                    selected.remove(target);
                }
            }
            let mut selected: Vec<_> = selected.into_iter().collect();
            selected.sort_unstable();
            options.insert(key.to_string(), selected.join(","));
        }
        options
    }

    /// BLOB storage options refer to schema names. Identify renamed views by
    /// field ID, then restore their requested names after physical decoding.
    fn with_blob_view_names(
        &self,
        read: impl FnOnce(&Self) -> crate::Result<ArrowRecordBatchStream>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let schema = self.table.schema();
        let options = schema.core_options();
        let views = options.blob_view_fields();
        if views.is_empty() || options.query_auth_enabled() {
            return read(self);
        }
        let mut physical = Cow::Borrowed(self);
        let mut aliases = std::collections::HashMap::new();
        for (index, field) in self.read_type.iter().enumerate() {
            if !field.data_type().is_blob_type() && !views.contains(field.name()) {
                continue;
            }
            let Some(source) = schema.fields().iter().find(|f| f.id() == field.id()) else {
                continue;
            };
            if source.name() != field.name()
                && (views.contains(source.name()) || views.contains(field.name()))
            {
                physical.to_mut().read_type[index] = field.clone().with_name(source.name().into());
                aliases.insert(source.name().to_owned(), field.name().to_owned());
            }
        }
        let stream = read(&physical)?;
        if aliases.is_empty() {
            return Ok(stream);
        }
        Ok(Box::pin(stream.map(move |batch| {
            let batch = batch?;
            let schema = batch.schema();
            let mut fields = schema.fields().to_vec();
            for field in &mut fields {
                if let Some(alias) = aliases.get(field.name()) {
                    *field = Arc::new(field.as_ref().clone().with_name(alias));
                }
            }
            let schema = ArrowSchema::new_with_metadata(fields, schema.metadata().clone());
            RecordBatch::try_new(Arc::new(schema), batch.columns().to_vec()).map_err(|error| {
                crate::Error::DataInvalid {
                    message: format!("Failed to restore BLOB view names: {error}"),
                    source: Some(Box::new(error)),
                }
            })
        })))
    }

    fn reads_blob_views(&self) -> bool {
        let options = self.table.schema.core_options();
        if !options.blob_view_resolve_enabled() || !self.table.has_blob_view_catalog() {
            return false;
        }
        let views = options.blob_view_fields();
        !views.is_empty()
            && (self.read_type.iter().any(|f| views.contains(f.name()))
                || !views.is_disjoint(&super::query_auth::leaf_names(&self.data_predicates)))
    }

    fn is_blob_predicate(&self, predicate: &Predicate) -> bool {
        let names = super::query_auth::leaf_names(std::slice::from_ref(predicate));
        self.table
            .schema()
            .fields()
            .iter()
            .any(|field| field.data_type().is_blob_file_field() && names.contains(field.name()))
    }

    fn resolves_inline_views(&self) -> bool {
        // Data Evolution can preload output views across splits when all
        // predicates can run before lookup. Otherwise use the same staged
        // filtering as PK reads after aligning the column files.
        self.reads_blob_views()
            && (!self.table.schema.core_options().data_evolution_enabled()
                || self
                    .data_predicates
                    .iter()
                    .any(|p| self.is_blob_predicate(p)))
    }

    /// Keep inline references through the PK merge or raw file read. Resolve
    /// only the surviving rows, before evaluating predicates on their BLOBs.
    fn read_inline_views(
        &self,
        read: impl FnOnce(&PaimonTableRead<'_>) -> crate::Result<ArrowRecordBatchStream>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        use crate::arrow::format::FilePredicates;

        let fields = self.table.schema().fields();
        let (pending, ordinary) = self
            .data_predicates
            .iter()
            .cloned()
            .flat_map(Predicate::split_and)
            .partition(|predicate| self.is_blob_predicate(predicate));
        let predicates = FilePredicates {
            predicates: pending,
            row_filter_factory: None,
            file_fields: fields.to_vec(),
        };
        let mut inner = self.clone();
        inner.limit = None;
        inner.read_type =
            super::managed_blob_reader::blob_scan_fields(self.read_type(), &predicates);
        // Collection descriptors point inside a single framed record. Only
        // the DE file reader can check the enclosing ARRAY/MAP checksum.
        let options = self.table.schema().core_options();
        let native_payloads = options.data_evolution_enabled()
            && !options.blob_as_descriptor()
            && inner.read_type.iter().any(|field| {
                field.data_type().is_blob_file_field() && !field.data_type().is_blob_type()
            });
        let table = self
            .table
            .copy_with_options(std::collections::HashMap::from([
                ("blob-as-descriptor".into(), (!native_payloads).to_string()),
                ("blob-view.resolve.enabled".into(), "false".into()),
            ]));
        inner.table = &table;
        inner.data_predicates = ordinary;
        self.finish_blob_read(
            read(&inner)?,
            &inner.read_type,
            &predicates.predicates,
            self.table.schema().options().clone(),
            native_payloads,
        )
    }

    fn finish_blob_read(
        &self,
        stream: ArrowRecordBatchStream,
        batch_fields: &[DataField],
        predicates: &[Predicate],
        mut payload_options: std::collections::HashMap<String, String>,
        native_payloads: bool,
    ) -> crate::Result<ArrowRecordBatchStream> {
        use super::managed_blob_reader::{resolve_primary_key_blob_stream, ManagedBlobReadPlan};

        let core_options = &CoreOptions::new(&payload_options);
        let view_fields = core_options.blob_view_fields();
        let resolver = if core_options.blob_view_resolve_enabled()
            && batch_fields.iter().any(|f| view_fields.contains(f.name()))
        {
            BlobViewCatalog::for_table(self.table).map(|catalog| {
                BlobViewResolver::new(
                    catalog,
                    core_options.blob_as_descriptor(),
                    self.blob_parallelism(),
                )
            })
        } else {
            None
        };
        if native_payloads {
            // Ordinary BLOBs have already been decoded. Only resolve views.
            payload_options.insert("blob-as-descriptor".into(), "true".into());
        }
        let core_options = &CoreOptions::new(&payload_options);
        // Resolve views in the same short-circuiting predicate walk as
        // managed BLOBs. Only surviving rows need output-only payloads.
        let blob_plan = ManagedBlobReadPlan::with_views(
            &self.read_type,
            predicates,
            self.table.schema().fields(),
            core_options,
            resolver,
        )?;
        let stream = match &blob_plan {
            Some(plan) => {
                // The payload filter owns its widened schema. Drop authorization
                // columns before it resolves columns by position.
                let fields = plan.scan_fields().to_vec();
                let sources = fields
                    .iter()
                    .map(|field| {
                        batch_fields
                            .iter()
                            .find(|source| source.id() == field.id())
                            .cloned()
                            .ok_or_else(|| crate::Error::DataInvalid {
                                message: format!(
                                    "authorized BLOB filter is missing field '{}'",
                                    field.name()
                                ),
                                source: None,
                            })
                    })
                    .collect::<crate::Result<Vec<_>>>()?;
                let stream = Box::pin(stream.map(move |batch| {
                    let batch = batch?;
                    let indices = fields
                        .iter()
                        .map(|f| batch.schema().index_of(f.name()))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| crate::Error::DataInvalid {
                            message: format!("authorized BLOB filter is missing a column: {e}"),
                            source: None,
                        })?;
                    batch
                        .project(&indices)
                        .map_err(|e| crate::Error::DataInvalid {
                            message: format!("failed to project the authorized batch: {e}"),
                            source: Some(Box::new(e)),
                        })
                })) as ArrowRecordBatchStream;
                // An ordinary predicate may have read extra ROW children that
                // the remaining BLOB predicates do not need. Restore the plan's
                // nested inputs using their actual, pre-projection types.
                project_authorized_stream(stream, &sources, plan.scan_fields())?
            }
            None => {
                let predicates = crate::arrow::format::FilePredicates {
                    predicates: predicates.to_vec(),
                    row_filter_factory: None,
                    file_fields: self.table.schema().fields().to_vec(),
                };
                let fields = batch_fields.to_vec();
                let stream = stream.map(move |batch| {
                    crate::arrow::residual::filter_record_batch_by_predicates(
                        batch?,
                        &predicates,
                        &fields,
                    )
                });
                let stream =
                    project_authorized_stream(Box::pin(stream), batch_fields, &self.read_type)?;
                match self.limit {
                    Some(limit) => limit_rows(stream, limit),
                    None => stream,
                }
            }
        };
        Ok(match blob_plan {
            Some(plan) => plan.finish(
                stream,
                core_options,
                self.table.file_io.clone(),
                self.blob_parallelism(),
                self.limit,
            ),
            None => resolve_primary_key_blob_stream(
                stream,
                &self.read_type,
                core_options,
                self.table.file_io.clone(),
                self.blob_parallelism(),
                None,
            ),
        })
    }

    fn read_splits(
        &self,
        data_splits: &[DataSplit],
        core_options: &CoreOptions<'_>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let has_primary_keys = !self.table.schema.primary_keys().is_empty();
        let merge_engine = core_options.merge_engine()?;

        // Route supported PK merge engines through the split-aware reader.
        // Deduplicate and first-row may mix raw and KV splits. Partial-update and aggregation
        // use KV reads normally, but fully materialized DV plans can read raw.
        if has_primary_keys
            && matches!(
                merge_engine,
                MergeEngine::Deduplicate
                    | MergeEngine::FirstRow
                    | MergeEngine::PartialUpdate
                    | MergeEngine::SparseUpdate
                    | MergeEngine::Aggregation
            )
        {
            return self.read_pk_with_blob(data_splits, core_options);
        }

        if core_options.data_evolution_enabled() {
            self.read_with_evolution(data_splits, core_options)
        } else {
            self.read_raw(data_splits)
        }
    }

    fn read_pk_with_blob(
        &self,
        data_splits: &[DataSplit],
        core_options: &CoreOptions<'_>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        self.resolving_primary_key_blobs(core_options, |read| {
            #[cfg(feature = "internal-api")]
            if let (Some(files), [split]) = (&read.shared_files, data_splits) {
                if let Some(rows) = files.read(read, split)? {
                    return Ok(rows);
                }
            }
            read.read_pk(data_splits, core_options)
        })
    }

    /// Runs `read` over the stored BLOB descriptors and resolves primary-key
    /// managed BLOB payloads in its output.
    fn resolving_primary_key_blobs(
        &self,
        core_options: &CoreOptions<'_>,
        read: impl FnOnce(&Self) -> crate::Result<ArrowRecordBatchStream>,
    ) -> crate::Result<ArrowRecordBatchStream> {
        use super::managed_blob_reader::{resolve_primary_key_blob_stream, ManagedBlobReadPlan};

        if let Some(plan) = ManagedBlobReadPlan::new(
            self.read_type(),
            &self.data_predicates,
            self.table.schema().fields(),
            core_options,
        ) {
            let mut inner = self.clone();
            inner.read_type = plan.scan_fields().to_vec();
            inner.data_predicates.clear();
            let stream = read(&inner)?;
            return Ok(plan.finish(
                stream,
                core_options,
                self.table.file_io.clone(),
                self.blob_parallelism(),
                self.limit,
            ));
        }

        let stream = read(self)?;
        Ok(resolve_primary_key_blob_stream(
            stream,
            self.read_type(),
            core_options,
            self.table.file_io.clone(),
            self.blob_parallelism(),
            self.limit,
        ))
    }

    /// Read PK table. For `Deduplicate` and `FirstRow`, raw-convertible splits from scan
    /// planning (mirrors Java `DataSplit#convertToRawFiles`) use the faster
    /// DataFileReader; the rest go through KeyValueFileReader for sort-merge
    /// dedup. Deletion-vector splits for any merge engine are read raw only
    /// when their rows are fully materialized; otherwise the per-file DVs are
    /// applied before the key merge.
    fn read_pk(
        &self,
        data_splits: &[DataSplit],
        core_options: &CoreOptions,
    ) -> crate::Result<ArrowRecordBatchStream> {
        if data_splits.iter().any(DataSplit::is_streaming) {
            let streams = data_splits
                .iter()
                .map(|split| {
                    if split.is_streaming() {
                        self.read_raw(std::slice::from_ref(split))
                    } else {
                        self.read_pk(std::slice::from_ref(split), core_options)
                    }
                })
                .collect::<crate::Result<Vec<_>>>()?;
            return Ok(Box::pin(futures::stream::select_all(streams)));
        }
        let merge_engine = core_options.merge_engine()?;
        let dv_enabled = core_options.deletion_vectors_enabled();
        if pk_engine_needs_merge(merge_engine, dv_enabled) {
            return self.read_kv(data_splits, core_options);
        }

        // Fully materialized deletion-vector splits read raw: their stale
        // versions are masked directly by DVs. Other splits go through the key
        // merge; KeyValueFileReader applies any attached per-file DVs first.
        let mut kv_splits = Vec::new();
        let mut raw_splits = Vec::new();
        for split in data_splits {
            if pk_split_needs_merge(split, dv_enabled) {
                kv_splits.push(split.clone());
            } else {
                raw_splits.push(split.clone());
            }
        }

        if raw_splits.is_empty() {
            return self.read_kv(&kv_splits, core_options);
        }
        if kv_splits.is_empty() {
            return self.read_raw(&raw_splits);
        }

        let kv_stream = self.read_kv(&kv_splits, core_options)?;
        let raw_stream = self.read_raw(&raw_splits)?;
        Ok(Box::pin(futures::stream::select_all([
            kv_stream, raw_stream,
        ])))
    }

    /// Read splits via KeyValueFileReader (sort-merge dedup).
    fn read_kv(
        &self,
        splits: &[DataSplit],
        core_options: &CoreOptions,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let reader = KeyValueFileReader::new(
            self.table.file_io.clone(),
            KeyValueReadConfig {
                table_name: self.table.identifier().full_name(),
                table_options: self.table.schema().options().clone(),
                schema_manager: self.table.schema_manager().clone(),
                table_schema_id: self.table.schema().id(),
                table_fields: self.table.schema.fields().to_vec(),
                read_type: self.read_type().to_vec(),
                predicates: self.data_predicates.clone(),
                primary_keys: self.table.schema.trimmed_primary_keys(),
                partition_fields: self.table.schema.partition_fields(),
                table_primary_keys: self.table.schema.primary_keys().to_vec(),
                delete_not_null_fields: self.table.delete_not_null_fields()?,
                merge_engine: core_options.merge_engine()?,
                sequence_fields: core_options
                    .sequence_fields()
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
                read_batch_size: core_options.read_batch_size()?,
                merge_splits: false,
                max_merge_input_streams: (core_options.deletion_vectors_enabled()
                    && core_options.deletion_vectors_merge_on_read())
                .then_some(MAX_MERGE_INPUT_STREAMS),
                parquet_read_budget: Some(self.parquet_read_budget()?),
                mosaic_prefetch: configured_mosaic_prefetch(self.table)?,
            },
        );
        reader.read(splits)
    }

    /// Read with data-evolution support.
    fn read_with_evolution(
        &self,
        data_splits: &[DataSplit],
        core_options: &CoreOptions,
    ) -> crate::Result<ArrowRecordBatchStream> {
        let reader = DataEvolutionReader::new(
            self.table.file_io.clone(),
            self.table.schema_manager().clone(),
            self.table.schema().id(),
            self.table.schema.fields().to_vec(),
            self.read_type().to_vec(),
            self.data_predicates.clone(),
            core_options.blob_as_descriptor(),
            core_options.blob_descriptor_fields(),
            core_options.blob_view_fields(),
            core_options.blob_view_resolve_enabled(),
            BlobViewCatalog::for_table(self.table),
        )?
        .with_deferred_external_blobs(self.defer_external_blobs)
        .with_partition_fields(self.table.schema().partition_fields())
        .with_batch_size(Some(core_options.read_batch_size()?))
        .with_limit(self.limit)
        .with_blob_read_limiter(
            self.shared_blob_limiter
                .clone()
                .unwrap_or_else(|| BlobReadLimiter::with_parallelism(self.blob_parallelism())),
        )
        .with_parquet_read_budget(Some(self.parquet_read_budget()?))
        .with_table_options(self.table.schema().options().clone())
        .with_mosaic_prefetch(configured_mosaic_prefetch(self.table)?)
        .with_read_timing(self.data_file_read_timing.clone());
        reader.read(data_splits)
    }

    /// Read raw data files without dedup or evolution.
    fn read_raw(&self, data_splits: &[DataSplit]) -> crate::Result<ArrowRecordBatchStream> {
        self.new_data_file_reader()?.read(data_splits)
    }

    fn new_data_file_reader(&self) -> crate::Result<DataFileReader> {
        let core_options = self.table.schema().core_options();
        let mut reader = DataFileReader::new(
            self.table.file_io.clone(),
            self.table.schema_manager().clone(),
            self.table.schema().id(),
            self.table.schema.fields().to_vec(),
            self.table.data_fields_extractor(),
            self.read_type().to_vec(),
            self.data_predicates.clone(),
        )
        .with_partition_fields(self.table.schema().partition_fields())
        .with_blob_as_descriptor(core_options.blob_as_descriptor())
        .with_file_index_read_enabled(core_options.file_index_read_enabled())
        .with_batch_size(Some(core_options.read_batch_size()?))
        .with_blob_parallelism(self.blob_parallelism())
        .with_parquet_read_budget(Some(self.parquet_read_budget()?))
        .with_table_options(self.table.schema().options().clone())
        .with_mosaic_prefetch(configured_mosaic_prefetch(self.table)?)
        .with_read_timing(self.data_file_read_timing.clone());
        // The engine decoder filter is safe only on the plain append/raw path.
        // This constructor is also used by raw-convertible primary-key splits,
        // where positional merge semantics must remain untouched.
        if self.table.schema().primary_keys().is_empty() {
            if let Some(factory) = &self.row_filter_factory {
                reader = reader.with_row_filter_factory(Arc::clone(factory));
            }
        }
        Ok(reader)
    }
}

fn project_authorized_stream(
    stream: ArrowRecordBatchStream,
    source_fields: &[DataField],
    output_fields: &[DataField],
) -> crate::Result<ArrowRecordBatchStream> {
    let source_fields = source_fields.to_vec();
    let output_fields = output_fields.to_vec();
    let output_schema = crate::arrow::build_target_arrow_schema(&output_fields)?;
    Ok(Box::pin(stream.map(move |batch| {
        let batch = batch?;
        let schema = super::data_file_reader::projected_schema(&output_schema, &batch);
        // Predicates may widen a partially projected ROW to include a sibling.
        // Restore its children as well as dropping authorization-only columns.
        super::data_file_reader::project_residual_output(
            batch,
            &source_fields,
            &output_fields,
            schema,
        )
    })))
}

/// Stops once `limit` rows are out, without polling for more.
fn limit_rows(stream: ArrowRecordBatchStream, limit: usize) -> ArrowRecordBatchStream {
    Box::pin(stream::unfold(
        (stream, 0usize),
        move |(mut inner, emitted)| async move {
            if emitted >= limit {
                return None;
            }
            match inner.next().await? {
                Err(e) => Some((Err(e), (inner, limit))),
                Ok(batch) => {
                    let batch = batch.slice(0, batch.num_rows().min(limit - emitted));
                    let emitted = emitted + batch.num_rows();
                    Some((Ok(batch), (inner, emitted)))
                }
            }
        },
    ))
}

fn prepend_insert_row_kind_stream(
    stream: ArrowRecordBatchStream,
    schema: Arc<ArrowSchema>,
) -> crate::Result<ArrowRecordBatchStream> {
    Ok(Box::pin(async_stream::try_stream! {
        futures::pin_mut!(stream);
        while let Some(batch) = stream.next().await {
            yield prepend_insert_row_kind(batch?, Arc::clone(&schema))?;
        }
    }))
}

fn prepend_insert_row_kind(
    batch: RecordBatch,
    schema: Arc<ArrowSchema>,
) -> crate::Result<RecordBatch> {
    let mut columns = Vec::with_capacity(batch.num_columns() + 1);
    columns.push(Arc::new(StringArray::from(vec!["+I"; batch.num_rows()])) as ArrayRef);
    columns.extend(batch.columns().iter().cloned());
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema, columns, &options).map_err(|error| {
        crate::Error::UnexpectedError {
            message: format!("Failed to prepend row kind column: {error}"),
            source: Some(Box::new(error)),
        }
    })
}

pub(super) fn row_kind_field() -> DataField {
    DataField::new(
        ROW_KIND_FIELD_ID,
        ROW_KIND_FIELD_NAME.to_string(),
        DataType::VarChar(crate::spec::VarCharType::string_type()),
    )
}

fn sequence_number_field() -> DataField {
    DataField::new(
        SEQUENCE_NUMBER_FIELD_ID,
        SEQUENCE_NUMBER_FIELD_NAME.to_string(),
        DataType::BigInt(BigIntType::new()),
    )
}

fn audit_schema_for_read_type(
    read_type: &[DataField],
    include_sequence: bool,
) -> crate::Result<Arc<ArrowSchema>> {
    crate::arrow::build_target_arrow_schema(&audit_fields(read_type, include_sequence))
}

fn audit_fields(read_type: &[DataField], include_sequence: bool) -> Vec<DataField> {
    let mut fields = Vec::with_capacity(read_type.len() + 2);
    fields.push(row_kind_field());
    if include_sequence {
        fields.push(sequence_number_field());
    }
    fields.extend(read_type.iter().cloned());
    fields
}

fn audit_sequence_number_enabled(table: &Table) -> bool {
    table
        .schema()
        .options()
        .get("table-read.sequence-number.enabled")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

fn rowkind_array_from_column(column: &dyn arrow_array::Array) -> crate::Result<StringArray> {
    let values = column
        .as_any()
        .downcast_ref::<arrow_array::Int8Array>()
        .ok_or_else(|| crate::Error::DataInvalid {
            message: "AuditLogTable _VALUE_KIND column must be Int8".to_string(),
            source: None,
        })?;
    let mut strings = Vec::with_capacity(values.len());
    for idx in 0..values.len() {
        if values.is_null(idx) {
            return Err(crate::Error::DataInvalid {
                message: format!("AuditLogTable _VALUE_KIND is null at row {idx}"),
                source: None,
            });
        }
        let rowkind = match values.value(idx) {
            0 => "+I",
            1 => "-U",
            2 => "+U",
            3 => "-D",
            value => {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "AuditLogTable _VALUE_KIND has invalid value {value} at row {idx}"
                    ),
                    source: None,
                });
            }
        };
        strings.push(rowkind);
    }
    Ok(StringArray::from(strings))
}

const DIFF_BATCH_SIZE: usize = 8192;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CursorOrd {
    BeforeOnly,
    AfterOnly,
    EqualSame,
    EqualDiff,
}

struct ArrowCursor {
    stream: ArrowRecordBatchStream,
    batch: Option<RecordBatch>,
    row: usize,
    output_slot: Option<usize>,
}

impl ArrowCursor {
    async fn new(stream: ArrowRecordBatchStream) -> crate::Result<Self> {
        let mut cursor = Self {
            stream,
            batch: None,
            row: 0,
            output_slot: None,
        };
        cursor.advance().await?;
        Ok(cursor)
    }

    fn alive(&self) -> bool {
        self.batch.is_some()
    }

    fn batch(&self) -> &RecordBatch {
        self.batch.as_ref().expect("cursor must be alive")
    }

    fn row(&self) -> usize {
        self.row
    }

    async fn advance(&mut self) -> crate::Result<()> {
        loop {
            if let Some(ref batch) = self.batch {
                if self.row + 1 < batch.num_rows() {
                    self.row += 1;
                    return Ok(());
                }
            }
            match self.stream.next().await {
                Some(Ok(batch)) if batch.num_rows() > 0 => {
                    self.batch = Some(batch);
                    self.row = 0;
                    self.output_slot = None;
                    return Ok(());
                }
                Some(Ok(_)) => continue,
                Some(Err(e)) => return Err(e),
                None => {
                    self.batch = None;
                    return Ok(());
                }
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DiffOutput {
    AfterImage,
    AuditLog,
}

/// The two outputs compare the same full rows, even when a changed column
/// (or a sibling of a projected ROW child) is absent from the output.
struct DiffRead {
    read_type: Vec<DataField>,
    key_indices: Vec<usize>,
    value_indices: Vec<usize>,
    output: DiffOutput,
    schema: Arc<ArrowSchema>,
    projection: Vec<(usize, DataField)>,
}

impl DiffRead {
    fn new(table: &Table, fields: Vec<DataField>, output: DiffOutput) -> crate::Result<Self> {
        let include_sequence =
            output == DiffOutput::AuditLog && audit_sequence_number_enabled(table);
        let schema = match output {
            DiffOutput::AfterImage => crate::arrow::build_target_arrow_schema(&fields)?,
            DiffOutput::AuditLog => audit_schema_for_read_type(&fields, include_sequence)?,
        };
        let mut read_type = table.schema().fields().to_vec();
        let mut projection = Vec::with_capacity(fields.len() + usize::from(include_sequence));
        if include_sequence {
            let sequence = sequence_number_field();
            read_type.insert(0, sequence.clone());
            projection.push((0, sequence));
        }
        let key_indices = primary_key_indices(table, &read_type)?;
        ensure_diff_supported_read_type(&read_type, &key_indices)?;
        let value_indices = value_indices_for_diff(table, &read_type);
        let by_id: std::collections::HashMap<_, _> = read_type
            .iter()
            .enumerate()
            .map(|(index, field)| (field.id(), index))
            .collect();
        for field in fields {
            let &index = by_id
                .get(&field.id())
                .ok_or_else(|| crate::Error::DataInvalid {
                    message: format!("Diff read missing projected column '{}'", field.name()),
                    source: None,
                })?;
            projection.push((index, field));
        }
        Ok(Self {
            read_type,
            key_indices,
            value_indices,
            output,
            schema,
            projection,
        })
    }

    fn read_pair(
        self: Arc<Self>,
        before: ArrowRecordBatchStream,
        after: ArrowRecordBatchStream,
    ) -> ArrowRecordBatchStream {
        Box::pin(async_stream::try_stream! {
            let mut bc = ArrowCursor::new(before).await?;
            let mut ac = ArrowCursor::new(after).await?;
            let audit = self.output == DiffOutput::AuditLog;
            let mut builder = DiffBatchBuilder::new(&self);
            while bc.alive() || ac.alive() {
                match cursor_cmp(&bc, &ac, &self.key_indices, &self.value_indices)? {
                    CursorOrd::BeforeOnly => {
                        if audit {
                            builder.push("-D", &mut bc)?;
                        }
                        bc.advance().await?;
                    }
                    CursorOrd::AfterOnly => {
                        builder.push("+I", &mut ac)?;
                        ac.advance().await?;
                    }
                    CursorOrd::EqualSame => {
                        bc.advance().await?;
                        ac.advance().await?;
                    }
                    CursorOrd::EqualDiff => {
                        if audit {
                            builder.push("-U", &mut bc)?;
                        }
                        builder.push("+U", &mut ac)?;
                        bc.advance().await?;
                        ac.advance().await?;
                    }
                }
                // Keep both images of an audit update in the same output batch.
                if builder.is_full() {
                    yield builder.flush(&mut bc, &mut ac)?;
                }
            }
            if !builder.indices.is_empty() {
                yield builder.flush(&mut bc, &mut ac)?;
            }
        })
    }
}

/// Save one set of projected arrays per contributing input batch. The two
/// cursors alternate for updates, so each keeps its own slot until flush.
struct DiffBatchBuilder<'a> {
    diff: &'a DiffRead,
    rowkind: Option<StringBuilder>,
    indices: Vec<(usize, usize)>,
    inputs: Vec<Vec<ArrayRef>>,
}

impl<'a> DiffBatchBuilder<'a> {
    fn new(diff: &'a DiffRead) -> Self {
        Self {
            diff,
            rowkind: (diff.output == DiffOutput::AuditLog).then(StringBuilder::new),
            indices: Vec::new(),
            inputs: Vec::new(),
        }
    }

    fn push(&mut self, kind: &str, cursor: &mut ArrowCursor) -> crate::Result<()> {
        if let Some(rowkind) = &mut self.rowkind {
            rowkind.append_value(kind);
        }
        // A count or rowkind-only read needs no input arrays.
        if self.diff.projection.is_empty() {
            self.indices.push((0, cursor.row()));
            return Ok(());
        }
        let slot = if let Some(slot) = cursor.output_slot {
            slot
        } else {
            let mut columns = Vec::with_capacity(self.diff.projection.len());
            for (index, target) in &self.diff.projection {
                let source = &self.diff.read_type[*index];
                let array = cursor.batch().column(*index);
                columns.push(if source == target {
                    Arc::clone(array)
                } else {
                    crate::arrow::nested_evolution::evolve_field(array, source, target)?
                });
            }
            let slot = self.inputs.len();
            self.inputs.push(columns);
            cursor.output_slot = Some(slot);
            slot
        };
        self.indices.push((slot, cursor.row()));
        Ok(())
    }

    fn is_full(&self) -> bool {
        // A sparse diff may select just one row from each large input batch.
        const MAX_INPUT_BATCHES: usize = 32;
        self.indices.len() >= DIFF_BATCH_SIZE || self.inputs.len() >= MAX_INPUT_BATCHES
    }

    fn flush(
        &mut self,
        before: &mut ArrowCursor,
        after: &mut ArrowCursor,
    ) -> crate::Result<RecordBatch> {
        let mut columns = Vec::<ArrayRef>::with_capacity(self.diff.schema.fields().len());
        if let Some(rowkind) = &mut self.rowkind {
            columns.push(Arc::new(rowkind.finish()));
        }
        for index in 0..self.diff.projection.len() {
            let arrays: Vec<&dyn Array> = self
                .inputs
                .iter()
                .map(|batch| batch[index].as_ref())
                .collect();
            columns.push(interleave(&arrays, &self.indices).map_err(|e| {
                crate::Error::UnexpectedError {
                    message: format!("Failed to interleave diff column {index}: {e}"),
                    source: Some(Box::new(e)),
                }
            })?);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(self.indices.len()));
        self.indices.clear();
        self.inputs.clear();
        before.output_slot = None;
        after.output_slot = None;
        RecordBatch::try_new_with_options(self.diff.schema.clone(), columns, &options).map_err(
            |e| crate::Error::UnexpectedError {
                message: format!("Failed to build diff batch: {e}"),
                source: Some(Box::new(e)),
            },
        )
    }
}

fn diff_pairs(plan: &IncrementalPlan) -> crate::Result<Vec<(Vec<DataSplit>, Vec<DataSplit>)>> {
    plan.validate()?;
    if plan.mode() != IncrementalScanMode::Diff {
        return Err(crate::Error::DataInvalid {
            message: "Diff reader requires a Diff incremental plan".to_string(),
            source: None,
        });
    }
    plan.splits()
        .iter()
        .map(|split| match split {
            IncrementalSplit::DiffPair { before, after } => Ok((before.clone(), after.clone())),
            IncrementalSplit::Data(_) => Err(crate::Error::DataInvalid {
                message: "Diff incremental plan contains a Data split".to_string(),
                source: None,
            }),
        })
        .collect()
}

fn value_indices_for_diff(table: &Table, fields: &[DataField]) -> Vec<usize> {
    let primary_key_names = table.schema().trimmed_primary_keys();
    let primary_keys: std::collections::HashSet<&str> =
        primary_key_names.iter().map(|key| key.as_str()).collect();
    fields
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            field.name() != SEQUENCE_NUMBER_FIELD_NAME && !primary_keys.contains(field.name())
        })
        .map(|(index, _)| index)
        .collect()
}

fn primary_key_indices(table: &Table, read_type: &[DataField]) -> crate::Result<Vec<usize>> {
    let mut indices = Vec::new();
    for pk in table.schema().trimmed_primary_keys() {
        let idx = read_type
            .iter()
            .position(|field| field.name() == pk)
            .ok_or_else(|| crate::Error::DataInvalid {
                message: format!("Primary key column '{pk}' missing from Diff comparison schema"),
                source: None,
            })?;
        indices.push(idx);
    }
    Ok(indices)
}

fn ensure_diff_supported_read_type(
    read_type: &[DataField],
    key_indices: &[usize],
) -> crate::Result<()> {
    for (index, field) in read_type.iter().enumerate() {
        let supported = if key_indices.contains(&index) {
            is_diff_supported_scalar_type(field.data_type())
        } else {
            is_diff_supported_value_type(field.data_type())
        };
        if !supported {
            return Err(crate::Error::Unsupported {
                message: format!(
                    "Batch incremental Diff does not support column '{}' of type {:?}",
                    field.name(),
                    field.data_type()
                ),
            });
        }
    }
    Ok(())
}

fn is_diff_supported_value_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Row(row) => row
            .fields()
            .iter()
            .all(|field| is_diff_supported_value_type(field.data_type())),
        DataType::Array(array) => is_diff_supported_value_type(array.element_type()),
        DataType::Map(map) => {
            is_diff_supported_value_type(map.key_type())
                && is_diff_supported_value_type(map.value_type())
        }
        DataType::Multiset(multiset) => is_diff_supported_value_type(multiset.element_type()),
        DataType::Vector(vector) => is_diff_supported_scalar_type(vector.element_type()),
        _ => is_diff_supported_scalar_type(data_type),
    }
}

fn is_diff_supported_scalar_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean(_)
            | DataType::TinyInt(_)
            | DataType::SmallInt(_)
            | DataType::Int(_)
            | DataType::BigInt(_)
            | DataType::Float(_)
            | DataType::Double(_)
            | DataType::Char(_)
            | DataType::VarChar(_)
            | DataType::Date(_)
            | DataType::Binary(_)
            | DataType::VarBinary(_)
            | DataType::Decimal(_)
            | DataType::Time(_)
            | DataType::Timestamp(_)
            | DataType::LocalZonedTimestamp(_)
    )
}

fn cursor_cmp(
    bc: &ArrowCursor,
    ac: &ArrowCursor,
    key_indices: &[usize],
    value_indices: &[usize],
) -> crate::Result<CursorOrd> {
    match (bc.alive(), ac.alive()) {
        (false, false) => unreachable!("cursor_cmp called with both streams exhausted"),
        (false, true) => return Ok(CursorOrd::AfterOnly),
        (true, false) => return Ok(CursorOrd::BeforeOnly),
        (true, true) => {}
    }
    match compare_pk(bc, ac, key_indices)? {
        Ordering::Less => Ok(CursorOrd::BeforeOnly),
        Ordering::Greater => Ok(CursorOrd::AfterOnly),
        Ordering::Equal => {
            if rows_equal_at(bc.batch(), bc.row(), ac.batch(), ac.row(), value_indices)? {
                Ok(CursorOrd::EqualSame)
            } else {
                Ok(CursorOrd::EqualDiff)
            }
        }
    }
}

fn compare_pk(
    bc: &ArrowCursor,
    ac: &ArrowCursor,
    key_indices: &[usize],
) -> crate::Result<Ordering> {
    for &idx in key_indices {
        let ord = scalar_compare(
            bc.batch().column(idx),
            bc.row(),
            ac.batch().column(idx),
            ac.row(),
        )?;
        if ord != Ordering::Equal {
            return Ok(ord);
        }
    }
    Ok(Ordering::Equal)
}

fn rows_equal_at(
    left_batch: &RecordBatch,
    left_row: usize,
    right_batch: &RecordBatch,
    right_row: usize,
    indices: &[usize],
) -> crate::Result<bool> {
    for &idx in indices {
        if !value_equal_at(
            left_batch.column(idx),
            left_row,
            right_batch.column(idx),
            right_row,
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Compare logical values, ignoring unused children beneath NULL parents.
/// Scalar comparisons also preserve Java's NaN and signed-zero behavior.
fn value_equal_at(
    left: &dyn Array,
    left_row: usize,
    right: &dyn Array,
    right_row: usize,
) -> crate::Result<bool> {
    match (left.is_null(left_row), right.is_null(right_row)) {
        (true, true) => return Ok(true),
        (true, false) | (false, true) => return Ok(false),
        (false, false) => {}
    }

    if let (Some(left), Some(right)) = (
        left.as_any().downcast_ref::<StructArray>(),
        right.as_any().downcast_ref::<StructArray>(),
    ) {
        if left.num_columns() != right.num_columns() {
            return Ok(false);
        }
        for (left_child, right_child) in left.columns().iter().zip(right.columns()) {
            if !value_equal_at(
                left_child.as_ref(),
                left_row,
                right_child.as_ref(),
                right_row,
            )? {
                return Ok(false);
            }
        }
        return Ok(true);
    }

    if let (Some(left), Some(right)) = (
        left.as_any().downcast_ref::<ListArray>(),
        right.as_any().downcast_ref::<ListArray>(),
    ) {
        let left_offsets = left.value_offsets();
        let right_offsets = right.value_offsets();
        let (left_start, left_end) = (left_offsets[left_row], left_offsets[left_row + 1]);
        let (right_start, right_end) = (right_offsets[right_row], right_offsets[right_row + 1]);
        if left_end - left_start != right_end - right_start {
            return Ok(false);
        }
        for offset in 0..(left_end - left_start) {
            if !value_equal_at(
                left.values().as_ref(),
                (left_start + offset) as usize,
                right.values().as_ref(),
                (right_start + offset) as usize,
            )? {
                return Ok(false);
            }
        }
        return Ok(true);
    }

    if let (Some(left), Some(right)) = (
        left.as_any().downcast_ref::<MapArray>(),
        right.as_any().downcast_ref::<MapArray>(),
    ) {
        let left_offsets = left.value_offsets();
        let right_offsets = right.value_offsets();
        let (left_start, left_end) = (left_offsets[left_row], left_offsets[left_row + 1]);
        let (right_start, right_end) = (right_offsets[right_row], right_offsets[right_row + 1]);
        if left_end - left_start != right_end - right_start {
            return Ok(false);
        }
        for offset in 0..(left_end - left_start) {
            if !value_equal_at(
                left.entries(),
                (left_start + offset) as usize,
                right.entries(),
                (right_start + offset) as usize,
            )? {
                return Ok(false);
            }
        }
        return Ok(true);
    }

    if let (Some(left), Some(right)) = (
        left.as_any().downcast_ref::<FixedSizeListArray>(),
        right.as_any().downcast_ref::<FixedSizeListArray>(),
    ) {
        if left.value_length() != right.value_length() {
            return Ok(false);
        }
        for offset in 0..left.value_length() {
            if !value_equal_at(
                left.values().as_ref(),
                (left.value_offset(left_row) + offset) as usize,
                right.values().as_ref(),
                (right.value_offset(right_row) + offset) as usize,
            )? {
                return Ok(false);
            }
        }
        return Ok(true);
    }

    Ok(scalar_compare(left, left_row, right, right_row)? == Ordering::Equal)
}

fn scalar_compare(
    left: &dyn Array,
    left_row: usize,
    right: &dyn Array,
    right_row: usize,
) -> crate::Result<Ordering> {
    use arrow_array::{
        BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
        Int16Array, Int32Array, Int64Array, Int8Array, StringArray, Time32MillisecondArray,
        Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
    };

    match (left.is_null(left_row), right.is_null(right_row)) {
        (true, true) => return Ok(Ordering::Equal),
        (true, false) => return Ok(Ordering::Less),
        (false, true) => return Ok(Ordering::Greater),
        (false, false) => {}
    }

    macro_rules! compare {
        ($ty:ty, $getter:expr) => {
            if let (Some(a), Some(b)) = (
                left.as_any().downcast_ref::<$ty>(),
                right.as_any().downcast_ref::<$ty>(),
            ) {
                return Ok($getter(a, left_row).cmp(&$getter(b, right_row)));
            }
        };
    }

    compare!(Int8Array, |a: &Int8Array, r| a.value(r));
    compare!(Int16Array, |a: &Int16Array, r| a.value(r));
    compare!(Int32Array, |a: &Int32Array, r| a.value(r));
    compare!(Int64Array, |a: &Int64Array, r| a.value(r));
    compare!(UInt8Array, |a: &UInt8Array, r| a.value(r));
    compare!(UInt16Array, |a: &UInt16Array, r| a.value(r));
    compare!(UInt32Array, |a: &UInt32Array, r| a.value(r));
    compare!(UInt64Array, |a: &UInt64Array, r| a.value(r));
    compare!(BooleanArray, |a: &BooleanArray, r| a.value(r));
    compare!(Date32Array, |a: &Date32Array, r| a.value(r));
    compare!(Decimal128Array, |a: &Decimal128Array, r| a.value(r));
    compare!(
        arrow_array::Decimal256Array,
        |a: &arrow_array::Decimal256Array, r| a.value(r)
    );
    compare!(Time32SecondArray, |a: &Time32SecondArray, r| a.value(r));
    compare!(Time32MillisecondArray, |a: &Time32MillisecondArray, r| a
        .value(r));
    compare!(Time64MicrosecondArray, |a: &Time64MicrosecondArray, r| a
        .value(r));
    compare!(Time64NanosecondArray, |a: &Time64NanosecondArray, r| a
        .value(r));
    compare!(TimestampSecondArray, |a: &TimestampSecondArray, r| a
        .value(r));
    compare!(
        TimestampMillisecondArray,
        |a: &TimestampMillisecondArray, r| a.value(r)
    );
    compare!(
        TimestampMicrosecondArray,
        |a: &TimestampMicrosecondArray, r| a.value(r)
    );
    compare!(
        TimestampNanosecondArray,
        |a: &TimestampNanosecondArray, r| a.value(r)
    );

    if let (Some(a), Some(b)) = (
        left.as_any().downcast_ref::<BinaryArray>(),
        right.as_any().downcast_ref::<BinaryArray>(),
    ) {
        return Ok(a.value(left_row).cmp(b.value(right_row)));
    }

    if let (Some(a), Some(b)) = (
        left.as_any().downcast_ref::<StringArray>(),
        right.as_any().downcast_ref::<StringArray>(),
    ) {
        return Ok(a.value(left_row).cmp(b.value(right_row)));
    }

    if let (Some(a), Some(b)) = (
        left.as_any().downcast_ref::<Float32Array>(),
        right.as_any().downcast_ref::<Float32Array>(),
    ) {
        let (left, right) = (a.value(left_row), b.value(right_row));
        return Ok(if left.is_nan() && right.is_nan() {
            Ordering::Equal
        } else {
            left.total_cmp(&right)
        });
    }
    if let (Some(a), Some(b)) = (
        left.as_any().downcast_ref::<Float64Array>(),
        right.as_any().downcast_ref::<Float64Array>(),
    ) {
        let (left, right) = (a.value(left_row), b.value(right_row));
        return Ok(if left.is_nan() && right.is_nan() {
            Ordering::Equal
        } else {
            left.total_cmp(&right)
        });
    }

    Err(crate::Error::Unsupported {
        message: format!(
            "Batch incremental Diff does not support comparing column type {:?}",
            left.data_type()
        ),
    })
}

/// Whether a primary-key split must go through the sort-merge reader.
///
pub(super) fn pk_engine_needs_merge(merge_engine: MergeEngine, dv_enabled: bool) -> bool {
    merge_engine == MergeEngine::SparseUpdate
        || (matches!(
            merge_engine,
            MergeEngine::PartialUpdate | MergeEngine::Aggregation
        ) && !dv_enabled)
}

/// Mirrors Java `PrimaryKeyTableRawFileSplitReadProvider#match`: a raw read
/// needs the split marked raw convertible AND a known `delete_row_count` on
/// every file. Legacy files without the stat may hide delete rows — scan
/// planning treats the missing stat as "no deletes" for compatibility, so the
/// read side must fall back to the merge reader, which drops them.
///
/// Deletion-vector tables also merge any split that is not fully materialized,
/// including level-0 data and legacy or retract-containing compacted files.
/// The merge reader applies attached DVs before reconciling key versions.
pub(super) fn pk_split_needs_merge(split: &DataSplit, dv_enabled: bool) -> bool {
    if dv_enabled {
        return !split.is_fully_materialized_pk_dv();
    }
    !split.raw_convertible()
        || split
            .data_files()
            .iter()
            .any(|f| f.delete_row_count.is_none())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    fn descriptors(values: &[Option<&str>]) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "desc",
            Arc::new(StringArray::from(values.to_vec())) as ArrayRef,
        )])
        .unwrap()
    }

    #[tokio::test]
    async fn batch_coalescing_skips_empty_batches_without_copying_single_batch() {
        let empty = descriptors(&[]);
        let input = stream::iter([Ok(empty.clone()), Ok(empty.clone())]).boxed();
        let mut output = coalesce_batches(input, 4, usize::MAX);
        assert!(output.next().await.is_none());

        let batch = descriptors(&[Some("a")]);
        let input = stream::iter([Ok(empty.clone()), Ok(batch.clone()), Ok(empty)]).boxed();
        let mut output = coalesce_batches(input, 4, usize::MAX);
        let actual = output.try_next().await.unwrap().unwrap();
        assert!(Arc::ptr_eq(actual.column(0), batch.column(0)));
        assert!(output.next().await.is_none());
    }

    #[tokio::test]
    async fn batch_coalescing_preserves_order_nulls_and_tail() {
        let batches = [
            descriptors(&[Some("a"), None]),
            descriptors(&[Some("b"), Some("c")]),
            descriptors(&[None]),
        ];
        let stream = stream::iter(batches.into_iter().map(Ok)).boxed();
        let actual: Vec<_> = coalesce_batches(stream, 4, usize::MAX)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            actual,
            [
                descriptors(&[Some("a"), None, Some("b"), Some("c")]),
                descriptors(&[None])
            ]
        );
    }

    #[tokio::test]
    async fn batch_coalescing_keeps_whole_batches_under_the_row_cap() {
        let batch = descriptors(&[Some("a"), Some("b")]);
        let batches = [batch.clone(), batch];
        let stream = stream::iter(batches.clone().into_iter().map(Ok)).boxed();
        let actual: Vec<_> = coalesce_batches(stream, 3, usize::MAX)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(actual, batches);
    }

    #[tokio::test]
    async fn batch_coalescing_flushes_before_byte_limit_and_passes_large_batches() {
        let small = descriptors(&[Some("a")]);
        let large = descriptors(&[Some(&"x".repeat(4096))]);
        let budget = small.get_array_memory_size() * 2 - 1;
        assert!(large.get_array_memory_size() > budget);
        let batches = [small.clone(), small.clone(), large, small];
        let stream = stream::iter(batches.clone().into_iter().map(Ok)).boxed();
        let actual: Vec<_> = coalesce_batches(stream, 10, budget)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(actual, batches);
    }

    #[tokio::test]
    async fn batch_coalescing_stops_at_target_and_propagates_errors() {
        for target in [1, 4] {
            let input = stream::iter([
                Ok(descriptors(&[Some("a")])),
                Err(crate::Error::DataInvalid {
                    message: "read failed".into(),
                    source: None,
                }),
            ])
            .boxed();
            let mut output = coalesce_batches(input, target, usize::MAX);
            assert_eq!(
                output.try_next().await.unwrap().unwrap(),
                descriptors(&[Some("a")])
            );
            assert!(output
                .try_next()
                .await
                .unwrap_err()
                .to_string()
                .contains("read failed"));
            assert!(output.next().await.is_none());
        }
    }

    #[test]
    fn sparse_blob_reads_use_spare_slots_within_the_read_limit() {
        assert_eq!(sparse_blob_reads_per_worker(1, 8), 64);
        assert_eq!(sparse_blob_reads_per_worker(2, 8), 32);
        assert_eq!(sparse_blob_reads_per_worker(6, 8), 10);
        assert_eq!(sparse_blob_reads_per_worker(2, 1), 8);
        for workers in 1..=MAX_TOTAL_BLOB_READS {
            for cpus in [1, 2, 4, 8, usize::MAX] {
                let slots = sparse_blob_reads_per_worker(workers, cpus);
                assert!(slots >= blob_reads_per_worker(None, workers));
                assert!(slots * workers <= MAX_TOTAL_BLOB_READS);
            }
        }
    }

    #[test]
    fn sparse_blob_reads_require_many_ranges_and_a_blob_file() {
        let selected = |name: &str, count: i64, width: i64| {
            let mut data = file(name, 0, None);
            data.row_count = 100;
            let ranges = (0..count)
                .map(|i| crate::RowRange::new(4 * i, 4 * i + width - 1))
                .collect();
            split(vec![data], false).with_selected_row_ranges(ranges)
        };
        assert!(!is_sparse_blob_split(&split(
            vec![file("data.blob", 0, None)],
            false
        )));
        assert!(!is_sparse_blob_split(&selected("data.blob", 1, 1)));
        assert!(!is_sparse_blob_split(&selected("data.blob", 8, 1)));
        assert!(!is_sparse_blob_split(&selected("data.parquet", 9, 1)));
        assert!(is_sparse_blob_split(&selected("data.blob", 9, 1)));
        // Many short gaps can still cover most rows in a file.
        assert!(!is_sparse_blob_split(&selected("data.blob", 9, 3)));
    }

    #[test]
    fn explicit_blob_limit_is_divided_even_when_it_matches_the_default() {
        assert_eq!(
            blob_reads_per_worker(None, 4),
            DEFAULT_BLOB_READ_PARALLELISM
        );
        assert_eq!(
            blob_reads_per_worker(Some(DEFAULT_BLOB_READ_PARALLELISM), 4),
            DEFAULT_BLOB_READ_PARALLELISM / 4
        );
        assert_eq!(blob_reads_per_worker(Some(5), 2), 2);
        assert_eq!(blob_reads_per_worker(Some(5), 1), 5);
        assert_eq!(
            blob_reads_per_worker(Some(128), 4),
            MAX_TOTAL_BLOB_READS / 4
        );
        assert_eq!(blob_reads_per_worker(None, 32), MAX_TOTAL_BLOB_READS / 32);
    }

    #[test]
    fn blob_range_limit_follows_historical_field_ids() {
        // Imported schemas can reuse a historical column name for another ID.
        let schema = |id, first, second| {
            let blob = DataType::Blob(crate::spec::BlobType::new());
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(first, blob.clone())
                .column(second, blob)
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .option("blob-as-descriptor", "true")
                .build()
                .unwrap();
            TableSchema::new(id, &schema)
        };
        let old = schema(0, "original", "other");
        let current = schema(1, "renamed", "original");
        let table = Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "blob_ranges"),
            "memory:/blob_ranges".into(),
            current,
            None,
        );
        let mut data = file("data.blob", 0, None);
        data.write_cols = Some(vec!["original".into()]);
        let splits = [split(vec![data], false)];
        let other = ["original".to_string()].into();
        // Without a cached schema we cannot rule out a rename.
        assert!(may_read_blob_ranges(&table, &splits, &other));
        table.schema_manager().cache_resolved_schema(old);
        assert!(!may_read_blob_ranges(&table, &splits, &other));
        assert!(may_read_blob_ranges(
            &table,
            &splits,
            &["renamed".to_string()].into()
        ));
    }

    #[test]
    fn split_execution_worker_policy_limits_speculation() {
        assert_eq!(execution_parallelism(8, None, true, false), 8);
        assert_eq!(execution_parallelism(8, Some(0), true, false), 1);
        assert_eq!(execution_parallelism(8, Some(2), true, false), 2);
        assert_eq!(execution_parallelism(8, Some(2), false, false), 8);
        assert_eq!(execution_parallelism(8, Some(100), false, true), 1);
        assert_eq!(execution_parallelism(8, None, false, true), 8);
        assert_eq!(execution_parallelism(64, None, false, true), 64);
        assert_eq!(execution_parallelism(128, None, false, true), 64);
        assert_eq!(execution_parallelism(128, None, false, false), 128);
        assert_eq!(execution_parallelism(128, Some(100), false, true), 1);
    }

    use crate::catalog::Identifier;
    use crate::common::Options;
    use crate::file_index::file_indexer_factory::{FileIndexerFactory, BITMAP_INDEX};
    use crate::file_index::write_column_indexes;
    use crate::io::FileIOBuilder;
    use crate::spec::stats::BinaryTableStats;
    use crate::spec::{
        BinaryRow, DataFileMeta, DataType, Datum, IntType, PredicateBuilder, Schema, TableSchema,
    };
    use crate::table::query_auth_table;
    use crate::table::source::DataSplitBuilder;

    #[test]
    fn test_prepend_insert_row_kind_preserves_zero_column_row_count() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(ArrowSchema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();

        let actual =
            prepend_insert_row_kind(batch, audit_schema_for_read_type(&[], false).unwrap())
                .unwrap();

        assert_eq!(actual.num_rows(), 3);
        assert_eq!(actual.schema().fields()[0].name(), ROW_KIND_FIELD_NAME);
        let kinds = actual
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            kinds.iter().collect::<Vec<_>>(),
            vec![Some("+I"), Some("+I"), Some("+I")]
        );
    }

    pub(in crate::table) fn file(
        name: &str,
        level: i32,
        delete_row_count: Option<i64>,
    ) -> DataFileMeta {
        DataFileMeta {
            file_name: name.to_string(),
            file_size: 128,
            row_count: 10,
            min_key: Vec::new(),
            max_key: Vec::new(),
            key_stats: BinaryTableStats::new(Vec::new(), Vec::new(), Vec::new()),
            value_stats: BinaryTableStats::new(Vec::new(), Vec::new(), Vec::new()),
            min_sequence_number: 0,
            max_sequence_number: 0,
            schema_id: 0,
            level,
            extra_files: Vec::new(),
            creation_time: None,
            delete_row_count,
            embedded_index: None,
            first_row_id: None,
            write_cols: None,
            external_path: None,
            file_source: None,
            value_stats_cols: None,
            column_max_sequence_numbers: None,
        }
    }

    pub(in crate::table) fn split(files: Vec<DataFileMeta>, raw_convertible: bool) -> DataSplit {
        DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("file:/tmp/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(files)
            .with_raw_convertible(raw_convertible)
            .build()
            .unwrap()
    }

    fn table_with_invalid_parquet_budget(format_table: bool) -> Table {
        let mut schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("read.parquet.row-group.parallelism", "0");
        if format_table {
            schema = schema.option("type", "format-table");
        }
        Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "budget_t"),
            "memory:/budget_t".to_string(),
            TableSchema::new(0, &schema.build().unwrap()),
            None,
        )
    }

    async fn embedded_bitmap_index() -> Vec<u8> {
        let mut writer = FileIndexerFactory::create_writer(
            BITMAP_INDEX,
            DataType::Int(IntType::new()),
            &Options::new(),
        )
        .unwrap();
        writer.write(Some(&Datum::Int(1))).unwrap();
        let indexes = std::collections::HashMap::from([(
            "id".to_string(),
            std::collections::HashMap::from([(
                BITMAP_INDEX.to_string(),
                Some(writer.serialized_bytes().unwrap()),
            )]),
        )]);
        write_column_indexes("memory:/table_read_file_index_source", indexes)
            .await
            .unwrap()
            .to_input_file()
            .read()
            .await
            .unwrap()
            .to_vec()
    }

    fn file_index_table(path: &str, enabled: Option<bool>, primary_key: bool) -> Table {
        let mut builder = Schema::builder().column("id", DataType::Int(IntType::new()));
        if let Some(enabled) = enabled {
            builder = builder.option("file-index.read.enabled", enabled.to_string());
        }
        if primary_key {
            builder = builder.primary_key(["id"]).option("bucket", "1");
        }
        Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "file_index_t"),
            path.to_string(),
            TableSchema::new(0, &builder.build().unwrap()),
            None,
        )
    }

    #[tokio::test]
    async fn test_raw_table_read_paths_honor_file_index_read_option() {
        let mut indexed_file = file("missing.mosaic", 5, Some(0));
        indexed_file.row_count = 1;
        indexed_file.embedded_index = Some(embedded_bitmap_index().await);
        let split = split(vec![indexed_file], true);
        let table = file_index_table("memory:/table_read_file_index", None, false);
        let fields = table.schema().fields().to_vec();
        let predicate = PredicateBuilder::new(&fields)
            .equal("id", Datum::Int(99))
            .unwrap();
        let read = TableRead::new(&table, fields, vec![predicate]);

        let normal = read
            .to_arrow(std::slice::from_ref(&split))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(normal.is_empty());

        let plan = IncrementalPlan::new(
            IncrementalScanMode::Delta,
            vec![IncrementalSplit::Data(split.clone())],
        );
        let incremental = read
            .to_incremental_arrow(&plan)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(incremental.is_empty());
        let audit = read
            .to_audit_log_arrow(&plan)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(audit.is_empty());

        let pk_table = file_index_table("memory:/table_read_audit_file_index", None, true);
        let pk_fields = pk_table.schema().fields().to_vec();
        let pk_predicate = PredicateBuilder::new(&pk_fields)
            .equal("id", Datum::Int(99))
            .unwrap();
        let pk_read = TableRead::new(&pk_table, pk_fields, vec![pk_predicate]);
        let splits = vec![split.clone()];
        let current_audit = AuditLogRead::new(pk_read)
            .unwrap()
            .to_arrow(&splits)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(current_audit.is_empty());

        let disabled_table =
            file_index_table("memory:/table_read_file_index_disabled", Some(false), false);
        let disabled_fields = disabled_table.schema().fields().to_vec();
        let disabled_predicate = PredicateBuilder::new(&disabled_fields)
            .equal("id", Datum::Int(99))
            .unwrap();
        let disabled_read =
            TableRead::new(&disabled_table, disabled_fields, vec![disabled_predicate]);
        let disabled = disabled_read
            .to_arrow(&[split])
            .unwrap()
            .try_collect::<Vec<_>>()
            .await;
        assert!(disabled.is_err());
    }

    #[test]
    fn test_pk_split_needs_merge_routing() {
        // Raw convertible with known delete counts: raw read.
        let raw = split(vec![file("a", 5, Some(0))], true);
        assert!(!pk_split_needs_merge(&raw, false));

        // Not raw convertible: merge read.
        let merge = split(vec![file("a", 5, Some(0))], false);
        assert!(pk_split_needs_merge(&merge, false));

        // Raw convertible but a legacy file lacks delete_row_count: the file
        // may hide delete rows, so it must go through the merge reader.
        let legacy = split(vec![file("a", 5, None)], true);
        assert!(pk_split_needs_merge(&legacy, false));

        // DV reads can only bypass the merge when the split is known to hold
        // fully materialized rows. Level, raw-convertibility and retract-row
        // metadata all matter, including for caller-constructed splits.
        let dv_l0 = split(vec![file("a", 0, None)], false);
        assert!(pk_split_needs_merge(&dv_l0, true));
        let dv_non_raw = split(vec![file("a", 5, Some(0))], false);
        assert!(pk_split_needs_merge(&dv_non_raw, true));
        let dv_legacy = split(vec![file("a", 5, None)], true);
        assert!(pk_split_needs_merge(&dv_legacy, true));
        let dv_retracts = split(vec![file("a", 5, Some(1))], true);
        assert!(pk_split_needs_merge(&dv_retracts, true));
        let dv_compacted = split(vec![file("a", 5, Some(0))], true);
        assert!(!pk_split_needs_merge(&dv_compacted, true));
    }

    #[test]
    fn test_rowkind_rejects_null_value_kind() {
        let values = arrow_array::Int8Array::from(vec![Some(0), None]);
        assert!(matches!(
            rowkind_array_from_column(&values),
            Err(crate::Error::DataInvalid { ref message, .. }) if message.contains("null at row 1")
        ));
    }

    #[test]
    fn test_rowkind_rejects_invalid_value_kind() {
        let values = arrow_array::Int8Array::from(vec![4]);
        assert!(matches!(
            rowkind_array_from_column(&values),
            Err(crate::Error::DataInvalid { ref message, .. })
                if message.contains("invalid value 4 at row 0")
        ));
    }

    #[test]
    fn test_an_audit_log_read_refuses_a_query_auth_table() {
        let table = query_auth_table();
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let audit =
            AuditLogRead::new(read).expect("the decision is per split, not at construction");
        // An empty split list reads as empty; a split without a grant does not.
        let Err(err) = audit.to_arrow(&[split_with_grant(None)]) else {
            panic!("an audit read must refuse a query-auth.enabled table")
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("query-auth.enabled")),
            "{err:?}"
        );
    }

    #[test]
    fn test_an_audit_log_read_checks_marked_splits_on_a_primary_key_table() {
        // The primary-key path builds its readers itself, so it must not skip
        // the split-carried decision `PaimonTableRead::to_arrow` makes.
        let table = file_index_table("memory:/table_read_audit_marked_split", None, true);
        let read = TableRead::new(&table, table.schema().fields().to_vec(), Vec::new());
        let audit = AuditLogRead::new(read).unwrap();
        let Err(err) = audit.to_arrow(&[split_with_grant(None)]) else {
            panic!("a marked split without a grant must be refused")
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("query-auth.enabled")),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn test_an_assembled_query_auth_handle_refuses_even_an_empty_read() {
        // A handle no catalog minted a session for cannot be authorized, so an
        // empty split list is not an empty result but a refusal.
        let table = query_auth_table();
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let Err(err) = read.to_arrow(&[]) else {
            panic!("an assembled query-auth handle must refuse")
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("query-auth.enabled")),
            "{err:?}"
        );
        // A loaded handle with an empty plan still reads as empty.
        let loaded = crate::table::rest_query_auth_table().await;
        let read = TableRead::new(&loaded, loaded.schema.fields().to_vec(), Vec::new());
        assert!(read.to_arrow(&[]).is_ok());
    }

    #[test]
    fn test_a_marked_split_refuses_the_row_kind_read() {
        // A streaming split of a primary-key table is the path that reads raw.
        let paimon = file_index_table("memory:/table_read_row_kind_marked", None, true);
        let read = TableRead::new(&paimon, paimon.schema().fields().to_vec(), Vec::new());
        let marked = crate::table::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(crate::spec::BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("memory:/t/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(Vec::new())
            .with_streaming(true)
            .build()
            .unwrap()
            .planned(None);
        let Err(err) = read.to_arrow_with_row_kind(&[marked]) else {
            panic!("a marked split must refuse a row-kind read")
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("query-auth.enabled")),
            "{err:?}"
        );
    }

    fn stale_handle(name: &str, options: &[(&str, &str)]) -> Table {
        let mut builder = crate::spec::Schema::builder().column(
            "id",
            crate::spec::DataType::Int(crate::spec::IntType::new()),
        );
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        Table::new(
            FileIOBuilder::new("file").build().unwrap(),
            Identifier::new("default", name),
            format!("/tmp/test-{name}"),
            crate::spec::TableSchema::new(0, &builder.build().unwrap()),
            None,
        )
    }

    #[test]
    fn test_a_marked_split_refuses_the_format_and_incremental_reads() {
        let stamped = split_with_grant(None);

        let format = stale_handle(
            "fmt",
            &[("type", "format-table"), ("file.format", "parquet")],
        );
        let read =
            TableRead::new_format(&format, format.schema().fields().to_vec(), Vec::new(), None);
        let Err(err) = read.to_arrow(std::slice::from_ref(&stamped)) else {
            panic!("a marked split must refuse a format read")
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("query-auth.enabled")),
            "{err:?}"
        );

        let paimon = stale_handle("inc", &[]);
        let read = TableRead::new(&paimon, paimon.schema().fields().to_vec(), Vec::new());
        let plan = IncrementalPlan::new(
            IncrementalScanMode::Delta,
            vec![IncrementalSplit::Data(stamped)],
        );
        let Err(err) = read.to_incremental_arrow(&plan) else {
            panic!("a marked split must refuse an incremental read")
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("query-auth.enabled")),
            "{err:?}"
        );
    }

    fn split_with_grant(
        grant: Option<crate::table::query_auth::QueryAuthGrant>,
    ) -> crate::table::DataSplit {
        crate::table::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(crate::spec::BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("memory:/t/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(Vec::new())
            .build()
            .unwrap()
            .planned(grant.map(std::sync::Arc::new))
    }

    fn grant_for(table: &Table, restricted: bool) -> crate::table::query_auth::QueryAuthGrant {
        crate::table::query_auth::QueryAuthGrant::new(
            table
                .query_auth_session()
                .expect("a catalog-loaded table has a session"),
            None,
            crate::table::query_auth::Rules {
                filters: if restricted {
                    vec![crate::spec::Predicate::AlwaysTrue.into()]
                } else {
                    Vec::new()
                },
                masks: Vec::new(),
            },
        )
    }

    #[tokio::test]
    async fn test_authorized_nested_predicate_restores_projected_row_children() {
        use crate::arrow::format::create_format_writer;
        use crate::spec::{BlobDescriptor, BlobType, RowType, VarCharType};
        use arrow_array::{Int32Array, LargeBinaryArray};

        for (mode, blob, payload_filter, project_payload, project_id) in [
            ("ordinary", false, false, false, false),
            ("descriptor", true, false, true, false),
            ("payload", true, true, true, false),
            ("hidden_payload", true, true, false, false),
            ("masked_ordinary", false, false, false, true),
            ("masked_descriptor", true, false, true, true),
            ("masked_payload", true, true, true, true),
            ("masked_filter_only", true, true, false, false),
        ] {
            let mut schema = Schema::builder()
                .column("id", DataType::Int(IntType::with_nullable(false)))
                .column(
                    "profile",
                    DataType::Row(RowType::new(vec![
                        DataField::new(2, "score".into(), DataType::Int(IntType::new())),
                        DataField::new(
                            3,
                            "label".into(),
                            DataType::VarChar(VarCharType::string_type()),
                        ),
                    ])),
                )
                .option("query-auth.enabled", "true")
                .option(
                    "blob-as-descriptor",
                    if payload_filter { "false" } else { "true" },
                );
            if blob {
                schema = schema
                    .column("payload", DataType::Blob(BlobType::new()))
                    .option("data-evolution.enabled", "true")
                    .option("row-tracking.enabled", "true");
            }
            let schema = schema.build().unwrap();
            let table_schema = TableSchema::new(0, &schema);
            let fields = table_schema.fields().to_vec();
            let DataType::Row(profile_type) = fields[1].data_type() else {
                unreachable!()
            };
            let profile_arrow = crate::arrow::paimon_type_to_arrow(fields[1].data_type()).unwrap();
            let arrow_schema::DataType::Struct(children) = profile_arrow else {
                unreachable!()
            };
            let profiles = StructArray::new(
                children,
                vec![
                    Arc::new(Int32Array::from(vec![7, 9, 7])),
                    Arc::new(StringArray::from(vec!["selected", "other", "denied"])),
                ],
                None,
            );
            let descriptor = BlobDescriptor::new("memory:/payload".into(), 0, 3).serialize();
            let mut columns: Vec<ArrayRef> = vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(profiles),
            ];
            if blob {
                columns.push(Arc::new(LargeBinaryArray::from(vec![
                    descriptor.as_slice();
                    3
                ])));
            }
            let batch = RecordBatch::try_new(
                crate::arrow::build_target_arrow_schema(&fields).unwrap(),
                columns,
            )
            .unwrap();
            let file_io = FileIOBuilder::new("memory").build().unwrap();
            file_io
                .new_output("memory:/payload")
                .unwrap()
                .write(bytes::Bytes::from_static(b"abc"))
                .await
                .unwrap();
            let location = format!("memory:/authorized_nested_{mode}");
            let bucket_path = format!("{location}/bucket-0");
            let output = file_io
                .new_output(&format!("{bucket_path}/data.parquet"))
                .unwrap();
            let mut writer =
                create_format_writer(&output, batch.schema(), "zstd", 1, None, None, None)
                    .await
                    .unwrap();
            writer.write(&batch).await.unwrap();
            let mut data_file = file("data.parquet", 0, Some(0));
            data_file.row_count = 3;
            data_file.first_row_id = Some(100);
            data_file.file_size = writer.close().await.unwrap().file_size as i64;
            let table = Table {
                schema: table_schema,
                schema_manager: crate::table::schema_manager::SchemaManager::new(
                    file_io.clone(),
                    location.clone(),
                ),
                file_io,
                location,
                ..crate::table::rest_query_auth_table().await
            };
            let builder = PredicateBuilder::new(&fields);
            let score = builder.nested_field("profile", &["score"]).unwrap();
            let predicate = builder.equal(&score, Datum::Int(7)).unwrap();
            let mut predicates = vec![predicate];
            let filter_id = mode == "masked_filter_only";
            if filter_id {
                predicates.push(builder.is_null("id").unwrap());
            }
            if payload_filter {
                predicates.push(
                    builder
                        .equal("payload", Datum::Bytes(b"abc".to_vec()))
                        .unwrap(),
                );
            }
            let grant = crate::table::query_auth::QueryAuthGrant::new(
                table.query_auth_session().unwrap(),
                None,
                crate::table::query_auth::Rules {
                    filters: vec![builder.less_than("id", Datum::Int(3)).unwrap().into()],
                    masks: if project_id || filter_id {
                        crate::table::query_auth::Rules::parse(
                            &crate::api::AuthTableQueryResponse {
                                filter: None,
                                column_masking: Some(std::collections::HashMap::from([(
                                    "id".to_string(),
                                    r#"{"name":"NULL"}"#.to_string(),
                                )])),
                            },
                            &fields,
                        )
                        .unwrap()
                        .masks
                    } else {
                        Vec::new()
                    },
                },
            );
            let split = DataSplitBuilder::new()
                .with_snapshot(1)
                .with_partition(BinaryRow::new(0))
                .with_bucket(0)
                .with_bucket_path(bucket_path)
                .with_total_buckets(1)
                .with_data_files(vec![data_file])
                .build()
                .unwrap()
                .planned(Some(Arc::new(grant)));
            let mut projected = vec![DataField::new(
                fields[1].id(),
                "profile".into(),
                DataType::Row(RowType::new(vec![profile_type.fields()[1].clone()])),
            )];
            if project_id {
                projected.push(fields[0].clone());
            }
            if project_payload {
                projected.push(fields[2].clone());
            }
            for row_kind in [false, true] {
                let read = TableRead::new(&table, projected.clone(), predicates.clone())
                    .with_limit(Some(1));
                #[cfg(feature = "internal-api")]
                let (schema, stream) = crate::table::internal::read_arrow(
                    &read,
                    std::slice::from_ref(&split),
                    row_kind,
                )
                .unwrap();
                #[cfg(not(feature = "internal-api"))]
                let stream = if row_kind {
                    read.to_arrow_with_row_kind(std::slice::from_ref(&split))
                } else {
                    read.to_arrow(std::slice::from_ref(&split))
                }
                .unwrap();
                let batches: Vec<_> = stream.try_collect().await.unwrap();
                assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
                let mut expected = projected.clone();
                if project_id {
                    expected[1] = expected[1]
                        .clone()
                        .with_data_type(DataType::Int(IntType::new()));
                }
                if row_kind {
                    expected.insert(0, row_kind_field());
                }
                #[cfg(feature = "internal-api")]
                assert_eq!(
                    schema,
                    crate::arrow::build_target_arrow_schema(&expected).unwrap()
                );
                for batch in batches {
                    assert_eq!(
                        batch.schema(),
                        crate::arrow::build_target_arrow_schema(&expected).unwrap()
                    );
                    let profile = batch
                        .column(usize::from(row_kind))
                        .as_any()
                        .downcast_ref::<StructArray>()
                        .unwrap();
                    assert_eq!(profile.num_columns(), 1);
                    let label = profile
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    assert_eq!(label.value(0), "selected");
                    if row_kind {
                        assert_eq!(
                            batch
                                .column(0)
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .value(0),
                            "+I"
                        );
                    }
                    if project_payload {
                        let payload = batch
                            .column(usize::from(row_kind) + 1 + usize::from(project_id))
                            .as_any()
                            .downcast_ref::<LargeBinaryArray>()
                            .unwrap();
                        assert_eq!(
                            payload.value(0),
                            if payload_filter {
                                b"abc".as_slice()
                            } else {
                                descriptor.as_slice()
                            },
                        );
                    }
                    if project_id {
                        let id = batch.column(usize::from(row_kind) + 1);
                        assert_eq!(id.null_count(), batch.num_rows());
                        assert!(batch
                            .schema()
                            .field(usize::from(row_kind) + 1)
                            .is_nullable());
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn test_authorized_projection_preserves_null_parents_and_blob_markers() {
        use crate::spec::{BlobType, RowType, VarCharType};
        use arrow_array::{Int32Array, LargeBinaryArray};
        use arrow_buffer::NullBuffer;

        let score = DataField::new(11, "score".into(), DataType::Int(IntType::new()));
        let label = DataField::new(
            12,
            "label".into(),
            DataType::VarChar(VarCharType::string_type()),
        );
        let hidden = DataField::new(13, "hidden".into(), DataType::Int(IntType::new()));
        let source = vec![
            DataField::new(
                10,
                "profile".into(),
                DataType::Row(RowType::new(vec![score.clone(), label.clone(), hidden])),
            ),
            DataField::new(20, "payload".into(), DataType::Blob(BlobType::new())),
            DataField::new(30, "auth_only".into(), DataType::Int(IntType::new())),
        ];
        let output = vec![
            DataField::new(
                10,
                "profile".into(),
                DataType::Row(RowType::new(vec![label, score])),
            ),
            source[1].clone(),
        ];
        let schema = crate::arrow::build_target_arrow_schema(&source).unwrap();
        let arrow_schema::DataType::Struct(children) = schema.field(0).data_type() else {
            unreachable!()
        };
        let profile = StructArray::new(
            children.clone(),
            vec![
                Arc::new(Int32Array::from(vec![7, 99])),
                Arc::new(StringArray::from(vec!["visible", "under-null-parent"])),
                Arc::new(Int32Array::from(vec![100, 200])),
            ],
            Some(NullBuffer::from(vec![true, false])),
        );
        let schema = super::super::row_sidecar::mark_blob_data(
            &schema,
            &std::collections::HashSet::from(["payload".to_string()]),
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(profile),
                Arc::new(LargeBinaryArray::from(vec![b"raw".as_slice(); 2])),
                Arc::new(Int32Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        let stream = Box::pin(stream::iter([Ok(batch)]));
        let batches: Vec<_> = project_authorized_stream(stream, &source, &output)
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let batch = &batches[0];
        assert_eq!(batch.num_columns(), 2);
        assert!(super::super::row_sidecar::is_blob_data(
            batch.schema().field(1)
        ));
        let profile = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(profile.column_names(), ["label", "score"]);
        assert!(profile.is_null(1));
        let labels = profile
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(labels.value(0), "visible");
        assert!(labels.is_null(1));
        let scores = profile
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(scores.value(0), 7);
        assert!(scores.is_null(1));
    }

    #[tokio::test]
    async fn test_a_restricted_read_refuses_a_variant_extraction_that_can_fail() {
        use crate::spec::{
            variant_extraction_row, ArrayType, DataField, DataType, IntType, MapType, Schema,
            TableSchema, VarCharType, VariantType,
        };
        let variant = || DataType::Variant(VariantType::new());
        let key = || DataType::VarChar(VarCharType::string_type());
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", variant())
            .column("items", DataType::Array(ArrayType::new(variant())))
            .column("tags", DataType::Map(MapType::new(key(), variant())))
            .option("query-auth.enabled", "true")
            .build()
            .unwrap();
        let table = Table {
            schema: TableSchema::new(0, &schema),
            ..crate::table::rest_query_auth_table().await
        };
        // `variant_get(..., '$.x', 'INT')` pushed into the read, strict or not.
        let extraction = |fail_on_error| {
            let row = variant_extraction_row(
                true,
                [(
                    DataType::Int(IntType::new()),
                    "$.x".to_string(),
                    fail_on_error,
                    "UTC".to_string(),
                )],
            )
            .unwrap();
            DataType::Row(row)
        };
        let read = |field: DataField| TableRead::new(&table, vec![field], Vec::new());
        let split = split_with_grant(Some(grant_for(&table, true)));
        // Nested evolution evaluates one inside a collection too.
        for field in [
            DataField::new(1, "payload".to_string(), extraction(true)),
            DataField::new(
                2,
                "items".to_string(),
                DataType::Array(ArrayType::new(extraction(true))),
            ),
            DataField::new(
                3,
                "tags".to_string(),
                DataType::Map(MapType::new(key(), extraction(true))),
            ),
        ] {
            let name = field.name().to_string();
            assert!(
                matches!(read(field).to_arrow(std::slice::from_ref(&split)), Err(crate::Error::Unsupported { ref message })
                    if message.contains("Variant extraction")),
                "a strict cast in '{name}' would run on the rows the rules drop"
            );
        }
        let lenient = DataField::new(1, "payload".to_string(), extraction(false));
        assert!(read(lenient).to_arrow(&[split]).is_ok());
    }

    #[tokio::test]
    async fn test_one_unrestricted_grant_does_not_cover_the_other_splits() {
        let table = crate::table::rest_query_auth_table().await;
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let allowed = split_with_grant(Some(grant_for(&table, false)));
        for other in [
            split_with_grant(Some(grant_for(&table, true))),
            split_with_grant(None),
        ] {
            assert!(
                read.to_arrow(&[allowed.clone(), other]).is_err(),
                "every split must be authorized on its own"
            );
        }
    }

    #[test]
    fn test_engine_served_table_is_refused_at_the_read_boundary() {
        let schema = crate::spec::Schema::builder()
            .column(
                "id",
                crate::spec::DataType::Int(crate::spec::IntType::new()),
            )
            .option("type", "iceberg-table")
            .build()
            .unwrap();
        let table = Table::new(
            crate::io::FileIOBuilder::new("file").build().unwrap(),
            crate::catalog::Identifier::new("default", "ice_t"),
            "/tmp/test-engine-served-read".to_string(),
            crate::spec::TableSchema::new(0, &schema),
            None,
        );
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let err = match read.to_arrow(&[split_with_grant(None)]) {
            Ok(_) => panic!("an engine-served table must not be read as Paimon"),
            Err(err) => err,
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("cannot be served as a Paimon table")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_a_row_id_filter_configured_on_the_read_is_refused() {
        let table = crate::table::rest_query_auth_table()
            .await
            .copy_with_options(std::collections::HashMap::from([(
                "row-tracking.enabled".into(),
                "true".into(),
            )]));
        let row_id = Predicate::Leaf {
            index: 0,
            column: crate::spec::ROW_ID_FIELD_NAME.to_string(),
            data_type: crate::spec::DataType::BigInt(crate::spec::BigIntType::new()),
            op: crate::spec::PredicateOperator::GtEq,
            literals: vec![crate::spec::Datum::Long(1)],
        };
        let mut builder = table.new_read_builder();
        builder.with_filter(row_id.clone());
        let read = TableRead::new(&table, table.schema.fields().to_vec(), vec![row_id]);
        for read in [read, builder.new_read().unwrap()] {
            let split = split_with_grant(Some(grant_for(&table, false)));
            let err = match read.to_arrow(&[split]) {
                Ok(_) => panic!("a system-column filter must be refused"),
                Err(err) => err,
            };
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("system column '_ROW_ID'")),
                "got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn test_a_field_outside_the_current_schema_is_refused() {
        let table = crate::table::rest_query_auth_table().await;
        let dropped = crate::spec::DataField::new(
            999,
            "dropped".to_string(),
            crate::spec::DataType::Int(crate::spec::IntType::new()),
        );
        let real = table.schema().fields()[0].clone();
        let reshaped = crate::spec::DataField::new(
            real.id(),
            real.name().to_string(),
            crate::spec::DataType::Row(crate::spec::RowType::new(vec![
                crate::spec::DataField::new(
                    1,
                    "hidden".to_string(),
                    crate::spec::DataType::Int(crate::spec::IntType::new()),
                ),
            ])),
        );

        for field in [dropped, reshaped] {
            let read = TableRead::new(&table, vec![field], Vec::new());
            let split = split_with_grant(Some(grant_for(&table, false)));
            let err = match read.to_arrow(&[split]) {
                Ok(_) => panic!("a field outside the current schema must be refused"),
                Err(err) => err,
            };
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("not a column of the current schema")),
                "got {err:?}"
            );
        }
    }

    #[test]
    fn test_a_serialized_split_still_demands_authorization() {
        let stamped = split_with_grant(None);
        let bytes = serde_json::to_vec(&stamped).unwrap();
        let restored: crate::table::DataSplit = serde_json::from_slice(&bytes).unwrap();
        assert!(
            restored.query_auth_grant().is_none(),
            "the grant is dropped"
        );
        assert!(
            restored.query_auth_required(),
            "but the demand for authorization survives"
        );

        let stale = Table::new(
            crate::io::FileIOBuilder::new("file").build().unwrap(),
            crate::catalog::Identifier::new("default", "stale"),
            "/tmp/test-stale-handle".to_string(),
            crate::spec::TableSchema::new(
                0,
                &crate::spec::Schema::builder()
                    .column(
                        "id",
                        crate::spec::DataType::Int(crate::spec::IntType::new()),
                    )
                    .build()
                    .unwrap(),
            ),
            None,
        );
        assert!(!stale.schema().core_options().query_auth_enabled());
        let read = TableRead::new(&stale, stale.schema().fields().to_vec(), Vec::new());
        assert!(
            read.to_arrow(&[restored]).is_err(),
            "a round-tripped split must fail closed even on a handle that predates the option"
        );
    }

    #[tokio::test]
    async fn test_a_grant_from_another_handle_refuses_the_read() {
        let table = crate::table::rest_query_auth_table().await;
        let other = crate::table::rest_query_auth_table().await;
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let err = match read.to_arrow(&[split_with_grant(Some(grant_for(&other, false)))]) {
            Ok(_) => panic!("a grant obtained elsewhere must not authorize this read"),
            Err(err) => err,
        };
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("different table, schema or session")),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn test_a_restricted_grant_must_cover_every_split_of_the_read() {
        let table = crate::table::rest_query_auth_table().await;
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let restricted = split_with_grant(Some(grant_for(&table, true)));
        assert!(read.to_arrow(std::slice::from_ref(&restricted)).is_ok());
        let unrestricted = split_with_grant(Some(grant_for(&table, false)));
        for splits in [
            [restricted.clone(), unrestricted.clone()],
            [unrestricted, restricted.clone()],
        ] {
            assert!(
                matches!(read.to_arrow(&splits), Err(crate::Error::Unsupported { ref message })
                    if message.contains("different rules")),
                "one rule set per read, whatever the order"
            );
            assert!(matches!(read.to_arrow_with_row_kind(&splits),
                Err(crate::Error::Unsupported { ref message }) if message.contains("different rules")));
        }
        // Row-kind reads preserve the same grant requirement as normal reads.
        assert!(read.to_arrow_with_row_kind(&[restricted]).is_ok());
    }

    #[tokio::test]
    async fn authorized_filter_accepts_nullable_output_for_a_required_column() {
        use crate::table::query_auth::{QueryAuthGrant, Rules};

        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::with_nullable(false)))
            .option("query-auth.enabled", "true")
            .build()
            .unwrap();
        let table = Table {
            schema: TableSchema::new(0, &schema),
            ..crate::table::rest_query_auth_table().await
        };
        let fields = table.schema().fields();
        let filter = PredicateBuilder::new(fields)
            .equal("id", Datum::Int(1))
            .unwrap();
        let grant = QueryAuthGrant::new(
            table.query_auth_session().unwrap(),
            Some(vec!["id".into()]),
            Rules {
                filters: vec![filter.into()],
                masks: vec![],
            },
        );
        let field = fields[0]
            .clone()
            .with_data_type(DataType::Int(IntType::new()));
        let read = TableRead::new(&table, vec![field], Vec::new());
        assert!(read.to_arrow(&[split_with_grant(Some(grant))]).is_ok());
    }

    #[tokio::test]
    async fn test_a_read_stays_inside_the_authorized_columns() {
        let table = crate::table::rest_query_auth_table().await;
        let fields = table.schema.fields().to_vec();
        // Without rules too: a column permission scoped the grant all the same.
        for filters in [vec![Predicate::AlwaysTrue], Vec::new()] {
            // Planned with no columns, as `COUNT(*)` is.
            let grant = crate::table::query_auth::QueryAuthGrant::new(
                table.query_auth_session().unwrap(),
                Some(Vec::new()),
                crate::table::query_auth::Rules {
                    filters: filters
                        .into_iter()
                        .map(crate::table::query_auth::RowFilter::from)
                        .collect(),
                    masks: Vec::new(),
                },
            );
            let split = split_with_grant(Some(grant));
            let plan = crate::table::Plan::new(vec![split.clone()]);
            let bounds =
                crate::table::stats_filter::split_min_max(&table, &plan, fields[0].name()).await;
            assert!(
                matches!(bounds, Err(crate::Error::Unsupported { ref message })
                if message.contains("outside the columns"))
            );
            let narrow = TableRead::new(&table, Vec::new(), Vec::new());
            assert!(narrow.to_arrow(std::slice::from_ref(&split)).is_ok());
            let wide = TableRead::new(&table, fields.clone(), Vec::new());
            assert!(
                matches!(wide.to_arrow(&[split]), Err(crate::Error::Unsupported { ref message })
                    if message.contains("outside the columns")),
                "the server ruled on the planned columns only"
            );
        }
    }

    #[tokio::test]
    async fn test_unrestricted_grant_on_a_split_allows_the_read() {
        let table = crate::table::rest_query_auth_table().await;
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let split = split_with_grant(Some(grant_for(&table, false)));
        assert!(
            read.to_arrow(&[split]).is_ok(),
            "an unrestricted grant must let the read through"
        );
    }

    #[test]
    fn test_direct_table_read_fails_closed_when_query_auth_enabled() {
        let table = query_auth_table();
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let split = crate::table::DataSplitBuilder::new()
            .with_snapshot(1)
            .with_partition(crate::spec::BinaryRow::new(0))
            .with_bucket(0)
            .with_bucket_path("memory:/t/bucket-0".to_string())
            .with_total_buckets(1)
            .with_data_files(Vec::new())
            .build()
            .unwrap();
        assert!(
            matches!(
                read.to_arrow(&[split]),
                Err(crate::Error::Unsupported { ref message }) if message.contains("query-auth.enabled")
            ),
            "directly-constructed read of a query-auth.enabled table must fail closed"
        );
    }

    #[test]
    fn test_direct_table_read_validates_and_can_override_parquet_budget() {
        for format_table in [false, true] {
            let table = table_with_invalid_parquet_budget(format_table);
            let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
            assert!(matches!(
                read.to_arrow(&[]),
                Err(crate::Error::DataInvalid { ref message, .. })
                    if message.contains("row-group.parallelism")
            ));

            let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new())
                .with_parquet_read_budget(Arc::new(ReadBudget::default()));
            assert!(read.to_arrow(&[]).is_ok());
        }
    }

    fn table_with_mosaic_prefetch_options(row_groups: &str, max_bytes: &str) -> Table {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("mosaic.read.prefetch-row-groups", row_groups)
            .option("mosaic.read.prefetch-max-bytes", max_bytes);
        Table::new(
            FileIOBuilder::new("memory").build().unwrap(),
            Identifier::new("default", "mosaic_prefetch_t"),
            "memory:/mosaic_prefetch_t".to_string(),
            TableSchema::new(0, &schema.build().unwrap()),
            None,
        )
    }

    #[test]
    fn test_mosaic_prefetch_options_come_from_table_options() {
        let table = table_with_mosaic_prefetch_options("0", "16 mb");
        assert_eq!(
            configured_mosaic_prefetch(&table).unwrap(),
            MosaicPrefetchOptions {
                row_groups: 0,
                max_bytes: 16 * 1024 * 1024,
            }
        );
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        assert!(read.to_arrow(&[]).is_ok());

        for (row_groups, max_bytes) in [("-1", "64 mb"), ("8", "0")] {
            let table = table_with_mosaic_prefetch_options(row_groups, max_bytes);
            let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
            assert!(matches!(
                read.to_arrow(&[]),
                Err(crate::Error::DataInvalid { ref message, .. })
                    if message.contains("mosaic.read.prefetch")
            ));
        }
    }

    #[test]
    fn test_direct_incremental_read_fails_closed_when_query_auth_enabled() {
        let table = query_auth_table();
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let plan = IncrementalPlan::new(IncrementalScanMode::Delta, Vec::new());
        assert!(
            matches!(
                read.to_incremental_arrow(&plan),
                Err(crate::Error::Unsupported { ref message }) if message.contains("query-auth.enabled")
            ),
            "directly-constructed incremental read of a query-auth.enabled table must fail closed"
        );
    }

    #[test]
    fn test_direct_audit_log_read_fails_closed_when_query_auth_enabled() {
        let table = query_auth_table();
        let read = TableRead::new(&table, table.schema.fields().to_vec(), Vec::new());
        let plan = IncrementalPlan::new(IncrementalScanMode::Delta, Vec::new());
        assert!(
            matches!(
                read.to_audit_log_arrow(&plan),
                Err(crate::Error::Unsupported { ref message }) if message.contains("query-auth.enabled")
            ),
            "directly-constructed audit-log read of a query-auth.enabled table must fail closed"
        );
    }

    #[test]
    fn test_diff_accepts_nested_values_but_not_nested_keys() {
        use crate::spec::{
            ArrayType, BinaryType, BlobType, DecimalType, IntType, MapType, MultisetType, RowType,
            TimeType, TimestampType, VarCharType,
        };

        let decimal = DataField::new(
            1,
            "amount".to_string(),
            DataType::Decimal(DecimalType::new(10, 2).unwrap()),
        );
        let nested = DataField::new(
            2,
            "tags".to_string(),
            DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
        );
        let timestamp = DataField::new(
            3,
            "created_at".to_string(),
            DataType::Timestamp(TimestampType::new(6).unwrap()),
        );
        let binary = DataField::new(
            4,
            "payload".to_string(),
            DataType::Binary(BinaryType::new(8).unwrap()),
        );
        let time = DataField::new(
            5,
            "time".to_string(),
            DataType::Time(TimeType::new(3).unwrap()),
        );
        ensure_diff_supported_read_type(&[decimal, timestamp, binary, time], &[0]).unwrap();
        ensure_diff_supported_read_type(std::slice::from_ref(&nested), &[]).unwrap();
        assert!(matches!(
            ensure_diff_supported_read_type(&[nested], &[0]),
            Err(crate::Error::Unsupported { message }) if message.contains("tags")
        ));

        let complex = DataField::new(
            6,
            "complex".to_string(),
            DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
                DataField::new(
                    7,
                    "counts".to_string(),
                    DataType::Map(MapType::new(
                        DataType::VarChar(VarCharType::string_type()),
                        DataType::Multiset(MultisetType::new(DataType::Int(IntType::new()))),
                    )),
                ),
            ])))),
        );
        ensure_diff_supported_read_type(&[complex], &[]).unwrap();

        let unsupported = DataField::new(
            8,
            "blobs".to_string(),
            DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
        );
        assert!(matches!(
            ensure_diff_supported_read_type(&[unsupported], &[]),
            Err(crate::Error::Unsupported { message }) if message.contains("blobs")
        ));
    }

    #[test]
    fn test_diff_nested_struct_ignores_children_of_null_parent() {
        use arrow_array::{Int32Array, StructArray};
        use arrow_buffer::NullBuffer;
        use arrow_schema::{DataType as ArrowDataType, Field};

        let field = Arc::new(Field::new("child", ArrowDataType::Int32, true));
        let left = StructArray::try_new(
            vec![Arc::clone(&field)].into(),
            vec![Arc::new(Int32Array::from(vec![Some(10), Some(20), None]))],
            Some(NullBuffer::from(vec![false, true, true])),
        )
        .unwrap();
        let right = StructArray::try_new(
            vec![field].into(),
            vec![Arc::new(Int32Array::from(vec![Some(99), Some(21), None]))],
            Some(NullBuffer::from(vec![false, true, true])),
        )
        .unwrap();
        assert!(value_equal_at(&left, 0, &right, 0).unwrap());
        assert!(!value_equal_at(&left, 1, &right, 1).unwrap());
        assert!(value_equal_at(&left, 2, &right, 2).unwrap());
        assert!(!value_equal_at(&left, 0, &right, 1).unwrap());
    }

    #[test]
    fn test_diff_nested_list_compares_sliced_values_and_null_elements() {
        use arrow_array::{Float32Array, ListArray};
        use arrow_buffer::{OffsetBuffer, ScalarBuffer};
        use arrow_schema::{DataType as ArrowDataType, Field};

        let element = Arc::new(Field::new("element", ArrowDataType::Float32, true));
        let left = ListArray::new(
            Arc::clone(&element),
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 3, 4, 5])),
            Arc::new(Float32Array::from(vec![
                Some(9.0),
                Some(f32::NAN),
                None,
                Some(-0.0),
                Some(8.0),
            ])),
            None,
        );
        let right = ListArray::new(
            element,
            OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 3, 4, 5])),
            Arc::new(Float32Array::from(vec![
                Some(7.0),
                Some(f32::from_bits(0xffc0_0001)),
                None,
                Some(0.0),
                Some(6.0),
            ])),
            None,
        );
        let left_slice = left.slice(1, 2);
        let right_slice = right.slice(1, 2);
        assert!(value_equal_at(&left_slice, 0, &right_slice, 0).unwrap());
        assert!(!value_equal_at(&left_slice, 1, &right_slice, 1).unwrap());
        assert!(!value_equal_at(&left, 0, &right, 0).unwrap());
    }

    #[test]
    fn test_diff_scalar_compare_distinguishes_null_and_nan_values() {
        use arrow_array::{Float32Array, Int32Array};

        let null = Int32Array::from(vec![None]);
        let zero = Int32Array::from(vec![Some(0)]);
        assert_eq!(
            scalar_compare(&null, 0, &zero, 0).unwrap(),
            Ordering::Less,
            "NULL -> 0 must be reported as a changed value"
        );

        let nan = Float32Array::from(vec![f32::NAN]);
        let one = Float32Array::from(vec![1.0]);
        assert_ne!(
            scalar_compare(&nan, 0, &one, 0).unwrap(),
            Ordering::Equal,
            "NaN must not hide a change to a finite value"
        );

        let negative_nan = Float32Array::from(vec![f32::from_bits(0xffc0_0001)]);
        assert_eq!(
            scalar_compare(&nan, 0, &negative_nan, 0).unwrap(),
            Ordering::Equal,
            "all NaN representations must compare equal like Java Float.compare"
        );

        let negative_zero = Float32Array::from(vec![-0.0]);
        let positive_zero = Float32Array::from(vec![0.0]);
        assert_ne!(
            scalar_compare(&negative_zero, 0, &positive_zero, 0).unwrap(),
            Ordering::Equal,
            "signed zero must remain distinguishable like Java Float.compare"
        );
    }
}
