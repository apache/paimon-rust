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

//! Resolve BLOB descriptors after primary-key merge and row selection.

use super::blob_resolver::{resolve_blob_column, resolve_descriptor_column, BlobReadLimiter};
use super::data_evolution_reader::BlobViewResolver;
use super::managed_blob_writer::{managed_blob_kind, ManagedBlobKind};
use super::read_limit::take_limited_batch;
use super::{ArrowRecordBatchStream, Table};
use crate::arrow::format::FilePredicates;
use crate::io::FileIO;
use crate::spec::{CoreOptions, DataField, Predicate, PredicateOperator};
use crate::Result;
use arrow_array::{
    Array, ArrayRef, BooleanArray, LargeBinaryArray, ListArray, MapArray, RecordBatch, StructArray,
    UInt32Array, UInt64Array,
};
use arrow_buffer::{OffsetBuffer, ScalarBuffer};
use arrow_schema::DataType as ArrowDataType;
use futures::StreamExt;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

pub(crate) fn resolve_primary_key_blob_stream(
    stream: ArrowRecordBatchStream,
    fields: &[DataField],
    options: &CoreOptions<'_>,
    file_io: FileIO,
    parallelism: usize,
    limit: Option<usize>,
) -> ArrowRecordBatchStream {
    let selected = resolved_primary_key_blob_fields(fields, options);
    if selected.is_empty() && limit.is_none() {
        return stream;
    }
    let limiter = BlobReadLimiter::with_parallelism(parallelism);
    Box::pin(async_stream::try_stream! {
        let mut stream = stream;
        let mut remaining = limit;
        while remaining != Some(0) {
            let Some(batch) = stream.next().await else { break };
            let batch = take_limited_batch(batch?, &mut remaining);
            yield resolve_batch(batch, &selected, &file_io, &limiter).await?;
        }
    })
}

pub(crate) fn resolved_primary_key_blob_fields(
    fields: &[DataField],
    options: &CoreOptions<'_>,
) -> Vec<(usize, ManagedBlobKind)> {
    if options.blob_as_descriptor() {
        return Vec::new();
    }
    let descriptor_fields = options.blob_descriptor_fields();
    let inline_fields = options.blob_inline_fields();
    let video_fields = options.video_frame_fields();
    fields
        .iter()
        .enumerate()
        .filter_map(|(index, field)| {
            // Video frames remain lazy VideoFrameDescriptors, a distinct format.
            if video_fields.contains(field.name()) {
                return None;
            }
            let kind = managed_blob_kind(field.data_type())?;
            (!inline_fields.contains(field.name()) || descriptor_fields.contains(field.name()))
                .then_some((index, kind))
        })
        .collect()
}

fn resolved_blob_indices(fields: &[DataField], options: &CoreOptions<'_>) -> HashSet<usize> {
    resolved_primary_key_blob_fields(fields, options)
        .into_iter()
        .map(|(index, _)| index)
        .collect()
}

fn predicate_uses_resolved_blob(
    predicate: &Predicate,
    resolved: &HashSet<usize>,
    fields: &[DataField],
) -> bool {
    let mut referenced = Vec::new();
    crate::arrow::residual::collect_predicate_leaf_refs(predicate, &mut referenced);
    referenced.iter().any(|(name, index)| {
        !crate::spec::is_row_tracking_column(name)
            && fields
                .iter()
                .position(|field| field.name() == *name)
                .or_else(|| fields.get(*index).map(|_| *index))
                .is_some_and(|index| resolved.contains(&index))
    })
}

/// Drop payload predicates from file and stats pruning while retaining safe
/// predicates on ordinary columns. The full filter remains on TableRead.
pub(crate) fn scan_predicates(table: &Table, predicates: &[Predicate]) -> Vec<Predicate> {
    if predicates.is_empty() {
        return Vec::new();
    }
    let options = table.schema().core_options();
    let fields = table.schema().fields();
    let mut resolved = if table.schema().primary_keys().is_empty() {
        HashSet::new()
    } else {
        resolved_blob_indices(fields, &options)
    };
    // Even in descriptor mode a non-null reference can point to a null BLOB.
    // Statistics and indexes describe the references stored in this table.
    if table.has_blob_view_catalog() && options.blob_view_resolve_enabled() {
        let views = options.blob_view_fields();
        if !views.is_empty() {
            resolved.extend(
                fields
                    .iter()
                    .enumerate()
                    .filter_map(|(i, field)| views.contains(field.name()).then_some(i)),
            );
        }
    }
    if resolved.is_empty() {
        return predicates.to_vec();
    }
    predicates
        .iter()
        .filter(|predicate| !predicate_uses_resolved_blob(predicate, &resolved, fields))
        .cloned()
        .collect()
}

/// BLOB filters run on aligned rows. A mixed predicate can also require the
/// synthesized row ID, which file-level projection widening skips.
pub(super) fn blob_scan_fields(
    read_type: &[DataField],
    predicates: &FilePredicates,
) -> Vec<DataField> {
    let mut fields = crate::arrow::residual::widen_scan_fields(read_type, Some(predicates));
    if predicates
        .predicates
        .iter()
        .any(super::row_id_predicate::references_row_id)
        && !fields
            .iter()
            .any(|f| crate::spec::is_row_id_column(f.name()))
    {
        fields.push(crate::spec::row_id_data_field());
    }
    fields
}

/// Resolve managed descriptors and inline views on the rows that need them.
pub(crate) struct ManagedBlobReadPlan {
    scan_fields: Vec<DataField>,
    output_fields: Vec<DataField>,
    predicates: FilePredicates,
    views: Option<BlobViewResolver>,
    view_fields: HashSet<String>,
    managed_entries: HashMap<String, bool>,
}

impl ManagedBlobReadPlan {
    pub(crate) fn new(
        read_type: &[DataField],
        predicates: &[Predicate],
        table_fields: &[DataField],
        options: &CoreOptions<'_>,
    ) -> Option<Self> {
        let resolved = resolved_blob_indices(table_fields, options);
        predicates
            .iter()
            .any(|predicate| predicate_uses_resolved_blob(predicate, &resolved, table_fields))
            .then(|| Self::build(read_type, predicates, table_fields))
    }

    fn build(
        read_type: &[DataField],
        predicates: &[Predicate],
        table_fields: &[DataField],
    ) -> Self {
        let predicates = FilePredicates {
            predicates: predicates.to_vec(),
            row_filter_factory: None,
            file_fields: table_fields.to_vec(),
        };
        Self {
            scan_fields: blob_scan_fields(read_type, &predicates),
            output_fields: read_type.to_vec(),
            predicates,
            views: None,
            view_fields: HashSet::new(),
            managed_entries: HashMap::new(),
        }
    }

    pub(super) fn with_views(
        read_type: &[DataField],
        predicates: &[Predicate],
        table_fields: &[DataField],
        options: &CoreOptions<'_>,
        views: Option<BlobViewResolver>,
    ) -> Result<Option<Self>> {
        if views.is_none() {
            return Ok(Self::new(read_type, predicates, table_fields, options));
        }
        let mut plan = Self::build(read_type, predicates, table_fields);
        plan.views = views;
        plan.view_fields = options.blob_view_fields();
        if options.data_evolution_enabled() && !options.blob_as_descriptor() {
            // Only scalar, non-inline DE descriptors point at whole .blob
            // entries. Collection elements and external ranges do not.
            let inline = options.blob_inline_fields();
            for (index, kind) in resolved_primary_key_blob_fields(&plan.scan_fields, options) {
                let name = plan.scan_fields[index].name();
                if matches!(kind, ManagedBlobKind::Scalar) && !inline.contains(name) {
                    plan.managed_entries
                        .insert(name.to_owned(), options.blob_read_verify_crc()?);
                }
            }
        }
        Ok(Some(plan))
    }

    pub(crate) fn scan_fields(&self) -> &[DataField] {
        &self.scan_fields
    }

    pub(crate) fn finish(
        self,
        stream: ArrowRecordBatchStream,
        options: &CoreOptions<'_>,
        file_io: FileIO,
        parallelism: usize,
        limit: Option<usize>,
    ) -> ArrowRecordBatchStream {
        let mut resolved = resolved_primary_key_blob_fields(&self.scan_fields, options);
        resolved.extend(
            self.scan_fields
                .iter()
                .enumerate()
                .filter_map(|(i, field)| {
                    self.view_fields
                        .contains(field.name())
                        .then_some((i, ManagedBlobKind::Scalar))
                }),
        );
        let output_fields = resolved
            .iter()
            .copied()
            .filter(|(index, _)| {
                self.output_fields
                    .iter()
                    .any(|field| field.name() == self.scan_fields[*index].name())
            })
            .collect::<Vec<_>>();
        let mut all_resolved = resolved_blob_indices(&self.predicates.file_fields, options);
        all_resolved.extend(
            self.predicates
                .file_fields
                .iter()
                .enumerate()
                .filter_map(|(i, field)| self.view_fields.contains(field.name()).then_some(i)),
        );
        let ordinary_predicates = FilePredicates {
            predicates: self
                .predicates
                .predicates
                .iter()
                .filter(|predicate| {
                    !predicate_uses_resolved_blob(
                        predicate,
                        &all_resolved,
                        &self.predicates.file_fields,
                    )
                })
                .cloned()
                .collect(),
            row_filter_factory: None,
            file_fields: self.predicates.file_fields.clone(),
        };
        let limiter = BlobReadLimiter::with_parallelism(parallelism);
        Box::pin(async_stream::try_stream! {
            let mut stream = stream;
            let mut remaining = limit;
            'batches: while remaining != Some(0) {
                let Some(batch) = stream.next().await else { break };
                let batch = crate::arrow::residual::filter_record_batch_by_predicates(
                    batch?, &ordinary_predicates, &self.scan_fields,
                )?;
                // Inspect at most the remaining quota of candidate rows. Even
                // if every candidate matches, none is beyond LIMIT. Rejected
                // rows consume no quota; shrink the next batch accordingly.
                let mut offset = 0;
                while offset < batch.num_rows() {
                    if remaining == Some(0) { break 'batches; }
                    let width = remaining.unwrap_or(batch.num_rows()).min(batch.num_rows() - offset);
                    let candidate = batch.slice(offset, width);
                    offset += width;
                    let mut filter = BlobPredicateBatch::new(
                        candidate, &self,
                        &resolved, &file_io, &limiter,
                    );
                    let mut selected = vec![true; filter.batch.num_rows()];
                    for predicate in &self.predicates.predicates {
                        selected = filter.evaluate(predicate, selected, false).await?;
                    }
                    // Cache predicate payloads, and fetch output-only payloads
                    // solely for rows that survived Boolean short-circuiting.
                    filter.resolve_fields(&output_fields, &selected, false).await?;
                    let candidate = arrow_select::filter::filter_record_batch(
                        &filter.batch, &BooleanArray::from(selected),
                    ).map_err(|error| invalid(&error.to_string()))?;
                    let candidate = take_limited_batch(candidate, &mut remaining);
                    if candidate.num_rows() == 0 { continue; }
                    let batch = candidate;
                    let indices = self.output_fields
                        .iter()
                        .map(|field| batch.schema().index_of(field.name()))
                        .collect::<std::result::Result<Vec<_>, _>>()
                        .map_err(|error| crate::Error::DataInvalid {
                            message: format!("Managed BLOB output projection is missing a column: {error}"),
                            source: Some(Box::new(error)),
                        })?;
                    let output = batch.project(&indices).map_err(|error| crate::Error::DataInvalid {
                        message: format!("Failed to project managed BLOB read output: {error}"),
                        source: Some(Box::new(error)),
                    })?;
                    let source_fields = indices.iter()
                        .map(|index| self.scan_fields[*index].clone()).collect::<Vec<_>>();
                    let schema = crate::arrow::build_target_arrow_schema(&self.output_fields)?;
                    let schema = super::data_file_reader::projected_schema(&schema, &output);
                    yield super::data_file_reader::project_residual_output(
                        output, &source_fields, &self.output_fields, schema,
                    )?;
                }
            }
        })
    }
}

/// Java's descriptor rows resolve a payload only when a predicate accesses it.
/// Apply the same AND/OR short-circuiting to batches, caching resolved rows so
/// repeated leaves and output projection do not fetch a payload twice.
struct BlobPredicateBatch<'a> {
    batch: RecordBatch,
    plan: &'a ManagedBlobReadPlan,
    blob_fields: &'a [(usize, ManagedBlobKind)],
    resolved: HashMap<usize, Vec<bool>>,
    file_io: &'a FileIO,
    limiter: &'a BlobReadLimiter,
}

impl<'a> BlobPredicateBatch<'a> {
    fn new(
        batch: RecordBatch,
        plan: &'a ManagedBlobReadPlan,
        blob_fields: &'a [(usize, ManagedBlobKind)],
        file_io: &'a FileIO,
        limiter: &'a BlobReadLimiter,
    ) -> Self {
        Self {
            batch,
            plan,
            blob_fields,
            resolved: HashMap::new(),
            file_io,
            limiter,
        }
    }

    fn evaluate<'b>(
        &'b mut self,
        predicate: &'b Predicate,
        active: Vec<bool>,
        negated: bool,
    ) -> futures::future::BoxFuture<'b, Result<Vec<bool>>> {
        Box::pin(async move {
            if !active.iter().any(|selected| *selected) {
                return Ok(active);
            }
            match predicate {
                Predicate::AlwaysTrue | Predicate::AlwaysFalse => {
                    Ok(if matches!(predicate, Predicate::AlwaysTrue) != negated {
                        active
                    } else {
                        vec![false; active.len()]
                    })
                }
                // Carry NOT down to the leaves. Inverting a two-valued mask
                // would make NOT(NULL = x) true after NULL collapsed to false.
                Predicate::Not(child) => self.evaluate(child, active, !negated).await,
                Predicate::And(children) | Predicate::Or(children) => {
                    if matches!(predicate, Predicate::And(_)) != negated {
                        let mut selected = active;
                        for child in children {
                            selected = self.evaluate(child, selected, negated).await?;
                        }
                        Ok(selected)
                    } else {
                        let mut pending = active;
                        let mut selected = vec![false; pending.len()];
                        for child in children {
                            let matched = self.evaluate(child, pending.clone(), negated).await?;
                            for row in 0..pending.len() {
                                selected[row] |= matched[row];
                                pending[row] &= !matched[row];
                            }
                        }
                        Ok(selected)
                    }
                }
                Predicate::Leaf { op, .. } | Predicate::NestedLeaf { op, .. } => {
                    let fields = self
                        .blob_fields
                        .iter()
                        .copied()
                        .filter(|(index, _)| {
                            predicate_uses_resolved_blob(
                                predicate,
                                &HashSet::from([*index]),
                                &self.plan.scan_fields,
                            )
                        })
                        .collect::<Vec<_>>();
                    let validity_only =
                        matches!(op, PredicateOperator::IsNull | PredicateOperator::IsNotNull);
                    self.resolve_fields(&fields, &active, validity_only).await?;
                    let evaluate = if negated {
                        crate::arrow::residual::evaluate_negated_mask
                    } else {
                        crate::arrow::residual::evaluate_predicate_mask
                    };
                    let mask = evaluate(
                        &self.batch,
                        predicate,
                        &self.plan.predicates.file_fields,
                        &self.plan.scan_fields,
                    )?;
                    Ok(active
                        .iter()
                        .enumerate()
                        .map(|(row, active)| {
                            *active && mask.as_ref().is_none_or(|mask| mask.value(row))
                        })
                        .collect())
                }
            }
        })
    }

    async fn resolve_fields(
        &mut self,
        fields: &[(usize, ManagedBlobKind)],
        active: &[bool],
        validity_only: bool,
    ) -> Result<()> {
        for &(index, kind) in fields {
            let name = self.plan.scan_fields[index].name();
            // Ordinary descriptor validity is already known. A reference
            // can point to an upstream NULL, so views still need a lookup.
            if validity_only && !self.plan.view_fields.contains(name) {
                continue;
            }
            let resolved = self
                .resolved
                .entry(index)
                .or_insert_with(|| vec![false; active.len()]);
            let pending = active
                .iter()
                .zip(resolved.iter())
                .map(|(active, resolved)| *active && !*resolved)
                .collect::<Vec<_>>();
            let count = pending.iter().filter(|pending| **pending).count();
            if count == 0 {
                continue;
            }
            let selected = if count == self.batch.num_rows() {
                self.batch.clone()
            } else {
                arrow_select::filter::filter_record_batch(
                    &self.batch,
                    &BooleanArray::from(pending.clone()),
                )
                .map_err(|error| invalid(&error.to_string()))?
            };
            let selected = if self.plan.view_fields.contains(name) {
                self.plan
                    .views
                    .as_ref()
                    .unwrap()
                    .resolve_batch(selected, &HashSet::from([name.to_owned()]), validity_only)
                    .await?
            } else if let Some(&verify_crc) = self.plan.managed_entries.get(name) {
                let mut columns = selected.columns().to_vec();
                let values = blob_values(columns[index].as_ref())?;
                columns[index] = Arc::new(
                    resolve_blob_column(
                        values,
                        self.file_io,
                        self.limiter.clone(),
                        Some(verify_crc),
                    )
                    .await?,
                );
                RecordBatch::try_new(selected.schema(), columns)
                    .map_err(|error| invalid(&error.to_string()))?
            } else {
                resolve_batch(selected, &[(index, kind)], self.file_io, self.limiter).await?
            };
            if count == self.batch.num_rows() {
                self.batch = selected;
            } else {
                let values = arrow_select::concat::concat(&[
                    self.batch.column(index).as_ref(),
                    selected.column(index).as_ref(),
                ])
                .map_err(|error| invalid(&error.to_string()))?;
                let mut next = self.batch.num_rows() as u64;
                let indices = UInt64Array::from(
                    pending
                        .iter()
                        .enumerate()
                        .map(|(row, selected)| {
                            if *selected {
                                let index = next;
                                next += 1;
                                index
                            } else {
                                row as u64
                            }
                        })
                        .collect::<Vec<_>>(),
                );
                let mut columns = self.batch.columns().to_vec();
                columns[index] = arrow_select::take::take(values.as_ref(), &indices, None)
                    .map_err(|error| invalid(&error.to_string()))?;
                self.batch = RecordBatch::try_new(self.batch.schema(), columns)
                    .map_err(|error| invalid(&error.to_string()))?;
            }
            if validity_only {
                // Valid references are still available for a later payload read.
                continue;
            }
            for (resolved, pending) in resolved.iter_mut().zip(pending) {
                *resolved |= pending;
            }
        }
        Ok(())
    }
}

async fn resolve_batch(
    batch: RecordBatch,
    fields: &[(usize, ManagedBlobKind)],
    file_io: &FileIO,
    limiter: &BlobReadLimiter,
) -> Result<RecordBatch> {
    if fields.is_empty() || batch.num_rows() == 0 {
        return Ok(batch);
    }
    let mut columns = batch.columns().to_vec();
    for &(index, kind) in fields {
        let column = match kind {
            ManagedBlobKind::Scalar => {
                let values = blob_values(columns[index].as_ref())?;
                Arc::new(resolve_descriptor_column(values, file_io, limiter.clone()).await?)
                    as ArrayRef
            }
            ManagedBlobKind::Array => {
                let array = columns[index]
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .ok_or_else(|| invalid("ARRAY<BLOB> requires ListArray"))?;
                let values = blob_values(array.values().as_ref())?;
                let visible = visible_child_values(values, array.offsets(), array)?;
                let resolved = Arc::new(
                    resolve_descriptor_column(&visible.values, file_io, limiter.clone()).await?,
                );
                let ArrowDataType::List(element) = array.data_type() else {
                    unreachable!()
                };
                Arc::new(
                    ListArray::try_new(
                        element.clone(),
                        visible.offsets,
                        resolved,
                        array.nulls().cloned(),
                    )
                    .map_err(|error| invalid(&error.to_string()))?,
                )
            }
            ManagedBlobKind::Map => {
                let map = columns[index]
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .ok_or_else(|| invalid("MAP<X, BLOB> requires MapArray"))?;
                let values = blob_values(map.entries().column(1).as_ref())?;
                let visible = visible_child_values(values, map.offsets(), map)?;
                let resolved = Arc::new(
                    resolve_descriptor_column(&visible.values, file_io, limiter.clone()).await?,
                );
                let ArrowDataType::Map(entries_field, ordered) = map.data_type() else {
                    unreachable!()
                };
                let ArrowDataType::Struct(entry_fields) = entries_field.data_type() else {
                    unreachable!()
                };
                let keys = match visible.indices {
                    Some(indices) => {
                        arrow_select::take::take(map.entries().column(0).as_ref(), &indices, None)
                            .map_err(|error| invalid(&error.to_string()))?
                    }
                    None => map.entries().column(0).clone(),
                };
                let entries =
                    StructArray::try_new(entry_fields.clone(), vec![keys, resolved], None)
                        .map_err(|error| invalid(&error.to_string()))?;
                Arc::new(
                    MapArray::try_new(
                        entries_field.clone(),
                        visible.offsets,
                        entries,
                        map.nulls().cloned(),
                        *ordered,
                    )
                    .map_err(|error| invalid(&error.to_string()))?,
                )
            }
        };
        columns[index] = column;
    }
    RecordBatch::try_new(batch.schema(), columns).map_err(|error| invalid(&error.to_string()))
}

struct VisibleBlobChildren {
    values: LargeBinaryArray,
    offsets: OffsetBuffer<i32>,
    indices: Option<UInt32Array>,
}

/// Drop children outside sliced parents or beneath NULL parents. Rebase the
/// offsets and select the same map keys. Filling hidden values with NULL would
/// violate a non-nullable element/value type, despite those slots being unused.
fn visible_child_values(
    values: &LargeBinaryArray,
    offsets: &OffsetBuffer<i32>,
    parents: &dyn Array,
) -> Result<VisibleBlobChildren> {
    if offsets.len() != parents.len() + 1 {
        return Err(invalid("BLOB collection offsets do not match parent rows"));
    }
    if parents.null_count() == 0
        && offsets[0] == 0
        && offsets[parents.len()] as usize == values.len()
    {
        return Ok(VisibleBlobChildren {
            values: values.clone(),
            offsets: offsets.clone(),
            indices: None,
        });
    }
    let mut indices = Vec::new();
    let mut output_offsets = vec![0_i32];
    for row in 0..parents.len() {
        if parents.is_valid(row) {
            let start = usize::try_from(offsets[row])
                .map_err(|_| invalid("Negative BLOB collection offset"))?;
            let end = usize::try_from(offsets[row + 1])
                .map_err(|_| invalid("Negative BLOB collection offset"))?;
            if start > end || end > values.len() {
                return Err(invalid("BLOB collection offset exceeds child values"));
            }
            indices.extend((start..end).map(|index| index as u32));
        }
        output_offsets.push(
            i32::try_from(indices.len())
                .map_err(|_| invalid("BLOB collection exceeds i32 offsets"))?,
        );
    }
    let indices = UInt32Array::from(indices);
    let selected = arrow_select::take::take(values, &indices, None)
        .map_err(|error| invalid(&error.to_string()))?;
    Ok(VisibleBlobChildren {
        values: blob_values(selected.as_ref())?.clone(),
        offsets: OffsetBuffer::new(ScalarBuffer::from(output_offsets)),
        indices: Some(indices),
    })
}

fn blob_values(array: &dyn Array) -> Result<&LargeBinaryArray> {
    array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| invalid("BLOB values require LargeBinaryArray"))
}

fn invalid(message: &str) -> crate::Error {
    crate::Error::DataInvalid {
        message: message.to_string(),
        source: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::FileIOBuilder;
    use crate::spec::BlobDescriptor;
    use arrow_array::StringArray;
    use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow_schema::{Field, Schema};

    #[tokio::test]
    async fn video_frames_remain_lazy_descriptors() {
        use crate::spec::{BlobType, DataType, VideoFrameDescriptor};
        use futures::TryStreamExt;

        let frame = VideoFrameDescriptor::new("memory:/must-not-open-video".into(), 0, 8, 2)
            .unwrap()
            .serialize();
        let fields = [DataField::new(
            0,
            "frame".into(),
            DataType::Blob(BlobType::new()),
        )];
        let batch = RecordBatch::try_from_iter([(
            "frame",
            Arc::new(LargeBinaryArray::from(vec![frame.as_slice()])) as ArrayRef,
        )])
        .unwrap();
        let options = HashMap::from([("video-frame-field".into(), "frame".into())]);
        let stream = Box::pin(futures::stream::iter([Ok(batch)]));
        let batches: Vec<_> = resolve_primary_key_blob_stream(
            stream,
            &fields,
            &CoreOptions::new(&options),
            FileIOBuilder::new("memory").build().unwrap(),
            2,
            None,
        )
        .try_collect()
        .await
        .unwrap();
        assert_eq!(batches.len(), 1);
        let values = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .unwrap();
        assert_eq!(values.value(0), frame);
    }

    #[tokio::test]
    async fn payload_filter_short_circuits_boolean_branches_and_null_checks() {
        use crate::spec::{BlobType, DataType, Datum, IntType, PredicateBuilder};
        use futures::TryStreamExt;

        let io = FileIOBuilder::new("memory").build().unwrap();
        io.new_output("memory:/predicate-selected")
            .unwrap()
            .write(bytes::Bytes::from_static(b"yes"))
            .await
            .unwrap();
        let good = BlobDescriptor::new("memory:/predicate-selected".into(), 0, 3).serialize();
        let missing = BlobDescriptor::new("memory:/must-not-open".into(), 0, 3).serialize();
        let fields = vec![
            DataField::new(0, "id".into(), DataType::Int(IntType::new())),
            DataField::new(1, "payload".into(), DataType::Blob(BlobType::new())),
        ];
        let batch = RecordBatch::try_new(
            crate::arrow::build_target_arrow_schema(&fields).unwrap(),
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![1, 2, 3])),
                Arc::new(LargeBinaryArray::from(vec![
                    Some(missing.as_slice()),
                    Some(good.as_slice()),
                    None,
                ])),
            ],
        )
        .unwrap();
        let builder = PredicateBuilder::new(&fields);
        let equal_payload = builder
            .equal("payload", Datum::Bytes(b"yes".to_vec()))
            .unwrap();
        let id_one = builder.equal("id", Datum::Int(1)).unwrap();
        let cases = [
            (
                Predicate::Or(vec![id_one.clone(), equal_payload.clone()]),
                vec![1, 2],
            ),
            (
                Predicate::Or(vec![
                    Predicate::And(vec![
                        id_one.clone(),
                        builder.is_not_null("payload").unwrap(),
                    ]),
                    Predicate::And(vec![equal_payload.clone(), equal_payload.clone()]),
                ]),
                vec![1, 2],
            ),
            (
                Predicate::And(vec![
                    builder.is_not_null("payload").unwrap(),
                    Predicate::Not(Box::new(Predicate::Or(vec![
                        id_one,
                        builder
                            .not_equal("payload", Datum::Bytes(b"yes".to_vec()))
                            .unwrap(),
                    ]))),
                ]),
                vec![2],
            ),
            (builder.is_null("payload").unwrap(), vec![3]),
            (builder.is_not_null("payload").unwrap(), vec![1, 2]),
        ];
        let options = std::collections::HashMap::new();
        let options = CoreOptions::new(&options);
        for (predicate, expected) in cases {
            for limit in [None, Some(1), Some(2)] {
                let plan = ManagedBlobReadPlan::new(
                    &fields[..1],
                    std::slice::from_ref(&predicate),
                    &fields,
                    &options,
                )
                .unwrap();
                let stream = Box::pin(futures::stream::iter(vec![Ok(batch.clone())]));
                let batches: Vec<RecordBatch> = plan
                    .finish(stream, &options, io.clone(), 2, limit)
                    .try_collect()
                    .await
                    .unwrap();
                let actual: Vec<i32> = batches
                    .iter()
                    .flat_map(|batch| {
                        batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<arrow_array::Int32Array>()
                            .unwrap()
                            .values()
                            .to_vec()
                    })
                    .collect();
                assert_eq!(
                    actual,
                    expected[..limit.unwrap_or(expected.len()).min(expected.len())]
                );
            }
        }
    }

    #[tokio::test]
    async fn nested_and_blob_predicates_restore_pruned_row_output() {
        use crate::spec::{
            BlobType, DataType, Datum, IntType, PredicateBuilder, RowType, VarCharType,
        };
        use arrow_array::{Int32Array, StringArray};
        use futures::TryStreamExt;

        let io = FileIOBuilder::new("memory").build().unwrap();
        io.new_output("memory:/nested-blob")
            .unwrap()
            .write(bytes::Bytes::from_static(b"yes"))
            .await
            .unwrap();
        let descriptor = BlobDescriptor::new("memory:/nested-blob".into(), 0, 3).serialize();
        let score = DataField::new(10, "score".into(), DataType::Int(IntType::new()));
        let label = DataField::new(
            11,
            "label".into(),
            DataType::VarChar(VarCharType::string_type()),
        );
        let fields = vec![
            DataField::new(
                0,
                "profile".into(),
                DataType::Row(RowType::new(vec![score, label.clone()])),
            ),
            DataField::new(1, "payload".into(), DataType::Blob(BlobType::new())),
        ];
        let output = vec![DataField::new(
            0,
            "profile".into(),
            DataType::Row(RowType::new(vec![label])),
        )];
        let schema = crate::arrow::build_target_arrow_schema(&fields).unwrap();
        let ArrowDataType::Struct(children) = schema.field(0).data_type() else {
            unreachable!()
        };
        let profiles = StructArray::new(
            children.clone(),
            vec![
                Arc::new(Int32Array::from(vec![7, 8])),
                Arc::new(StringArray::from(vec!["selected", "discarded"])),
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(profiles),
                Arc::new(LargeBinaryArray::from(vec![
                    descriptor.as_slice(),
                    descriptor.as_slice(),
                ])),
            ],
        )
        .unwrap();
        let builder = PredicateBuilder::new(&fields);
        let score = builder.nested_field("profile", &["score"]).unwrap();
        let predicate = Predicate::and(vec![
            builder.equal(&score, Datum::Int(7)).unwrap(),
            builder
                .equal("payload", Datum::Bytes(b"yes".to_vec()))
                .unwrap(),
        ]);
        let values = HashMap::new();
        let options = CoreOptions::new(&values);
        let plan = ManagedBlobReadPlan::new(&output, &[predicate], &fields, &options).unwrap();
        let stream = Box::pin(futures::stream::iter(vec![Ok(batch)]));
        let batches: Vec<_> = plan
            .finish(stream, &options, io, 1, None)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch.schema(),
            crate::arrow::build_target_arrow_schema(&output).unwrap()
        );
        let profile = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let label = profile
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(label.value(0), "selected");
    }

    #[tokio::test]
    async fn predicate_and_output_share_payload_bytes_resembling_a_descriptor() {
        use crate::spec::{BlobType, DataType, Datum, PredicateBuilder};
        use futures::TryStreamExt;

        let io = FileIOBuilder::new("memory").build().unwrap();
        let payload =
            BlobDescriptor::new("memory:/returned-bytes-must-not-open".into(), 0, 3).serialize();
        io.new_output("memory:/predicate-payload")
            .unwrap()
            .write(bytes::Bytes::from(payload.clone()))
            .await
            .unwrap();
        let descriptor =
            BlobDescriptor::new("memory:/predicate-payload".into(), 0, payload.len() as i64)
                .serialize();
        let fields = vec![DataField::new(
            0,
            "payload".into(),
            DataType::Blob(BlobType::new()),
        )];
        let batch = RecordBatch::try_new(
            crate::arrow::build_target_arrow_schema(&fields).unwrap(),
            vec![Arc::new(LargeBinaryArray::from(vec![Some(
                descriptor.as_slice(),
            )]))],
        )
        .unwrap();
        let predicate = PredicateBuilder::new(&fields)
            .equal("payload", Datum::Bytes(payload.clone()))
            .unwrap();
        let options = std::collections::HashMap::new();
        let options = CoreOptions::new(&options);
        let plan = ManagedBlobReadPlan::new(
            &fields,
            &[Predicate::And(vec![predicate.clone(), predicate])],
            &fields,
            &options,
        )
        .unwrap();
        let stream = Box::pin(futures::stream::iter(vec![Ok(batch)]));
        let batches: Vec<RecordBatch> = plan
            .finish(stream, &options, io, 2, None)
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(
            batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<LargeBinaryArray>()
                .unwrap()
                .value(0),
            payload
        );
    }

    #[tokio::test]
    async fn collection_limit_skips_unselected_children_with_both_nullabilities() {
        use crate::spec::{ArrayType, BlobType, DataType, MapType, VarCharType};
        use futures::TryStreamExt;
        for nullable in [true, false] {
            let io = FileIOBuilder::new("memory").build().unwrap();
            io.new_output("memory:/selected")
                .unwrap()
                .write(bytes::Bytes::from_static(b"selected"))
                .await
                .unwrap();
            let selected = BlobDescriptor::new("memory:/selected".into(), 0, 8).serialize();
            let missing = BlobDescriptor::new("memory:/missing".into(), 0, 8).serialize();
            let fields = vec![
                DataField::new(
                    0,
                    "items".into(),
                    DataType::Array(ArrayType::new(DataType::Blob(BlobType::with_nullable(
                        nullable,
                    )))),
                ),
                DataField::new(
                    1,
                    "named".into(),
                    DataType::Map(MapType::new(
                        DataType::VarChar(VarCharType::string_type()),
                        DataType::Blob(BlobType::with_nullable(nullable)),
                    )),
                ),
            ];
            let schema = crate::arrow::build_target_arrow_schema(&fields).unwrap();
            let values: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
                Some(selected.as_slice()),
                Some(missing.as_slice()),
            ]));
            let ArrowDataType::List(element) = schema.field(0).data_type() else {
                panic!("expected list")
            };
            let offsets = OffsetBuffer::new(ScalarBuffer::from(vec![0, 1, 2]));
            let list: ArrayRef = Arc::new(
                ListArray::try_new(element.clone(), offsets.clone(), values.clone(), None).unwrap(),
            );
            let ArrowDataType::Map(entries_field, ordered) = schema.field(1).data_type() else {
                panic!("expected map")
            };
            let ArrowDataType::Struct(entry_fields) = entries_field.data_type() else {
                panic!("expected entries")
            };
            let entries = StructArray::try_new(
                entry_fields.clone(),
                vec![Arc::new(StringArray::from(vec!["keep", "skip"])), values],
                None,
            )
            .unwrap();
            let map: ArrayRef = Arc::new(
                MapArray::try_new(entries_field.clone(), offsets, entries, None, *ordered).unwrap(),
            );
            let batch = RecordBatch::try_new(schema, vec![list, map]).unwrap();
            let stream = Box::pin(futures::stream::iter(vec![Ok(batch)]));
            let batches: Vec<_> = resolve_primary_key_blob_stream(
                stream,
                &fields,
                &CoreOptions::new(&std::collections::HashMap::new()),
                io,
                2,
                Some(1),
            )
            .try_collect()
            .await
            .unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].num_rows(), 1);
            let list = batches[0]
                .column(0)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            let items = list.value(0);
            assert_eq!(
                items
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .unwrap()
                    .value(0),
                b"selected"
            );
            let map = batches[0]
                .column(1)
                .as_any()
                .downcast_ref::<MapArray>()
                .unwrap();
            let entries = map.value(0);
            assert_eq!(
                entries
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0),
                "keep"
            );
            assert_eq!(
                entries
                    .column(1)
                    .as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .unwrap()
                    .value(0),
                b"selected"
            );
        }
    }

    #[tokio::test]
    async fn null_array_parent_does_not_fetch_hidden_descriptor() {
        let missing =
            BlobDescriptor::new("memory:/missing-managed.blob".to_string(), 0, 4).serialize();
        let values = Arc::new(LargeBinaryArray::from(vec![Some(missing.as_slice())]));
        let element = Arc::new(Field::new("element", ArrowDataType::LargeBinary, true));
        let array = Arc::new(
            ListArray::try_new(
                element.clone(),
                OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
                values,
                Some(NullBuffer::from(vec![false])),
            )
            .unwrap(),
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "items",
            ArrowDataType::List(element),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
        let io = FileIOBuilder::new("memory").build().unwrap();
        let resolved = resolve_batch(
            batch,
            &[(0, ManagedBlobKind::Array)],
            &io,
            &BlobReadLimiter::new(),
        )
        .await
        .unwrap();
        let array = resolved
            .column(0)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert!(array.is_null(0));
        assert_eq!(array.values().len(), 0);
    }

    #[tokio::test]
    async fn null_map_parent_does_not_fetch_hidden_descriptor() {
        let missing =
            BlobDescriptor::new("memory:/missing-managed.blob".to_string(), 0, 4).serialize();
        let entry_fields = vec![
            Arc::new(Field::new("key", ArrowDataType::Utf8, false)),
            Arc::new(Field::new("value", ArrowDataType::LargeBinary, true)),
        ];
        let entries = StructArray::try_new(
            entry_fields.clone().into(),
            vec![
                Arc::new(StringArray::from(vec!["hidden"])),
                Arc::new(LargeBinaryArray::from(vec![Some(missing.as_slice())])),
            ],
            None,
        )
        .unwrap();
        let entry_field = Arc::new(Field::new(
            "entries",
            ArrowDataType::Struct(entry_fields.into()),
            false,
        ));
        let map = Arc::new(
            MapArray::try_new(
                entry_field.clone(),
                OffsetBuffer::new(ScalarBuffer::from(vec![0, 1])),
                entries,
                Some(NullBuffer::from(vec![false])),
                false,
            )
            .unwrap(),
        );
        let schema = Arc::new(Schema::new(vec![Field::new(
            "named",
            ArrowDataType::Map(entry_field, false),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![map]).unwrap();
        let io = FileIOBuilder::new("memory").build().unwrap();
        let resolved = resolve_batch(
            batch,
            &[(0, ManagedBlobKind::Map)],
            &io,
            &BlobReadLimiter::new(),
        )
        .await
        .unwrap();
        let map = resolved
            .column(0)
            .as_any()
            .downcast_ref::<MapArray>()
            .unwrap();
        assert!(map.is_null(0));
        assert_eq!(map.entries().len(), 0);
    }
}
