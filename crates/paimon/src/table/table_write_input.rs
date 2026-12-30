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

//! Separate append input columns used for routing from columns written to files.

use super::*;
use crate::spec::batch_to_serialized_bytes;

pub(super) struct RoutingInput {
    batch: RecordBatch,
    fields: Vec<DataField>,
}

impl TableWrite {
    fn routing_and_event_columns(&self) -> HashSet<String> {
        let mut names: HashSet<_> = self
            .table
            .schema()
            .write_routing_columns()
            .into_iter()
            .collect();
        if let Some(generator) = &self.row_kind_generator {
            names.insert(generator.field_name().to_owned());
        }
        names
    }

    /// Apply Java's InternalRow checks before materializing live BLOBs. Only
    /// selected fields and the extra columns needed for routing are consumed.
    #[cfg(feature = "internal-api")]
    pub fn prepare_row(
        &self,
        header: RowKind,
        event: Option<&str>,
        present: &HashSet<String>,
    ) -> Result<Option<(RowKind, Vec<&DataField>)>> {
        let kind = event
            .map(RowKind::from_short_string)
            .transpose()?
            .unwrap_or(header);
        let required = if kind == RowKind::Delete {
            self.table.delete_not_null_fields()?
        } else {
            None
        };
        for field in &self.write_fields {
            let name = field.name();
            if !field.data_type().is_nullable()
                && !present.contains(name)
                && required.as_ref().is_none_or(|keys| keys.contains(name))
            {
                return Err(crate::Error::DataInvalid {
                    message: format!("Cannot write null to non-null column({name})"),
                    source: None,
                });
            }
        }
        if !self.keep_row_kind(kind, header)? {
            return Ok(None);
        }

        Ok(Some((kind, self.input_fields())))
    }

    #[cfg(feature = "internal-api")]
    fn input_fields(&self) -> Vec<&DataField> {
        let mut fields: Vec<_> = self.write_fields.iter().collect();
        let schema = self.table.schema();
        if fields.len() < schema.fields().len() {
            let extra = self.routing_and_event_columns();
            fields.extend(schema.fields().iter().filter(|field| {
                extra.contains(field.name())
                    && self.write_schema.column_with_name(field.name()).is_none()
            }));
        }
        fields
    }

    /// Input projection for row and DataFrame conversion. Only enforce nullability
    /// that is valid for every event before the writer filters ignored row kinds.
    #[cfg(feature = "internal-api")]
    pub fn input_schema(&self) -> Result<arrow_schema::Schema> {
        let options = self.table.schema().core_options();
        let required = if !self.table.schema().primary_keys().is_empty()
            && options.rowkind_field().is_some()
            && (options.ignore_delete() || options.ignore_update_before())
        {
            Some(HashSet::new())
        } else {
            self.table.delete_not_null_fields()?
        };
        let mut fields = self.write_schema.fields().to_vec();
        if let Some(names) = required {
            for field in &mut fields {
                if !field.is_nullable() && !names.contains(field.name()) {
                    *field = Arc::new(field.as_ref().clone().with_nullable(true));
                }
            }
        }
        if self.write_fields.len() < self.table.schema().fields().len() {
            let inputs = self.input_fields();
            for field in &inputs[self.write_fields.len()..] {
                let arrow =
                    crate::arrow::paimon_type_to_arrow_field(field.name(), field.data_type())?;
                fields.push(Arc::new(arrow.with_nullable(true)));
            }
        }
        Ok(arrow_schema::Schema::new(fields))
    }

    /// Accept the declared table layout or the selected write layout with
    /// additional routing/event columns. The selected columns keep their order.
    /// The empty schema check intentionally does not inspect unwritten values:
    /// an omitted Blob must never open a URI or invoke a Blob consumer.
    pub(super) fn project_full_write_input(
        &self,
        input: &RecordBatch,
    ) -> Result<Option<RecordBatch>> {
        let fields = self.table.schema().fields();
        let project = |indices: &[usize]| {
            input
                .project(indices)
                .map(Some)
                .map_err(|error| crate::Error::DataInvalid {
                    message: format!("Cannot project selected write columns: {error}"),
                    source: None,
                })
        };
        let names_match = |expected: &[DataField]| {
            input
                .schema()
                .fields()
                .iter()
                .map(|field| field.name())
                .eq(expected.iter().map(|field| field.name()))
        };
        if !self.table.schema().primary_keys().is_empty() {
            // Preserve a trailing _VALUE_KIND and let normal schema validation
            // check names, types and unexpected columns after projection.
            let Some(indices) = &self.pk_input_projection else {
                return Ok(None);
            };
            let width = fields.len();
            if input.num_columns() < width
                || input.schema().fields()[..width]
                    .iter()
                    .map(|field| field.name())
                    .eq(fields.iter().map(|field| field.name()))
            {
                return Ok(None);
            }
            let mut projection = indices.clone();
            projection.extend(width..input.num_columns());
            return project(&projection);
        }
        if names_match(&self.write_fields) {
            return Ok(None);
        }
        let transport_fields = if names_match(fields) {
            fields.to_vec()
        } else {
            let selected = self
                .write_fields
                .iter()
                .map(|field| field.name())
                .collect::<HashSet<_>>();
            let routing = self.routing_and_event_columns();
            let schema = input.schema();
            let mut names = HashSet::new();
            if !schema.fields().iter().all(|field| {
                names.insert(field.name().as_str())
                    && (selected.contains(field.name().as_str())
                        || routing.contains(field.name().as_str()))
            }) || !schema
                .fields()
                .iter()
                .filter(|field| selected.contains(field.name().as_str()))
                .map(|field| field.name().as_str())
                .eq(self.write_fields.iter().map(|field| field.name()))
            {
                return Ok(None);
            }
            schema
                .fields()
                .iter()
                .map(|field| {
                    fields
                        .iter()
                        .find(|candidate| candidate.name() == field.name())
                        .unwrap()
                        .clone()
                })
                .collect()
        };
        let transport_schema = build_target_arrow_schema(&transport_fields)?;
        self.normalize_batch_schema(&input.slice(0, 0), &transport_schema)?;
        let indices = self
            .write_fields
            .iter()
            .map(|field| input.schema().index_of(field.name()).unwrap())
            .collect::<Vec<_>>();
        project(&indices)
    }

    fn normalize_routing_columns(
        &self,
        input: &RecordBatch,
        names: &[String],
    ) -> Result<RoutingInput> {
        let fields = names
            .iter()
            .map(|name| {
                self.table
                    .schema()
                    .fields()
                    .iter()
                    .find(|field| field.name() == name)
                    .unwrap()
                    .clone()
            })
            .collect::<Vec<_>>();
        let indices = names
            .iter()
            .map(|name| {
                input
                    .schema()
                    .index_of(name)
                    .map_err(|_| crate::Error::DataInvalid {
                        message: format!("Input must contain routing column '{name}'"),
                        source: None,
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        let batch = input
            .project(&indices)
            .map_err(|error| crate::Error::DataInvalid {
                message: format!("Cannot project routing columns: {error}"),
                source: None,
            })?;
        let schema = build_target_arrow_schema(&fields)?;
        // Nullability checks apply to the selected physical write type, as in
        // Java TableWriteImpl. An unwritten routing column may carry NULL.
        let schema = Arc::new(arrow_schema::Schema::new(
            schema
                .fields()
                .iter()
                .map(|field| field.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let batch = self.normalize_batch_schema(&batch, &schema)?;
        let batch = if self.sparse_write.is_some() {
            batch
        } else {
            self.column_defaults.apply(&batch)?
        };
        Ok(RoutingInput { batch, fields })
    }

    pub(super) fn normalize_automatic_routing_input(
        &self,
        input: &RecordBatch,
    ) -> Result<Option<RoutingInput>> {
        if self.sparse_write.is_some() {
            // The sparse write projection already restored table positions.
            return Ok(None);
        }
        let names = self.table.schema().write_routing_columns();
        if names
            .iter()
            .all(|name| self.write_fields.iter().any(|field| field.name() == name))
        {
            return Ok(None);
        }
        self.normalize_routing_columns(input, &names).map(Some)
    }

    /// Only append partial inputs need an alternate routing batch. These
    /// assigners have no persisted index state, so construct a local assigner
    /// using positions in that batch without replacing this writer's assigner.
    pub(super) async fn divide_write_input(
        &mut self,
        physical: &RecordBatch,
        routing: Option<RoutingInput>,
    ) -> Result<Vec<(PartitionBucketKey, RecordBatch)>> {
        let Some(routing) = routing else {
            return self.divide_by_partition_bucket(physical).await;
        };
        let indices = |names: &[String]| {
            names
                .iter()
                .map(|name| {
                    routing
                        .fields
                        .iter()
                        .position(|field| field.name() == name)
                        .unwrap()
                })
                .collect::<Vec<_>>()
        };
        let partitions = indices(&self.partition_keys);
        let options = CoreOptions::new(self.table.schema().options());
        let mut assigner = if options.bucket() > 1 {
            BucketAssignerEnum::Fixed(FixedBucketAssigner::new(
                partitions,
                indices(&self.table.schema().bucket_keys()),
                options.bucket_function_type()?,
                options.bucket(),
            ))
        } else {
            BucketAssignerEnum::Constant(ConstantBucketAssigner::new(
                partitions,
                if options.bucket() == POSTPONE_BUCKET {
                    POSTPONE_BUCKET
                } else {
                    0
                },
            ))
        };
        let output = assigner
            .assign_batch(&routing.batch, &routing.fields)
            .await?;
        Self::group_assigned_rows(physical, output)
    }

    pub(super) fn precomputed_partition_bytes(
        &self,
        input: &RecordBatch,
        physical: &RecordBatch,
    ) -> Result<Vec<Vec<u8>>> {
        if self.partition_keys.is_empty() {
            return Ok(vec![EMPTY_SERIALIZED_ROW.clone(); physical.num_rows()]);
        }
        // When `physical` already contains all partition columns, it has already
        // been schema-normalized and had RowKind-aware column defaults applied
        // (skipping defaults on DELETE/UPDATE_BEFORE). Serialize directly instead
        // of re-running `normalize_routing_columns`, which would re-apply defaults
        // onto NULL partition keys of retract rows.
        if self
            .partition_keys
            .iter()
            .all(|name| physical.column_by_name(name).is_some())
        {
            let fields = if self.sparse_write.is_some() {
                self.table.schema().fields()
            } else {
                &self.write_fields
            };
            let indices = self
                .partition_keys
                .iter()
                .map(|name| physical.schema().index_of(name).unwrap())
                .collect::<Vec<_>>();
            return batch_to_serialized_bytes(physical, &indices, fields);
        }
        let routing = self.normalize_routing_columns(input, &self.partition_keys)?;
        batch_to_serialized_bytes(
            &routing.batch,
            &(0..routing.fields.len()).collect::<Vec<_>>(),
            &routing.fields,
        )
    }
}
