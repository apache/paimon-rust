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

//! Storage and merge semantics of Java Paimon's SparseUpdateMergeFunction.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryArray, Int64Array, Int8Array, RecordBatch, UInt32Array,
};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};

use super::column_defaults::ColumnDefaults;
use super::sort_merge::{
    singleton_reducer_result, BufferedBatch, MergeFunction, MergeResult, MergeRow,
};
use crate::spec::{
    CoreOptions, DataField, DataType, RowKind, VarBinaryType, KEY_FIELD_ID_START,
    SEQUENCE_NUMBER_FIELD_ID, SPARSE_UPDATE_FIELD_ID, SPARSE_UPDATE_FIELD_NAME,
    VALUE_KIND_FIELD_ID, VALUE_KIND_FIELD_NAME,
};
use crate::{Error, Result};

const UNKNOWN_SEQUENCE: i64 = -1;
const DRAFT_RAW_WITH_WRITER: i64 = -2;
const DRAFT_MERGED_WITH_WRITER: i64 = -3;
const WRITER_ID_BYTES: usize = 16;

pub(super) fn uses_lookup(options: &HashMap<String, String>) -> bool {
    let core = CoreOptions::new(options);
    let producer = core.changelog_producer();
    // Full compaction merges all positive levels, including with force-lookup.
    !producer.eq_ignore_ascii_case("full-compaction")
        && (producer.eq_ignore_ascii_case("lookup")
            || core.deletion_vectors_enabled()
            || force_lookup(options))
}

pub(super) fn force_lookup(options: &HashMap<String, String>) -> bool {
    options
        .get("force-lookup")
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

pub(super) fn storage_field() -> DataField {
    DataField::new(
        SPARSE_UPDATE_FIELD_ID,
        SPARSE_UPDATE_FIELD_NAME.into(),
        DataType::VarBinary(VarBinaryType::try_new(false, VarBinaryType::MAX_LENGTH).unwrap()),
    )
}

/// Java uses a big-endian long followed by BitSet.toByteArray(), whose bits
/// are little-endian within each byte and indexed by the table's field IDs.
pub(super) fn write_metadata(fields: &[DataField]) -> Result<Vec<u8>> {
    let mut bytes = UNKNOWN_SEQUENCE.to_be_bytes().to_vec();
    for field in fields {
        let id = usize::try_from(field.id()).map_err(|_| invalid_metadata())?;
        let offset = size_of::<i64>() + id / 8;
        if offset >= bytes.len() {
            bytes.resize(offset + 1, 0);
        }
        bytes[offset] |= 1 << (id % 8);
    }
    Ok(bytes)
}

pub(super) struct WriteProjection {
    schema: SchemaRef,
    input_indices: Vec<Option<usize>>,
    metadata: Vec<u8>,
}

impl WriteProjection {
    pub(super) fn new(
        table_fields: &[DataField],
        input_fields: &[DataField],
        defaults: &ColumnDefaults,
    ) -> Result<Self> {
        let indices = input_fields
            .iter()
            .enumerate()
            .map(|(index, field)| (field.id(), index))
            .collect::<HashMap<_, _>>();
        let input_indices = table_fields
            .iter()
            .map(|field| {
                let index = indices.get(&field.id()).copied();
                if index.is_none()
                    && !field.data_type().is_nullable()
                    && defaults
                        .value(field.name())?
                        .is_none_or(|value| value.is_null(0))
                {
                    return Err(Error::DataInvalid {
                        message: format!(
                            "Sparse write must supply non-nullable column '{}' without a default",
                            field.name()
                        ),
                        source: None,
                    });
                }
                Ok(index)
            })
            .collect::<Result<Vec<_>>>()?;
        let mut fields = table_fields.to_vec();
        fields.push(storage_field());
        let schema = crate::arrow::build_storage_arrow_schema(&fields)?;
        Ok(Self {
            schema: Arc::new(Schema::new(
                schema
                    .fields()
                    .iter()
                    .map(|field| defaults.physical_field(field))
                    .collect::<Vec<_>>(),
            )),
            input_indices,
            metadata: write_metadata(input_fields)?,
        })
    }

    pub(super) fn expand(
        &self,
        batch: &RecordBatch,
        defaults: &ColumnDefaults,
    ) -> Result<RecordBatch> {
        let rows = batch.num_rows();
        if rows
            .checked_mul(self.metadata.len())
            .is_none_or(|bytes| bytes > i32::MAX as usize)
        {
            return Err(Error::DataInvalid {
                message: "Sparse write metadata exceeds the Arrow Binary batch size limit".into(),
                source: None,
            });
        }
        let batch = defaults.row_batch(batch)?;
        let mut default_indices = None;
        let mut columns = Vec::with_capacity(self.schema.fields().len() + 1);
        for (position, index) in self.input_indices.iter().enumerate() {
            let field = self.schema.field(position);
            let column = match index {
                Some(index) => batch.column(*index).clone(),
                None => match defaults.value(field.name())? {
                    Some(value) => arrow_select::take::take(
                        value.as_ref(),
                        default_indices.get_or_insert_with(|| UInt32Array::from(vec![0; rows])),
                        None,
                    )
                    .map_err(|source| Error::DataInvalid {
                        message: format!("Cannot expand default for column '{}'", field.name()),
                        source: Some(Box::new(source)),
                    })?,
                    None => new_null_array(field.data_type(), rows),
                },
            };
            columns.push(column);
        }
        columns.push(Arc::new(BinaryArray::from_iter_values(
            std::iter::repeat_n(self.metadata.as_slice(), rows),
        )));
        let mut schema = self.schema.clone();
        if let Some(kinds) = batch.column_by_name(VALUE_KIND_FIELD_NAME) {
            let mut fields = schema.fields().to_vec();
            fields.push(Arc::new(Field::new(
                VALUE_KIND_FIELD_NAME,
                ArrowType::Int8,
                false,
            )));
            schema = Arc::new(Schema::new(fields));
            let kinds = kinds.as_any().downcast_ref::<Int8Array>().unwrap();
            columns.push(if kinds.null_count() == 0 {
                batch.column_by_name(VALUE_KIND_FIELD_NAME).unwrap().clone()
            } else {
                Arc::new(Int8Array::from_iter_values(
                    kinds
                        .iter()
                        .map(|kind| kind.unwrap_or(RowKind::Insert.to_value())),
                ))
            });
        }
        RecordBatch::try_new(schema, columns).map_err(|source| Error::DataInvalid {
            message: "Cannot expand sparse write into table schema".into(),
            source: Some(Box::new(source)),
        })
    }
}

fn invalid_metadata() -> Error {
    Error::DataInvalid {
        message: "Invalid _SPARSE_UPDATE metadata".into(),
        source: None,
    }
}

fn read_bytes<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N]> {
    let (value, rest) = bytes.split_at_checked(N).ok_or_else(invalid_metadata)?;
    *bytes = rest;
    Ok(value.try_into().unwrap())
}

pub(super) struct SparseUpdateMergeFunction {
    output_ids: Vec<i32>,
    field_positions: HashMap<i32, usize>,
    reduce_singletons: bool,
}

impl SparseUpdateMergeFunction {
    pub(super) fn new(fields: &[DataField], reduce_singletons: bool) -> Self {
        let output_ids = fields.iter().map(DataField::id).collect::<Vec<_>>();
        let field_positions = output_ids
            .iter()
            .enumerate()
            .filter(|(_, id)| **id < KEY_FIELD_ID_START)
            .map(|(position, &id)| (id, position))
            .collect();
        Self {
            output_ids,
            field_positions,
            reduce_singletons,
        }
    }
}

impl MergeFunction for SparseUpdateMergeFunction {
    fn merge(
        &self,
        rows: &[MergeRow],
        batches: &[BufferedBatch],
        columns: &[usize],
        schema: &SchemaRef,
    ) -> Result<MergeResult> {
        if !self.reduce_singletons {
            if let Some(result) = singleton_reducer_result(rows)? {
                return Ok(result);
            }
        }
        let mut creation_sequence = i64::MAX;
        let mut latest_sequence = UNKNOWN_SEQUENCE;
        let mut values = vec![(UNKNOWN_SEQUENCE, None); self.output_ids.len()];
        for row in rows {
            latest_sequence = latest_sequence.max(row.sequence_number);
            let metadata = row
                .source_batch(batches)?
                .column_by_name(SPARSE_UPDATE_FIELD_NAME)
                .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
                .filter(|column| column.is_valid(row.row_idx))
                .ok_or_else(invalid_metadata)?;
            let mut bytes = metadata.value(row.row_idx);
            let header = i64::from_be_bytes(read_bytes(&mut bytes)?);
            let original = matches!(header, UNKNOWN_SEQUENCE | DRAFT_RAW_WITH_WRITER);
            let draft = matches!(header, DRAFT_RAW_WITH_WRITER | DRAFT_MERGED_WITH_WRITER);
            let incoming_creation = if original {
                row.sequence_number
            } else if draft {
                i64::from_be_bytes(read_bytes(&mut bytes)?)
            } else {
                header
            };
            if draft {
                read_bytes::<WRITER_ID_BYTES>(&mut bytes)?;
            }

            // Unwritten fields retain the defaults present when the key was first created.
            if incoming_creation < creation_sequence {
                creation_sequence = incoming_creation;
                for (sequence, value) in &mut values {
                    if *sequence == UNKNOWN_SEQUENCE {
                        *value = Some(row);
                    }
                }
            }

            let mut update = |position: usize, sequence| {
                if sequence >= values[position].0 {
                    values[position] = (sequence, Some(row));
                }
            };
            if original {
                for (&id, &position) in &self.field_positions {
                    let id = usize::try_from(id).map_err(|_| invalid_metadata())?;
                    if bytes
                        .get(id / 8)
                        .is_some_and(|byte| byte & (1 << (id % 8)) != 0)
                    {
                        update(position, row.sequence_number);
                    }
                }
            } else {
                while !bytes.is_empty() {
                    let id = i32::from_be_bytes(read_bytes(&mut bytes)?);
                    let sequence = i64::from_be_bytes(read_bytes(&mut bytes)?);
                    if draft {
                        read_bytes::<WRITER_ID_BYTES>(&mut bytes)?;
                    }
                    if let Some(&position) = self.field_positions.get(&id) {
                        update(position, sequence);
                    }
                }
            }
        }

        let output = self
            .output_ids
            .iter()
            .enumerate()
            .map(|(index, &id)| -> ArrayRef {
                match id {
                    SEQUENCE_NUMBER_FIELD_ID => Arc::new(Int64Array::from(vec![latest_sequence])),
                    VALUE_KIND_FIELD_ID => {
                        Arc::new(Int8Array::from(vec![RowKind::Insert.to_value()]))
                    }
                    SPARSE_UPDATE_FIELD_ID => {
                        let mut bytes = creation_sequence.to_be_bytes().to_vec();
                        for (&id, &(sequence, _)) in self.output_ids.iter().zip(&values) {
                            if sequence != UNKNOWN_SEQUENCE {
                                bytes.extend_from_slice(&id.to_be_bytes());
                                bytes.extend_from_slice(&sequence.to_be_bytes());
                            }
                        }
                        Arc::new(BinaryArray::from_iter_values([bytes]))
                    }
                    _ => values[index].1.map_or_else(
                        || new_null_array(schema.field(index).data_type(), 1),
                        |row| {
                            batches[row.batch_idx]
                                .column_for_output(index, columns)
                                .slice(row.row_idx, 1)
                        },
                    ),
                }
            })
            .collect();
        RecordBatch::try_new(schema.clone(), output)
            .map(MergeResult::MaterializedRow)
            .map_err(|source| Error::DataInvalid {
                message: "Cannot assemble sparse update row".into(),
                source: Some(Box::new(source)),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::IntType;
    use arrow_array::Int32Array;

    fn input(schema: &SchemaRef, values: [Option<i32>; 3], metadata: Vec<u8>) -> BufferedBatch {
        let mut columns: Vec<ArrayRef> = values
            .into_iter()
            .map(|value| Arc::new(Int32Array::from(vec![value])) as ArrayRef)
            .collect();
        columns.push(Arc::new(BinaryArray::from_iter_values([metadata])));
        BufferedBatch::Source(RecordBatch::try_new(schema.clone(), columns).unwrap())
    }

    #[test]
    fn sparse_update_interleaves_raw_and_compacted_java_versions() {
        let fields = [
            DataField::new(1, "a".into(), DataType::Int(IntType::new())),
            DataField::new(12, "b".into(), DataType::Int(IntType::new())),
            DataField::new(4, "fallback".into(), DataType::Int(IntType::new())),
            storage_field(),
        ];
        let schema = crate::arrow::build_target_arrow_schema(&fields).unwrap();
        let raw = write_metadata(&fields[..2]).unwrap();
        assert_eq!(&raw[..8], &(-1_i64).to_be_bytes());
        assert_eq!(&raw[8..], &[0b10, 0b1_0000]);
        let mut expected = 10_i64.to_be_bytes().to_vec();
        expected.extend_from_slice(&1_i32.to_be_bytes());
        expected.extend_from_slice(&20_i64.to_be_bytes());
        expected.extend_from_slice(&12_i32.to_be_bytes());
        expected.extend_from_slice(&30_i64.to_be_bytes());
        for draft in [false, true] {
            let current = if draft {
                let mut bytes = (-2_i64).to_be_bytes().to_vec();
                bytes.extend_from_slice(&[7; 16]);
                bytes.extend_from_slice(&raw[8..]);
                bytes
            } else {
                raw.clone()
            };
            let mut compacted = Vec::new();
            if draft {
                compacted.extend_from_slice(&(-3_i64).to_be_bytes());
            }
            compacted.extend_from_slice(&10_i64.to_be_bytes());
            if draft {
                compacted.extend_from_slice(&[7; 16]);
            }
            for (id, sequence) in [(1_i32, 10_i64), (12, 30), (99, 15)] {
                compacted.extend_from_slice(&id.to_be_bytes());
                compacted.extend_from_slice(&sequence.to_be_bytes());
                if draft {
                    compacted.extend_from_slice(&[7; 16]);
                }
            }
            let batches = [
                input(&schema, [Some(20), Some(20), Some(9)], current),
                input(&schema, [Some(10), None, Some(8)], compacted),
            ];
            let rows = [20, 30]
                .into_iter()
                .enumerate()
                .map(|(batch_idx, sequence_number)| MergeRow {
                    batch_idx,
                    row_idx: 0,
                    sequence_number,
                    value_kind: 0,
                    user_sequence: None,
                })
                .collect::<Vec<_>>();
            let merge = SparseUpdateMergeFunction::new(&fields, false);
            let MergeResult::MaterializedRow(merged) = merge
                .merge(&rows, &batches, &[0, 1, 2, 3], &schema)
                .unwrap()
            else {
                panic!("expected merged row");
            };
            assert_eq!(
                merged
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                20
            );
            assert!(merged.column(1).is_null(0));
            assert_eq!(
                merged
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                8
            );
            assert_eq!(
                merged
                    .column(3)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap()
                    .value(0),
                &expected
            );
        }
    }
}
