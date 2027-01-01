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

//! Incremental key matching for append-table upserts. Only source keys and
//! their matching target row IDs are retained.

use std::collections::{HashMap, HashSet};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::DataType;

const ROW_ID: &str = "_ROW_ID";

fn invalid(message: impl Into<String>) -> crate::Error {
    crate::Error::DataInvalid {
        message: message.into(),
        source: None,
    }
}

fn key_columns(batch: &RecordBatch, keys: &[String]) -> crate::Result<Vec<ArrayRef>> {
    keys.iter()
        .map(|name| {
            batch
                .column_by_name(name)
                .cloned()
                .ok_or_else(|| invalid(format!("missing upsert key '{name}'")))
        })
        .collect()
}

pub(super) fn supported_key_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

/// Match source keys against target row IDs using Arrow row encoding.
/// Repeated source keys keep their last row; repeated target keys fan out.
pub(super) struct UpsertKeyMatcher {
    keys: Vec<String>,
    types: Vec<DataType>,
    converter: RowConverter,
    input: Vec<(usize, Vec<u8>)>,
    input_keys: HashSet<Vec<u8>>,
    target: HashMap<Vec<u8>, Vec<i64>>,
}

impl UpsertKeyMatcher {
    pub(super) fn new(batch: &RecordBatch, keys: Vec<String>) -> crate::Result<Self> {
        if keys.is_empty() {
            return Err(invalid("upsert keys must not be empty"));
        }
        let columns = key_columns(batch, &keys)?;
        let types: Vec<_> = columns
            .iter()
            .map(|column| column.data_type().clone())
            .collect();
        if let Some(unsupported) = types.iter().find(|ty| !supported_key_type(ty)) {
            return Err(invalid(format!(
                "unsupported upsert key type: {unsupported:?}"
            )));
        }
        let converter = RowConverter::new(types.iter().cloned().map(SortField::new).collect())
            .map_err(|error| invalid(format!("unsupported upsert key type: {error}")))?;
        let rows = converter
            .convert_columns(&columns)
            .map_err(|error| invalid(format!("cannot encode upsert keys: {error}")))?;
        let mut last = HashMap::new();
        for index in 0..batch.num_rows() {
            last.insert(rows.row(index).as_ref().to_vec(), index);
        }
        let mut input: Vec<_> = last.into_iter().map(|(key, index)| (index, key)).collect();
        input.sort_unstable_by_key(|(index, _)| *index);
        let input_keys = input.iter().map(|(_, key)| key.clone()).collect();
        Ok(Self {
            keys,
            types,
            converter,
            input,
            input_keys,
            target: HashMap::new(),
        })
    }

    /// Retain the encoded keys for target matching, now indexed by the compacted
    /// source rows. The returned positions refer to the old source order.
    pub(super) fn compact_indices(&mut self, rows: usize) -> Option<Vec<usize>> {
        if self.input.len() == rows {
            return None;
        }
        Some(
            self.input
                .iter_mut()
                .enumerate()
                .map(|(index, (old, _))| std::mem::replace(old, index))
                .collect(),
        )
    }

    pub(super) fn add_existing_batch(&mut self, batch: &RecordBatch) -> crate::Result<()> {
        let columns = key_columns(batch, &self.keys)?;
        for (column, expected) in columns.iter().zip(&self.types) {
            if column.data_type() != expected {
                return Err(invalid(format!(
                    "upsert key type differs between input and table: {:?} != {expected:?}",
                    column.data_type()
                )));
            }
        }
        let row_ids = batch
            .column_by_name(ROW_ID)
            .and_then(|array| array.as_any().downcast_ref::<Int64Array>())
            .ok_or_else(|| invalid("existing batch needs int64 _ROW_ID"))?;
        let rows = self
            .converter
            .convert_columns(&columns)
            .map_err(|error| invalid(format!("cannot encode existing keys: {error}")))?;
        for index in 0..batch.num_rows() {
            let key = rows.row(index);
            if self.input_keys.contains(key.as_ref()) {
                if row_ids.is_null(index) {
                    return Err(invalid("existing _ROW_ID must not be null"));
                }
                self.target
                    .entry(key.as_ref().to_vec())
                    .or_default()
                    .push(row_ids.value(index));
            }
        }
        Ok(())
    }

    /// Source indices refer to the original input batch. Each matched source
    /// index is repeated once per matching target row ID.
    pub(super) fn finish(&self) -> (Vec<usize>, Vec<i64>, Vec<usize>) {
        let mut matched = Vec::new();
        let mut row_ids = Vec::new();
        let mut new = Vec::new();
        for (source_index, key) in &self.input {
            if let Some(ids) = self.target.get(key) {
                for id in ids {
                    matched.push(*source_index);
                    row_ids.push(*id);
                }
            } else {
                new.push(*source_index);
            }
        }
        (matched, row_ids, new)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, StringArray};
    use std::sync::Arc;

    #[test]
    fn composite_keys_preserve_nulls_last_source_rows_and_duplicate_targets() {
        let source = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(2),
                    None,
                    Some(3),
                ])) as ArrayRef,
            ),
            (
                "part",
                Arc::new(StringArray::from(vec!["a", "a", "b", "n", "c"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let existing = RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int32Array::from(vec![
                    Some(1),
                    Some(2),
                    Some(1),
                    None,
                    Some(9),
                ])) as ArrayRef,
            ),
            (
                "part",
                Arc::new(StringArray::from(vec!["a", "b", "a", "n", "other"])) as ArrayRef,
            ),
            (
                ROW_ID,
                Arc::new(Int64Array::from(vec![10, 20, 11, 30, 40])) as ArrayRef,
            ),
        ])
        .unwrap();
        let mut matcher = UpsertKeyMatcher::new(&source, vec!["id".into(), "part".into()]).unwrap();
        matcher.add_existing_batch(&existing.slice(0, 2)).unwrap();
        matcher.add_existing_batch(&existing.slice(2, 3)).unwrap();
        assert_eq!(
            matcher.finish(),
            (vec![1, 1, 2, 3], vec![10, 11, 20, 30], vec![4])
        );
    }

    #[test]
    fn rejects_mismatched_key_types() {
        let source = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        )])
        .unwrap();
        let existing = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            (ROW_ID, Arc::new(Int64Array::from(vec![0])) as ArrayRef),
        ])
        .unwrap();
        let mut matcher = UpsertKeyMatcher::new(&source, vec!["id".into()]).unwrap();
        assert!(matcher
            .add_existing_batch(&existing)
            .unwrap_err()
            .to_string()
            .contains("upsert key type differs"));
    }
    #[test]
    fn temporal_keys_keep_units_nulls_and_composite_identity() {
        use arrow_schema::TimeUnit;
        for data_type in [
            DataType::Time32(TimeUnit::Millisecond),
            DataType::Timestamp(TimeUnit::Millisecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        ] {
            let temporal = |values: Vec<Option<i64>>| {
                let array: ArrayRef = if matches!(data_type, DataType::Time32(_)) {
                    Arc::new(Int32Array::from_iter(
                        values.into_iter().map(|v| v.map(|v| v as i32)),
                    ))
                } else {
                    Arc::new(Int64Array::from(values))
                };
                arrow_cast::cast(array.as_ref(), &data_type).unwrap()
            };
            let source = RecordBatch::try_from_iter([
                (
                    "key",
                    temporal(vec![Some(9), None, Some(10), Some(12), Some(10), Some(10)]),
                ),
                (
                    "part",
                    Arc::new(StringArray::from(vec!["a", "a", "a", "a", "a", "b"])) as ArrayRef,
                ),
            ])
            .unwrap();
            let existing = RecordBatch::try_from_iter([
                (
                    "key",
                    temporal(vec![Some(10), Some(10), None, Some(9), Some(11), Some(10)]),
                ),
                (
                    "part",
                    Arc::new(StringArray::from(vec!["a", "a", "a", "a", "a", "b"])) as ArrayRef,
                ),
                (
                    ROW_ID,
                    Arc::new(Int64Array::from(vec![10, 11, 12, 13, 14, 15])) as ArrayRef,
                ),
            ])
            .unwrap();
            let mut matcher =
                UpsertKeyMatcher::new(&source, vec!["key".into(), "part".into()]).unwrap();
            matcher.add_existing_batch(&existing.slice(0, 2)).unwrap();
            matcher.add_existing_batch(&existing.slice(2, 4)).unwrap();
            assert_eq!(
                matcher.finish(),
                (vec![0, 1, 4, 4, 5], vec![13, 12, 10, 11, 15], vec![3]),
                "{data_type:?}"
            );
        }
    }
}
