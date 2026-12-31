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

//! Preserve C Data offsets before Arrow Rust materializes sparse Union arrays.

use std::sync::Arc;

use arrow::array::{make_array, ArrayData, ArrayRef, Int64Array, RecordBatch, RecordBatchOptions};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::{DataType, Schema, UnionMode};
use arrow::error::ArrowError;
use arrow::pyarrow::FromPyArrow;
use pyo3::exceptions::{PyModuleNotFoundError, PyTypeError, PyValueError};
use pyo3::prelude::*;

fn needs_offset_normalization(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(_, UnionMode::Sparse) => true,
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| needs_offset_normalization(f.data_type())),
        // Arrow's StructArray materializer slices each child. For nested structs
        // this can apply the parent offset twice, even without a sparse union.
        DataType::Struct(fields) => fields.iter().any(|f| {
            matches!(f.data_type(), DataType::Struct(_))
                || needs_offset_normalization(f.data_type())
        }),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => needs_offset_normalization(f.data_type()),
        DataType::Dictionary(_, values) => needs_offset_normalization(values),
        DataType::RunEndEncoded(_, values) => needs_offset_normalization(values.data_type()),
        _ => false,
    }
}

pub(crate) fn array_from_pyarrow(value: &Bound<'_, PyAny>) -> PyResult<ArrayRef> {
    let mut data = ArrayData::from_pyarrow_bound(value)?;
    // Foreign buffers may be unaligned; normalize only after making them
    // valid for Arrow Rust's typed access and ArrayData builder validation.
    data.align_buffers();
    let data = normalize_offsets(data).map_err(|e| PyValueError::new_err(e.to_string()))?;
    Ok(make_array(data))
}

pub(crate) enum RowIdInput {
    Arrow,
    Integers,
    CoerceSequence,
}

impl RowIdInput {
    fn sequence(&self, ids: &Bound<'_, PyAny>) -> PyResult<Vec<Int64Array>> {
        let values = if matches!(self, Self::CoerceSequence) {
            // PyPaimon historically accepts int(value) for each non-null item.
            // Keep the SDK's default strict, including for Arrow arrays.
            let int = ids.py().get_type::<pyo3::types::PyInt>();
            ids.try_iter()?
                .map(|item| {
                    let item = item?;
                    if item.is_none() {
                        return Err(PyValueError::new_err("_ROW_ID value must not be null."));
                    }
                    if item.is_exact_instance_of::<pyo3::types::PyInt>() {
                        item.extract::<i64>()
                    } else {
                        int.call1((item,))?.extract::<i64>()
                    }
                })
                .collect::<PyResult<Vec<_>>>()?
        } else {
            ids.extract::<Vec<i64>>()?
        };
        Ok(vec![Int64Array::from(values)])
    }
}

/// Import integer Arrow chunks independently for routing and deletion.
/// Only deletion accepts plain sequences when PyArrow is unavailable.
pub(crate) fn row_id_chunks(
    row_ids: &Bound<'_, PyAny>,
    input: RowIdInput,
) -> PyResult<Vec<Int64Array>> {
    let allow_sequence = !matches!(input, RowIdInput::Arrow);
    let py = row_ids.py();
    let pa = match py.import("pyarrow") {
        Ok(pa) => pa,
        // Plain sequence deletes do not require the optional PyArrow package.
        // Preserve errors from a broken installation or its dependencies.
        Err(error)
            if allow_sequence
                && error.is_instance_of::<PyModuleNotFoundError>(py)
                && error
                    .value(py)
                    .getattr("name")?
                    .extract::<Option<String>>()?
                    .as_deref()
                    == Some("pyarrow") =>
        {
            return input.sequence(row_ids);
        }
        Err(error) => return Err(error),
    };
    let is_array = row_ids.is_instance(&pa.getattr("Array")?)?;
    let is_chunked = row_ids.is_instance(&pa.getattr("ChunkedArray")?)?;
    if allow_sequence && !is_array && !is_chunked {
        return input.sequence(row_ids);
    }
    // Check the declared type even when a ChunkedArray contains no chunks.
    if (!is_array && !is_chunked)
        || !DataType::from_pyarrow_bound(&row_ids.getattr("type")?)?.is_integer()
    {
        return Err(PyTypeError::new_err(
            "_ROW_ID input must be an integer Arrow array",
        ));
    }
    let arrays = if is_array {
        vec![array_from_pyarrow(row_ids)?]
    } else {
        row_ids
            .getattr("chunks")?
            .try_iter()?
            .map(|chunk| array_from_pyarrow(&chunk?))
            .collect::<PyResult<Vec<_>>>()?
    };
    if arrays.iter().any(|array| array.null_count() != 0) {
        return Err(PyValueError::new_err("_ROW_ID must not be null"));
    }
    let converted = py.detach(|| {
        arrays
            .into_iter()
            .map(|array| {
                let converted = cast_with_options(
                    array.as_ref(),
                    &DataType::Int64,
                    &CastOptions {
                        safe: false,
                        ..Default::default()
                    },
                )?;
                Ok(converted
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("cast to Int64 returned an Int64Array")
                    .clone())
            })
            .collect::<Result<Vec<_>, ArrowError>>()
    });
    match converted {
        Ok(arrays) => Ok(arrays),
        // Preserve the safe PyArrow cast error exposed by PyPaimon.
        Err(error) => Err(PyErr::from_value(
            pa.getattr("ArrowInvalid")?
                .call1((format!("_ROW_ID cannot be represented as Int64: {error}"),))?,
        )),
    }
}

pub(crate) fn batch_from_pyarrow(value: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    let schema = Arc::new(Schema::from_pyarrow_bound(&value.getattr("schema")?)?);
    if !schema
        .fields()
        .iter()
        .any(|f| needs_offset_normalization(f.data_type()))
    {
        return RecordBatch::from_pyarrow_bound(value);
    }
    // The standard batch importer materializes its children before we can fix
    // nested offsets. Import each column's C Data representation first instead.
    let columns = value
        .getattr("columns")?
        .try_iter()?
        .map(|column| array_from_pyarrow(&column?))
        .collect::<PyResult<Vec<_>>>()?;
    let rows = value.getattr("num_rows")?.extract::<usize>()?;
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::default().with_row_count(Some(rows)),
    )
    .map_err(|e| PyValueError::new_err(e.to_string()))
}

pub(crate) fn write_batch_from_pyarrow(value: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    let schema = Schema::from_pyarrow_bound(&value.getattr("schema")?)?;
    let mut fields = schema.fields().to_vec();
    let mut nullable_transport = false;
    for (index, field) in schema.fields().iter().enumerate() {
        if !field.is_nullable()
            && value
                .call_method1("column", (index,))?
                .getattr("null_count")?
                .extract::<usize>()?
                > 0
        {
            fields[index] = Arc::new(field.as_ref().clone().with_nullable(true));
            nullable_transport = true;
        }
    }
    if !nullable_transport {
        return batch_from_pyarrow(value);
    }

    // PyArrow permits NULLs under a top-level NOT NULL transport field. A
    // DELETE may legitimately omit non-key values, so retain those NULLs for
    // core's declared-schema and per-event checks instead of rejecting them
    // in Arrow's RecordBatch constructor. Nested fields stay unchanged.
    let columns = value
        .getattr("columns")?
        .try_iter()?
        .map(|column| array_from_pyarrow(&column?))
        .collect::<PyResult<Vec<_>>>()?;
    let rows = value.getattr("num_rows")?.extract::<usize>()?;
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
        &RecordBatchOptions::default().with_row_count(Some(rows)),
    )
    .map_err(|e| PyValueError::new_err(e.to_string()))
}

fn normalize_offsets(data: ArrayData) -> Result<ArrayData, ArrowError> {
    if !needs_offset_normalization(data.data_type()) {
        return Ok(data);
    }
    normalize_imported_data(data)
}

fn normalize_imported_data(data: ArrayData) -> Result<ArrayData, ArrowError> {
    let len = data.len();
    normalize_imported_slice(data, 0, len)
}

fn normalize_imported_slice(
    data: ArrayData,
    relative_offset: usize,
    len: usize,
) -> Result<ArrayData, ArrowError> {
    // Once a parent is sliced, normalize every descendant, including ordinary
    // STRUCT siblings and Union children. Arrow's STRUCT materializer uses
    // ArrayData::slice, which can otherwise apply nested offsets twice.
    let (data_type, _, nulls, offset, mut buffers, children) = data.into_parts();
    let nulls = nulls.map(|n| n.slice(relative_offset, len));
    let mut offset = offset + relative_offset;
    // Defer validation until both parent and children share their coordinates.
    // An intermediate ArrayData slice would validate a sliced parent's NULLs
    // against unsliced non-nullable children, or propagate STRUCT offsets twice.
    let children = match &data_type {
        DataType::Struct(_) | DataType::Union(_, UnionMode::Sparse) => {
            if matches!(data_type, DataType::Union(_, UnionMode::Sparse)) {
                // UnionArray::from(ArrayData) applies the parent offset to type
                // IDs but not sparse children. Canonicalize both before that.
                buffers[0] = buffers[0].slice_with_length(offset, len);
            }
            let children = children
                .into_iter()
                .map(|c| normalize_imported_slice(c, offset, len))
                .collect::<Result<Vec<_>, _>>()?;
            offset = 0;
            children
        }
        DataType::FixedSizeList(_, width) => {
            let width = *width as usize;
            let children = children
                .into_iter()
                .map(|c| normalize_imported_slice(c, offset * width, len * width))
                .collect::<Result<Vec<_>, _>>()?;
            offset = 0;
            children
        }
        _ => children
            .into_iter()
            .map(normalize_imported_data)
            .collect::<Result<Vec<_>, _>>()?,
    };
    ArrayData::builder(data_type)
        .len(len)
        .offset(offset)
        .nulls(nulls)
        .buffers(buffers)
        .child_data(children)
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        Array, FixedSizeListArray, Int32Array, StringArray, StructArray, UnionArray,
    };
    use arrow::buffer::{NullBuffer, ScalarBuffer};
    use arrow::datatypes::{Field, UnionFields};
    use pyo3::{ffi::c_str, types::PyDict};

    #[test]
    fn sliced_nested_struct_without_union_applies_parent_offset_once() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
inner = pa.StructArray.from_arrays([pa.array([1, 2, 3, 4], type=pa.int32())], names=['n'])
outer = pa.StructArray.from_arrays([inner], names=['inner'], mask=pa.array([False, False, False, True]))
batch = pa.record_batch([outer], names=['outer']).slice(2, 2)
"#
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let source = locals.get_item("batch").unwrap().unwrap();
            let batch = write_batch_from_pyarrow(&source).unwrap();
            let outer = batch
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let inner = outer
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let numbers = inner
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(numbers.values().as_ref(), &[3, 4]);
            assert!(outer.is_valid(0));
            assert!(outer.is_null(1));
        });
    }

    #[test]
    fn write_batch_import_preserves_nullable_transport_for_core() {
        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
schema = pa.schema([
    pa.field('id', pa.int32(), nullable=False),
    pa.field('payload', pa.int32(), nullable=False, metadata={'field': 'value'}),
    pa.field('nested', pa.struct([pa.field('child', pa.int32(), nullable=False)])),
], metadata={'scope': 'write'})
batch = pa.RecordBatch.from_pylist([
    {'id': 0, 'payload': 9, 'nested': {'child': 9}},
    {'id': 1, 'payload': None, 'nested': {'child': 10}},
    {'id': 2, 'payload': 42, 'nested': {'child': 11}},
], schema=schema).slice(1, 2)
"#
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let source = locals.get_item("batch").unwrap().unwrap();
            let imported = write_batch_from_pyarrow(&source).unwrap();
            assert_eq!(imported.num_rows(), 2);
            let schema = imported.schema();
            assert!(!schema.field(0).is_nullable());
            assert!(schema.field(1).is_nullable());
            assert_eq!(schema.metadata().get("scope").unwrap(), "write");
            assert_eq!(schema.field(1).metadata().get("field").unwrap(), "value");
            let values = imported
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert!(values.is_null(0));
            assert_eq!(values.value(1), 42);
            let nested = imported
                .column(2)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert!(!nested.fields()[0].is_nullable());
            let children = nested
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(children.values().as_ref(), &[10, 11]);
            // The input's declared schema stays untouched; the table declaration
            // remains the authority for the core's per-event nullability checks.
            let original = Schema::from_pyarrow_bound(&source.getattr("schema").unwrap()).unwrap();
            assert!(!original.field(1).is_nullable());
        });
    }

    #[test]
    fn write_batch_import_leaves_nested_value_validation_to_core() {
        use arrow::array::{ListArray, MapArray};

        Python::attach(|py| {
            let locals = PyDict::new(py);
            py.run(
                c_str!(
                    r#"
import pyarrow as pa
child = pa.field('value', pa.int32(), nullable=False)
schema = pa.schema([
    pa.field('id', pa.int32(), nullable=False),
    pa.field('items', pa.list_(child)),
    pa.field('row', pa.struct([child])),
    pa.field('map', pa.map_(pa.string(), child)),
])
batch = pa.RecordBatch.from_pylist([
    {'id': 0, 'items': [0], 'row': {'value': 0}, 'map': [('key', 0)]},
    {'id': 1, 'items': [None], 'row': {'value': None}, 'map': [('key', None)]},
    {'id': 2, 'items': [42], 'row': {'value': 42}, 'map': [('key', 42)]},
], schema=schema).slice(1, 2)
"#
                ),
                None,
                Some(&locals),
            )
            .unwrap();
            let source = locals.get_item("batch").unwrap().unwrap();
            let imported = write_batch_from_pyarrow(&source).unwrap();
            let original = Schema::from_pyarrow_bound(&source.getattr("schema").unwrap()).unwrap();
            assert_eq!(imported.schema().as_ref(), &original);
            assert_eq!(imported.num_rows(), 2);
            let items = imported
                .column(1)
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap();
            assert!(!items.value_type().is_nested());
            assert!(items.value(0).is_null(0));
            assert_eq!(
                items
                    .value(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                42
            );
            let row = imported
                .column(2)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert!(row.column(0).is_null(0));
            let map = imported
                .column(3)
                .as_any()
                .downcast_ref::<MapArray>()
                .unwrap();
            assert!(map.value(0).column(1).is_null(0));
            assert_eq!(
                map.value(1)
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                42
            );
        });
    }

    fn input() -> ArrayData {
        UnionArray::try_new(
            UnionFields::try_new(
                [7, 42],
                [
                    Field::new("n", DataType::Int32, true),
                    Field::new("s", DataType::Utf8, true),
                ],
            )
            .unwrap(),
            ScalarBuffer::from(vec![42, 7, 7, 42]),
            None,
            vec![
                Arc::new(Int32Array::from(vec![0, 1, 2, 0])),
                Arc::new(StringArray::from(vec!["hidden"; 4])),
            ],
        )
        .unwrap()
        .to_data()
    }

    fn assert_values(data: ArrayData) {
        let array = UnionArray::from(data);
        assert_eq!(array.type_ids().as_ref(), &[7, 7]);
        assert_eq!(
            array.child(7).to_data(),
            Int32Array::from(vec![1, 2]).to_data()
        );
    }

    #[test]
    fn c_data_sparse_union_slice_rebases_children_and_type_ids() {
        let raw = input().into_builder().offset(1).len(2).build().unwrap();
        assert_values(normalize_offsets(raw).unwrap());
    }

    #[test]
    fn c_data_parent_offsets_are_applied_before_union_materialization() {
        let child = input();
        let rows = ArrayData::builder(DataType::Struct(
            vec![Field::new("u", child.data_type().clone(), true)].into(),
        ))
        .offset(1)
        .len(2)
        .child_data(vec![child.clone()])
        .build()
        .unwrap();
        let rows = StructArray::from(normalize_offsets(rows).unwrap());
        assert_values(rows.column(0).to_data());
        // Nested STRUCT children are still in the original C Data coordinate
        // system; the outer slice must not be propagated into them twice.
        let nested = ArrayData::builder(DataType::Struct(
            vec![Field::new("u", child.data_type().clone(), true)].into(),
        ))
        .len(4)
        .child_data(vec![child.clone()])
        .build()
        .unwrap();
        let outer = ArrayData::builder(DataType::Struct(
            vec![Field::new("row", nested.data_type().clone(), true)].into(),
        ))
        .offset(1)
        .len(2)
        .child_data(vec![nested])
        .build()
        .unwrap();
        let outer = StructArray::from(normalize_offsets(outer).unwrap());
        let nested = outer
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_values(nested.column(0).to_data());
        let lists = ArrayData::builder(DataType::FixedSizeList(
            Arc::new(Field::new("item", child.data_type().clone(), true)),
            1,
        ))
        .offset(1)
        .len(2)
        .child_data(vec![child])
        .build()
        .unwrap();
        let lists = FixedSizeListArray::from(normalize_offsets(lists).unwrap());
        assert_values(lists.values().to_data());
    }

    #[test]
    fn c_data_slices_normalize_ordinary_nested_union_children_and_siblings() {
        let leaf = Int32Array::from(vec![0, 1, 2, 3]).to_data();
        let inner = ArrayData::builder(DataType::Struct(
            vec![Field::new("b", DataType::Int32, true)].into(),
        ))
        .len(4)
        .child_data(vec![leaf])
        .build()
        .unwrap();
        let ordinary = ArrayData::builder(DataType::Struct(
            vec![Field::new("a", inner.data_type().clone(), true)].into(),
        ))
        .len(4)
        .child_data(vec![inner])
        .build()
        .unwrap();
        let sibling = ArrayData::builder(DataType::Struct(
            vec![
                Field::new("u", input().data_type().clone(), true),
                Field::new("ordinary", ordinary.data_type().clone(), true),
            ]
            .into(),
        ))
        .len(2)
        .offset(1)
        .child_data(vec![input(), ordinary.clone()])
        .build()
        .unwrap();
        let sibling = StructArray::from(normalize_offsets(sibling).unwrap());
        let expected = Int32Array::from(vec![1, 2]).to_data();
        let assert_ordinary = |data: ArrayData| {
            let outer = StructArray::from(data);
            let inner = outer
                .column(0)
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            assert_eq!(inner.column(0).to_data(), expected);
        };
        assert_ordinary(sibling.column(1).to_data());
        let union = ArrayData::builder(DataType::Union(
            UnionFields::try_new(
                [7],
                [Field::new("ordinary", ordinary.data_type().clone(), true)],
            )
            .unwrap(),
            UnionMode::Sparse,
        ))
        .len(2)
        .offset(1)
        .buffers(vec![ScalarBuffer::from(vec![7_i8; 4]).into_inner()])
        .child_data(vec![ordinary])
        .build()
        .unwrap();
        let union = UnionArray::from(normalize_offsets(union).unwrap());
        assert_ordinary(union.child(7).to_data());
    }

    #[test]
    fn c_data_nullability_is_validated_after_parent_and_children_are_sliced() {
        let numbers = Int32Array::from(vec![None, Some(1), Some(2), None]);
        let parents = NullBuffer::from(vec![false, true, true, false]);
        let rows = ArrayData::builder(DataType::Struct(
            vec![Field::new("n", DataType::Int32, false)].into(),
        ))
        .len(4)
        .nulls(Some(parents.clone()))
        .child_data(vec![numbers.to_data()])
        .build()
        .unwrap();
        let lists = ArrayData::builder(DataType::FixedSizeList(
            Arc::new(Field::new("item", DataType::Int32, false)),
            1,
        ))
        .len(4)
        .nulls(Some(parents))
        .child_data(vec![numbers.to_data()])
        .build()
        .unwrap();
        for ordinary in [rows, lists] {
            // Both children are initially valid in their complete C Data
            // coordinates. The nested parent's NULL masks must move together.
            let input = ArrayData::builder(DataType::Struct(
                vec![
                    Field::new("u", input().data_type().clone(), true),
                    Field::new("ordinary", ordinary.data_type().clone(), true),
                ]
                .into(),
            ))
            .len(2)
            .offset(1)
            .child_data(vec![input(), ordinary])
            .build()
            .unwrap();
            let result = StructArray::from(normalize_offsets(input).unwrap());
            let ordinary = result.column(1);
            assert_eq!(ordinary.null_count(), 0);
            let values = if let Some(row) = ordinary.as_any().downcast_ref::<StructArray>() {
                row.column(0)
            } else {
                ordinary
                    .as_any()
                    .downcast_ref::<FixedSizeListArray>()
                    .unwrap()
                    .values()
            };
            assert_eq!(values.to_data(), Int32Array::from(vec![1, 2]).to_data());
        }
    }
}
