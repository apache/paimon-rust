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

//! Mirrors Java [TableIndexesTable](https://github.com/apache/paimon/blob/master/paimon-core/src/main/java/org/apache/paimon/table/system/TableIndexesTable.java).

use std::sync::{Arc, OnceLock};

use crate::spec::avro::{DvReadMode, IndexManifestEntryCandidate};
use crate::spec::{
    BinaryRow, DataEvolutionIndexSourceMeta, DataField, Datum, DeletionVectorMeta, IndexManifest,
    IndexManifestEntry, Predicate, PredicateOperator,
};
use arrow_array::builder::{
    ArrayBuilder, Int32Builder, Int64Builder, ListBuilder, StringBuilder, StructBuilder,
};
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};

use super::row_string_cast::format_row_as_java_cast_string;

use crate::Result;

pub(super) fn table_indexes_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("partition", DataType::Utf8, true),
                Field::new("bucket", DataType::Int32, false),
                Field::new("index_type", DataType::Utf8, false),
                Field::new("file_name", DataType::Utf8, false),
                Field::new("file_size", DataType::Int64, false),
                Field::new("row_count", DataType::Int64, false),
                Field::new("dv_ranges", dv_ranges_data_type(), true),
                Field::new("row_range_start", DataType::Int64, true),
                Field::new("row_range_end", DataType::Int64, true),
                Field::new("index_field_id", DataType::Int32, true),
                Field::new("index_field_name", DataType::Utf8, true),
                Field::new("scan_snapshot_id", DataType::Int64, true),
            ]))
        })
        .clone()
}

fn dv_ranges_data_type() -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(dv_meta_fields()),
        true,
    )))
}

fn dv_meta_fields() -> Fields {
    vec![
        Arc::new(Field::new("f0", DataType::Utf8, false)),
        Arc::new(Field::new("f1", DataType::Int32, false)),
        Arc::new(Field::new("f2", DataType::Int32, false)),
        Arc::new(Field::new("_CARDINALITY", DataType::Int64, true)),
    ]
    .into()
}

pub(super) async fn read(
    table: &crate::table::SnapshotRead,
    projection: Option<&[usize]>,
    predicate: Option<&Predicate>,
) -> Result<RecordBatch> {
    let schema = table_indexes_schema();
    // The projection includes columns used only by the residual predicate.
    let needed = |name: &str| {
        projection.is_none_or(|indices| indices.iter().any(|&i| schema.field(i).name() == name))
    };
    let need_partition = needed("partition");
    let need_dv_ranges = needed("dv_ranges");
    let need_row_range_start = needed("row_range_start");
    let need_row_range_end = needed("row_range_end");
    let need_index_field_id = needed("index_field_id");
    let need_index_field_name = needed("index_field_name");
    let need_scan_snapshot_id = needed("scan_snapshot_id");

    let entries = collect_index_entries(table, need_dv_ranges, predicate).await?;

    let partition_fields = table.schema().partition_fields();
    let fields = table.schema().fields();
    let n = entries.len();
    let mut partitions: Vec<Option<String>> = if need_partition {
        Vec::with_capacity(n)
    } else {
        Vec::new()
    };
    let mut buckets = Vec::with_capacity(n);
    let mut index_types = Vec::with_capacity(n);
    let mut file_names = Vec::with_capacity(n);
    let mut file_sizes = Vec::with_capacity(n);
    let mut row_counts = Vec::with_capacity(n);
    let mut dv_ranges = need_dv_ranges.then(dv_ranges_builder);
    let mut row_range_starts: Vec<Option<i64>> = if need_row_range_start {
        Vec::with_capacity(n)
    } else {
        Vec::new()
    };
    let mut row_range_ends: Vec<Option<i64>> = if need_row_range_end {
        Vec::with_capacity(n)
    } else {
        Vec::new()
    };
    let mut index_field_ids: Vec<Option<i32>> = if need_index_field_id {
        Vec::with_capacity(n)
    } else {
        Vec::new()
    };
    let mut index_field_names: Vec<Option<String>> = if need_index_field_name {
        Vec::with_capacity(n)
    } else {
        Vec::new()
    };
    let mut scan_snapshot_ids: Vec<Option<i64>> = if need_scan_snapshot_id {
        Vec::with_capacity(n)
    } else {
        Vec::new()
    };

    for entry in &entries {
        let index_file = &entry.index_file;
        if need_partition {
            partitions.push(Some(format_partition(&entry.partition, &partition_fields)?));
        }
        buckets.push(entry.bucket);
        index_types.push(index_file.index_type.as_str());
        file_names.push(index_file.file_name.as_str());
        file_sizes.push(index_file.file_size);
        row_counts.push(index_file.row_count);
        if let Some(builder) = dv_ranges.as_mut() {
            append_dv_ranges(
                builder,
                index_file
                    .deletion_vectors_ranges
                    .as_ref()
                    .map(|ranges| ranges.iter()),
            );
        }

        let global_meta = index_file.global_index_meta.as_ref();
        if need_row_range_start {
            row_range_starts.push(global_meta.map(|m| m.row_range_start));
        }
        if need_row_range_end {
            row_range_ends.push(global_meta.map(|m| m.row_range_end));
        }
        if need_index_field_id {
            index_field_ids.push(global_meta.map(|m| m.index_field_id));
        }
        if need_index_field_name {
            index_field_names.push(global_meta.and_then(|m| global_index_field_names(m, fields)));
        }
        if need_scan_snapshot_id {
            scan_snapshot_ids
                .push(global_meta.and_then(|m| decode_scan_snapshot_id(m.source_meta.as_deref())));
        }
    }

    let partition_col: ArrayRef = if need_partition {
        Arc::new(StringArray::from(partitions))
    } else {
        arrow_array::new_null_array(&DataType::Utf8, n)
    };
    let dv_ranges_col: ArrayRef = match dv_ranges {
        Some(mut builder) => Arc::new(builder.finish()),
        None => arrow_array::new_null_array(&dv_ranges_data_type(), n),
    };
    let row_range_start_col: ArrayRef = if need_row_range_start {
        Arc::new(Int64Array::from(row_range_starts))
    } else {
        arrow_array::new_null_array(&DataType::Int64, n)
    };
    let row_range_end_col: ArrayRef = if need_row_range_end {
        Arc::new(Int64Array::from(row_range_ends))
    } else {
        arrow_array::new_null_array(&DataType::Int64, n)
    };
    let index_field_id_col: ArrayRef = if need_index_field_id {
        Arc::new(Int32Array::from(index_field_ids))
    } else {
        arrow_array::new_null_array(&DataType::Int32, n)
    };
    let index_field_name_col: ArrayRef = if need_index_field_name {
        Arc::new(StringArray::from(index_field_names))
    } else {
        arrow_array::new_null_array(&DataType::Utf8, n)
    };
    let scan_snapshot_id_col: ArrayRef = if need_scan_snapshot_id {
        Arc::new(Int64Array::from(scan_snapshot_ids))
    } else {
        arrow_array::new_null_array(&DataType::Int64, n)
    };

    let batch = super::record_batch(
        schema,
        vec![
            partition_col,
            Arc::new(Int32Array::from(buckets)),
            Arc::new(StringArray::from(index_types)),
            Arc::new(StringArray::from(file_names)),
            Arc::new(Int64Array::from(file_sizes)),
            Arc::new(Int64Array::from(row_counts)),
            dv_ranges_col,
            row_range_start_col,
            row_range_end_col,
            index_field_id_col,
            index_field_name_col,
            scan_snapshot_id_col,
        ],
    )?;

    Ok(batch)
}

async fn collect_index_entries(
    table: &crate::table::SnapshotRead,
    need_dv_ranges: bool,
    predicate: Option<&Predicate>,
) -> crate::Result<Vec<IndexManifestEntry>> {
    let file_io = table.file_io();
    let manifest_sm =
        crate::table::SnapshotManager::new(file_io.clone(), table.location().to_string());
    let Some(snapshot) = table.resolve_read_snapshot().await? else {
        return Ok(Vec::new());
    };
    let Some(index_manifest_name) = snapshot.index_manifest() else {
        return Ok(Vec::new());
    };

    let path = manifest_sm.manifest_path(index_manifest_name);
    if !file_io.exists(&path).await? {
        return Ok(Vec::new());
    }

    match predicate {
        Some(predicate) => {
            let fields = table.schema().fields();
            let dv_mode = if !need_dv_ranges {
                DvReadMode::Skip
            } else if predicate_uses_only_location_fields(predicate) {
                DvReadMode::FilterByLocation
            } else {
                DvReadMode::Read
            };
            IndexManifest::read_filtered(file_io, &path, true, dv_mode, |candidate| {
                Ok(eval_early_predicate(predicate, candidate, fields).may_match())
            })
            .await
        }
        None => IndexManifest::read_projected(file_io, &path, true, need_dv_ranges).await,
    }
}

/// Returns true when the predicate only references fields guaranteed to precede
/// `_DELETIONS_VECTORS_RANGES` under `DvReadMode::FilterByLocation`.
fn predicate_uses_only_location_fields(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::AlwaysTrue | Predicate::AlwaysFalse => true,
        Predicate::Leaf { column, .. } => matches!(column.as_str(), "bucket" | "index_type"),
        Predicate::NestedLeaf { .. } => false,
        Predicate::Not(inner) => predicate_uses_only_location_fields(inner),
        Predicate::And(children) | Predicate::Or(children) => {
            children.iter().all(predicate_uses_only_location_fields)
        }
    }
}

/// Four-valued truth for fail-open early predicate pruning.
///
/// Distinguishes SQL 3-valued `NULL` (`SqlNull`) from unmaterialized or
/// unsupported predicates (`Deferred`) so negations such as
/// `NOT (index_field_id = 3 AND index_type = 'btree')` or
/// `NOT (index_field_id = 3 AND partition = '{p}')` never drop matching rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EarlyTruth {
    True,
    False,
    SqlNull,
    Deferred,
}

impl EarlyTruth {
    fn from_bool(value: bool) -> Self {
        if value {
            Self::True
        } else {
            Self::False
        }
    }

    fn may_match(self) -> bool {
        matches!(self, Self::True | Self::Deferred)
    }

    fn not(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::SqlNull => Self::SqlNull,
            Self::Deferred => Self::Deferred,
        }
    }

    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::Deferred, _) | (_, Self::Deferred) => Self::Deferred,
            (Self::SqlNull, _) | (_, Self::SqlNull) => Self::SqlNull,
            (Self::True, Self::True) => Self::True,
        }
    }

    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::Deferred, _) | (_, Self::Deferred) => Self::Deferred,
            (Self::SqlNull, _) | (_, Self::SqlNull) => Self::SqlNull,
            (Self::False, Self::False) => Self::False,
        }
    }
}

fn eval_early_predicate(
    predicate: &Predicate,
    candidate: &IndexManifestEntryCandidate<'_>,
    fields: &[DataField],
) -> EarlyTruth {
    match predicate {
        Predicate::AlwaysTrue => EarlyTruth::True,
        Predicate::AlwaysFalse => EarlyTruth::False,
        Predicate::Not(inner) => eval_early_predicate(inner, candidate, fields).not(),
        Predicate::And(children) => {
            let mut acc = EarlyTruth::True;
            for child in children {
                acc = acc.and(eval_early_predicate(child, candidate, fields));
                if acc == EarlyTruth::False {
                    return EarlyTruth::False;
                }
            }
            acc
        }
        Predicate::Or(children) => {
            let mut acc = EarlyTruth::False;
            for child in children {
                acc = acc.or(eval_early_predicate(child, candidate, fields));
                if acc == EarlyTruth::True {
                    return EarlyTruth::True;
                }
            }
            acc
        }
        Predicate::Leaf {
            column,
            op,
            literals,
            ..
        } => eval_early_leaf(column, *op, literals, candidate, fields),
        Predicate::NestedLeaf { .. } => EarlyTruth::Deferred,
    }
}

fn eval_early_leaf(
    column: &str,
    op: PredicateOperator,
    literals: &[Datum],
    candidate: &IndexManifestEntryCandidate<'_>,
    fields: &[DataField],
) -> EarlyTruth {
    match column {
        "bucket" => eval_ord_leaf(Some(candidate.bucket), op, literals, extract_i32),
        "index_type" => eval_str_leaf(Some(candidate.index_type), op, literals),
        "file_name" => eval_str_leaf(Some(candidate.file_name), op, literals),
        "file_size" => eval_ord_leaf(Some(candidate.file_size), op, literals, extract_i64),
        "row_count" => eval_ord_leaf(Some(candidate.row_count), op, literals, extract_i64),
        "row_range_start" => eval_ord_leaf(candidate.row_range_start, op, literals, extract_i64),
        "row_range_end" => eval_ord_leaf(candidate.row_range_end, op, literals, extract_i64),
        "index_field_id" => eval_ord_leaf(candidate.index_field_id, op, literals, extract_i32),
        "index_field_name" => {
            let name = candidate.index_field_id.and_then(|field_id| {
                resolve_global_index_field_names(field_id, candidate.extra_field_ids, fields)
            });
            eval_str_leaf(name.as_deref(), op, literals)
        }
        "scan_snapshot_id" => eval_ord_leaf(
            decode_scan_snapshot_id(candidate.source_meta),
            op,
            literals,
            extract_i64,
        ),
        // Unmaterialized (`partition`, `dv_ranges`) or unrecognized columns fail open.
        _ => EarlyTruth::Deferred,
    }
}

fn extract_i32(datum: &Datum) -> Option<i32> {
    match *datum {
        Datum::TinyInt(v) => Some(i32::from(v)),
        Datum::SmallInt(v) => Some(i32::from(v)),
        Datum::Int(v) => Some(v),
        Datum::Long(v) => i32::try_from(v).ok(),
        _ => None,
    }
}

fn extract_i64(datum: &Datum) -> Option<i64> {
    match *datum {
        Datum::TinyInt(v) => Some(i64::from(v)),
        Datum::SmallInt(v) => Some(i64::from(v)),
        Datum::Int(v) => Some(i64::from(v)),
        Datum::Long(v) => Some(v),
        _ => None,
    }
}

fn extract_str(datum: &Datum) -> Option<&str> {
    match datum {
        Datum::String(s) => Some(s.as_str()),
        _ => None,
    }
}

fn eval_ord_leaf<'a, T: Ord>(
    value: Option<T>,
    op: PredicateOperator,
    literals: &'a [Datum],
    extract: impl Fn(&'a Datum) -> Option<T>,
) -> EarlyTruth {
    match op {
        PredicateOperator::IsNull => EarlyTruth::from_bool(value.is_none()),
        PredicateOperator::IsNotNull => EarlyTruth::from_bool(value.is_some()),
        PredicateOperator::Eq
        | PredicateOperator::NotEq
        | PredicateOperator::Lt
        | PredicateOperator::LtEq
        | PredicateOperator::Gt
        | PredicateOperator::GtEq => {
            let Some(lit) = literals.first().and_then(&extract) else {
                return EarlyTruth::Deferred;
            };
            let Some(val) = value else {
                return EarlyTruth::SqlNull;
            };
            EarlyTruth::from_bool(match op {
                PredicateOperator::Eq => val == lit,
                PredicateOperator::NotEq => val != lit,
                PredicateOperator::Lt => val < lit,
                PredicateOperator::LtEq => val <= lit,
                PredicateOperator::Gt => val > lit,
                PredicateOperator::GtEq => val >= lit,
                _ => unreachable!(),
            })
        }
        PredicateOperator::In | PredicateOperator::NotIn => {
            if literals.is_empty() {
                return match value {
                    None => EarlyTruth::SqlNull,
                    Some(_) => EarlyTruth::from_bool(op == PredicateOperator::NotIn),
                };
            }
            let mut matched = false;
            for datum in literals {
                let Some(lit) = extract(datum) else {
                    return EarlyTruth::Deferred;
                };
                if let Some(ref val) = value {
                    if val == &lit {
                        matched = true;
                    }
                }
            }
            match value {
                None => EarlyTruth::SqlNull,
                Some(_) => EarlyTruth::from_bool(if op == PredicateOperator::In {
                    matched
                } else {
                    !matched
                }),
            }
        }
        PredicateOperator::Between | PredicateOperator::NotBetween => {
            let (Some(low), Some(high)) = (
                literals.first().and_then(&extract),
                literals.get(1).and_then(&extract),
            ) else {
                return EarlyTruth::Deferred;
            };
            let Some(val) = value else {
                return EarlyTruth::SqlNull;
            };
            let within = val >= low && val <= high;
            EarlyTruth::from_bool(if op == PredicateOperator::Between {
                within
            } else {
                !within
            })
        }
        _ => EarlyTruth::Deferred,
    }
}

fn eval_str_leaf(value: Option<&str>, op: PredicateOperator, literals: &[Datum]) -> EarlyTruth {
    match op {
        PredicateOperator::StartsWith
        | PredicateOperator::EndsWith
        | PredicateOperator::Contains => {
            let Some(pattern) = literals.first().and_then(extract_str) else {
                return EarlyTruth::Deferred;
            };
            let Some(val) = value else {
                return EarlyTruth::SqlNull;
            };
            EarlyTruth::from_bool(match op {
                PredicateOperator::StartsWith => val.starts_with(pattern),
                PredicateOperator::EndsWith => val.ends_with(pattern),
                PredicateOperator::Contains => val.contains(pattern),
                _ => unreachable!(),
            })
        }
        _ => eval_ord_leaf(value, op, literals, extract_str),
    }
}

fn decode_scan_snapshot_id(source_meta: Option<&[u8]>) -> Option<i64> {
    let bytes = source_meta?;
    if !DataEvolutionIndexSourceMeta::is_data_evolution_meta(Some(bytes)) {
        return None;
    }
    DataEvolutionIndexSourceMeta::deserialize(bytes)
        .ok()
        .map(|meta| meta.scan_snapshot_id())
}

fn global_index_field_names(
    meta: &crate::spec::GlobalIndexMeta,
    fields: &[DataField],
) -> Option<String> {
    resolve_global_index_field_names(meta.index_field_id, meta.extra_field_ids.as_deref(), fields)
}

fn resolve_global_index_field_names(
    index_field_id: i32,
    extra_field_ids: Option<&[i32]>,
    fields: &[DataField],
) -> Option<String> {
    let names: Option<Vec<_>> = std::iter::once(&index_field_id)
        .chain(extra_field_ids.into_iter().flatten())
        .map(|id| {
            fields
                .iter()
                .find(|field| field.id() == *id)
                .map(DataField::name)
        })
        .collect();
    names.map(|names| names.join(","))
}

fn format_partition(partition: &[u8], partition_fields: &[DataField]) -> Result<String> {
    let row = BinaryRow::from_serialized_bytes(partition)?;
    format_row_as_java_cast_string(&row, partition_fields)
}

fn dv_ranges_builder() -> ListBuilder<StructBuilder> {
    let fields = dv_meta_fields();
    let element_field = Arc::new(Field::new("item", DataType::Struct(fields.clone()), true));
    let struct_builder = StructBuilder::new(
        fields,
        vec![
            Box::new(StringBuilder::new()) as Box<dyn ArrayBuilder>,
            Box::new(Int32Builder::new()) as Box<dyn ArrayBuilder>,
            Box::new(Int32Builder::new()) as Box<dyn ArrayBuilder>,
            Box::new(Int64Builder::new()) as Box<dyn ArrayBuilder>,
        ],
    );
    ListBuilder::new(struct_builder).with_field(element_field)
}

fn append_dv_ranges<'a, I>(builder: &mut ListBuilder<StructBuilder>, ranges: Option<I>)
where
    I: IntoIterator<Item = (&'a String, &'a DeletionVectorMeta)>,
{
    let Some(ranges) = ranges else {
        builder.append(false);
        return;
    };

    for (data_file_name, meta) in ranges {
        let values = builder.values();
        values
            .field_builder::<StringBuilder>(0)
            .expect("dv f0 builder")
            .append_value(data_file_name);
        values
            .field_builder::<Int32Builder>(1)
            .expect("dv f1 builder")
            .append_value(meta.offset);
        values
            .field_builder::<Int32Builder>(2)
            .expect("dv f2 builder")
            .append_value(meta.length);
        let cardinality_builder = values
            .field_builder::<Int64Builder>(3)
            .expect("dv _CARDINALITY builder");
        if let Some(cardinality) = meta.cardinality {
            cardinality_builder.append_value(cardinality);
        } else {
            cardinality_builder.append_null();
        }
        values.append(true);
    }
    builder.append(true);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Identifier;
    use crate::io::FileIOBuilder;
    use crate::spec::{
        BinaryRowBuilder, DataType as PaimonDataType, FileKind, GlobalIndexMeta, IndexFileMeta,
        IntType, Schema as PaimonSchema, Snapshot, TableSchema, VarCharType,
    };
    use crate::table::Table;
    use arrow_array::{Array, ListArray};
    use indexmap::IndexMap;

    fn leaf(column: &str, op: PredicateOperator, literals: Vec<Datum>) -> Predicate {
        Predicate::Leaf {
            column: column.to_string(),
            index: 0,
            data_type: PaimonDataType::VarChar(VarCharType::string_type()),
            op,
            literals,
        }
    }

    #[test]
    fn composite_index_names_preserve_order_and_require_every_field() {
        let fields = vec![
            DataField::new(3, "a".into(), PaimonDataType::Int(IntType::new())),
            DataField::new(7, "renamed".into(), PaimonDataType::Int(IntType::new())),
        ];
        let mut meta = GlobalIndexMeta {
            row_range_start: 0,
            row_range_end: 1,
            index_field_id: 7,
            extra_field_ids: Some(vec![3]),
            index_meta: None,
            source_meta: None,
        };
        assert_eq!(
            global_index_field_names(&meta, &fields).as_deref(),
            Some("renamed,a")
        );
        meta.extra_field_ids = Some(vec![99]);
        assert_eq!(global_index_field_names(&meta, &fields), None);
        meta.extra_field_ids = None;
        assert_eq!(
            global_index_field_names(&meta, &fields).as_deref(),
            Some("renamed")
        );
    }

    #[test]
    fn early_predicate_four_valued_logic_handles_nulls_negations_and_deferred_columns() {
        let fields = vec![
            DataField::new(3, "a".into(), PaimonDataType::Int(IntType::new())),
            DataField::new(7, "renamed".into(), PaimonDataType::Int(IntType::new())),
        ];
        let dv = IndexManifestEntryCandidate {
            kind: FileKind::Add,
            partition: &[0, 0, 0, 0],
            bucket: 0,
            index_type: "DELETION_VECTORS",
            file_name: "index-dv-0",
            file_size: 128,
            row_count: 5,
            row_range_start: None,
            row_range_end: None,
            index_field_id: None,
            extra_field_ids: None,
            source_meta: None,
        };
        let extra = [3];
        let de_source_meta = DataEvolutionIndexSourceMeta::new(2).unwrap().serialize();
        let global = IndexManifestEntryCandidate {
            kind: FileKind::Add,
            partition: &[0, 0, 0, 0],
            bucket: 1,
            index_type: "btree",
            file_name: "index-btree-1",
            file_size: 1024,
            row_count: 500,
            row_range_start: Some(0),
            row_range_end: Some(499),
            index_field_id: Some(7),
            extra_field_ids: Some(&extra),
            source_meta: Some(&de_source_meta),
        };

        // Typical console / inspection filters prune DV entries.
        let is_global = leaf("index_field_id", PredicateOperator::IsNotNull, vec![]);
        assert_eq!(
            eval_early_predicate(&is_global, &dv, &fields),
            EarlyTruth::False
        );
        assert_eq!(
            eval_early_predicate(&is_global, &global, &fields),
            EarlyTruth::True
        );

        let in_types = leaf(
            "index_type",
            PredicateOperator::In,
            vec![
                Datum::String("btree".into()),
                Datum::String("ivf-pq".into()),
            ],
        );
        assert_eq!(
            eval_early_predicate(&in_types, &dv, &fields),
            EarlyTruth::False
        );
        assert_eq!(
            eval_early_predicate(&in_types, &global, &fields),
            EarlyTruth::True
        );

        // Negation over (SqlNull AND False) must evaluate to True, NOT drop DV rows.
        let not_null_and_false = Predicate::Not(Box::new(Predicate::And(vec![
            leaf("index_field_id", PredicateOperator::Eq, vec![Datum::Int(7)]),
            leaf(
                "index_type",
                PredicateOperator::Eq,
                vec![Datum::String("btree".into())],
            ),
        ])));
        assert_eq!(
            eval_early_predicate(&not_null_and_false, &dv, &fields),
            EarlyTruth::True
        );
        assert_eq!(
            eval_early_predicate(&not_null_and_false, &global, &fields),
            EarlyTruth::False
        );

        // Negation over (SqlNull AND True) stays SqlNull and is safely dropped.
        let not_null_and_true = Predicate::Not(Box::new(Predicate::And(vec![
            leaf("index_field_id", PredicateOperator::Eq, vec![Datum::Int(7)]),
            leaf(
                "index_type",
                PredicateOperator::Eq,
                vec![Datum::String("DELETION_VECTORS".into())],
            ),
        ])));
        assert_eq!(
            eval_early_predicate(&not_null_and_true, &dv, &fields),
            EarlyTruth::SqlNull
        );
        assert!(!eval_early_predicate(&not_null_and_true, &dv, &fields).may_match());

        // Negation over (SqlNull AND Deferred) must fail open (Deferred), because if
        // partition evaluates to False then NOT(NULL AND FALSE) = TRUE.
        let not_null_and_deferred = Predicate::Not(Box::new(Predicate::And(vec![
            leaf("index_field_id", PredicateOperator::Eq, vec![Datum::Int(7)]),
            leaf(
                "partition",
                PredicateOperator::Eq,
                vec![Datum::String("{1}".into())],
            ),
        ])));
        assert_eq!(
            eval_early_predicate(&not_null_and_deferred, &dv, &fields),
            EarlyTruth::Deferred
        );
        assert!(eval_early_predicate(&not_null_and_deferred, &dv, &fields).may_match());

        // (False AND Deferred) short-circuits to False and prunes DV rows.
        let false_and_deferred = Predicate::And(vec![
            is_global,
            leaf(
                "partition",
                PredicateOperator::Eq,
                vec![Datum::String("{1}".into())],
            ),
        ]);
        assert_eq!(
            eval_early_predicate(&false_and_deferred, &dv, &fields),
            EarlyTruth::False
        );
        assert_eq!(
            eval_early_predicate(&false_and_deferred, &global, &fields),
            EarlyTruth::Deferred
        );

        // (False OR Deferred) fails open, while (True OR Deferred) is True.
        let false_or_deferred = Predicate::Or(vec![
            leaf(
                "index_type",
                PredicateOperator::Eq,
                vec![Datum::String("btree".into())],
            ),
            leaf(
                "partition",
                PredicateOperator::Eq,
                vec![Datum::String("{1}".into())],
            ),
        ]);
        assert_eq!(
            eval_early_predicate(&false_or_deferred, &dv, &fields),
            EarlyTruth::Deferred
        );
        assert_eq!(
            eval_early_predicate(&false_or_deferred, &global, &fields),
            EarlyTruth::True
        );

        // Lazy index_field_name and string/range/empty-set operators.
        let field_name_eq = leaf(
            "index_field_name",
            PredicateOperator::Eq,
            vec![Datum::String("renamed,a".into())],
        );
        assert_eq!(
            eval_early_predicate(&field_name_eq, &dv, &fields),
            EarlyTruth::SqlNull
        );
        assert_eq!(
            eval_early_predicate(&field_name_eq, &global, &fields),
            EarlyTruth::True
        );

        let between = leaf(
            "row_range_start",
            PredicateOperator::Between,
            vec![Datum::Long(0), Datum::Long(10)],
        );
        assert_eq!(
            eval_early_predicate(&between, &dv, &fields),
            EarlyTruth::SqlNull
        );
        assert_eq!(
            eval_early_predicate(&between, &global, &fields),
            EarlyTruth::True
        );

        let starts_with = leaf(
            "file_name",
            PredicateOperator::StartsWith,
            vec![Datum::String("index-btree".into())],
        );
        assert_eq!(
            eval_early_predicate(&starts_with, &dv, &fields),
            EarlyTruth::False
        );
        assert_eq!(
            eval_early_predicate(&starts_with, &global, &fields),
            EarlyTruth::True
        );

        let empty_in = leaf("index_field_id", PredicateOperator::In, vec![]);
        assert_eq!(
            eval_early_predicate(&empty_in, &dv, &fields),
            EarlyTruth::SqlNull
        );
        assert_eq!(
            eval_early_predicate(&empty_in, &global, &fields),
            EarlyTruth::False
        );

        let empty_not_in = leaf("index_field_id", PredicateOperator::NotIn, vec![]);
        assert_eq!(
            eval_early_predicate(&empty_not_in, &dv, &fields),
            EarlyTruth::SqlNull
        );
        assert_eq!(
            eval_early_predicate(&empty_not_in, &global, &fields),
            EarlyTruth::True
        );

        // Unsupported operators (Like) and mismatched literal types defer.
        let like = leaf(
            "file_name",
            PredicateOperator::Like,
            vec![Datum::String("index%".into())],
        );
        assert_eq!(
            eval_early_predicate(&like, &dv, &fields),
            EarlyTruth::Deferred
        );

        let bad_type = leaf(
            "bucket",
            PredicateOperator::Eq,
            vec![Datum::String("not-an-int".into())],
        );
        assert_eq!(
            eval_early_predicate(&bad_type, &dv, &fields),
            EarlyTruth::Deferred
        );

        let not_between = leaf(
            "row_range_start",
            PredicateOperator::NotBetween,
            vec![Datum::Long(1), Datum::Long(10)],
        );
        assert_eq!(
            eval_early_predicate(&not_between, &dv, &fields),
            EarlyTruth::SqlNull
        );
        assert_eq!(
            eval_early_predicate(&not_between, &global, &fields),
            EarlyTruth::True
        );

        let not_in = leaf(
            "index_type",
            PredicateOperator::NotIn,
            vec![Datum::String("DELETION_VECTORS".into())],
        );
        assert_eq!(
            eval_early_predicate(&not_in, &dv, &fields),
            EarlyTruth::False
        );
        assert_eq!(
            eval_early_predicate(&not_in, &global, &fields),
            EarlyTruth::True
        );

        let ends_with = leaf(
            "file_name",
            PredicateOperator::EndsWith,
            vec![Datum::String("-1".into())],
        );
        assert_eq!(
            eval_early_predicate(&ends_with, &dv, &fields),
            EarlyTruth::False
        );
        assert_eq!(
            eval_early_predicate(&ends_with, &global, &fields),
            EarlyTruth::True
        );

        let contains = leaf(
            "file_name",
            PredicateOperator::Contains,
            vec![Datum::String("btree".into())],
        );
        assert_eq!(
            eval_early_predicate(&contains, &dv, &fields),
            EarlyTruth::False
        );
        assert_eq!(
            eval_early_predicate(&contains, &global, &fields),
            EarlyTruth::True
        );

        let snap_eq = leaf(
            "scan_snapshot_id",
            PredicateOperator::Eq,
            vec![Datum::Long(2)],
        );
        assert_eq!(
            eval_early_predicate(&snap_eq, &dv, &fields),
            EarlyTruth::SqlNull
        );
        assert_eq!(
            eval_early_predicate(&snap_eq, &global, &fields),
            EarlyTruth::True
        );
        assert_eq!(
            eval_early_predicate(&Predicate::Not(Box::new(snap_eq)), &dv, &fields),
            EarlyTruth::SqlNull
        );
        let snap_is_null = leaf("scan_snapshot_id", PredicateOperator::IsNull, vec![]);
        assert_eq!(
            eval_early_predicate(&snap_is_null, &dv, &fields),
            EarlyTruth::True
        );
        assert_eq!(
            eval_early_predicate(&snap_is_null, &global, &fields),
            EarlyTruth::False
        );
    }

    async fn create_table_with_index_entries(
        entries: &[IndexManifestEntry],
    ) -> (tempfile::TempDir, Table) {
        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}", dir.path().display());
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let schema = PaimonSchema::builder()
            .column("pt", PaimonDataType::Int(IntType::new()))
            .column("val", PaimonDataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        let schema_bytes = serde_json::to_vec(&table_schema).unwrap();
        file_io
            .new_output(&format!("{location}/schema/schema-0"))
            .unwrap()
            .write(schema_bytes.into())
            .await
            .unwrap();

        let index_manifest_name = "index-manifest-test-0";
        IndexManifest::write(
            &file_io,
            &format!("{location}/manifest/{index_manifest_name}"),
            entries,
        )
        .await
        .unwrap();

        let snapshot = Snapshot::builder()
            .version(3)
            .id(1)
            .schema_id(0)
            .base_manifest_list("manifest-list-base".to_string())
            .delta_manifest_list("manifest-list-delta".to_string())
            .index_manifest(Some(index_manifest_name.to_string()))
            .commit_user("test".to_string())
            .commit_identifier(1)
            .commit_kind(crate::spec::CommitKind::APPEND)
            .time_millis(1)
            .build();
        let snapshot_bytes = serde_json::to_vec(&snapshot).unwrap();
        file_io
            .new_output(&format!("{location}/snapshot/snapshot-1"))
            .unwrap()
            .write(snapshot_bytes.into())
            .await
            .unwrap();
        file_io
            .new_output(&format!("{location}/snapshot/LATEST"))
            .unwrap()
            .write(b"1".as_slice().into())
            .await
            .unwrap();

        let table = Table::new(
            file_io,
            Identifier::new("default", "idx_tbl"),
            location,
            table_schema,
            None,
        );
        (dir, table)
    }

    fn valid_int_partition(val: i32) -> Vec<u8> {
        let mut builder = BinaryRowBuilder::new(1);
        builder.write_int(0, val);
        builder.build_serialized()
    }

    #[tokio::test]
    async fn lazy_projection_and_early_filter_skip_corrupt_partition_and_deleted_entries() {
        let deleted_entry = IndexManifestEntry {
            version: 1,
            kind: FileKind::Delete,
            partition: vec![0xFF, 0xFF, 0xFF, 0xFF],
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "DELETION_VECTORS".into(),
                file_name: "deleted.idx".into(),
                file_size: 10,
                row_count: 1,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: None,
            },
        };
        let corrupt_dv_entry = IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            // Invalid serialized BinaryRow header (arity = -1) that fails `format_partition`.
            partition: vec![0xFF, 0xFF, 0xFF, 0xFF],
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "DELETION_VECTORS".into(),
                file_name: "dv-corrupt.idx".into(),
                file_size: 64,
                row_count: 2,
                deletion_vectors_ranges: Some(IndexMap::from([(
                    "data-0.parquet".into(),
                    DeletionVectorMeta {
                        offset: 1,
                        length: 20,
                        cardinality: Some(2),
                    },
                )])),
                external_path: None,
                global_index_meta: None,
            },
        };
        let global_entry = IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            partition: valid_int_partition(42),
            bucket: 1,
            index_file: IndexFileMeta {
                index_type: "btree".into(),
                file_name: "btree-0.idx".into(),
                file_size: 256,
                row_count: 100,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(GlobalIndexMeta {
                    row_range_start: 0,
                    row_range_end: 99,
                    index_field_id: 1,
                    extra_field_ids: None,
                    index_meta: None,
                    source_meta: None,
                }),
            },
        };

        let (_dir, table) =
            create_table_with_index_entries(&[deleted_entry, corrupt_dv_entry, global_entry]).await;

        // Baseline: projecting `partition` without filtering must fail on `corrupt_dv_entry`.
        assert!(table
            .new_system_read("table_indexes")
            .unwrap()
            .read()
            .await
            .is_err());

        // Skipping `partition` via projection succeeds and still returns both live entries
        // (while skipping the Delete entry) with exact `dv_ranges` decoded.
        let mut proj_read = table.new_system_read("table_indexes").unwrap();
        proj_read
            .with_projection(&["index_type", "file_name", "dv_ranges"])
            .unwrap();
        let batch = proj_read.read().await.unwrap();
        assert_eq!(batch.num_rows(), 2);
        let types = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let dv_ranges = batch
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(types.value(0), "DELETION_VECTORS");
        assert_eq!(names.value(0), "dv-corrupt.idx");
        assert!(!dv_ranges.is_null(0));
        assert_eq!(dv_ranges.value(0).len(), 1);
        assert_eq!(types.value(1), "btree");
        assert_eq!(names.value(1), "btree-0.idx");
        assert!(dv_ranges.is_null(1));

        // Projecting `partition` WITH `index_field_id IS NOT NULL` prunes `corrupt_dv_entry`
        // before `format_partition`, so the read succeeds and returns the formatted partition.
        let mut filtered_read = table.new_system_read("table_indexes").unwrap();
        filtered_read
            .with_filter(leaf("index_field_id", PredicateOperator::IsNotNull, vec![]))
            .unwrap();
        let filtered = filtered_read.read().await.unwrap();
        assert_eq!(filtered.num_rows(), 1);
        let partitions = filtered
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let field_names = filtered
            .column(10)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(partitions.value(0), "{42}");
        assert_eq!(field_names.value(0), "val");

        // Empty projection (e.g. COUNT(*)) succeeds without formatting `partition`.
        let mut count_read = table.new_system_read("table_indexes").unwrap();
        count_read.with_projection(&[]).unwrap();
        let count_batch = count_read.read().await.unwrap();
        assert_eq!(count_batch.num_columns(), 0);
        assert_eq!(count_batch.num_rows(), 2);
    }

    #[tokio::test]
    async fn system_read_preserves_invalid_literal_errors_dropped_field_names_and_dup_projection() {
        let dropped_col_global = IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            partition: valid_int_partition(1),
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "btree".into(),
                file_name: "dropped-col.idx".into(),
                file_size: 128,
                row_count: 10,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(GlobalIndexMeta {
                    row_range_start: 0,
                    row_range_end: 9,
                    index_field_id: 999,
                    extra_field_ids: None,
                    index_meta: None,
                    source_meta: None,
                }),
            },
        };
        let live_global = IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            partition: valid_int_partition(2),
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "btree".into(),
                file_name: "live-col.idx".into(),
                file_size: 256,
                row_count: 20,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: Some(GlobalIndexMeta {
                    row_range_start: 10,
                    row_range_end: 29,
                    index_field_id: 1,
                    extra_field_ids: None,
                    index_meta: None,
                    source_meta: None,
                }),
            },
        };
        let (_dir, table) =
            create_table_with_index_entries(&[dropped_col_global, live_global]).await;

        // Even when early filtering prunes all rows (0-row batch), residual evaluation must
        // still reject an unconvertible literal in another conjunct.
        let mut invalid_read = table.new_system_read("table_indexes").unwrap();
        invalid_read
            .with_filter(Predicate::And(vec![
                leaf(
                    "index_type",
                    PredicateOperator::Eq,
                    vec![Datum::String("nonexistent".into())],
                ),
                leaf(
                    "bucket",
                    PredicateOperator::Eq,
                    vec![Datum::String("not-an-int".into())],
                ),
            ]))
            .unwrap();
        assert!(invalid_read.read().await.is_err());

        // Missing/dropped field ID resolves `index_field_name` to NULL.
        let mut null_name_read = table.new_system_read("table_indexes").unwrap();
        null_name_read
            .with_projection(&["file_name", "file_name"])
            .unwrap();
        null_name_read
            .with_filter(leaf("index_field_name", PredicateOperator::IsNull, vec![]))
            .unwrap();
        let batch = null_name_read.read().await.unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 2);
        let c0 = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let c1 = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(c0.value(0), "dropped-col.idx");
        assert_eq!(c1.value(0), "dropped-col.idx");

        let mut val_name_read = table.new_system_read("table_indexes").unwrap();
        val_name_read.with_projection(&["file_name"]).unwrap();
        val_name_read
            .with_filter(leaf(
                "index_field_name",
                PredicateOperator::Eq,
                vec![Datum::String("val".into())],
            ))
            .unwrap();
        let batch = val_name_read.read().await.unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "live-col.idx"
        );
    }

    #[tokio::test]
    async fn table_indexes_decodes_and_filters_scan_snapshot_id() {
        use crate::catalog::Identifier;
        use crate::io::FileIOBuilder;
        use crate::spec::{
            BigIntType, BinaryRowBuilder, CommitKind, DataType as PaimonDataType, Datum,
            GlobalIndexMeta, IntType, Predicate, PredicateOperator, Schema as PaimonSchema,
            Snapshot, TableSchema,
        };
        use arrow_array::Array;

        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}", dir.path().display());
        let file_io = FileIOBuilder::new("file").build().unwrap();
        let schema = PaimonSchema::builder()
            .column("pt", PaimonDataType::Int(IntType::new()))
            .column("val", PaimonDataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);
        file_io
            .new_output(&format!("{location}/schema/schema-0"))
            .unwrap()
            .write(serde_json::to_vec(&table_schema).unwrap().into())
            .await
            .unwrap();

        let mut pt_builder = BinaryRowBuilder::new(1);
        pt_builder.write_int(0, 1);
        let partition = pt_builder.build_serialized();

        let de_v2_meta = DataEvolutionIndexSourceMeta::new_with_schema_id(2, 0)
            .unwrap()
            .serialize();
        let de_v1_meta = vec![0x44, 0x45, 0x49, 0x58, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1];
        let future_de_meta = vec![
            0x44, 0x45, 0x49, 0x58, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        let pk_meta = vec![0, 0, 0, 1, 0, 0, 0, 1];
        let corrupt_de_meta = vec![0x44, 0x45, 0x49, 0x58, 0, 0];

        let mk_global =
            |name: &str, range: (i64, i64), source_meta: Option<Vec<u8>>| IndexManifestEntry {
                version: 1,
                kind: FileKind::Add,
                partition: partition.clone(),
                bucket: 0,
                index_file: IndexFileMeta {
                    index_type: "btree".into(),
                    file_name: name.into(),
                    file_size: 128,
                    row_count: range.1 - range.0 + 1,
                    deletion_vectors_ranges: None,
                    external_path: None,
                    global_index_meta: Some(GlobalIndexMeta {
                        row_range_start: range.0,
                        row_range_end: range.1,
                        index_field_id: 1,
                        extra_field_ids: None,
                        index_meta: None,
                        source_meta,
                    }),
                },
            };
        let dv_entry = IndexManifestEntry {
            version: 1,
            kind: FileKind::Add,
            partition: partition.clone(),
            bucket: 0,
            index_file: IndexFileMeta {
                index_type: "DELETION_VECTORS".into(),
                file_name: "dv.idx".into(),
                file_size: 32,
                row_count: 1,
                deletion_vectors_ranges: None,
                external_path: None,
                global_index_meta: None,
            },
        };

        let index_manifest_name = "index-manifest-test-0";
        IndexManifest::write(
            &file_io,
            &format!("{location}/manifest/{index_manifest_name}"),
            &[
                mk_global("de-v2.idx", (0, 9), Some(de_v2_meta)),
                mk_global("de-v1.idx", (10, 19), Some(de_v1_meta)),
                mk_global("future-de.idx", (20, 29), Some(future_de_meta)),
                mk_global("pk.idx", (30, 39), Some(pk_meta)),
                mk_global("corrupt-de.idx", (40, 49), Some(corrupt_de_meta)),
                mk_global("no-source.idx", (50, 59), None),
                dv_entry,
            ],
        )
        .await
        .unwrap();

        let snapshot = Snapshot::builder()
            .version(3)
            .id(2)
            .schema_id(0)
            .base_manifest_list("manifest-list-base".to_string())
            .delta_manifest_list("manifest-list-delta".to_string())
            .index_manifest(Some(index_manifest_name.to_string()))
            .commit_user("test".to_string())
            .commit_identifier(2)
            .commit_kind(CommitKind::APPEND)
            .time_millis(2)
            .build();
        file_io
            .new_output(&format!("{location}/snapshot/snapshot-2"))
            .unwrap()
            .write(serde_json::to_vec(&snapshot).unwrap().into())
            .await
            .unwrap();
        file_io
            .new_output(&format!("{location}/snapshot/LATEST"))
            .unwrap()
            .write(b"2".as_slice().into())
            .await
            .unwrap();

        let table = Table::new(
            file_io,
            Identifier::new("default", "idx_tbl"),
            location,
            table_schema,
            None,
        );

        let mut read = table.new_system_read("table_indexes").unwrap();
        read.with_projection(&["file_name", "scan_snapshot_id"])
            .unwrap();
        let batch = read.read().await.unwrap();
        assert_eq!(batch.num_rows(), 7);
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let snap_ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let actual: Vec<(&str, Option<i64>)> = (0..batch.num_rows())
            .map(|i| {
                (
                    names.value(i),
                    (!snap_ids.is_null(i)).then(|| snap_ids.value(i)),
                )
            })
            .collect();
        assert_eq!(
            actual,
            vec![
                ("de-v2.idx", Some(2)),
                ("de-v1.idx", Some(1)),
                ("future-de.idx", None),
                ("pk.idx", None),
                ("corrupt-de.idx", None),
                ("no-source.idx", None),
                ("dv.idx", None),
            ]
        );

        let mut filtered = table.new_system_read("table_indexes").unwrap();
        filtered
            .with_projection(&["file_name", "scan_snapshot_id"])
            .unwrap();
        filtered
            .with_filter(Predicate::Leaf {
                column: "scan_snapshot_id".to_string(),
                index: 11,
                data_type: PaimonDataType::BigInt(BigIntType::new()),
                op: PredicateOperator::GtEq,
                literals: vec![Datum::Long(1)],
            })
            .unwrap();
        let filtered_batch = filtered.read().await.unwrap();
        assert_eq!(filtered_batch.num_rows(), 2);
        let filtered_names = filtered_batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let filtered_snaps = filtered_batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(filtered_names.value(0), "de-v2.idx");
        assert_eq!(filtered_snaps.value(0), 2);
        assert_eq!(filtered_names.value(1), "de-v1.idx");
        assert_eq!(filtered_snaps.value(1), 1);

        let mut null_filtered = table.new_system_read("table_indexes").unwrap();
        null_filtered.with_projection(&["file_name"]).unwrap();
        null_filtered
            .with_filter(Predicate::Leaf {
                column: "scan_snapshot_id".to_string(),
                index: 11,
                data_type: PaimonDataType::BigInt(BigIntType::new()),
                op: PredicateOperator::IsNull,
                literals: vec![],
            })
            .unwrap();
        let null_batch = null_filtered.read().await.unwrap();
        let null_names: Vec<&str> = (0..null_batch.num_rows())
            .map(|i| {
                null_batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(i)
            })
            .collect();
        assert_eq!(
            null_names,
            vec![
                "future-de.idx",
                "pk.idx",
                "corrupt-de.idx",
                "no-source.idx",
                "dv.idx",
            ]
        );
    }
}
