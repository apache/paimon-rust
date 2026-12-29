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

//! Mirrors Java [SnapshotsTable](https://github.com/apache/paimon/blob/release-2.1/paimon-core/src/main/java/org/apache/paimon/table/system/SnapshotsTable.java).

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use crate::table::Table;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};

use crate::Result;

pub(super) fn snapshots_schema() -> SchemaRef {
    static SCHEMA: OnceLock<SchemaRef> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("snapshot_id", DataType::Int64, false),
                Field::new("schema_id", DataType::Int64, false),
                Field::new("commit_user", DataType::Utf8, false),
                Field::new("commit_identifier", DataType::Int64, false),
                Field::new("commit_kind", DataType::Utf8, false),
                Field::new(
                    "commit_time",
                    DataType::Timestamp(TimeUnit::Millisecond, None),
                    false,
                ),
                Field::new("base_manifest_list", DataType::Utf8, false),
                Field::new("delta_manifest_list", DataType::Utf8, false),
                Field::new("changelog_manifest_list", DataType::Utf8, true),
                Field::new("total_record_count", DataType::Int64, true),
                Field::new("delta_record_count", DataType::Int64, true),
                Field::new("changelog_record_count", DataType::Int64, true),
                Field::new("watermark", DataType::Int64, true),
                Field::new("next_row_id", DataType::Int64, true),
                Field::new("operation", DataType::Utf8, true),
                Field::new("writer_version", DataType::Utf8, true),
            ]))
        })
        .clone()
}

pub(super) async fn read(
    table: &Table,
    _projection: Option<&[usize]>,
    predicate: Option<&crate::spec::Predicate>,
) -> Result<RecordBatch> {
    let sm = table.snapshot_manager();
    let snapshots = match predicate.and_then(extract_snapshot_id_filter) {
        Some(SnapshotIdFilter::Empty) => Vec::new(),
        Some(SnapshotIdFilter::Exact(ids)) => sm.list_by_ids(ids).await?,
        Some(SnapshotIdFilter::Range { min, max }) => sm.list_in_range(min, max).await?,
        None => sm.list_all().await?,
    };

    let n = snapshots.len();
    let mut snapshot_ids = Vec::with_capacity(n);
    let mut schema_ids = Vec::with_capacity(n);
    let mut commit_users: Vec<String> = Vec::with_capacity(n);
    let mut commit_identifiers = Vec::with_capacity(n);
    let mut commit_kinds: Vec<String> = Vec::with_capacity(n);
    let mut commit_times = Vec::with_capacity(n);
    let mut base_manifest_lists: Vec<String> = Vec::with_capacity(n);
    let mut delta_manifest_lists: Vec<String> = Vec::with_capacity(n);
    let mut changelog_manifest_lists: Vec<Option<String>> = Vec::with_capacity(n);
    let mut total_record_counts: Vec<Option<i64>> = Vec::with_capacity(n);
    let mut delta_record_counts: Vec<Option<i64>> = Vec::with_capacity(n);
    let mut changelog_record_counts: Vec<Option<i64>> = Vec::with_capacity(n);
    let mut watermarks: Vec<Option<i64>> = Vec::with_capacity(n);
    let mut next_row_ids: Vec<Option<i64>> = Vec::with_capacity(n);
    let mut operations = Vec::with_capacity(n);
    let mut writer_versions = Vec::with_capacity(n);
    for snap in &snapshots {
        snapshot_ids.push(snap.id());
        schema_ids.push(snap.schema_id());
        commit_users.push(snap.commit_user().to_string());
        commit_identifiers.push(snap.commit_identifier());
        commit_kinds.push(snap.commit_kind().to_string());
        commit_times.push(snap.time_millis() as i64);
        base_manifest_lists.push(snap.base_manifest_list().to_string());
        delta_manifest_lists.push(snap.delta_manifest_list().to_string());
        changelog_manifest_lists.push(snap.changelog_manifest_list().map(str::to_string));
        total_record_counts.push(snap.total_record_count());
        delta_record_counts.push(snap.delta_record_count());
        changelog_record_counts.push(snap.changelog_record_count());
        watermarks.push(snap.watermark());
        next_row_ids.push(snap.next_row_id());
        operations.push(snap.operation());
        writer_versions.push(snap.writer_version());
    }

    let schema = snapshots_schema();
    let batch = super::record_batch(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(snapshot_ids)),
            Arc::new(Int64Array::from(schema_ids)),
            Arc::new(StringArray::from(commit_users)),
            Arc::new(Int64Array::from(commit_identifiers)),
            Arc::new(StringArray::from(commit_kinds)),
            super::local_timestamp_column(commit_times)?,
            Arc::new(StringArray::from(base_manifest_lists)),
            Arc::new(StringArray::from(delta_manifest_lists)),
            Arc::new(StringArray::from(changelog_manifest_lists)),
            Arc::new(Int64Array::from(total_record_counts)),
            Arc::new(Int64Array::from(delta_record_counts)),
            Arc::new(Int64Array::from(changelog_record_counts)),
            Arc::new(Int64Array::from(watermarks)),
            Arc::new(Int64Array::from(next_row_ids)),
            Arc::new(StringArray::from(operations)),
            Arc::new(StringArray::from(writer_versions)),
        ],
    )?;

    Ok(batch)
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum SnapshotIdFilter {
    Empty,
    Exact(BTreeSet<i64>),
    Range { min: Option<i64>, max: Option<i64> },
}

impl SnapshotIdFilter {
    fn from_range(min: Option<i64>, max: Option<i64>) -> Option<Self> {
        match (min, max) {
            (None, None) => None,
            (Some(lo), Some(hi)) if lo > hi => Some(Self::Empty),
            (Some(lo), Some(hi)) if lo == hi => {
                let mut ids = BTreeSet::new();
                ids.insert(lo);
                Some(Self::Exact(ids))
            }
            (min, max) => Some(Self::Range { min, max }),
        }
    }

    fn intersect(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Empty, _) | (_, Self::Empty) => Some(Self::Empty),
            (Self::Exact(a), Self::Exact(b)) => {
                let ids: BTreeSet<i64> = a.intersection(&b).copied().collect();
                if ids.is_empty() {
                    Some(Self::Empty)
                } else {
                    Some(Self::Exact(ids))
                }
            }
            (Self::Exact(ids), Self::Range { min, max })
            | (Self::Range { min, max }, Self::Exact(ids)) => {
                let filtered: BTreeSet<i64> = ids
                    .into_iter()
                    .filter(|&id| min.is_none_or(|lo| id >= lo) && max.is_none_or(|hi| id <= hi))
                    .collect();
                if filtered.is_empty() {
                    Some(Self::Empty)
                } else {
                    Some(Self::Exact(filtered))
                }
            }
            (
                Self::Range {
                    min: min_a,
                    max: max_a,
                },
                Self::Range {
                    min: min_b,
                    max: max_b,
                },
            ) => {
                let min = match (min_a, min_b) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (a, b) => a.or(b),
                };
                let max = match (max_a, max_b) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                Self::from_range(min, max)
            }
        }
    }

    fn union(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Empty, other) | (other, Self::Empty) => Some(other),
            (Self::Exact(mut a), Self::Exact(b)) => {
                a.extend(b);
                Some(Self::Exact(a))
            }
            (Self::Exact(ids), Self::Range { min, max })
            | (Self::Range { min, max }, Self::Exact(ids)) => {
                let Some(&first) = ids.first() else {
                    return Self::from_range(min, max);
                };
                let last = *ids.last().unwrap();
                let new_min = min.map(|lo| lo.min(first));
                let new_max = max.map(|hi| hi.max(last));
                Self::from_range(new_min, new_max)
            }
            (
                Self::Range {
                    min: min_a,
                    max: max_a,
                },
                Self::Range {
                    min: min_b,
                    max: max_b,
                },
            ) => {
                let min = min_a.zip(min_b).map(|(a, b)| a.min(b));
                let max = max_a.zip(max_b).map(|(a, b)| a.max(b));
                Self::from_range(min, max)
            }
        }
    }
}

fn datum_to_i64(datum: &crate::spec::Datum) -> Option<i64> {
    use crate::spec::Datum;
    match datum {
        Datum::Long(v) => Some(*v),
        Datum::Int(v) => Some(i64::from(*v)),
        Datum::SmallInt(v) => Some(i64::from(*v)),
        Datum::TinyInt(v) => Some(i64::from(*v)),
        _ => None,
    }
}

fn extract_snapshot_id_filter(predicate: &crate::spec::Predicate) -> Option<SnapshotIdFilter> {
    use crate::spec::{Predicate, PredicateOperator};
    match predicate {
        Predicate::AlwaysFalse => Some(SnapshotIdFilter::Empty),
        Predicate::AlwaysTrue => None,
        Predicate::Leaf {
            column,
            op,
            literals,
            ..
        } if column == "snapshot_id" => match op {
            PredicateOperator::IsNull => Some(SnapshotIdFilter::Empty),
            PredicateOperator::Eq => {
                if literals.len() != 1 {
                    return None;
                }
                let id = datum_to_i64(&literals[0])?;
                let mut ids = BTreeSet::new();
                ids.insert(id);
                Some(SnapshotIdFilter::Exact(ids))
            }
            PredicateOperator::In => {
                if literals.is_empty() {
                    return Some(SnapshotIdFilter::Empty);
                }
                let ids: BTreeSet<i64> =
                    literals.iter().map(datum_to_i64).collect::<Option<_>>()?;
                if ids.is_empty() {
                    Some(SnapshotIdFilter::Empty)
                } else {
                    Some(SnapshotIdFilter::Exact(ids))
                }
            }
            PredicateOperator::Gt => {
                if literals.len() != 1 {
                    return None;
                }
                let v = datum_to_i64(&literals[0])?;
                match v.checked_add(1) {
                    Some(min) => Some(SnapshotIdFilter::Range {
                        min: Some(min),
                        max: None,
                    }),
                    None => Some(SnapshotIdFilter::Empty),
                }
            }
            PredicateOperator::GtEq => {
                if literals.len() != 1 {
                    return None;
                }
                let v = datum_to_i64(&literals[0])?;
                Some(SnapshotIdFilter::Range {
                    min: Some(v),
                    max: None,
                })
            }
            PredicateOperator::Lt => {
                if literals.len() != 1 {
                    return None;
                }
                let v = datum_to_i64(&literals[0])?;
                match v.checked_sub(1) {
                    Some(max) => Some(SnapshotIdFilter::Range {
                        min: None,
                        max: Some(max),
                    }),
                    None => Some(SnapshotIdFilter::Empty),
                }
            }
            PredicateOperator::LtEq => {
                if literals.len() != 1 {
                    return None;
                }
                let v = datum_to_i64(&literals[0])?;
                Some(SnapshotIdFilter::Range {
                    min: None,
                    max: Some(v),
                })
            }
            PredicateOperator::Between => {
                if literals.len() != 2 {
                    return None;
                }
                let lo = datum_to_i64(&literals[0])?;
                let hi = datum_to_i64(&literals[1])?;
                SnapshotIdFilter::from_range(Some(lo), Some(hi))
            }
            _ => None,
        },
        Predicate::And(children) => {
            let mut acc: Option<SnapshotIdFilter> = None;
            for child in children {
                if let Some(child_filter) = extract_snapshot_id_filter(child) {
                    acc = match acc {
                        None => Some(child_filter),
                        Some(existing) => existing.intersect(child_filter),
                    };
                    if matches!(acc, Some(SnapshotIdFilter::Empty)) {
                        return acc;
                    }
                }
            }
            acc
        }
        Predicate::Or(children) => {
            if children.is_empty() {
                return Some(SnapshotIdFilter::Empty);
            }
            let mut acc: Option<SnapshotIdFilter> = None;
            for child in children {
                let child_filter = extract_snapshot_id_filter(child)?;
                acc = match acc {
                    None => Some(child_filter),
                    Some(existing) => Some(existing.union(child_filter)?),
                };
            }
            acc
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{
        BigIntType, DataType as PaimonDataType, Datum, IntType, Predicate, PredicateOperator,
        Schema as PaimonSchema, Snapshot, TableSchema,
    };

    fn snap_leaf(op: PredicateOperator, literals: Vec<Datum>) -> Predicate {
        Predicate::Leaf {
            column: "snapshot_id".into(),
            index: 0,
            data_type: PaimonDataType::BigInt(BigIntType::new()),
            op,
            literals,
        }
    }

    fn other_leaf() -> Predicate {
        Predicate::Leaf {
            column: "commit_kind".into(),
            index: 4,
            data_type: PaimonDataType::Int(IntType::new()),
            op: PredicateOperator::Eq,
            literals: vec![Datum::String("APPEND".into())],
        }
    }

    #[test]
    fn extract_filter_eq_in_range_and_compound() {
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(PredicateOperator::Eq, vec![Datum::Long(5)])),
            Some(SnapshotIdFilter::Exact(BTreeSet::from([5])))
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(
                PredicateOperator::In,
                vec![Datum::Long(3), Datum::Long(1), Datum::Long(3)]
            )),
            Some(SnapshotIdFilter::Exact(BTreeSet::from([1, 3])))
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(PredicateOperator::In, vec![])),
            Some(SnapshotIdFilter::Empty)
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(PredicateOperator::Gt, vec![Datum::Long(5)])),
            Some(SnapshotIdFilter::Range {
                min: Some(6),
                max: None,
            })
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(
                PredicateOperator::Gt,
                vec![Datum::Long(i64::MAX)]
            )),
            Some(SnapshotIdFilter::Empty)
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(PredicateOperator::Lt, vec![Datum::Long(5)])),
            Some(SnapshotIdFilter::Range {
                min: None,
                max: Some(4),
            })
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(
                PredicateOperator::Lt,
                vec![Datum::Long(i64::MIN)]
            )),
            Some(SnapshotIdFilter::Empty)
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(
                PredicateOperator::Between,
                vec![Datum::Long(2), Datum::Long(4)]
            )),
            Some(SnapshotIdFilter::Range {
                min: Some(2),
                max: Some(4),
            })
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(
                PredicateOperator::Between,
                vec![Datum::Long(5), Datum::Long(5)]
            )),
            Some(SnapshotIdFilter::Exact(BTreeSet::from([5])))
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(
                PredicateOperator::Between,
                vec![Datum::Long(6), Datum::Long(4)]
            )),
            Some(SnapshotIdFilter::Empty)
        );
        assert_eq!(
            extract_snapshot_id_filter(&snap_leaf(PredicateOperator::IsNull, vec![])),
            Some(SnapshotIdFilter::Empty)
        );
        assert_eq!(
            extract_snapshot_id_filter(&Predicate::AlwaysFalse),
            Some(SnapshotIdFilter::Empty)
        );

        // AND: range + range + unrelated column
        let and_pred = Predicate::And(vec![
            snap_leaf(PredicateOperator::GtEq, vec![Datum::Long(2)]),
            snap_leaf(PredicateOperator::LtEq, vec![Datum::Long(5)]),
            other_leaf(),
        ]);
        assert_eq!(
            extract_snapshot_id_filter(&and_pred),
            Some(SnapshotIdFilter::Range {
                min: Some(2),
                max: Some(5),
            })
        );

        // AND: contradictory range -> Empty
        let empty_and = Predicate::And(vec![
            snap_leaf(PredicateOperator::Gt, vec![Datum::Long(10)]),
            snap_leaf(PredicateOperator::Lt, vec![Datum::Long(5)]),
        ]);
        assert_eq!(
            extract_snapshot_id_filter(&empty_and),
            Some(SnapshotIdFilter::Empty)
        );

        // OR: exact + exact -> union
        let or_exact = Predicate::Or(vec![
            snap_leaf(PredicateOperator::Eq, vec![Datum::Long(2)]),
            snap_leaf(PredicateOperator::Eq, vec![Datum::Long(7)]),
        ]);
        assert_eq!(
            extract_snapshot_id_filter(&or_exact),
            Some(SnapshotIdFilter::Exact(BTreeSet::from([2, 7])))
        );

        // OR with unconstrained branch -> None (must scan all)
        let or_unconstrained = Predicate::Or(vec![
            snap_leaf(PredicateOperator::Eq, vec![Datum::Long(2)]),
            other_leaf(),
        ]);
        assert_eq!(extract_snapshot_id_filter(&or_unconstrained), None);
    }

    async fn table_with_snapshots(table_name: &str, ids: &[i64], corrupt_ids: &[i64]) -> Table {
        let file_io = crate::io::FileIO::from_path("memory:///")
            .unwrap()
            .build()
            .unwrap();
        let location = format!("memory:///{table_name}");
        let schema = PaimonSchema::builder()
            .column("id", PaimonDataType::Int(IntType::new()))
            .build()
            .unwrap();
        let schema = TableSchema::new(0, &schema);
        file_io
            .new_output(&format!("{location}/schema/schema-0"))
            .unwrap()
            .write(serde_json::to_vec(&schema).unwrap().into())
            .await
            .unwrap();
        let table = Table::from_resolved_schema(
            file_io.clone(),
            crate::catalog::Identifier::new("default", table_name),
            location,
            schema,
            "main",
        )
        .unwrap();
        let sm = table.snapshot_manager();
        for &id in ids {
            let snap = Snapshot::builder()
                .version(3)
                .id(id)
                .schema_id(0)
                .base_manifest_list(format!("manifest-list-base-{id}"))
                .delta_manifest_list(format!("manifest-list-delta-{id}"))
                .commit_user("test-user".to_string())
                .commit_identifier(id)
                .commit_kind(crate::spec::CommitKind::APPEND)
                .time_millis(1_700_000_000_000 + (id as u64) * 1000)
                .build();
            sm.commit_snapshot(&snap).await.unwrap();
        }
        for &id in corrupt_ids {
            file_io
                .new_output(&sm.snapshot_path(id))
                .unwrap()
                .write(bytes::Bytes::from_static(b"corrupt-json"))
                .await
                .unwrap();
        }
        table
    }

    fn batch_snapshot_ids(batch: &RecordBatch) -> Vec<i64> {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        (0..col.len()).map(|i| col.value(i)).collect()
    }

    #[tokio::test]
    async fn snapshots_preserve_operation_and_writer_version() -> Result<()> {
        use crate::spec::PredicateBuilder;
        use arrow_array::cast::AsArray;

        let table = table_with_snapshots("snapshot_operation", &[1], &[]).await;
        let snapshot = Snapshot::builder()
            .version(3)
            .id(2)
            .schema_id(0)
            .base_manifest_list("manifest-list-base-2".into())
            .delta_manifest_list("manifest-list-delta-2".into())
            .commit_user("test-user".into())
            .commit_identifier(2)
            .commit_kind(crate::spec::CommitKind::APPEND)
            .time_millis(1_700_000_002_000)
            .operation(Some("WRITE".into()))
            .writer_version(Some("java-2.1.0".into()))
            .build();
        table.snapshot_manager().commit_snapshot(&snapshot).await?;

        let mut read = table.new_system_read("snapshots")?;
        let fields = read.read_type();
        assert_eq!((fields[14].id(), fields[14].name()), (14, "operation"));
        assert_eq!((fields[15].id(), fields[15].name()), (15, "writer_version"));
        assert!(read.schema().field(14).is_nullable());
        read.with_projection(&["writer_version", "operation", "commit_kind"])?;
        let batch = read.read().await?;
        assert_eq!(
            batch.column(0).as_string::<i32>(),
            &StringArray::from(vec![None, Some("java-2.1.0")])
        );
        assert_eq!(
            batch.column(1).as_string::<i32>(),
            &StringArray::from(vec![None, Some("WRITE")])
        );
        assert_eq!(batch.column(2).as_string::<i32>().value(1), "APPEND");

        let predicates = PredicateBuilder::new(read.full_row_type().fields());
        read.with_projection(&["snapshot_id"])?;
        read.with_filter(predicates.equal("operation", Datum::String("WRITE".into()))?)?;
        assert_eq!(batch_snapshot_ids(&read.read().await?), vec![2]);
        Ok(())
    }

    #[tokio::test]
    async fn snapshots_system_table_pushes_down_snapshot_id_predicates() {
        // Snapshot 1 and 5 are intentionally corrupt: if predicate pushdown did
        // not prune them before reading, reading those files would fail.
        let table = table_with_snapshots("snapshots_pushdown", &[2, 3, 4], &[1, 5]).await;

        // Eq pushdown: reads only snapshot 3 (no list_all_ids, never touches 1 or 5)
        let mut read = table.new_system_read("snapshots").unwrap();
        read.with_filter(snap_leaf(PredicateOperator::Eq, vec![Datum::Long(3)]))
            .unwrap();
        assert_eq!(batch_snapshot_ids(&read.read().await.unwrap()), vec![3]);

        // In pushdown including non-existent snapshot id 99
        let mut read = table.new_system_read("snapshots").unwrap();
        read.with_filter(snap_leaf(
            PredicateOperator::In,
            vec![Datum::Long(4), Datum::Long(2), Datum::Long(99)],
        ))
        .unwrap();
        assert_eq!(batch_snapshot_ids(&read.read().await.unwrap()), vec![2, 4]);

        // Range pushdown (BETWEEN 2 AND 4): skips corrupt 1 and 5
        let mut read = table.new_system_read("snapshots").unwrap();
        read.with_filter(snap_leaf(
            PredicateOperator::Between,
            vec![Datum::Long(2), Datum::Long(4)],
        ))
        .unwrap();
        assert_eq!(
            batch_snapshot_ids(&read.read().await.unwrap()),
            vec![2, 3, 4]
        );

        // Compound AND pushdown (snapshot_id >= 3 AND snapshot_id < 5)
        let mut read = table.new_system_read("snapshots").unwrap();
        read.with_filter(Predicate::And(vec![
            snap_leaf(PredicateOperator::GtEq, vec![Datum::Long(3)]),
            snap_leaf(PredicateOperator::Lt, vec![Datum::Long(5)]),
        ]))
        .unwrap();
        assert_eq!(batch_snapshot_ids(&read.read().await.unwrap()), vec![3, 4]);

        // Contradictory predicate -> Empty (0 I/O, skips corrupt 1 and 5)
        let mut read = table.new_system_read("snapshots").unwrap();
        read.with_filter(Predicate::And(vec![
            snap_leaf(PredicateOperator::Gt, vec![Datum::Long(4)]),
            snap_leaf(PredicateOperator::Lt, vec![Datum::Long(2)]),
        ]))
        .unwrap();
        assert!(batch_snapshot_ids(&read.read().await.unwrap()).is_empty());
    }
}
