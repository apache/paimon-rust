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
use crate::btree::BTreeIndexMeta;
use crate::spec::BigIntType;

async fn with_deletions(partitioned: bool) -> (Table, Vec<CommitMessage>) {
    let table = table(partitioned, false).copy_with_options(HashMap::from([(
        "deletion-vectors.enabled".into(),
        "true".into(),
    )]));
    append(
        &table,
        vec![1, 2, 3],
        vec![Some("a"), Some("b"), Some("c")],
        vec![Some(10); 3],
    )
    .await;
    let messages = table
        .new_write_builder()
        .new_update()
        .unwrap()
        .delete_by_row_id(vec![1])
        .await
        .unwrap();
    table
        .new_write_builder()
        .new_commit()
        .commit(messages.clone())
        .await
        .unwrap();
    (table, messages)
}

#[tokio::test]
async fn sparse_runs_cannot_hide_restored_rows() {
    for kind in ["btree", "bitmap"] {
        for timing in ["before", "together", "after"] {
            let (table, mut drop_dv) = with_deletions(false).await;
            let commit = table.new_write_builder().new_commit();
            let mut sparse = rotated_index_messages(&table, kind).await;
            sparse.remove(1);
            for message in &mut drop_dv {
                message.deleted_index_files = std::mem::take(&mut message.new_index_files);
                message.check_from_snapshot = None;
            }
            let b = PredicateBuilder::new(table.schema().fields())
                .equal("name", Datum::String("b".into()))
                .unwrap();
            if timing == "after" {
                commit.commit(sparse).await.unwrap();
                let unmasked = table.copy_with_options(HashMap::from([(
                    "deletion-vectors.enabled".into(),
                    "false".into(),
                )]));
                assert_eq!(read_ids(&unmasked, b.clone()).await, vec![2]);
                // An exact lookup cannot read uncovered rows to compensate for
                // disabled deletion vectors.
                assert!(table
                    .new_read_builder()
                    .new_indexed_lookup("name")
                    .await
                    .is_ok());
                assert!(unmasked
                    .new_read_builder()
                    .new_indexed_lookup("name")
                    .await
                    .is_err());
                commit.commit(drop_dv).await.unwrap();
            } else {
                if timing == "before" {
                    commit.commit(drop_dv).await.unwrap();
                } else {
                    sparse.extend(drop_dv);
                }
                let snapshot = table
                    .snapshot_manager()
                    .get_latest_snapshot_id()
                    .await
                    .unwrap();
                let error = commit.commit(sparse).await.unwrap_err();
                assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
                assert!(error.to_string().contains("was restored"), "{error}");
                assert_eq!(
                    table
                        .snapshot_manager()
                        .get_latest_snapshot_id()
                        .await
                        .unwrap(),
                    snapshot
                );
                if timing == "together" {
                    assert!(read_ids(&table, b).await.is_empty());
                    continue;
                }
            }
            assert_eq!(read_ids(&table, b).await, vec![2]);
        }
    }
}

#[tokio::test]
async fn sparse_coverage_tracks_the_readers_anchor_across_dv_replacements() {
    let (table, mut original) = with_deletions(false).await;
    let commit = table.new_write_builder().new_commit();
    let updates = update_name(&table, "a").await;
    let updated_file = updates[0].new_files[0].file_name.clone();
    commit.commit(updates).await.unwrap();

    // The same empty partition can be encoded differently by Java and Rust.
    let mut replacement = original.remove(0);
    replacement.check_from_snapshot = None;
    replacement.deleted_index_files = replacement.new_index_files.clone();
    replacement.partition.clear();
    commit.commit(vec![replacement.clone()]).await.unwrap();
    let b = PredicateBuilder::new(table.schema().fields())
        .equal("name", Datum::String("b".into()))
        .unwrap();
    assert!(read_ids(&table, b.clone()).await.is_empty());
    let mut sparse = rotated_index_messages(&table, "btree").await;
    sparse.remove(1);
    commit.commit(sparse).await.unwrap();

    // The same bytes applied to a non-anchor column file no longer mask row 1.
    let vectors = replacement.new_index_files[0]
        .deletion_vectors_ranges
        .as_mut()
        .unwrap();
    let (_, vector) = vectors.pop().unwrap();
    vectors.insert(updated_file, vector);
    commit.commit(vec![replacement]).await.unwrap();
    assert_eq!(read_ids(&table, b).await, vec![2]);
}

#[tokio::test]
async fn growing_deletions_keep_sparse_runs_usable_without_the_build_snapshot() {
    let (table, _) = with_deletions(false).await;
    let commit = table.new_write_builder().new_commit();
    let mut sparse = rotated_index_messages(&table, "bitmap").await;
    sparse.remove(1);
    commit.commit(sparse).await.unwrap();
    table.snapshot_manager().delete_snapshot(2).await.unwrap();
    let delete = table.new_write_builder().new_update().unwrap();
    commit
        .commit(delete.delete_by_row_id(vec![0]).await.unwrap())
        .await
        .unwrap();
    let manager = table.snapshot_manager();
    let snapshot = manager.get_latest_snapshot().await.unwrap().unwrap();
    let entries = crate::spec::IndexManifest::read(
        table.file_io(),
        &manager.manifest_path(snapshot.index_manifest().unwrap()),
    )
    .await
    .unwrap();
    assert_eq!(
        entries
            .iter()
            .filter(|entry| entry.index_file.index_type == "bitmap")
            .count(),
        2
    );
    let c = PredicateBuilder::new(table.schema().fields())
        .equal("name", Datum::String("c".into()))
        .unwrap();
    assert_eq!(read_ids(&table, c).await, vec![3]);
}

#[tokio::test]
async fn sparse_run_ignores_unrelated_partition_vectors() {
    let (table, first) = with_deletions(true).await;
    append(
        &table,
        vec![4, 5],
        vec![Some("d"), Some("e")],
        vec![Some(20); 2],
    )
    .await;
    let other = table
        .new_write_builder()
        .new_update()
        .unwrap()
        .delete_by_row_id(vec![3])
        .await
        .unwrap();
    assert_ne!(first[0].partition, other[0].partition);
    let path = crate::table::deletion_vector_index::file_path(
        &table,
        &other[0].partition,
        other[0].bucket,
        &other[0].new_index_files[0],
    )
    .unwrap();
    let commit = table.new_write_builder().new_commit();
    commit.commit(other).await.unwrap();
    table.file_io().delete_file(&path).await.unwrap();
    let mut sparse = rotated_index_messages(&table, "btree").await;
    sparse.remove(1);
    for message in &mut sparse {
        message.partition.clone_from(&first[0].partition);
        message.bucket = first[0].bucket;
    }
    commit.commit(sparse).await.unwrap();
}

#[tokio::test]
async fn int_postings_can_be_published_after_schema_widens_to_bigint() {
    for sparse in [false, true] {
        let (table, _) = with_deletions(false).await;
        let mut messages = sorted_messages_for_field(
            &table,
            "btree",
            0,
            &[
                &[Some(1i32.to_le_bytes())],
                &[Some(2i32.to_le_bytes())],
                &[Some(3i32.to_le_bytes())],
            ],
        )
        .await;
        if sparse {
            messages.remove(1);
        }
        let schema = Schema::builder()
            .column("id", DataType::BigInt(BigIntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .column("pt", DataType::Int(IntType::new()))
            .options(table.schema().options().clone())
            .build()
            .unwrap();
        let evolved = table
            .copy_with_resolved_schema(TableSchema::new(1, &schema), table.branch())
            .unwrap();
        evolved
            .new_write_builder()
            .new_commit()
            .commit(messages)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn null_flag_must_match_physical_postings() {
    for kind in ["btree", "bitmap"] {
        for first in [None, Some("")] {
            let table = table(false, false);
            append(
                &table,
                vec![1, 2, 3],
                vec![first, Some("a"), Some("b")],
                vec![None; 3],
            )
            .await;
            let mut messages =
                sorted_index_messages(&table, kind, &[&[first, Some("a")], &[Some("b")]]).await;
            let meta = messages[0].new_index_files[0]
                .global_index_meta
                .as_mut()
                .unwrap();
            let mut bounds =
                BTreeIndexMeta::deserialize(meta.index_meta.as_ref().unwrap()).unwrap();
            bounds.has_nulls = !bounds.has_nulls;
            meta.index_meta = Some(bounds.serialize());
            let error = table
                .new_write_builder()
                .new_commit()
                .commit(messages)
                .await
                .unwrap_err();
            assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
        }
    }
}

#[tokio::test]
async fn legacy_java_file_for_later_append_requires_physical_coverage() {
    let table = table(false, false);
    append(&table, vec![1], vec![Some("a")], vec![None]).await;
    append(&table, vec![2, 3], vec![None, None], vec![None; 2]).await;
    let commit = table.new_write_builder().new_commit();
    for count in [1, 2] {
        let mut messages = sorted_index_messages(&table, "btree", &[&vec![None; count]]).await;
        let file = &mut messages[0].new_index_files[0];
        file.row_count = 2;
        let meta = file.global_index_meta.as_mut().unwrap();
        meta.row_range_start = 1;
        meta.row_range_end = 2;
        meta.index_meta = Some(vec![0, 0, 0, 0, 0, 0, 0, 0, 1]);
        meta.source_meta = None;
        if count == 1 {
            assert!(matches!(
                commit.commit(messages).await,
                Err(Error::DataInvalid { .. })
            ));
        } else {
            commit.commit(messages).await.unwrap();
        }
    }
    let nulls = PredicateBuilder::new(table.schema().fields())
        .is_null("name")
        .unwrap();
    assert_eq!(read_ids(&table, nulls).await, vec![2, 3]);
}

#[tokio::test]
async fn legacy_java_bounds_without_source_recheck_column_changes() {
    for stale in [false, true] {
        let table = table(false, false);
        append(&table, vec![1, 2], vec![None, Some("")], vec![None; 2]).await;
        let mut messages = sorted_index_messages(&table, "btree", &[&[None, Some("")]]).await;
        let meta = messages[0].new_index_files[0]
            .global_index_meta
            .as_mut()
            .unwrap();
        meta.index_meta = Some(vec![0, 0, 0, 0, 0, 0, 0, 0, 1]);
        meta.source_meta = None;
        let commit = table.new_write_builder().new_commit();
        if stale {
            commit
                .commit(update_name(&table, "changed").await)
                .await
                .unwrap();
            let mut other = CommitMessage::new(messages[0].partition.clone(), 0, vec![]);
            other.check_from_snapshot = Some(2);
            let error = commit.commit(messages.clone()).await.unwrap_err();
            assert!(matches!(error, Error::CommitConflict { .. }), "{error}");
            assert!(
                error.to_string().contains("indexed values changed"),
                "{error}"
            );

            let error = commit
                .commit(vec![messages[0].clone(), other])
                .await
                .unwrap_err();
            assert!(matches!(error, Error::DataInvalid { .. }), "{error}");
            assert!(
                error
                    .to_string()
                    .contains("missing its check-from snapshot"),
                "{error}"
            );
            messages[0].check_from_snapshot = Some(1);
        }
        let message = CommitMessage::deserialize(14, &messages[0].serialize().unwrap()).unwrap();
        let result = commit.commit(vec![message]).await;
        if stale {
            let error = result.unwrap_err();
            assert!(matches!(error, Error::CommitConflict { .. }), "{error}");
            assert!(
                error.to_string().contains("indexed values changed"),
                "{error}"
            );
        } else {
            result.unwrap();
            let predicates = PredicateBuilder::new(table.schema().fields());
            assert_eq!(
                read_ids(&table, predicates.is_null("name").unwrap()).await,
                vec![1]
            );
            assert_eq!(
                read_ids(
                    &table,
                    predicates
                        .equal("name", Datum::String(String::new()))
                        .unwrap()
                )
                .await,
                vec![2]
            );
        }
    }
}
