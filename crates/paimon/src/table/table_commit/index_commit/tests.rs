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
use crate::spec::{
    GlobalIndexMeta, IndexFileMeta, PrimaryKeyIndexSourceFile, PrimaryKeyIndexSourceMeta,
};

fn entry(domain: IndexDomain, name: &str, field: i32, level: i32) -> IndexManifestEntry {
    let source_meta = match domain {
        IndexDomain::GlobalRowIds | IndexDomain::DisjointRanges => None,
        IndexDomain::PrimaryKeyLevel => Some(
            PrimaryKeyIndexSourceMeta::new(
                level,
                vec![PrimaryKeyIndexSourceFile::new(format!("{name}.parquet"), 10).unwrap()],
            )
            .unwrap()
            .serialize()
            .unwrap(),
        ),
    };
    IndexManifestEntry {
        kind: FileKind::Add,
        partition: vec![],
        bucket: 0,
        index_file: IndexFileMeta {
            index_type: "btree".into(),
            file_name: name.into(),
            file_size: 17,
            row_count: 10,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: 9,
                index_field_id: field,
                extra_field_ids: None,
                source_meta,
                index_meta: None,
            }),
        },
        version: 1,
    }
}

#[test]
fn external_basename_must_be_unique_across_live_ranges() {
    let domain = IndexDomain::GlobalRowIds;
    let mut first = entry(domain, "part-0.index", 0, 1);
    first.index_file.external_path = Some("a/part-0.index".into());
    let mut next = first.clone();
    next.index_file.index_type = "BTREE".into();
    next.index_file.external_path = Some("b/part-0.index".into());
    let meta = next.index_file.global_index_meta.as_mut().unwrap();
    meta.row_range_start = 10;
    meta.row_range_end = 19;
    for split in [0, 1] {
        let files = [first.clone(), next.clone()];
        let error =
            TableCommit::merge_index_entries(files[..split].to_vec(), &files[split..], domain)
                .unwrap_err();
        assert!(
            error.to_string().contains("Duplicate global index file"),
            "{error}"
        );
    }
    // Existing entries do not prevent unrelated writes or repairs.
    TableCommit::merge_index_entries(vec![first.clone(), next.clone()], &[], domain).unwrap();
    let mut retired = first.clone();
    retired.kind = FileKind::Delete;
    TableCommit::merge_index_entries(vec![first], &[retired, next], domain).unwrap();
}

#[test]
fn custom_shard_commit_does_not_require_a_registered_factory() {
    let domain = IndexDomain::GlobalRowIds;
    let mut files = ["first.index", "second.index"].map(|name| {
        let mut entry = entry(domain, name, 0, 1);
        entry.index_file.index_type = "external-index".into();
        entry
    });
    assert!(domain.validate_added_global_index_overlap(&files).is_err());
    for entry in &mut files {
        let meta = entry.index_file.global_index_meta.as_mut().unwrap();
        meta.source_meta = Some(DataEvolutionIndexSourceMeta::new(1).unwrap().serialize());
    }
    domain.validate_added_global_index_overlap(&files).unwrap();
    let live = TableCommit::merge_index_entries(vec![], &files, domain).unwrap();
    for entry in &mut files {
        entry.kind = FileKind::Delete;
    }
    assert!(TableCommit::merge_index_entries(live.clone(), &files[..1], domain).is_err());
    assert!(TableCommit::merge_index_entries(live, &files, domain)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn external_scalar_index_cannot_publish_overlapping_files() {
    let table = super::super::auto_index_tests::table(Some(true), false).await;
    let commit = TableCommit::new(table, "external".into());
    let mut message = CommitMessage::new(vec![], 0, vec![]);
    for name in ["first.index", "second.index"] {
        let mut file = entry(IndexDomain::GlobalRowIds, name, 0, 1).index_file;
        file.index_type = "external-index".into();
        file.global_index_meta.as_mut().unwrap().source_meta =
            Some(DataEvolutionIndexSourceMeta::new(1).unwrap().serialize());
        message.new_index_files.push(file);
        if message.new_index_files.len() == 1 {
            commit
                .validate_shard_owners(std::slice::from_ref(&message))
                .await
                .unwrap();
        }
    }
    assert!(commit
        .commit(vec![message])
        .await
        .unwrap_err()
        .to_string()
        .contains("requires ARRAY<FLOAT>"));
}

#[test]
fn disjoint_ranges_reject_sibling_files() {
    let domain = IndexDomain::DisjointRanges;
    let first = entry(domain, "first.index", 0, 1);
    let second = entry(domain, "second.index", 0, 1);
    // Tables without global row IDs do not supply DE index metadata.
    assert!(domain
        .validate_added_global_index_overlap(std::slice::from_ref(&first))
        .unwrap()
        .is_empty());
    assert!(domain
        .validate_added_global_index_overlap(&[first, second])
        .is_err());
}

#[test]
fn exact_replacements_preserve_unrelated_indexes_for_both_layouts() {
    for domain in [IndexDomain::GlobalRowIds, IndexDomain::PrimaryKeyLevel] {
        let old = entry(domain, "old.index", 0, 1);
        let other = entry(domain, "other.index", 1, 1);
        let new = entry(domain, "new.index", 0, 1);
        let mut deleted = old.clone();
        deleted.kind = FileKind::Delete;
        let merged = TableCommit::merge_index_entries(
            vec![old, other.clone()],
            &[deleted, new.clone()],
            domain,
        )
        .unwrap();
        assert_eq!(merged, vec![other, new]);
    }
}

#[test]
fn retirements_check_current_metadata_and_membership_for_both_layouts() {
    for domain in [IndexDomain::GlobalRowIds, IndexDomain::PrimaryKeyLevel] {
        let old = entry(domain, "old.index", 0, 1);
        for mismatch in ["size", "source", "missing"] {
            let mut deleted = old.clone();
            deleted.kind = FileKind::Delete;
            match mismatch {
                "size" => deleted.index_file.file_size += 1,
                "source" => {
                    deleted
                        .index_file
                        .global_index_meta
                        .as_mut()
                        .unwrap()
                        .source_meta = Some(vec![0])
                }
                "missing" => deleted.index_file.file_name = "missing.index".into(),
                _ => unreachable!(),
            }
            let error = TableCommit::merge_index_entries(vec![old.clone()], &[deleted], domain)
                .expect_err("a stale index retirement must fail");
            let expected = if mismatch == "missing" {
                "does not exist"
            } else {
                "metadata does not match"
            };
            assert!(error.to_string().contains(expected), "{mismatch}: {error}");
        }
    }
}

#[test]
fn centroid_scalar_definitions_must_agree_across_disjoint_ranges() {
    use crate::spec::DataEvolutionIndexSourceMeta;
    use crate::table::centroid_index::{BatchRange, Descriptor, Role, ScalarKind};

    let domain = IndexDomain::GlobalRowIds;
    let generation = |start: i64, field: i32, kind: ScalarKind| {
        [Role::Scalar(field, kind), Role::Router(1), Role::Shard(0)].map(|role| {
            let mut entry = entry(domain, &format!("{start}-{role:?}"), 0, 1);
            let file = &mut entry.index_file;
            file.index_type = "diskann".into();
            let router = matches!(role, Role::Router(_));
            file.row_count = if router { 0 } else { 10 };
            let meta = file.global_index_meta.as_mut().unwrap();
            meta.row_range_start = start;
            meta.row_range_end = start + 9;
            meta.extra_field_ids = Some(vec![field]);
            meta.source_meta = Some(
                DataEvolutionIndexSourceMeta::new_with_schema_id(1, 0)
                    .unwrap()
                    .serialize(),
            );
            meta.index_meta = Some(
                Descriptor {
                    role,
                    batch: (!router).then(|| BatchRange::new(0, 10).unwrap()),
                    payload: if router { Some(b"l2") } else { None },
                }
                .encode()
                .unwrap(),
            );
            entry
        })
    };
    let before = generation(0, 2, ScalarKind::FullText).to_vec();
    let same = generation(20, 2, ScalarKind::FullText);
    TableCommit::merge_index_entries(before.clone(), &same, domain).unwrap();
    for mut changed in [
        generation(20, 2, ScalarKind::Bitmap),
        generation(20, 3, ScalarKind::FullText),
    ] {
        for entry in &mut changed {
            entry.partition = crate::spec::EMPTY_SERIALIZED_ROW.to_vec();
        }
        let err = TableCommit::merge_index_entries(before.clone(), &changed, domain).unwrap_err();
        assert!(err
            .to_string()
            .contains("Conflicting centroid scalar fields"));
        let additions = [before.clone(), changed.to_vec()].concat();
        assert!(TableCommit::merge_index_entries(vec![], &additions, domain).is_err());
        for entry in &mut changed {
            entry.partition = vec![1];
        }
        TableCommit::merge_index_entries(before.clone(), &changed, domain).unwrap();
    }
}

#[test]
fn centroid_shards_must_be_retired_with_their_generation() {
    use crate::spec::DataEvolutionIndexSourceMeta;
    use crate::table::centroid_index::{BatchRange, Descriptor, Role};

    let domain = IndexDomain::GlobalRowIds;
    let centroid_entry = |name, row_count, role, payload| {
        let mut entry = entry(domain, name, 0, 1);
        entry.index_file.index_type = "diskann".into();
        entry.index_file.row_count = row_count;
        let meta = entry.index_file.global_index_meta.as_mut().unwrap();
        meta.index_meta = Some(
            Descriptor {
                role,
                batch: matches!(role, Role::Shard(_)).then(|| {
                    BatchRange::new(0, meta.row_range_end - meta.row_range_start + 1).unwrap()
                }),
                payload,
            }
            .encode()
            .unwrap(),
        );
        meta.source_meta = Some(DataEvolutionIndexSourceMeta::new(1).unwrap().serialize());
        entry
    };
    let router = centroid_entry("router.index", 0, Role::Router(2), Some(b"l2"));
    let first = centroid_entry("first.index", 6, Role::Shard(0), None);
    let second = centroid_entry("second.index", 4, Role::Shard(1), None);
    // A disconnected all-null range can reuse a trained routing model.
    IndexDomain::GlobalRowIds
        .validate_added_global_index_overlap(std::slice::from_ref(&router))
        .unwrap();
    IndexDomain::GlobalRowIds
        .validate_added_global_index_overlap(&[router.clone(), first.clone()])
        .unwrap();

    let unrelated = entry(domain, "unrelated.index", 1, 1);
    let generation = [router, first, second];
    let before =
        TableCommit::merge_index_entries(vec![unrelated.clone()], &generation, domain).unwrap();
    let deletions = generation.clone().map(|mut entry| {
        entry.kind = FileKind::Delete;
        entry.partition = crate::spec::EMPTY_SERIALIZED_ROW.to_vec();
        entry
    });
    let error = TableCommit::merge_index_entries(before.clone(), &deletions[1..2], domain)
        .expect_err("retiring one of two populated shards must fail");
    assert!(error.to_string().contains("complete centroid generation"));

    assert_eq!(
        TableCommit::merge_index_entries(before.clone(), &deletions, domain).unwrap(),
        vec![unrelated.clone()]
    );
    let moved = generation.map(|mut entry| {
        let meta = entry.index_file.global_index_meta.as_mut().unwrap();
        meta.row_range_start += 10;
        meta.row_range_end += 10;
        entry
    });
    let updates = [deletions.as_slice(), moved.as_slice()].concat();
    let mut expected = vec![unrelated];
    expected.extend(moved);
    assert_eq!(
        TableCommit::merge_index_entries(before, &updates, domain).unwrap(),
        expected
    );
}

#[test]
fn pk_level_ordinals_can_overlap_while_global_row_id_ranges_cannot() {
    let first = entry(IndexDomain::PrimaryKeyLevel, "level-1.index", 0, 1);
    let second = entry(IndexDomain::PrimaryKeyLevel, "level-2.index", 0, 2);
    let merged = TableCommit::merge_index_entries(
        vec![first.clone()],
        std::slice::from_ref(&second),
        IndexDomain::PrimaryKeyLevel,
    )
    .unwrap();
    assert_eq!(merged, vec![first, second]);
    let first = entry(IndexDomain::GlobalRowIds, "global-1.index", 0, 1);
    let mut second = entry(IndexDomain::GlobalRowIds, "global-2.index", 0, 2);
    let meta = second.index_file.global_index_meta.as_mut().unwrap();
    meta.source_meta = Some(
        crate::spec::DataEvolutionIndexSourceMeta::new(1)
            .unwrap()
            .serialize(),
    );
    meta.index_meta = Some(crate::btree::BTreeIndexMeta::new(None, None, true).serialize());
    for retained in [true, false] {
        let (previous, additions) = if retained {
            (vec![first.clone()], vec![second.clone()])
        } else {
            (vec![], vec![first.clone(), second.clone()])
        };
        let error = IndexDomain::GlobalRowIds
            .validate_added_global_index_overlap(&additions)
            .and_then(|_| {
                TableCommit::merge_index_entries(previous, &additions, IndexDomain::GlobalRowIds)
            })
            .expect_err("global indexes cannot overlap within or across commits");
        assert!(
            error.to_string().contains("overlapping row range"),
            "{error}"
        );
    }
}
