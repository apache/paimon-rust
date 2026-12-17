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
use crate::full_text_search::*;

unsafe fn collect_scored_hits(
    result: crate::result::paimon_result_record_batch_reader,
) -> (Vec<i64>, Vec<f32>) {
    assert!(result.error.is_null());
    let mut ids = Vec::new();
    let mut values = Vec::new();
    loop {
        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        if next.batch.array.is_null() {
            break;
        }
        let batch = import_batch(&next.batch);
        paimon_arrow_batch_free(next.batch);
        let column = batch
            .column_by_name("row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let scores = batch
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert!(scores.values().iter().all(|v| v.is_finite()));
        assert_eq!(column.null_count(), 0);
        assert_eq!(scores.null_count(), 0);
        ids.extend_from_slice(column.values());
        values.extend_from_slice(scores.values());
    }
    paimon_record_batch_reader_free(result.reader);
    (ids, values)
}

unsafe fn collect_hits(result: crate::result::paimon_result_record_batch_reader) -> Vec<i64> {
    let (mut ids, _) = collect_scored_hits(result);
    ids.sort_unstable();
    ids
}

#[test]
fn full_text_matches_and_scores_only_pinned_candidates() {
    let path = "memory:/native_full_text_search";
    let io = memory_file_io();
    setup_table_dirs(&io, path);
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .option("bucket", "-1")
        .option("row-tracking.enabled", "true")
        .option("data-evolution.enabled", "true")
        .option("global-index.enabled", "true")
        .option("global-index.row-count-per-shard", "4")
        .option("scalar-index.search-mode", "full")
        .option("full-text-index.search-mode", "fast")
        .build()
        .unwrap();
    let table = Table::new(
        io,
        Identifier::new("default", "documents"),
        path.to_string(),
        TableSchema::new(0, &schema),
        None,
    );
    write_data_rust(
        &table,
        &[make_batch(
            vec![1, 2, 3, 4, 5, 6, 7],
            vec![
                "alpha beta",
                "alpha",
                "gamma",
                "alpha beta",
                "alpine",
                "beta alpha",
                "delta",
            ],
        )],
    );
    let build = || {
        crate::runtime().block_on(async {
            table
                .new_global_index_build_builder()
                .with_index_type("full-text")
                .with_index_column("name")
                .execute()
                .await
                .unwrap();
            table
                .snapshot_manager()
                .get_latest_snapshot_id()
                .await
                .unwrap()
                .unwrap()
        })
    };
    let snapshot = build();
    let expected = crate::runtime().block_on(async {
        table
            .new_full_text_search_builder()
            .with_query("name", r#"{"match":{"query":"alpha"}}"#)
            .with_limit(8)
            .execute()
            .await
            .unwrap()
            .into_row_ids()
            .unwrap()
    });
    write_data_rust(&table, &[make_batch(vec![8], vec!["alpha beta"])]);
    assert!(build() > snapshot);

    unsafe {
        let handle = wrap_table(table);
        let bad = paimon_table_new_full_text_search_builder(handle, 0);
        assert!(bad.builder.is_null() && !bad.error.is_null());
        paimon_error_free(bad.error);
        let missing = paimon_table_new_full_text_search_builder(handle, snapshot + 100);
        assert!(missing.builder.is_null() && !missing.error.is_null());
        paimon_error_free(missing.error);
        let result = paimon_table_new_full_text_search_builder(handle, snapshot);
        assert!(result.error.is_null());
        let b = result.builder;
        let unset = paimon_full_text_search_builder_execute_scored(b);
        assert!(unset.reader.is_null() && !unset.error.is_null());
        paimon_error_free(unset.error);
        let keep = build_predicate_equal(handle, "id", 6);
        let rejected = paimon_full_text_search_builder_with_filter(ptr::null_mut(), keep);
        assert!(!rejected.is_null());
        paimon_error_free(rejected);
        // The failed setter leaves ownership with the caller. Reuse it below.
        paimon_table_free(handle);
        let set_query = |text: &str| {
            let q = CString::new(text).unwrap();
            assert!(
                paimon_full_text_search_builder_with_query(b, c"name".as_ptr(), q.as_ptr())
                    .is_null()
            );
        };
        for error in [
            paimon_full_text_search_builder_with_limit(b, 0),
            paimon_full_text_search_builder_with_query(b, c"name".as_ptr(), ptr::null()),
            paimon_full_text_search_builder_with_filter(b, ptr::null_mut()),
            paimon_full_text_search_builder_with_row_range(b, -1, 0),
            paimon_full_text_search_builder_with_row_range(b, 3, 2),
            paimon_full_text_search_builder_with_include_row_ids(b, ptr::null(), 1),
            paimon_full_text_search_builder_with_include_row_ids(b, [-1].as_ptr(), 1),
        ] {
            assert!(!error.is_null());
            paimon_error_free(error);
        }
        assert!(paimon_full_text_search_builder_with_limit(b, 8).is_null());
        assert!(paimon_full_text_search_builder_with_row_range(b, 0, 7).is_null());
        for (query, expected) in [
            (
                r#"{"match":{"query":"alpha","operator":"or"}}"#,
                vec![0, 1, 3, 5],
            ),
            (
                r#"{"match":{"query":"alpha beta","operator":"and"}}"#,
                vec![0, 3, 5],
            ),
            (
                r#"{"match":{"query":"alpha delta","operator":"or"}}"#,
                vec![0, 1, 3, 5, 6],
            ),
            (r#"{"match_phrase":{"query":"alpha beta"}}"#, vec![0, 3]),
            (r#"{"match":{"query":"omega"}}"#, vec![]),
        ] {
            set_query(query);
            assert_eq!(
                collect_hits(paimon_full_text_search_builder_execute_scored(b)),
                expected
            );
        }
        set_query(r#"{"match":{"query":"alpha"}}"#);
        assert!(paimon_full_text_search_builder_with_row_range(b, 0, i64::MAX).is_null());
        let (actual_ids, actual_scores) =
            collect_scored_hits(paimon_full_text_search_builder_execute_scored(b));
        assert_eq!(
            actual_ids,
            expected
                .row_ids
                .iter()
                .map(|&id| id as i64)
                .collect::<Vec<_>>()
        );
        assert_eq!(actual_scores, expected.scores);
        // A shard-local top-1 without the interval would drop the matching row.
        assert!(paimon_full_text_search_builder_with_limit(b, 1).is_null());
        assert!(paimon_full_text_search_builder_with_row_range(b, 3, 3).is_null());
        assert_eq!(
            collect_hits(paimon_full_text_search_builder_execute_scored(b)),
            [3]
        );
        assert!(paimon_full_text_search_builder_with_limit(b, 8).is_null());
        assert!(paimon_full_text_search_builder_with_row_range(b, 1, 3).is_null());
        assert_eq!(
            collect_hits(paimon_full_text_search_builder_execute_scored(b)),
            [1, 3]
        );
        assert!(paimon_full_text_search_builder_with_include_row_ids(b, ptr::null(), 0).is_null());
        assert!(collect_hits(paimon_full_text_search_builder_execute_scored(b)).is_empty());
        let mut ids = [0_i64, 1, 3, 6];
        assert!(
            paimon_full_text_search_builder_with_include_row_ids(b, ids.as_ptr(), ids.len())
                .is_null()
        );
        ids.fill(6);
        let invalid = paimon_full_text_search_builder_with_include_row_ids(b, [-1].as_ptr(), 1);
        assert!(!invalid.is_null());
        paimon_error_free(invalid);
        assert_eq!(
            collect_hits(paimon_full_text_search_builder_execute_scored(b)),
            [1, 3]
        );
        // Changing the interval preserves the copied allow-list.
        assert!(paimon_full_text_search_builder_with_row_range(b, 3, 7).is_null());
        assert_eq!(
            collect_hits(paimon_full_text_search_builder_execute_scored(b)),
            [3]
        );
        assert!(paimon_full_text_search_builder_with_row_range(b, 0, 7).is_null());
        let ids = [1_i64, 5];
        assert!(
            paimon_full_text_search_builder_with_include_row_ids(b, ids.as_ptr(), ids.len())
                .is_null()
        );
        assert!(paimon_full_text_search_builder_with_limit(b, 1).is_null());
        assert!(paimon_full_text_search_builder_with_filter(b, keep).is_null());
        let result = paimon_full_text_search_builder_execute_scored(b);
        paimon_full_text_search_builder_free(b);
        assert_eq!(collect_hits(result), [5]);
    }
}

#[test]
fn vector_allow_list_intersects_the_range_before_top_k() {
    let table = build_append_vector_table("memory:/full_text_ann_allow_list");
    unsafe {
        let handle = wrap_table(table);
        let b = c_vector_builder(handle, "embedding", &[1.0, 0.0], 1, ptr::null_mut());
        let invalid = paimon_vector_search_builder_with_include_row_ids(b, [-1].as_ptr(), 1);
        assert!(!invalid.is_null());
        paimon_error_free(invalid);
        assert!(paimon_vector_search_builder_with_row_range(b, 0, 4).is_null());
        assert!(paimon_vector_search_builder_with_include_row_ids(b, [3, 5].as_ptr(), 2).is_null());
        assert_eq!(
            collect_hits(paimon_vector_search_builder_execute_scored(b)),
            [3]
        );
        assert!(paimon_vector_search_builder_with_row_range(b, 4, 5).is_null());
        assert_eq!(
            collect_hits(paimon_vector_search_builder_execute_scored(b)),
            [5]
        );
        assert!(paimon_vector_search_builder_with_include_row_ids(b, ptr::null(), 0).is_null());
        assert!(collect_hits(paimon_vector_search_builder_execute_scored(b)).is_empty());
        paimon_vector_search_builder_free(b);
        paimon_table_free(handle);
    }
}
