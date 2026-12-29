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

use super::audit_read::batches;
use super::*;
use crate::diff_read::*;
use arrow_array::Int8Array;

fn diff_table() -> Table {
    let path = "memory:/ffi_diff";
    let io = memory_file_io();
    setup_table_dirs(&io, path);
    let schema = Schema::builder()
        .column("pt", DataType::VarChar(VarCharType::string_type()))
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .primary_key(["pt", "id"])
        .partition_keys(["pt"])
        .option("bucket", "1")
        .option("write-only", "true")
        .option("table-read.sequence-number.enabled", "true")
        .build()
        .unwrap();
    let table = Table::new(
        io,
        Identifier::new("default", "diff"),
        path.into(),
        TableSchema::new(0, &schema),
        None,
    );
    let first =
        make_partitioned_write_batch(vec!["a"; 3], vec![1, 2, 3], vec!["old", "gone", "same"]);
    write_data_rust(&table, &[first]);

    let changes = make_partitioned_write_batch(
        vec!["a", "a", "b"],
        vec![1, 2, 4],
        vec!["new", "gone", "added"],
    );
    let mut fields = changes.schema().fields().to_vec();
    fields.push(Arc::new(ArrowField::new(
        "_VALUE_KIND",
        ArrowDataType::Int8,
        false,
    )));
    let mut columns = changes.columns().to_vec();
    columns.push(Arc::new(Int8Array::from(vec![2, 3, 0])));
    let second = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap();
    write_data_rust(&table, &[second]);
    table
}

#[test]
fn diff_executes_independent_pairs_after_releasing_transport_and_handles() {
    unsafe {
        let table = diff_table();
        let handle = wrap_table(table.clone());
        let plan = paimon_table_plan_diff(handle, 1, 2);
        assert!(plan.error.is_null(), "{}", error_message(plan.error));
        assert_eq!(paimon_diff_plan_num_pairs(plan.plan), 2);
        let builder = paimon_table_new_read_builder(handle).read_builder;
        let projection = [c"id".as_ptr(), c"name".as_ptr(), ptr::null()];
        assert!(paimon_read_builder_with_projection(builder, projection.as_ptr()).is_null());
        let read = paimon_read_builder_new_read(builder).read;
        let mut ordinary = Vec::new();
        let mut audit = Vec::new();
        let mut exported = Vec::new();
        for index in 0..2 {
            let pair = paimon_diff_plan_export_pair(plan.plan, index);
            assert!(pair.error.is_null());
            exported.push(pair);
            let result = paimon_table_read_to_diff_arrow(read, plan.plan, index, 1);
            assert!(result.error.is_null());
            ordinary.push(result.reader);
        }
        paimon_diff_plan_free(plan.plan);
        // A later commit to an assigned partition must not affect either endpoint.
        write_data_rust(
            &table,
            &[make_partitioned_write_batch(
                vec!["a"],
                vec![1],
                vec!["later"],
            )],
        );
        for pair in exported {
            let imported = paimon_diff_plan_from_pair(
                pair.before.data,
                pair.before.len,
                pair.after.data,
                pair.after.len,
            );
            assert!(
                imported.error.is_null(),
                "{}",
                error_message(imported.error)
            );
            assert_eq!(paimon_diff_plan_num_pairs(imported.plan), 1);
            paimon_bytes_array_free(pair.before);
            paimon_bytes_array_free(pair.after);
            let result =
                paimon_table_read_to_diff_audit_log_arrow(read, imported.plan, 0, usize::MAX);
            assert!(result.error.is_null());
            paimon_diff_plan_free(imported.plan);
            audit.push(result.reader);
        }
        paimon_table_read_free(read);
        paimon_read_builder_free(builder);
        unwrap_table(handle);
        let mut rows = Vec::new();
        for reader in ordinary {
            rows.extend(collect_rows(reader));
            paimon_record_batch_reader_free(reader);
        }
        rows.sort();
        assert_eq!(rows, [(1, "new".into()), (4, "added".into())]);

        let mut events = Vec::new();
        for reader in audit {
            for batch in batches(reader) {
                assert_eq!(batch.schema().field(0).name(), "rowkind");
                assert_eq!(batch.schema().field(1).name(), "_SEQUENCE_NUMBER");
                let kinds = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let ids = batch
                    .column(2)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let names = batch
                    .column(3)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    events.push((
                        ids.value(i),
                        kinds.value(i).to_owned(),
                        names.value(i).to_owned(),
                    ));
                }
            }
        }
        events.sort();
        assert_eq!(
            events,
            [
                (1, "+U".into(), "new".into()),
                (1, "-U".into(), "old".into()),
                (2, "-D".into(), "gone".into()),
                (4, "+I".into(), "added".into())
            ]
        );
    }
}

#[test]
fn diff_handles_empty_ranges_and_removed_buckets_with_system_only_projection() {
    unsafe {
        let handle = wrap_table(diff_table());
        let builder = paimon_table_new_read_builder(handle).read_builder;
        assert!(paimon_read_builder_with_projection(builder, [ptr::null()].as_ptr()).is_null());
        let read = paimon_read_builder_new_read(builder).read;
        let empty = paimon_table_plan_diff(handle, 2, 2);
        assert!(empty.error.is_null());
        assert_eq!(paimon_diff_plan_num_pairs(empty.plan), 0);
        let plan = paimon_table_plan_diff(handle, 1, 2).plan;
        for (p, offset, length) in [(empty.plan, 0, 1), (plan, usize::MAX, 1), (plan, 0, 0)] {
            let result = paimon_table_read_to_diff_arrow(read, p, offset, length);
            assert!(result.error.is_null());
            assert!(batches(result.reader).is_empty());
        }
        paimon_diff_plan_free(empty.plan);
        let cancelled = paimon_table_read_to_diff_audit_log_arrow(read, plan, 0, 1);
        assert!(cancelled.error.is_null());
        paimon_record_batch_reader_free(cancelled.reader);
        let mut removed = 0;
        for index in 0..paimon_diff_plan_num_pairs(plan) {
            let pair = paimon_diff_plan_export_pair(plan, index);
            assert!(pair.error.is_null());
            if pair.before.len != 0 {
                let imported =
                    paimon_diff_plan_from_pair(pair.before.data, pair.before.len, ptr::null(), 0);
                assert!(imported.error.is_null());
                let result = paimon_table_read_to_diff_audit_log_arrow(read, imported.plan, 0, 1);
                assert!(result.error.is_null());
                for batch in batches(result.reader) {
                    assert_eq!(batch.num_columns(), 2);
                    let kinds = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    assert!(kinds.iter().all(|kind| kind == Some("-D")));
                    removed += batch.num_rows();
                }
                paimon_diff_plan_free(imported.plan);
            }
            paimon_bytes_array_free(pair.before);
            paimon_bytes_array_free(pair.after);
        }
        assert_eq!(removed, 3);
        paimon_diff_plan_free(plan);
        paimon_table_read_free(read);
        paimon_read_builder_free(builder);
        unwrap_table(handle);
    }
}

#[test]
fn diff_round_trips_java_split_serializer_frame_with_deletion_vectors() {
    let golden = include_bytes!("../../../../crates/paimon/src/table/goldens/split_v1_data.bin");
    let bytes = paimon_bytes {
        data: golden.as_ptr().cast_mut(),
        len: golden.len(),
    };
    unsafe {
        let imported = paimon_diff_plan_from_pair(ptr::null(), 0, &bytes, 1);
        assert!(imported.error.is_null());
        let pair = paimon_diff_plan_export_pair(imported.plan, 0);
        paimon_diff_plan_free(imported.plan);
        assert!(pair.error.is_null());
        assert_eq!(pair.before.len, 0);
        assert_eq!(pair.after.len, 1);
        let frame = *pair.after.data;
        assert_eq!(std::slice::from_raw_parts(frame.data, frame.len), golden);
        paimon_bytes_array_free(pair.before);
        paimon_bytes_array_free(pair.after);
    }
}

#[test]
fn diff_rejects_invalid_intervals_and_malformed_or_mismatched_pairs() {
    unsafe {
        let table = diff_table();
        let delta = crate::runtime()
            .block_on(
                table
                    .new_read_builder()
                    .new_incremental_scan(paimon::IncrementalScanMode::Delta, 1, 2)
                    .plan(),
            )
            .unwrap();
        let mut frame = delta.data_splits()[0].serialize_split_v1().unwrap();
        let streaming = paimon_bytes {
            data: frame.as_mut_ptr(),
            len: frame.len(),
        };
        let table = wrap_table(table);
        for (start, end) in [(0, 2), (2, 1), (1, 3)] {
            let result = paimon_table_plan_diff(table, start, end);
            assert!(result.plan.is_null());
            assert!(!result.error.is_null());
            paimon_error_free(result.error);
        }
        let plan = paimon_table_plan_diff(table, 1, 2).plan;
        let missing = paimon_diff_plan_export_pair(plan, 2);
        assert!(!missing.error.is_null());
        assert!(missing.before.data.is_null() && missing.after.data.is_null());
        paimon_error_free(missing.error);
        let a = paimon_diff_plan_export_pair(plan, 0);
        let b = paimon_diff_plan_export_pair(plan, 1);
        assert!(a.error.is_null() && b.error.is_null());
        let (a, b) = if a.before.len == 0 { (b, a) } else { (a, b) };
        let indexed =
            include_bytes!("../../../../crates/paimon/src/table/goldens/split_v1_indexed.bin");
        let partial = paimon_bytes {
            data: indexed.as_ptr().cast_mut(),
            len: indexed.len(),
        };
        let mut truncated = *a.before.data;
        truncated.len -= 1;
        for result in [
            paimon_diff_plan_from_pair(ptr::null(), 0, ptr::null(), 0),
            paimon_diff_plan_from_pair(ptr::null(), 1, ptr::null(), 0),
            paimon_diff_plan_from_pair(&paimon_bytes::empty(), 1, ptr::null(), 0),
            paimon_diff_plan_from_pair(&truncated, 1, ptr::null(), 0),
            paimon_diff_plan_from_pair(&partial, 1, ptr::null(), 0),
            paimon_diff_plan_from_pair(&streaming, 1, ptr::null(), 0),
            paimon_diff_plan_from_pair(a.after.data, a.after.len, a.before.data, a.before.len),
            paimon_diff_plan_from_pair(a.before.data, a.before.len, b.after.data, b.after.len),
        ] {
            assert!(result.plan.is_null());
            assert!(!result.error.is_null());
            paimon_error_free(result.error);
        }
        let mixed = [*a.before.data, *a.after.data];
        let result = paimon_diff_plan_from_pair(mixed.as_ptr(), mixed.len(), ptr::null(), 0);
        assert!(result.plan.is_null());
        assert!(!result.error.is_null());
        assert!(error_message(result.error).contains("different snapshots"));
        paimon_error_free(result.error);
        for array in [a.before, a.after, b.before, b.after] {
            paimon_bytes_array_free(array);
        }
        paimon_diff_plan_free(plan);
        unwrap_table(table);
    }
}

#[test]
fn diff_rejects_filtered_reads_for_native_and_imported_pairs() {
    unsafe {
        let table = wrap_table(diff_table());
        let native = paimon_table_plan_diff(table, 1, 2);
        assert!(native.error.is_null());
        let builder = paimon_table_new_read_builder(table).read_builder;
        // Key 1 changes from "old" to "new". Filtering both endpoints would
        // discard its before image and turn the +U into a +I.
        let name = b"new";
        let value = paimon_datum {
            tag: 7,
            str_data: name.as_ptr(),
            str_len: name.len(),
            ..Default::default()
        };
        let predicate = paimon_predicate_equal(table, c"name".as_ptr(), value);
        assert!(predicate.error.is_null());
        assert!(paimon_read_builder_with_filter(builder, predicate.predicate).is_null());
        let read = paimon_read_builder_new_read(builder);
        assert!(read.error.is_null());

        let check = |plan| {
            for result in [
                paimon_table_read_to_diff_audit_log_arrow(read.read, plan, 0, usize::MAX),
                paimon_table_read_to_diff_arrow(read.read, plan, 0, usize::MAX),
            ] {
                assert!(result.reader.is_null());
                assert!(!result.error.is_null());
                assert_eq!((*result.error).code, PaimonErrorCode::Unsupported as i32);
                assert!(error_message(result.error).contains("unfiltered read"));
                paimon_error_free(result.error);
            }
        };
        check(native.plan);
        assert_eq!(paimon_diff_plan_num_pairs(native.plan), 2);
        for index in 0..paimon_diff_plan_num_pairs(native.plan) {
            let pair = paimon_diff_plan_export_pair(native.plan, index);
            assert!(pair.error.is_null());
            let imported = paimon_diff_plan_from_pair(
                pair.before.data,
                pair.before.len,
                pair.after.data,
                pair.after.len,
            );
            assert!(imported.error.is_null());
            check(imported.plan);
            paimon_diff_plan_free(imported.plan);
            paimon_bytes_array_free(pair.before);
            paimon_bytes_array_free(pair.after);
        }
        paimon_table_read_free(read.read);
        paimon_read_builder_free(builder);
        paimon_diff_plan_free(native.plan);
        unwrap_table(table);
    }
}
