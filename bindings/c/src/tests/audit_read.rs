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
use crate::audit_read::*;
use arrow_array::{Int64Array, Int8Array};

fn pk_table(sequence: bool, producer: &str) -> Table {
    let path = format!("memory:/ffi_audit_{sequence}");
    let io = memory_file_io();
    setup_table_dirs(&io, &path);
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .primary_key(["id"])
        .option("bucket", "1")
        .option("changelog-producer", producer)
        .option("write-only", "true")
        .option("table-read.sequence-number.enabled", sequence.to_string())
        .build()
        .unwrap();
    Table::new(
        io,
        Identifier::new("default", "audit"),
        path,
        TableSchema::new(0, &schema),
        None,
    )
}

fn with_kinds(batch: RecordBatch, kinds: Vec<i8>) -> RecordBatch {
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(ArrowField::new(
        "_VALUE_KIND",
        ArrowDataType::Int8,
        false,
    )));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(Int8Array::from(kinds)));
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).unwrap()
}

fn audit_table(sequence: bool) -> Table {
    let table = pk_table(sequence, "none");
    write_data_rust(&table, &[make_batch(vec![1, 2], vec!["old", "keep"])]);
    let batch = make_batch(vec![1, 3], vec!["deleted", "added"]);
    write_data_rust(&table, &[with_kinds(batch, vec![3, 0])]);
    table
}

pub(super) unsafe fn batches(reader: *mut paimon_record_batch_reader) -> Vec<RecordBatch> {
    let mut output = Vec::new();
    loop {
        let next = paimon_record_batch_reader_next(reader);
        assert!(next.error.is_null());
        if next.batch.array.is_null() {
            break;
        }
        let array = ptr::replace(
            next.batch.array.cast::<FFI_ArrowArray>(),
            FFI_ArrowArray::empty(),
        );
        let schema = ptr::replace(
            next.batch.schema.cast::<FFI_ArrowSchema>(),
            FFI_ArrowSchema::empty(),
        );
        let data = arrow_array::ffi::from_ffi(array, &schema).unwrap();
        paimon_arrow_batch_free(next.batch);
        output.push(RecordBatch::from(StructArray::from(data)));
    }
    paimon_record_batch_reader_free(reader);
    output
}

#[test]
fn current_audit_retains_deletes_and_owns_its_stream_and_schema() {
    for sequence in [false, true] {
        unsafe {
            let table = wrap_table(audit_table(sequence));
            assert_eq!(
                read_rows_ffi(table),
                vec![(2, "keep".into()), (3, "added".into())]
            );
            let mut schema = FFI_ArrowSchema::empty();
            assert!(paimon_table_export_audit_arrow_schema(
                table,
                (&mut schema as *mut FFI_ArrowSchema).cast()
            )
            .is_null());
            let duplicate = paimon_table_export_audit_arrow_schema(
                table,
                (&mut schema as *mut FFI_ArrowSchema).cast(),
            );
            assert!(!duplicate.is_null());
            paimon_error_free(duplicate);
            let builder = paimon_table_new_read_builder(table);
            assert!(builder.error.is_null());
            // A read limit must not prune away the winning tombstone's merge group.
            assert!(paimon_read_builder_with_limit(builder.read_builder, 1).is_null());
            let plan = paimon_read_builder_plan_audit(builder.read_builder);
            assert!(plan.error.is_null());
            let read = paimon_read_builder_new_read(builder.read_builder);
            assert!(read.error.is_null());
            let stream = paimon_table_read_to_audit_log_arrow(read.read, plan.plan, 0, usize::MAX);
            assert!(stream.error.is_null());
            paimon_table_read_free(read.read);
            paimon_plan_free(plan.plan);
            paimon_read_builder_free(builder.read_builder);
            unwrap_table(table);

            let expected_schema = ArrowSchema::try_from(&schema).unwrap();
            let output = batches(stream.reader);
            let mut rows = Vec::new();
            for batch in output {
                assert_eq!(batch.schema().as_ref(), &expected_schema);
                let kinds = batch
                    .column_by_name("rowkind")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let names = batch
                    .column_by_name("name")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                if sequence {
                    let seq = batch
                        .column_by_name("_SEQUENCE_NUMBER")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    assert_eq!(seq.null_count(), 0);
                }
                for row in 0..batch.num_rows() {
                    rows.push((
                        ids.value(row),
                        kinds.value(row).to_string(),
                        names.value(row).to_string(),
                    ));
                }
            }
            rows.sort();
            assert_eq!(
                rows,
                vec![
                    (1, "-D".into(), "deleted".into()),
                    (2, "+I".into(), "keep".into()),
                    (3, "+I".into(), "added".into())
                ]
            );
        }
    }
}

#[test]
fn ordinary_and_audit_reads_preserve_variant_nulls() {
    use arrow_array::BinaryArray;
    use paimon::spec::VariantType;
    use paimon::variant::GenericVariant;

    let path = "memory:/audit_variant_nulls";
    let io = memory_file_io();
    setup_table_dirs(&io, path);
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("v", DataType::Variant(VariantType::new()))
        .option("file.format", "parquet")
        .option("row-tracking.enabled", "true")
        .build()
        .unwrap();
    let table = Table::new(
        io,
        Identifier::new("default", "audit_variant_nulls"),
        path.into(),
        TableSchema::new(0, &schema),
        None,
    );
    let encoded = GenericVariant::parse_json("null").unwrap();
    let batch = RecordBatch::try_new(
        paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
        vec![
            Arc::new(Int32Array::from(vec![0, 1])),
            Arc::new(legacy_and_encoded_variant_nulls(&encoded)),
        ],
    )
    .unwrap();
    write_data_rust(&table, &[batch]);

    unsafe {
        let table = wrap_table(table);
        let builder = paimon_table_new_read_builder(table);
        assert!(builder.error.is_null());
        let v = CString::new("v").unwrap();
        let id = CString::new("id").unwrap();
        let columns = [v.as_ptr(), id.as_ptr(), ptr::null()];
        assert!(
            paimon_read_builder_with_projection(builder.read_builder, columns.as_ptr()).is_null()
        );
        let plan = paimon_read_builder_plan_audit(builder.read_builder);
        let read = paimon_read_builder_new_read(builder.read_builder);
        assert!(plan.error.is_null() && read.error.is_null());
        for audit in [false, true] {
            let stream = if audit {
                paimon_table_read_to_audit_log_arrow(read.read, plan.plan, 0, usize::MAX)
            } else {
                paimon_table_read_to_arrow(read.read, plan.plan, 0, usize::MAX)
            };
            assert!(stream.error.is_null());
            let names: &[&str] = if audit {
                &["rowkind", "v", "id"]
            } else {
                &["v", "id"]
            };
            let mut rows = Vec::new();
            for batch in batches(stream.reader) {
                assert_eq!(
                    batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.name().as_str())
                        .collect::<Vec<_>>(),
                    names
                );
                let variants = batch
                    .column_by_name("v")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap();
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                for (row, id) in ids.values().iter().copied().enumerate() {
                    rows.push((id, variants.is_valid(row)));
                    if id == 1 {
                        for (i, expected) in [encoded.value(), encoded.metadata()]
                            .into_iter()
                            .enumerate()
                        {
                            assert_eq!(
                                variants
                                    .column(i)
                                    .as_any()
                                    .downcast_ref::<BinaryArray>()
                                    .unwrap()
                                    .value(row),
                                expected
                            );
                        }
                    }
                }
            }
            rows.sort_unstable();
            assert_eq!(rows, [(0, false), (1, true)]);
        }
        paimon_table_read_free(read.read);
        paimon_plan_free(plan.plan);
        paimon_read_builder_free(builder.read_builder);
        unwrap_table(table);
    }
}

#[test]
fn current_audit_executes_imported_splits_and_system_only_projection() {
    unsafe {
        let table = wrap_table(audit_table(false));
        let builder = paimon_table_new_read_builder(table).read_builder;
        let plan = paimon_read_builder_plan_audit(builder);
        assert!(plan.error.is_null());
        let core_plan = &*((*plan.plan).inner as *const paimon::Plan);
        assert_eq!(core_plan.splits().len(), 1);
        let encoded = core_plan.splits()[0].serialize().unwrap();
        let imported = paimon_plan_from_split_bytes(encoded.as_ptr(), encoded.len());
        assert!(imported.error.is_null());
        drop(encoded);
        let empty_projection = [ptr::null()];
        assert!(paimon_read_builder_with_projection(builder, empty_projection.as_ptr()).is_null());
        let read = paimon_read_builder_new_read(builder).read;
        for (offset, length) in [(0, 0), (usize::MAX, usize::MAX)] {
            let result = paimon_table_read_to_audit_log_arrow(read, imported.plan, offset, length);
            assert!(result.error.is_null());
            assert!(batches(result.reader).is_empty());
        }
        let result = paimon_table_read_to_audit_log_arrow(read, imported.plan, 0, 1);
        assert!(result.error.is_null());
        let output = batches(result.reader);
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert!(output
            .iter()
            .all(|batch| batch.num_columns() == 1 && batch.schema().field(0).name() == "rowkind"));
        paimon_table_read_free(read);
        paimon_plan_free(imported.plan);
        paimon_plan_free(plan.plan);
        paimon_read_builder_free(builder);
        unwrap_table(table);
    }
}

#[test]
fn current_audit_applies_value_filters_after_merge_and_resolves_projection_case() {
    unsafe {
        let table = wrap_table(audit_table(false));
        for (name, expected_count) in [("old", 0), ("deleted", 1)] {
            let builder = paimon_table_new_read_builder(table).read_builder;
            assert!(paimon_read_builder_with_case_sensitive(builder, false).is_null());
            let column = CString::new("NAME").unwrap();
            let projection = [column.as_ptr(), ptr::null()];
            assert!(paimon_read_builder_with_projection(builder, projection.as_ptr()).is_null());
            let filter_column = CString::new("name").unwrap();
            let datum = paimon_datum {
                tag: 7,
                int_val: 0,
                double_val: 0.0,
                str_data: name.as_ptr(),
                str_len: name.len(),
                int_val2: 0,
                uint_val: 0,
                uint_val2: 0,
            };
            let predicate = paimon_predicate_equal(table, filter_column.as_ptr(), datum);
            assert!(predicate.error.is_null());
            assert!(paimon_read_builder_with_filter(builder, predicate.predicate).is_null());
            let plan = paimon_read_builder_plan_audit(builder);
            assert!(plan.error.is_null());
            let read = paimon_read_builder_new_read(builder);
            assert!(read.error.is_null());
            let stream = paimon_table_read_to_audit_log_arrow(read.read, plan.plan, 0, usize::MAX);
            assert!(stream.error.is_null());
            let output = batches(stream.reader);
            assert_eq!(
                output.iter().map(RecordBatch::num_rows).sum::<usize>(),
                expected_count
            );
            for batch in output {
                assert_eq!(batch.num_columns(), 2);
                let kinds = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let names = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    assert_eq!(kinds.value(row), "-D");
                    assert_eq!(names.value(row), name);
                }
            }
            paimon_table_read_free(read.read);
            paimon_plan_free(plan.plan);
            paimon_read_builder_free(builder);
        }
        unwrap_table(table);
    }
}

#[test]
fn current_audit_reports_null_arguments_and_accepts_empty_tables() {
    unsafe {
        let plan = paimon_read_builder_plan_audit(ptr::null());
        assert!(!plan.error.is_null());
        assert!(plan.plan.is_null());
        paimon_error_free(plan.error);
        let stream = paimon_table_read_to_audit_log_arrow(ptr::null(), ptr::null(), 0, 1);
        assert!(!stream.error.is_null());
        assert!(stream.reader.is_null());
        paimon_error_free(stream.error);
        let mut schema = FFI_ArrowSchema::empty();
        let error = paimon_table_export_audit_arrow_schema(
            ptr::null(),
            (&mut schema as *mut FFI_ArrowSchema).cast(),
        );
        assert!(!error.is_null());
        assert!(schema.release.is_none());
        paimon_error_free(error);

        let table = wrap_table(Table::new(
            memory_file_io(),
            Identifier::new("default", "empty"),
            "memory:/ffi_audit_empty".into(),
            simple_table_schema(),
            None,
        ));
        let builder = paimon_table_new_read_builder(table).read_builder;
        let plan = paimon_read_builder_plan_audit(builder);
        assert!(plan.error.is_null());
        assert_eq!(paimon_plan_num_splits(plan.plan), 0);
        let read = paimon_read_builder_new_read(builder).read;
        let missing = paimon_table_read_to_audit_log_arrow(read, ptr::null(), 0, 1);
        assert!(!missing.error.is_null());
        paimon_error_free(missing.error);
        let result = paimon_table_read_to_audit_log_arrow(read, plan.plan, 0, usize::MAX);
        assert!(result.error.is_null());
        assert!(batches(result.reader).is_empty());
        paimon_table_read_free(read);
        paimon_plan_free(plan.plan);
        paimon_read_builder_free(builder);
        unwrap_table(table);
    }
}

#[test]
fn streaming_audit_executes_only_imported_delta_and_changelog_events() {
    use paimon::IncrementalScanMode::{Changelog, Delta};

    let table = pk_table(true, "input");
    write_data_rust(&table, &[make_batch(vec![1, 2], vec!["old", "gone"])]);
    let changes = make_batch(vec![1, 1, 2, 3], vec!["old", "new", "gone", "added"]);
    write_data_rust(&table, &[with_kinds(changes, vec![1, 2, 3, 0])]);
    let audit = paimon::table::AuditLogTable::new(table.clone());
    for (mode, name) in [(Delta, c"delta"), (Changelog, c"changelog")] {
        let plan = crate::runtime()
            .block_on(audit.new_incremental_scan(mode, 1, 2).plan())
            .unwrap();
        let splits = plan.data_splits();
        assert_eq!(splits.len(), 1);
        let encoded = splits[0].serialize().unwrap();
        let output = unsafe {
            let imported = paimon_plan_from_split_bytes(encoded.as_ptr(), encoded.len());
            assert!(imported.error.is_null());
            drop(encoded);
            let handle = wrap_table(table.clone());
            let builder = paimon_table_new_read_builder(handle).read_builder;
            let projection = [c"name".as_ptr(), ptr::null()];
            assert!(paimon_read_builder_with_projection(builder, projection.as_ptr()).is_null());
            let read = paimon_read_builder_new_read(builder).read;
            let result = paimon_table_read_to_streaming_audit_log_arrow(
                read,
                imported.plan,
                0,
                usize::MAX,
                name.as_ptr(),
            );
            assert!(result.error.is_null(), "{}", error_message(result.error));
            paimon_plan_free(imported.plan);
            paimon_table_read_free(read);
            paimon_read_builder_free(builder);
            unwrap_table(handle);
            batches(result.reader)
        };
        let mut rows = Vec::new();
        for batch in &output {
            assert_eq!(
                batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>(),
                ["rowkind", "_SEQUENCE_NUMBER", "name"]
            );
            let kinds = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let seq = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let names = batch
                .column(2)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((seq.value(i), kinds.value(i), names.value(i)));
            }
        }
        rows.sort_unstable();
        let mut expected = vec![(3, "+U", "new"), (4, "-D", "gone"), (5, "+I", "added")];
        if mode == Changelog {
            expected.insert(0, (2, "-U", "old"));
        }
        assert_eq!(rows, expected, "{mode:?}");
    }
}

#[test]
fn streaming_logs_read_append_only_delta_system_columns_and_empty_ranges() {
    let path = "memory:/ffi_audit_delta";
    let io = memory_file_io();
    setup_table_dirs(&io, path);
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .option("source.split.target-size", "1")
        .build()
        .unwrap();
    let table = Table::new(
        io,
        Identifier::new("default", "delta"),
        path.into(),
        TableSchema::new(0, &schema),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1], vec!["old"])]);
    write_data_rust(&table, &[make_batch(vec![2, 3], vec!["a", "b"])]);
    write_data_rust(&table, &[make_batch(vec![4], vec!["c"])]);
    let option = paimon_option {
        key: c"incremental-between".as_ptr(),
        value: c"1,3".as_ptr(),
    };
    unsafe {
        let handle = wrap_table(table);
        let builder = paimon_table_new_read_builder_with_options(handle, &option, 1).read_builder;
        assert!(paimon_read_builder_with_projection(builder, [ptr::null()].as_ptr()).is_null());
        let scan = paimon_read_builder_new_scan(builder).scan;
        let plan = paimon_table_scan_plan(scan);
        assert!(plan.error.is_null());
        assert_eq!(paimon_plan_num_splits(plan.plan), 2);
        let read = paimon_read_builder_new_read(builder).read;
        let execute = |offset, length| {
            let result = paimon_table_read_to_streaming_audit_log_arrow(
                read,
                plan.plan,
                offset,
                length,
                c"delta".as_ptr(),
            );
            assert!(result.error.is_null(), "{}", error_message(result.error));
            result.reader
        };
        assert!(batches(execute(0, 0)).is_empty());
        assert!(batches(execute(usize::MAX, 1)).is_empty());
        paimon_record_batch_reader_free(execute(0, 1));
        let first = batches(execute(0, 1));
        let second = batches(execute(1, usize::MAX));
        let mut counts = [&first, &second]
            .map(|batches| batches.iter().map(RecordBatch::num_rows).sum::<usize>());
        counts.sort_unstable();
        assert_eq!(counts, [1, 2]);
        for batch in first.iter().chain(&second) {
            assert_eq!(batch.num_columns(), 1);
            assert_eq!(batch.schema().field(0).name(), "rowkind");
            let kinds = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert!(kinds.iter().all(|kind| kind == Some("+I")));
        }
        let binlog = |read, offset| {
            paimon_table_read_to_streaming_binlog_arrow(
                read,
                plan.plan,
                offset,
                usize::MAX,
                c"delta".as_ptr(),
            )
        };
        let result = binlog(read, usize::MAX);
        assert!(result.error.is_null());
        assert!(batches(result.reader).is_empty());
        let result = binlog(read, 0);
        assert!(result.error.is_null());
        let output = batches(result.reader);
        assert_eq!(output.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
        assert!(output.iter().all(|batch| batch.num_columns() == 1));
        assert!(paimon_read_builder_with_index_score(builder, c"score".as_ptr()).is_null());
        let scored = paimon_read_builder_new_read(builder).read;
        let result = paimon_table_read_to_streaming_audit_log_arrow(
            scored,
            plan.plan,
            0,
            1,
            c"delta".as_ptr(),
        );
        assert!(result.reader.is_null());
        assert!(!result.error.is_null());
        assert!(error_message(result.error).contains("index scores"));
        paimon_error_free(result.error);
        paimon_table_read_free(scored);
        assert!(paimon_read_builder_with_index_score(builder, ptr::null()).is_null());
        let predicate = build_predicate_equal(handle, "id", 2);
        assert!(paimon_read_builder_with_filter(builder, predicate).is_null());
        let filtered = paimon_read_builder_new_read(builder).read;
        let result = binlog(filtered, 0);
        assert!(result.reader.is_null());
        assert!(!result.error.is_null());
        assert!(error_message(result.error).contains("after binlog pairing"));
        paimon_error_free(result.error);
        paimon_table_read_free(filtered);
        paimon_table_read_free(read);
        paimon_plan_free(plan.plan);
        paimon_table_scan_free(scan);
        paimon_read_builder_free(builder);
        unwrap_table(handle);
    }
}

#[test]
fn streaming_logs_reject_unresolved_modes_and_current_state_splits() {
    unsafe {
        let table = wrap_table(audit_table(false));
        let builder = paimon_table_new_read_builder(table).read_builder;
        let plan = paimon_read_builder_plan_audit(builder).plan;
        let read = paimon_read_builder_new_read(builder).read;
        let delta = c"delta".as_ptr();
        for (read, plan, mode, expected) in [
            (ptr::null_mut(), plan, delta, "read"),
            (read, ptr::null_mut(), delta, "plan"),
            (read, plan, ptr::null(), "mode"),
            (read, plan, c"auto".as_ptr(), "resolved"),
            (read, plan, c"diff".as_ptr(), "resolved"),
            (read, plan, c"unknown".as_ptr(), "resolved"),
            (read, plan, delta, "streaming DataSplits"),
        ] {
            for result in [
                paimon_table_read_to_streaming_audit_log_arrow(read, plan, 0, 1, mode),
                paimon_table_read_to_streaming_binlog_arrow(read, plan, 0, 1, mode),
            ] {
                assert!(result.reader.is_null());
                assert!(!result.error.is_null());
                assert!(error_message(result.error).contains(expected));
                paimon_error_free(result.error);
            }
        }
        paimon_table_read_free(read);
        paimon_plan_free(plan);
        paimon_read_builder_free(builder);
        unwrap_table(table);
    }
}

#[test]
fn streaming_binlog_packs_imported_updates_and_keeps_first_sequence() {
    use arrow_array::ListArray;

    let table =
        pk_table(true, "input").copy_with_options([("read.batch-size".into(), "1".into())].into());
    let changes = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from(vec![1, 1, 1, 1, 2, 3])) as ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from(vec![
                Some("old"),
                Some("new"),
                Some("new"),
                None,
                Some("gone"),
                None,
            ])) as ArrayRef,
        ),
    ])
    .unwrap();
    write_data_rust(&table, &[with_kinds(changes, vec![1, 2, 1, 2, 3, 0])]);
    let plan = crate::runtime()
        .block_on(
            table
                .new_read_builder()
                .new_incremental_scan(paimon::IncrementalScanMode::Changelog, 0, 1)
                .plan(),
        )
        .unwrap();
    assert_eq!(plan.splits().len(), 1);
    let bytes = plan.data_splits()[0].serialize_split_v1().unwrap();
    let (output, system) = unsafe {
        let imported = paimon_plan_from_split_bytes(bytes.as_ptr(), bytes.len());
        assert!(imported.error.is_null());
        drop(bytes);
        let handle = wrap_table(table);
        let builder = paimon_table_new_read_builder(handle).read_builder;
        let execute = |projection: &[*const std::ffi::c_char]| {
            assert!(paimon_read_builder_with_projection(builder, projection.as_ptr()).is_null());
            let read = paimon_read_builder_new_read(builder);
            assert!(read.error.is_null());
            let result = paimon_table_read_to_streaming_binlog_arrow(
                read.read,
                imported.plan,
                0,
                usize::MAX,
                c"changelog".as_ptr(),
            );
            assert!(result.error.is_null(), "{}", error_message(result.error));
            paimon_table_read_free(read.read);
            result.reader
        };
        let cancelled = execute(&[c"name".as_ptr(), ptr::null()]);
        let first = paimon_record_batch_reader_next(cancelled);
        assert!(first.error.is_null());
        assert!(!first.batch.array.is_null());
        paimon_record_batch_reader_free(cancelled);
        paimon_arrow_batch_free(first.batch);
        let projected = execute(&[c"name".as_ptr(), ptr::null()]);
        let system = execute(&[ptr::null()]);
        paimon_plan_free(imported.plan);
        paimon_read_builder_free(builder);
        unwrap_table(handle);
        (batches(projected), batches(system))
    };
    let mut rows = Vec::new();
    for batch in &output {
        assert_eq!(batch.num_columns(), 3);
        assert_eq!(batch.schema().field(2).name(), "name");
        let kinds = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let seq = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let names = batch
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            assert!(names.is_valid(i));
            let items = names.value(i);
            let values = items.as_any().downcast_ref::<StringArray>().unwrap();
            rows.push((
                kinds.value(i),
                seq.value(i),
                values
                    .iter()
                    .map(|v| v.map(str::to_owned))
                    .collect::<Vec<_>>(),
            ));
        }
    }
    assert_eq!(
        rows,
        [
            ("+U", 0, vec![Some("old".into()), Some("new".into())]),
            ("+U", 2, vec![Some("new".into()), None]),
            ("-D", 4, vec![Some("gone".into())]),
            ("+I", 5, vec![None]),
        ]
    );
    assert_eq!(system.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);
    assert!(system.iter().all(|batch| batch.num_columns() == 2));
}
