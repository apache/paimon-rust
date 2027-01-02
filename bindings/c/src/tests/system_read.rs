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
use crate::system_read::*;

fn history() -> Table {
    let io = memory_file_io();
    let path = "memory:/system_read";
    setup_table_dirs(&io, path);
    let table = Table::new(
        io,
        Identifier::new("default", "events"),
        path.into(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1], vec!["a"])]);
    write_data_rust(&table, &[make_batch(vec![2, 3], vec!["b", "c"])]);
    table
}

unsafe fn expect_error(error: *mut paimon_error) {
    assert!(!error.is_null());
    paimon_error_free(error);
}

unsafe fn one_batch(reader: *mut paimon_record_batch_reader) -> RecordBatch {
    let next = paimon_record_batch_reader_next(reader);
    assert!(next.error.is_null(), "{}", error_message(next.error));
    assert!(!next.batch.array.is_null());
    let batch = import_batch(&next.batch);
    paimon_arrow_batch_free(next.batch);
    let end = paimon_record_batch_reader_next(reader);
    assert!(end.error.is_null());
    assert!(end.batch.array.is_null() && end.batch.schema.is_null());
    paimon_record_batch_reader_free(reader);
    batch
}

#[test]
fn filter_uses_unprojected_system_columns_and_results_outlive_handles() {
    unsafe {
        let table = wrap_table(history());
        let result = paimon_table_new_system_read(table, c"snapshots".as_ptr(), ptr::null());
        assert!(result.error.is_null());
        let read = result.read;
        paimon_table_free(table);
        let projection = [
            c"total_record_count".as_ptr(),
            c"commit_kind".as_ptr(),
            c"total_record_count".as_ptr(),
            ptr::null(),
        ];
        assert!(paimon_system_read_with_projection(read, projection.as_ptr()).is_null());
        assert!(paimon_system_read_with_limit(read, 1).is_null());
        let filter = cr#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"snapshot_id","type":"BIGINT"}},"function":"EQUAL","literals":[2]}"#;
        assert!(paimon_system_read_with_filter_json(read, filter.as_ptr()).is_null());
        // A base-table column cannot be resolved here. Failed setters preserve the view.
        let invalid = cr#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"id","type":"INT"}},"function":"EQUAL","literals":[1]}"#;
        expect_error(paimon_system_read_with_filter_json(read, invalid.as_ptr()));
        expect_error(paimon_system_read_with_projection(
            read,
            [c"id".as_ptr(), ptr::null()].as_ptr(),
        ));

        let mut schema = FFI_ArrowSchema::empty();
        let out = (&mut schema as *mut FFI_ArrowSchema).cast();
        assert!(paimon_system_read_export_arrow_schema(read, out).is_null());
        expect_error(paimon_system_read_export_arrow_schema(read, out));
        let result = paimon_system_read_to_arrow(read);
        assert!(result.error.is_null(), "{}", error_message(result.error));
        paimon_system_read_free(read);
        let batch = one_batch(result.reader);
        assert_eq!(
            batch.schema().as_ref(),
            &ArrowSchema::try_from(&schema).unwrap()
        );
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 3);
        assert_eq!(batch.schema().field(1).name(), "commit_kind");
        assert_eq!(batch.column(0), batch.column(2));
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            3
        );
    }
}

#[test]
fn statistics_read_uses_the_pinned_snapshot() {
    let table = history();
    let manager = table.snapshot_manager();
    crate::runtime().block_on(async {
        let mut snapshot = serde_json::to_value(manager.get_snapshot(1).await.unwrap()).unwrap();
        snapshot["statistics"] = "stats-1".into();
        let io = table.file_io();
        io.new_output(&manager.snapshot_path(1))
            .unwrap()
            .write(serde_json::to_vec(&snapshot).unwrap().into())
            .await
            .unwrap();
        let stats = br#"{"snapshotId":1,"schemaId":0,"mergedRecordCount":1,"mergedRecordSize":42,"colStats":{}}"#;
        io.new_output(&format!("{}/statistics/stats-1", table.location()))
            .unwrap()
            .write(stats.as_slice().into())
            .await
            .unwrap();
    });
    unsafe {
        let table = wrap_table(table);
        let result = paimon_table_new_system_read(table, c"statistics".as_ptr(), &1);
        paimon_table_free(table);
        assert!(result.error.is_null(), "{}", error_message(result.error));
        let read = result.read;
        let columns = [c"mergedRecordSize".as_ptr(), ptr::null()];
        assert!(paimon_system_read_with_projection(read, columns.as_ptr()).is_null());
        let result = paimon_system_read_to_arrow(read);
        paimon_system_read_free(read);
        assert!(result.error.is_null(), "{}", error_message(result.error));
        let batch = one_batch(result.reader);
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            42
        );
    }
}

#[test]
fn snapshots_filter_on_unprojected_operation() {
    unsafe {
        let table = wrap_table(history());
        let result = paimon_table_new_system_read(table, c"snapshots".as_ptr(), ptr::null());
        paimon_table_free(table);
        assert!(result.error.is_null());
        let read = result.read;
        let columns = [
            c"writer_version".as_ptr(),
            c"snapshot_id".as_ptr(),
            ptr::null(),
        ];
        assert!(paimon_system_read_with_projection(read, columns.as_ptr()).is_null());
        let filter = cr#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":14,"name":"operation","type":"STRING"}},"function":"IS_NULL","literals":[]}"#;
        assert!(paimon_system_read_with_filter_json(read, filter.as_ptr()).is_null());
        let result = paimon_system_read_to_arrow(read);
        paimon_system_read_free(read);
        assert!(result.error.is_null(), "{}", error_message(result.error));
        let batch = one_batch(result.reader);
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.schema().field(0).name(), "writer_version");
        assert_eq!(batch.schema().field(1).name(), "snapshot_id");
    }
}

#[test]
fn files_snapshot_pin_and_zero_column_projection_preserve_counts() {
    unsafe {
        let table = wrap_table(history());
        let first = 1;
        for (pin, count) in [(ptr::null(), 2), (&first, 1)] {
            let result = paimon_table_new_system_read(table, c"files".as_ptr(), pin);
            assert!(result.error.is_null(), "{}", error_message(result.error));
            let read = result.read;
            assert!(paimon_system_read_with_projection(read, [ptr::null()].as_ptr()).is_null());
            let result = paimon_system_read_to_arrow(read);
            assert!(result.error.is_null(), "{}", error_message(result.error));
            let batch = one_batch(result.reader);
            assert_eq!(batch.num_columns(), 0);
            assert_eq!(batch.num_rows(), count);

            assert!(paimon_system_read_with_projection(read, ptr::null()).is_null());
            assert!(paimon_system_read_with_limit(read, 0).is_null());
            let result = paimon_system_read_to_arrow(read);
            assert!(result.error.is_null());
            let empty = one_batch(result.reader);
            assert_eq!(empty.num_rows(), 0);
            assert!(empty.column_by_name("file_path").is_some());
            paimon_system_read_free(read);
        }
        paimon_table_free(table);
    }
}

#[test]
fn batch_binlog_keeps_array_values_and_filters_on_rowkind() {
    unsafe {
        let table = wrap_table(history());
        let result = paimon_table_new_system_read(table, c"binlog".as_ptr(), &1);
        assert!(result.error.is_null());
        let read = result.read;
        let columns = [c"id".as_ptr(), ptr::null()];
        assert!(paimon_system_read_with_projection(read, columns.as_ptr()).is_null());
        let filter = cr#"{"kind":"LEAF","transform":{"name":"FIELD_REF","fieldRef":{"index":0,"name":"rowkind","type":"STRING"}},"function":"EQUAL","literals":["+I"]}"#;
        assert!(paimon_system_read_with_filter_json(read, filter.as_ptr()).is_null());
        let result = paimon_system_read_to_arrow(read);
        assert!(result.error.is_null(), "{}", error_message(result.error));
        paimon_system_read_free(read);
        paimon_table_free(table);
        let batch = one_batch(result.reader);
        assert_eq!((batch.num_rows(), batch.num_columns()), (1, 1));
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::ListArray>()
            .unwrap();
        assert_eq!(
            ids.value(0).as_ref(),
            &Int32Array::from(vec![1]) as &dyn Array
        );
    }
}

#[test]
fn invalid_system_read_inputs_return_owned_errors() {
    unsafe {
        let table = wrap_table(history());
        for result in [
            paimon_table_new_system_read(ptr::null(), c"files".as_ptr(), ptr::null()),
            paimon_table_new_system_read(table, ptr::null(), ptr::null()),
            paimon_table_new_system_read(table, c"unknown".as_ptr(), ptr::null()),
            paimon_table_new_system_read(table, c"files".as_ptr(), &0),
            paimon_table_new_system_read(table, c"files".as_ptr(), &99),
        ] {
            assert!(result.read.is_null());
            expect_error(result.error);
        }
        let read = paimon_table_new_system_read(table, c"options".as_ptr(), ptr::null());
        assert!(read.error.is_null());
        expect_error(paimon_system_read_export_arrow_schema(
            read.read,
            ptr::null_mut(),
        ));
        expect_error(paimon_system_read_with_filter_json(
            read.read,
            c"{".as_ptr(),
        ));
        expect_error(paimon_system_read_with_projection(
            read.read,
            [c"\xff".as_ptr(), ptr::null()].as_ptr(),
        ));
        // The in-memory writer committed snapshots without persisting a schema file.
        // options needs that file, so execution must fail without returning a reader.
        let result = paimon_system_read_to_arrow(read.read);
        assert!(result.reader.is_null());
        expect_error(result.error);
        paimon_system_read_free(read.read);
        paimon_table_free(table);
        expect_error(paimon_system_read_with_limit(ptr::null_mut(), 1));
        expect_error(paimon_system_read_with_projection(
            ptr::null_mut(),
            ptr::null(),
        ));
        expect_error(paimon_system_read_with_filter_json(
            ptr::null_mut(),
            ptr::null(),
        ));
        expect_error(paimon_system_read_export_arrow_schema(
            ptr::null(),
            ptr::null_mut(),
        ));
        let result = paimon_system_read_to_arrow(ptr::null());
        assert!(result.reader.is_null());
        expect_error(result.error);
        paimon_system_read_free(ptr::null_mut());
    }
}
