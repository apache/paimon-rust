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

//! Tests for the paimon-c FFI bindings.
//!
//! Covers: read path (table, scan, plan, predicates, record batch streaming),
//! write path (write builder, write_arrow_batch, prepare_commit, commit,
//! overwrite, truncate, abort), full write->read roundtrip, and vector search
//! materialized reads across primary-key and data-evolution (append) tables.
//!
//! IMPORTANT: C FFI functions internally use `runtime().block_on()`. Tests
//! must NOT wrap C FFI calls inside another `block_on`. Use the global
//! runtime only for Rust-API setup (write_data_rust, setup_table_dirs).

mod audit_read;
mod commit_messages;
mod diff_read;
mod full_text_search;
mod memory_pool;
mod read_type;
mod routing;
mod system_read;
mod table_arrow_schema;

use std::collections::HashMap;
use std::ffi::{c_void, CString};
use std::mem::ManuallyDrop;
use std::process::Command;
use std::ptr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow::buffer::NullBuffer;
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType as ArrowDataType, Field as ArrowField, Schema as ArrowSchema};
use paimon::catalog::Identifier;
use paimon::io::FileIOBuilder;
use paimon::spec::{
    ArrayType, BlobDescriptor, CommitKind, DataType, IntType, Schema, TableSchema, VarCharType,
};
use paimon::table::{SnapshotManager, Table};
use paimon::{Catalog, FileSystemCatalog, Options};

use crate::blob_reader::*;
use crate::bucket_vector_search_split::*;
use crate::catalog::*;
use crate::error::*;
use crate::file_io::*;
use crate::identifier::*;
use crate::resource::*;
use crate::table::*;
use crate::types::*;
use crate::vector_read::*;
use crate::vector_scan::*;
use crate::vector_search::*;
use crate::write::*;

// =========================================================================
//  Helpers
// =========================================================================

fn memory_file_io() -> paimon::io::FileIO {
    FileIOBuilder::new("memory").build().unwrap()
}

fn simple_schema() -> Schema {
    Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .build()
        .unwrap()
}

fn simple_table_schema() -> TableSchema {
    TableSchema::new(0, &simple_schema())
}

fn not_null_table_schema() -> TableSchema {
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::with_nullable(false)))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .build()
        .unwrap();
    TableSchema::new(0, &schema)
}

fn partitioned_postpone_table_schema() -> TableSchema {
    let schema = Schema::builder()
        .column("pt", DataType::VarChar(VarCharType::string_type()))
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .primary_key(["pt", "id"])
        .partition_keys(["pt"])
        .option("bucket", "-2")
        .build()
        .unwrap();
    TableSchema::new(0, &schema)
}

unsafe fn wrap_table(table: Table) -> *mut paimon_table {
    let inner = Box::into_raw(Box::new(table)) as *mut c_void;
    Box::into_raw(Box::new(paimon_table { inner }))
}

unsafe fn wrap_catalog(catalog: Arc<dyn Catalog>) -> *mut paimon_catalog {
    let inner = Box::into_raw(Box::new(catalog)) as *mut c_void;
    Box::into_raw(Box::new(paimon_catalog { inner }))
}

unsafe fn unwrap_table(table: *mut paimon_table) {
    let wrapper = Box::from_raw(table);
    if !wrapper.inner.is_null() {
        drop(Box::from_raw(wrapper.inner as *mut Table));
    }
}

unsafe fn table_ref<'a>(table: *const paimon_table) -> &'a Table {
    &*((*table).inner as *const Table)
}

fn make_batch(ids: Vec<i32>, names: Vec<&str>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn make_partitioned_write_batch(pts: Vec<&str>, ids: Vec<i32>, names: Vec<&str>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("pt", ArrowDataType::Utf8, false),
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(pts)),
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn make_postpone_bucket_plan_batch(partitions: Vec<&str>, counts: Vec<i32>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("pt", ArrowDataType::Utf8, false),
        ArrowField::new("total_buckets", ArrowDataType::Int32, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(partitions)),
            Arc::new(Int32Array::from(counts)),
        ],
    )
    .unwrap()
}

fn make_type_mismatch_batch(ids: Vec<&str>, names: Vec<&str>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Utf8, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn make_nullable_id_batch(ids: Vec<Option<i32>>, names: Vec<&str>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, true),
        ArrowField::new("name", ArrowDataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn export_batch_to_ffi(
    batch: RecordBatch,
) -> (
    Box<ManuallyDrop<FFI_ArrowArray>>,
    Box<ManuallyDrop<FFI_ArrowSchema>>,
) {
    let struct_array = StructArray::from(batch);
    let data = struct_array.to_data();
    let ffi_array = FFI_ArrowArray::new(&data);
    let ffi_schema = FFI_ArrowSchema::try_from(data.data_type()).unwrap();
    (
        Box::new(ManuallyDrop::new(ffi_array)),
        Box::new(ManuallyDrop::new(ffi_schema)),
    )
}

fn export_array_to_ffi(
    array: &dyn Array,
) -> (
    Box<ManuallyDrop<FFI_ArrowArray>>,
    Box<ManuallyDrop<FFI_ArrowSchema>>,
) {
    let data = array.to_data();
    (
        Box::new(ManuallyDrop::new(FFI_ArrowArray::new(&data))),
        Box::new(ManuallyDrop::new(
            FFI_ArrowSchema::try_from(data.data_type()).unwrap(),
        )),
    )
}

fn run_current_test_in_child(test_name: &str, env_name: &str, env_value: &str) -> bool {
    Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(test_name)
        .arg("--nocapture")
        .env(env_name, env_value)
        .status()
        .unwrap()
        .success()
}

/// Use Rust API to write data (runs on global runtime via block_on).
fn write_data_rust(table: &Table, batches: &[RecordBatch]) {
    crate::runtime().block_on(async {
        let wb = table.new_write_builder();
        let mut tw = wb.new_write().unwrap();
        for batch in batches {
            tw.write_arrow_batch(batch).await.unwrap();
        }
        wb.new_commit()
            .commit(tw.prepare_commit().await.unwrap())
            .await
            .unwrap();
    });
}

/// Create directories needed by paimon (runs on global runtime via block_on).
fn setup_table_dirs(file_io: &paimon::io::FileIO, path: &str) {
    crate::runtime().block_on(async {
        file_io.mkdirs(&format!("{path}/snapshot/")).await.unwrap();
        file_io.mkdirs(&format!("{path}/manifest/")).await.unwrap();
    });
}

/// Collect (id, name) rows from a C FFI record batch reader.
/// Called OUTSIDE of any block_on — the C FFI functions use block_on internally.
unsafe fn collect_rows(reader: *mut paimon_record_batch_reader) -> Vec<(i32, String)> {
    let mut rows = Vec::new();
    loop {
        let result = paimon_record_batch_reader_next(reader);
        assert!(result.error.is_null(), "reader_next should not error");
        if result.batch.array.is_null() {
            // End of stream — still need to free the empty batch structs
            break;
        }

        // Take ownership of FFI structs via ptr::read (bitwise copy).
        let ffi_array = ptr::read(result.batch.array as *const FFI_ArrowArray);
        let ffi_schema = ptr::read(result.batch.schema as *const FFI_ArrowSchema);

        // from_ffi consumes ffi_array (by value), borrows ffi_schema.
        let data = arrow_array::ffi::from_ffi(ffi_array, &ffi_schema).unwrap();

        // Zero out the original Box allocations so release is a no-op.
        // The data ownership was transferred to `data` via from_ffi.
        ptr::write(
            result.batch.array as *mut FFI_ArrowArray,
            FFI_ArrowArray::empty(),
        );
        ptr::write(
            result.batch.schema as *mut FFI_ArrowSchema,
            FFI_ArrowSchema::empty(),
        );
        paimon_arrow_batch_free(result.batch);

        let struct_array = StructArray::from(data);
        let batch = RecordBatch::from(struct_array);

        let id_arr = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let name_arr = batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        for i in 0..batch.num_rows() {
            let name = if name_arr.is_null(i) {
                String::new()
            } else {
                name_arr.value(i).to_string()
            };
            rows.push((id_arr.value(i), name));
        }

        // ffi_schema drops here — its release frees schema-owned memory
        // (format string, private_data), which is correct per the C Data
        // Interface spec.
    }
    rows.sort_by_key(|r| r.0);
    rows
}

/// Full read via C FFI: read_builder -> scan -> plan -> read -> stream -> rows.
/// Called OUTSIDE of any block_on — the C FFI functions use block_on internally.
unsafe fn read_rows_ffi(table: *const paimon_table) -> Vec<(i32, String)> {
    let rb_result = paimon_table_new_read_builder(table);
    assert!(rb_result.error.is_null());
    read_rows_from_builder_ffi(rb_result.read_builder)
}

unsafe fn read_rows_from_builder_ffi(rb: *mut paimon_read_builder) -> Vec<(i32, String)> {
    let scan_result = paimon_read_builder_new_scan(rb);
    assert!(scan_result.error.is_null());
    let scan = scan_result.scan;

    let plan_result = paimon_table_scan_plan(scan);
    assert!(plan_result.error.is_null());
    let plan = plan_result.plan;

    let read_result = paimon_read_builder_new_read(rb);
    assert!(read_result.error.is_null());
    let read = read_result.read;

    let reader_result = paimon_table_read_to_arrow(read, plan, 0, usize::MAX);
    assert!(reader_result.error.is_null());
    let reader = reader_result.reader;

    let rows = collect_rows(reader);

    paimon_record_batch_reader_free(reader);
    paimon_table_read_free(read);
    paimon_plan_free(plan);
    paimon_table_scan_free(scan);
    paimon_read_builder_free(rb);

    rows
}

unsafe fn read_stream_with_resources(
    table: *const paimon_table,
    context: *const paimon_resource_context,
) -> *mut paimon_record_batch_reader {
    let builder_result = paimon_table_new_read_builder(table);
    assert!(builder_result.error.is_null());
    let builder = builder_result.read_builder;
    assert!(paimon_read_builder_with_resources(builder, context).is_null());

    let scan_result = paimon_read_builder_new_scan(builder);
    assert!(scan_result.error.is_null());
    let plan_result = paimon_table_scan_plan(scan_result.scan);
    assert!(plan_result.error.is_null());
    let read_result = paimon_read_builder_new_read(builder);
    assert!(read_result.error.is_null());
    let stream_result =
        paimon_table_read_to_arrow(read_result.read, plan_result.plan, 0, usize::MAX);
    assert!(stream_result.error.is_null());

    paimon_table_read_free(read_result.read);
    paimon_plan_free(plan_result.plan);
    paimon_table_scan_free(scan_result.scan);
    paimon_read_builder_free(builder);
    stream_result.reader
}

unsafe fn resource_metrics(context: *const paimon_resource_context) -> paimon_resource_metrics {
    let mut metrics = paimon_resource_metrics {
        reserved_memory_bytes: 0,
        peak_reserved_memory_bytes: 0,
    };
    assert!(paimon_resource_context_metrics(context, &mut metrics).is_null());
    metrics
}

// =========================================================================
//  Catalog-free table construction tests
// =========================================================================

#[derive(Default)]
struct TestFileCacheState {
    blocks: Mutex<HashMap<(String, u64), Vec<u8>>>,
    hits: AtomicUsize,
    misses: AtomicUsize,
    puts: AtomicUsize,
    invalidations: AtomicUsize,
    destroys: AtomicUsize,
}

struct TestFileCacheContext {
    state: Arc<TestFileCacheState>,
}

unsafe extern "C" fn test_file_cache_get(
    context: *mut c_void,
    path_data: *const u8,
    path_length: usize,
    offset: u64,
    length: usize,
    output: *mut u8,
) -> i64 {
    let context = &*(context as *const TestFileCacheContext);
    let path =
        String::from_utf8_lossy(std::slice::from_raw_parts(path_data, path_length)).into_owned();
    let blocks = context.state.blocks.lock().unwrap();
    let Some(data) = blocks
        .get(&(path, offset))
        .filter(|data| data.len() == length)
    else {
        context.state.misses.fetch_add(1, Ordering::SeqCst);
        return -1;
    };
    ptr::copy_nonoverlapping(data.as_ptr(), output, length);
    context.state.hits.fetch_add(1, Ordering::SeqCst);
    length as i64
}

unsafe extern "C" fn test_file_cache_short_get(
    _context: *mut c_void,
    _path_data: *const u8,
    _path_length: usize,
    _offset: u64,
    length: usize,
    output: *mut u8,
) -> i64 {
    if length > 0 {
        output.write(0);
    }
    length.saturating_sub(1) as i64
}

unsafe extern "C" fn test_file_cache_put(
    context: *mut c_void,
    path_data: *const u8,
    path_length: usize,
    offset: u64,
    data: *const u8,
    length: usize,
) -> i32 {
    let context = &*(context as *const TestFileCacheContext);
    let path =
        String::from_utf8_lossy(std::slice::from_raw_parts(path_data, path_length)).into_owned();
    let data = std::slice::from_raw_parts(data, length).to_vec();
    context
        .state
        .blocks
        .lock()
        .unwrap()
        .insert((path, offset), data);
    context.state.puts.fetch_add(1, Ordering::SeqCst);
    0
}

unsafe extern "C" fn test_file_cache_invalidate_path(
    context: *mut c_void,
    path_data: *const u8,
    path_length: usize,
) -> i32 {
    let context = &*(context as *const TestFileCacheContext);
    let path =
        String::from_utf8_lossy(std::slice::from_raw_parts(path_data, path_length)).into_owned();
    context
        .state
        .blocks
        .lock()
        .unwrap()
        .retain(|(cached_path, _), _| cached_path != &path);
    context.state.invalidations.fetch_add(1, Ordering::SeqCst);
    0
}

unsafe extern "C" fn test_file_cache_invalidate_prefix(
    context: *mut c_void,
    prefix_data: *const u8,
    prefix_length: usize,
) -> i32 {
    let context = &*(context as *const TestFileCacheContext);
    let prefix = String::from_utf8_lossy(std::slice::from_raw_parts(prefix_data, prefix_length))
        .into_owned();
    context
        .state
        .blocks
        .lock()
        .unwrap()
        .retain(|(cached_path, _), _| !cached_path.starts_with(&prefix));
    context.state.invalidations.fetch_add(1, Ordering::SeqCst);
    0
}

unsafe extern "C" fn test_file_cache_destroy(context: *mut c_void) {
    let context = Box::from_raw(context as *mut TestFileCacheContext);
    context.state.destroys.fetch_add(1, Ordering::SeqCst);
}

fn test_file_cache_callbacks(state: Arc<TestFileCacheState>) -> paimon_file_cache_callbacks_v1 {
    paimon_file_cache_callbacks_v1 {
        context: Box::into_raw(Box::new(TestFileCacheContext { state })) as *mut c_void,
        get: Some(test_file_cache_get),
        put: Some(test_file_cache_put),
        invalidate_path: Some(test_file_cache_invalidate_path),
        invalidate_prefix: Some(test_file_cache_invalidate_prefix),
        destroy: Some(test_file_cache_destroy),
    }
}

#[test]
fn test_file_io_external_cache_miss_populates_and_hit_reuses_blocks() {
    let state = Arc::new(TestFileCacheState::default());
    let callbacks = test_file_cache_callbacks(state.clone());
    let root = CString::new("memory:/ffi_external_cache").unwrap();
    let whitelist = CString::new("meta").unwrap();

    unsafe {
        let result = paimon_file_io_create_with_cache_v1(
            root.as_ptr(),
            ptr::null(),
            0,
            &callbacks,
            4,
            whitelist.as_ptr(),
        );
        assert!(result.error.is_null());
        let file_io = file_io_ref(result.file_io);
        let path = "memory:/ffi_external_cache/snapshot/snapshot-1";
        crate::runtime()
            .block_on(
                file_io
                    .new_output(path)
                    .unwrap()
                    .write(bytes::Bytes::from_static(b"abcdefgh")),
            )
            .unwrap();

        let first = crate::runtime()
            .block_on(file_io.new_input(path).unwrap().read())
            .unwrap();
        let second = crate::runtime()
            .block_on(file_io.new_input(path).unwrap().read())
            .unwrap();
        assert_eq!(first.as_ref(), b"abcdefgh");
        assert_eq!(second.as_ref(), b"abcdefgh");
        assert_eq!(state.puts.load(Ordering::SeqCst), 2);
        assert!(state.misses.load(Ordering::SeqCst) >= 1);
        assert_eq!(state.hits.load(Ordering::SeqCst), 2);
        assert_eq!(state.invalidations.load(Ordering::SeqCst), 1);

        paimon_file_io_free(result.file_io);
        assert_eq!(state.destroys.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn test_table_with_file_io_retains_cache_context_until_table_is_freed() {
    let state = Arc::new(TestFileCacheState::default());
    let callbacks = test_file_cache_callbacks(state.clone());
    let path = CString::new("memory:/ffi_file_io_table").unwrap();
    let file_io = unsafe {
        paimon_file_io_create_with_cache_v1(
            path.as_ptr(),
            ptr::null(),
            0,
            &callbacks,
            4,
            ptr::null(),
        )
    };
    assert!(file_io.error.is_null());

    let schema_json = CString::new(serde_json::to_string(&simple_table_schema()).unwrap()).unwrap();
    let database = CString::new("default").unwrap();
    let table_name = CString::new("test").unwrap();
    unsafe {
        let table = paimon_table_from_schema_json_with_file_io(
            file_io.file_io,
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            ptr::null(),
        );
        assert!(table.error.is_null());

        paimon_file_io_free(file_io.file_io);
        assert_eq!(state.destroys.load(Ordering::SeqCst), 0);
        paimon_table_free(table.table);
        assert_eq!(state.destroys.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn test_file_io_external_cache_rejects_invalid_callback_contract() {
    let path = CString::new("memory:/ffi_invalid_cache").unwrap();
    let callbacks = paimon_file_cache_callbacks_v1 {
        context: ptr::null_mut(),
        get: None,
        put: None,
        invalidate_path: None,
        invalidate_prefix: None,
        destroy: None,
    };
    unsafe {
        let missing_get = paimon_file_io_create_with_cache_v1(
            path.as_ptr(),
            ptr::null(),
            0,
            &callbacks,
            4,
            ptr::null(),
        );
        assert!(missing_get.file_io.is_null());
        assert_eq!(
            (*missing_get.error).code,
            PaimonErrorCode::InvalidInput as i32
        );
        paimon_error_free(missing_get.error);

        let zero_block = paimon_file_io_create_with_cache_v1(
            path.as_ptr(),
            ptr::null(),
            0,
            &paimon_file_cache_callbacks_v1 {
                get: Some(test_file_cache_get),
                ..callbacks
            },
            0,
            ptr::null(),
        );
        assert!(zero_block.file_io.is_null());
        assert_eq!(
            (*zero_block.error).code,
            PaimonErrorCode::InvalidInput as i32
        );
        paimon_error_free(zero_block.error);
    }
}

#[test]
fn test_file_io_external_cache_short_hit_fails_open_to_storage() {
    let callbacks = paimon_file_cache_callbacks_v1 {
        context: ptr::null_mut(),
        get: Some(test_file_cache_short_get),
        put: None,
        invalidate_path: None,
        invalidate_prefix: None,
        destroy: None,
    };
    let root = CString::new("memory:/ffi_short_cache_hit").unwrap();
    let whitelist = CString::new("meta").unwrap();
    unsafe {
        let result = paimon_file_io_create_with_cache_v1(
            root.as_ptr(),
            ptr::null(),
            0,
            &callbacks,
            4,
            whitelist.as_ptr(),
        );
        assert!(result.error.is_null());
        let file_io = file_io_ref(result.file_io);
        let path = "memory:/ffi_short_cache_hit/snapshot/snapshot-1";
        crate::runtime()
            .block_on(
                file_io
                    .new_output(path)
                    .unwrap()
                    .write(bytes::Bytes::from_static(b"source")),
            )
            .unwrap();

        let actual = crate::runtime()
            .block_on(file_io.new_input(path).unwrap().read())
            .unwrap();
        assert_eq!(actual.as_ref(), b"source");
        paimon_file_io_free(result.file_io);
    }
}

#[test]
fn test_table_from_schema_json_accepts_legacy_defaults() {
    let path = CString::new("memory:/test_legacy_schema").unwrap();
    let database = CString::new("default").unwrap();
    let table_name = CString::new("test").unwrap();
    let mut json = serde_json::to_value(simple_table_schema()).unwrap();
    json.as_object_mut().unwrap().remove("version");
    let schema_json = CString::new(serde_json::to_string(&json).unwrap()).unwrap();

    unsafe {
        let result = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            ptr::null(),
            ptr::null(),
            0,
        );
        assert!(result.error.is_null());
        assert!(!result.table.is_null());
        let schema = table_ref(result.table).schema();
        assert_eq!(schema.version(), 1);
        assert_eq!(schema.core_options().bucket(), 1);
        assert_eq!(schema.core_options().file_format(), "orc");
        paimon_table_free(result.table);
    }
}

#[test]
fn test_table_from_schema_json_preserves_resolved_schema_and_branch() {
    let path = CString::new("memory:/test_resolved_branch").unwrap();
    let database = CString::new("default").unwrap();
    let table_name = CString::new("test").unwrap();
    let branch = CString::new("dev").unwrap();
    let schema = simple_table_schema();
    let schema_json = CString::new(serde_json::to_string(&schema).unwrap()).unwrap();
    let option_key = CString::new("storage-only-option").unwrap();
    let option_value = CString::new("secret").unwrap();
    let storage_options = [paimon_option {
        key: option_key.as_ptr(),
        value: option_value.as_ptr(),
    }];

    unsafe {
        let result = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            branch.as_ptr(),
            storage_options.as_ptr(),
            storage_options.len(),
        );

        assert!(result.error.is_null());
        assert!(!result.table.is_null());
        let table = table_ref(result.table);
        assert_eq!(table.location(), "memory:/test_resolved_branch");
        assert_eq!(table.identifier(), &Identifier::new("default", "test"));
        // The resolved schema is preserved as-is (no normalization or mutation).
        assert_eq!(table.schema(), &schema);
        assert_eq!(table.branch(), "dev");
        assert!(table.is_branch_reference());
        assert_eq!(
            table.schema_manager().schema_path(schema.id()),
            "memory:/test_resolved_branch/branch/branch-dev/schema/schema-0"
        );
        assert_eq!(
            table.snapshot_manager().snapshot_path(1),
            "memory:/test_resolved_branch/branch/branch-dev/snapshot/snapshot-1"
        );
        assert_eq!(
            table.tag_manager().tag_path("release"),
            "memory:/test_resolved_branch/branch/branch-dev/tag/tag-release"
        );
        assert!(!table.schema().options().contains_key("storage-only-option"));

        let read_builder = paimon_table_new_read_builder(result.table);
        assert!(read_builder.error.is_null());
        assert!(!read_builder.read_builder.is_null());
        paimon_read_builder_free(read_builder.read_builder);

        paimon_table_free(result.table);
    }
}

#[test]
fn test_table_from_schema_json_rejects_missing_primary_key_column() {
    // A syntactically valid schema whose primaryKeys reference a non-existent
    // column must be rejected at construction, not panic later (e.g. the write
    // path unwraps a PartitionComputer built from missing columns).
    let path = CString::new("memory:/test_resolved_bad_pk").unwrap();
    let database = CString::new("default").unwrap();
    let table_name = CString::new("test").unwrap();
    let branch = CString::new("main").unwrap();

    // simple_table_schema has columns id, name; declare a PK on a missing column.
    let base = simple_table_schema();
    let bad_json = serde_json::to_value(&base).unwrap();
    let mut bad_json = bad_json;
    bad_json["primaryKeys"] = serde_json::json!(["missing"]);
    let schema_json = CString::new(serde_json::to_string(&bad_json).unwrap()).unwrap();

    unsafe {
        let result = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            branch.as_ptr(),
            std::ptr::null(),
            0,
        );
        assert!(result.table.is_null());
        assert!(!result.error.is_null());
        assert_eq!((*result.error).code, PaimonErrorCode::InvalidInput as i32);
        paimon_error_free(result.error);
    }
}

#[test]
fn test_table_from_schema_json_rejects_reserved_field_name() {
    // A user column colliding with a system field name (_ROW_ID) would be
    // silently replaced by the system row number on read; reject at construction.
    let path = CString::new("memory:/test_resolved_reserved_field").unwrap();
    let database = CString::new("default").unwrap();
    let table_name = CString::new("test").unwrap();
    let branch = CString::new("main").unwrap();

    let base = simple_table_schema();
    let mut bad_json = serde_json::to_value(&base).unwrap();
    // Rename the second field ("name") to the reserved system name "_ROW_ID".
    bad_json["fields"][1]["name"] = serde_json::json!("_ROW_ID");
    let schema_json = CString::new(serde_json::to_string(&bad_json).unwrap()).unwrap();

    unsafe {
        let result = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            branch.as_ptr(),
            std::ptr::null(),
            0,
        );
        assert!(result.table.is_null());
        assert!(!result.error.is_null());
        assert_eq!((*result.error).code, PaimonErrorCode::InvalidInput as i32);
        paimon_error_free(result.error);
    }
}

#[test]
fn test_table_from_schema_json_main_branch_uses_main_schema_directory() {
    let path = CString::new("memory:/test_resolved_main").unwrap();
    let database = CString::new("default").unwrap();
    let table_name = CString::new("test").unwrap();
    let branch = CString::new("main").unwrap();
    let schema = simple_table_schema();
    let schema_json = CString::new(serde_json::to_string(&schema).unwrap()).unwrap();

    unsafe {
        let result = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            branch.as_ptr(),
            std::ptr::null(),
            0,
        );

        assert!(result.error.is_null());
        assert!(!result.table.is_null());
        let table = table_ref(result.table);
        assert_eq!(table.branch(), "main");
        assert!(!table.is_branch_reference());
        assert_eq!(
            table.schema_manager().schema_path(schema.id()),
            "memory:/test_resolved_main/schema/schema-0"
        );

        paimon_table_free(result.table);
    }
}

#[test]
fn test_table_from_schema_json_null_branch_defaults_to_main() {
    let path = CString::new("memory:/test_resolved_null_branch").unwrap();
    let database = CString::new("default").unwrap();
    let table_name = CString::new("test").unwrap();
    let schema = simple_table_schema();
    let schema_json = CString::new(serde_json::to_string(&schema).unwrap()).unwrap();

    unsafe {
        let result = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            std::ptr::null(),
            std::ptr::null(),
            0,
        );

        assert!(result.error.is_null());
        assert!(!result.table.is_null());
        let table = table_ref(result.table);
        assert_eq!(table.branch(), "main");
        assert!(!table.is_branch_reference());
        assert_eq!(
            table.schema_manager().schema_path(schema.id()),
            "memory:/test_resolved_null_branch/schema/schema-0"
        );

        paimon_table_free(result.table);
    }
}

#[test]
fn test_table_from_schema_json_rejects_invalid_input() {
    let path = CString::new("memory:/test_resolved_invalid").unwrap();
    let malformed_schema = CString::new("not-json").unwrap();
    let database = CString::new("default").unwrap();
    let table_name = CString::new("test").unwrap();
    let branch = CString::new("main").unwrap();

    unsafe {
        let malformed = paimon_table_from_schema_json(
            path.as_ptr(),
            malformed_schema.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            branch.as_ptr(),
            std::ptr::null(),
            0,
        );
        assert!(malformed.table.is_null());
        assert!(!malformed.error.is_null());
        assert_eq!(
            (*malformed.error).code,
            PaimonErrorCode::InvalidInput as i32
        );
        paimon_error_free(malformed.error);

        let schema = simple_table_schema();
        let schema_json = CString::new(serde_json::to_string(&schema).unwrap()).unwrap();
        let null_path = paimon_table_from_schema_json(
            std::ptr::null(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            branch.as_ptr(),
            std::ptr::null(),
            0,
        );
        assert!(null_path.table.is_null());
        assert!(!null_path.error.is_null());
        assert_eq!(
            (*null_path.error).code,
            PaimonErrorCode::InvalidInput as i32
        );
        paimon_error_free(null_path.error);

        let null_options = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            branch.as_ptr(),
            std::ptr::null(),
            1,
        );
        assert!(null_options.table.is_null());
        assert!(!null_options.error.is_null());
        assert_eq!(
            (*null_options.error).code,
            PaimonErrorCode::InvalidInput as i32
        );
        paimon_error_free(null_options.error);

        let invalid_branch = CString::new("../dev").unwrap();
        let unsafe_branch = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            invalid_branch.as_ptr(),
            std::ptr::null(),
            0,
        );
        assert!(unsafe_branch.table.is_null());
        assert!(!unsafe_branch.error.is_null());
        assert_eq!(
            (*unsafe_branch.error).code,
            PaimonErrorCode::InvalidInput as i32
        );
        paimon_error_free(unsafe_branch.error);
    }
}

#[test]
fn test_table_from_schema_json_rejects_invalid_identifier() {
    let path = CString::new("memory:/test_resolved_bad_ident").unwrap();
    let schema = simple_table_schema();
    let schema_json = CString::new(serde_json::to_string(&schema).unwrap()).unwrap();
    let branch = CString::new("main").unwrap();
    // Path separators are rejected by Identifier::validate.
    let database = CString::new("default").unwrap();
    let table_name = CString::new("nested/table").unwrap();

    unsafe {
        let result = paimon_table_from_schema_json(
            path.as_ptr(),
            schema_json.as_ptr(),
            database.as_ptr(),
            table_name.as_ptr(),
            branch.as_ptr(),
            std::ptr::null(),
            0,
        );
        assert!(result.table.is_null());
        assert!(!result.error.is_null());
        assert_eq!((*result.error).code, PaimonErrorCode::InvalidInput as i32);
        paimon_error_free(result.error);
    }
}

// =========================================================================
//  Catalog tag tests
// =========================================================================

#[test]
fn test_catalog_list_databases_and_tables() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut options = Options::new();
    options.set("warehouse", temp_dir.path().to_string_lossy());
    let catalog = FileSystemCatalog::new(options).unwrap();
    crate::runtime().block_on(async {
        catalog
            .create_database("default", false, HashMap::new())
            .await
            .unwrap();
        catalog
            .create_database("analytics", false, HashMap::new())
            .await
            .unwrap();
        for table in ["orders", "customers"] {
            catalog
                .create_table(&Identifier::new("default", table), simple_schema(), false)
                .await
                .unwrap();
        }
    });
    unsafe {
        let collect = |list: &paimon_string_list| -> Vec<String> {
            (0..list.len)
                .map(|i| {
                    std::ffi::CStr::from_ptr(*list.items.add(i))
                        .to_str()
                        .unwrap()
                        .to_string()
                })
                .collect()
        };
        let catalog = wrap_catalog(Arc::new(catalog));

        let dbs = paimon_catalog_list_databases(catalog);
        assert!(dbs.error.is_null());
        let db_names = collect(&dbs.string_list);
        assert!(db_names.contains(&"default".to_string()));
        assert!(db_names.contains(&"analytics".to_string()));
        paimon_string_list_free(dbs.string_list);

        let db = CString::new("default").unwrap();
        let tables = paimon_catalog_list_tables(catalog, db.as_ptr());
        assert!(tables.error.is_null());
        let mut table_names = collect(&tables.string_list);
        table_names.sort();
        assert_eq!(
            table_names,
            vec!["customers".to_string(), "orders".to_string()]
        );
        paimon_string_list_free(tables.string_list);

        paimon_catalog_free(catalog);
    }
}

#[test]
fn test_catalog_tag_lifecycle() {
    let temp_dir = tempfile::tempdir().unwrap();
    let mut options = Options::new();
    options.set("warehouse", temp_dir.path().to_string_lossy());
    let catalog = FileSystemCatalog::new(options).unwrap();
    let identifier = Identifier::new("default", "test");
    let table = crate::runtime().block_on(async {
        catalog
            .create_database("default", false, HashMap::new())
            .await
            .unwrap();
        catalog
            .create_table(&identifier, simple_schema(), false)
            .await
            .unwrap();
        catalog.get_table(&identifier).await.unwrap()
    });
    unsafe {
        let empty_table = wrap_table(table.clone());
        let latest = paimon_table_latest_snapshot(empty_table);
        assert!(latest.error.is_null());
        let json = std::slice::from_raw_parts(latest.snapshot.data, latest.snapshot.len);
        assert!(
            serde_json::from_slice::<Option<paimon::spec::Snapshot>>(json)
                .unwrap()
                .is_none()
        );
        paimon_bytes_free(latest.snapshot);
        paimon_table_free(empty_table);
    }
    write_data_rust(&table, &[make_batch(vec![1], vec!["a"])]);

    unsafe {
        let table = wrap_table(table);
        let latest_result = paimon_table_latest_snapshot(table);
        assert!(latest_result.error.is_null());
        let latest_json =
            std::slice::from_raw_parts(latest_result.snapshot.data, latest_result.snapshot.len);
        let latest: Option<paimon::spec::Snapshot> = serde_json::from_slice(latest_json).unwrap();
        assert_eq!(latest.unwrap().id(), 1);
        paimon_bytes_free(latest_result.snapshot);
        paimon_table_free(table);

        let catalog = wrap_catalog(Arc::new(catalog));
        let database = CString::new("default").unwrap();
        let object = CString::new("test").unwrap();
        let identifier = paimon_identifier_new(database.as_ptr(), object.as_ptr());
        assert!(identifier.error.is_null());
        let tag_name = CString::new("release-1").unwrap();

        let error = paimon_catalog_create_tag(
            catalog,
            identifier.identifier,
            tag_name.as_ptr(),
            ptr::null(),
            false,
        );
        assert!(error.is_null());

        let tag_result = paimon_catalog_get_tag(catalog, identifier.identifier, tag_name.as_ptr());
        assert!(tag_result.error.is_null());
        let tag_json = std::slice::from_raw_parts(tag_result.tag.data, tag_result.tag.len);
        let tag: paimon::api::GetTagResponse = serde_json::from_slice(tag_json).unwrap();
        assert_eq!(tag.tag_name, "release-1");
        assert_eq!(tag.snapshot.id(), 1);
        assert!(tag.tag_time_retained.is_none());

        let explicit_name = CString::new("release-explicit").unwrap();
        let snapshot_id = 1;
        let error = paimon_catalog_create_tag(
            catalog,
            identifier.identifier,
            explicit_name.as_ptr(),
            &snapshot_id,
            false,
        );
        assert!(error.is_null());
        let explicit_result =
            paimon_catalog_get_tag(catalog, identifier.identifier, explicit_name.as_ptr());
        assert!(explicit_result.error.is_null());
        let explicit_json =
            std::slice::from_raw_parts(explicit_result.tag.data, explicit_result.tag.len);
        let explicit: paimon::api::GetTagResponse = serde_json::from_slice(explicit_json).unwrap();
        assert!(explicit.tag_time_retained.is_none());
        paimon_bytes_free(explicit_result.tag);

        let retained_name = CString::new("release-retained").unwrap();
        let time_retained = CString::new("1d").unwrap();
        let error = paimon_catalog_create_tag_with_retention(
            catalog,
            identifier.identifier,
            retained_name.as_ptr(),
            &snapshot_id,
            time_retained.as_ptr(),
            false,
        );
        assert!(error.is_null());
        let retained_result =
            paimon_catalog_get_tag(catalog, identifier.identifier, retained_name.as_ptr());
        assert!(retained_result.error.is_null());
        let retained_json =
            std::slice::from_raw_parts(retained_result.tag.data, retained_result.tag.len);
        let retained: paimon::api::GetTagResponse = serde_json::from_slice(retained_json).unwrap();
        assert_eq!(retained.tag_name, "release-retained");
        assert_eq!(retained.snapshot.id(), 1);
        assert_eq!(retained.tag_time_retained.as_deref(), Some("PT24H"));
        assert!(retained.tag_create_time.is_some());
        paimon_bytes_free(retained_result.tag);

        let invalid_name = CString::new("release-invalid").unwrap();
        let invalid_retained = CString::new("-1d").unwrap();
        let invalid = paimon_catalog_create_tag_with_retention(
            catalog,
            identifier.identifier,
            invalid_name.as_ptr(),
            &snapshot_id,
            invalid_retained.as_ptr(),
            false,
        );
        assert_eq!((*invalid).code, PaimonErrorCode::InvalidInput as i32);
        paimon_error_free(invalid);
        let missing_invalid =
            paimon_catalog_get_tag(catalog, identifier.identifier, invalid_name.as_ptr());
        assert_eq!(
            (*missing_invalid.error).code,
            PaimonErrorCode::NotFound as i32
        );
        paimon_error_free(missing_invalid.error);

        let missing_snapshot_id = 2;
        let missing_snapshot_name = CString::new("missing-snapshot").unwrap();
        let missing = paimon_catalog_create_tag(
            catalog,
            identifier.identifier,
            missing_snapshot_name.as_ptr(),
            &missing_snapshot_id,
            false,
        );
        assert_eq!((*missing).code, PaimonErrorCode::NotFound as i32);
        paimon_error_free(missing);

        let duplicate = paimon_catalog_create_tag(
            catalog,
            identifier.identifier,
            tag_name.as_ptr(),
            ptr::null(),
            false,
        );
        assert_eq!((*duplicate).code, PaimonErrorCode::AlreadyExists as i32);
        paimon_error_free(duplicate);

        let error = paimon_catalog_delete_tag(catalog, identifier.identifier, tag_name.as_ptr());
        assert!(error.is_null());
        let missing = paimon_catalog_get_tag(catalog, identifier.identifier, tag_name.as_ptr());
        assert_eq!((*missing.error).code, PaimonErrorCode::NotFound as i32);
        paimon_error_free(missing.error);

        let missing = paimon_catalog_delete_tag(catalog, identifier.identifier, tag_name.as_ptr());
        assert_eq!((*missing).code, PaimonErrorCode::NotFound as i32);
        paimon_error_free(missing);

        let error =
            paimon_catalog_delete_tag(catalog, identifier.identifier, explicit_name.as_ptr());
        assert!(error.is_null());
        let error =
            paimon_catalog_delete_tag(catalog, identifier.identifier, retained_name.as_ptr());
        assert!(error.is_null());

        paimon_bytes_free(tag_result.tag);
        paimon_identifier_free(identifier.identifier);
        paimon_catalog_free(catalog);
    }
}

// =========================================================================
//  Read path tests
// =========================================================================

#[test]
fn test_read_empty_table() {
    let path = "memory:/test_read_empty";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };
    let rows = unsafe { read_rows_ffi(handle) };
    assert!(rows.is_empty());
    unsafe { unwrap_table(handle) };
}

#[test]
fn test_read_with_data() {
    let path = "memory:/test_read_with_data";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1, 2, 3], vec!["a", "b", "c"])]);
    let handle = unsafe { wrap_table(table) };
    let rows = unsafe { read_rows_ffi(handle) };
    assert_eq!(
        rows,
        vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]
    );
    unsafe { unwrap_table(handle) };
}

#[test]
fn test_read_incremental_between_excludes_start_snapshot() {
    let path = "memory:/read_incremental";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.into(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1], vec!["a"])]);
    write_data_rust(&table, &[make_batch(vec![2], vec!["b"])]);
    let option = paimon_option {
        key: c"incremental-between".as_ptr(),
        value: c"1,2".as_ptr(),
    };
    unsafe {
        let handle = wrap_table(table);
        let builder = paimon_table_new_read_builder_with_options(handle, &option, 1);
        assert!(builder.error.is_null());
        assert_eq!(
            read_rows_from_builder_ffi(builder.read_builder),
            [(2, "b".into())]
        );
        unwrap_table(handle);
    }
}

#[test]
fn test_read_builder_with_limit_prunes_plan_splits() {
    // `with_limit` is a plan-time hint: planning stops retaining splits once the
    // kept ones already cover the limit (mirrors core `apply_limit_pushdown`).
    // Three separate commits give multiple splits with known row counts, so this
    // asserts the FFI threads the hint through to planning across splits: a zero
    // limit prunes every split, a small limit keeps a strict non-empty subset,
    // and a generous limit leaves the plan untouched.
    let path = "memory:/test_read_limit";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    // Force a tiny split target so each committed file becomes its own split,
    // giving multiple known-count splits instead of one bundled split.
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("name", DataType::VarChar(VarCharType::string_type()))
        .option("source.split.target-size", "1")
        .build()
        .unwrap();
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        TableSchema::new(0, &schema),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1, 2], vec!["a", "b"])]);
    write_data_rust(&table, &[make_batch(vec![3, 4], vec!["c", "d"])]);
    write_data_rust(&table, &[make_batch(vec![5, 6], vec!["e", "f"])]);
    let handle = unsafe { wrap_table(table) };

    unsafe fn plan_split_count(handle: *const paimon_table, limit: Option<usize>) -> usize {
        let rb = paimon_table_new_read_builder(handle).read_builder;
        if let Some(limit) = limit {
            assert!(paimon_read_builder_with_limit(rb, limit).is_null());
        }
        let scan = paimon_read_builder_new_scan(rb).scan;
        let plan_result = paimon_table_scan_plan(scan);
        assert!(plan_result.error.is_null());
        let count = paimon_plan_num_splits(plan_result.plan);
        paimon_plan_free(plan_result.plan);
        paimon_table_scan_free(scan);
        paimon_read_builder_free(rb);
        count
    }

    unsafe {
        let baseline = plan_split_count(handle, None);
        assert!(
            baseline >= 2,
            "three commits should plan multiple splits, got {baseline}"
        );
        assert_eq!(
            plan_split_count(handle, Some(0)),
            0,
            "a zero limit must prune every split at plan time"
        );
        // A small positive limit is covered by the first retained split alone, so
        // planning keeps a strict non-empty subset instead of every split. A limit
        // that wrapped to a huge value (the negative-input bug) would instead keep
        // the full baseline here.
        let pruned = plan_split_count(handle, Some(1));
        assert!(
            pruned >= 1 && pruned < baseline,
            "limit 1 should keep a strict non-empty subset of {baseline} splits, got {pruned}"
        );
        assert_eq!(
            plan_split_count(handle, Some(1000)),
            baseline,
            "a limit above the row count must not prune any split"
        );
        // A limit above i64::MAX must not wrap negative in the accumulator's
        // signed comparison and truncate the scan: SIZE_MAX and i64::MAX + 1
        // keep every split, like any limit the row count cannot reach.
        assert_eq!(
            plan_split_count(handle, Some(usize::MAX)),
            baseline,
            "SIZE_MAX must not truncate the plan"
        );
        assert_eq!(
            plan_split_count(handle, Some((i64::MAX as usize) + 1)),
            baseline,
            "i64::MAX + 1 must not truncate the plan"
        );
        unwrap_table(handle);
    }
}

#[test]
fn test_read_resources_share_budget_and_release_reservations() {
    let path = "memory:/test_read_resources";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1, 2, 3], vec!["a", "b", "c"])]);
    let table = unsafe { wrap_table(table) };

    unsafe {
        let probe_result = paimon_resource_context_create(usize::MAX);
        assert!(probe_result.error.is_null());
        let probe = probe_result.context;
        let stream = read_stream_with_resources(table, probe);
        let first = paimon_record_batch_reader_next(stream);
        assert!(first.error.is_null());
        assert!(!first.batch.array.is_null());
        let single_reader_bytes = resource_metrics(probe).reserved_memory_bytes;
        assert!(single_reader_bytes > 0);
        paimon_arrow_batch_free(first.batch);
        paimon_record_batch_reader_free(stream);
        assert_eq!(resource_metrics(probe).reserved_memory_bytes, 0);
        paimon_resource_context_free(probe);

        let budget_result = paimon_resource_context_create(single_reader_bytes);
        assert!(budget_result.error.is_null());
        let budget = budget_result.context;
        let first_stream = read_stream_with_resources(table, budget);
        let second_stream = read_stream_with_resources(table, budget);

        let first = paimon_record_batch_reader_next(first_stream);
        assert!(first.error.is_null());
        assert!(!first.batch.array.is_null());
        assert_eq!(
            resource_metrics(budget).reserved_memory_bytes,
            single_reader_bytes
        );

        let second = paimon_record_batch_reader_next(second_stream);
        assert!(!second.error.is_null());
        assert_eq!(
            (*second.error).code,
            PaimonErrorCode::ResourceExhausted as i32
        );
        paimon_error_free(second.error);
        assert_eq!(
            resource_metrics(budget).reserved_memory_bytes,
            single_reader_bytes
        );

        paimon_arrow_batch_free(first.batch);
        paimon_record_batch_reader_free(first_stream);
        paimon_record_batch_reader_free(second_stream);
        let released = resource_metrics(budget);
        assert_eq!(released.reserved_memory_bytes, 0);
        assert_eq!(released.peak_reserved_memory_bytes, single_reader_bytes);
        paimon_resource_context_free(budget);

        let zero_result = paimon_resource_context_create(0);
        assert!(zero_result.error.is_null());
        let zero_stream = read_stream_with_resources(table, zero_result.context);
        paimon_resource_context_free(zero_result.context);
        let rejected = paimon_record_batch_reader_next(zero_stream);
        assert!(!rejected.error.is_null());
        assert_eq!(
            (*rejected.error).code,
            PaimonErrorCode::ResourceExhausted as i32
        );
        paimon_error_free(rejected.error);
        paimon_record_batch_reader_free(zero_stream);

        unwrap_table(table);
    }
}

#[test]
fn test_write_builder_resources_reject_zero_budget_after_handle_free() {
    let path = "memory:/test_write_builder_resources_zero";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let builder = paimon_table_new_write_builder(handle).write_builder;
        let budget = paimon_resource_context_create(0).context;
        assert!(paimon_write_builder_with_resources(builder, budget).is_null());
        paimon_resource_context_free(budget);

        let result = paimon_write_builder_new_write(builder);
        assert!(result.error.is_null());
        let (array, schema) = export_batch_to_ffi(make_batch(vec![1], vec!["a"]));
        let error = paimon_table_write_write_arrow_batch(
            result.write,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(!error.is_null());
        assert_eq!((*error).code, PaimonErrorCode::ResourceExhausted as i32);
        paimon_error_free(error);

        paimon_table_write_free(result.write);
        paimon_write_builder_free(builder);
        unwrap_table(handle);
    }
}

#[test]
fn test_write_builders_share_resource_budget() {
    let path = "memory:/test_write_builders_share_resource_budget";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };
    let value = "x".repeat(600_000);

    unsafe {
        let budget = paimon_resource_context_create(1_000_000).context;
        let first_builder = paimon_table_new_write_builder(handle).write_builder;
        let second_builder = paimon_table_new_write_builder(handle).write_builder;
        assert!(paimon_write_builder_with_resources(first_builder, budget).is_null());
        assert!(paimon_write_builder_with_resources(second_builder, budget).is_null());
        let first = paimon_write_builder_new_write(first_builder);
        let second = paimon_write_builder_new_write(second_builder);
        assert!(first.error.is_null());
        assert!(second.error.is_null());

        let (array, schema) = export_batch_to_ffi(make_batch(vec![1], vec![&value]));
        assert!(paimon_table_write_write_arrow_batch(
            first.write,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        )
        .is_null());
        let reserved = resource_metrics(budget).reserved_memory_bytes;
        assert!(reserved > 0 && reserved <= 1_000_000);

        let (array, schema) = export_batch_to_ffi(make_batch(vec![2], vec![&value]));
        let error = paimon_table_write_write_arrow_batch(
            second.write,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(!error.is_null());
        assert_eq!((*error).code, PaimonErrorCode::ResourceExhausted as i32);
        paimon_error_free(error);
        assert_eq!(resource_metrics(budget).reserved_memory_bytes, reserved);

        paimon_table_write_free(first.write);
        assert_eq!(resource_metrics(budget).reserved_memory_bytes, 0);
        paimon_table_write_free(second.write);
        assert_eq!(resource_metrics(budget).reserved_memory_bytes, 0);
        assert!(resource_metrics(budget).peak_reserved_memory_bytes >= reserved);
        paimon_write_builder_free(first_builder);
        paimon_write_builder_free(second_builder);
        paimon_resource_context_free(budget);
        unwrap_table(handle);
    }
}

#[test]
fn test_postpone_fixed_bucket_write_builder_resources_reject_zero_budget() {
    let path = "memory:/test_fixed_bucket_writer_resources_zero";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        partitioned_postpone_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let budget = paimon_resource_context_create(0).context;
        let builder = paimon_table_new_postpone_fixed_bucket_write_builder(handle).write_builder;
        assert!(
            paimon_postpone_fixed_bucket_write_builder_with_resources(builder, budget).is_null()
        );
        let (array, schema) =
            export_batch_to_ffi(make_postpone_bucket_plan_batch(vec!["p"], vec![1]));
        assert!(paimon_postpone_fixed_bucket_write_builder_with_bucket_plan(
            builder,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        )
        .is_null());
        let result = paimon_postpone_fixed_bucket_write_builder_new_write(builder);
        assert!(result.error.is_null());
        let (array, schema) =
            export_batch_to_ffi(make_partitioned_write_batch(vec!["p"], vec![1], vec!["a"]));
        let error = paimon_postpone_fixed_bucket_table_write_write_arrow_batch(
            result.write,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(!error.is_null());
        assert_eq!((*error).code, PaimonErrorCode::ResourceExhausted as i32);
        paimon_error_free(error);

        paimon_postpone_fixed_bucket_table_write_free(result.write);
        assert_eq!(resource_metrics(budget).reserved_memory_bytes, 0);
        paimon_postpone_fixed_bucket_write_builder_free(builder);
        paimon_resource_context_free(budget);
        unwrap_table(handle);
    }
}

#[test]
fn test_read_with_projection() {
    let path = "memory:/test_read_proj";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1, 2], vec!["x", "y"])]);
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let rb_result = paimon_table_new_read_builder(handle);
        assert!(rb_result.error.is_null());
        let rb = rb_result.read_builder;

        let col = CString::new("id").unwrap();
        let cols = [col.as_ptr(), ptr::null()];
        let err = paimon_read_builder_with_projection(rb, cols.as_ptr());
        assert!(err.is_null());

        let scan_result = paimon_read_builder_new_scan(rb);
        assert!(scan_result.error.is_null());
        let scan = scan_result.scan;

        let plan_result = paimon_table_scan_plan(scan);
        assert!(plan_result.error.is_null());
        let plan = plan_result.plan;

        let read_result = paimon_read_builder_new_read(rb);
        assert!(read_result.error.is_null());
        let read = read_result.read;

        let reader_result = paimon_table_read_to_arrow(read, plan, 0, usize::MAX);
        assert!(reader_result.error.is_null());
        let reader = reader_result.reader;

        let result = paimon_record_batch_reader_next(reader);
        assert!(result.error.is_null());
        assert!(!result.batch.array.is_null());

        let ffi_schema = ptr::read(result.batch.schema as *const FFI_ArrowSchema);
        let arrow_schema: ArrowSchema = (&ffi_schema).try_into().unwrap();
        assert_eq!(arrow_schema.fields().len(), 1);
        assert_eq!(arrow_schema.field(0).name(), "id");
        std::mem::forget(ffi_schema);

        paimon_arrow_batch_free(result.batch);

        paimon_record_batch_reader_free(reader);
        paimon_table_read_free(read);
        paimon_plan_free(plan);
        paimon_table_scan_free(scan);
        paimon_read_builder_free(rb);
    }

    unsafe { unwrap_table(handle) };
}

// =========================================================================
//  Predicate tests
// =========================================================================

unsafe fn build_predicate_equal(
    table: *const paimon_table,
    column: &str,
    int_val: i32,
) -> *mut paimon_predicate {
    let col = CString::new(column).unwrap();
    let datum = paimon_datum {
        tag: 3,
        int_val: int_val as i64,
        double_val: 0.0,
        str_data: ptr::null(),
        str_len: 0,
        int_val2: 0,
        uint_val: 0,
        uint_val2: 0,
    };
    let result = paimon_predicate_equal(table, col.as_ptr(), datum);
    assert!(result.error.is_null());
    result.predicate
}

#[test]
fn test_predicate_basics() {
    let path = "memory:/test_predicate_basics";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1, 2, 3], vec!["a", "b", "c"])]);
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let pred = build_predicate_equal(handle, "id", 1);
        assert!(!pred.is_null());
        paimon_predicate_free(pred);

        let col = CString::new("name").unwrap();
        let nn_result = paimon_predicate_is_not_null(handle, col.as_ptr());
        assert!(nn_result.error.is_null());
        paimon_predicate_free(nn_result.predicate);

        let idcol = CString::new("id").unwrap();
        let datum1 = paimon_datum {
            tag: 3,
            int_val: 1,
            double_val: 0.0,
            str_data: ptr::null(),
            str_len: 0,
            int_val2: 0,
            uint_val: 0,
            uint_val2: 0,
        };
        let datum2 = paimon_datum {
            tag: 3,
            int_val: 2,
            double_val: 0.0,
            str_data: ptr::null(),
            str_len: 0,
            int_val2: 0,
            uint_val: 0,
            uint_val2: 0,
        };
        let datums = [datum1, datum2];
        let in_result = paimon_predicate_is_in(handle, idcol.as_ptr(), datums.as_ptr(), 2);
        assert!(in_result.error.is_null());
        paimon_predicate_free(in_result.predicate);
    }

    unsafe { unwrap_table(handle) };
}

#[test]
fn test_predicate_scan_filter() {
    let path = "memory:/test_predicate_filter";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    write_data_rust(
        &table,
        &[make_batch(vec![1, 2, 3, 4], vec!["a", "b", "c", "d"])],
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let rb_result = paimon_table_new_read_builder(handle);
        assert!(rb_result.error.is_null());
        let rb = rb_result.read_builder;

        let col = CString::new("id").unwrap();
        let datum = paimon_datum {
            tag: 3,
            int_val: 3,
            double_val: 0.0,
            str_data: ptr::null(),
            str_len: 0,
            int_val2: 0,
            uint_val: 0,
            uint_val2: 0,
        };
        let pred_result = paimon_predicate_less_than(handle, col.as_ptr(), datum);
        assert!(pred_result.error.is_null());

        let err = paimon_read_builder_with_filter(rb, pred_result.predicate);
        assert!(err.is_null());

        let scan_result = paimon_read_builder_new_scan(rb);
        assert!(scan_result.error.is_null());
        let scan = scan_result.scan;

        let plan_result = paimon_table_scan_plan(scan);
        assert!(plan_result.error.is_null());
        let plan = plan_result.plan;

        let read_result = paimon_read_builder_new_read(rb);
        assert!(read_result.error.is_null());
        let read = read_result.read;

        let reader_result = paimon_table_read_to_arrow(read, plan, 0, usize::MAX);
        assert!(reader_result.error.is_null());
        let reader = reader_result.reader;

        let rows = collect_rows(reader);
        assert_eq!(rows, vec![(1, "a".into()), (2, "b".into())]);

        paimon_record_batch_reader_free(reader);
        paimon_table_read_free(read);
        paimon_plan_free(plan);
        paimon_table_scan_free(scan);
        paimon_read_builder_free(rb);
    }

    unsafe { unwrap_table(handle) };
}

#[test]
fn test_predicate_and_or_not() {
    let path = "memory:/test_predicate_combinators";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1, 2, 3], vec!["a", "b", "c"])]);
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let col = CString::new("id").unwrap();
        let datum1 = paimon_datum {
            tag: 3,
            int_val: 1,
            double_val: 0.0,
            str_data: ptr::null(),
            str_len: 0,
            int_val2: 0,
            uint_val: 0,
            uint_val2: 0,
        };
        let datum2 = paimon_datum {
            tag: 3,
            int_val: 3,
            double_val: 0.0,
            str_data: ptr::null(),
            str_len: 0,
            int_val2: 0,
            uint_val: 0,
            uint_val2: 0,
        };

        let p1 = paimon_predicate_greater_than(handle, col.as_ptr(), datum1);
        let p2 = paimon_predicate_less_than(handle, col.as_ptr(), datum2);
        assert!(p1.error.is_null() && p2.error.is_null());

        let p_and = paimon_predicate_and(p1.predicate, p2.predicate);
        assert!(!p_and.is_null());

        let rb_result = paimon_table_new_read_builder(handle);
        let rb = rb_result.read_builder;
        paimon_read_builder_with_filter(rb, p_and);

        let scan = paimon_read_builder_new_scan(rb);
        let plan = paimon_table_scan_plan(scan.scan);
        let read = paimon_read_builder_new_read(rb);
        let reader = paimon_table_read_to_arrow(read.read, plan.plan, 0, usize::MAX);

        let rows = collect_rows(reader.reader);
        assert_eq!(rows, vec![(2, "b".into())]);

        paimon_record_batch_reader_free(reader.reader);
        paimon_table_read_free(read.read);
        paimon_plan_free(plan.plan);
        paimon_table_scan_free(scan.scan);
        paimon_read_builder_free(rb);
    }

    unsafe { unwrap_table(handle) };
}

#[test]
fn test_predicate_combinators_reject_null_without_crashing() {
    // Leaf constructors return a null predicate on error (bad column, bad
    // UTF-8, bad datum). Forwarding that null into a combinator must not
    // dereference it: before the null guards these calls were UB / a host
    // crash. Now they free any non-null sibling (honoring "consumes both
    // inputs") and return null.
    let path = "memory:/test_predicate_null_combinators";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        // Both-null: no dereference, null out.
        assert!(paimon_predicate_and(ptr::null_mut(), ptr::null_mut()).is_null());
        assert!(paimon_predicate_or(ptr::null_mut(), ptr::null_mut()).is_null());
        assert!(paimon_predicate_not(ptr::null_mut()).is_null());

        let col = CString::new("id").unwrap();
        let mk_datum = || paimon_datum {
            tag: 3,
            int_val: 1,
            double_val: 0.0,
            str_data: ptr::null(),
            str_len: 0,
            int_val2: 0,
            uint_val: 0,
            uint_val2: 0,
        };

        // One-null: the valid sibling is consumed (freed) and null returned.
        // Do not free the survivor again — the combinator already did.
        let p = paimon_predicate_greater_than(handle, col.as_ptr(), mk_datum());
        assert!(p.error.is_null() && !p.predicate.is_null());
        assert!(paimon_predicate_and(p.predicate, ptr::null_mut()).is_null());

        let p2 = paimon_predicate_greater_than(handle, col.as_ptr(), mk_datum());
        assert!(p2.error.is_null() && !p2.predicate.is_null());
        assert!(paimon_predicate_or(ptr::null_mut(), p2.predicate).is_null());
    }

    unsafe { unwrap_table(handle) };
}

// =========================================================================
//  Write path tests
// =========================================================================

#[test]
fn test_write_new_builder_and_free() {
    let path = "memory:/test_write_builder";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };
    unsafe {
        let result = paimon_table_new_write_builder(handle);
        assert!(result.error.is_null());
        assert!(!result.write_builder.is_null());
        paimon_write_builder_free(result.write_builder);
        unwrap_table(handle);
    }
}

#[test]
fn test_write_commit_read_roundtrip() {
    let path = "memory:/test_write_roundtrip";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let wb_result = paimon_table_new_write_builder(handle);
        assert!(wb_result.error.is_null());
        let wb = wb_result.write_builder;

        let tw_result = paimon_write_builder_new_write(wb);
        assert!(tw_result.error.is_null());
        let tw = tw_result.write;

        let mut exported = FFI_ArrowSchema::empty();
        assert!(paimon_table_export_arrow_schema(
            handle,
            (&mut exported as *mut FFI_ArrowSchema).cast(),
        )
        .is_null());
        let schema = ArrowSchema::try_from(&exported).unwrap();
        exported.release.unwrap()(&mut exported);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
            ],
        )
        .unwrap();
        let (array_box, schema_box) = export_batch_to_ffi(batch);
        let array_ptr = (&**array_box) as *const FFI_ArrowArray as *mut c_void;
        let schema_ptr = (&**schema_box) as *const FFI_ArrowSchema as *mut c_void;

        let err = paimon_table_write_write_arrow_batch(tw, array_ptr, schema_ptr);
        assert!(err.is_null());

        let pc_result = paimon_table_write_prepare_commit(tw);
        assert!(pc_result.error.is_null());
        assert!(!pc_result.messages.is_null());

        // Closing must preserve the commit messages already handed to the caller.
        assert!(paimon_table_write_close(tw).is_null());

        let tc_result = paimon_write_builder_new_commit(wb);
        assert!(tc_result.error.is_null());
        let tc = tc_result.commit;

        let err = paimon_table_commit_commit(tc, pc_result.messages);
        assert!(err.is_null());
        paimon_commit_messages_free(pc_result.messages);

        let rows = read_rows_ffi(handle);
        assert_eq!(
            rows,
            vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]
        );

        paimon_table_commit_free(tc);
        paimon_table_write_free(tw);
        paimon_write_builder_free(wb);
        unwrap_table(handle);
    }
}

#[test]
fn route_with_postpone_bucket_plan() {
    use crate::bucket_router::*;

    let json =
        CString::new(serde_json::to_string(&partitioned_postpone_table_schema()).unwrap()).unwrap();
    unsafe {
        let router = paimon_bucket_router_new_from_schema_json(json.as_ptr());
        assert!(router.error.is_null());
        let plan = make_postpone_bucket_plan_batch(vec!["a", "b"], vec![1, 3]);
        let (mut array, mut schema) = export_batch_to_ffi(plan);
        assert!(paimon_bucket_router_with_bucket_plan(
            router.router,
            (&mut **array as *mut FFI_ArrowArray).cast(),
            (&mut **schema as *mut FFI_ArrowSchema).cast(),
        )
        .is_null());

        let batch = make_partitioned_write_batch(vec!["a", "b"], vec![5, 5], vec!["x", "x"]);
        let (mut array, mut schema) = export_batch_to_ffi(batch);
        let mut buckets = [-1; 2];
        assert!(paimon_bucket_router_route_arrow(
            router.router,
            (&mut **array as *mut FFI_ArrowArray).cast(),
            (&mut **schema as *mut FFI_ArrowSchema).cast(),
            buckets.as_mut_ptr(),
            buckets.len(),
        )
        .is_null());
        assert_eq!(buckets, [0, 2]);
        paimon_bucket_router_free(router.router);
    }
}

#[test]
fn route_and_write_with_precomputed_bucket() {
    use crate::bucket_router::*;

    let schema = TableSchema::new(
        0,
        &Schema::builder()
            .column("id", DataType::Int(IntType::with_nullable(false)))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("bucket", "100")
            .build()
            .unwrap(),
    );
    let json = CString::new(serde_json::to_string(&schema).unwrap()).unwrap();
    let path = "memory:/routed_write";
    let io = memory_file_io();
    setup_table_dirs(&io, path);
    let table = Table::new(io, Identifier::new("db", "test"), path.into(), schema, None);
    let batch = make_batch(vec![5], vec!["a"]);
    unsafe {
        let router = paimon_bucket_router_new_from_schema_json(json.as_ptr());
        assert!(router.error.is_null());
        let (mut array, mut schema) = export_batch_to_ffi(batch.project(&[0]).unwrap());
        let mut bucket = -1;
        assert!(paimon_bucket_router_route_arrow(
            router.router,
            (&mut **array as *mut FFI_ArrowArray).cast(),
            (&mut **schema as *mut FFI_ArrowSchema).cast(),
            &mut bucket,
            1
        )
        .is_null());
        assert_eq!(bucket, 96);
        paimon_bucket_router_free(router.router);

        let handle = wrap_table(table);
        let builder = paimon_table_new_write_builder(handle);
        assert!(builder.error.is_null());
        let writer = paimon_write_builder_new_write(builder.write_builder);
        assert!(writer.error.is_null());
        let (mut array, mut schema) = export_batch_to_ffi(batch);
        assert!(paimon_table_write_write_arrow_batch_with_bucket(
            writer.write,
            (&mut **array as *mut FFI_ArrowArray).cast(),
            (&mut **schema as *mut FFI_ArrowSchema).cast(),
            bucket
        )
        .is_null());
        let prepared = paimon_table_write_prepare_commit(writer.write);
        assert!(prepared.error.is_null());
        let commit = paimon_write_builder_new_commit(builder.write_builder);
        assert!(commit.error.is_null());
        assert!(paimon_table_commit_commit(commit.commit, prepared.messages).is_null());
        assert_eq!(read_rows_ffi(handle), vec![(5, "a".into())]);
        paimon_commit_messages_free(prepared.messages);
        paimon_table_commit_free(commit.commit);
        paimon_table_write_free(writer.write);
        paimon_write_builder_free(builder.write_builder);

        let builder = paimon_table_new_write_builder(handle);
        assert!(builder.error.is_null());
        let writer = paimon_write_builder_new_write(builder.write_builder);
        assert!(writer.error.is_null());
        // Java SerializationUtils.serializeBinaryRow(BinaryRow.EMPTY_ROW).
        let partition = [0_u8; 12];
        for route in [(bucket + 1) % 100, bucket] {
            let (mut array, mut schema) = export_batch_to_ffi(make_batch(vec![5], vec!["a"]));
            let error = paimon_table_write_delete_arrow_batch_with_bucket(
                writer.write,
                (&mut **array as *mut FFI_ArrowArray).cast(),
                (&mut **schema as *mut FFI_ArrowSchema).cast(),
                partition.as_ptr(),
                partition.len(),
                route,
            );
            assert_eq!(error.is_null(), route == bucket);
            if !error.is_null() {
                paimon_error_free(error);
            }
        }
        let prepared = paimon_table_write_prepare_commit(writer.write);
        assert!(prepared.error.is_null());
        assert_eq!(paimon_commit_messages_serializer_version(), 14);
        let serialized = paimon_commit_messages_serialize_range(prepared.messages, 0, 1, 64 << 20);
        assert!(serialized.error.is_null());
        assert_eq!(serialized.bytes.len, 1);
        let commit = paimon_write_builder_new_commit(builder.write_builder);
        assert!(commit.error.is_null());
        let body = &*serialized.bytes.data;
        let slice = paimon_byte_slice {
            data: body.data,
            len: body.len,
        };
        let roundtrip = paimon_commit_messages_deserialize(commit.commit, 14, &slice, 1);
        assert!(roundtrip.error.is_null());
        assert!(paimon_table_commit_commit(commit.commit, roundtrip.messages).is_null());
        assert!(read_rows_ffi(handle).is_empty());
        paimon_bytes_array_free(serialized.bytes);
        paimon_commit_messages_free(roundtrip.messages);
        paimon_commit_messages_free(prepared.messages);
        paimon_table_commit_free(commit.commit);
        paimon_table_write_free(writer.write);
        paimon_write_builder_free(builder.write_builder);
        unwrap_table(handle);
    }
}

#[test]
fn test_delete_c_api_end_to_end_and_validation() {
    use crate::bucket_router::{
        paimon_bucket_router_free, paimon_bucket_router_new_from_schema_json,
        paimon_bucket_router_route_arrow,
    };

    unsafe fn commit_writer(builder: *mut paimon_write_builder, writer: *mut paimon_table_write) {
        let prepared = paimon_table_write_prepare_commit(writer);
        assert!(prepared.error.is_null());
        let commit = paimon_write_builder_new_commit(builder);
        assert!(commit.error.is_null());
        assert!(paimon_table_commit_commit(commit.commit, prepared.messages).is_null());
        paimon_commit_messages_free(prepared.messages);
        paimon_table_commit_free(commit.commit);
        paimon_table_write_free(writer);
    }

    // 1. Deduplicate table with NOT NULL payload: allows NULL non-key column on DELETE, rejects NULL PK,
    //    and checks null/short partition ownership before Arrow import.
    let dedup_schema = TableSchema::new(
        0,
        &Schema::builder()
            .column("id", DataType::Int(IntType::with_nullable(false)))
            .column(
                "name",
                DataType::VarChar(
                    VarCharType::with_nullable(false, VarCharType::MAX_LENGTH).unwrap(),
                ),
            )
            .primary_key(["id"])
            .option("bucket", "1")
            .build()
            .unwrap(),
    );
    let path = "memory:/c_delete_dedup_not_null";
    let io = memory_file_io();
    setup_table_dirs(&io, path);
    let table = Table::new(
        io,
        Identifier::new("db", "dedup"),
        path.into(),
        dedup_schema,
        None,
    );
    unsafe {
        let handle = wrap_table(table);
        let builder = paimon_table_new_write_builder(handle);
        let writer = paimon_write_builder_new_write(builder.write_builder);
        let (mut array, mut schema) =
            export_batch_to_ffi(make_batch(vec![7, 8], vec!["alice", "bob"]));
        assert!(paimon_table_write_write_arrow_batch(
            writer.write,
            (&mut **array as *mut FFI_ArrowArray).cast(),
            (&mut **schema as *mut FFI_ArrowSchema).cast(),
        )
        .is_null());
        commit_writer(builder.write_builder, writer.write);

        let writer = paimon_write_builder_new_write(builder.write_builder);
        // Null/short partition fails before Arrow import -> caller retains Arrow ownership.
        let (mut bad_arr, mut bad_sch) = export_batch_to_ffi(make_batch(vec![7], vec!["x"]));
        for (ptr, len) in [(ptr::null(), 0_usize), ([0_u8; 3].as_ptr(), 3)] {
            let err = paimon_table_write_delete_arrow_batch_with_bucket(
                writer.write,
                (&mut **bad_arr as *mut FFI_ArrowArray).cast(),
                (&mut **bad_sch as *mut FFI_ArrowSchema).cast(),
                ptr,
                len,
                0,
            );
            assert!(!err.is_null());
            assert_eq!((*err).code, PaimonErrorCode::InvalidInput as i32);
            assert!(bad_arr.release.is_some() && bad_sch.release.is_some());
            paimon_error_free(err);
        }
        drop((bad_arr, bad_sch));

        let nullable = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", ArrowDataType::Int32, true),
            ArrowField::new("name", ArrowDataType::Utf8, true),
        ]));
        let mk_null = |id: Option<i32>, name: Option<&str>| {
            RecordBatch::try_new(
                nullable.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![id])),
                    Arc::new(StringArray::from(vec![name])),
                ],
            )
            .unwrap()
        };
        let (mut a, mut s) = export_batch_to_ffi(mk_null(None, Some("x")));
        let err = paimon_table_write_delete_arrow_batch(
            writer.write,
            (&mut **a as *mut FFI_ArrowArray).cast(),
            (&mut **s as *mut FFI_ArrowSchema).cast(),
        );
        assert!(!err.is_null());
        paimon_error_free(err);

        let (mut a, mut s) = export_batch_to_ffi(mk_null(Some(7), None));
        assert!(paimon_table_write_delete_arrow_batch(
            writer.write,
            (&mut **a as *mut FFI_ArrowArray).cast(),
            (&mut **s as *mut FFI_ArrowSchema).cast(),
        )
        .is_null());
        let (mut a, mut s) = export_batch_to_ffi(mk_null(Some(8), None));
        let empty_part = [0_u8; 12];
        assert!(paimon_table_write_delete_arrow_batch_with_bucket(
            writer.write,
            (&mut **a as *mut FFI_ArrowArray).cast(),
            (&mut **s as *mut FFI_ArrowSchema).cast(),
            empty_part.as_ptr(),
            empty_part.len(),
            0,
        )
        .is_null());
        commit_writer(builder.write_builder, writer.write);
        assert!(read_rows_ffi(handle).is_empty());
        paimon_write_builder_free(builder.write_builder);
        unwrap_table(handle);
    }

    // 2. Partitioned table with non-leading `pt`: delete_with_bucket validates source partition
    //    (mismatched / wrong-arity / truncated 4-byte incl. empty batch -> InvalidInput).
    let part_schema = TableSchema::new(
        0,
        &Schema::builder()
            .column("id", DataType::Int(IntType::with_nullable(false)))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .column(
                "pt",
                DataType::VarChar(
                    VarCharType::with_nullable(false, VarCharType::MAX_LENGTH).unwrap(),
                ),
            )
            .partition_keys(["pt"])
            .primary_key(["id", "pt"])
            .option("bucket", "4")
            .build()
            .unwrap(),
    );
    let json = CString::new(serde_json::to_string(&part_schema).unwrap()).unwrap();
    let path = "memory:/c_delete_partitioned";
    let io = memory_file_io();
    setup_table_dirs(&io, path);
    let table = Table::new(
        io,
        Identifier::new("db", "part_t"),
        path.into(),
        part_schema,
        None,
    );
    let arrow_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("name", ArrowDataType::Utf8, true),
        ArrowField::new("pt", ArrowDataType::Utf8, false),
    ]));
    let mk_part = |name: &str, pt: &str| {
        RecordBatch::try_new(
            arrow_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(StringArray::from(vec![name])),
                Arc::new(StringArray::from(vec![pt])),
            ],
        )
        .unwrap()
    };
    let (row_p1, row_p2) = (mk_part("alice", "p1"), mk_part("bob", "p2"));
    let scan_table = table.clone();
    unsafe {
        let router = paimon_bucket_router_new_from_schema_json(json.as_ptr());
        let (mut a, mut s) = export_batch_to_ffi(row_p1.project(&[0]).unwrap());
        let mut bucket = -1;
        assert!(paimon_bucket_router_route_arrow(
            router.router,
            (&mut **a as *mut FFI_ArrowArray).cast(),
            (&mut **s as *mut FFI_ArrowSchema).cast(),
            &mut bucket,
            1
        )
        .is_null());
        paimon_bucket_router_free(router.router);

        let handle = wrap_table(table);
        let builder = paimon_table_new_write_builder(handle);
        let writer = paimon_write_builder_new_write(builder.write_builder);
        for b in [&row_p1, &row_p2] {
            let (mut a, mut s) = export_batch_to_ffi(b.clone());
            assert!(paimon_table_write_write_arrow_batch_with_bucket(
                writer.write,
                (&mut **a as *mut FFI_ArrowArray).cast(),
                (&mut **s as *mut FFI_ArrowSchema).cast(),
                bucket,
            )
            .is_null());
        }
        commit_writer(builder.write_builder, writer.write);

        let plan = crate::runtime()
            .block_on(scan_table.new_read_builder().new_scan().plan())
            .unwrap();
        let (mut p1_bytes, mut p2_bytes) = (Vec::new(), Vec::new());
        for split in plan.splits() {
            match split.partition().get_string(0).unwrap() {
                "p1" => p1_bytes = split.partition().to_serialized_bytes(),
                "p2" => p2_bytes = split.partition().to_serialized_bytes(),
                _ => unreachable!(),
            }
        }

        let writer = paimon_write_builder_new_write(builder.write_builder);
        for (batch, bad) in [
            (row_p1.clone(), p2_bytes.as_slice()),
            (row_p1.clone(), &[0_u8; 12][..]),
            (row_p1.clone(), &[0_u8, 0, 0, 1][..]),
            (
                RecordBatch::new_empty(row_p1.schema()),
                &[0_u8, 0, 0, 1][..],
            ),
        ] {
            let (mut a, mut s) = export_batch_to_ffi(batch);
            let err = paimon_table_write_delete_arrow_batch_with_bucket(
                writer.write,
                (&mut **a as *mut FFI_ArrowArray).cast(),
                (&mut **s as *mut FFI_ArrowSchema).cast(),
                bad.as_ptr(),
                bad.len(),
                bucket,
            );
            assert!(!err.is_null());
            assert_eq!((*err).code, PaimonErrorCode::InvalidInput as i32);
            paimon_error_free(err);
        }
        let (mut a, mut s) = export_batch_to_ffi(row_p1);
        assert!(paimon_table_write_delete_arrow_batch_with_bucket(
            writer.write,
            (&mut **a as *mut FFI_ArrowArray).cast(),
            (&mut **s as *mut FFI_ArrowSchema).cast(),
            p1_bytes.as_ptr(),
            p1_bytes.len(),
            bucket,
        )
        .is_null());
        commit_writer(builder.write_builder, writer.write);
        assert_eq!(read_rows_ffi(handle), vec![(7, "bob".into())]);

        let writer = paimon_write_builder_new_write(builder.write_builder);
        let (mut a, mut s) = export_batch_to_ffi(row_p2);
        assert!(paimon_table_write_delete_arrow_batch(
            writer.write,
            (&mut **a as *mut FFI_ArrowArray).cast(),
            (&mut **s as *mut FFI_ArrowSchema).cast(),
        )
        .is_null());
        commit_writer(builder.write_builder, writer.write);
        assert!(read_rows_ffi(handle).is_empty());

        paimon_write_builder_free(builder.write_builder);
        unwrap_table(handle);
    }
}

#[test]
fn test_write_arrow_batch_moves_ffi_structs() {
    let path = "memory:/test_write_arrow_batch_moves_ffi_structs";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let wb = paimon_table_new_write_builder(handle).write_builder;
        let tw = paimon_write_builder_new_write(wb).write;
        let (array, schema) = export_batch_to_ffi(make_batch(vec![1], vec!["a"]));

        let err = paimon_table_write_write_arrow_batch(
            tw,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(err.is_null());
        assert!(array.is_released(), "import must clear ArrowArray.release");
        assert!(
            schema.release.is_none(),
            "import must clear ArrowSchema.release"
        );

        paimon_table_write_free(tw);
        paimon_write_builder_free(wb);
        unwrap_table(handle);
    }
}

#[test]
fn test_write_arrow_batch_rejects_table_schema_mismatch() {
    let path = "memory:/test_write_arrow_batch_rejects_table_schema_mismatch";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let wb = paimon_table_new_write_builder(handle).write_builder;
        let tw = paimon_write_builder_new_write(wb).write;
        let (array, schema) = export_batch_to_ffi(make_type_mismatch_batch(vec!["1"], vec!["a"]));

        let err = paimon_table_write_write_arrow_batch(
            tw,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(!err.is_null(), "schema mismatch must be rejected");
        paimon_error_free(err);

        paimon_table_write_free(tw);
        paimon_write_builder_free(wb);
        unwrap_table(handle);
    }
}

#[test]
fn test_write_arrow_batch_rejects_null_for_not_null_field() {
    let path = "memory:/test_write_arrow_batch_rejects_null_for_not_null_field";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        not_null_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let wb = paimon_table_new_write_builder(handle).write_builder;
        let tw = paimon_write_builder_new_write(wb).write;
        let (array, schema) = export_batch_to_ffi(make_nullable_id_batch(vec![None], vec!["a"]));

        let err = paimon_table_write_write_arrow_batch(
            tw,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(!err.is_null(), "NULL must be rejected for a NOT NULL field");
        paimon_error_free(err);

        paimon_table_write_free(tw);
        paimon_write_builder_free(wb);
        unwrap_table(handle);
    }
}

#[test]
fn test_write_arrow_batch_rejects_invalid_root_arrays_without_aborting() {
    const CHILD_ENV: &str = "PAIMON_C_INVALID_ROOT_CHILD";
    if let Ok(mode) = std::env::var(CHILD_ENV) {
        let path = format!("memory:/test_invalid_root_{mode}");
        let file_io = memory_file_io();
        setup_table_dirs(&file_io, &path);
        let table = Table::new(
            file_io,
            Identifier::new("default", "test"),
            path,
            simple_table_schema(),
            None,
        );
        let handle = unsafe { wrap_table(table) };

        unsafe {
            let wb = paimon_table_new_write_builder(handle).write_builder;
            let tw = paimon_write_builder_new_write(wb).write;
            let (array, schema) = if mode == "non_struct" {
                let array = Int32Array::from(vec![1]);
                export_array_to_ffi(&array)
            } else {
                let fields =
                    vec![Arc::new(ArrowField::new("id", ArrowDataType::Int32, false))].into();
                let array = StructArray::new(
                    fields,
                    vec![Arc::new(Int32Array::from(vec![1]))],
                    Some(NullBuffer::new_null(1)),
                );
                export_array_to_ffi(&array)
            };
            let err = paimon_table_write_write_arrow_batch(
                tw,
                (&**array) as *const FFI_ArrowArray as *mut c_void,
                (&**schema) as *const FFI_ArrowSchema as *mut c_void,
            );
            assert!(!err.is_null(), "invalid root array must return an error");
            paimon_error_free(err);
            paimon_table_write_free(tw);
            paimon_write_builder_free(wb);
            unwrap_table(handle);
        }
        return;
    }

    for mode in ["non_struct", "nullable_struct"] {
        assert!(
            run_current_test_in_child(
                "tests::test_write_arrow_batch_rejects_invalid_root_arrays_without_aborting",
                CHILD_ENV,
                mode,
            ),
            "{mode} input must return an error instead of aborting the process"
        );
    }
}

#[test]
fn test_commit_rejects_messages_from_another_table() {
    let file_io = memory_file_io();
    let source_path = "memory:/test_commit_provenance_source";
    let target_path = "memory:/test_commit_provenance_target";
    setup_table_dirs(&file_io, source_path);
    setup_table_dirs(&file_io, target_path);
    let source = Table::new(
        file_io.clone(),
        Identifier::new("default", "source"),
        source_path.to_string(),
        simple_table_schema(),
        None,
    );
    let target = Table::new(
        file_io,
        Identifier::new("default", "target"),
        target_path.to_string(),
        simple_table_schema(),
        None,
    );
    let source_handle = unsafe { wrap_table(source) };
    let target_handle = unsafe { wrap_table(target) };

    unsafe {
        let source_wb = paimon_table_new_write_builder(source_handle).write_builder;
        let source_tw = paimon_write_builder_new_write(source_wb).write;
        let (array, schema) = export_batch_to_ffi(make_batch(vec![1], vec!["a"]));
        let err = paimon_table_write_write_arrow_batch(
            source_tw,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(err.is_null());
        let messages = paimon_table_write_prepare_commit(source_tw).messages;

        let target_wb = paimon_table_new_write_builder(target_handle).write_builder;
        let target_commit = paimon_write_builder_new_commit(target_wb).commit;
        let err = paimon_table_commit_commit(target_commit, messages);
        assert!(
            !err.is_null(),
            "a committer must reject messages prepared for another table"
        );
        paimon_error_free(err);

        paimon_commit_messages_free(messages);
        paimon_table_commit_free(target_commit);
        paimon_write_builder_free(target_wb);
        paimon_table_write_free(source_tw);
        paimon_write_builder_free(source_wb);
        unwrap_table(target_handle);
        unwrap_table(source_handle);
    }
}

#[test]
fn test_commit_rejects_messages_from_different_builder_identity() {
    let path = "memory:/test_commit_builder_provenance";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let writer_wb = paimon_table_new_write_builder(handle).write_builder;
        let tw = paimon_write_builder_new_write(writer_wb).write;
        let (array, schema) = export_batch_to_ffi(make_batch(vec![1], vec!["a"]));
        let err = paimon_table_write_write_arrow_batch(
            tw,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(err.is_null());
        let messages = paimon_table_write_prepare_commit(tw).messages;

        let other_wb = paimon_table_new_write_builder(handle).write_builder;
        let wrong_commit = paimon_write_builder_new_commit(other_wb).commit;
        let err = paimon_table_commit_commit(wrong_commit, messages);
        assert!(
            !err.is_null(),
            "messages from another commit_user must be rejected"
        );
        paimon_error_free(err);

        let correct_commit = paimon_write_builder_new_commit(writer_wb).commit;
        let err = paimon_table_commit_commit(correct_commit, messages);
        assert!(err.is_null(), "rejected messages must remain reusable");

        paimon_commit_messages_free(messages);
        paimon_table_commit_free(correct_commit);
        paimon_table_commit_free(wrong_commit);
        paimon_write_builder_free(other_wb);
        paimon_table_write_free(tw);
        paimon_write_builder_free(writer_wb);
        unwrap_table(handle);
    }
}

#[test]
fn test_fixed_commit_rejects_mismatched_overwrite_mode() {
    let path = "memory:/test_fixed_commit_overwrite_mode";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        partitioned_postpone_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };
    let commit_user = CString::new("fixed-overwrite-mode-job").unwrap();

    unsafe {
        let append_wb = paimon_table_new_postpone_fixed_bucket_write_builder_with_commit_user(
            handle,
            commit_user.as_ptr(),
        )
        .write_builder;
        let (array, schema) =
            export_batch_to_ffi(make_postpone_bucket_plan_batch(vec!["p"], vec![1]));
        assert!(paimon_postpone_fixed_bucket_write_builder_with_bucket_plan(
            append_wb,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        )
        .is_null());
        let tw = paimon_postpone_fixed_bucket_write_builder_new_write(append_wb).write;
        let (array, schema) = export_batch_to_ffi(make_partitioned_write_batch(
            vec!["p"],
            vec![1],
            vec!["append"],
        ));
        assert!(paimon_postpone_fixed_bucket_table_write_write_arrow_batch(
            tw,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        )
        .is_null());
        let messages = paimon_postpone_fixed_bucket_table_write_prepare_commit(tw).messages;

        let overwrite_wb = paimon_table_new_postpone_fixed_bucket_write_builder_with_commit_user(
            handle,
            commit_user.as_ptr(),
        )
        .write_builder;
        assert!(paimon_postpone_fixed_bucket_write_builder_with_overwrite(overwrite_wb).is_null());
        let commit = paimon_postpone_fixed_bucket_write_builder_new_commit(overwrite_wb).commit;
        let error = paimon_postpone_fixed_bucket_table_commit_commit(commit, messages);
        assert!(!error.is_null());
        assert!(error_message(error).contains("different overwrite mode"));
        paimon_error_free(error);

        assert!(crate::runtime()
            .block_on(SnapshotManager::new(file_io, path.to_string()).get_latest_snapshot())
            .unwrap()
            .is_none());

        paimon_postpone_fixed_bucket_table_commit_free(commit);
        paimon_postpone_fixed_bucket_write_builder_free(overwrite_wb);
        paimon_postpone_fixed_bucket_commit_messages_free(messages);
        paimon_postpone_fixed_bucket_table_write_free(tw);
        paimon_postpone_fixed_bucket_write_builder_free(append_wb);
        unwrap_table(handle);
    }
}

#[test]
fn test_commit_messages_live_until_explicit_free() {
    const CHILD_ENV: &str = "PAIMON_C_MESSAGES_LIFETIME_CHILD";
    if std::env::var_os(CHILD_ENV).is_some() {
        let path = "memory:/test_commit_messages_lifetime";
        let file_io = memory_file_io();
        setup_table_dirs(&file_io, path);
        let table = Table::new(
            file_io,
            Identifier::new("default", "test"),
            path.to_string(),
            simple_table_schema(),
            None,
        );
        let handle = unsafe { wrap_table(table) };

        unsafe {
            let wb = paimon_table_new_write_builder(handle).write_builder;
            let tw = paimon_write_builder_new_write(wb).write;
            let (array, schema) = export_batch_to_ffi(make_batch(vec![1], vec!["a"]));
            let err = paimon_table_write_write_arrow_batch(
                tw,
                (&**array) as *const FFI_ArrowArray as *mut c_void,
                (&**schema) as *const FFI_ArrowSchema as *mut c_void,
            );
            assert!(err.is_null());
            let messages = paimon_table_write_prepare_commit(tw).messages;
            let commit = paimon_write_builder_new_commit(wb).commit;
            let err = paimon_table_commit_commit(commit, messages);
            assert!(err.is_null());

            paimon_commit_messages_free(messages);
            paimon_table_commit_free(commit);
            paimon_table_write_free(tw);
            paimon_write_builder_free(wb);
            unwrap_table(handle);
        }
        return;
    }

    assert!(
        run_current_test_in_child(
            "tests::test_commit_messages_live_until_explicit_free",
            CHILD_ENV,
            "1",
        ),
        "commit must not destroy a handle that callers are required to free"
    );
}

#[test]
fn test_caller_supplied_commit_identity_is_shared_and_persisted() {
    let path = "memory:/test_caller_supplied_commit_identity";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };
    let commit_user = CString::new("doris-load-job-42").unwrap();

    unsafe {
        let writer_wb =
            paimon_table_new_write_builder_with_commit_user(handle, commit_user.as_ptr())
                .write_builder;
        let committer_wb =
            paimon_table_new_write_builder_with_commit_user(handle, commit_user.as_ptr())
                .write_builder;
        let tw = paimon_write_builder_new_write(writer_wb).write;
        let (array, schema) = export_batch_to_ffi(make_batch(vec![1], vec!["a"]));
        let err = paimon_table_write_write_arrow_batch(
            tw,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(err.is_null());
        let messages = paimon_table_write_prepare_commit(tw).messages;
        let commit = paimon_write_builder_new_commit(committer_wb).commit;
        let err = paimon_table_commit_commit_with_identifier(commit, messages, 42);
        assert!(err.is_null());

        let retry_wb =
            paimon_table_new_write_builder_with_commit_user(handle, commit_user.as_ptr())
                .write_builder;
        let retry_commit = paimon_write_builder_new_commit(retry_wb).commit;
        let err = paimon_table_commit_filter_and_commit_with_identifier(retry_commit, messages, 42);
        assert!(
            err.is_null(),
            "retrying the same identity must be idempotent"
        );

        paimon_commit_messages_free(messages);
        paimon_table_commit_free(retry_commit);
        paimon_write_builder_free(retry_wb);
        paimon_table_commit_free(commit);
        paimon_table_write_free(tw);
        paimon_write_builder_free(committer_wb);
        paimon_write_builder_free(writer_wb);
        unwrap_table(handle);
    }

    let snapshot = crate::runtime()
        .block_on(SnapshotManager::new(file_io, path.to_string()).get_latest_snapshot())
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.commit_user(), "doris-load-job-42");
    assert_eq!(snapshot.commit_identifier(), 42);
    assert_eq!(snapshot.id(), 1, "retry must not create another snapshot");
}

#[test]
fn test_commit_messages_merge_preserves_all_writer_files() {
    let path = "memory:/test_commit_messages_merge";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };
    let commit_user = CString::new("distributed-job-7").unwrap();

    unsafe {
        let wb1 = paimon_table_new_write_builder_with_commit_user(handle, commit_user.as_ptr())
            .write_builder;
        let wb2 = paimon_table_new_write_builder_with_commit_user(handle, commit_user.as_ptr())
            .write_builder;
        let tw1 = paimon_write_builder_new_write(wb1).write;
        let tw2 = paimon_write_builder_new_write(wb2).write;

        for (tw, ids, names) in [(tw1, vec![1], vec!["a"]), (tw2, vec![2], vec!["b"])] {
            let (array, schema) = export_batch_to_ffi(make_batch(ids, names));
            let err = paimon_table_write_write_arrow_batch(
                tw,
                (&**array) as *const FFI_ArrowArray as *mut c_void,
                (&**schema) as *const FFI_ArrowSchema as *mut c_void,
            );
            assert!(err.is_null());
        }

        let messages1 = paimon_table_write_prepare_commit(tw1).messages;
        let messages2 = paimon_table_write_prepare_commit(tw2).messages;
        let err = paimon_commit_messages_merge(messages1, messages2);
        assert!(err.is_null());

        let commit = paimon_write_builder_new_commit(wb1).commit;
        let err = paimon_table_commit_commit_with_identifier(commit, messages1, 7);
        assert!(err.is_null());
        assert_eq!(
            read_rows_ffi(handle),
            vec![(1, "a".into()), (2, "b".into())]
        );

        paimon_commit_messages_free(messages2);
        paimon_commit_messages_free(messages1);
        paimon_table_commit_free(commit);
        paimon_table_write_free(tw2);
        paimon_table_write_free(tw1);
        paimon_write_builder_free(wb2);
        paimon_write_builder_free(wb1);
        unwrap_table(handle);
    }
}

#[test]
fn test_postpone_bucket_plan_arrow_ownership_on_errors() {
    let path = "memory:/test_postpone_bucket_plan_arrow_ownership";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        partitioned_postpone_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let (mut array, mut schema) =
            export_batch_to_ffi(make_postpone_bucket_plan_batch(vec!["p"], vec![1]));
        let error = paimon_postpone_fixed_bucket_write_builder_with_bucket_plan(
            ptr::null_mut(),
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(!error.is_null());
        assert!(!array.is_released());
        assert!(schema.release.is_some());
        paimon_error_free(error);
        ManuallyDrop::drop(array.as_mut());
        ManuallyDrop::drop(schema.as_mut());

        let fixed = paimon_table_new_postpone_fixed_bucket_write_builder(handle).write_builder;
        let (array, schema) =
            export_batch_to_ffi(make_postpone_bucket_plan_batch(vec!["p"], vec![0]));
        let error = paimon_postpone_fixed_bucket_write_builder_with_bucket_plan(
            fixed,
            (&**array) as *const FFI_ArrowArray as *mut c_void,
            (&**schema) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(!error.is_null());
        assert!(array.is_released());
        assert!(schema.release.is_none());
        paimon_error_free(error);

        paimon_postpone_fixed_bucket_write_builder_free(fixed);
        unwrap_table(handle);
    }
}

#[test]
fn test_distributed_postpone_writers_share_bucket_plan() {
    let path = "memory:/test_distributed_postpone_bucket_plan";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        partitioned_postpone_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };
    let commit_user = CString::new("distributed-postpone-job").unwrap();

    unsafe {
        let normal = paimon_table_new_write_builder(handle);
        assert!(normal.error.is_null());
        assert!(!normal.write_builder.is_null());
        paimon_write_builder_free(normal.write_builder);

        let fixed = paimon_table_new_postpone_fixed_bucket_write_builder(handle);
        assert!(fixed.error.is_null());
        assert!(!fixed.write_builder.is_null());
        let write = paimon_postpone_fixed_bucket_write_builder_new_write(fixed.write_builder);
        assert!(write.error.is_null());
        assert!(!write.write.is_null());
        paimon_postpone_fixed_bucket_table_write_free(write.write);
        paimon_postpone_fixed_bucket_write_builder_free(fixed.write_builder);

        let wb1 = paimon_table_new_postpone_fixed_bucket_write_builder_with_commit_user(
            handle,
            commit_user.as_ptr(),
        )
        .write_builder;
        let wb2 = paimon_table_new_postpone_fixed_bucket_write_builder_with_commit_user(
            handle,
            commit_user.as_ptr(),
        )
        .write_builder;

        for wb in [wb1, wb2] {
            assert!(paimon_postpone_fixed_bucket_write_builder_with_overwrite(wb).is_null());
            let (array, schema) = export_batch_to_ffi(make_postpone_bucket_plan_batch(
                vec!["p1", "p2"],
                vec![3, 3],
            ));
            let error = paimon_postpone_fixed_bucket_write_builder_with_bucket_plan(
                wb,
                (&**array) as *const FFI_ArrowArray as *mut c_void,
                (&**schema) as *const FFI_ArrowSchema as *mut c_void,
            );
            assert!(error.is_null());
        }

        let tw1 = paimon_postpone_fixed_bucket_write_builder_new_write(wb1).write;
        let tw2 = paimon_postpone_fixed_bucket_write_builder_new_write(wb2).write;
        for (tw, partitions, ids, names) in [
            (tw1, vec!["p1"], vec![1], vec!["a"]),
            (
                tw2,
                vec!["p2", "p2", "p2", "p2"],
                vec![2, 3, 4, 5],
                vec!["b", "c", "d", "e"],
            ),
        ] {
            let (array, schema) =
                export_batch_to_ffi(make_partitioned_write_batch(partitions, ids, names));
            let error = paimon_postpone_fixed_bucket_table_write_write_arrow_batch(
                tw,
                (&**array) as *const FFI_ArrowArray as *mut c_void,
                (&**schema) as *const FFI_ArrowSchema as *mut c_void,
            );
            assert!(error.is_null());
        }

        let messages1 = paimon_postpone_fixed_bucket_table_write_prepare_commit(tw1).messages;
        let messages2 = paimon_postpone_fixed_bucket_table_write_prepare_commit(tw2).messages;
        for messages in [messages1, messages2] {
            let state = &*((*messages).inner as *const PostponeFixedBucketCommitMessagesState);
            assert!(!state.messages.is_empty());
            assert!(state
                .messages
                .iter()
                .all(|message| message.total_buckets == Some(3)));
        }
        let error = paimon_postpone_fixed_bucket_commit_messages_merge(messages1, messages2);
        assert!(error.is_null());
        let commit = paimon_postpone_fixed_bucket_write_builder_new_commit(wb1).commit;
        let error = paimon_postpone_fixed_bucket_table_commit_commit(commit, messages1);
        assert!(error.is_null());
        let snapshot = crate::runtime()
            .block_on(
                SnapshotManager::new(table_ref(handle).file_io().clone(), path.to_string())
                    .get_latest_snapshot(),
            )
            .unwrap()
            .unwrap();
        assert_eq!(snapshot.commit_kind(), &CommitKind::OVERWRITE);

        paimon_postpone_fixed_bucket_table_commit_free(commit);
        paimon_postpone_fixed_bucket_commit_messages_free(messages2);
        paimon_postpone_fixed_bucket_commit_messages_free(messages1);
        paimon_postpone_fixed_bucket_table_write_free(tw2);
        paimon_postpone_fixed_bucket_table_write_free(tw1);
        paimon_postpone_fixed_bucket_write_builder_free(wb2);
        paimon_postpone_fixed_bucket_write_builder_free(wb1);
        unwrap_table(handle);
    }
}

#[test]
fn test_distributed_postpone_writers_reject_overlapping_bucket_ownership() {
    let path = "memory:/test_distributed_postpone_overlapping_ownership";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        partitioned_postpone_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };
    let commit_user = CString::new("overlapping-postpone-job").unwrap();

    unsafe {
        let wb1 = paimon_table_new_postpone_fixed_bucket_write_builder_with_commit_user(
            handle,
            commit_user.as_ptr(),
        )
        .write_builder;
        let wb2 = paimon_table_new_postpone_fixed_bucket_write_builder_with_commit_user(
            handle,
            commit_user.as_ptr(),
        )
        .write_builder;
        for wb in [wb1, wb2] {
            let (array, schema) =
                export_batch_to_ffi(make_postpone_bucket_plan_batch(vec!["p"], vec![1]));
            assert!(paimon_postpone_fixed_bucket_write_builder_with_bucket_plan(
                wb,
                (&**array) as *const FFI_ArrowArray as *mut c_void,
                (&**schema) as *const FFI_ArrowSchema as *mut c_void,
            )
            .is_null());
        }

        let tw1 = paimon_postpone_fixed_bucket_write_builder_new_write(wb1).write;
        let tw2 = paimon_postpone_fixed_bucket_write_builder_new_write(wb2).write;
        for (tw, name) in [(tw1, "first"), (tw2, "second")] {
            let (array, schema) =
                export_batch_to_ffi(make_partitioned_write_batch(vec!["p"], vec![1], vec![name]));
            assert!(paimon_postpone_fixed_bucket_table_write_write_arrow_batch(
                tw,
                (&**array) as *const FFI_ArrowArray as *mut c_void,
                (&**schema) as *const FFI_ArrowSchema as *mut c_void,
            )
            .is_null());
        }

        let messages1 = paimon_postpone_fixed_bucket_table_write_prepare_commit(tw1).messages;
        let messages2 = paimon_postpone_fixed_bucket_table_write_prepare_commit(tw2).messages;
        let error = paimon_postpone_fixed_bucket_commit_messages_merge(messages1, messages2);
        assert!(error.is_null());
        let commit = paimon_postpone_fixed_bucket_write_builder_new_commit(wb1).commit;
        let error = paimon_postpone_fixed_bucket_table_commit_commit(commit, messages1);
        assert!(!error.is_null());
        assert!(error_message(error).contains("writer ownership conflict for bucket 0"));
        paimon_error_free(error);

        paimon_postpone_fixed_bucket_table_commit_free(commit);
        paimon_postpone_fixed_bucket_commit_messages_free(messages2);
        paimon_postpone_fixed_bucket_commit_messages_free(messages1);
        paimon_postpone_fixed_bucket_table_write_free(tw2);
        paimon_postpone_fixed_bucket_table_write_free(tw1);
        paimon_postpone_fixed_bucket_write_builder_free(wb2);
        paimon_postpone_fixed_bucket_write_builder_free(wb1);
        unwrap_table(handle);
    }
}
#[test]
fn test_write_multiple_batches() {
    let path = "memory:/test_write_multi_batch";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let wb_result = paimon_table_new_write_builder(handle);
        let wb = wb_result.write_builder;

        let tw_result = paimon_write_builder_new_write(wb);
        let tw = tw_result.write;

        for (ids, names) in [(vec![1], vec!["a"]), (vec![2], vec!["b"])] {
            let batch = make_batch(ids, names);
            let (ab, sb) = export_batch_to_ffi(batch);
            let err = paimon_table_write_write_arrow_batch(
                tw,
                (&**ab) as *const FFI_ArrowArray as *mut c_void,
                (&**sb) as *const FFI_ArrowSchema as *mut c_void,
            );
            assert!(err.is_null());
        }

        let pc_result = paimon_table_write_prepare_commit(tw);
        assert!(pc_result.error.is_null());

        let tc_result = paimon_write_builder_new_commit(wb);
        let tc = tc_result.commit;
        let err = paimon_table_commit_commit(tc, pc_result.messages);
        assert!(err.is_null());
        paimon_commit_messages_free(pc_result.messages);

        let rows = read_rows_ffi(handle);
        assert_eq!(rows, vec![(1, "a".into()), (2, "b".into())]);

        paimon_table_commit_free(tc);
        paimon_table_write_free(tw);
        paimon_write_builder_free(wb);
        unwrap_table(handle);
    }
}

#[test]
fn test_commit_empty_messages_noop() {
    let path = "memory:/test_commit_empty";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let wb_result = paimon_table_new_write_builder(handle);
        let wb = wb_result.write_builder;

        let tw_result = paimon_write_builder_new_write(wb);
        let tw = tw_result.write;
        let pc_result = paimon_table_write_prepare_commit(tw);
        assert!(pc_result.error.is_null());
        assert!(!pc_result.messages.is_null());

        let tc_result = paimon_write_builder_new_commit(wb);
        let tc = tc_result.commit;
        let err = paimon_table_commit_commit(tc, pc_result.messages);
        assert!(err.is_null());
        paimon_commit_messages_free(pc_result.messages);

        let rows = read_rows_ffi(handle);
        assert!(rows.is_empty());

        paimon_table_commit_free(tc);
        paimon_table_write_free(tw);
        paimon_write_builder_free(wb);
        unwrap_table(handle);
    }
}

#[test]
fn test_write_overwrite_mode() {
    let path = "memory:/test_write_overwrite";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        // First commit: write [1, 2]
        {
            let wb_result = paimon_table_new_write_builder(handle);
            let wb = wb_result.write_builder;
            let tw_result = paimon_write_builder_new_write(wb);
            let tw = tw_result.write;

            let batch = make_batch(vec![1, 2], vec!["a", "b"]);
            let (ab, sb) = export_batch_to_ffi(batch);
            paimon_table_write_write_arrow_batch(
                tw,
                (&**ab) as *const FFI_ArrowArray as *mut c_void,
                (&**sb) as *const FFI_ArrowSchema as *mut c_void,
            );

            let pc = paimon_table_write_prepare_commit(tw);
            let tc_result = paimon_write_builder_new_commit(wb);
            paimon_table_commit_commit(tc_result.commit, pc.messages);
            paimon_commit_messages_free(pc.messages);

            paimon_table_commit_free(tc_result.commit);
            paimon_table_write_free(tw);
            paimon_write_builder_free(wb);
        }

        // Second commit with overwrite: write [3, 4]
        {
            let wb_result = paimon_table_new_write_builder(handle);
            let wb = wb_result.write_builder;

            let err = paimon_write_builder_with_overwrite(wb);
            assert!(err.is_null());

            let tw_result = paimon_write_builder_new_write(wb);
            let tw = tw_result.write;

            let batch = make_batch(vec![3, 4], vec!["c", "d"]);
            let (ab, sb) = export_batch_to_ffi(batch);
            paimon_table_write_write_arrow_batch(
                tw,
                (&**ab) as *const FFI_ArrowArray as *mut c_void,
                (&**sb) as *const FFI_ArrowSchema as *mut c_void,
            );

            let pc = paimon_table_write_prepare_commit(tw);
            let tc_result = paimon_write_builder_new_commit(wb);
            paimon_table_commit_overwrite(tc_result.commit, pc.messages);
            paimon_commit_messages_free(pc.messages);

            paimon_table_commit_free(tc_result.commit);
            paimon_table_write_free(tw);
            paimon_write_builder_free(wb);
        }

        let rows = read_rows_ffi(handle);
        assert_eq!(rows, vec![(3, "c".into()), (4, "d".into())]);

        unwrap_table(handle);
    }
}

#[test]
fn test_truncate_table() {
    let path = "memory:/test_truncate";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        // Write some data first
        {
            let wb_result = paimon_table_new_write_builder(handle);
            let wb = wb_result.write_builder;
            let tw_result = paimon_write_builder_new_write(wb);
            let tw = tw_result.write;
            let batch = make_batch(vec![1, 2], vec!["a", "b"]);
            let (ab, sb) = export_batch_to_ffi(batch);
            paimon_table_write_write_arrow_batch(
                tw,
                (&**ab) as *const FFI_ArrowArray as *mut c_void,
                (&**sb) as *const FFI_ArrowSchema as *mut c_void,
            );
            let pc = paimon_table_write_prepare_commit(tw);
            let tc_result = paimon_write_builder_new_commit(wb);
            paimon_table_commit_commit(tc_result.commit, pc.messages);
            paimon_commit_messages_free(pc.messages);
            paimon_table_commit_free(tc_result.commit);
            paimon_table_write_free(tw);
            paimon_write_builder_free(wb);
        }

        // Truncate
        {
            let wb_result = paimon_table_new_write_builder(handle);
            let wb = wb_result.write_builder;
            let tc_result = paimon_write_builder_new_commit(wb);
            let err = paimon_table_commit_truncate_table(tc_result.commit);
            assert!(err.is_null());
            paimon_table_commit_free(tc_result.commit);
            paimon_write_builder_free(wb);
        }

        let rows = read_rows_ffi(handle);
        assert!(rows.is_empty());

        unwrap_table(handle);
    }
}

#[test]
fn test_abort_commit() {
    let path = "memory:/test_abort";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let wb_result = paimon_table_new_write_builder(handle);
        let wb = wb_result.write_builder;

        let tw_result = paimon_write_builder_new_write(wb);
        let tw = tw_result.write;

        let batch = make_batch(vec![1], vec!["a"]);
        let (ab, sb) = export_batch_to_ffi(batch);
        let err = paimon_table_write_write_arrow_batch(
            tw,
            (&**ab) as *const FFI_ArrowArray as *mut c_void,
            (&**sb) as *const FFI_ArrowSchema as *mut c_void,
        );
        assert!(err.is_null());

        let pc_result = paimon_table_write_prepare_commit(tw);
        assert!(pc_result.error.is_null());

        let tc_result = paimon_write_builder_new_commit(wb);
        let tc = tc_result.commit;
        let err = paimon_table_commit_abort(tc, pc_result.messages);
        assert!(err.is_null());
        paimon_commit_messages_free(pc_result.messages);

        let rows = read_rows_ffi(handle);
        assert!(rows.is_empty());

        paimon_table_commit_free(tc);
        paimon_table_write_free(tw);
        paimon_write_builder_free(wb);
        unwrap_table(handle);
    }
}

#[test]
fn test_null_pointer_handling() {
    unsafe {
        let result = paimon_table_new_write_builder(ptr::null());
        assert!(!result.error.is_null());
        assert!(result.write_builder.is_null());
        paimon_error_free(result.error);

        let result = paimon_table_new_postpone_fixed_bucket_write_builder(ptr::null());
        assert!(!result.error.is_null());
        assert!(result.write_builder.is_null());
        paimon_error_free(result.error);

        let result = paimon_write_builder_new_write(ptr::null());
        assert!(!result.error.is_null());
        assert!(result.write.is_null());
        paimon_error_free(result.error);

        let result = paimon_postpone_fixed_bucket_write_builder_new_write(ptr::null());
        assert!(!result.error.is_null());
        assert!(result.write.is_null());
        paimon_error_free(result.error);

        let error = paimon_write_builder_with_resources(ptr::null_mut(), ptr::null());
        assert!(!error.is_null());
        paimon_error_free(error);

        let error =
            paimon_postpone_fixed_bucket_write_builder_with_resources(ptr::null_mut(), ptr::null());
        assert!(!error.is_null());
        paimon_error_free(error);

        let result = paimon_write_builder_new_commit(ptr::null());
        assert!(!result.error.is_null());
        assert!(result.commit.is_null());
        paimon_error_free(result.error);

        let result = paimon_postpone_fixed_bucket_write_builder_new_commit(ptr::null());
        assert!(!result.error.is_null());
        assert!(result.commit.is_null());
        paimon_error_free(result.error);

        let err = paimon_postpone_fixed_bucket_write_builder_with_bucket_plan(
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        );
        assert!(!err.is_null());
        paimon_error_free(err);

        let err =
            paimon_table_write_write_arrow_batch(ptr::null_mut(), ptr::null_mut(), ptr::null_mut());
        assert!(!err.is_null());
        paimon_error_free(err);

        let err = paimon_postpone_fixed_bucket_table_write_write_arrow_batch(
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
        );
        assert!(!err.is_null());
        paimon_error_free(err);

        let result = paimon_table_write_prepare_commit(ptr::null_mut());
        assert!(!result.error.is_null());
        assert!(result.messages.is_null());
        paimon_error_free(result.error);

        let result = paimon_postpone_fixed_bucket_table_write_prepare_commit(ptr::null_mut());
        assert!(!result.error.is_null());
        assert!(result.messages.is_null());
        paimon_error_free(result.error);

        let err = paimon_table_commit_commit(ptr::null(), ptr::null_mut());
        assert!(!err.is_null());
        paimon_error_free(err);

        let err = paimon_postpone_fixed_bucket_table_commit_commit(ptr::null(), ptr::null_mut());
        assert!(!err.is_null());
        paimon_error_free(err);

        paimon_write_builder_free(ptr::null_mut());
        paimon_table_write_free(ptr::null_mut());
        paimon_table_commit_free(ptr::null_mut());
        paimon_commit_messages_free(ptr::null_mut());
        paimon_postpone_fixed_bucket_write_builder_free(ptr::null_mut());
        paimon_postpone_fixed_bucket_table_write_free(ptr::null_mut());
        paimon_postpone_fixed_bucket_table_commit_free(ptr::null_mut());
        paimon_postpone_fixed_bucket_commit_messages_free(ptr::null_mut());
    }
}

#[test]
fn test_two_commits_same_builder() {
    let path = "memory:/test_two_commits";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let wb_result = paimon_table_new_write_builder(handle);
        let wb = wb_result.write_builder;

        // First commit
        {
            let tw_result = paimon_write_builder_new_write(wb);
            let tw = tw_result.write;
            let batch = make_batch(vec![1], vec!["a"]);
            let (ab, sb) = export_batch_to_ffi(batch);
            paimon_table_write_write_arrow_batch(
                tw,
                (&**ab) as *const FFI_ArrowArray as *mut c_void,
                (&**sb) as *const FFI_ArrowSchema as *mut c_void,
            );
            let pc = paimon_table_write_prepare_commit(tw);
            let tc_result = paimon_write_builder_new_commit(wb);
            paimon_table_commit_commit(tc_result.commit, pc.messages);
            paimon_commit_messages_free(pc.messages);
            paimon_table_commit_free(tc_result.commit);
            paimon_table_write_free(tw);
        }

        // Second commit with same builder
        {
            let tw_result = paimon_write_builder_new_write(wb);
            let tw = tw_result.write;
            let batch = make_batch(vec![2], vec!["b"]);
            let (ab, sb) = export_batch_to_ffi(batch);
            paimon_table_write_write_arrow_batch(
                tw,
                (&**ab) as *const FFI_ArrowArray as *mut c_void,
                (&**sb) as *const FFI_ArrowSchema as *mut c_void,
            );
            let pc = paimon_table_write_prepare_commit(tw);
            let tc_result = paimon_write_builder_new_commit(wb);
            paimon_table_commit_commit(tc_result.commit, pc.messages);
            paimon_commit_messages_free(pc.messages);
            paimon_table_commit_free(tc_result.commit);
            paimon_table_write_free(tw);
        }

        paimon_write_builder_free(wb);

        let rows = read_rows_ffi(handle);
        assert_eq!(rows, vec![(1, "a".into()), (2, "b".into())]);

        unwrap_table(handle);
    }
}

// =========================================================================
//  Vector search tests (materialized reads)
// =========================================================================
//
// Two storage shapes are exercised end-to-end through the C `execute_read`
// terminal, each compared against an independent core Rust
// `GlobalIndexResultReadBuilder::read()` reference:
//
//   * A primary-key vector table backed by a real vindex IVF-flat ANN segment
//     built in-process (bucket-local ANN search, residual filter supported).
//   * A data-evolution (append) vector table whose global index is produced by
//     the public `new_global_index_build_builder().with_index_type(...).execute()` path.
//
// Both fixtures live entirely on the in-memory FileIO, so no temp dirs or
// on-disk schema files are needed: the written data file keeps `schema_id == 0`,
// matching the table, so the read path never reloads a schema from disk.
//
// The materialized stream carries the user table columns plus a unified
// `__paimon_search_score` Float32 column; row order is best-first.

use arrow_array::builder::{FixedSizeListBuilder, Float32Builder, ListBuilder};
use arrow_array::Float32Array;
use bytes::Bytes;
use futures::TryStreamExt;
use paimon::io::FileIO;
use paimon::spec::{
    DataFileMeta, Datum, FloatType, GlobalIndexMeta, IndexFileMeta, Predicate, PredicateBuilder,
    VectorType,
};
use paimon::table::{CommitMessage, TableCommit};

use paimon_vindex_core::index::{VectorIndexConfig, VectorIndexTrainer, VectorIndexWriter};
use paimon_vindex_core::io::PosWriter;

/// Unified score column materialized by `execute_read` (Float32).
const SCORE_COLUMN: &str = "__paimon_search_score";
/// Vector dimension for the primary-key fixtures.
const PK_DIM: usize = 4;
/// Primary-key vector column name (shared by both storage fixtures).
const VECTOR_COLUMN: &str = "embedding";
/// vindex index type used for both the PK ANN segment and the DE global index.
const INDEX_TYPE: &str = "ivf-flat";

// --- Primary-key vector fixture ------------------------------------------

/// Table options routing searches into the primary-key vector branch. A single
/// bucket keeps one data file; `deletion-vectors.enabled` satisfies the residual
/// guard (`with_filter`) without any row actually being deleted.
fn pk_vector_options() -> Vec<(String, String)> {
    vec![
        ("bucket".to_string(), "1".to_string()),
        ("deletion-vectors.enabled".to_string(), "true".to_string()),
        (
            "pk-vector.index.columns".to_string(),
            VECTOR_COLUMN.to_string(),
        ),
        (
            format!("fields.{VECTOR_COLUMN}.pk-vector.index.type"),
            INDEX_TYPE.to_string(),
        ),
        (
            format!("fields.{VECTOR_COLUMN}.pk-vector.distance.metric"),
            "l2".to_string(),
        ),
    ]
}

/// Primary-key schema `(id INT PRIMARY KEY, embedding VECTOR<FLOAT>)`.
fn pk_vector_schema() -> TableSchema {
    let mut builder = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            VECTOR_COLUMN,
            DataType::Vector(
                VectorType::try_new(true, PK_DIM as u32, DataType::Float(FloatType::new()))
                    .unwrap(),
            ),
        )
        .primary_key(["id"]);
    for (k, v) in pk_vector_options() {
        builder = builder.option(k, v);
    }
    TableSchema::new(0, &builder.build().unwrap())
}

/// Arrow batch matching the PK schema: `id` (== physical position) plus a
/// `FixedSizeList<Float32>` vector column.
fn pk_data_batch(vectors: &[[f32; PK_DIM]]) -> RecordBatch {
    let ids: Vec<i32> = (0..vectors.len() as i32).collect();
    let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut vector_builder = FixedSizeListBuilder::new(Float32Builder::new(), PK_DIM as i32)
        .with_field(element_field.clone());
    for vector in vectors {
        for &value in vector {
            vector_builder.values().append_value(value);
        }
        vector_builder.append(true);
    }
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new(
            VECTOR_COLUMN,
            ArrowDataType::FixedSizeList(element_field, PK_DIM as i32),
            true,
        ),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)) as ArrayRef,
            Arc::new(vector_builder.finish()) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Encode one Java `DataOutput#writeUTF` value (u16-BE length + modified UTF-8),
/// as `PkVectorSourceMeta` expects.
fn java_write_utf(s: &str) -> Vec<u8> {
    let mut body = Vec::new();
    for c in s.encode_utf16() {
        if (0x0001..=0x007F).contains(&c) {
            body.push(c as u8);
        } else if c > 0x07FF {
            body.push(0xE0 | (c >> 12) as u8);
            body.push(0x80 | ((c >> 6) & 0x3F) as u8);
            body.push(0x80 | (c & 0x3F) as u8);
        } else {
            body.push(0xC0 | (c >> 6) as u8);
            body.push(0x80 | (c & 0x3F) as u8);
        }
    }
    let mut out = (body.len() as u16).to_be_bytes().to_vec();
    out.extend_from_slice(&body);
    out
}

/// Assemble the `_SOURCE_META` frame the way Java `PkVectorSourceMeta` writes it:
/// `i32-BE version=1`, `i32-BE data_level`, `i32-BE count`, then per source file a
/// `writeUTF` name and an `i64-BE` row count.
fn source_meta_bytes(data_level: i32, files: &[(&str, i64)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&1i32.to_be_bytes());
    out.extend_from_slice(&data_level.to_be_bytes());
    out.extend_from_slice(&(files.len() as i32).to_be_bytes());
    for (name, rows) in files {
        out.extend_from_slice(&java_write_utf(name));
        out.extend_from_slice(&rows.to_be_bytes());
    }
    out
}

/// Build a real vindex IVF-flat ANN segment over `vectors` (label == physical
/// position) and write it into `{table}/index/{file_name}`. `nlist = 1` keeps the
/// single inverted list exhaustive, so the search is exact.
async fn write_ann_segment(
    file_io: &FileIO,
    table_location: &str,
    file_name: &str,
    vectors: &[[f32; PK_DIM]],
) -> u64 {
    let n = vectors.len();
    let flat: Vec<f32> = vectors.iter().flat_map(|v| v.iter().copied()).collect();
    let ids: Vec<i64> = (0..n as i64).collect();

    let native_options = HashMap::from([
        ("index.type".to_string(), "ivf_flat".to_string()),
        ("dimension".to_string(), PK_DIM.to_string()),
        ("nlist".to_string(), "1".to_string()),
        ("metric".to_string(), "l2".to_string()),
    ]);
    let config = VectorIndexConfig::from_options(&native_options).unwrap();
    let training = VectorIndexTrainer::train(config, &flat, n).unwrap();
    let mut writer = VectorIndexWriter::new(training);
    writer.add_vectors(&ids, &flat, n).unwrap();
    let mut bytes = Vec::new();
    {
        let mut output = PosWriter::new(&mut bytes);
        writer.write(&mut output).unwrap();
    }

    let index_dir = format!("{}/index", table_location.trim_end_matches('/'));
    file_io.mkdirs(&index_dir).await.unwrap();
    let index_path = format!("{index_dir}/{file_name}");
    let file_size = bytes.len() as u64;
    file_io
        .new_output(&index_path)
        .unwrap()
        .write(Bytes::from(bytes))
        .await
        .unwrap();
    file_size
}

/// Build a complete, self-contained primary-key vector table over `vectors` on
/// the in-memory FileIO: write a real data file, apply the two PK-vector
/// constraints to its meta (compacted, non-level-0; Java source-meta frame),
/// build+commit a real vindex ANN segment, and return the opened table.
fn build_pk_vector_table(path: &str, vectors: &[[f32; PK_DIM]]) -> Table {
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "pkvector"),
        path.to_string(),
        pk_vector_schema(),
        None,
    );

    crate::runtime().block_on(async {
        // Automatic compaction reloads the schema from storage after committing.
        file_io
            .new_output(&table.schema_manager().schema_path(table.schema().id()))
            .unwrap()
            .write(serde_json::to_vec(table.schema()).unwrap().into())
            .await
            .unwrap();
        // Write a real data file via the public write path to obtain a genuine
        // DataFileMeta (name, row count, stats, file size).
        let write_builder = table.new_write_builder();
        let mut writer = write_builder.new_write().unwrap();
        writer
            .write_arrow_batch(&pk_data_batch(vectors))
            .await
            .unwrap();
        let write_messages = writer.prepare_commit().await.unwrap();
        assert_eq!(write_messages.len(), 1, "single bucket -> one message");
        let written = &write_messages[0];
        assert_eq!(written.new_files.len(), 1, "single data file expected");
        let base_meta = written.new_files[0].clone();
        let bucket = written.bucket;
        let partition = written.partition.clone();
        let data_file_name = base_meta.file_name.clone();
        let row_count = base_meta.row_count;

        // Constraint 1: only a compacted, non-level-0 file backs the PK-vector
        // index. Pin first_row_id = 0 so global row id == physical position.
        let indexed_meta = DataFileMeta {
            level: 1,
            file_source: Some(1),
            first_row_id: Some(0),
            ..base_meta
        };

        // Build and persist the real vindex ANN segment.
        let index_file_name = "vector-ivf-flat-pk-c.index".to_string();
        let index_file_size = write_ann_segment(&file_io, path, &index_file_name, vectors).await;

        // Constraint 2: GlobalIndexMeta.source_meta is the Java PkVectorSourceMeta
        // frame naming the backing data file in ordinal order.
        let vector_field_id = table
            .schema()
            .fields()
            .iter()
            .find(|f| f.name() == VECTOR_COLUMN)
            .expect("vector field present")
            .id();
        let index_file = IndexFileMeta {
            index_type: INDEX_TYPE.to_string(),
            file_name: index_file_name,
            file_size: i64::try_from(index_file_size).unwrap(),
            row_count,
            deletion_vectors_ranges: None,
            external_path: None,
            global_index_meta: Some(GlobalIndexMeta {
                row_range_start: 0,
                row_range_end: row_count - 1,
                index_field_id: vector_field_id,
                extra_field_ids: None,
                source_meta: Some(source_meta_bytes(
                    indexed_meta.level,
                    &[(&data_file_name, row_count)],
                )),
                index_meta: None,
            }),
        };

        // Commit the indexed data file together with the ANN segment.
        let mut message = CommitMessage::new(partition, bucket, vec![indexed_meta]);
        message.new_index_files = vec![index_file];
        TableCommit::new(table.clone(), "pkvector-c".to_string())
            .commit(vec![message])
            .await
            .unwrap();
    });

    table
}

/// Empty primary-key vector table (options set, no data): the PK branch resolves
/// but the plan is empty, so a search returns an empty (EOF) stream.
fn build_pk_vector_table_empty(path: &str) -> Table {
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    Table::new(
        file_io,
        Identifier::new("default", "pkvector_empty"),
        path.to_string(),
        pk_vector_schema(),
        None,
    )
}

/// Fixture: distances 1 < 41 < 67 < 181; top-3 = rows 0, 4, 5.
fn pk_fixture_smoke() -> ([f32; PK_DIM], Vec<[f32; PK_DIM]>) {
    let query = [9.0, 0.0, 0.0, 0.0];
    let vectors = vec![
        [10.0, 0.0, 0.0, 0.0],
        [0.0, 10.0, 0.0, 0.0],
        [0.0, 0.0, 10.0, 0.0],
        [0.0, 0.0, 0.0, 10.0],
        [5.0, 5.0, 0.0, 0.0],
        [1.0, 1.0, 1.0, 1.0],
    ];
    (query, vectors)
}

/// Residual fixture: unfiltered top-3 = [0, 1, 2]; with `id >= 3` the top-3
/// becomes [4, 5, 3], disjoint from the unfiltered set.
fn pk_fixture_residual() -> ([f32; PK_DIM], Vec<[f32; PK_DIM]>) {
    let query = [10.0, 0.0, 0.0, 0.0];
    let vectors = vec![
        [10.0, 0.0, 0.0, 0.0], // pos 0 -> 0
        [9.0, 0.0, 0.0, 0.0],  // pos 1 -> 1
        [8.0, 0.0, 0.0, 0.0],  // pos 2 -> 4
        [5.0, 0.0, 0.0, 0.0],  // pos 3 -> 25
        [7.0, 0.0, 0.0, 0.0],  // pos 4 -> 9
        [6.0, 0.0, 0.0, 0.0],  // pos 5 -> 16
    ];
    (query, vectors)
}

// --- Data-evolution (append) vector fixture ------------------------------

/// Options enabling the data-evolution global-index vindex build/search path.
fn append_vector_options() -> HashMap<String, String> {
    HashMap::from([
        ("row-tracking.enabled".to_string(), "true".to_string()),
        ("data-evolution.enabled".to_string(), "true".to_string()),
        ("global-index.enabled".to_string(), "true".to_string()),
        (
            "global-index.row-count-per-shard".to_string(),
            "10".to_string(),
        ),
        ("ivf-flat.dimension".to_string(), "2".to_string()),
        // Single inverted list keeps the ANN search exhaustive (exact, stable
        // ordering), so the C result matches the Rust reference deterministically.
        ("ivf-flat.nlist".to_string(), "1".to_string()),
    ])
}

/// Arrow batch for the DE table: `id` INT plus an `embedding` `List<Float32>`.
fn append_vector_batch(ids: Vec<i32>, vectors: Vec<[f32; 2]>) -> RecordBatch {
    let element_field = Arc::new(ArrowField::new("element", ArrowDataType::Float32, true));
    let mut vector_builder =
        ListBuilder::new(Float32Builder::new()).with_field(element_field.clone());
    for vector in vectors {
        for value in vector {
            vector_builder.values().append_value(value);
        }
        vector_builder.append(true);
    }
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowDataType::Int32, false),
        ArrowField::new("embedding", ArrowDataType::List(element_field), true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)) as ArrayRef,
            Arc::new(vector_builder.finish()) as ArrayRef,
        ],
    )
    .unwrap()
}

/// Build a data-evolution vector table: write vectors via the public write path,
/// then build the global vindex index via `new_global_index_build_builder`.
fn build_append_vector_table(path: &str) -> Table {
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .options(append_vector_options())
        .build()
        .unwrap();
    let table = Table::new(
        file_io,
        Identifier::new("default", "devector"),
        path.to_string(),
        TableSchema::new(0, &schema),
        None,
    );

    crate::runtime().block_on(async {
        let write_builder = table.new_write_builder();
        let mut writer = write_builder.new_write().unwrap();
        writer
            .write_arrow_batch(&append_vector_batch(
                vec![0, 1, 2, 3, 4, 5],
                vec![
                    [1.0, 0.0],
                    [0.0, 1.0],
                    [0.9, 0.1],
                    [0.1, 0.9],
                    [0.8, 0.2],
                    [0.2, 0.8],
                ],
            ))
            .await
            .unwrap();
        let messages = writer.prepare_commit().await.unwrap();
        write_builder.new_commit().commit(messages).await.unwrap();

        let built = table
            .new_global_index_build_builder()
            .with_index_type(INDEX_TYPE)
            .with_index_column("embedding")
            .execute()
            .await
            .unwrap();
        assert!(built > 0, "DE fixture must build at least one index shard");
    });

    table
}

// --- Shared harness: core Rust reference + C read bridges ----------------

/// Import one `paimon_arrow_batch` (Arrow C Data Interface) into a RecordBatch,
/// mirroring `collect_rows`: take ownership of the FFI structs via `ptr::read`,
/// hand the array to `from_ffi`, then neutralize the originals so the caller's
/// `paimon_arrow_batch_free` release is a no-op. The imported schema's memory is
/// released when the local `ffi_schema` drops at the end of this call.
unsafe fn import_batch(batch: &paimon_arrow_batch) -> RecordBatch {
    let ffi_array = ptr::read(batch.array as *const FFI_ArrowArray);
    let ffi_schema = ptr::read(batch.schema as *const FFI_ArrowSchema);
    let data = arrow_array::ffi::from_ffi(ffi_array, &ffi_schema).unwrap();
    ptr::write(batch.array as *mut FFI_ArrowArray, FFI_ArrowArray::empty());
    ptr::write(
        batch.schema as *mut FFI_ArrowSchema,
        FFI_ArrowSchema::empty(),
    );
    RecordBatch::from(StructArray::from(data))
}

/// `(id INT32, score FLOAT32)` pairs from a materialized search batch. Panics if
/// the unified score column is missing, pinning the read contract.
fn batch_id_score_pairs(batch: &RecordBatch) -> Vec<(i32, f32)> {
    let ids = batch
        .column_by_name("id")
        .expect("id column present")
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("id is Int32");
    let score_idx = batch
        .schema()
        .index_of(SCORE_COLUMN)
        .expect("unified score column present");
    let scores = batch
        .column(score_idx)
        .as_any()
        .downcast_ref::<Float32Array>()
        .expect("score is Float32");
    (0..batch.num_rows())
        .map(|i| (ids.value(i), scores.value(i)))
        .collect()
}

/// Core Rust reference: run `execute_read` and return (row count, score-column
/// present) — the shape the C path is compared against. Runs on the global
/// runtime.
fn rust_execute_read_rows(
    table: &Table,
    column: &str,
    query: Vec<f32>,
    limit: usize,
) -> (usize, bool) {
    crate::runtime().block_on(async {
        let mut builder = table.new_vector_search_builder();
        builder
            .with_vector_column(column)
            .with_query_vector(query)
            .with_limit(limit);
        let mut stream = async { builder.execute().await?.new_read_builder().read().await }
            .await
            .unwrap();
        let (mut rows, mut has_score) = (0usize, false);
        while let Some(b) = stream.try_next().await.unwrap() {
            rows += b.num_rows();
            has_score |= b.schema().index_of(SCORE_COLUMN).is_ok();
        }
        (rows, has_score)
    })
}

/// Core Rust reference: sorted `(id, score)` pairs materialized by `execute_read`.
fn rust_execute_read_pairs(
    table: &Table,
    column: &str,
    query: Vec<f32>,
    limit: usize,
    filter: Option<Predicate>,
) -> Vec<(i32, f32)> {
    crate::runtime().block_on(async {
        let mut builder = table.new_vector_search_builder();
        builder
            .with_vector_column(column)
            .with_query_vector(query)
            .with_limit(limit);
        if let Some(f) = filter {
            builder.with_filter(f);
        }
        let mut stream = async { builder.execute().await?.new_read_builder().read().await }
            .await
            .unwrap();
        let mut pairs = Vec::new();
        while let Some(b) = stream.try_next().await.unwrap() {
            pairs.extend(batch_id_score_pairs(&b));
        }
        pairs.sort_by_key(|p| p.0);
        pairs
    })
}

/// Build a `>=` predicate on an integer column via the public C predicate API.
unsafe fn build_predicate_ge(
    table: *const paimon_table,
    column: &str,
    int_val: i32,
) -> *mut paimon_predicate {
    let col = CString::new(column).unwrap();
    let datum = paimon_datum {
        tag: 3,
        int_val: int_val as i64,
        double_val: 0.0,
        str_data: ptr::null(),
        str_len: 0,
        int_val2: 0,
        uint_val: 0,
        uint_val2: 0,
    };
    let result = paimon_predicate_greater_or_equal(table, col.as_ptr(), datum);
    assert!(result.error.is_null());
    result.predicate
}

/// Construct + configure a C vector-search builder (column, query, limit, and an
/// optional filter that `with_filter` consumes on success). The caller drives the
/// terminal and frees the builder.
unsafe fn c_vector_builder(
    handle: *const paimon_table,
    column: &str,
    query: &[f32],
    limit: usize,
    filter: *mut paimon_predicate,
) -> *mut paimon_vector_search_builder {
    let builder = c_vector_query(handle, column, query);
    assert!(paimon_vector_search_builder_with_limit(builder, limit).is_null());
    if !filter.is_null() {
        assert!(paimon_vector_search_builder_with_filter(builder, filter).is_null());
    }
    builder
}

unsafe fn c_vector_query(
    handle: *const paimon_table,
    column: &str,
    query: &[f32],
) -> *mut paimon_vector_search_builder {
    let builder_result = paimon_table_new_vector_search_builder(handle);
    assert!(builder_result.error.is_null());
    let builder = builder_result.builder;

    let col = CString::new(column).unwrap();
    assert!(paimon_vector_search_builder_with_vector_column(builder, col.as_ptr()).is_null());
    assert!(
        paimon_vector_search_builder_with_query_vector(builder, query.as_ptr(), query.len())
            .is_null()
    );
    builder
}

/// C path: run `execute_read` on a configured builder, drain the reader, and
/// return (row count, score-column present). Frees the builder and reader.
unsafe fn c_execute_read_rows(builder: *mut paimon_vector_search_builder) -> (usize, bool) {
    let result = paimon_vector_search_builder_execute_read(builder);
    paimon_vector_search_builder_free(builder);
    assert!(result.error.is_null(), "execute_read should not error");
    assert!(!result.reader.is_null());

    let mut rows = 0usize;
    let mut has_score = false;
    loop {
        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        if next.batch.array.is_null() {
            break; // EOF
        }
        let batch = import_batch(&next.batch);
        rows += batch.num_rows();
        has_score |= batch.schema().index_of(SCORE_COLUMN).is_ok();
        paimon_arrow_batch_free(next.batch);
    }
    paimon_record_batch_reader_free(result.reader);
    (rows, has_score)
}

/// C path: sorted `(id, score)` pairs materialized by a configured builder's
/// `execute_read`. Frees the builder and reader.
unsafe fn c_execute_read_pairs(builder: *mut paimon_vector_search_builder) -> Vec<(i32, f32)> {
    let result = paimon_vector_search_builder_execute_read(builder);
    paimon_vector_search_builder_free(builder);
    assert!(result.error.is_null(), "execute_read should not error");
    assert!(!result.reader.is_null());

    let mut pairs = Vec::new();
    loop {
        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        if next.batch.array.is_null() {
            break; // EOF
        }
        let batch = import_batch(&next.batch);
        pairs.extend(batch_id_score_pairs(&batch));
        paimon_arrow_batch_free(next.batch);
    }
    paimon_record_batch_reader_free(result.reader);
    pairs.sort_by_key(|p| p.0);
    pairs
}

/// Read a `paimon_error`'s UTF-8 message.
unsafe fn error_message(err: *mut paimon_error) -> String {
    let bytes = &(*err).message;
    let slice = std::slice::from_raw_parts(bytes.data, bytes.len);
    String::from_utf8_lossy(slice).to_string()
}

// --- Tests ----------------------------------------------------------------

#[test]
fn vector_search_pk_table_read_matches_rust() {
    let path = "memory:/vsearch_pk_read";
    let (query, vectors) = pk_fixture_smoke();
    let table = build_pk_vector_table(path, &vectors);

    // Independent core reference: row count + score column presence and the
    // materialized (id, score) pairs.
    let (rust_rows, rust_has_score) =
        rust_execute_read_rows(&table, VECTOR_COLUMN, query.to_vec(), 3);
    let rust_pairs = rust_execute_read_pairs(&table, VECTOR_COLUMN, query.to_vec(), 3, None);
    assert_eq!(rust_rows, 3, "PK fixture top-3 must materialize 3 rows");
    assert!(
        rust_has_score,
        "reference must carry the unified score column"
    );

    let handle = unsafe { wrap_table(table) };
    unsafe {
        let builder = c_vector_builder(handle, VECTOR_COLUMN, &query, 3, ptr::null_mut());
        let (c_rows, c_has_score) = c_execute_read_rows(builder);
        assert_eq!(
            c_rows, rust_rows,
            "C row count must match the Rust reference"
        );
        assert_eq!(
            c_has_score, rust_has_score,
            "score-column presence must match"
        );

        let builder = c_vector_builder(handle, VECTOR_COLUMN, &query, 3, ptr::null_mut());
        let c_pairs = c_execute_read_pairs(builder);
        assert_eq!(c_pairs.len(), rust_pairs.len());
        for ((c_id, c_score), (r_id, r_score)) in c_pairs.iter().zip(&rust_pairs) {
            assert_eq!(c_id, r_id, "C row ids must match the Rust reference");
            assert!(
                (c_score - r_score).abs() < 1e-6,
                "score diverges: {c_score} vs {r_score}"
            );
        }
        unwrap_table(handle);
    }
}

const SPLIT_FIXTURE: &str = "../../crates/paimon/testdata/pkvector_split";
const SPLIT_FIXTURE_BUCKET_PATH: &str =
    "/tmp/pkvfixture/warehouse/default.db/pk_vector_split/bucket-0";

/// Stage the JAVA-PLANNED fixture into a temp dir and rewrite the absolute bucket
/// path the split embeds. See `crates/paimon/tests/pk_vector_bucket_split_read_test.rs`
/// for the fixture's provenance; the Rust suite covers its semantics, and this
/// staging exists so the C ABI is exercised over real Java-produced bytes once.
fn stage_split_fixture() -> (tempfile::TempDir, Table, Vec<Vec<u8>>) {
    fn copy_dir(src: &std::path::Path, dst: &std::path::Path) {
        std::fs::create_dir_all(dst).unwrap();
        for entry in std::fs::read_dir(src).unwrap() {
            let entry = entry.unwrap();
            let (from, to) = (entry.path(), dst.join(entry.file_name()));
            if from.is_dir() {
                copy_dir(&from, &to);
            } else {
                std::fs::copy(&from, &to).unwrap();
            }
        }
    }
    /// Rewrite one `writeUTF` string in place, length prefix included.
    fn rewrite(bytes: &[u8], from: &str, to: &str) -> Vec<u8> {
        let mut needle = (from.len() as u16).to_be_bytes().to_vec();
        needle.extend_from_slice(from.as_bytes());
        let at = bytes
            .windows(needle.len())
            .position(|w| w == needle)
            .expect("split bytes carry the generated bucket path");
        let mut out = Vec::with_capacity(bytes.len() + to.len());
        out.extend_from_slice(&bytes[..at]);
        out.extend_from_slice(&(to.len() as u16).to_be_bytes());
        out.extend_from_slice(to.as_bytes());
        out.extend_from_slice(&bytes[at + needle.len()..]);
        out
    }

    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(SPLIT_FIXTURE);
    let tmp = tempfile::tempdir().unwrap();
    let dst = tmp.path().join("table");
    copy_dir(&src.join("table"), &dst);

    let staged_bucket = format!("{}/bucket-0", dst.display());
    let mut splits = Vec::new();
    for entry in std::fs::read_dir(&src).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "bin") {
            splits.push(rewrite(
                &std::fs::read(&path).unwrap(),
                SPLIT_FIXTURE_BUCKET_PATH,
                &staged_bucket,
            ));
        }
    }
    assert!(!splits.is_empty());

    let location = format!("file://{}", dst.display());
    let file_io = paimon::io::FileIOBuilder::new("file").build().unwrap();
    let schema = crate::runtime()
        .block_on(paimon::table::SchemaManager::new(file_io.clone(), location.clone()).latest())
        .unwrap()
        .unwrap();
    let table = Table::new(
        file_io,
        Identifier::new("default", "pk_vector_split"),
        location,
        (*schema).clone(),
        None,
    );
    (tmp, table, splits)
}

/// Consume a common vector read's Arrow stream in relevance order.
unsafe fn vector_plan_pairs(
    result: crate::result::paimon_result_record_batch_reader,
) -> Vec<(i32, f32)> {
    assert!(
        result.error.is_null(),
        "{}",
        if result.error.is_null() {
            String::new()
        } else {
            error_message(result.error)
        }
    );
    let mut pairs = Vec::new();
    loop {
        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        if next.batch.array.is_null() {
            break;
        }
        pairs.extend(batch_id_score_pairs(&import_batch(&next.batch)));
        paimon_arrow_batch_free(next.batch);
    }
    paimon_record_batch_reader_free(result.reader);
    pairs
}

/// Decode before planning. Each handle owns its state independently, including
/// the Arrow stream after every planning/query handle has been freed.
#[cfg(not(target_os = "windows"))]
#[test]
fn vector_search_bucket_splits_read_the_java_planned_fixture() {
    let (_tmp, table, bytes) = stage_split_fixture();
    let handle = unsafe { wrap_table(table) };
    unsafe {
        let mut splits = Vec::new();
        for bytes in &bytes {
            let decoded =
                paimon_bucket_vector_search_split_deserialize(bytes.as_ptr(), bytes.len());
            assert!(decoded.error.is_null());
            splits.push(decoded.split);
        }
        drop(bytes);
        let builder = c_vector_builder(handle, "embedding", &[0.0, 0.0], 3, ptr::null_mut());
        let scan = paimon_vector_search_builder_new_scan(builder);
        let read = paimon_vector_search_builder_new_read(builder);
        assert!(scan.error.is_null() && read.error.is_null());
        paimon_vector_search_builder_free(builder);
        unwrap_table(handle);
        let ptrs: Vec<*const paimon_bucket_vector_search_split> =
            splits.iter().map(|&p| p as *const _).collect();
        let plan = paimon_vector_scan_plan_from_bucket_splits(scan.scan, ptrs.as_ptr(), ptrs.len());
        assert!(plan.error.is_null());
        for split in splits {
            paimon_bucket_vector_search_split_free(split);
        }
        paimon_vector_scan_free(scan.scan);
        // The same decoded plan can be read more than once without re-decoding.
        let first = vector_plan_pairs(paimon_vector_read_read(read.read, plan.plan));
        let stream = paimon_vector_read_read(read.read, plan.plan);
        paimon_vector_read_free(read.read);
        paimon_vector_plan_free(plan.plan);
        let pairs = vector_plan_pairs(stream);
        assert_eq!(pairs, first);
        assert_eq!(pairs.iter().map(|p| p.0).collect::<Vec<_>>(), vec![0, 1, 2]);
        for (got, want) in pairs.iter().map(|p| p.1).zip([1.0f32, 0.5, 0.2]) {
            assert!((got - want).abs() < 1e-4, "score {got} != {want}");
        }
    }
}

#[test]
fn vector_search_de_uses_the_common_scan_plan_read_api() {
    let table = build_append_vector_table("memory:/vector_plan_de");
    let expected = rust_execute_read_pairs(&table, "embedding", vec![1.0, 0.0], 2, None);
    unsafe {
        let handle = wrap_table(table);
        let builder = c_vector_builder(handle, "embedding", &[1.0, 0.0], 2, ptr::null_mut());
        let scan = paimon_vector_search_builder_new_scan(builder);
        let read = paimon_vector_search_builder_new_read(builder);
        assert!(scan.error.is_null() && read.error.is_null());
        paimon_vector_search_builder_free(builder);
        unwrap_table(handle);
        let plan = paimon_vector_scan_plan(scan.scan);
        assert!(plan.error.is_null());
        paimon_vector_scan_free(scan.scan);
        let stream = paimon_vector_read_read(read.read, plan.plan);
        paimon_vector_plan_free(plan.plan);
        paimon_vector_read_free(read.read);
        let mut actual = vector_plan_pairs(stream);
        actual.sort_by_key(|p| p.0);
        assert_eq!(actual, expected);
    }
}

#[test]
fn vector_search_split_decoder_rejects_invalid_buffers_without_a_builder() {
    unsafe {
        for (bytes, len) in [
            (ptr::null(), 0),
            (ptr::null(), 1),
            (b"x".as_ptr(), 0),
            (b"x".as_ptr(), usize::MAX),
        ] {
            let result = paimon_bucket_vector_search_split_deserialize(bytes, len);
            assert!(result.split.is_null());
            assert_eq!((*result.error).code, PaimonErrorCode::InvalidInput as i32);
            paimon_error_free(result.error);
        }
        for bytes in [vec![0xAB; 64], vec![0; 3]] {
            let result = paimon_bucket_vector_search_split_deserialize(bytes.as_ptr(), bytes.len());
            assert!(result.split.is_null() && !result.error.is_null());
            paimon_error_free(result.error);
        }
        paimon_bucket_vector_search_split_free(ptr::null_mut());
    }
}

#[test]
fn vector_search_plan_rejects_invalid_split_handles() {
    let table = build_append_vector_table("memory:/vector_plan_invalid_handles");
    unsafe {
        let handle = wrap_table(table);
        let builder = c_vector_builder(handle, "embedding", &[1.0, 0.0], 2, ptr::null_mut());
        let scan = paimon_vector_search_builder_new_scan(builder);
        assert!(scan.error.is_null());
        let zero = paimon_bucket_vector_search_split {
            inner: ptr::null_mut(),
        };
        let null_entry = [ptr::null()];
        let zero_entry = [&zero as *const _];
        for (splits, count) in [
            (ptr::null(), 0),
            (ptr::null(), 1),
            (null_entry.as_ptr(), 1),
            (zero_entry.as_ptr(), 1),
            (zero_entry.as_ptr(), usize::MAX),
        ] {
            let result = paimon_vector_scan_plan_from_bucket_splits(scan.scan, splits, count);
            assert!(result.plan.is_null() && !result.error.is_null());
            assert_eq!((*result.error).code, PaimonErrorCode::InvalidInput as i32);
            paimon_error_free(result.error);
        }
        paimon_vector_scan_free(scan.scan);
        paimon_vector_search_builder_free(builder);
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_factories_and_reads_reject_uninitialized_handles() {
    unsafe {
        let mut builder = paimon_vector_search_builder {
            inner: ptr::null_mut(),
        };
        let scan = paimon_vector_search_builder_new_scan(&builder);
        let read = paimon_vector_search_builder_new_read(&builder);
        let stream = paimon_vector_search_builder_execute_read(&mut builder);
        for error in [scan.error, read.error, stream.error] {
            assert!(!error.is_null());
            assert!(error_message(error).contains("not initialized"));
            paimon_error_free(error);
        }
        let scan = paimon_vector_scan {
            inner: ptr::null_mut(),
        };
        let plan = paimon_vector_scan_plan(&scan);
        assert!(plan.plan.is_null() && !plan.error.is_null());
        paimon_error_free(plan.error);
        let read = paimon_vector_read {
            inner: ptr::null_mut(),
        };
        let result = paimon_vector_read_read(&read, ptr::null());
        assert!(result.reader.is_null() && !result.error.is_null());
        paimon_error_free(result.error);
    }
}

fn legacy_and_encoded_variant_nulls(encoded: &paimon::variant::GenericVariant) -> StructArray {
    use arrow_array::BinaryArray;
    let ArrowDataType::Struct(fields) = paimon::arrow::variant_arrow_type() else {
        unreachable!()
    };
    // Both parent rows are physically valid. Only the first has a legacy empty payload.
    StructArray::new(
        fields,
        vec![
            Arc::new(BinaryArray::from_iter_values([&[][..], encoded.value()])),
            Arc::new(BinaryArray::from_iter_values([&[][..], encoded.metadata()])),
        ],
        None,
    )
}

#[test]
fn vector_reads_preserve_variant_sql_null_and_encoded_null() {
    use arrow_array::BinaryArray;
    use paimon::spec::VariantType;
    use paimon::variant::GenericVariant;

    let file_io = memory_file_io();
    let path = "memory:/vector_variant_nulls";
    setup_table_dirs(&file_io, path);
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(
            "embedding",
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        )
        .column("v", DataType::Variant(VariantType::new()))
        .options(append_vector_options())
        .build()
        .unwrap();
    let table = Table::new(
        file_io,
        Identifier::new("default", "vector_variant_nulls"),
        path.into(),
        TableSchema::new(0, &schema),
        None,
    );
    let encoded = GenericVariant::parse_json("null").unwrap();
    let variant = legacy_and_encoded_variant_nulls(&encoded);
    let mut columns = append_vector_batch(vec![0, 1], vec![[1.0, 0.0], [0.0, 1.0]])
        .columns()
        .to_vec();
    columns.push(Arc::new(variant));
    let batch = RecordBatch::try_new(
        paimon::arrow::build_target_arrow_schema(table.schema().fields()).unwrap(),
        columns,
    )
    .unwrap();
    write_data_rust(&table, &[batch]);
    let built = crate::runtime().block_on(async {
        table
            .new_global_index_build_builder()
            .with_index_type(INDEX_TYPE)
            .with_index_column("embedding")
            .execute()
            .await
            .unwrap()
    });
    assert!(built > 0);
    let query = [1.0, 0.0];
    let expected = rust_execute_read_pairs(&table, "embedding", query.to_vec(), 2, None);
    assert_eq!(
        expected.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [0, 1]
    );
    unsafe {
        let handle = wrap_table(table);
        for planned in [false, true] {
            let builder = c_vector_builder(handle, "embedding", &query, 2, ptr::null_mut());
            let cols = [c"v".as_ptr(), c"id".as_ptr(), ptr::null()];
            assert!(paimon_vector_search_builder_with_projection(builder, cols.as_ptr()).is_null());
            let result = if planned {
                let scan = paimon_vector_search_builder_new_scan(builder);
                let read = paimon_vector_search_builder_new_read(builder);
                assert!(scan.error.is_null() && read.error.is_null());
                let plan = paimon_vector_scan_plan(scan.scan);
                assert!(plan.error.is_null());
                let result = paimon_vector_read_read(read.read, plan.plan);
                paimon_vector_plan_free(plan.plan);
                paimon_vector_scan_free(scan.scan);
                paimon_vector_read_free(read.read);
                result
            } else {
                paimon_vector_search_builder_execute_read(builder)
            };
            paimon_vector_search_builder_free(builder);
            assert!(result.error.is_null());

            let mut pairs = Vec::new();
            loop {
                let next = paimon_record_batch_reader_next(result.reader);
                assert!(next.error.is_null());
                if next.batch.array.is_null() {
                    break;
                }
                let batch = import_batch(&next.batch);
                paimon_arrow_batch_free(next.batch);
                let names: Vec<_> = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect();
                assert_eq!(names, ["v", "id", SCORE_COLUMN]);
                let variants = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .unwrap();
                let payload = variants
                    .column(0)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                let metadata = variants
                    .column(1)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                for (row, (id, score)) in batch_id_score_pairs(&batch).into_iter().enumerate() {
                    assert_eq!(variants.is_valid(row), id == 1);
                    if id == 1 {
                        assert_eq!(payload.value(row), encoded.value());
                        assert_eq!(metadata.value(row), encoded.metadata());
                    }
                    pairs.push((id, score));
                }
            }
            paimon_record_batch_reader_free(result.reader);
            pairs.sort_by_key(|(id, _)| *id);
            assert_eq!(pairs, expected);
        }
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_append_table_read_matches_rust() {
    let path = "memory:/vsearch_append_read";
    let table = build_append_vector_table(path);
    let query = vec![1.0f32, 0.0];

    let (rust_rows, rust_has_score) = rust_execute_read_rows(&table, "embedding", query.clone(), 3);
    let rust_pairs = rust_execute_read_pairs(&table, "embedding", query.clone(), 3, None);
    assert!(rust_rows > 0, "DE fixture must materialize hits");
    assert!(
        rust_has_score,
        "reference must carry the unified score column"
    );

    let handle = unsafe { wrap_table(table) };
    unsafe {
        let builder = c_vector_builder(handle, "embedding", &query, 3, ptr::null_mut());
        let (c_rows, c_has_score) = c_execute_read_rows(builder);
        assert_eq!(
            c_rows, rust_rows,
            "C row count must match the Rust reference"
        );
        assert_eq!(
            c_has_score, rust_has_score,
            "score-column presence must match"
        );

        // The data-evolution global-index path does not promise a stable order
        // across two separate reads, so compare the (id, score) hits as an
        // id-keyed set rather than over-asserting an order neither read promises.
        let builder = c_vector_builder(handle, "embedding", &query, 3, ptr::null_mut());
        let c_pairs = c_execute_read_pairs(builder);
        assert_eq!(c_pairs.len(), rust_pairs.len());
        for ((c_id, c_score), (r_id, r_score)) in c_pairs.iter().zip(&rust_pairs) {
            assert_eq!(c_id, r_id, "C row ids must match the Rust reference set");
            assert!(
                (c_score - r_score).abs() < 1e-6,
                "score diverges: {c_score} vs {r_score}"
            );
        }
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_pk_distance_range_before_limit_and_invalid_bounds() {
    let (query, vectors) = pk_fixture_residual();
    let table = build_pk_vector_table("memory:/pk_distance_range", &vectors);
    unsafe {
        let handle = wrap_table(table);
        let builder = c_vector_query(handle, VECTOR_COLUMN, &query);
        assert!(paimon_vector_search_builder_with_distance_range(builder, &4.0, &9.0).is_null());
        // Invalid updates leave the previous closed interval intact.
        for err in [
            paimon_vector_search_builder_with_distance_range(ptr::null_mut(), &1.0, ptr::null()),
            paimon_vector_search_builder_with_distance_range(builder, ptr::null(), ptr::null()),
            paimon_vector_search_builder_with_distance_range(builder, &9.0, &4.0),
            paimon_vector_search_builder_with_distance_range(builder, &f64::NAN, ptr::null()),
            paimon_vector_search_builder_with_distance_range(builder, ptr::null(), &f64::INFINITY),
        ] {
            assert!(!err.is_null());
            assert_eq!((*err).code, PaimonErrorCode::InvalidInput as i32);
            paimon_error_free(err);
        }
        let hits = c_execute_read_pairs(builder);
        assert_eq!(hits.iter().map(|p| p.0).collect::<Vec<_>>(), [2, 4]);

        let builder = c_vector_builder(handle, VECTOR_COLUMN, &query, 1, ptr::null_mut());
        assert!(
            paimon_vector_search_builder_with_distance_range(builder, &4.0, ptr::null()).is_null()
        );
        let hits = c_execute_read_pairs(builder);
        assert_eq!(hits.iter().map(|p| p.0).collect::<Vec<_>>(), [2]);
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_de_distance_range_scored_and_planned_reads() {
    check_de_distance_range_reads(None, &[2, 4]);
}

#[test]
fn vector_search_de_distance_range_intersects_row_range_and_explicit_ids() {
    // The row range excludes 0, the explicit IDs exclude 2, and the distance excludes 3.
    check_de_distance_range_reads(Some(&[0, 3, 4]), &[4]);
}

fn check_de_distance_range_reads(include_row_ids: Option<&[i64]>, expected: &[i64]) {
    let table = build_append_vector_table("memory:/de_distance_range");
    unsafe {
        let handle = wrap_table(table);
        let builder = c_vector_query(handle, "embedding", &[1.0, 0.0]);
        let top_k_scan = paimon_vector_search_builder_new_scan(builder);
        assert!(top_k_scan.error.is_null());
        let top_k_plan = paimon_vector_scan_plan(top_k_scan.scan);
        assert!(top_k_plan.error.is_null());
        paimon_vector_scan_free(top_k_scan.scan);
        // Rows 0, 2 and 4 have a negative inner product at or below -0.75.
        assert!(
            paimon_vector_search_builder_with_distance_range(builder, ptr::null(), &-0.75)
                .is_null()
        );
        assert!(paimon_vector_search_builder_with_row_range(builder, 1, 5).is_null());
        if let Some(ids) = include_row_ids {
            let error =
                paimon_vector_search_builder_with_include_row_ids(builder, ids.as_ptr(), ids.len());
            assert!(error.is_null());
        }
        let result = paimon_vector_search_builder_execute_scored(builder);
        assert!(result.error.is_null());
        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null() && !next.batch.array.is_null());
        let batch = import_batch(&next.batch);
        paimon_arrow_batch_free(next.batch);
        let ids = batch
            .column_by_name("row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.values().as_ref(), expected);
        let eof = paimon_record_batch_reader_next(result.reader);
        assert!(eof.error.is_null() && eof.batch.array.is_null());
        paimon_record_batch_reader_free(result.reader);

        let scan = paimon_vector_search_builder_new_scan(builder);
        let read = paimon_vector_search_builder_new_read(builder);
        assert!(scan.error.is_null() && read.error.is_null());
        paimon_vector_search_builder_free(builder);
        unwrap_table(handle);
        let mismatch = paimon_vector_read_read(read.read, top_k_plan.plan);
        assert!(mismatch.reader.is_null() && !mismatch.error.is_null());
        assert!(error_message(mismatch.error).contains("with_distance_range before new_scan"));
        paimon_error_free(mismatch.error);
        paimon_vector_plan_free(top_k_plan.plan);
        let plan = paimon_vector_scan_plan(scan.scan);
        assert!(plan.error.is_null());
        let hits = vector_plan_pairs(paimon_vector_read_read(read.read, plan.plan));
        assert_eq!(
            hits.iter().map(|p| i64::from(p.0)).collect::<Vec<_>>(),
            expected
        );
        paimon_vector_plan_free(plan.plan);
        paimon_vector_scan_free(scan.scan);
        paimon_vector_read_free(read.read);
    }
}

#[test]
fn vector_search_execute_scored_honors_global_row_range() {
    let path = "memory:/vsearch_scored_row_range";
    let table = build_append_vector_table(path);
    let query = [1.0f32, 0.0];
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let builder = c_vector_builder(handle, "embedding", &query, 6, ptr::null_mut());
        let metric = CString::new("inner_product").unwrap();
        let error = paimon_vector_search_builder_with_distance_metric(builder, metric.as_ptr());
        assert!(error.is_null());
        let error = paimon_vector_search_builder_with_row_range(builder, 2, 4);
        assert!(error.is_null());
        let result = paimon_vector_search_builder_execute_scored(builder);
        paimon_vector_search_builder_free(builder);
        assert!(result.error.is_null());
        assert!(!result.reader.is_null());

        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        let batch = import_batch(&next.batch);
        paimon_arrow_batch_free(next.batch);
        let row_ids = batch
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
        assert_eq!(row_ids.len(), 3);
        assert_eq!(scores.len(), 3);
        let mut ids = row_ids.values().to_vec();
        ids.sort_unstable();
        assert_eq!(ids, vec![2, 3, 4]);

        let eof = paimon_record_batch_reader_next(result.reader);
        assert!(eof.error.is_null());
        assert!(eof.batch.array.is_null());
        paimon_record_batch_reader_free(result.reader);

        let builder = c_vector_builder(handle, "embedding", &query, 3, ptr::null_mut());
        let error = paimon_vector_search_builder_with_row_range(builder, 0, i64::MAX);
        assert!(error.is_null());
        let result = paimon_vector_search_builder_execute_scored(builder);
        assert!(result.error.is_null());
        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        assert_eq!(import_batch(&next.batch).num_rows(), 3);
        paimon_arrow_batch_free(next.batch);
        paimon_record_batch_reader_free(result.reader);
        let error = paimon_vector_search_builder_with_row_range(builder, 5, 4);
        assert!(!error.is_null());
        paimon_error_free(error);
        paimon_vector_search_builder_free(builder);

        let builder = c_vector_builder(handle, "embedding", &query, 3, ptr::null_mut());
        let wrong_metric = CString::new("l2").unwrap();
        let error =
            paimon_vector_search_builder_with_distance_metric(builder, wrong_metric.as_ptr());
        assert!(error.is_null());
        let result = paimon_vector_search_builder_execute_scored(builder);
        paimon_vector_search_builder_free(builder);
        assert!(!result.error.is_null());
        assert!(result.reader.is_null());
        paimon_error_free(result.error);
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_scored_intersects_scalar_filter_and_row_range() {
    let table = build_append_vector_table("memory:/vsearch_scored_filter_scope");
    let handle = unsafe { wrap_table(table) };
    unsafe {
        for (threshold, expected) in [(3, vec![3, 4]), (99, vec![])] {
            let predicate = build_predicate_ge(handle, "id", threshold);
            let builder = c_vector_builder(handle, "embedding", &[1.0, 0.0], 6, predicate);
            assert!(paimon_vector_search_builder_with_row_range(builder, 2, 4).is_null());
            let result = paimon_vector_search_builder_execute_scored(builder);
            paimon_vector_search_builder_free(builder);
            assert!(result.error.is_null());
            let mut ids = Vec::new();
            loop {
                let next = paimon_record_batch_reader_next(result.reader);
                assert!(next.error.is_null());
                if next.batch.array.is_null() {
                    break;
                }
                let batch = import_batch(&next.batch);
                paimon_arrow_batch_free(next.batch);
                ids.extend_from_slice(
                    batch
                        .column_by_name("row_id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values(),
                );
            }
            ids.sort_unstable();
            assert_eq!(ids, expected);
            paimon_record_batch_reader_free(result.reader);
        }
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_execute_scored_forwards_scalar_filter() {
    let path = "memory:/vsearch_scored_filter";
    let table = build_append_vector_table(path);
    let query = [1.0f32, 0.0];
    let handle = unsafe { wrap_table(table) };

    unsafe {
        let predicate = build_predicate_ge(handle, "id", 3);
        let builder = c_vector_builder(handle, "embedding", &query, 6, predicate);
        let result = paimon_vector_search_builder_execute_scored(builder);
        paimon_vector_search_builder_free(builder);
        assert!(result.error.is_null());
        assert!(!result.reader.is_null());

        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        let batch = import_batch(&next.batch);
        paimon_arrow_batch_free(next.batch);
        let row_ids = batch
            .column_by_name("row_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut ids = row_ids.values().to_vec();
        ids.sort_unstable();
        assert_eq!(ids, vec![3, 4, 5]);

        let eof = paimon_record_batch_reader_next(result.reader);
        assert!(eof.error.is_null());
        assert!(eof.batch.array.is_null());
        paimon_record_batch_reader_free(result.reader);
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_pk_filter_excludes_neighbor() {
    let path = "memory:/vsearch_pk_filter_read";
    let (query, vectors) = pk_fixture_residual();
    let table = build_pk_vector_table(path, &vectors);

    // Guard: the nearest neighbor (id 0) is present in the unfiltered top-3, so a
    // working residual filter of `id >= 3` must exclude it.
    let unfiltered = rust_execute_read_pairs(&table, VECTOR_COLUMN, query.to_vec(), 3, None);
    let unfiltered_ids: Vec<i32> = unfiltered.iter().map(|(id, _)| *id).collect();
    assert!(
        unfiltered_ids.contains(&0),
        "fixture guard: id 0 must be an unfiltered neighbor"
    );

    // Independent filtered reference via the core Rust path.
    let rust_filter = PredicateBuilder::new(table.schema().fields())
        .greater_or_equal("id", Datum::Int(3))
        .unwrap();
    let rust_pairs =
        rust_execute_read_pairs(&table, VECTOR_COLUMN, query.to_vec(), 3, Some(rust_filter));

    let handle = unsafe { wrap_table(table) };
    unsafe {
        let predicate = build_predicate_ge(handle, "id", 3);
        let builder = c_vector_builder(handle, VECTOR_COLUMN, &query, 3, predicate);
        let c_pairs = c_execute_read_pairs(builder);

        let c_ids: Vec<i32> = c_pairs.iter().map(|(id, _)| *id).collect();
        for excluded in [0i32, 1, 2] {
            assert!(
                !c_ids.contains(&excluded),
                "filtered read must exclude neighbor {excluded}"
            );
        }
        assert_eq!(
            c_pairs, rust_pairs,
            "filtered pairs must match the reference"
        );
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_append_filter_matches_rust() {
    let path = "memory:/vsearch_append_filter_read";
    let table = build_append_vector_table(path);
    let query = [1.0f32, 0.0];
    let limit = 3;

    let unfiltered = rust_execute_read_pairs(&table, "embedding", query.to_vec(), limit, None);
    assert!(
        unfiltered.iter().any(|(id, _)| *id == 0),
        "fixture must include the filtered nearest neighbor in the unfiltered Top-K"
    );

    let rust_filter = PredicateBuilder::new(table.schema().fields())
        .greater_or_equal("id", Datum::Int(1))
        .unwrap();
    let rust_pairs = rust_execute_read_pairs(
        &table,
        "embedding",
        query.to_vec(),
        limit,
        Some(rust_filter),
    );
    assert_eq!(
        rust_pairs.len(),
        limit,
        "filter-before-Top-K must refill the result after excluding id 0"
    );
    assert!(
        rust_pairs.iter().all(|(id, _)| *id >= 1),
        "Rust core returned a row excluded by the filter"
    );

    let handle = unsafe { wrap_table(table) };
    unsafe {
        let predicate = build_predicate_ge(handle, "id", 1);
        let builder = c_vector_builder(handle, "embedding", &query, limit, predicate);
        let c_pairs = c_execute_read_pairs(builder);

        assert_eq!(
            c_pairs, rust_pairs,
            "filtered C pairs must match the Rust core reference"
        );
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_unknown_column_returns_invalid_input() {
    // A typo'd vector column must surface as an input error through the C API,
    // not a silent empty (EOF) reader.
    let path = "memory:/vsearch_unknown_col_err";
    let table = build_append_vector_table(path);
    let handle = unsafe { wrap_table(table) };
    unsafe {
        let builder =
            c_vector_builder(handle, "does_not_exist", &[1.0f32, 0.0], 3, ptr::null_mut());
        let result = paimon_vector_search_builder_execute_read(builder);
        paimon_vector_search_builder_free(builder);

        assert!(
            result.reader.is_null(),
            "errored read must not yield a reader"
        );
        assert!(!result.error.is_null(), "unknown column must fail loud");
        assert_eq!(
            (*result.error).code,
            PaimonErrorCode::InvalidInput as i32,
            "unknown column error must map to InvalidInput"
        );
        let message = error_message(result.error);
        assert!(
            message.contains("does not exist"),
            "unexpected error message: {message}"
        );
        paimon_error_free(result.error);
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_scalar_column_returns_invalid_input() {
    // A scalar (non-vector) column must surface as an input error, not an empty
    // reader.
    let path = "memory:/vsearch_scalar_col_err";
    let table = build_append_vector_table(path);
    let handle = unsafe { wrap_table(table) };
    unsafe {
        // "id" is a scalar Int column on the append vector table.
        let builder = c_vector_builder(handle, "id", &[1.0f32, 0.0], 3, ptr::null_mut());
        let result = paimon_vector_search_builder_execute_read(builder);
        paimon_vector_search_builder_free(builder);

        assert!(
            result.reader.is_null(),
            "errored read must not yield a reader"
        );
        assert!(!result.error.is_null(), "scalar column must fail loud");
        assert_eq!(
            (*result.error).code,
            PaimonErrorCode::InvalidInput as i32,
            "scalar column error must map to InvalidInput"
        );
        let message = error_message(result.error);
        assert!(
            message.contains("must be a FLOAT vector column"),
            "unexpected error message: {message}"
        );
        paimon_error_free(result.error);
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_rejects_invalid_query_vector() {
    let path = "memory:/vsearch_setter_validation";
    let table = build_pk_vector_table_empty(path);
    let handle = unsafe { wrap_table(table) };
    unsafe {
        let builder_result = paimon_table_new_vector_search_builder(handle);
        assert!(builder_result.error.is_null());
        let builder = builder_result.builder;

        // Null data with a non-zero length is rejected at the setter.
        let err_null = paimon_vector_search_builder_with_query_vector(builder, ptr::null(), 5);
        assert!(!err_null.is_null());
        assert_eq!((*err_null).code, PaimonErrorCode::InvalidInput as i32);
        paimon_error_free(err_null);

        // A zero-length query is rejected even with a valid pointer.
        let data = [1.0f32];
        let err_empty = paimon_vector_search_builder_with_query_vector(builder, data.as_ptr(), 0);
        assert!(!err_empty.is_null());
        assert_eq!((*err_empty).code, PaimonErrorCode::InvalidInput as i32);
        paimon_error_free(err_empty);

        paimon_vector_search_builder_free(builder);
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_empty_result_is_eof_stream() {
    let path = "memory:/vsearch_empty_read";
    let table = build_pk_vector_table_empty(path);
    let handle = unsafe { wrap_table(table) };
    unsafe {
        let builder = c_vector_builder(
            handle,
            VECTOR_COLUMN,
            &[1.0f32, 2.0, 3.0, 4.0],
            5,
            ptr::null_mut(),
        );
        let result = paimon_vector_search_builder_execute_read(builder);
        paimon_vector_search_builder_free(builder);

        // An empty table is a normal EOF stream, not an error: a reader is
        // returned and the first `_next` yields a null batch with no error.
        assert!(result.error.is_null());
        assert!(!result.reader.is_null());
        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        assert!(next.batch.array.is_null());
        assert!(next.batch.schema.is_null());
        paimon_record_batch_reader_free(result.reader);
        unwrap_table(handle);
    }
}

// =========================================================================
//  paimon_plan_from_split_bytes
// =========================================================================

#[test]
fn plan_from_split_bytes_round_trips() {
    let path = "memory:/test_plan_from_split_bytes";
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io.clone(),
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1, 2, 3], vec!["a", "b", "c"])]);

    // Obtain a real DataSplit from a plan via the Rust API, then serialize it.
    let splits = crate::runtime().block_on(async {
        let rb = table.new_read_builder();
        let scan = rb.new_scan();
        scan.plan().await.unwrap().splits().to_vec()
    });
    assert!(!splits.is_empty(), "expected at least one planned split");
    let bytes = splits[0].serialize().unwrap();

    let result = unsafe { paimon_plan_from_split_bytes(bytes.as_ptr(), bytes.len()) };
    assert!(result.error.is_null());
    assert_eq!(unsafe { paimon_plan_num_splits(result.plan) }, 1);
    unsafe { paimon_plan_free(result.plan) };
}

#[test]
fn plan_from_raw_indexed_split_bytes_round_trips() {
    let framed = include_bytes!("../../../crates/paimon/src/table/goldens/split_v1_indexed.bin");
    let scores_len = 1 + 4 + 3 * 4;
    let mut raw = framed[16..framed.len() - scores_len].to_vec();
    raw.push(0); // BTree IndexedSplit has no scores.

    let result = unsafe { paimon_plan_from_split_bytes(raw.as_ptr(), raw.len()) };
    assert!(result.error.is_null());
    assert_eq!(unsafe { paimon_plan_num_splits(result.plan) }, 1);
    unsafe { paimon_plan_free(result.plan) };
}

fn raw_scored_split(table: &Table, ranges: &[(i64, i64)], input_scores: &[f32]) -> Vec<u8> {
    let split = crate::runtime().block_on(async {
        table
            .new_read_builder()
            .new_scan()
            .plan()
            .await
            .unwrap()
            .splits()[0]
            .clone()
    });
    let mut raw = Vec::new();
    raw.extend_from_slice(&(-938472394838495695i64).to_be_bytes());
    raw.extend_from_slice(&1i32.to_be_bytes());
    raw.extend_from_slice(&split.serialize().unwrap());
    raw.extend_from_slice(&(ranges.len() as i32).to_be_bytes());
    for (from, to) in ranges {
        raw.extend_from_slice(&from.to_be_bytes());
        raw.extend_from_slice(&to.to_be_bytes());
    }
    raw.push(1);
    raw.extend_from_slice(&(input_scores.len() as i32).to_be_bytes());
    for score in input_scores {
        raw.extend_from_slice(&score.to_be_bytes());
    }
    raw
}

#[test]
fn imported_scored_split_respects_partition_and_row_filters() {
    let io = memory_file_io();
    let path = "memory:/partitioned_scored_split";
    setup_table_dirs(&io, path);
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("pt", DataType::Int(IntType::new()))
        .partition_keys(["pt"])
        .option("row-tracking.enabled", "true")
        .build()
        .unwrap();
    let table = Table::new(
        io,
        Identifier::new("default", "partitioned_scored_split"),
        path.into(),
        TableSchema::new(0, &schema),
        None,
    );
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(vec![3, 1, 2])) as ArrayRef),
        ("pt", Arc::new(Int32Array::from(vec![0, 0, 0])) as ArrayRef),
    ])
    .unwrap();
    write_data_rust(&table, &[batch]);
    let raw = raw_scored_split(&table, &[(0, 2)], &[0.9, 0.8, 0.7]);

    unsafe {
        let table = wrap_table(table);
        let plan = paimon_plan_from_split_bytes(raw.as_ptr(), raw.len());
        assert!(plan.error.is_null());
        for (min_partition, expected) in [(1, vec![]), (0, vec![(2, 0.7_f32), (3, 0.9)])] {
            let builder = paimon_table_new_read_builder(table);
            assert!(builder.error.is_null());
            let rb = builder.read_builder;
            let score = CString::new("similarity").unwrap();
            assert!(paimon_read_builder_with_index_score(rb, score.as_ptr()).is_null());
            let filter = paimon_predicate_and(
                build_predicate_ge(table, "pt", min_partition),
                build_predicate_ge(table, "id", 2),
            );
            assert!(!filter.is_null());
            assert!(paimon_read_builder_with_filter(rb, filter).is_null());
            let read = paimon_read_builder_new_read(rb);
            assert!(read.error.is_null());
            paimon_read_builder_free(rb);
            let result = paimon_table_read_to_arrow(read.read, plan.plan, 0, 1);
            assert!(result.error.is_null());
            let mut actual = Vec::new();
            loop {
                let next = paimon_record_batch_reader_next(result.reader);
                assert!(next.error.is_null());
                if next.batch.array.is_null() {
                    break;
                }
                let batch = import_batch(&next.batch);
                paimon_arrow_batch_free(next.batch);
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let scores = batch
                    .column_by_name("similarity")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap();
                actual.extend(
                    ids.values()
                        .iter()
                        .copied()
                        .zip(scores.values().iter().copied()),
                );
            }
            actual.sort_by_key(|(id, _)| *id);
            assert_eq!(actual, expected);
            paimon_record_batch_reader_free(result.reader);
            paimon_table_read_free(read.read);
        }
        paimon_plan_free(plan.plan);
        unwrap_table(table);
    }
}

#[test]
fn raw_scored_indexed_split_materializes_index_score() {
    check_scored_indexed_split(false, &[(0, 2)], &[0.9, 0.8, 0.7]);
}

#[test]
fn filtered_scored_indexed_split_joins_scores_by_row_id() {
    check_scored_indexed_split(true, &[(0, 2)], &[0.9, 0.8, 0.7]);
}

#[test]
fn reordered_indexed_split_ranges_keep_scores_with_their_rows() {
    for tracked in [false, true] {
        check_scored_indexed_split(tracked, &[(2, 2), (0, 1)], &[0.7, 0.9, 0.8]);
    }
}

fn check_scored_indexed_split(tracked: bool, ranges: &[(i64, i64)], input_scores: &[f32]) {
    let path = "memory:/test_scored_indexed_split";
    let user_score = if tracked {
        "_INDEX_SCORE"
    } else {
        "__paimon_search_score"
    };
    let schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column(user_score, DataType::VarChar(VarCharType::string_type()))
        .option(
            "row-tracking.enabled",
            if tracked { "true" } else { "false" },
        )
        .build()
        .unwrap();
    let file_io = memory_file_io();
    setup_table_dirs(&file_io, path);
    let table = Table::new(
        file_io,
        Identifier::new("default", "test"),
        path.to_string(),
        TableSchema::new(0, &schema),
        None,
    );
    let batch = RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int32Array::from(vec![3, 1, 2])) as ArrayRef),
        (
            user_score,
            Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
        ),
    ])
    .unwrap();
    write_data_rust(&table, &[batch]);

    let raw = raw_scored_split(&table, ranges, input_scores);
    let handle = unsafe { wrap_table(table) };
    unsafe {
        let rb_result = paimon_table_new_read_builder(handle);
        assert!(rb_result.error.is_null());
        let name = CString::new(user_score).unwrap();
        let score = CString::new("similarity").unwrap();
        let id = CString::new("id").unwrap();
        let projection = [name.as_ptr(), id.as_ptr(), ptr::null()];
        let error =
            paimon_read_builder_with_projection(rb_result.read_builder, projection.as_ptr());
        assert!(error.is_null());

        assert!(
            paimon_read_builder_with_index_score(rb_result.read_builder, score.as_ptr()).is_null()
        );
        if tracked {
            let predicate = build_predicate_ge(handle, "id", 2);
            assert!(paimon_read_builder_with_filter(rb_result.read_builder, predicate).is_null());
        }
        let read_result = paimon_read_builder_new_read(rb_result.read_builder);
        assert!(read_result.error.is_null());
        let plan_result = paimon_plan_from_split_bytes(raw.as_ptr(), raw.len());
        assert!(plan_result.error.is_null());
        let reader_result = paimon_table_read_to_arrow(read_result.read, plan_result.plan, 0, 1);
        assert!(reader_result.error.is_null());

        let mut batches = Vec::new();
        loop {
            let next = paimon_record_batch_reader_next(reader_result.reader);
            assert!(next.error.is_null());
            if next.batch.array.is_null() {
                break;
            }
            batches.push(import_batch(&next.batch));
            paimon_arrow_batch_free(next.batch);
        }
        assert!(!batches.is_empty());
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();

        assert_eq!(batch.schema().fields().len(), 3);
        assert_eq!(batch.schema().field(0).name(), user_score);
        assert_eq!(batch.schema().field(1).name(), "id");
        assert_eq!(batch.schema().field(2).name(), "similarity");
        let scores = batch
            .column(2)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        let physical = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        if tracked {
            assert_eq!(scores.values(), &[0.9, 0.7]);
            assert_eq!(physical.iter().collect::<Vec<_>>(), [Some("a"), Some("c")]);
        } else {
            assert_eq!(scores.values(), &[0.9, 0.8, 0.7]);
            assert_eq!(
                physical.iter().collect::<Vec<_>>(),
                [Some("a"), Some("b"), Some("c")]
            );
        }

        paimon_record_batch_reader_free(reader_result.reader);
        paimon_plan_free(plan_result.plan);
        paimon_table_read_free(read_result.read);
        paimon_read_builder_free(rb_result.read_builder);
        unwrap_table(handle);
    }
}

#[test]
fn plan_from_split_bytes_rejects_null_and_empty() {
    let r = unsafe { paimon_plan_from_split_bytes(std::ptr::null(), 0) };
    assert!(r.plan.is_null());
    assert!(!r.error.is_null());
    unsafe { paimon_error_free(r.error) };

    let dummy = [0u8; 1];
    let r2 = unsafe { paimon_plan_from_split_bytes(dummy.as_ptr(), 0) };
    assert!(r2.plan.is_null());
    assert!(!r2.error.is_null());
    unsafe { paimon_error_free(r2.error) };
}

#[test]
fn plan_from_split_bytes_rejects_garbage() {
    let garbage = [1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10];
    let r = unsafe { paimon_plan_from_split_bytes(garbage.as_ptr(), garbage.len()) };
    assert!(r.plan.is_null());
    assert!(!r.error.is_null());
    unsafe { paimon_error_free(r.error) };
}

// --- Vector-search projection through execute_read ------------------------

/// Core Rust reference: sorted output column names materialized by `execute_read`
/// under an optional projection.
fn rust_execute_read_column_names(
    table: &Table,
    column: &str,
    query: Vec<f32>,
    limit: usize,
    projection: Option<&[&str]>,
) -> Vec<String> {
    crate::runtime().block_on(async {
        let mut builder = table.new_vector_search_builder();
        builder
            .with_vector_column(column)
            .with_query_vector(query)
            .with_limit(limit);
        let result = builder.execute().await.unwrap();
        let mut reader = result.new_read_builder();
        if let Some(cols) = projection {
            reader.with_projection(cols);
        }
        let mut stream = reader.read().await.unwrap();
        let mut names: Vec<String> = Vec::new();
        while let Some(b) = stream.try_next().await.unwrap() {
            names = b
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().to_string())
                .collect();
        }
        names.sort();
        names
    })
}

/// C path: sorted output column names materialized by a configured builder's
/// `execute_read`. Frees the builder and reader.
unsafe fn c_execute_read_column_names(builder: *mut paimon_vector_search_builder) -> Vec<String> {
    let result = paimon_vector_search_builder_execute_read(builder);
    paimon_vector_search_builder_free(builder);
    assert!(result.error.is_null(), "execute_read should not error");
    assert!(!result.reader.is_null());

    let mut names: Vec<String> = Vec::new();
    loop {
        let next = paimon_record_batch_reader_next(result.reader);
        assert!(next.error.is_null());
        if next.batch.array.is_null() {
            break; // EOF
        }
        let batch = import_batch(&next.batch);
        names = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .collect();
        paimon_arrow_batch_free(next.batch);
    }
    paimon_record_batch_reader_free(result.reader);
    names.sort();
    names
}

#[test]
fn vector_search_pk_projection_restricts_columns() {
    // Projecting a subset through execute_read must materialize only those user
    // columns plus the score column — the unprojected vector column is excluded.
    let path = "memory:/vsearch_pk_projection";
    let (query, vectors) = pk_fixture_smoke();
    let table = build_pk_vector_table(path, &vectors);

    // Reference: unprojected read materializes every user column (id, embedding);
    // projecting ["id"] yields id + score only. Sorted, `__paimon_search_score`
    // (leading underscore) precedes `id`.
    let full = rust_execute_read_column_names(&table, VECTOR_COLUMN, query.to_vec(), 3, None);
    assert!(
        full.contains(&"id".to_string()) && full.contains(&VECTOR_COLUMN.to_string()),
        "unprojected read must materialize every user column, got {full:?}"
    );
    let rust_projected =
        rust_execute_read_column_names(&table, VECTOR_COLUMN, query.to_vec(), 3, Some(&["id"]));
    assert_eq!(
        rust_projected,
        vec![SCORE_COLUMN.to_string(), "id".to_string()],
        "reference projection ['id'] must yield id + score only"
    );

    let handle = unsafe { wrap_table(table) };
    unsafe {
        let builder = c_vector_builder(handle, VECTOR_COLUMN, &query, 3, ptr::null_mut());
        let id = CString::new("id").unwrap();
        let cols = [id.as_ptr(), ptr::null()];
        assert!(
            paimon_vector_search_builder_with_projection(builder, cols.as_ptr()).is_null(),
            "with_projection must accept a valid column"
        );
        let c_names = c_execute_read_column_names(builder);
        assert_eq!(
            c_names, rust_projected,
            "C projected columns must match the Rust reference (id + score, no vector column)"
        );
        assert!(
            !c_names.contains(&VECTOR_COLUMN.to_string()),
            "projected read must exclude the unprojected vector column"
        );
        unwrap_table(handle);
    }
}

#[test]
fn vector_search_projection_unknown_column_errors_at_execute_read() {
    // The C setter defers column-name validation (the core vector builder's
    // with_projection is infallible). An unknown projected column must therefore
    // surface as an error from execute_read, not a silent empty/EOF reader.
    let path = "memory:/vsearch_pk_projection_unknown";
    let (query, vectors) = pk_fixture_smoke();
    let table = build_pk_vector_table(path, &vectors);
    let handle = unsafe { wrap_table(table) };
    unsafe {
        let builder = c_vector_builder(handle, VECTOR_COLUMN, &query, 3, ptr::null_mut());
        let bad = CString::new("does_not_exist").unwrap();
        let cols = [bad.as_ptr(), ptr::null()];
        // The setter itself accepts the name (validation is deferred).
        assert!(
            paimon_vector_search_builder_with_projection(builder, cols.as_ptr()).is_null(),
            "with_projection defers validation, so the setter must not error"
        );
        let result = paimon_vector_search_builder_execute_read(builder);
        paimon_vector_search_builder_free(builder);
        assert!(
            result.reader.is_null(),
            "an unknown projected column must not yield a reader"
        );
        assert!(
            !result.error.is_null(),
            "an unknown projected column must fail loud at execute_read"
        );
        paimon_error_free(result.error);
        unwrap_table(handle);
    }
}

#[test]
fn blob_reader_presign_rejects_empty_and_reversed_ranges_before_stat() {
    unsafe {
        let created = paimon_blob_reader_new(ptr::null(), 0);
        assert!(created.error.is_null());
        for length in [100, -1] {
            // A stat on this missing object would mask the range error.
            let descriptor = BlobDescriptor::new("memory:/missing".into(), 0, length).serialize();
            for (start, end) in [(2, 2), (3, 2)] {
                let result = paimon_blob_reader_presign(
                    created.reader,
                    descriptor.as_ptr(),
                    descriptor.len(),
                    start,
                    end,
                    60,
                );
                assert!(!result.error.is_null());
                assert_eq!((*result.error).code, PaimonErrorCode::InvalidInput as i32);
                assert!(result.request.data.is_null());
                paimon_error_free(result.error);
            }
        }
        paimon_blob_reader_free(created.reader);
    }
}

#[test]
fn blob_reader_presign_checks_expiry_before_signing() {
    let options = [
        (c"fs.oss.endpoint", c"https://oss-cn-shanghai.aliyuncs.com"),
        (c"fs.oss.accessKeyId", c"test-key"),
        (c"fs.oss.accessKeySecret", c"test-secret"),
    ]
    .map(|(key, value)| paimon_option {
        key: key.as_ptr(),
        value: value.as_ptr(),
    });
    let descriptor =
        BlobDescriptor::new("oss://test-bucket/shared.blob".into(), 4, 100).serialize();
    unsafe {
        let created = paimon_blob_reader_new(options.as_ptr(), options.len());
        assert!(created.error.is_null());
        let sign = |seconds| {
            paimon_blob_reader_presign(
                created.reader,
                descriptor.as_ptr(),
                descriptor.len(),
                0,
                1,
                seconds,
            )
        };
        for seconds in [0, 604_801, u64::MAX] {
            let result = sign(seconds);
            assert!(!result.error.is_null());
            assert_eq!((*result.error).code, PaimonErrorCode::InvalidInput as i32);
            assert!(result.request.data.is_null());
            paimon_error_free(result.error);
        }
        for seconds in [1, 604_800] {
            let result = sign(seconds);
            assert!(result.error.is_null());
            assert!(!result.request.data.is_null());
            paimon_bytes_free(result.request);
        }
        paimon_blob_reader_free(created.reader);
    }
}

#[test]
fn blob_reader_reads_batch_and_owns_output_buffers() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"abcdefghij").unwrap();
    let uri = url::Url::from_file_path(file.path()).unwrap().to_string();
    let mut descriptors = vec![
        BlobDescriptor::new(uri.clone(), 3, -1).serialize(),
        BlobDescriptor::new(uri.clone(), 1, 3).serialize(),
        BlobDescriptor::new(uri, 5, 0).serialize(),
    ];
    let slices = descriptors
        .iter()
        .map(|value| paimon_byte_slice {
            data: value.as_ptr(),
            len: value.len(),
        })
        .collect::<Vec<_>>();

    unsafe {
        let created = paimon_blob_reader_new(ptr::null(), 0);
        assert!(created.error.is_null());
        assert!(!created.reader.is_null());

        let result = paimon_blob_reader_read_blobs(created.reader, slices.as_ptr(), slices.len());
        assert!(result.error.is_null());
        assert_eq!(result.blobs.len, 3);

        descriptors.clear();
        paimon_blob_reader_free(created.reader);
        let values = std::slice::from_raw_parts(result.blobs.data, result.blobs.len)
            .iter()
            .map(|value| std::slice::from_raw_parts(value.data, value.len).to_vec())
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            vec![b"defghij".to_vec(), b"bcd".to_vec(), Vec::new()]
        );
        paimon_bytes_array_free(result.blobs);
    }
}

#[test]
fn blob_reader_from_table_keeps_file_io_alive() {
    let file_io = memory_file_io();
    let uri = "memory:/blob_reader_from_table";
    crate::runtime().block_on(async {
        file_io
            .new_output(uri)
            .unwrap()
            .write(bytes::Bytes::from_static(b"abcdefghij"))
            .await
            .unwrap();
    });
    let table = Table::new(
        file_io,
        Identifier::new("default", "blob_table"),
        "memory:/blob_table".to_string(),
        simple_table_schema(),
        None,
    );
    let table = unsafe { wrap_table(table) };
    let descriptor = BlobDescriptor::new(uri.to_string(), 2, 4).serialize();
    let descriptor_slice = paimon_byte_slice {
        data: descriptor.as_ptr(),
        len: descriptor.len(),
    };

    unsafe {
        let created = paimon_table_new_blob_reader(table);
        assert!(created.error.is_null());
        assert!(!created.reader.is_null());
        unwrap_table(table);

        let result = paimon_blob_reader_read_blobs(created.reader, &descriptor_slice, 1);
        assert!(result.error.is_null());
        let values = std::slice::from_raw_parts(result.blobs.data, result.blobs.len);
        assert_eq!(
            std::slice::from_raw_parts(values[0].data, values[0].len),
            b"cdef"
        );

        paimon_bytes_array_free(result.blobs);
        paimon_blob_reader_free(created.reader);
    }
}

#[test]
fn blob_reader_handles_empty_and_error_batches() {
    unsafe {
        let null_table = paimon_table_new_blob_reader(ptr::null());
        assert!(null_table.reader.is_null());
        assert!(!null_table.error.is_null());
        paimon_error_free(null_table.error);

        let created = paimon_blob_reader_new(ptr::null(), 0);
        assert!(created.error.is_null());

        let empty = paimon_blob_reader_read_blobs(created.reader, ptr::null(), 0);
        assert!(empty.error.is_null());
        assert!(empty.blobs.data.is_null());
        assert_eq!(empty.blobs.len, 0);
        paimon_bytes_array_free(empty.blobs);

        let invalid_bytes = [0_u8; 1];
        let invalid_slice = paimon_byte_slice {
            data: invalid_bytes.as_ptr(),
            len: invalid_bytes.len(),
        };
        let invalid = paimon_blob_reader_read_blobs(created.reader, &invalid_slice, 1);
        assert!(!invalid.error.is_null());
        assert!(invalid.blobs.data.is_null());
        paimon_error_free(invalid.error);

        let null_slice = paimon_byte_slice {
            data: ptr::null(),
            len: 1,
        };
        let null_data = paimon_blob_reader_read_blobs(created.reader, &null_slice, 1);
        assert!(!null_data.error.is_null());
        assert!(null_data.blobs.data.is_null());
        paimon_error_free(null_data.error);

        paimon_blob_reader_free(created.reader);
        paimon_blob_reader_free(ptr::null_mut());
    }
}

#[test]
fn blob_stream_reads_chunks_and_outlives_reader() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"abcdefghij").unwrap();
    let uri = url::Url::from_file_path(file.path()).unwrap().to_string();
    let descriptor = BlobDescriptor::new(uri, 2, 5).serialize();

    unsafe {
        let created = paimon_blob_reader_new(ptr::null(), 0);
        assert!(created.error.is_null());
        let opened =
            paimon_blob_reader_open_blob(created.reader, descriptor.as_ptr(), descriptor.len());
        assert!(opened.error.is_null());
        assert!(!opened.stream.is_null());
        paimon_blob_reader_free(created.reader);

        let mut buffer = [0xFF_u8; 3];
        let first = paimon_blob_stream_read(opened.stream, buffer.as_mut_ptr(), buffer.len());
        assert!(first.error.is_null());
        assert_eq!(first.bytes_read, 3);
        assert_eq!(&buffer, b"cde");

        let seek = paimon_blob_stream_seek(opened.stream, -2, 2);
        assert!(seek.error.is_null());
        assert_eq!(seek.position, 3);

        buffer.fill(0xFF);
        let second = paimon_blob_stream_read(opened.stream, buffer.as_mut_ptr(), buffer.len());
        assert!(second.error.is_null());
        assert_eq!(second.bytes_read, 2);
        assert_eq!(&buffer[..2], b"fg");
        assert_eq!(buffer[2], 0xFF);

        let end = paimon_blob_stream_read(opened.stream, buffer.as_mut_ptr(), buffer.len());
        assert!(end.error.is_null());
        assert_eq!(end.bytes_read, 0);

        paimon_blob_stream_free(opened.stream);
        paimon_blob_stream_free(ptr::null_mut());
    }
}

#[test]
fn blob_stream_validates_handles_and_buffers() {
    unsafe {
        let null_reader = paimon_blob_reader_open_blob(ptr::null(), ptr::null(), 0);
        assert!(null_reader.stream.is_null());
        assert!(!null_reader.error.is_null());
        paimon_error_free(null_reader.error);

        let created = paimon_blob_reader_new(ptr::null(), 0);
        let invalid = paimon_blob_reader_open_blob(created.reader, ptr::null(), 0);
        assert!(invalid.stream.is_null());
        assert!(!invalid.error.is_null());
        paimon_error_free(invalid.error);

        let file = tempfile::NamedTempFile::new().unwrap();
        let uri = url::Url::from_file_path(file.path()).unwrap().to_string();
        let descriptor = BlobDescriptor::new(uri, 0, 0).serialize();
        let opened =
            paimon_blob_reader_open_blob(created.reader, descriptor.as_ptr(), descriptor.len());
        assert!(opened.error.is_null());

        let null_buffer = paimon_blob_stream_read(opened.stream, ptr::null_mut(), 1);
        assert!(!null_buffer.error.is_null());
        paimon_error_free(null_buffer.error);

        let zero = paimon_blob_stream_read(opened.stream, ptr::null_mut(), 0);
        assert!(zero.error.is_null());
        assert_eq!(zero.bytes_read, 0);

        let null_stream = paimon_blob_stream_read(ptr::null_mut(), ptr::null_mut(), 0);
        assert!(!null_stream.error.is_null());
        paimon_error_free(null_stream.error);

        let invalid_seek = paimon_blob_stream_seek(opened.stream, -1, 0);
        assert!(!invalid_seek.error.is_null());
        paimon_error_free(invalid_seek.error);

        let null_seek = paimon_blob_stream_seek(ptr::null_mut(), 0, 0);
        assert!(!null_seek.error.is_null());
        paimon_error_free(null_seek.error);

        paimon_blob_stream_free(opened.stream);
        paimon_blob_reader_free(created.reader);
    }
}
