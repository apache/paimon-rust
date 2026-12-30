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

use std::ffi::c_void;
use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use paimon::resource::ResourceContext;
use paimon::spec::{DataField, Predicate};
use paimon::table::{
    CommitMessage, PostponeBucketPlan, PostponeFixedBucketTableCommit,
    PostponeFixedBucketTableWrite, Table, TableCommit, TableRead, TableWrite,
};

/// C-compatible key-value pair for options.
#[repr(C)]
pub struct paimon_option {
    pub key: *const std::ffi::c_char,
    pub value: *const std::ffi::c_char,
}

/// C-compatible byte buffer.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct paimon_bytes {
    pub data: *mut u8,
    pub len: usize,
}

impl paimon_bytes {
    pub fn empty() -> Self {
        Self {
            data: std::ptr::null_mut(),
            len: 0,
        }
    }

    pub fn new(v: Vec<u8>) -> Self {
        let boxed = v.into_boxed_slice();
        let len = boxed.len();
        let data = Box::into_raw(boxed) as *mut u8;
        Self { data, len }
    }
}

/// Free a paimon_bytes buffer.
///
/// # Safety
/// Only call with bytes returned from paimon C functions.
#[no_mangle]
pub unsafe extern "C" fn paimon_bytes_free(bytes: paimon_bytes) {
    if !bytes.data.is_null() {
        drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(
            bytes.data, bytes.len,
        )));
    }
}

/// C-compatible list of owned, null-terminated C strings.
///
/// `items` points to `len` string pointers. Free the whole list, including
/// every string, with [`paimon_string_list_free`].
#[repr(C)]
pub struct paimon_string_list {
    pub items: *mut *mut std::ffi::c_char,
    pub len: usize,
}

impl paimon_string_list {
    /// An empty list, used for error returns.
    pub(crate) fn empty() -> Self {
        Self {
            items: std::ptr::null_mut(),
            len: 0,
        }
    }

    /// Allocate a `paimon_string_list` from owned Rust strings. A string with an
    /// interior NUL (impossible for a validated catalog name) becomes empty
    /// rather than aborting the whole call.
    pub(crate) fn from_strings(strings: Vec<String>) -> Self {
        let ptrs: Vec<*mut std::ffi::c_char> = strings
            .into_iter()
            .map(|s| std::ffi::CString::new(s).unwrap_or_default().into_raw())
            .collect();
        let len = ptrs.len();
        let items = Box::into_raw(ptrs.into_boxed_slice()) as *mut *mut std::ffi::c_char;
        Self { items, len }
    }
}

/// Free a paimon_string_list and every string it owns.
///
/// # Safety
/// Only call with a list returned from a paimon C function, exactly once.
#[no_mangle]
pub unsafe extern "C" fn paimon_string_list_free(list: paimon_string_list) {
    if list.items.is_null() {
        return;
    }
    let boxed = Box::from_raw(std::ptr::slice_from_raw_parts_mut(list.items, list.len));
    for &ptr in boxed.iter() {
        if !ptr.is_null() {
            drop(std::ffi::CString::from_raw(ptr));
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
pub struct paimon_byte_slice {
    pub data: *const u8,
    pub len: usize,
}

#[repr(C)]
pub struct paimon_bytes_array {
    pub data: *mut paimon_bytes,
    pub len: usize,
}

impl paimon_bytes_array {
    pub fn empty() -> Self {
        Self {
            data: std::ptr::null_mut(),
            len: 0,
        }
    }

    pub fn new(values: Vec<Vec<u8>>) -> Self {
        if values.is_empty() {
            return Self::empty();
        }
        let boxed = values
            .into_iter()
            .map(paimon_bytes::new)
            .collect::<Vec<_>>()
            .into_boxed_slice();
        let len = boxed.len();
        let data = Box::into_raw(boxed) as *mut paimon_bytes;
        Self { data, len }
    }
}

/// # Safety
/// `array` was returned by a Paimon C function and has not been freed.
/// This frees every buffer and the array itself; do not free elements separately.
#[no_mangle]
pub unsafe extern "C" fn paimon_bytes_array_free(array: paimon_bytes_array) {
    if array.data.is_null() {
        return;
    }
    let values = Box::from_raw(std::ptr::slice_from_raw_parts_mut(array.data, array.len));
    for value in values.iter().copied() {
        paimon_bytes_free(value);
    }
}

/// Opaque wrapper around a heap-allocated Rust object.
#[repr(C)]
pub struct paimon_catalog {
    pub inner: *mut c_void,
}

/// Opaque wrapper around a cloneable Paimon FileIO.
#[repr(C)]
pub struct paimon_file_io {
    pub inner: *mut c_void,
}

/// Version 1 callbacks for an externally managed file-block cache.
///
/// Callbacks may run concurrently on arbitrary Rust runtime blocking threads.
/// They must not unwind across the C ABI. `get` returns the number of bytes
/// copied into `output`; return `-1` for a miss and any value other than the
/// requested length for a fail-open miss. All callback buffers and paths are
/// borrowed only for the duration of the call. Paths use pointer-plus-length
/// because canonical storage keys may contain embedded NUL separators.
#[repr(C)]
pub struct paimon_file_cache_callbacks_v1 {
    pub context: *mut c_void,
    pub get: Option<
        unsafe extern "C" fn(
            context: *mut c_void,
            path_data: *const u8,
            path_length: usize,
            offset: u64,
            length: usize,
            output: *mut u8,
        ) -> i64,
    >,
    pub put: Option<
        unsafe extern "C" fn(
            context: *mut c_void,
            path_data: *const u8,
            path_length: usize,
            offset: u64,
            data: *const u8,
            length: usize,
        ) -> i32,
    >,
    pub invalidate_path: Option<
        unsafe extern "C" fn(context: *mut c_void, path_data: *const u8, path_length: usize) -> i32,
    >,
    pub invalidate_prefix: Option<
        unsafe extern "C" fn(
            context: *mut c_void,
            prefix_data: *const u8,
            prefix_length: usize,
        ) -> i32,
    >,
    /// Releases `context` after the last FileIO/table clone is dropped.
    pub destroy: Option<unsafe extern "C" fn(context: *mut c_void)>,
}

#[repr(C)]
pub struct paimon_blob_reader {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_blob_stream {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_identifier {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_table {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_read_builder {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_resource_context {
    pub inner: *mut c_void,
}

/// Required callbacks for a host memory pool. Calls may run concurrently on
/// arbitrary threads, including Rust runtime threads. Callbacks must not unwind,
/// re-enter a consumer or wait for it to reclaim memory.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct paimon_memory_pool_callbacks_v1 {
    /// Charge bytes synchronously and return zero. On rejection, leave host
    /// usage unchanged and return a nonzero value.
    pub try_reserve: Option<unsafe extern "C" fn(user_data: *mut c_void, bytes: usize) -> i32>,
    /// Return previously charged bytes. This must not fail.
    pub release: Option<unsafe extern "C" fn(user_data: *mut c_void, bytes: usize)>,
    /// Drop the host reference once, after the last context and reservation.
    pub destroy: Option<unsafe extern "C" fn(user_data: *mut c_void)>,
}

#[repr(C)]
pub struct paimon_resource_metrics {
    pub reserved_memory_bytes: usize,
    pub peak_reserved_memory_bytes: usize,
}

/// Internal state for ReadBuilder that stores table, projection columns, and filter.
pub(crate) struct ReadBuilderState {
    pub table: Table,
    pub resources: Option<ResourceContext>,
    pub projected_columns: Option<Vec<String>>,
    pub read_type: Option<Vec<DataField>>,
    pub index_score_name: Option<String>,
    pub filter: Option<Predicate>,
    pub case_sensitive: bool,
    pub limit: Option<usize>,
}

/// Internal state for TableScan that stores table and filter.
pub(crate) struct TableScanState {
    pub table: Table,
    pub read_type: Option<Vec<DataField>>,
    pub filter: Option<Predicate>,
    pub limit: Option<usize>,
}

#[repr(C)]
pub struct paimon_table_scan {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_table_read {
    pub inner: *mut c_void,
}

/// Owned state for reconstructing a table read over planned or imported splits.
pub(crate) struct TableReadState {
    pub table: Table,
    pub resources: Option<ResourceContext>,
    pub read_type: Vec<DataField>,
    pub filter: Option<Predicate>,
    pub index_score_name: Option<String>,
}

impl TableReadState {
    pub(crate) fn table_read(&self, fields: Vec<DataField>) -> TableRead<'_> {
        let mut read = TableRead::new(&self.table, fields, Vec::new());
        // Imported splits have not passed through this builder's partition pruning.
        if let Some(filter) = &self.filter {
            read = read.with_filter(filter.clone());
        }
        if let Some(resources) = &self.resources {
            read = read.with_resources(resources.clone());
        }
        read
    }
}

/// Opaque plan whose work units are complete before/after bucket pairs.
pub struct paimon_diff_plan(pub(crate) paimon::IncrementalPlan);

#[repr(C)]
pub struct paimon_plan {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_record_batch_reader {
    pub inner: *mut c_void,
}

/// Opaque wrapper around a Predicate.
#[repr(C)]
pub struct paimon_predicate {
    pub inner: *mut c_void,
}

/// Opaque handle owning a system table read and its table view.
pub struct paimon_system_read(pub(crate) paimon::table::SystemRead);

/// Opaque handle owning the table and the full-text search configuration.
pub struct paimon_full_text_search_builder(
    pub(crate) paimon::table::FullTextSearchBuilder<'static>,
);

/// Opaque wrapper around a vector-search builder.
#[repr(C)]
pub struct paimon_vector_search_builder {
    pub inner: *mut c_void,
}

/// Owned vector scan, usable after its builder is freed.
#[repr(C)]
pub struct paimon_vector_scan {
    pub inner: *mut c_void,
}

/// Owned snapshot-scoped vector plan, shared by DE and PK reads.
#[repr(C)]
pub struct paimon_vector_plan {
    pub inner: *mut c_void,
}

/// Owned vector query and output projection.
#[repr(C)]
pub struct paimon_vector_read {
    pub inner: *mut c_void,
}

/// A decoded Java PK bucket split. Free with paimon_bucket_vector_search_split_free.
#[repr(C)]
pub struct paimon_bucket_vector_search_split {
    pub inner: *mut c_void,
}

pub(crate) struct VectorReadState {
    pub read: paimon::table::VectorRead,
    pub projection: Option<Vec<String>>,
}

/// Internal state for a vector-search builder: the table plus the query
/// parameters accumulated by the setters before the search is run.
pub(crate) struct VectorSearchState {
    // Read by the search terminal that runs the accumulated query.
    pub table: Table,
    pub vector_column: Option<String>,
    pub query_vector: Option<Vec<f32>>,
    pub limit: Option<usize>,
    pub options: std::collections::HashMap<String, String>,
    pub filter: Option<Predicate>,
    pub row_range: Option<(i64, i64)>,
    pub include_row_ids: Option<roaring::RoaringTreemap>,
    pub distance_range: Option<paimon::table::VectorDistanceRange>,
    pub distance_metric: Option<String>,
    // Optional column projection applied by `execute_read` (plus the always-appended
    // `__paimon_search_score`). `None` materializes every user column.
    pub projection: Option<Vec<String>>,
}

/// A typed literal value for predicate comparison, passed across FFI.
///
/// # Design
///
/// We use a tagged flat struct instead of opaque heap-allocated handles
/// (like DuckDB's `duckdb_value`). The trade-off:
///
/// - **Pro**: Zero allocation — the entire datum is passed by value on the
///   stack, with no heap round-trips or free calls needed. This keeps the
///   FFI surface minimal and the Go/C caller simple.
/// - **Con**: The struct is larger than any single variant needs, wasting
///   some bytes per datum (currently ~56 bytes vs. ~16 for the largest
///   single variant).
///
/// Since datums are only used for predicate construction (not a hot path),
/// the extra size is acceptable.
///
/// # Tags
///
/// - 0: Bool, 1: TinyInt, 2: SmallInt, 3: Int, 4: Long
/// - 5: Float, 6: Double, 7: String, 8: Date, 9: Time
/// - 10: Timestamp, 11: LocalZonedTimestamp, 12: Decimal, 13: Bytes
///
/// `tag` determines which value fields are valid:
/// - `Bool`/`TinyInt`/`SmallInt`/`Int`/`Long`/`Date`/`Time` → `int_val`
/// - `Float`/`Double` → `double_val`
/// - `String`/`Bytes` → `str_data` + `str_len`
/// - `Timestamp`/`LocalZonedTimestamp` → `int_val` (millis) + `int_val2` (nanos)
/// - `Decimal` → `int_val` + `int_val2` (unscaled i128) + `uint_val` (precision) + `uint_val2` (scale)
#[repr(C)]
#[derive(Default)]
pub struct paimon_datum {
    pub tag: i32,
    pub int_val: i64,
    pub double_val: f64,
    pub str_data: *const u8,
    pub str_len: usize,
    pub int_val2: i64,
    pub uint_val: u32,
    pub uint_val2: u32,
}

/// A single Arrow record batch exported via the Arrow C Data Interface.
///
/// `array` and `schema` point to heap-allocated ArrowArray and ArrowSchema
/// structs. After importing the data, call `paimon_arrow_batch_free` to free
/// the container structs.
#[repr(C)]
pub struct paimon_arrow_batch {
    /// Pointer to a heap-allocated ArrowArray.
    pub array: *mut c_void,
    /// Pointer to a heap-allocated ArrowSchema.
    pub schema: *mut c_void,
}

// === Write/Commit opaque types ===

pub(crate) struct WriteBuilderState {
    pub table: Table,
    pub commit_user: String,
    pub overwrite: bool,
    pub resources: Option<ResourceContext>,
}

pub(crate) struct PostponeFixedBucketWriteBuilderState {
    pub table: Table,
    pub commit_user: String,
    pub overwrite: bool,
    pub bucket_plan: Option<PostponeBucketPlan>,
    pub resources: Option<ResourceContext>,
}

pub(crate) struct TableWriteState {
    pub write: Box<TableWrite>,
    pub overwrite: bool,
    pub target_schema: Arc<ArrowSchema>,
    pub table_location: String,
    pub commit_user: String,
}

pub(crate) struct PostponeFixedBucketTableWriteState {
    pub write: Box<PostponeFixedBucketTableWrite>,
    pub overwrite: bool,
    pub target_schema: Arc<ArrowSchema>,
    pub table_location: String,
    pub commit_user: String,
}

pub(crate) struct TableCommitState {
    pub commit: TableCommit,
    pub overwrite: bool,
    pub is_format_table: bool,
    pub table_location: String,
    pub commit_user: String,
}

pub(crate) struct PostponeFixedBucketTableCommitState {
    pub commit: PostponeFixedBucketTableCommit,
    pub overwrite: bool,
    pub table_location: String,
    pub commit_user: String,
}

pub(crate) struct CommitMessagesState {
    pub messages: Vec<CommitMessage>,
    pub overwrite: bool,
    pub table_location: String,
    pub commit_user: String,
}

pub(crate) struct PostponeFixedBucketCommitMessagesState {
    pub messages: Vec<CommitMessage>,
    pub overwrite: bool,
    pub table_location: String,
    pub commit_user: String,
}

#[repr(C)]
pub struct paimon_write_builder {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_table_write {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_table_commit {
    pub inner: *mut c_void,
}

/// Opaque container for commit messages and their write or import context.
#[repr(C)]
pub struct paimon_commit_messages {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_postpone_fixed_bucket_write_builder {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_postpone_fixed_bucket_table_write {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_postpone_fixed_bucket_table_commit {
    pub inner: *mut c_void,
}

#[repr(C)]
pub struct paimon_postpone_fixed_bucket_commit_messages {
    pub inner: *mut c_void,
}

/// Opaque handle to a Paimon bucket router.
///
/// Concurrent routing is supported. Setting a plan or freeing the router
/// requires exclusive access. Free it with `paimon_bucket_router_free`.
#[repr(C)]
pub struct paimon_bucket_router {
    pub inner: *mut c_void,
}
