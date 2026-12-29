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

use crate::error::paimon_error;
use crate::types::*;

#[repr(C)]
pub struct paimon_result_blob_reader {
    pub reader: *mut paimon_blob_reader,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_blob_stream {
    pub stream: *mut paimon_blob_stream,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_blob_stream_read {
    pub bytes_read: usize,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_blob_stream_seek {
    pub position: u64,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_read_blobs {
    pub blobs: paimon_bytes_array,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_catalog_new {
    pub catalog: *mut paimon_catalog,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_file_io_new {
    pub file_io: *mut paimon_file_io,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_identifier_new {
    pub identifier: *mut paimon_identifier,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_get_table {
    pub table: *mut paimon_table,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_get_tag {
    pub tag: paimon_bytes,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_string_list {
    pub string_list: paimon_string_list,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_latest_snapshot {
    pub snapshot: paimon_bytes,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_new_read {
    pub read: *mut paimon_table_read,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_system_read {
    pub read: *mut paimon_system_read,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_read_builder {
    pub read_builder: *mut paimon_read_builder,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_resource_context {
    pub context: *mut paimon_resource_context,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_table_scan {
    pub scan: *mut paimon_table_scan,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_diff_plan {
    pub plan: *mut paimon_diff_plan,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_diff_pair {
    pub before: paimon_bytes_array,
    pub after: paimon_bytes_array,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_plan {
    pub plan: *mut paimon_plan,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_record_batch_reader {
    pub reader: *mut paimon_record_batch_reader,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_predicate {
    pub predicate: *mut paimon_predicate,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_next_batch {
    pub batch: paimon_arrow_batch,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_full_text_search_builder {
    pub builder: *mut paimon_full_text_search_builder,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_vector_search_builder {
    pub builder: *mut paimon_vector_search_builder,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_vector_scan {
    pub scan: *mut paimon_vector_scan,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_vector_plan {
    pub plan: *mut paimon_vector_plan,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_vector_read {
    pub read: *mut paimon_vector_read,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_bucket_vector_search_split {
    pub split: *mut paimon_bucket_vector_search_split,
    pub error: *mut paimon_error,
}

// === Write/Commit result types ===

#[repr(C)]
pub struct paimon_result_write_builder {
    pub write_builder: *mut paimon_write_builder,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_table_write {
    pub write: *mut paimon_table_write,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_table_commit {
    pub commit: *mut paimon_table_commit,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_prepare_commit {
    pub messages: *mut paimon_commit_messages,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_bytes_array {
    pub bytes: paimon_bytes_array,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_postpone_fixed_bucket_write_builder {
    pub write_builder: *mut paimon_postpone_fixed_bucket_write_builder,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_postpone_fixed_bucket_table_write {
    pub write: *mut paimon_postpone_fixed_bucket_table_write,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_postpone_fixed_bucket_table_commit {
    pub commit: *mut paimon_postpone_fixed_bucket_table_commit,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_postpone_fixed_bucket_prepare_commit {
    pub messages: *mut paimon_postpone_fixed_bucket_commit_messages,
    pub error: *mut paimon_error,
}

#[repr(C)]
pub struct paimon_result_bucket_router {
    pub router: *mut paimon_bucket_router,
    pub error: *mut paimon_error,
}

/// JSON-encoded signed request. Free `request` with `paimon_bytes_free`.
#[repr(C)]
pub struct paimon_result_presigned_blob {
    pub request: paimon_bytes,
    pub error: *mut paimon_error,
}
