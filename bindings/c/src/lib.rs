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

//! Arrow table reads use Paimon's logical type mapping.
//! VARIANT preserves its binary value and metadata; SQL NULL uses struct validity.

// This crate is the C binding for the Paimon project.
// So it's type node can't meet camel case.
#![allow(non_camel_case_types)]

mod audit_read;
mod blob_reader;
mod bucket_router;
mod bucket_vector_search_split;
mod catalog;
mod diff_read;
mod error;
mod file_io;
mod full_text_search;
mod identifier;
mod resource;
mod result;
mod search;
mod system_read;
mod table;
#[cfg(test)]
mod tests;
mod types;
mod vector_read;
mod vector_scan;
mod vector_search;
mod write;

use std::sync::OnceLock;
use tokio::runtime::Runtime;

static RUNTIME: OnceLock<Runtime> = OnceLock::new();

fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| Runtime::new().expect("Failed to create tokio runtime"))
}
