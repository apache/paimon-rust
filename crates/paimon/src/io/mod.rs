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

pub(crate) mod cache;
mod file_io;
pub(crate) mod index_cache;
pub(crate) mod metadata_cache;
pub(crate) mod uri_reader;
pub use file_io::*;
pub use uri_reader::{UriInputStream, UriReader, UriReaderFactory};

mod storage;
pub use storage::*;

#[cfg(any(
    feature = "storage-azdls",
    feature = "storage-cos",
    feature = "storage-gcs",
    feature = "storage-obs",
    feature = "storage-oss",
    feature = "storage-s3"
))]
fn with_executor(op: opendal::Operator) -> opendal::Operator {
    // OpenDAL uses the operation executor for concurrent multipart writes
    // and retry backoff, including native SDKs without an HTTP transport.
    let context = op.context().with_executor(opendal::Executor::with(
        opendal_executor_tokio::TokioExecutor::default(),
    ));
    op.with_context(context)
}

#[cfg(any(
    feature = "storage-azdls",
    feature = "storage-cos",
    feature = "storage-gcs",
    feature = "storage-obs",
    feature = "storage-oss",
    feature = "storage-s3"
))]
fn with_http_transport(op: opendal::Operator, user_agent: &str) -> opendal::Operator {
    let transport = opendal::HttpTransporter::new(user_agent::UserAgentTransport::new(user_agent));
    let context = op.context().with_http_transport(transport);
    with_executor(op.with_context(context))
}

#[cfg(any(
    feature = "storage-azdls",
    feature = "storage-cos",
    feature = "storage-gcs",
    feature = "storage-obs",
    feature = "storage-oss",
    feature = "storage-s3"
))]
mod user_agent;

#[cfg(any(
    feature = "storage-s3",
    feature = "storage-cos",
    feature = "storage-azdls",
    feature = "storage-obs",
    feature = "storage-gcs"
))]
mod storage_config;

#[cfg(feature = "storage-fs")]
mod storage_fs;
#[cfg(feature = "storage-fs")]
use storage_fs::*;

#[cfg(feature = "storage-memory")]
mod storage_memory;
#[cfg(feature = "storage-memory")]
use storage_memory::*;

#[cfg(feature = "storage-oss")]
mod oss_presign;
#[cfg(feature = "storage-oss")]
pub(crate) mod storage_oss;
#[cfg(feature = "storage-oss")]
pub use oss_presign::PresignedBlob;
#[cfg(feature = "storage-oss")]
use storage_oss::*;

#[cfg(any(feature = "storage-jindo", feature = "storage-oss-cpp"))]
mod oss_native;

#[cfg(feature = "storage-jindo")]
mod storage_jindo;
#[cfg(feature = "storage-jindo")]
use storage_jindo::*;

#[cfg(feature = "storage-oss-cpp")]
mod storage_oss_cpp;
#[cfg(feature = "storage-oss-cpp")]
use storage_oss_cpp::*;

#[cfg(feature = "storage-s3")]
mod storage_s3;
#[cfg(feature = "storage-s3")]
use storage_s3::*;

#[cfg(feature = "storage-cos")]
mod storage_cos;
#[cfg(feature = "storage-cos")]
use storage_cos::*;

#[cfg(feature = "storage-azdls")]
mod storage_azdls;
#[cfg(feature = "storage-azdls")]
use storage_azdls::*;

#[cfg(feature = "storage-obs")]
mod storage_obs;
#[cfg(feature = "storage-obs")]
use storage_obs::*;

#[cfg(feature = "storage-gcs")]
mod storage_gcs;
#[cfg(feature = "storage-gcs")]
use storage_gcs::*;

#[cfg(feature = "storage-hdfs")]
mod storage_hdfs;
#[cfg(feature = "storage-hdfs")]
use storage_hdfs::*;
