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

//! Authentication module for REST API.

#[cfg(feature = "storage-oss")]
mod assume_role;
#[cfg(feature = "storage-oss")]
pub use assume_role::DLFAssumeRoleTokenLoader;

/// Capability probe for the language bindings.
#[cfg(feature = "internal-api")]
pub const fn supports_dlf_assume_role() -> bool {
    cfg!(feature = "storage-oss")
}

mod base;
mod bearer_provider;
mod dlf_endpoint;
mod dlf_factory;
mod dlf_openapi_actions;
mod dlf_openapi_v4_signer;
mod dlf_provider;
mod dlf_signer;
mod factory;

pub use base::{AuthProvider, RESTAuthFunction, RESTAuthParameter};
pub use bearer_provider::BearerTokenAuthProvider;
pub use dlf_factory::DLFAuthProviderFactory;
pub use dlf_provider::{
    DLFAuthProvider, DLFECSTokenLoader, DLFLocalFileTokenLoader, DLFToken, DLFTokenLoader,
    DLFTokenRefreshPolicy,
};
pub use factory::AuthProviderFactory;
