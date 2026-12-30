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

//! REST API module for Paimon.
//!
//! This module provides REST API client, request, and response types.

pub mod api_request;
pub mod auth;
pub mod management;
pub mod model;
pub mod resource_paths;
pub mod rest_api;
pub mod rest_client;
pub mod rest_error;
pub mod rest_util;

mod api_response;
mod user_agent;

// Re-export request types
pub use api_request::{
    AlterDatabaseRequest, AlterTableRequest, AlterViewRequest, AuthTableQueryRequest,
    CreateBranchRequest, CreateDatabaseRequest, CreateFunctionRequest, CreatePartitionsRequest,
    CreateTableRequest, CreateTagRequest, CreateViewRequest, DropPartitionsRequest,
    DropPolicyRequest, ForwardBranchRequest, ListPartitionsByFilterRequest,
    ListPartitionsByNamesRequest, PolicyRequest, RenameTableRequest, RevokePermissionRequest,
    RollbackTableRequest,
};

// Re-export response types
pub use api_response::{
    AuditRESTResponse, AuthTableQueryResponse, ConfigResponse, ErrorResponse, GetDatabaseResponse,
    GetFunctionResponse, GetTableResponse, GetTableSnapshotResponse, GetTableTokenResponse,
    GetTagResponse, GetViewResponse, ListBranchesResponse, ListDatabasesResponse,
    ListFunctionsResponse, ListPartitionsResponse, ListPermissionsResponse, ListPoliciesResponse,
    ListTablesResponse, ListTagsResponse, ListViewsResponse, PagedList, TableSnapshot,
};

// Re-export management types
pub use management::{
    ColumnMask, DataPolicy, ListPermissionsRequest, ListPoliciesRequest, PermissionAccess,
    PermissionAssignment, PermissionColumns, PermissionResource, PolicyType, ResourceType,
    RowFilter,
};

// Re-export error types
pub use rest_error::RestError;

// Re-export utility types
pub use resource_paths::ResourcePaths;
pub use rest_util::RESTUtil;

// Re-export auth types
pub use auth::{
    AuthProvider, AuthProviderFactory, BearerTokenAuthProvider, RESTAuthFunction, RESTAuthParameter,
};
