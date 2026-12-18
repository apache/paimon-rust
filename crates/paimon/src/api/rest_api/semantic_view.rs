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

//! Semantic views store opaque, format-labelled documents.

use http::Method;
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{HttpClient, Identifier, PagedList, RESTApi};
use crate::api::management::is_blank;
use crate::{Error, Result};

/// The server validates the syntax of the document. Preserve the original text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SemanticViewDefinition {
    pub format: String,
    pub content: String,
}

impl SemanticViewDefinition {
    fn validate(&self) -> Result<()> {
        non_blank(&self.format, "Semantic view format")?;
        non_blank(&self.content, "Semantic view content")?;
        if self.content.len() > 1024 * 1024 {
            return Err(Error::ConfigInvalid {
                message: "Semantic view content must not exceed 1 MiB in UTF-8".into(),
            });
        }
        Ok(())
    }
}

/// The value stored by the server, returned on reads and upserts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetSemanticViewResponse {
    pub name: String,
    pub definition: SemanticViewDefinition,
}

fn non_blank(value: &str, label: &str) -> Result<()> {
    if is_blank(value) {
        return Err(Error::ConfigInvalid {
            message: format!("{label} must not be blank"),
        });
    }
    Ok(())
}

fn invalid_response(message: &str) -> Error {
    Error::UnexpectedError {
        message: message.into(),
        source: None,
    }
}

// Decode nullable wire fields before constructing the validated public response.
#[derive(Deserialize)]
struct StoredView {
    name: Option<String>,
    definition: Option<StoredDefinition>,
}

#[derive(Deserialize)]
struct StoredDefinition {
    format: Option<String>,
    content: Option<String>,
}

fn saved_view(response: Option<StoredView>) -> Result<GetSemanticViewResponse> {
    let view =
        response.ok_or_else(|| invalid_response("Semantic view response must not be null"))?;
    let name = view.name.unwrap_or_default();
    let stored = view
        .definition
        .ok_or_else(|| invalid_response("Semantic view definition must not be null"))?;
    let definition = SemanticViewDefinition {
        format: stored.format.unwrap_or_default(),
        content: stored.content.unwrap_or_default(),
    };
    non_blank(&name, "Semantic view name")
        .and_then(|()| definition.validate())
        .map_err(|e| invalid_response(&e.to_string()))?;
    Ok(GetSemanticViewResponse { name, definition })
}

impl RESTApi {
    fn semantic_view_path(&self, id: &Identifier) -> Result<String> {
        non_blank(id.database(), "Database name")?;
        non_blank(id.object(), "Semantic view name")?;
        Ok(self
            .resource_paths
            .semantic_view(id.database(), id.object()))
    }

    async fn read_semantic_view<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        if path.split('/').any(|s| matches!(s, "%2E" | "%2E%2E")) {
            let text = self
                .client
                .request_exact(Method::GET, path, params, None)
                .await?;
            HttpClient::parse_json(&text)
        } else {
            self.client.get(path, Some(params)).await
        }
    }

    /// Create or replace a semantic view in one request.
    pub async fn upsert_semantic_view(
        &self,
        id: &Identifier,
        definition: &SemanticViewDefinition,
    ) -> Result<GetSemanticViewResponse> {
        let path = self.semantic_view_path(id)?;
        definition.validate()?;
        let body = serde_json::json!({ "definition": definition }).to_string();
        let text = self
            .client
            .request_exact(Method::POST, &path, &[], Some(body))
            .await?;
        if text.trim().is_empty() {
            return Err(invalid_response("Semantic view response body is null"));
        }
        saved_view(HttpClient::parse_json(&text)?)
    }

    /// Fetch the complete stored definition.
    pub async fn get_semantic_view(&self, id: &Identifier) -> Result<GetSemanticViewResponse> {
        let path = self.semantic_view_path(id)?;
        saved_view(self.read_semantic_view(&path, &[]).await?)
    }

    /// List one page of visible names with a server-supplied continuation token.
    pub async fn list_semantic_views_paged(
        &self,
        database: &str,
        max_results: Option<i32>,
        page_token: Option<&str>,
    ) -> Result<PagedList<String>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct ListSemanticViewsResponse {
            semantic_views: Option<Vec<String>>,
            next_page_token: Option<String>,
        }

        non_blank(database, "Database name")?;
        let mut params = Vec::new();
        if let Some(limit) = max_results {
            if !(1..=1000).contains(&limit) {
                return Err(Error::ConfigInvalid {
                    message: "max_results must be between 1 and 1000".into(),
                });
            }
            params.push((Self::MAX_RESULTS, limit.to_string()));
        }
        if let Some(token) = page_token {
            params.push((Self::PAGE_TOKEN, token.to_string()));
        }
        let path = self.resource_paths.semantic_views(database);
        let page: Option<ListSemanticViewsResponse> =
            self.read_semantic_view(&path, &params).await?;
        let page =
            page.ok_or_else(|| invalid_response("Semantic view list response must not be null"))?;
        Ok(PagedList::new(
            page.semantic_views.unwrap_or_default(),
            page.next_page_token,
        ))
    }

    /// Delete an existing view. Preserve missing-resource errors.
    pub async fn delete_semantic_view(&self, id: &Identifier) -> Result<()> {
        let path = self.semantic_view_path(id)?;
        self.client
            .request_exact(Method::DELETE, &path, &[], None)
            .await?;
        Ok(())
    }
}
