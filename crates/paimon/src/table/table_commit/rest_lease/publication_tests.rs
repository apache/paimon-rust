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

use super::super::auto_index_tests::messages;
use crate::catalog::Identifier;
use crate::spec::{DataType, IntType, Schema};
use crate::{Options, Table, TableCommit};
use axum::extract::State;
use axum::http::{StatusCode, Uri};
use axum::{routing::get, Json, Router};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq)]
enum Fault {
    UnavailableAfterCommit,
    LostLease,
    LostIndexResponse,
    LostIndexLease,
}

struct Catalog {
    fault: Fault,
    table: Value,
    head: Option<Value>,
    events: Vec<String>,
    publications: usize,
    acquisitions: usize,
    owner: Option<String>,
}

type Server = Arc<Mutex<Catalog>>;

async fn read(State(server): State<Server>, uri: Uri) -> Json<Value> {
    let (head, expire) = {
        let mut catalog = server.lock().unwrap();
        if !uri.path().ends_with("/snapshot") {
            return Json(catalog.table.clone());
        }
        let expire = matches!(catalog.fault, Fault::LostLease | Fault::LostIndexLease)
            && catalog
                .events
                .last()
                .is_some_and(|event| event == "commit-lock");
        catalog.events.push("read".into());
        (catalog.head.clone(), expire && catalog.acquisitions == 1)
    };
    if expire {
        // Hold the refresh past the first grant. The server rejects renewals.
        tokio::time::sleep(Duration::from_millis(1200)).await;
    }
    Json(json!({"snapshot":head.map(|snapshot| json!({"snapshot":snapshot}))}))
}

async fn publish(
    State(server): State<Server>,
    uri: Uri,
    Json(body): Json<Value>,
) -> (StatusCode, Json<Value>) {
    let mut catalog = server.lock().unwrap();
    let action = uri.path().rsplit('/').next().unwrap();
    catalog.events.push(action.into());
    let unavailable = (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(json!({"message":"unavailable","code":503})),
    );
    let response = match action {
        "commit" => {
            catalog.publications += 1;
            let attempt = (catalog.fault, catalog.publications);
            if matches!(attempt, (Fault::LostLease, 1) | (Fault::LostIndexLease, 2)) {
                return (StatusCode::OK, Json(json!({"success":false})));
            }
            if let Some(owner) = &catalog.owner {
                assert_eq!(
                    body["snapshot"]["commitUser"].as_str(),
                    Some(owner.as_str())
                );
            }
            catalog.head = Some(body["snapshot"].clone());
            if matches!(
                attempt,
                (Fault::UnavailableAfterCommit, 1) | (Fault::LostIndexResponse, 2)
            ) {
                return unavailable;
            }
            json!({"success":true})
        }
        "commit-lock" => {
            catalog.acquisitions += 1;
            if catalog.fault == Fault::UnavailableAfterCommit && catalog.acquisitions == 1 {
                return unavailable;
            }
            catalog.owner = Some(body["commitUser"].as_str().unwrap().into());
            let duration = if catalog.acquisitions == 1 {
                1000
            } else {
                60000
            };
            json!({"acquired":true, "commitUser":body["commitUser"], "leaseMillis":duration})
        }
        "renew" => json!({"acquired":false}),
        "release" => {
            catalog.owner = None;
            json!({})
        }
        _ => panic!("Unexpected request {uri}"),
    };
    (StatusCode::OK, Json(response))
}

async fn setup(fault: Fault) -> (Table, Server) {
    let mut schema = Schema::builder()
        .column("id", DataType::Int(IntType::new()))
        .column("value", DataType::Int(IntType::new()))
        .option("rest.commit.lock-enabled", "true")
        .option("rest.commit.retry-acquire-lock", "true")
        .option(
            "commit.max-retries",
            if fault == Fault::LostIndexLease {
                "1"
            } else {
                "2"
            },
        )
        .option("commit.min-retry-wait", "1 ms");
    if matches!(fault, Fault::LostIndexLease | Fault::LostIndexResponse) {
        schema = schema
            .option("write-only", "false")
            .option("row-tracking.enabled", "true")
            .option("data-evolution.enabled", "true")
            .option("global-index.btree.index-columns", "id");
    } else {
        // Isolate the publication protocol from post-commit compaction reads.
        schema = schema.option("write-only", "true");
    }
    if fault == Fault::LostIndexResponse {
        schema = schema.option("commit.timeout", "0 ms");
    }
    let response = json!({
        "database":"db", "name":"t", "id":"uuid", "schemaId":0,
        "path":"memory:/rest-lease", "isExternal":false, "schema":schema.build().unwrap()
    });
    let server = Arc::new(Mutex::new(Catalog {
        fault,
        table: response.clone(),
        head: None,
        events: vec![],
        publications: 0,
        acquisitions: 0,
        owner: None,
    }));
    let router = Router::new()
        .fallback(get(read).post(publish))
        .with_state(server.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut options = Options::new();
    options.set("uri", format!("http://{}", listener.local_addr().unwrap()));
    options.set("warehouse", "test");
    options.set("token.provider", "bear");
    options.set("token", "test_token");
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let table = Table::from_rest_response(
        Identifier::new("db", "t"),
        serde_json::from_value(response).unwrap(),
        options,
    )
    .await
    .unwrap();
    (table, server)
}

async fn commit(table: &Table) -> crate::Result<()> {
    TableCommit::new(table.clone(), "writer".into())
        .commit_with_identifier(messages(table, vec![1, 2]).await, 7)
        .await
}

#[tokio::test]
async fn acquisition_failure_retains_the_unknown_publication_for_duplicate_detection() {
    let (table, server) = setup(Fault::UnavailableAfterCommit).await;
    commit(&table).await.unwrap();
    let catalog = server.lock().unwrap();
    assert_eq!(catalog.publications, 1);
    assert!(
        catalog.events.ends_with(&[
            "commit".into(),
            "commit-lock".into(),
            "release".into(),
            "commit-lock".into(),
            "read".into(),
            "release".into(),
        ]),
        "{:?}",
        catalog.events
    );
}

#[tokio::test]
async fn lost_lease_requires_reacquisition_and_refresh_before_publication() {
    let (table, server) = setup(Fault::LostLease).await;
    commit(&table).await.unwrap();
    let catalog = server.lock().unwrap();
    assert_eq!(catalog.publications, 2);
    assert_eq!(catalog.acquisitions, 2);
    assert!(
        catalog.events.ends_with(&[
            "release".into(),
            "commit-lock".into(),
            "read".into(),
            "commit".into(),
            "release".into(),
        ]),
        "{:?}",
        catalog.events
    );
}

#[tokio::test]
async fn index_timeout_allows_one_last_read_without_republication() {
    let (table, server) = setup(Fault::LostIndexResponse).await;
    commit(&table).await.unwrap();
    let catalog = server.lock().unwrap();
    assert_eq!(catalog.publications, 2);
    assert_eq!(catalog.acquisitions, 0);
    assert_eq!(catalog.head.as_ref().unwrap()["id"], 2);
    assert!(catalog.events.ends_with(&["commit".into(), "read".into()]));
}

#[tokio::test]
async fn lost_index_lease_discards_only_the_unpublished_build() {
    let (table, server) = setup(Fault::LostIndexLease).await;
    let error = commit(&table).await.unwrap_err();
    assert!(
        error.to_string().contains("REST commit lease expired"),
        "{error}"
    );
    let files = table
        .file_io()
        .list_status(&format!("{}/index", table.location()))
        .await
        .unwrap();
    assert!(files.iter().all(|file| file.is_dir), "{files:?}");
    let catalog = server.lock().unwrap();
    assert_eq!(catalog.publications, 2);
    assert_eq!(catalog.head.as_ref().unwrap()["id"], 1);
}
