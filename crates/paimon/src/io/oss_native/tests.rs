// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Both SDKs talk to the same local OSS protocol fixture using dummy credentials.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, Method, Response, StatusCode, Uri};
use opendal::ErrorKind;
use percent_encoding::percent_decode;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::oneshot;

use crate::io::FileIOBuilder;
use crate::spec::{CommitKind, Snapshot};
use crate::table::SnapshotManager;

const CHUNK: usize = 100 * 1024;

#[derive(Default)]
struct Store {
    files: HashMap<String, Bytes>,
    parts: BTreeMap<usize, Bytes>,
    conditions: Vec<(String, bool)>,
    completions: Vec<String>,
    aborts: usize,
    snapshot_puts: usize,
    hold_init: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}

fn error(status: StatusCode, code: &str) -> Response<Bytes> {
    Response::builder()
        .status(status)
        .header("x-oss-request-id", "test")
        .body(Bytes::from(format!(
            "<Error><Code>{code}</Code><Message>test</Message><RequestId>test</RequestId></Error>"
        )))
        .unwrap()
}

// JindoSDK 6.10.4 looks up Content-Length and ETag case-sensitively.
// Use the exact OSS spelling on the wire (axum lowercases response names).
async fn serve_one(stream: tokio::net::TcpStream, state: Arc<Mutex<Store>>) {
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    if stream.read_line(&mut line).await.unwrap() == 0 {
        return;
    }
    let mut request = line.split_whitespace();
    let method = request.next().unwrap().parse().unwrap();
    let uri: Uri = request.next().unwrap().parse().unwrap();
    let mut headers = HeaderMap::new();
    loop {
        line.clear();
        stream.read_line(&mut line).await.unwrap();
        if line.trim().is_empty() {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        headers.insert(
            HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.trim().parse().unwrap(),
        );
    }
    if headers.contains_key("expect") {
        stream
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await
            .unwrap();
    }
    let len = headers
        .get("content-length")
        .map_or(0, |v| v.to_str().unwrap().parse().unwrap());
    let mut body = vec![0; len];
    stream.read_exact(&mut body).await.unwrap();
    if method == Method::POST && uri.path().ends_with("slow-init") {
        let hold = state.lock().unwrap().hold_init.take();
        if let Some((started, release)) = hold {
            started.send(()).unwrap();
            let _ = release.await;
        }
    }
    let response = {
        let mut store = state.lock().unwrap();
        let lost = method == Method::PUT && uri.path().ends_with("snapshot-2");
        let response = mock(&mut store, method, uri, headers, body.into());
        if lost {
            store.snapshot_puts += 1;
            if store.snapshot_puts == 1 {
                assert!(response.status().is_success());
                return;
            }
        }
        response
    };
    let mut head = format!("HTTP/1.1 {}\r\nConnection: close\r\n", response.status());
    if !response.headers().contains_key("content-length") {
        head.push_str(&format!("Content-Length: {}\r\n", response.body().len()));
    }
    for (name, value) in response.headers() {
        let name = match name.as_str() {
            "content-length" => "Content-Length",
            "content-range" => "Content-Range",
            "etag" => "ETag",
            "last-modified" => "Last-Modified",
            other => other,
        };
        head.push_str(&format!("{name}: {}\r\n", value.to_str().unwrap()));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(response.body()).await.unwrap();
}

fn mock(
    store: &mut Store,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response<Bytes> {
    let params = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .into_owned()
        .collect::<HashMap<_, _>>();
    let key = percent_decode(uri.path().as_bytes())
        .decode_utf8()
        .unwrap()
        .into_owned();
    let exclusive = headers
        .get("x-oss-forbid-overwrite")
        .is_some_and(|v| v == "true");
    let ok = Response::builder().header("x-oss-request-id", "test");
    if method == Method::HEAD {
        let Some(file) = store.files.get(&key) else {
            return error(StatusCode::NOT_FOUND, "NoSuchKey");
        };
        return ok
            .header("content-length", file.len())
            .header("etag", "\"data\"")
            .header("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT")
            .header("x-oss-object-type", "Normal")
            .body(Bytes::new())
            .unwrap();
    }
    if method == Method::DELETE {
        if params.contains_key("uploadId") {
            store.aborts += 1;
            store.parts.clear();
        } else {
            store.files.remove(&key);
        }
        return ok.status(204).body(Bytes::new()).unwrap();
    }
    if method == Method::GET {
        if let Some(prefix) = params.get("prefix") {
            let contents = store.files.iter().filter_map(|(key, data)| {
                let name = key.strip_prefix("/bucket/")?;
                name.starts_with(prefix).then(|| format!(
                    "<Contents><Key>{name}</Key><LastModified>2024-01-01T00:00:00.000Z</LastModified><ETag>etag</ETag><Type>Normal</Type><Size>{}</Size><StorageClass>Standard</StorageClass></Contents>", data.len()))
            }).collect::<String>();
            return ok.body(Bytes::from(format!("<ListBucketResult><Name>bucket</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>"))).unwrap();
        }
        let Some(file) = store.files.get(&key) else {
            return error(StatusCode::NOT_FOUND, "NoSuchKey");
        };
        let range = headers["range"]
            .to_str()
            .unwrap()
            .strip_prefix("bytes=")
            .unwrap();
        let (lo, hi) = range.split_once('-').unwrap();
        let (lo, hi) = (lo.parse::<usize>().unwrap(), hi.parse::<usize>().unwrap());
        return ok
            .status(206)
            .header("content-range", format!("bytes {lo}-{hi}/{}", file.len()))
            .header("content-length", hi - lo + 1)
            .body(file.slice(lo..=hi))
            .unwrap();
    }
    if key.ends_with("/denied") {
        return error(StatusCode::FORBIDDEN, "AccessDenied");
    }
    if key.ends_with("/other-conflict") {
        return error(StatusCode::CONFLICT, "OperationAborted");
    }
    if key.ends_with("/snapshot-3") {
        // A spurious conflict with no observable winner is not a definite loss.
        return error(StatusCode::CONFLICT, "FileAlreadyExists");
    }
    if key.ends_with("/snapshot-4") {
        // Same commit user and identifier, different manifests. Comparing only
        // commit identity would incorrectly acknowledge the losing attempt.
        let mut winner: serde_json::Value = serde_json::from_slice(&body).unwrap();
        winner["baseManifestList"] = "winner".into();
        store
            .files
            .insert(key, serde_json::to_vec(&winner).unwrap().into());
        return error(StatusCode::CONFLICT, "FileAlreadyExists");
    }
    if (key.ends_with("/bad-complete") && method == Method::POST && params.contains_key("uploadId"))
        || (key.ends_with("/bad-copy") && headers.contains_key("x-oss-copy-source"))
    {
        return error(StatusCode::OK, "InternalError");
    }
    if let Some(number) = params.get("partNumber") {
        if key.ends_with("/failed-part") && number == "2" {
            return error(StatusCode::FORBIDDEN, "AccessDenied");
        }
        if params["uploadId"] != "upload-1" {
            return error(StatusCode::BAD_REQUEST, "InvalidUploadId");
        }
        store.parts.insert(number.parse().unwrap(), body);
        return ok
            .header("etag", format!("\"part-{number}\""))
            .body(Bytes::new())
            .unwrap();
    }
    if exclusive && store.files.contains_key(&key) {
        return error(StatusCode::CONFLICT, "FileAlreadyExists");
    }
    if method == Method::POST && params.contains_key("uploads") {
        if key.ends_with("/failed-init") {
            return error(StatusCode::FORBIDDEN, "AccessDenied");
        }
        store.conditions.push(("initiate".into(), exclusive));
        return ok.body(Bytes::from("<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><UploadId>upload-1</UploadId></InitiateMultipartUploadResult>")).unwrap();
    }
    let response = if method == Method::POST && params.contains_key("uploadId") {
        store.conditions.push(("complete".into(), exclusive));
        store
            .completions
            .push(String::from_utf8(body.to_vec()).unwrap());
        let data = std::mem::take(&mut store.parts)
            .into_values()
            .flatten()
            .collect::<Vec<_>>();
        store.files.insert(key, data.into());
        "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>key</Key><ETag>done</ETag></CompleteMultipartUploadResult>"
    } else if let Some(source) = headers.get("x-oss-copy-source") {
        let source = percent_decode(source.as_bytes()).decode_utf8().unwrap();
        let data = store.files[source.as_ref()].clone();
        store.files.insert(key, data);
        "<CopyObjectResult><ETag>copy</ETag><LastModified>2024-01-01T00:00:00.000Z</LastModified></CopyObjectResult>"
    } else if method == Method::PUT {
        store.files.insert(key, body);
        ""
    } else {
        return error(StatusCode::BAD_REQUEST, "UnexpectedRequest");
    };
    ok.header("etag", "\"done\"")
        .body(Bytes::from(response))
        .unwrap()
}

pub(in crate::io) async fn check_writes(backend: &str, options: HashMap<String, String>) {
    let state = Arc::new(Mutex::new(Store::default()));
    let shared = state.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve_one(stream, shared.clone()));
        }
    });
    let io = FileIOBuilder::new("oss")
        .with_props(options)
        .with_prop("fs.oss.impl", backend)
        .with_prop("fs.oss.endpoint", endpoint)
        .with_prop("fs.oss.accessKeyId", "test-id")
        .with_prop("fs.oss.accessKeySecret", "test-secret")
        .build()
        .unwrap();
    let path = "oss://bucket/table/data";
    let (op, _) = io.create_static(path).unwrap();
    io.mkdirs("oss://bucket/table").await.unwrap();
    assert!(state.lock().unwrap().files["/bucket/table/"].is_empty());
    let output = io.new_output(path).unwrap();
    output.write(Bytes::new()).await.unwrap();
    assert!(state.lock().unwrap().files["/bucket/table/data"].is_empty());
    // Parquet uses the async writer and publishes on shutdown.
    let mut stream = output.async_writer().await.unwrap();
    stream.write_all(b"da").await.unwrap();
    stream.write_all(b"ta").await.unwrap();
    stream.shutdown().await.unwrap();
    let copy = op
        .copy_with("table/data", "table/copied")
        .if_not_exists(true)
        .await
        .unwrap();
    assert_eq!(copy.content_length(), 4);
    assert_eq!(
        op.copy_with("table/data", "table/copied")
            .if_not_exists(true)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(
        op.reader("table/copied")
            .await
            .unwrap()
            .read(0..4)
            .await
            .unwrap()
            .to_bytes(),
        "data"
    );
    io.delete_file("oss://bucket/table/copied").await.unwrap();
    assert!(!state
        .lock()
        .unwrap()
        .files
        .contains_key("/bucket/table/copied"));

    // Exercise the actual filesystem commit path, including LATEST.
    let manager = SnapshotManager::new(io.clone(), "oss://bucket/table".into());
    let snapshot = |id, user: &str| {
        Snapshot::builder()
            .version(3)
            .id(id)
            .schema_id(0)
            .base_manifest_list("base".to_owned())
            .delta_manifest_list("delta".to_owned())
            .commit_user(user.to_owned())
            .commit_identifier(0)
            .commit_kind(CommitKind::APPEND)
            .time_millis(1000)
            .build()
    };
    let (a, b) = (snapshot(1, "first"), snapshot(1, "second"));
    let (first, second) = tokio::join!(manager.commit_snapshot(&a), manager.commit_snapshot(&b));
    let (first, second) = (first.unwrap(), second.unwrap());
    assert_ne!(first, second);
    assert_eq!(
        state.lock().unwrap().files["/bucket/table/snapshot/snapshot-1"],
        serde_json::to_vec(if first { &a } else { &b }).unwrap()
    );
    assert_eq!(
        state.lock().unwrap().files["/bucket/table/snapshot/LATEST"],
        "1"
    );
    let lost = snapshot(2, "lost-response");
    assert!(manager.commit_snapshot(&lost).await.unwrap());
    if backend == "cpp" {
        assert_eq!(state.lock().unwrap().snapshot_puts, 1);
    } else {
        assert!(state.lock().unwrap().snapshot_puts >= 1);
    }
    assert_eq!(manager.get_snapshot(2).await.unwrap(), lost);
    assert_eq!(
        state.lock().unwrap().files["/bucket/table/snapshot/LATEST"],
        "2"
    );
    assert!(!manager.commit_snapshot(&lost).await.unwrap());
    assert!(manager
        .commit_snapshot(&snapshot(3, "missing"))
        .await
        .is_err());
    assert!(!manager
        .commit_snapshot(&snapshot(4, "racing"))
        .await
        .unwrap());
    assert_eq!(
        state.lock().unwrap().files["/bucket/table/snapshot/LATEST"],
        "2"
    );
    for (key, expected) in [
        ("denied", ErrorKind::PermissionDenied),
        ("other-conflict", ErrorKind::Unexpected),
    ] {
        assert_eq!(
            op.write_with(key, "test")
                .if_not_exists(true)
                .await
                .unwrap_err()
                .kind(),
            expected
        );
    }

    let mut data = vec![1u8; CHUNK];
    data.extend(vec![2u8; CHUNK]);
    data.extend_from_slice(b"last");
    let mut writer = op
        .writer_with("multi")
        .chunk(CHUNK)
        .concurrent(2)
        .if_not_exists(true)
        .await
        .unwrap();
    writer.write(data.clone()).await.unwrap();
    let meta = writer.close().await.unwrap();
    assert_eq!(meta.content_length(), data.len() as u64);
    {
        let store = state.lock().unwrap();
        assert_eq!(store.files["/bucket/multi"], data);
        assert_eq!(
            store.conditions,
            [("initiate".into(), true), ("complete".into(), true)]
        );
        let xml = &store.completions[0];
        let parts = xml.split("<Part>").skip(1).collect::<Vec<_>>();
        assert_eq!(parts.len(), 3, "{xml}");
        for (n, part) in (1..).zip(parts) {
            assert!(
                part.contains(&format!("<PartNumber>{n}</PartNumber>")),
                "{xml}"
            );
            assert!(part.contains(&format!("part-{n}")), "{xml}");
        }
    }

    // Race after initiation. Completion must not overwrite the competing PUT.
    let mut writer = op
        .writer_with("race")
        .chunk(CHUNK)
        .if_not_exists(true)
        .await
        .unwrap();
    writer.write(data.clone()).await.unwrap();
    assert!(!state.lock().unwrap().parts.is_empty());
    op.write("race", "winner").await.unwrap();
    assert_eq!(
        writer.close().await.unwrap_err().kind(),
        ErrorKind::AlreadyExists
    );
    writer.abort().await.unwrap();

    // A failed part must not lead to a completed, truncated object.
    op.write("failed-init", "original").await.unwrap();
    let mut writer = op.writer("failed-init").await.unwrap();
    writer.write(vec![1u8; CHUNK]).await.unwrap();
    assert_eq!(
        writer.write(vec![2u8; CHUNK]).await.unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    assert!(writer.close().await.is_err());
    assert_eq!(
        state.lock().unwrap().files["/bucket/failed-init"],
        "original"
    );

    let mut writer = op.writer_with("failed-part").chunk(CHUNK).await.unwrap();
    writer.write(data.clone()).await.unwrap();
    assert_eq!(
        writer.close().await.unwrap_err().kind(),
        ErrorKind::PermissionDenied
    );
    writer.abort().await.unwrap();

    let mut writer = op.writer_with("aborted").chunk(CHUNK).await.unwrap();
    writer.write(data.clone()).await.unwrap();
    writer.abort().await.unwrap();
    {
        let store = state.lock().unwrap();
        assert_eq!(store.files["/bucket/race"], "winner");
        assert!(!store.files.contains_key("/bucket/failed-part"));
        assert!(!store.files.contains_key("/bucket/aborted"));
        assert!(store.parts.is_empty());
        assert_eq!(store.aborts, 3);
    }

    let mut writer = op.writer_with("bad-complete").chunk(CHUNK).await.unwrap();
    writer.write(data.clone()).await.unwrap();
    assert_eq!(
        writer.close().await.unwrap_err().kind(),
        ErrorKind::Unexpected
    );
    assert_eq!(state.lock().unwrap().aborts, 4);
    drop(writer);

    // FileIO's writer has no explicit abort method.
    let failed = io.new_output("oss://bucket/failed-part").unwrap();
    assert!(failed
        .write(Bytes::from(vec![1; 8 * 1024 * 1024 + 1]))
        .await
        .is_err());
    assert_eq!(state.lock().unwrap().aborts, 5);
    let mut cancelled = op.writer_with("cancelled").chunk(CHUNK).await.unwrap();
    cancelled.write(data.clone()).await.unwrap();
    drop(cancelled);
    wait_for_abort(&state, 6).await;

    // Cancel while the SDK still waits for an upload ID. The task is gone
    // by the time the native call returns, so it cannot run abort itself.
    let (started, entered) = oneshot::channel();
    let (release, held) = oneshot::channel();
    state.lock().unwrap().hold_init = Some((started, held));
    let mut slow = op.writer_with("slow-init").chunk(CHUNK).await.unwrap();
    let task = tokio::spawn(async move { slow.write(data).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), entered)
        .await
        .unwrap()
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    release.send(()).unwrap();
    wait_for_abort(&state, 7).await;

    if backend == "cpp" {
        assert!(op.copy("table/data", "bad-copy").await.is_err());
    }
    op.write("nested-other/file", "keep").await.unwrap();
    for dir in ["empty", "nested"] {
        let path = format!("oss://bucket/{dir}");
        io.mkdirs(&path).await.unwrap();
        if dir == "nested" {
            io.mkdirs("oss://bucket/nested/sub").await.unwrap();
            io.mkdirs("oss://bucket/nested/empty").await.unwrap();
            op.write("nested/sub/file", "data").await.unwrap();
        }
        assert!(io.exists_dir(&path).await.unwrap());
        io.delete_dir(&path).await.unwrap();
        assert!(!io.exists_dir(&path).await.unwrap());
        assert!(!state
            .lock()
            .unwrap()
            .files
            .keys()
            .any(|k| k.starts_with(&format!("/bucket/{dir}/"))));
    }
    assert_eq!(
        state.lock().unwrap().files["/bucket/nested-other/file"],
        "keep"
    );
    // OpenDAL normalizes "." before a service sees the path. Check that
    // spelling through FileIO and keep testing ".." at the backend too.
    let parent = "table/a/../data";
    assert!(op.write(parent, "overwrite").await.is_err());
    assert!(op.delete(parent).await.is_err());
    assert!(op.copy("table/data", parent).await.is_err());
    for key in ["table/./data", parent] {
        let alias = format!("oss://bucket/{key}");
        let write = async {
            io.new_output(&alias)?
                .write(Bytes::from_static(b"overwrite"))
                .await
        }
        .await;
        assert!(write.is_err());
        assert!(io.delete_file(&alias).await.is_err());
        assert!(io.copy_file(path, &alias).await.is_err());
        assert!(io.copy_file(&alias, "oss://bucket/alias").await.is_err());
    }
    assert!(!state.lock().unwrap().files.contains_key("/bucket/alias"));
    assert_eq!(state.lock().unwrap().files["/bucket/table/data"], "data");
    server.abort();
}

async fn wait_for_abort(state: &Mutex<Store>, expected: usize) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while state.lock().unwrap().aborts < expected {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("unfinished upload should be aborted");
    let store = state.lock().unwrap();
    assert_eq!(store.aborts, expected);
    assert!(store.parts.is_empty());
}
