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

use http::header::{CONTENT_RANGE, RANGE};
use http::{Request, Response, StatusCode};
use opendal::{Buffer, BytesRange, HttpBody, HttpTransport, HttpTransporter, Operator, Reader};
use tokio::sync::OnceCell;

// OpenDAL 0.60 requires the whole object length for ranged reads. A fragment's
// Content-Length cannot be used: CompleteReader subtracts the offset from it.
// Wrap the provider's transport only for this reader, keeping the original
// operator for signed stat requests and preserving any configured layers.
pub(super) async fn open(op: &Operator, path: &str) -> opendal::Result<Reader> {
    if matches!(op.info().scheme(), "fs" | "memory") {
        return op.reader(path).await;
    }
    let transport = HttpTransporter::new(RangeTransport {
        op: op.clone(),
        path: path.to_owned(),
        length: OnceCell::new(),
    });
    let context = op.base_context().with_http_transport(transport);
    op.clone().with_context(context).reader(path).await
}

struct RangeTransport {
    op: Operator,
    path: String,
    length: OnceCell<u64>,
}

impl HttpTransport for RangeTransport {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let requested = req.headers().get(RANGE).cloned();
        let mut response = self.op.base_context().http_transport().fetch(req).await?;
        let headers = response.headers();
        if response.status() != StatusCode::PARTIAL_CONTENT
            || !headers
                .get(CONTENT_RANGE)
                .is_some_and(|v| v.as_bytes().ends_with(b"/*"))
        {
            return Ok(response);
        }
        let Some(BytesRange::Range { offset, size }) = requested
            .as_ref()
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse().ok())
        else {
            return Ok(response);
        };
        let Some(range) = opendal::raw::parse_content_range(headers)? else {
            return Ok(response);
        };
        let Some(bytes) = range.range() else {
            return Ok(response);
        };
        let len = bytes.end - bytes.start;
        if bytes.start != offset
            || size.is_some_and(|limit| len > limit)
            || opendal::raw::parse_content_length(headers)? != Some(len)
        {
            return Ok(response);
        }
        let total = self
            .length
            .get_or_try_init(|| async {
                self.op
                    .stat(&self.path)
                    .await
                    .map(|meta| meta.content_length())
            })
            .await?;
        if bytes.end <= *total {
            response.headers_mut().insert(
                CONTENT_RANGE,
                range
                    .with_size(*total)
                    .to_header()
                    .parse()
                    .expect("numeric byte range"),
            );
        }
        Ok(response)
    }
}

#[cfg(all(test, feature = "storage-oss", feature = "storage-fs"))]
mod tests {
    use super::*;
    use crate::io::{FileIOBuilder, FileIOProvider, FileRead};
    use axum::{body::Body, Router};
    use http::{header::CONTENT_LENGTH, HeaderMap, Method, Uri};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Debug)]
    struct Provider(Operator);

    #[async_trait::async_trait]
    impl FileIOProvider for Provider {
        async fn create(&self, path: &str) -> crate::Result<(Operator, String)> {
            Ok((self.0.clone(), path.trim_start_matches('/').to_owned()))
        }
    }

    #[tokio::test]
    async fn range_reads_use_the_object_length_for_nonzero_offsets() {
        let stats = Arc::new(AtomicUsize::new(0));
        let heads = stats.clone();
        let app = Router::new().fallback(move |method: Method, uri: Uri, headers: HeaderMap| {
            let heads = heads.clone();
            async move {
                if method == Method::HEAD {
                    heads.fetch_add(1, Ordering::Relaxed);
                    return Response::builder()
                        .header(CONTENT_LENGTH, 16)
                        .body(Body::empty())
                        .unwrap();
                }
                let range = headers[RANGE]
                    .to_str()
                    .unwrap()
                    .strip_prefix("bytes=")
                    .unwrap();
                let data = match range {
                    "8-11" => "ijkl",
                    "2-7" => "cdefgh",
                    "0-3" => "abcd",
                    _ => panic!("unexpected range {range}"),
                };
                let total = if uri.path().ends_with("/known") {
                    "16"
                } else {
                    "*"
                };
                Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header(CONTENT_RANGE, format!("bytes {range}/{total}"))
                    .header(CONTENT_LENGTH, data.len())
                    .body(Body::from(data))
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = opendal_service_oss::OssConfig::default();
        config.endpoint = Some(format!("http://{}", listener.local_addr().unwrap()));
        config.bucket = "bucket".into();
        config.addressing_style = Some("path".into());
        config.skip_signature = true;
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let transport =
            HttpTransporter::new(opendal_http_transport_reqwest::ReqwestTransport::default());
        let op = Operator::from_config(config)
            .unwrap()
            .with_context(opendal::OperationContext::new().with_http_transport(transport));
        let io = FileIOBuilder::new("file")
            .with_provider(Arc::new(Provider(op)))
            .build()
            .unwrap();
        for (path, expected) in [("/known", 0), ("/unknown", 1)] {
            let input = io.new_input(path).unwrap();
            let reader = input.reader().await.unwrap();
            assert_eq!(reader.read(8..12).await.unwrap(), "ijkl");
            assert_eq!(reader.read(2..8).await.unwrap(), "cdefgh");
            assert_eq!(reader.read(0..4).await.unwrap(), "abcd");
            assert_eq!(stats.load(Ordering::Relaxed), expected);
        }
        server.abort();
    }
}
