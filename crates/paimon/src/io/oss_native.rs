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

//! OpenDAL write path shared by the two blocking OSS SDKs.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use opendal::raw::{oio, OpDelete, RpCreateDir};
use opendal::{
    Buffer, Capability, Error, ErrorKind, Metadata, MetadataBuilder, OperationContext, Result,
};

#[cfg(test)]
pub(super) mod tests;

pub(super) fn capability() -> Capability {
    Capability {
        stat: true,
        read: true,
        read_with_suffix: true,
        list: true,
        list_with_recursive: true,
        shared: true,
        write: true,
        write_can_empty: true,
        write_can_multi: true,
        write_with_if_not_exists: true,
        write_multi_min_size: Some(100 * 1024),
        write_multi_max_size: Some(usize::try_from(5_u64 << 30).unwrap_or(usize::MAX)),
        create_dir: true,
        delete: true,
        copy: true,
        copy_with_if_not_exists: true,
        ..Default::default()
    }
}

/// Dispatch through the same lazy initialization, fork check and request gate
/// as reads. The blocking task owns its arguments even if the caller cancels.
pub(super) trait Provider: Send + Sync + 'static {
    type Client: ObjectClient;

    fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&Self::Client) -> Result<T> + Send + 'static,
    ) -> impl Future<Output = Result<T>> + Send;
}

pub(super) trait ObjectClient {
    // Jindo needs the actual SDK part handles in addition to OpenDAL's ETags.
    type Parts: Default + Clone + Send + Sync + Unpin + 'static;

    fn put(&self, key: &str, body: &[u8], exclusive: bool) -> Result<()>;
    fn initiate(&self, key: &str, exclusive: bool) -> Result<String>;
    fn upload(
        &self,
        key: &str,
        id: &str,
        number: usize,
        body: &[u8],
        state: &Self::Parts,
    ) -> Result<String>;
    fn complete(
        &self,
        key: &str,
        id: &str,
        parts: &[oio::MultipartPart],
        state: &Self::Parts,
        exclusive: bool,
    ) -> Result<()>;
    fn abort(&self, key: &str, id: &str) -> Result<()>;
    fn delete(&self, key: &str) -> Result<()>;
}

// Java Path normalizes these segments before an operation. Rust FileIO
// preserves literal object keys, so reject aliases before a transport (e.g.
// libcurl) can silently send a write or delete to a different key.
pub(super) fn check_key(key: &str) -> Result<()> {
    if key.split('/').any(|part| matches!(part, "." | "..")) {
        return Err(Error::new(
            ErrorKind::ConfigInvalid,
            "Ambiguous OSS object path",
        ));
    }
    Ok(())
}

// Keep the guard alive in blocking SDK calls too. Cancelling their futures
// does not stop the native requests. Only abort staging, never delete a key
// whose completion response may have been lost.
struct PendingUpload<P: Provider> {
    client: Arc<P>,
    key: String,
    id: String,
    pid: u32,
    runtime: tokio::runtime::Handle,
    finished: AtomicBool,
}

impl<P: Provider> Drop for PendingUpload<P> {
    fn drop(&mut self) {
        if *self.finished.get_mut() || self.pid != std::process::id() {
            return;
        }
        let client = self.client.clone();
        let key = std::mem::take(&mut self.key);
        let id = std::mem::take(&mut self.id);
        self.runtime.spawn(async move {
            let _ = client.call(move |c| c.abort(&key, &id)).await;
        });
    }
}

// On a failed write, MultipartWriter may still have the previous buffer.
// A subsequent close (e.g. Python __exit__) must never publish that prefix.
// Taking the writer also makes cancellation terminal. Drop handles any
// remaining staging if we cannot finish the explicit abort.
pub(super) struct Writer<P: Provider>(Option<oio::MultipartWriter<Upload<P>>>);

impl<P: Provider> Writer<P> {
    fn take(&mut self) -> Result<oio::MultipartWriter<Upload<P>>> {
        self.0
            .take()
            .ok_or_else(|| Error::new(ErrorKind::Unexpected, "OSS writer already closed or failed"))
    }
}

impl<P: Provider> oio::Write for Writer<P> {
    async fn write(&mut self, body: Buffer) -> Result<()> {
        let mut writer = self.take()?;
        if let Err(error) = writer.write(body).await {
            let _ = writer.abort().await;
            return Err(error);
        }
        self.0 = Some(writer);
        Ok(())
    }

    async fn close(&mut self) -> Result<Metadata> {
        let mut writer = self.take()?;
        let result = writer.close().await;
        if result.is_err() {
            let _ = writer.abort().await;
        }
        result
    }

    async fn abort(&mut self) -> Result<()> {
        match self.0.take() {
            Some(mut writer) => writer.abort().await,
            None => Ok(()),
        }
    }
}

struct Upload<P: Provider> {
    client: Arc<P>,
    key: String,
    exclusive: bool,
    state: <P::Client as ObjectClient>::Parts,
    pending: OnceLock<Arc<PendingUpload<P>>>,
}

pub(super) fn writer<P: Provider>(
    client: &Arc<P>,
    ctx: &OperationContext,
    path: &str,
    exclusive: bool,
    concurrent: usize,
) -> Result<Writer<P>> {
    check_key(path)?;
    Ok(Writer(Some(oio::MultipartWriter::new(
        ctx.executor().clone(),
        Upload {
            client: client.clone(),
            key: path.to_owned(),
            exclusive,
            state: Default::default(),
            pending: OnceLock::new(),
        },
        concurrent,
    ))))
}

impl<P: Provider> oio::MultipartWrite for Upload<P> {
    async fn write_once(&self, size: u64, body: Buffer) -> Result<Metadata> {
        let key = self.key.clone();
        let exclusive = self.exclusive;
        self.client
            .call(move |c| c.put(&key, &body.to_bytes(), exclusive))
            .await?;
        Ok(MetadataBuilder::file(size).build())
    }

    async fn initiate_part(&self) -> Result<String> {
        let key = self.key.clone();
        let exclusive = self.exclusive;
        let client = self.client.clone();
        let pending = self
            .client
            .call(move |c| {
                let id = c.initiate(&key, exclusive)?;
                if id.is_empty() {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "OSS returned an empty upload ID",
                    ));
                }
                // Construct inside the blocking task so even a cancelled
                // initiation releases the upload once its response arrives.
                Ok(Arc::new(PendingUpload {
                    client,
                    key,
                    id,
                    pid: std::process::id(),
                    runtime: tokio::runtime::Handle::current(),
                    finished: AtomicBool::new(false),
                }))
            })
            .await?;
        let id = pending.id.clone();
        self.pending
            .set(pending)
            .map_err(|_| Error::new(ErrorKind::Unexpected, "OSS upload already initiated"))?;
        Ok(id)
    }

    async fn write_part(
        &self,
        upload_id: &str,
        part_number: usize,
        size: u64,
        body: Buffer,
    ) -> Result<oio::MultipartPart> {
        // OpenDAL counts from zero, OSS accepts 1..=10000.
        if part_number >= 10_000 {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "OSS multipart upload exceeds 10000 parts",
            ));
        }
        let number = part_number + 1;
        let pending = self.pending_upload(upload_id)?;
        let state = self.state.clone();
        let etag = self
            .client
            .call(move |c| c.upload(&pending.key, &pending.id, number, &body.to_bytes(), &state))
            .await?;
        if etag.is_empty() {
            return Err(Error::new(ErrorKind::Unexpected, "Missing OSS part ETag"));
        }
        Ok(oio::MultipartPart {
            part_number: number,
            etag,
            checksum: None,
            size: Some(size),
        })
    }

    async fn complete_part(
        &self,
        upload_id: &str,
        parts: &[oio::MultipartPart],
    ) -> Result<Metadata> {
        let pending = self.pending_upload(upload_id)?;
        let state = self.state.clone();
        let exclusive = self.exclusive;
        let parts = parts.to_vec();
        self.client
            .call(move |c| {
                c.complete(&pending.key, &pending.id, &parts, &state, exclusive)?;
                pending.finished.store(true, Ordering::Relaxed);
                let size = parts.iter().filter_map(|part| part.size).sum();
                Ok(MetadataBuilder::file(size).build())
            })
            .await
    }

    async fn abort_part(&self, upload_id: &str) -> Result<()> {
        let pending = self.pending_upload(upload_id)?;
        self.client
            .call(move |c| {
                if let Err(e) = c.abort(&pending.key, &pending.id) {
                    if e.kind() != ErrorKind::NotFound {
                        return Err(e);
                    }
                }
                pending.finished.store(true, Ordering::Relaxed);
                Ok(())
            })
            .await
    }
}

impl<P: Provider> Upload<P> {
    fn pending_upload(&self, id: &str) -> Result<Arc<PendingUpload<P>>> {
        self.pending
            .get()
            .filter(|p| p.id == id)
            .cloned()
            .ok_or_else(|| Error::new(ErrorKind::Unexpected, "Unknown OSS upload ID"))
    }
}

pub(super) async fn create_dir(client: &impl Provider, path: &str) -> Result<RpCreateDir> {
    if !matches!(path, "" | "/") {
        check_key(path)?;
        let key = path.to_owned();
        client.call(move |c| c.put(&key, &[], false)).await?;
    }
    Ok(RpCreateDir::default())
}

pub(super) struct Deleter<P>(pub(super) Arc<P>);

impl<P: Provider> oio::OneShotDelete for Deleter<P> {
    async fn delete_once(&self, path: String, _: OpDelete) -> Result<()> {
        // A bucket has no root marker. Never issue a bucket-level DELETE.
        if matches!(path.as_str(), "" | "/") {
            return Ok(());
        }
        check_key(&path)?;
        self.0.call(move |c| c.delete(&path)).await
    }
}
