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

//! OpenDAL passes the URL lifetime to Service::presign, but not to
//! ProvideCredential. Keep the normal OSS signer cache for all other I/O.
use super::{refresh_error, TableCredentials};
use opendal::raw::*;
use opendal::{Capability, Hints, OperationContext, Operator, Result};
use opendal_service_oss::Oss;
use reqsign_aliyun_oss::Credential;
use reqsign_core::{Context, ProvideCredential};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug)]
pub(super) struct PresignLayer(pub(super) Arc<TableCredentials>);

impl Layer for PresignLayer {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(PresignService {
            inner,
            credentials: self.0.clone(),
        })
    }
}

#[derive(Debug)]
struct PresignCredentials(Arc<TableCredentials>, Duration);

impl ProvideCredential for PresignCredentials {
    type Credential = Credential;

    async fn provide_credential(&self, _: &Context) -> reqsign_core::Result<Option<Credential>> {
        self.0
            .credential_for(self.1)
            .await
            .map(Some)
            .map_err(refresh_error)
    }
}

#[derive(Debug)]
struct PresignService {
    inner: Servicer,
    credentials: Arc<TableCredentials>,
}

impl Service for PresignService {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = oio::Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;

    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }

    fn capability(&self) -> Capability {
        self.inner.capability()
    }

    fn hints(&self) -> Hints {
        self.inner.hints()
    }

    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, path, args).await
    }

    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, path, args).await
    }

    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<oio::Reader> {
        self.inner.read(ctx, path, args)
    }

    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<oio::Writer> {
        self.inner.write(ctx, path, args)
    }

    fn delete(&self, ctx: &OperationContext) -> Result<oio::Deleter> {
        self.inner.delete(ctx)
    }

    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<oio::Lister> {
        self.inner.list(ctx, path, args)
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<oio::Copier> {
        self.inner.copy(ctx, from, to, args)
    }

    fn compose(&self, ctx: &OperationContext, to: &str, args: OpCompose) -> Result<oio::Composer> {
        self.inner.compose(ctx, to, args)
    }

    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner.rename(ctx, from, to, args).await
    }

    async fn restore(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpRestore,
    ) -> Result<RpRestore> {
        self.inner.restore(ctx, path, args).await
    }

    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        // A fresh signer checks the real expiry against this request's TTL.
        // The grant cache is shared with the writer. No storage request is sent.
        let info = self.inner.info();
        let signer = Operator::new(
            Oss::default()
                .bucket(&info.name())
                .root(&info.root())
                .endpoint(&format!("https://{}", self.credentials.scope.endpoint))
                .credential_provider(PresignCredentials(self.credentials.clone(), args.expire())),
        )?;
        args.check(&signer.service().capability())?;
        signer.service().presign(ctx, path, args).await
    }
}
