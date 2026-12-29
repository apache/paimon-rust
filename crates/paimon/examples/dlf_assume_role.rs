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

//! Read-only DLF catalog example. Set ALIBABA_CLOUD_ACCESS_KEY_ID and
//! ALIBABA_CLOUD_ACCESS_KEY_SECRET in the process environment, plus DLF_URI,
//! DLF_WAREHOUSE and DLF_ROLE_ARN. Set DLF_STS_ENDPOINT only to override
//! the public or VPC STS host inferred from DLF_URI.
//! Run with cargo run -p paimon --example dlf_assume_role.

use paimon::{CatalogFactory, CatalogOptions as Opt, Options};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut options = Options::new();
    options.set(Opt::METASTORE, "rest");
    options.set(Opt::URI, std::env::var("DLF_URI")?);
    options.set(Opt::WAREHOUSE, std::env::var("DLF_WAREHOUSE")?);
    options.set(Opt::TOKEN_PROVIDER, "dlf");
    options.set(Opt::DLF_TOKEN_LOADER, "assume_role");
    // Read both keys explicitly for a local client. Omit both options on ECS.
    options.set(
        Opt::DLF_ACCESS_KEY_ID,
        std::env::var("ALIBABA_CLOUD_ACCESS_KEY_ID")?,
    );
    options.set(
        Opt::DLF_ACCESS_KEY_SECRET,
        std::env::var("ALIBABA_CLOUD_ACCESS_KEY_SECRET")?,
    );
    options.set(Opt::DLF_ROLE_ARN, std::env::var("DLF_ROLE_ARN")?);
    if let Ok(host) = std::env::var("DLF_STS_ENDPOINT") {
        options.set(Opt::DLF_STS_ENDPOINT, host);
    }
    let catalog = CatalogFactory::create(options).await?;
    for database in catalog.list_databases().await? {
        println!("{database}");
    }
    Ok(())
}
