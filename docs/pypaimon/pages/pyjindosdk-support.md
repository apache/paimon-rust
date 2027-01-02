---
title: "PyJindoSDK Support"
sidebar_position: 8
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# PyJindoSDK Support

The Rust backend uses OpenDAL's built-in OSS service by default. To use
[JindoSDK](https://github.com/aliyun/alibabacloud-jindodata) for OSS reads,
writes and commits, set `fs.oss.impl=jindo` when opening the catalog.

## Installation

Install a write-capable JindoSDK on the driver and every worker. The Rust
backend can load the library from the `pyjindosdk` package.

```shell
python -m pip install 'pyjindosdk>=6.10.4'
```

For a separate SDK installation, set `fs.jindo.library.path` to the shared
library path if it is not discoverable through `JINDOSDK_HOME` or
`JINDOSDK_LIBRARY_PATH`.

## Usage

```python
from pypaimon import CatalogFactory

catalog = CatalogFactory.create({
    'metastore': 'rest',
    'uri': 'https://rest-server.example.com',
    'warehouse': 'oss://my-bucket/warehouse',
    'fs.oss.impl': 'jindo',
})
```

Supply the OSS endpoint and credentials through the catalog options or a
REST data token. Set `fs.oss.impl=legacy` to explicitly select the built-in
OSS service.

With multiprocessing, use `spawn` or initialize PyPaimon inside each worker.
JindoSDK state created before `fork` cannot be reused.
