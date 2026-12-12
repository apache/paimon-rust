<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# Signed Blob reads

Use a table reader to retain its credential provider:

```go
reader, err := table.NewBlobReader()
if err != nil { return err }
defer reader.Close()

// descriptor is the binary descriptor read from the table.
// Request the first 256 KiB of a video whose length is at least that large.
request, err := reader.PresignBlob(descriptor, 0, 256*1024, time.Minute)
if err != nil { return err }
// Return request to the authorized browser; do not log its URL.
```

`PresignBlob` accepts an end-exclusive range relative to the Blob. It returns
`url`, `method`, `headers`, the Blob's physical `offset`, and total `length`.
Send all returned request headers unchanged, including `Range` and
`x-oss-range-behavior: standard`. Leave browser-managed headers such as
`Host` to the browser. The response `Content-Range` uses physical object
offsets, which a custom player must map back to the video.
This URL cannot be used directly as `<video src>` for a shared Blob subrange.

Use an HTTPS endpoint reachable by the browser. For Jindo, an explicit
`fs.oss.https.enable` setting overrides the endpoint scheme. If neither is
specified, presigning defaults to HTTPS.

For cross-origin requests, configure the bucket's
[OSS CORS rule](https://www.alibabacloud.com/help/en/oss/user-guide/configure-cross-origin-resource-sharing/)
for the browser's preflight request.

| Setting | Value |
| --- | --- |
| Allowed Origins | Your application's origin, e.g. `https://app.example.com` |
| Allowed Methods | `GET` |
| Allowed Headers | `Range`, `x-oss-range-behavior` |
| Exposed Headers | `Content-Range` |

Allowing only `Range` causes the preflight to fail when the browser requests
permission to send `x-oss-range-behavior`. Validate the `206 Partial Content`
status and the returned range before feeding bytes to a player.
Container and codec support remain the player's responsibility.

URLs are bearer credentials. Range is not an authorization boundary: access may
extend to the entire shared object. Only issue them to callers authorized for
that object; otherwise keep the backend range proxy. Set the expiry between one second and
seven days, inclusive. STS credentials may expire sooner. Never return access
keys or secret keys to the browser.

## OSS backend support

The published Go package and `make build` include the OpenDAL OSS backend
(`fs.oss.impl` unset or `legacy`). Selecting `jindo` or `cpp` without the
corresponding Cargo feature fails when FileIO initializes.

| `fs.oss.impl` | Required feature when building `paimon-c` |
| --- | --- |
| `legacy` (default) | Included by default |
| `jindo` | `paimon/storage-jindo` |
| `cpp` | `paimon/storage-oss-cpp` |

The following commands enable both optional backends on Linux amd64.
Run them from the repository root with the default Cargo target directory.

```sh
cargo build --locked --release -p paimon-c --features paimon/storage-jindo,paimon/storage-oss-cpp
zstd -19 -f target/release/libpaimon_c.so -o bindings/go/libpaimon_c.linux.amd64.so.zst
```

Use this local `bindings/go` module in your application, for example through a
Go `replace` directive. Running `make build` again replaces the custom library
with the default build.

All three backends use the reader's FileIO credentials and require a bucket
that accepts OSS Signature V1. Setting `fs.oss.region` does not switch
`PresignBlob` to Signature V4. Unsupported storage backends return an error.

The `cpp` backend also requires `fs.oss.region` and `fs.oss.cpp.library.path`
in its configuration. Signing itself does not load the Jindo or OSS C++
native libraries. Descriptors without a known length require an object stat,
which can require the native SDK.
