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

Use an HTTPS endpoint reachable by the browser.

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

## Backend support

Presigning requires an OpenDAL backend that supports signed reads. For OSS,
use the default backend (`fs.oss.impl=legacy`) and a bucket that accepts
Signature V1. Jindo and OSS C++ do not support presigning.
Anonymous OSS/S3/GCS requests and requests requiring sensitive headers (such as S3 SSE-C) are rejected.
