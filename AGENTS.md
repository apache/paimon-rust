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

# Apache Paimon Rust

Guidelines for AI coding assistants working with the Apache Paimon Rust codebase.

## Project Principles

- Do not propose or implement fixes for `FLOAT` or `DOUBLE` edge cases involving `NaN`,
  signed zero (`-0` and `+0`), or `±Infinity`. These fixes have no practical value in production.
- In Data Evolution tables, versions of the same column within a file group are aligned by
  row ID. Do not add fallback logic to reconcile misaligned versions at read time.
- Time travel options (`scan.snapshot-id`, `scan.tag-name`, `scan.watermark`, `scan.timestamp`,
  `scan.timestamp-millis`, and `scan.version`) are dynamic only. Reject them when writing a
  schema. Assume persisted schemas never contain these keys. Do not add compatibility checks
  for stored selectors on tables or branches.
- A catalog can return a table with dynamic options or a pinned snapshot.
  Preserve the selected snapshot when rebuilding a table or reading across branches.
  Operations that require the branch head must reject historical views.
- Assume a tag keeps pointing to the same snapshot throughout a read, including planning,
  retries and worker execution. Do not add checks, fallback paths or extra state to handle
  concurrent tag replacement or recreation. Keep explicit tag management operations supported.
- Operators must manually restart affected processes after a table rollback or a branch
  fast-forward. A commit after rollback can reuse a snapshot ID, and a fast-forward can
  replace a snapshot file at the same path. Do not propose or add extra cache invalidation,
  validation, or bypass logic solely to handle these cases.
