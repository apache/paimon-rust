---
title: "Streaming Reading"
description: "Read changes continuously and resume a stream from a checkpoint."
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

# Streaming Reading

`StreamTableScan` reads a table continuously: an optional full state first, then
the changes of each later snapshot. Filters and projection configured on the
read builder apply to every plan.

## Read Loop

`plan()` returns the next plan, or `None` when no new snapshot is available
yet. `checkpoint()` is the next snapshot to read. Acknowledge it only after the
plan's rows have been processed:

```rust
use futures::TryStreamExt;
use std::time::Duration;

let read_builder = table.new_read_builder();
let mut scan = read_builder.new_stream_scan()?;
let read = read_builder.new_read()?;
loop {
    let Some(plan) = scan.plan().await? else {
        tokio::time::sleep(Duration::from_secs(1)).await;
        continue;
    };
    let batches = read
        .to_arrow_with_row_kind(plan.splits())?
        .try_collect::<Vec<_>>()
        .await?;
    // Process `batches`, then acknowledge the progress.
    scan.notify_checkpoint_complete(scan.checkpoint()).await?;
}
```

`notify_checkpoint_complete` persists the progress when the scan has a consumer,
set by table option `consumer-id` or `StreamTableScan::with_consumer_id`.

## Startup Modes

`restore(Some(id))` takes precedence over consumer progress and `scan.mode`.
A new scan or a scan reset with `restore(None)` resumes from persisted consumer
progress by default (`consumer.ignore-progress=false`). Set
`consumer.ignore-progress=true` to skip reading that progress. The scan still
persists acknowledged checkpoints.

If consumer progress is absent or ignored, `scan.mode` determines the first plan.

| `scan.mode` | Required option | First plan |
|-------------|-----------------|------------|
| `latest-full` (default) | | Full state of the latest snapshot |
| `latest` | | Changes after the snapshot that is latest at the first plan; an empty table streams from its first snapshot |
| `from-snapshot` | `scan.snapshot-id` | Changes from that snapshot, without a full state |
| `from-snapshot-full` | `scan.snapshot-id` | Full state of that snapshot |
| `from-timestamp` | `scan.timestamp-millis` or `scan.timestamp` | Changes from the first snapshot committed at or after that time |

Later plans read the changes of each following snapshot. Without `scan.mode`,
`scan.snapshot-id` selects `from-snapshot`, and `scan.timestamp-millis` or
`scan.timestamp` selects `from-timestamp`, as in Java.

On an empty table, every mode waits for the first commit. A snapshot ID below
the earliest snapshot starts from the earliest snapshot. With `from-snapshot`,
the ID after the latest snapshot waits for the next commit, and a larger ID
fails after some empty polls. With `from-snapshot-full`, once the table has a
snapshot, each plan fails with `SnapshotNotExist` until the selected one
exists. A timestamp only selects the first snapshot: when it is later than
every snapshot, the stream starts at the next commit, whatever its commit time,
rather than waiting until then.

```rust
use std::collections::HashMap;

let table = table.copy_with_options(HashMap::from([
    ("scan.mode".to_string(), "from-snapshot".to_string()),
    ("scan.snapshot-id".to_string(), "5".to_string()),
]));
let mut scan = table.new_stream_scan()?;
```

The starting position is resolved only when the scan starts from `scan.mode`.
There, the first plan fails for options a stream cannot honor: `scan.tag-name`,
`scan.watermark`, `scan.version`, `incremental-between-timestamp`,
`scan.file-creation-time-millis`, and `scan.creation-time-millis`. Every plan
still validates the scan options, so an invalid or unsupported configuration,
such as `from-snapshot-full` without `scan.snapshot-id` or
`scan.mode=compacted-full`, also fails after `restore`.

## Row Kinds

`TableRead::to_arrow_with_row_kind` adds a leading `rowkind` column:

- A full state contains the merged live rows of its snapshot as `+I`. It does
  not replay earlier updates or deletes.
- Later plans keep the physical events of their files: `+I`, `-U`, `+U`, and
  `-D`. Without a changelog producer, they come from the data files of `APPEND`
  snapshots; otherwise, from changelog files. An append table with
  `streaming-read-append-overwrite=true` also emits the files that each
  `OVERWRITE` snapshot adds; the rows it replaces are not retracted.

With `changelog-producer=none` or `input`, the full state merges every level,
including uncompacted level-0 files of deletion-vector tables. With `lookup`,
the full state skips level 0; with `full-compaction`, it reads only the last
level. Rows in the other levels arrive later as changelog from compaction.

## Limitations

- Changelog follow-up scans look for a retained changelog at the same ID
  when a snapshot is missing. This applies after explicit `restore`, when
  resuming from consumer progress, and when snapshots expire during a scan.
  Initial `from-snapshot` and `from-timestamp` discovery still uses snapshots only.
- Independent changelog retention is not supported with `changelog-producer=none`.
  Append tables that stream overwrites also require snapshots.
- REST query authorization does not support transporting splits for retained
  changelogs whose snapshots have expired.
- `scan.bounded.watermark`, `streaming.read.snapshot.delay`, and
  `streaming-read-overwrite` on primary-key tables are not supported.
