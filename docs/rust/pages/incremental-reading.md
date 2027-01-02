---
title: "Batch Incremental Reading"
description: "Read a range of snapshots or compare snapshots in a batch job."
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

# Batch Incremental Reading

The Rust API can plan and read changes between snapshot IDs. Snapshot ranges use
`(start_exclusive, end_inclusive]` semantics. For example, `(3, 5]` includes
snapshots 4 and 5.

## Scan Modes

| Mode | Behavior |
|------|----------|
| `IncrementalScanMode::Delta` | Reads data files added by `APPEND` snapshots in the range. |
| `IncrementalScanMode::Changelog` | Reads existing changelog files. It skips `OVERWRITE` snapshots and snapshots without changelog files. |
| `IncrementalScanMode::Auto` | Uses `Delta` when `changelog-producer=none`; otherwise uses `Changelog`. |
| `IncrementalScanMode::Diff` | Compares the complete table states at the start and end snapshots. |

`Changelog` mode does not generate missing changelog files. Configure a
`changelog-producer` when writing the table if changelog reads are required.

## Read Incremental Rows

Build the incremental plan and pass it to `TableRead::to_incremental_arrow`:

```rust
use futures::TryStreamExt;
use paimon::IncrementalScanMode;

let read_builder = table.new_read_builder();
let plan = read_builder
    .new_incremental_scan(IncrementalScanMode::Diff, 3, 5)
    .plan()
    .await?;

let reader = read_builder.new_read()?;
let batches = reader
    .to_incremental_arrow(&plan)?
    .try_collect::<Vec<_>>()
    .await?;
```

`Delta` and `Changelog` retain physical events from their planned files, including
repeated keys and retracts, without snapshot deletion vectors or automatic
global-index pruning. Their `DataSplit::is_streaming()` flag also preserves this
contract when passed to the ordinary `TableRead::to_arrow` reader. Combined delta
planning (`plan_combined_delta`) packs the entire window using Java batch split
rules while retaining these event semantics. `Diff` returns
after-image rows for inserted or updated keys and omits deleted keys. Projection
and filters configured on the read builder are applied to the output; `Diff`
still compares complete rows before applying projection.

## Read Audit-Log Rows

Use `TableRead::to_audit_log_arrow` when the output must include row kinds:

```rust
let reader = read_builder.new_read()?;
let batches = reader
    .to_audit_log_arrow(&plan)?
    .try_collect::<Vec<_>>()
    .await?;
```

The first output column is `rowkind`. `Diff` emits `+I`, `-U`, `+U`, and `-D`
records by comparing the before and after images. If table option
`table-read.sequence-number.enabled=true` is set, `_SEQUENCE_NUMBER` follows
`rowkind`.

## Configured Batch DIFF

Set `incremental-between-scan-mode=diff` with `incremental-between=3,5` for
snapshot IDs or `incremental-between-timestamp=1704067200000,1704153600000` for
timestamps in milliseconds. Read the result with `new_scan().plan()` and
`to_arrow(plan.splits())`.

- Append returns rows from newly added files still present at the end.
- Primary-key tables with `merge-engine=deduplicate` return final values for
  inserts and updates, omitting deletes and reverted changes. The
  [restrictions below](#diff-restrictions) apply. Configured primary-key DIFF
  does not support `$audit_log` or standalone vector and full-text searches.
- Data Evolution returns new or changed rows by row ID. It may read intermediate
  snapshots when shared files cannot establish row-ID stability.

Snapshot-ID comparisons require both endpoint snapshots. Timestamp windows
outside the retained history are empty. For overlapping windows, each bound
selects a snapshot at or before that time. If the start precedes all retained
commits, DIFF reads the full end state when snapshot 1 is available, or uses
the earliest retained snapshot as the baseline when snapshot 1 has expired.

Reversed bounds are invalid. Equal input IDs or timestamps select no snapshot.
When distinct IDs or timestamps resolve to the same snapshot, the row plan
has no splits and retains that snapshot's ID.

Two tags, such as `incremental-between=before_release,after_release`, select DIFF
by default and retain their snapshot metadata even after the snapshot files
expire. A pair of numeric tag names takes precedence over snapshot IDs.
Set `incremental-between-tag-to-snapshot=true` to read retained snapshot events
instead. Tag events do not support `incremental-between-scan-mode=diff`.

For every resolved DIFF window, `plan_files()` and `list_partitions()` describe
the full end snapshot, including unchanged files.

## Diff Restrictions

The explicit `new_incremental_scan(IncrementalScanMode::Diff, ...).plan()` API
requires a primary-key table. Both explicit and configured primary-key DIFF
require `merge-engine=deduplicate` and files sorted by primary key.
`pk-clustering-override=true` and bucket rescaling between snapshots are
unsupported. When deletion vectors are enabled (merge-on-read or materialized),
DIFF reads each endpoint's deletion-vector state.

Supported scalar types include `BOOLEAN`, integers, floating-point,
character/string, `DATE`, `BINARY` / `VARBINARY`, `DECIMAL`, `TIME`, `TIMESTAMP`,
and `LocalZonedTimestamp`. Non-key values may also be nested `ROW`, `ARRAY`,
`MAP`, `MULTISET`, or `VECTOR` of those scalars.

The `diff.parallelism` table option controls concurrent partition-and-bucket
comparisons. It defaults to `4` and must be at least `1`.
