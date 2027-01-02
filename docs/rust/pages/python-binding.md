---
title: "Python Integration"
description: "Use the native pypaimon_rust APIs for tables, SQL, and Python UDFs."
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

# Python Integration

The Python integration is a binding built on top of Apache Paimon Rust, allowing you to access Paimon tables from Python programs. It uses [PyArrow](https://arrow.apache.org/docs/python/) for zero-copy data transfer via the [Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html).

## Prerequisites

- Python 3.10 or later
- Supported platforms: Linux (amd64, arm64), macOS (amd64, arm64), Windows (amd64)

## Installation

```bash
pip install "pypaimon>=2.2"
```

The PyPaimon wheel includes the native library and declares PyArrow as a dependency.
If you previously installed `pypaimon-rust`, uninstall it before upgrading
to avoid two distributions owning the same files.

Import native APIs such as `PaimonCatalog`, `Table`, and `Split` from
`pypaimon_rust`. Use `pypaimon_rust.datafusion` for `SQLContext`, `SQLOptions`,
and Python UDFs. Older imports of native types from `pypaimon_rust.datafusion`
remain supported.

## Vortex compatibility

The wheels include Vortex for regular data files and dedicated vector files.
As in Java, `vortex.write.edition` defaults to `core2025.10.0` for
compatibility with Paimon 2.0 and 2.1. Select a newer edition only after all
readers have been upgraded. Set `vortex.compact-encodings` to `true` to favor
smaller files over read throughput.

## Creating a Catalog

Use `PaimonCatalog` with a dictionary of options to create a catalog. The catalog type is determined by the `metastore` option (default: `filesystem`).

```python
from pypaimon_rust import PaimonCatalog

# Local filesystem
catalog = PaimonCatalog({"warehouse": "/path/to/warehouse"})

# List databases and tables
print(catalog.list_databases())
print(catalog.list_tables("default"))

# Get a table handle
table = catalog.get_table("default.my_table")
```

### Shared file access

`table.file_io()` shares the table's storage, caches and REST token provider.
For a filesystem catalog, `catalog.file_io()` accesses the warehouse.
Use absolute local paths or `file:/` URIs. Directory listings preserve literal
local names. File operations reject paths whose surrounding whitespace would
be lost by the storage backend. Output streams accept bytes-like objects,
including `bytearray` and `memoryview`.
On local files, `flush()` makes buffered writes visible to readers. Close the
stream to finish an object-store upload. Deleting a missing path returns `False`.

`rename(src, dst)` returns `False` on a destination conflict.
`copy_file(src, dst)` raises `FileExistsError` on conflict unless you pass
`overwrite=True`. These operations require backend support for conditional
rename or publication. For conditional copies on OSS, use a bucket that has
never enabled versioning. OSS ignores the overwrite guard on buckets with
enabled or suspended versioning.

For `create_temporary_presigned_blob`, a nonempty header must be at least
100 KiB when the selected range contains data. OSS treats the header as
the first part of a multipart upload.

### Object tables

`get_table` returns a read-only `Table` for object tables. Planning captures
one directory split. Reading lists the files and yields PyArrow batches with
the requested metadata columns.

```python
objects = catalog.get_table("default.objects")
builder = objects.new_read_builder().with_projection(["path", "length"]).with_limit(10)
splits = builder.new_scan().plan().splits()
batches = builder.new_read().read(splits)
```

`table_from_rest_response` restores an object table from its captured REST
response. `Table.from_resolved_schema` restores a filesystem object table from
its location, `schema_json()` and storage options.

### Alibaba Cloud OSS

```python
catalog = PaimonCatalog({
    "warehouse": "oss://bucket/warehouse",
    "fs.oss.accessKeyId": "your-access-key-id",
    "fs.oss.accessKeySecret": "your-access-key-secret",
    "fs.oss.endpoint": "oss-cn-hangzhou.aliyuncs.com",
})
```

Omit both access key options to use environment credentials, OIDC or an ECS
RAM role. BLOB URL signing uses the same credential precedence and refreshes
role credentials when their remaining lifetime is too short for the URL.

### JDBC Catalog

The wheel includes native drivers for SQLite, MySQL and PostgreSQL.
Use the same warehouse and catalog key as Java Paimon.

```python
catalog = PaimonCatalog({
    "metastore": "jdbc",
    "uri": "jdbc:sqlite:/tmp/paimon.db",
    "warehouse": "/tmp/warehouse",
    "catalog-key": "jdbc",
})
catalog.create_database("example", ignore_if_exists=True)
```

For MySQL or PostgreSQL, use `jdbc:mysql://host:3306/db` or
`jdbc:postgresql://host:5432/db` with `jdbc.user` and `jdbc.password`.
Dropping a database with cascade keeps table files in the warehouse.

### Hive Catalog

Read Paimon tables registered in a Hive Metastore over plain Thrift. Catalog DDL is unsupported.

```python
catalog = PaimonCatalog({
    "metastore": "hive",
    "uri": "thrift://hms:9083",
    "warehouse": "/path/to/warehouse",
})
```

### REST Catalog

```python
catalog = PaimonCatalog({
    "metastore": "rest",
    "uri": "http://localhost:8080",
    "warehouse": "my_warehouse",
})
```

## SQL Context

`SQLContext` supports registering multiple Paimon catalogs and executing SQL queries with DataFusion.

```python
from pypaimon_rust.datafusion import SQLContext

ctx = SQLContext()
ctx.register_catalog("paimon", {"warehouse": "/path/to/warehouse"})

# DDL and DML
ctx.sql("CREATE SCHEMA paimon.my_db")
ctx.sql("CREATE TABLE paimon.my_db.t (id INT, name STRING)")
ctx.sql("INSERT INTO paimon.my_db.t VALUES (1, 'alice'), (2, 'bob')")

# Query returns a list of PyArrow RecordBatches
batches = ctx.sql("SELECT * FROM paimon.my_db.t")
for batch in batches:
    print(batch)
```

### Streaming SQL results

`sql_stream()` executes one SQL query and returns a `RecordBatchReader`, yielding
PyArrow batches without collecting the entire result in memory. Close the reader
when stopping early to release the execution stream:

```python
from contextlib import closing

with closing(ctx.sql_stream("SELECT id, name FROM paimon.my_db.t")) as reader:
    for batch in reader:
        print(batch.to_pydict())
```

`read_next_batch()` returns `None` when the reader is exhausted or closed.
`reader.schema` is known before the first batch, so
`pa.Table.from_batches(reader, schema=reader.schema)` also handles an empty
result. Statements that write, such as `INSERT`, finish before `sql_stream()`
returns. Errors during execution can surface while reading a batch and end the
stream.

`sql_stream_with_options(sql, options)` applies `SQLOptions` as
`sql_with_options()` does: they restrict statements delegated to DataFusion, but
not statements Paimon handles itself, such as `DELETE`, `UPDATE`, or `DROP TABLE`
on a Paimon table.

### SQL Error Codes

SQL errors can carry a `paimon_error_code` attribute. The binding exposes
`PAIMON_STORAGE_PERMISSION_DENIED`, `PAIMON_INVALID_CONFIGURATION`,
`PAIMON_SNAPSHOT_NOT_FOUND`, and `PAIMON_VIEW_SCHEMA_MISMATCH` when the
underlying query error identifies one of those causes.

### Reading Files

`SQLContext` also provides the Databricks-style `read_files` SQL table function.
It is available immediately, without a separate directory registration:

```python
batches = ctx.sql("SELECT value FROM read_files('/path/to/imports/log.txt', format => 'text')")
batches = ctx.sql("SELECT * FROM read_files('oss://my-bucket/imports/*.parquet')")
```

The supported formats are CSV, Parquet, JSON/NDJSON, TEXT and `binaryFile`.
Matching Catalog/table FileIO instances are reused from the session. Table IO
routes are shared with blob readers; Catalog warehouse fallbacks apply only to
`read_files`. Other paths use a configured DataFusion object store or
Paimon's default FileIO. Storage and local process permissions apply; raw file
reads do not perform catalog table permission checks. HTTP/HTTPS file URLs are
unsupported. See [Reading files](sql.md#reading-files-with-read_files) for named
options, metadata and compatibility limits.

### Runtime Resource Configuration

`SQLContext` can use a bounded DataFusion memory pool and a dedicated temporary
directory. This allows spill-capable operators, such as sorts and aggregations,
to move intermediate data to disk when execution memory is constrained.

```python
ctx = SQLContext(
    memory_pool_type="fair",
    memory_pool_bytes=512 * 1024 * 1024,
    temp_directory="/tmp/paimon-spill",
    max_temp_directory_size_bytes=4 * 1024 * 1024 * 1024,
)
```

`memory_pool_type` accepts `"fair"` or `"greedy"` and requires
`memory_pool_bytes`. If only `memory_pool_bytes` is provided, the greedy pool is
used. All arguments are optional, and `SQLContext()` continues to use
DataFusion's default runtime environment.

Memory limits apply to allocations tracked by DataFusion's memory pool. They do
not account for every allocation made by the host application or by external
libraries.

## Reading a Table

Paimon Python uses a **scan-then-read** pattern: first scan the table to produce splits, then read data from those splits as PyArrow RecordBatches.

```python
import pyarrow as pa
from pypaimon_rust import PaimonCatalog

catalog = PaimonCatalog({"warehouse": "/path/to/warehouse"})
table = catalog.get_table("default.my_table")

# Create a read builder
rb = table.new_read_builder()

# Step 1: Scan — produces a Plan containing Splits
scan = rb.new_scan()
plan = scan.plan()
splits = plan.splits()
snapshot_id = plan.snapshot_id()

# Step 2: Read — consumes splits and returns PyArrow RecordBatches
read = rb.new_read()
batches = read.read(splits)

for batch in batches:
    print(batch)
```

`plan.snapshot_id()` identifies the snapshot used for planning, including when
filters or a zero limit produce no splits. It returns `None` when no snapshot
exists or the scan is for a format table without Paimon snapshots.

Inspect a split before scheduling it. Both regular and format tables expose the
same metadata without another file listing.

```python
for split in splits:
    print(split.partition(), split.total_size())
    for file in split.files():
        print(file.path, file.file_size)
```

A split can reference several files. Pass the original split to the reader so
it can apply row selections, merges and deletions. `total_size()` sums known
physical data file sizes in bytes, even for partial row selections.
`partition()` returns string values in partition key order and `{}` for an
unpartitioned table. Pickle preserves this information. Java split frames
omit partition names and types, so use
`Split.deserialize(data, schema=table.schema())` to recover named values
with the source schema and partition options.

Use an explicit snapshot range to plan a single incremental batch:

```python
plan = rb.new_incremental_scan(2, 5).plan()
batches = rb.new_read().read(plan.splits())
```

The range is `(start_snapshot_id, end_snapshot_id]`. The default `delta` mode
uses APPEND delta manifests. Use `changelog` to read physical changelog
manifests, or `auto` to follow the table's `changelog-producer` option
(`delta` when it is `none`, otherwise `changelog`):

```python
plan = rb.new_incremental_scan(2, 5, "changelog").plan()
batches = rb.with_include_row_kind(True).new_read().read(plan.splits())
```

Explicit `diff` mode is rejected because a diff contains before/after split
pairs and cannot be represented by the ordinary `Plan.splits()` contract.
Files use Java batch split packing, with streaming read semantics: repeated
primary keys and physical retracts remain separate rows. Readers do not merge
these events into the window's final table state. The end snapshot must exist
and supplies snapshot metadata, including for empty results. Snapshot deletion
vectors and automatic global indexes are not applied to historical events.
Builder filters, projections, and limits still apply.

`split.is_streaming()` identifies this read contract. `split.serialize()` exports
both batch and streaming splits to Java binary encoding, preserving the streaming
flag.

For continuous reads, `new_stream_scan()` returns a stateful scan that starts
from `scan.mode`. See [Streaming Reading](streaming-reading.md) for startup
modes, checkpoints, and row kinds:

```python
rb = table.new_read_builder({"scan.mode": "from-snapshot", "scan.snapshot-id": "5"})
scan = rb.new_stream_scan()
read = rb.with_include_row_kind(True).new_read()
plan = scan.plan()
if plan is not None:
    batches = read.read(plan.splits())
    # Process batches, then acknowledge the progress.
    scan.notify_checkpoint_complete(scan.checkpoint())
```

`new_scan()` and `new_incremental_scan()` raise when a time-travel selector
resolves to no snapshot, while `new_stream_scan()` resolves its start at the
first plan, so snapshot 5 may also be the next commit or an expired one.

For ordinary append and Data Evolution tables, select a half-open range of
row positions or a balanced shard.

```python
plan = rb.new_scan().with_row_position_slice(10, 20).plan()
plan = rb.new_scan().with_shard(1, 4, balanced=True).plan()
```

By default, `with_shard` uses file names or buckets. Primary-key tables keep
that behavior even with `balanced=True`. Configure `with_chunk_shuffle` before
`with_shard` to distribute whole shuffled chunks.

For ordinary append tables, positions follow the final stats-pruned split and
file order. Row-tracked tables encode selected stable row IDs; tables without
row tracking encode positions local to each filtered output split. Unselected
files are removed, so the reader does not open them. For Data Evolution,
positions count candidate rows before explicit/global-index range pruning,
group statistics, projection, and deletion-vector filtering; column updates
sharing row IDs count once. Explicit `with_row_ranges` and index-selected ranges
intersect the positions after assignment, even when they exclude earlier files.
Slices require `start < end`; shards require a positive count and
`0 <= index < count`. Slice and shard selection are mutually exclusive and may
also be applied to `new_incremental_scan` results, where positions count the
combined APPEND-delta batch. The selection is encoded in the returned splits
and survives serialization and direct native reads.

Deletion-vector reads accept both Java and Python Avro array-item schemas.
Historical Python bucket-local references are resolved from the table's index
directory when the canonical bucket path is absent. Explicit external paths
and existing canonical paths retain priority.

Alternatively, read via SQL using `SQLContext`:

```python
from pypaimon_rust.datafusion import SQLContext

ctx = SQLContext()
ctx.register_catalog("paimon", {"warehouse": "/path/to/warehouse"})

batches = ctx.sql("SELECT id, name FROM paimon.default.my_table")
for batch in batches:
    print(batch)
```

## Extracting VARIANT Values

`pypaimon_rust.data.variant_get` extracts one path from a PyArrow VARIANT array
with the same exact types as PyPaimon's Python implementation:

```python
import pyarrow as pa
from pypaimon_rust.data import variant_get

ages = variant_get(batch.column("payload"), "$.age", pa.int64())
names = variant_get(batch.column("payload"), "$.name", pa.string())
items = variant_get(batch.column("payload"), "$.items", pa.list_(pa.int64()))
```

Supported targets are booleans, signed integers, float32/64, string/large_string,
binary/large_binary, date32, microsecond timestamps (with or without a timezone),
Decimal128 with nonnegative scale, and nested struct, list, large_list,
fixed_size_list and string-keyed map types. The result preserves the requested
Arrow type. Missing paths, VARIANT nulls and SQL nulls produce nulls.
This includes missing or null nested children with nonnullable field annotations,
matching Python extraction. VARIANT input `value` and `metadata` children may use
binary or large_binary storage; dictionary-encoded metadata with Int32 indices
is also accepted.

Extraction performs no implicit casts: float widths, timestamp timezone presence
and decimal scales must match the stored type. Type mismatches raise `TypeError`;
integer overflow, insufficient decimal precision and malformed input raise
`ValueError`. Paths support object keys, quoted keys and array indices.

`variant_get_numeric_fields(column, fields)` retains its numeric-to-float32
conversion and ordered fixed-size-list output for literal top-level field names.

## Writing to a Table

Paimon Python uses a **write-then-commit** pattern: write PyArrow RecordBatches to a writer, prepare commit messages, then commit.

```python
import pyarrow as pa
from pypaimon_rust import PaimonCatalog

catalog = PaimonCatalog({"warehouse": "/path/to/warehouse"})
table = catalog.get_table("default.my_table")

# Build a batch matching the table schema
batch = pa.record_batch(
    [pa.array([1, 2, 3], pa.int32()), pa.array(["a", "b", "c"], pa.string())],
    names=["id", "name"],
)

# Create a write builder (shared commit_user for writer and committer)
wb = table.new_batch_write_builder()

# Write batches
write = wb.new_write()
write.write_arrow(batch)

# Prepare commit messages
messages = write.prepare_commit()

# Commit
wb.new_commit().commit(messages)
```

Alternatively, write via SQL using `SQLContext`:

```python
from pypaimon_rust.datafusion import SQLContext

ctx = SQLContext()
ctx.register_catalog("paimon", {"warehouse": "/path/to/warehouse"})

ctx.sql("INSERT INTO paimon.default.my_table VALUES (1, 'alice'), (2, 'bob')")
```

:::warning Schema Validation
The input batch schema is strictly validated against the table schema: field count, order, names, and types must match exactly. A `ValueError` is raised on mismatch.
:::

:::note Write Builder Consistency
The writer and committer must come from the same `BatchWriteBuilder` — they share a `commit_user` for duplicate-commit detection. Passing messages from one builder's writer to another builder's committer will raise a `ValueError`.
:::

Data Evolution updates to existing row IDs retain their original field IDs across
compatible schema changes, including renames and type widening. Each snapshot
publication attempt, including internal retries, checks those IDs against the
schema recorded in that snapshot. An update to a dropped field is rejected even
if its name is reused or DDL has not published a new data snapshot. This check
includes fields nested inside written ROW, ARRAY, MAP, and MULTISET columns.

## BLOB CRC verification

Rust verifies CRC32 when materializing managed `.blob` entries. It accepts both
standard checksums and historical Python checksums written before
[apache/paimon#9426](https://github.com/apache/paimon/pull/9426), which excluded
the trailing length. Both checksums share one payload scan.

The read option `blob.read.verify-crc` defaults to `true`. To skip CRC calculation:

```python
rb = table.new_read_builder({"blob.read.verify-crc": "false"})
# Continue with scan-then-read using this builder.
```

This option applies to scalar, array, and map BLOB materialization, including
Data Evolution reads. Magic, entry length, and range checks remain enabled;
payload corruption detectable only by CRC is no longer rejected when disabled.
Writers continue producing standard checksums. Descriptor-only reads do not
materialize the full entry and do not verify its CRC; this option does not add
verification to external objects or Python-side descriptor fetching.

## Column Projection

Use `with_projection` to select specific columns. Only the requested columns are read, reducing I/O.

```python
rb = table.new_read_builder()
rb.with_projection(["id", "name"])

# Continue with scan-then-read as above...
```

## Limit

Use `with_limit` to set a hint for the number of rows returned. A limit of `0` returns zero rows.

```python
rb = table.new_read_builder()
rb.with_limit(100)
```

:::warning
`with_limit` is a scan-planning hint, not an exact row cap. When all rows fall within a single split, the entire split is returned regardless of the limit value. Callers should apply application-level limiting if an exact upper bound is required.
:::

## Row Ranges

Use `with_row_ranges` to restrict a Data Evolution scan to inclusive row ID ranges. Each range is a `(from, to)` tuple; `from` must not exceed `to`.

```python
rb = table.new_read_builder()
rb.with_row_ranges([(0, 99), (200, 299)])
```

:::warning
An empty list selects **zero** rows, not all rows. Format tables are not supported and raise `NotImplementedError`.
:::

## Case Sensitivity

Use `with_case_sensitive` to control whether column-name matching in projections and predicates is case-sensitive. Defaults to `True` (exact match). Set to `False` for case-insensitive matching (ASCII case-folding).

```python
rb = table.new_read_builder()
rb.with_case_sensitive(False)
```

:::note
`with_case_sensitive` must be called **before** `with_filter` to affect predicate construction. The predicate is built using the case-sensitivity setting at the time `with_filter` is invoked; changing it afterward has no effect on an already-constructed predicate.
:::

## Filter Push-Down

Filter push-down prunes data at two levels:

1. **Scan planning** — skips partitions, buckets, and data files based on file-level statistics (min/max).
2. **Read-side** — applies exact residual filtering, ensuring only rows that match the predicate are returned.

:::note
Filter push-down at the scan-planning level is **best-effort**: it may conservatively include files that do not contain matching rows. The read-side applies exact residual filtering and will not return rows that fail the predicate.
:::

### Predicate Format

Predicates use a lightweight dictionary format. Each leaf node specifies a `method`, `field`, and `literals`:

```python
# Comparison predicates
{"method": "equal", "field": "id", "literals": [1]}           # id = 1
{"method": "notEqual", "field": "name", "literals": ["bob"]}   # name != "bob"
{"method": "lessThan", "field": "id", "literals": [3]}         # id < 3
{"method": "lessOrEqual", "field": "id", "literals": [2]}      # id <= 2
{"method": "greaterThan", "field": "id", "literals": [1]}      # id > 1
{"method": "greaterOrEqual", "field": "id", "literals": [2]}   # id >= 2

# Null checks
{"method": "isNull", "field": "name"}                           # name IS NULL
{"method": "isNotNull", "field": "name"}                        # name IS NOT NULL

# IN / NOT IN
{"method": "in", "field": "id", "literals": [1, 2, 3]}          # id IN (1, 2, 3)
{"method": "notIn", "field": "name", "literals": ["x", "y"]}    # name NOT IN ("x", "y")

# String predicates
{"method": "startsWith", "field": "name", "literals": ["al"]}   # name LIKE 'al%'
{"method": "endsWith", "field": "name", "literals": ["ce"]}     # name LIKE '%ce'
{"method": "contains", "field": "name", "literals": ["ic"]}     # name LIKE '%ic%'
{"method": "like", "field": "name", "literals": ["a%b%c"]}      # name LIKE 'a%b%c'
```

### Applying Filters

Pass a predicate dict to `with_filter` on the `ReadBuilder`:

```python
rb = table.new_read_builder()
rb.with_filter({"method": "equal", "field": "id", "literals": [1]})

# Continue with scan-then-read...
```

### Compound Predicates

Combine predicates with `"and"` / `"or"` methods using a `"children"` list:

```python
# id >= 1 AND id <= 3
rb.with_filter({
    "method": "and",
    "children": [
        {"method": "greaterOrEqual", "field": "id", "literals": [1]},
        {"method": "lessOrEqual", "field": "id", "literals": [3]},
    ]
})

# (id = 1 OR id = 2) AND name = "alice"
rb.with_filter({
    "method": "and",
    "children": [
        {
            "method": "or",
            "children": [
                {"method": "equal", "field": "id", "literals": [1]},
                {"method": "equal", "field": "id", "literals": [2]},
            ]
        },
        {"method": "equal", "field": "name", "literals": ["alice"]},
    ]
})
```

### Supported Literal Types

Literal values are automatically converted from Python types based on the column's declared schema type:

| Python Type                    | Paimon Type          |
|--------------------------------|----------------------|
| `bool`                         | Bool                 |
| `int`                          | TinyInt / SmallInt / Int / BigInt |
| `int` / `float`                | Float / Double       |
| `str`                          | String               |
| `bytes` / `bytearray`          | Binary / VarBinary   |
| `datetime.date`                | Date                 |
| `datetime.time` (naive)        | Time                 |
| `datetime.datetime` (naive)    | Timestamp            |
| `datetime.datetime` (aware)    | LocalZonedTimestamp  |
| `decimal.Decimal` / `int`      | Decimal              |

For temporal types, ensure the Python object matches the column type exactly:

```python
import datetime
from decimal import Decimal

# Date
{"method": "equal", "field": "dt", "literals": [datetime.date(2024, 1, 1)]}

# Decimal at scale 2 — int or Decimal accepted
{"method": "equal", "field": "amount", "literals": [Decimal("123.45")]}

# Naive datetime for TIMESTAMP (no timezone)
{"method": "equal", "field": "ts", "literals": [datetime.datetime(2024, 1, 1, 12, 0, 0)]}

# Aware datetime for TIMESTAMP WITH LOCAL TIME ZONE
from zoneinfo import ZoneInfo
{"method": "equal", "field": "ts_ltz", "literals": [
    datetime.datetime(2024, 1, 1, 12, 0, 0, tzinfo=ZoneInfo("Asia/Shanghai"))
]}
```

## Time Travel

Use scan options on `new_read_builder` to read a table at a specific point in time:

```python
# By snapshot ID
rb = table.new_read_builder({"scan.snapshot-id": "1"})

# By timestamp (epoch millis)
rb = table.new_read_builder({"scan.timestamp-millis": "1700000000000"})

# By timestamp string (process local time zone; fractional seconds are supported)
rb = table.new_read_builder({"scan.timestamp": "2024-01-01 12:00:00.123"})

# By version
rb = table.new_read_builder({"scan.version": "3"})

# By tag name
rb = table.new_read_builder({"scan.tag-name": "release-1.0"})

# By watermark
rb = table.new_read_builder({"scan.watermark": "1700000000000"})
```

:::warning
Only one time-travel selector may be set. Providing multiple selectors will raise a `ValueError`.
A selector that resolves to no snapshot raises a `ValueError` from `new_scan()` and `new_incremental_scan()`.
:::

`scan.timestamp` selects the latest snapshot committed at or before the given
local time. It accepts `YYYY-MM-DD`, `YYYY-MM-DD HH:MM:SS[.fraction]`, or
`YYYY-MM-DDTHH:MM[:SS[.fraction]]`, with up to nine fractional digits truncated
to milliseconds. It can be combined with `scan.mode=from-timestamp`. Invalid
timestamps and times before the earliest available snapshot raise an error.

## Table Inspection

Inspect snapshots, tags, and partition statistics on a table. A branch-qualified
identifier selects that branch's schema and snapshots:

```python
branch_table = catalog.get_table("default.my_table$branch_blue")
assert branch_table.branch() == "blue"
```

`table.branch()` returns `"main"` for an ordinary table. `latest_snapshot()`,
`list_snapshots()`, `list_tags()`, `list_partitions()`, and `partition_stats()`
inspect the selected branch, including returning empty metadata for an empty
branch.

Metadata objects expose fields as attributes. Use `snapshot.id`, `schema.fields`,
and `field.name` in place of the earlier method calls. The table and its
managers return the same SDK types. Changelog entries use the snapshot
format, and a tag retains its creation time and retention interval.

```python
schema = table.schema()
print(schema.id, schema.version, [field.name for field in schema.fields])

consumer = table.consumer_manager().consumer("reader")
if consumer is not None:
    print(consumer.next_snapshot)

# Latest snapshot
snap = table.latest_snapshot()
if snap:
    print(f"Snapshot {snap.id} at {snap.time_millis}")
    print(f"  commit kind: {snap.commit_kind}")
    print(f"  total records: {snap.total_record_count}")

# All snapshots (newest first)
for snap in table.list_snapshots():
    print(snap.id, snap.commit_kind)

# Tags pinned on this table/branch
for tag in table.list_tags():
    print(tag.name(), tag.snapshot_id())

# Partition stats
for stat in table.partition_stats():
    print(stat.partition(), stat.record_count(), stat.total_size_bytes())
```

### Tag Management

`table.list_tags()` reads the branch's tag directory through the table's FileIO.
The `PaimonCatalog` tag methods accept a table identifier. For a REST catalog
they call the server's tag endpoints. SQL tag procedures load the table and
operate on its tag files.

Filesystem Catalog supports creating, fetching, and deleting tags. It does not
implement `list_tags_paged` or `rollback_to`.

```python
identifier = ("my_db", "users")

# Pin the latest snapshot, or pass snapshot_id=... for an explicit snapshot.
catalog.create_tag(identifier, "release-1.0")
tag = catalog.get_tag(identifier, "release-1.0")
print(tag.tag_name, tag.snapshot.id)

catalog.delete_tag(identifier, "release-1.0")
```

`create_tag(..., time_retained=...)` accepts an optional retention duration on
both Filesystem Catalog and REST Catalog. `ignore_if_exists=True` ignores a
duplicate tag name.

REST Catalog also supports paged listing and rollback. These require
`metastore: rest` and a running Paimon REST Server (see
[REST Catalog](#rest-catalog) above). Finish every operation that needs the tag
before deleting it:

```python
from pypaimon_rust import Instant, PaimonCatalog

catalog = PaimonCatalog({
    "metastore": "rest",
    "uri": "http://localhost:8080",
    "warehouse": "my_warehouse",
})
identifier = ("my_db", "users")

catalog.create_tag(identifier, "release-1.0", snapshot_id=1)
names, next_token = catalog.list_tags_paged(identifier, max_results=100)

# Pick one rollback target. Rolling back to an earlier snapshot deletes tags
# that point at newer snapshots.
catalog.rollback_to(identifier, Instant.tag("release-1.0"))
# Or: catalog.rollback_to(identifier, Instant.snapshot(1))

catalog.delete_tag(identifier, "release-1.0")
```

## Native Search

Tables with vector or full-text indexes can search through the Rust core without
materializing candidate rows in Python first:

```python
# Scalar vector search
search = (
    table.new_vector_search_builder()
    .with_vector_column("embedding")
    .with_query_vector([1.0, 0.0])
    .with_limit(10)
)
plan = search.new_vector_search_scan().scan()
result = search.new_vector_search_read().read_plan(plan)
batches = result.new_read_builder().with_projection(["id"]).read()

# Batch vector search returns one GlobalIndexResult per input query, in order
batch = (
    table.new_batch_vector_search_builder()
    .with_vector_column("embedding")
    .with_query_vectors([[1.0, 0.0], [0.0, 1.0]])
    .with_limit(5)
)
results = batch.execute()

# Full-text search — query is a serialized match DSL, not plain text
text = (
    table.new_full_text_search_builder()
    .with_query("body", '{"match":{"query":"needle"}}')
    .with_limit(10)
)
text_result = text.execute()

# Hybrid vector + full-text search
hybrid = (
    table.new_hybrid_search_builder()
    .add_vector_route("embedding", [1.0, 0.0], 10)
    .add_full_text_route("body", '{"match":{"query":"needle"}}', 10)
    .with_limit(5)
)
ranked = hybrid.execute()
```

`with_query` and `add_full_text_route` take a JSON DSL string (for example
`{"match":{"query":"..."}}`), not a bare search term. Plain text raises a JSON
parse error.

`execute()` returns a `GlobalIndexResult` (or a list of them for batch vector
search). Reusable scan/read plans pin one snapshot; scalar and partition filters
are applied before ranking. Projected reads can include `__paimon_search_score`
in relevance order. Hybrid routes can also be configured and executed separately
through `route_builders()` / `rank(...)`.

### Vector distance ranges

On Data Evolution (DE) and primary-key vector tables, use `with_distance_range`
on a single-vector column with either or both inclusive bounds. Without
`with_limit`, all matches returned by the active search mode and index are
held in memory. A positive limit keeps the best matches within the range for
each query.

By default, range search includes eligible unindexed rows. Setting
`vector-index.search-mode` to `"fast"` searches only indexed rows. Approximate
search can miss matches, and quantized distances can include or exclude rows
near a boundary. See
[Vector distance range search](getting-started.md#vector-distance-range-search).

```python
matches = (
    table.new_vector_search_builder()
    .with_vector_column("embedding")
    .with_query_vector([1.0, 0.0])
    .with_distance_range(max_distance=4.0)
    .execute()
)
results = (
    table.new_batch_vector_search_builder()
    .with_vector_column("embedding")
    .with_query_vectors([[1.0, 0.0], [0.0, 1.0]])
    .with_distance_range(min_distance=1.0, max_distance=4.0)
    .with_limit(5)
    .execute()
)
```

Use finite bounds in the metric's distance units (squared L2, one minus cosine
similarity, or negative inner product). On DE tables, set the range before
`new_vector_search_scan()` so the planner selects the right sources.
Use `pickle.dumps(plan)` and `pickle.loads(...)` to transport the complete plan.
Range readers can reuse it with different bounds and limits. Create a new DE
plan when switching between range search and ordinary Top-K.

## Table Maintenance

### Compaction

`table.new_compact_builder()` plans, executes and commits table compaction in
one call, like the [`CALL sys.compact`](sql.md#compact) SQL procedure. Nothing
is committed when planning yields no task. When a task fails, the files written
by earlier tasks are deleted on a best-effort basis; a failed deletion is
reported as a `RuntimeWarning` before the task's error is raised.

```python
metrics = table.new_compact_builder().execute()
print(metrics["tasks"], metrics["files_removed"], metrics["files_added"])

# Restrict compaction to partitions matching a predicate (same predicate
# format as read filters), and set the commit user. It defaults to a generated
# UUID; the snapshot records it as `<commit_user>-compact-<suffix>`.
metrics = (
    table.new_compact_builder()
    .with_partition_filter({"method": "equal", "field": "dt", "literals": ["2026-11-01"]})
    .with_commit_user("my-compactor")
    .execute()
)
```

The returned metrics are a dictionary with the task count and the write
statistics of the compaction commit: `tasks`, `files_removed`, `files_added`,
`rows_written`, `bytes_written`, `changelog_files_added`,
`changelog_rows_written` and `changelog_bytes_written`.

Compacting a primary-key table that uses the `lookup` changelog producer, the
`first-row` merge engine or deletion vectors needs `local-cache.enabled=true` in
the catalog options; without it `execute()` raises `ValueError` once there are
tasks to run. See [Table Compaction](compaction.md) for the supported table
modes.

### Global Index Build and Drop

Build or drop global indexes with dedicated builders. Defaults use index type
`btree`. `execute()` plans and commits in one call. `build()` and
`build_shard()` return commit messages for the caller to publish.
`plan()` exposes shards for distributed builds.

When migrating, use a full view of the target branch for planning, building,
dropping (including dry runs) and centroid changes. Historical and incremental
views are rejected. A concurrent append can advance the snapshot while
`execute()` is publishing. Each retry checks that the indexed row IDs still
exist, that indexed columns in Data Evolution tables have not changed and
that files selected for deletion still match. It reuses the prepared files.
A drop affects only the files selected by the original plan.

Set `commit.user-prefix` to identify these commits as `<prefix>_<uuid>`.
Without a prefix, each operation uses a new UUID. Code that parsed action
names from the commit user should use the index manifest to inspect changes.
Public signatures and the on-disk index format are unchanged.

```python
# One-shot build and commit
built = (
    table.new_global_index_build_builder()
    .with_index_column("embedding")
    .with_index_type("ivf-flat")
    .with_options({"dimension": "2", "nlist": "1", "metric": "l2"})
    .execute()
)

# Advanced: build() returns commit messages for an explicit commit
messages = (
    table.new_global_index_build_builder()
    .with_index_columns(["name"])
    .with_index_type("btree")
    .with_partition_filter({"method": "equal", "field": "dt", "literals": ["2026-11-01"]})
    .build()
)
table.new_batch_write_builder().new_commit().commit(messages)

# Drop indexes; dry_run=True reports work without committing
dropped = (
    table.new_global_index_drop_builder()
    .with_index_column("name")
    .with_index_type("btree")
    .with_dry_run(False)
    .execute()
)
```

`GlobalIndexBuildBuilder.supports_index_type(...)` and
`GlobalIndexDropBuilder.supports_index_type(...)` report which index types the
builders accept.

## Python UDF

Register Python scalar UDFs into a `SQLContext`:

```python
from pypaimon_rust.datafusion import SQLContext, udf
import pyarrow as pa

ctx = SQLContext()
ctx.register_catalog("paimon", {"warehouse": "/tmp/paimon-warehouse"})

batch = pa.record_batch([[1, None, 3]], names=["id"])
ctx.register_batch("my_temp", batch)

def plus_ten(values):
    # values is a PyArrow Array (not a tuple)
    return pa.array(
        [None if value is None else value + 10 for value in values.to_pylist()],
        type=pa.int64(),
    )

ctx.register_udf(udf(plus_ten, [pa.int64()], pa.int64(), "volatile", "plus_ten"))

batches = ctx.sql(
    "SELECT plus_ten(id) AS id FROM paimon.default.my_temp ORDER BY id"
)
for batch in batches:
    print(batch)
```

## Complete Example

```python
import pyarrow as pa
from pypaimon_rust import PaimonCatalog
from pypaimon_rust.datafusion import SQLContext

# 1. Write data via SQL
ctx = SQLContext()
ctx.register_catalog("paimon", {"warehouse": "/tmp/paimon-warehouse"})
ctx.sql("CREATE SCHEMA paimon.wdb")
ctx.sql("CREATE TABLE paimon.wdb.t (id INT, name STRING)")

# 2. Write using the programmatic API
catalog = PaimonCatalog({"warehouse": "/tmp/paimon-warehouse"})
table = catalog.get_table("wdb.t")

batch = pa.record_batch(
    [pa.array([1, 2, 3], pa.int32()), pa.array(["alice", "bob", "carol"], pa.string())],
    names=["id", "name"],
)
wb = table.new_batch_write_builder()
write = wb.new_write()
write.write_arrow(batch)
wb.new_commit().commit(write.prepare_commit())

# 3. Read with projection and filter
rb = table.new_read_builder()
rb.with_projection(["id", "name"])
rb.with_filter({"method": "greaterThan", "field": "id", "literals": [0]})

scan = rb.new_scan()
plan = scan.plan()
splits = plan.splits()

read = rb.new_read()
for batch in read.read(splits):
    tbl = pa.Table.from_batches([batch]).sort_by("id")
    print(tbl)

# 4. Read via SQL
for batch in ctx.sql("SELECT id, name FROM paimon.wdb.t ORDER BY id"):
    print(batch)
```

### Cache tag reads from storage

Repeated native reads using `scan.tag-name` can resolve the same tag repeatedly.
The catalog's tag cache is enabled by default. Set these catalog options:

```python
options = {
    # Existing REST URI, warehouse and authentication options ...
    "cache-enabled": "true",
    "cache.expire-after-access": "10 min",
    "cache.expire-after-write": "30 min",
    "cache.tag.max-num": "1024",
}
```

Rust's `TagManager` maintains a UUID-scoped tag cache shared by tables loaded
through the same `CachingCatalog`. Native scans populate the cache from tag
files. Direct `TagManager::get` calls read the current file. Direct
`Catalog.get_tag` calls on a REST catalog make a single REST request.
The Python native bridge's `Table.from_rest_response` path retains the cache
with its native table. Reuse that table across batches to share the cache.
Tag listings (`$tags`) and referenced-file collection (`$referenced_files_size`)
bypass the scan cache to read current tag files.

Caching is enabled by default (`cache-enabled=true`), matching Java catalog
configuration. Boolean values are case-insensitive, as in Java. Set `cache-enabled=false` to disable it. When enabled, the
default capacity is 1024 tags. As in Java, entries expire after 10 minutes without
access or 30 minutes after a successful load, whichever occurs first. Hits reset
only the access deadline. `cache.expiration-interval` is the legacy fallback for
`cache.expire-after-access`; the explicit option takes precedence. Expiration
values must be positive when caching is enabled. Zero capacity disables caching.
Keys include database, table, branch, table UUID and tag, and entries are not shared across
catalog instances/credentials. Concurrent lookups share a load, including a
missing-tag result for current waiters. Missing results are then discarded so
later calls can see newly created tags. Other errors remain retryable. Branch
table copies inherit the cache with their own UUID.
Successful cache loads check table identity before and after reading the tag file.
A replaced table requires reloading the handle. Cache hits reuse the loaded
snapshot. The UUID in the cache key isolates a replacement table's entries from
cached snapshots held by older handles.

SQL rollback resolves tag targets without the scan cache and invalidates shared table caches before and after each rollback attempt.

Mutations through `CachingCatalog` and its tables' tag managers invalidate their
shared cache, including results being loaded concurrently. Rust callers can use
`catalog.invalidate_table(&id)` to refresh before expiration. Changes through another client become visible
after expiration; a cached tag may remain visible until then even if it was
deleted remotely. This is bounded metadata caching, not a frozen read view or
an extension of tag/snapshot retention. Keep tags and referenced data available
while reading, and leave caching disabled when every lookup must be fresh.
