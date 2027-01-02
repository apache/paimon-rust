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

# PyPaimon Rust

This project builds the Rust-powered core for [PyPaimon](https://paimon.apache.org/docs/master/pypaimon/) while also providing DataFusion integration for querying Paimon tables.

## PyPaimon Compatibility

Install matching `pypaimon` and `pypaimon-rust` releases together.
`pypaimon-rust` 0.7.0+ appends the nullable `scan_snapshot_id` column to
unprojected `$table_indexes` system-table reads. All native `$table_indexes`
reads through `pypaimon` (including both filesystem and REST catalogs)
require a `pypaimon` client that projects the declared columns before reading
(Apache Paimon PR #12270). Older `pypaimon` clients that cast the whole
unprojected batch and whose dependency range permits newer `pypaimon-rust`
wheels without an upper bound (such as `pypaimon-rust>=0.5.0` or
`pypaimon-rust>=0.6.0rc2`) should pin `pypaimon-rust<0.7.0` or upgrade
`pypaimon` alongside `pypaimon-rust`.

## Usage

Import native catalog, table, read, write and search APIs directly from
`pypaimon_rust`. Use `pypaimon_rust.datafusion` for SQL contexts, SQL options
and Python UDFs. Existing imports of native types from
`pypaimon_rust.datafusion` continue to work.

```python
import pyarrow as pa
from pypaimon_rust.datafusion import SQLContext

# Create a SQL context and register a Paimon catalog
ctx = SQLContext()
ctx.register_catalog("paimon", {"warehouse": "/tmp/paimon-warehouse"})

# Create a table and insert data
ctx.sql("CREATE SCHEMA paimon.my_db")
ctx.sql("CREATE TABLE paimon.my_db.users (id INT, name STRING, PRIMARY KEY (id))")
ctx.sql("INSERT INTO paimon.my_db.users VALUES (1, 'alice'), (2, 'bob')")

# Query data
batches = ctx.sql("SELECT id, name FROM paimon.my_db.users ORDER BY id")

# Inspect BLOB media or build thumbnails when installed with pypaimon-rust[video]
batches = ctx.sql(
    "SELECT id, media_info(content), media_thumbnail(content, 160, 90) "
    "FROM paimon.my_db.assets"
)

# Register a temporary table from a PyArrow RecordBatch
batch = pa.record_batch([[1, 2], ["alice", "bob"]], names=["id", "name"])
ctx.register_batch("paimon.default.my_temp", batch)
batches = ctx.sql("SELECT * FROM paimon.default.my_temp")

# Drop it via SQL when no longer needed
ctx.sql("DROP TEMPORARY TABLE paimon.default.my_temp")
```

For the full SQL reference, see the [SQL Integration docs](https://paimon.apache.org/docs/rust/sql/).

### Streaming SQL results

`sql_stream()` executes one SQL query and returns a `RecordBatchReader`, yielding
PyArrow batches without collecting the entire result in memory. Close the reader
when stopping early to release the execution stream:

```python
from contextlib import closing

with closing(ctx.sql_stream("SELECT id, name FROM paimon.my_db.users")) as reader:
    for batch in reader:
        print(batch.to_pydict())
```

`read_next_batch()` returns `None` when the reader is exhausted or closed.
`reader.schema` is known before the first batch, so
`pa.Table.from_batches(reader, schema=reader.schema)` also handles an empty result.
Statements that write, such as `INSERT`, finish before `sql_stream()` returns.
Errors during execution can surface while reading a batch and end the stream.
Operators such as sorting and aggregation may still buffer data during execution.

`sql_stream_with_options(sql, options)` applies `SQLOptions` as `sql_with_options()`
does: they restrict statements delegated to DataFusion, but not statements Paimon
handles itself, such as `DELETE`, `UPDATE` or `DROP TABLE` on a Paimon table.
`MERGE INTO` uses DataFusion's native planner and honors the DML restriction.

### Native Vector Search

A table with an existing vector column can search through the Rust core without
materializing user rows in Python:

```python
search = (table.new_vector_search_builder()
          .with_vector_column("embedding")
          .with_query_vector([1.0, 0.0])
          .with_limit(10))
plan = search.new_vector_search_scan().scan()
result = search.new_vector_search_read().read_plan(plan)
batches = result.new_read_builder().with_projection(["id"]).read()
```

The plan pins one snapshot and can be reused with different queries. Scalar and
partition filters are applied before ranking. Batch builders return one result
per input query, in input order, including empty results.

Scans, readers and plans support pickle. A transported plan keeps its original
snapshot and sources. To read a subset, construct a plan from the selected
splits and the original snapshot. Primary-key vector searches require the
captured plan for nonempty selections. Primary-key full-text splits can be
read directly when they all identify the same snapshot.

`read_plan`, `read_batch_plan` and hybrid `execute` accept an optional
`executor`. A `SearchTaskExecutor` implements `map(tasks, ordered=True)`.
Call `SearchTask.execute()` and yield `(ordinal, SearchTaskResult)` pairs
in input order. Local execution keeps the tasks and results in Rust. For
remote execution, send each task directly to its worker. Tasks and results
support pickle. Rust encodes the batch once and reuses the encoded context
when serializing individual tasks.

The SDK shares one cancellation event across all routes of a query. A
scheduler can observe this event in `cancellation_scope(event)` and return
a query-specific view from `with_concurrency(self.concurrency)` to share
capacity across concurrent searches. The SDK closes the result iterator and
reports the first worker error.

Data Evolution results expose scored global row IDs through `row_ids()`. PK
results expose physical positions and Java-compatible scored split bytes;
`new_read_builder()` reads both result types from their source snapshot and
returns projected columns plus `__paimon_search_score` in relevance order.

Hybrid searches return the same `GlobalIndexResult` from `execute()`. To run
routes separately, call `route_builders()` once and configure each route through
its `search_builder()`:

```python
hybrid = (table.new_hybrid_search_builder()
          .add_vector_route("embedding", [1.0, 0.0], 10)
          .with_limit(5))
route = hybrid.route_builders()[0]
route.search_builder().with_query_vector([0.0, 1.0]).with_limit(3)
result = route.execute()
fused = hybrid.rank([hybrid.to_route_result(route, result)])
```

Each route returns the same live search builder on repeated calls. Query,
limit, option and filter changes affect later `route.execute()` calls. All
returned routes keep the snapshot captured by `route_builders()`, including
a captured empty table, even if later writes publish a newer snapshot.

Use `paths = table.path_factory()` to resolve paths with the selected table
schema. Pass partition values in partition-key order or a serialized partition
row to `paths.partition_spec(partition)` and `paths.bucket_path(partition, bucket)`.
Use `paths.index_file_path(file)` for global indexes and
`paths.bucket_index_path(partition, bucket, file)` for bucket-local indexes.
Both honor the external path recorded in the index metadata.

Use `table.new_system_read("physical_files_size").read()` to count manifest,
data and index files and their bytes on storage, including files outside the
current snapshot. This reads the storage inventory for the table.

### Native Read / Write

Use `table.new_system_read("files").read()` for live file metadata. To inspect
files selected by a scan, call `split.data_files()` on each split returned by
`scan.plan().splits()`. Use `scan.plan(all_files=True)` to include level-zero files,
pending buckets and all matching Data Evolution column files. This requires
unrestricted access and applies only to that call.
Both modes respect the scan limit. Explicit incremental scans created with
`new_incremental_scan()` accept only `plan()` with the default file selection.

Use `builder.with_snapshot(snapshot)` to keep the current schema and bind a
read to a captured snapshot. Passing `None` selects an empty batch. Chain
`with_full_scan()` to ignore startup windows. System reads and searches accept
the same snapshot through their own `with_snapshot()` methods.

`builder.with_read_type(fields)` accepts SDK fields, field dictionaries or
objects with `to_dict()`. The reader allows missing values during schema evolution.
Pass a ROW JSON string to specify the exact reader type. Filters accept
predicate dictionaries or objects with `method`, `field` and `literals`. Compound
objects store their children in `literals` and nested fields can specify the full
source path in `field_path`.

Use `builder.with_partition_filter(spec={"pt": "10"})` to select partitions by
value. Rust converts each value to the partition column's type. `None` and
the configured default partition name match NULL. Pass a predicate dictionary
as the first argument for other comparisons. `with_partition_filter(None)`
or `with_partition_filter(spec={})` clears the selector.

By default, `scan.with_shard(index, count)` follows Java file or bucket
sharding. On append tables, use `balanced=True` to divide rows into contiguous
ranges. Set `builder.new_scan(balanced_shards=True)` to make that the default
for a scan. Shuffled scans distribute whole chunks in either mode.

Use `scan.with_row_position_slice(start, end)` for a half-open interval of append
row positions. On data evolution tables, `scan.with_row_ranges([(10, 20)])`
selects row IDs 10 through 20 inclusive. It also accepts Arrow int64 arrays
and chunked arrays of individual IDs. An empty list selects no rows.
Use `plan.stats()` to inspect counters for that plan.

Use `builder.new_read(columns=[("key", ["id"])])` to name the output of a read.
Each pair gives an alias and a path of literal field names or string map keys.
Pairs preserve order and duplicate aliases. All read methods apply the
projection after filtering. Ambiguous paths raise `ValueError` even for empty plans.
Omit `columns` to keep the configured
read type in field order, including duplicate names. An empty list selects
no data columns.

A reader accepts a plan or an iterable of splits.
`read.to_arrow(plan)` collects a PyArrow table in split order.
`read.to_arrow_batch_reader(plan)` streams batches in readiness order and
can be used as a context manager. Both Arrow methods take `parallelism` and
`blob_parallelism` as keyword-only arguments.
`read.to_iterator(plan)` yields tuples lazily. `read.to_pandas(plan)` and
`read.to_duckdb(plan, "items")` use the installed pandas and DuckDB packages.

Integrations can import `ScanContext` and `ReadContext` from `pypaimon_rust`
and pass them to `new_scan(context=...)` and `new_read(context=...)`.
Both protocols describe callable objects that rebuild a scan or reader on a
worker. The SDK restores scan selectors. The scan context converts external
index results. The read context adapts external splits and rows and supplies
extra methods through `reader_methods`. PyPaimon uses this to bind `to_ray`
and `to_torch` to its readers.

On a row-tracked table, `read.read_row_ids(plan, ids)` accepts integer sequences
and Arrow integer arrays or chunked arrays. It preserves request order and
duplicates. A missing or filtered row raises `KeyError`.

For physical file groups on a row-tracked table, start with an unlimited
`plan(all_files=True)`. Each file covers `first_row_id` through
`first_row_id + row_count - 1`, inclusive. Merge overlapping ranges across
splits and keep adjacent ranges separate. A dedicated column file can span
multiple anchor groups returned by `RowIdPlan.groups()`.

Use `table.new_system_read("manifests").read()`
for manifest file metadata and `table.new_system_read("table_indexes").read()`
for index files. Both read builders and system reads accept
`with_snapshot(snapshot)` to select a captured snapshot.

For raw file diagnostics, `table.list_manifests(snapshot, kind="all", limit=None)`
keeps the source list name and type (`base`, `delta` or `changelog`) with each
manifest. Pass a single type as `kind` to read just that list.
`table.inspect_manifest(name)` reads a file by name in the table's manifest
directory. It preserves ADD and DELETE records in file order and decodes
statistics with each file's schema. Both operations require a table without
query authorization enabled.

`table.new_system_read("audit_log")` exposes current-state rows with their
`rowkind`. The batch `binlog` view wraps each data column in a singleton array
and keeps `rowkind` and the optional sequence number scalar. Use `with_limit`
to bound the materialized result.

Beyond SQL, you can use the lower-level read and write APIs directly from Python.
Time travel is supported via the `options` dict on `new_read_builder`.

```python
import pyarrow as pa
from pypaimon_rust import PaimonCatalog
from pypaimon_rust.datafusion import SQLContext

WAREHOUSE = "/tmp/paimon-warehouse"

# --- DDL/DML via DataFusion SQLContext ---
ctx = SQLContext()
ctx.register_catalog("paimon", {"warehouse": WAREHOUSE})
ctx.sql("CREATE SCHEMA paimon.my_db")
ctx.sql("CREATE TABLE paimon.my_db.users (id INT, name STRING, PRIMARY KEY (id))")
ctx.sql("INSERT INTO paimon.my_db.users VALUES (1, 'alice'), (2, 'bob')")
catalog = PaimonCatalog({"warehouse": WAREHOUSE})
table = catalog.get_table("my_db.users")

# --- Read data ---
read_builder = table.new_read_builder().with_projection(["id", "name"]).with_limit(100)
scan = read_builder.new_scan()
plan = scan.plan()
batches = read_builder.new_read().read(plan.splits())

# Inspect planned files without loading their key or value statistics.
for split in plan.splits():
    print(split.bucket(), split.partition(), split.estimated_size())
    for file in split.files():
        print(file.path, file.file_size, file.row_count, file.schema_id)

# Stream batches instead of collecting them all.
reader = read_builder.new_read().read_arrow(plan.splits())
try:
    for batch in reader:
        print(batch)
finally:
    reader.close()

print(f"\nRead: {batches[0].num_rows} rows")
print(batches[0])

# --- Write data, from a PyArrow RecordBatch ---
batch = pa.record_batch(
    [[3, 4], ["charlie", "diana"]],
    schema=pa.schema([("id", pa.int32()), ("name", pa.utf8())]),
)
write_builder = table.new_batch_write_builder()
writer = write_builder.new_write()
writer.write_arrow(batch)
commit_messages = writer.prepare_commit()
write_builder.new_commit().commit(commit_messages)

# --- Time travel: read a past version ---
# Supported selectors: scan.version, scan.timestamp, scan.timestamp-millis,
# scan.snapshot-id, scan.tag-name, or scan.watermark
read_builder_tt = table.new_read_builder({"scan.snapshot-id": "1"})
scan_tt = read_builder_tt.new_scan()
plan_tt = scan_tt.plan()
batches_tt = read_builder_tt.new_read().read(plan_tt.splits())

print(f"\nRead: {batches_tt[0].num_rows} rows")
print(batches_tt[0])
```

### Continuous table scans

Use `stream_sync()` or `async for plan in scan.stream()` to poll for updates.
Only the iterator that yielded a plan acknowledges it on resume. Switching
iterators leaves that plan unacknowledged and keeps the scan at its current
position. A new iterator can retry a failed checkpoint write.

```python
from contextlib import closing

builder = table.new_read_builder()
with closing(builder.new_stream_scan().with_consumer_id("job")) as scan:
    scan.poll_interval = 0.5  # seconds between empty polls
    with closing(scan.stream_sync()) as plans:
        for plan in plans:
            for batch in builder.new_read().read(plan.splits()):
                print(batch)
```

For manual checkpoints, call `plan()` once per poll and
`notify_checkpoint_complete(scan.checkpoint())` after processing.
Assigning `scan.next_snapshot_id` is equivalent to calling `restore()`
with that snapshot ID. Restoring or closing a scan discards pending progress.

### Split parallelism

By default, `read()`, `read_arrow()` and `read_row_ids()` use one worker.
Eligible Data Evolution BLOB batch reads without `LIMIT` can run in parallel
when a filter is set or every split has a row selection. These use up to
64 workers for descriptors or 32 for budgeted payloads and BLOB view lookups.
Set `parallelism` to override the worker count and `ordered=True` to preserve
split order.

Known-size BLOBs share `read.blob.output.max-buffered-bytes` (512 MiB per
available core, up to 4 GiB). Oversized groups run alone. Setting the budget
explicitly also isolates groups with only unknown sizes. The budget excludes
descriptors, decoder memory and batches held by the caller.

### Cache BLOB locations for repeated sampling

For an unfiltered, row-tracked Data Evolution read, project one managed BLOB
and any scalar columns. Use the same disjoint splits for the index and subsequent
position lookups. The cache keeps scalar values and a nullable BLOB location
with a dictionary-encoded file path, byte offset and length. It raises
`MemoryError` if the Arrow table exceeds `max_bytes`.

```python
from pypaimon_rust import RowIdReadIndex

builder = table.new_read_builder().with_projection(["id", "image"])
index = RowIdReadIndex(builder.new_scan().plan().splits())
cached = builder.new_read().preload_blob_descriptors(index, max_bytes=64 * 1024 * 1024)
refs = cached.take([2, 0, 2])["image"].to_pylist()
ranges = [(r["file"], r["offset"], r["length"]) for r in refs if r is not None]
payloads = iter(table.file_io().read_ranges(ranges))
images = [None if ref is None else bytes(next(payloads)) for ref in refs]
```

### Fetch BLOBs by descriptor

Both methods accept an optional positive `parallelism` to limit concurrent
storage requests independently of the byte budget.

Pass non-null serialized descriptors. `read_blobs()` returns all payloads in input
order. `stream_blobs()` returns a `BlobBatchReader` that yields batches as reads
finish, with the original input indices.

```python
from contextlib import closing

with closing(table.file_io().stream_blobs(descriptors)) as batches:
    for indices, images in batches:
        for i, image in zip(indices, images):
            process(i, image)
```

`max_buffered_bytes` defaults to 512 MiB for in-flight and queued payloads.
Oversized payloads run alone. Open-ended ranges share one size lookup per URI.
After `fork()`, create a new reader in the child process.

For an Arrow binary column, pass it directly to `table.file_io().read_blobs(column)`.
Tagged BLOB and video-frame descriptors are fetched from storage. Inline bytes
and nulls are returned unchanged. Pass a list of arrays to coalesce reads across
columns and receive one flat list in column order.

Use `data.blob_locations(column)` for scheduling by file and offset. Inline bytes
and nulls have no location. For a known descriptor column, including legacy v0/v1
descriptors without headers, use `data.deserialize_blob_descriptors(column)`.
Both return Arrow structs with a dictionary-encoded file, offset and length that
`FileIO.read_blobs()` can consume directly.

### Scan statistics

Every scan collects lightweight counters during ordinary metadata planning:

```python
plan = table.new_read_builder().new_scan().plan()
scan_stats = plan.stats()
print(scan_stats.manifest_entries_read, scan_stats.final_files)
planning_counters = scan_stats.to_dict()
split_summary = plan.summary().to_dict()
```

Both dictionaries are independent copies. The summary describes the selected
splits and is computed on demand without creating Python split objects.
Its level histogram uses integer keys. Unknown row counts remain `None`.

Collection retains early manifest/sidecar pruning and LIMIT stopping. Counters
record the work performed; skipped entries are not decoded to reconstruct totals.
Combined incremental scans expose
the same API for their selected Delta or Changelog window. Snapshot metadata is
available from `plan.snapshot_id()`.

`plan.splits()` returns a fresh list. A slice such as `plan[:2]` returns another
plan. Slices, `plan.split_by_size(n)` tasks and row-ID selections retain the
original snapshot and scan counters, including manifest entries read. Output
split, file and byte totals reflect each selection, including empty selections.

### Data Evolution snapshot differences

`builder.new_incremental_scan(1, 5, "diff").plan()` selects rows inserted or
changed between snapshots 1 and 5 that are still visible at snapshot 5.
The equivalent read options are `incremental-between=1,5` and
`incremental-between-scan-mode=diff`. Planning compares all data columns in
changed file groups by row ID before applying the requested projection, filter
or limit. This can read data during planning. Deleted rows and updates reverted
by the end snapshot are omitted. The returned splits carry the selected row
ranges and can be serialized like ordinary indexed splits.

### Captured row-ID routing

`RowIdPlan` provides pure routing for distributed Data Evolution operations:

```python
from pypaimon_rust import RowIdPlan

routing = RowIdPlan(table.new_read_builder().new_scan().plan(all_files=True))
first_row_ids = routing.route(row_ids)  # row_ids is an Arrow Int64Array
delete_groups = routing.route_by_bucket(row_ids)
selected = routing.select(row_ids)
```

Routing preserves input order and duplicates, and rejects null or foreign IDs.
Read/update groups use their anchor's first row ID. Delete groups share one
routing ID per partition and bucket so each worker can publish a complete
deletion-vector index. These IDs are local to the captured plan.

`select` retains complete normal and dedicated file groups, deletion metadata,
authorization and the captured snapshot, and adds sorted, deduplicated row ranges
for reading. It does not check row liveness or authorize file access; readers
and mutation workers retain those checks. The selected plan is only for reading.

Batch and stream updates accept integer Arrow arrays and chunked arrays through
`delete_by_row_id`, as well as integer iterables. Arrow chunks and slices are
imported directly. Nulls and values outside Int64 are rejected before writing.
Strings, booleans and floating-point IDs are rejected without conversion.

### Incremental row-ID updates

Import `UpdateRow` and `PositionalRow` from `pypaimon_rust`.
`update_row_columns` and `update_rows_columns` accept dictionaries or objects
that implement `PositionalRow.get_field(position)`. Projected rows supply
`row.fields` in input order. Rows without field metadata must have the same
length and order as the table schema. A selected field name must appear only
once in the row metadata. Grouped updates read the selected values before
advancing the iterator, so a cursor can reuse its row object.

Pass live BLOBs directly in the selected fields. The binding calls
`new_input_stream()` only for rows with targets and releases the sources
after each update. URI descriptors use the configured `UriReaderFactory`.

### Shard column updates

The batch and stream update objects expose
`new_shard_updator(shard_num, total_shard_count, read_type=...)`. The optional
`read_type` is a Paimon ROW type encoded as JSON, preserving field IDs and nested
read metadata. It belongs to this shard operation and is independent of columns
configured by `with_update_type`. Omitting it reads all table fields; an empty
ROW reads zero columns with row counts preserved. Core captures one snapshot and
balances complete Data Evolution file groups by row ID. The returned
`arrow_reader()` yields projected batches; `update_by_arrow_batch()` receives
replacement columns in that reader's visible row order, including when deletion
vectors remove physical rows. Input batch boundaries may differ from read batches.

To reuse a coordinator's captured plan, configure `with_plan` before creating
the updater. Core balances only those supplied groups and keeps their snapshot;
it reauthorizes the worker without scanning data manifests. If the coordinator
has already assigned complete file groups to this worker, use `(0, 1)`.
Use `routing.group_plan(start, end)` to assign complete groups in row-ID
order. Send the resulting plan to the worker directly. The group range includes
`start` and excludes `end`.

```python
worker_plan = routing.group_plan(start, end)
update = table.new_batch_write_builder().new_update().with_update_type(["result"])
shard = update.with_plan(worker_plan).new_shard_updator(0, 1)
```

When exchanging pickled splits, upgrade workers before the coordinator.
New workers can read the old `pypaimon_rust.datafusion` class names. Older
workers cannot resolve the new `pypaimon_rust` class names.

Keep every group's normal and partial-column files and deletion metadata.
Selected row ranges, scores and incremental/streaming splits are not mutation
plans. An empty worker plan stays empty even after new data is appended.

Finish the reader and supply exactly the same number of rows before calling
`prepare_commit()`. Core buffers one file group, reuses the normal partial-column
writer and returns messages with the captured snapshot's conflict check. Repeated
preparation reuses those messages. `close()` preserves prepared files; commit the
messages with the matching builder's committer.

### Keyed upserts

`builder.new_update().upsert_by_key(data, keys)` accepts an Arrow table, one
record batch, one dictionary or an iterable of batches or dictionaries. The
last input row for a key wins across batches. The binding converts dictionary
iterators in groups of 4096 rows, including rows with BLOB fields. Core receives
batches incrementally and periodically discards superseded rows. The binding
releases the corresponding live BLOB references at the same time. Memory still
grows with the number of distinct keys.
Omit the update projection to update all columns. An explicit empty projection
and invalid key names are rejected before opening the input iterator.
Use `builder.new_update(update_cols=["v"])` to derive a projected updater
without changing subsequent operations. Both `write_row` and `upsert_by_key`
accept dictionaries and positional rows with `get_field(index)`. A projected
row supplies `fields` with column names. A full-width row can supply its length
and use table order.

A live BLOB supplies `new_input_stream()`. For row inputs with BLOB columns,
the binding validates all match and partition keys before converting payloads.
Only winning rows consume BLOB iterators or open streams. Optional `blob_source`
metadata can expose literal bytes or a portable URI descriptor with `uri`,
`offset` and `length`. Inline descriptor and view columns retain their references.
Arrow batches continue to use their existing input path.

For distributed postpone writes, `new_bucket_planner()` transfers the
builder's writer metadata directly to the Rust planner. The coordinator
uses `statistics_schema()` to stream worker statistics to `plan()`.

### MERGE operations

`MergePlan.normalize_on` preserves the order of key names and mappings.
Pass `on_pairs=[("source_id", "id")]` to the matched batch executor when
the join coalesces a source key with its target. The executor resolves aliases
once and reuses the target Arrow arrays when evaluating each batch.

Assignment maps accept source references such as `"s.price"`, target references
such as `"t.price"`, and literals alongside typed `MergeAssignment` objects.
Use `MergeAssignment.literal("s.price")` to store the string itself. INSERT
assignments can only reference source columns.

`MergePlan.prepare_clauses` accepts ordered pairs of a condition and a SET
mapping or `"*"`. A missing matched spec denotes DELETE. It expands wildcards,
skips identity assignments without dropping their conditions, fills missing
INSERT keys from the join mapping and returns the typed actions and required
source columns. Use the same actions with `merge_into` or `MergePlan.for_join`.

For distributed execution, `actions = MergePlan.resolve(table, on,
when_matched=matched, when_not_matched=inserts)` validates the target and resolves
clauses before reading source rows. Call `actions.plan(source_columns)` to
validate the source and compute projections. For a Paimon source, pass
`source_read=source.new_read_builder()` to `resolve`. When `actions.self_merge`
is true, call `actions.plan()` and reuse the target scan. Otherwise keep the
source scan and pass its columns to `actions.plan(source_columns)`.

For a self-merge with updates, send `plan.self_merge_execution` to the worker
and call it on batches read from `plan.updates.target_columns`. It returns
updates and deleted row IDs. For a delete-only self-merge, run the same
operator on `plan.deletes.target_columns` to get a table of row IDs.
Pass `read_columns` to `resolve` to restrict callback inputs. The planner
preserves the requested order and appends `_ROW_ID`. Without this restriction,
callbacks see the sorted, qualified columns.

Here `copy_price` sees only `price` and `_ROW_ID`. The scan also reads
`active` for the condition.

```python
from pypaimon_rust import MergeAssignment, MergePlan

def copy_price(rows):
    return rows["price"]

actions = MergePlan.resolve(
    table, ["_ROW_ID"], source_read=table.new_read_builder(),
    when_matched=[("t.active", {"last_price": MergeAssignment.function(copy_price)})],
    read_columns=["price"],
)
plan = actions.plan()
worker = plan.self_merge_execution
# scan_batch contains the unqualified fields in plan.updates.target_columns.
updates, deleted_ids = worker(scan_batch)
```

For local execution, call `update.merge_from(source, on=keys,
when_matched=matched, when_not_matched=inserts)` with the same clause pairs.
The SDK obtains the schemas from the target and any source read builder.
Only an exact `_ROW_ID` join on unrestricted reads of the same table location
and branch can reuse the target scan. Pinned and incremental reads keep their
own source scan.
Matched callbacks see the target key type under both join aliases.
For streams, pass the checkpoint identifier to the committer.

Batch and stream update objects expose `merge_into` to prepare data-evolution
updates, deletion vectors and inserts without publishing a snapshot. Rust core
owns matching, ordered action selection and file staging. SQL conditions are
compiled by the Rust DataFusion adapter. PyPaimon's existing `WhenMatched` and
`WhenNotMatched` APIs normalize into these core clauses; no Python join runs on
the native path.

Source NULL keys do not match target NULL keys. Multiple source matches are
rejected before action conditions, except for a sole unconditional DELETE.
Self-merge uses the target's pinned row IDs. A later action failure retains files already prepared by earlier actions, even
when the operation cannot return their messages. Returned messages may only be
explicitly aborted by a caller that knows publication has been abandoned.

The source may also be a native `Table`. Core resolves its branch and snapshot
selectors once, projects the source keys and referenced columns, and reads the
logical rows through the ordinary reader, including primary-key merge engines.
The source does not require data evolution or row tracking. Arrow batches keep
their chunk boundaries; matching gathers only the contributing source chunks.

Numeric `incremental-between-timestamp` options select `(start, end]` in core,
including for table-source MERGE. AUTO reads APPEND deltas without a changelog
producer and physical changelogs otherwise; OVERWRITE snapshots are skipped.
Equal bounds return an empty plan. Window plans and all their splits identify
the ending snapshot, including when no selected files remain. The existing
`new_scan()` honors these options; no new Python API is required.

### Custom Blob URI sources

Batch and stream writers can be transferred between Python threads. Operations
remain exclusive: calling another writer method while a write, prepare, or close
is running raises `RuntimeError`. Call `close()` in a `finally` block to discard
unprepared output and release source streams. Callback reference cycles are also
visible to Python's garbage collector when collection runs on another thread.

Before the first Arrow write, call
`writer.with_blob_uri_reader_factory(factory)` to copy referenced Blob payloads
from custom sources. The factory provides `create(uri)`, returning a reader with
`new_input_stream(uri)`. Streams provide bounded `read(size)`, `close()`, and
optionally `seek(offset)`; an empty read means EOF. Return the same reader object
when sources share reader identity so consecutive reference windows can reuse an
open stream. Pass `None` to restore the default URI reader before writing.

Rust handles descriptor ranges, successful short reads, stream reuse, reopening
and closure for scalar, array and map Blob writes, including managed primary-key
Blob packs. Exceptions raised by Python source callbacks are propagated to the
caller. The Python layer does not copy payloads or cache source streams.

### Packed video frame writes

Append-only tables with `data-evolution.enabled=true` can store scalar BLOB
columns as packed videos by setting `video-frame-field` to their comma-separated
names. Supply serialized `VideoFrameDescriptor` values in Arrow binary columns;
the batch and stream table writers route these columns to `.video` files and
commit them alongside normal columns. Reads return lazy frame descriptors.
Raw video bytes and ordinary BlobDescriptors are rejected for these columns.
Video-column updates, video compaction, and BlobConsumer callbacks are unsupported.

For PyPaimon format-writer adapters, the low-level API owns a Python binary
output stream and accepts the same descriptor bytes as PyPaimon:

```python
from pypaimon_rust.data import VideoFormatWriter, VideoFrameDescriptor

output = open("packed.video", "wb")
writer = VideoFormatWriter(output)
try:
    frames = [VideoFrameDescriptor("file:///data/source.mp4", 0, -1, i).serialize()
              for i in range(100)]
    writer.write_frames(frames)  # PyPaimon VideoFrameDescriptor.serialize() also works
    file_size = writer.close()  # writes indexes and closes output; safe to repeat
except BaseException:
    writer.abort()
    raise
```

The copy buffer uses the same default as `blob.copy-buffer-size`. Pass
`copy_buffer_size` in bytes to override it.

`write_arrow(batch)` accepts one `large_binary` column of descriptors and NULLs.
The same video URI/range is copied once per output file, and consecutive frame
ordinals share one run. `num_bytes()` reports payload bytes before close and total
file bytes after close. Packing does not require the optional video decoding
dependencies.

Pass `uri_reader_factory=file_io.uri_reader_factory` to use PyPaimon's source
readers; the factory/stream protocol is described above. Without a custom
factory, the low-level API resolves local files and HTTP sources. Each distinct
physical video is copied with bounded reads and its source stream is closed.
The output stream must provide `write(bytes)` and `close()`; `flush()` is optional.
Write and close errors preserve the original Python exception and close the output
stream. `abort()` closes without writing a footer. The caller removes incomplete
destinations and owns table metadata and commit handling for this low-level API.

### Native commit from serialized messages

The Python binding follows Java's batch/stream builder structure. Use
`table.new_batch_write_builder()` for batch writes and
`table.new_stream_write_builder().with_commit_user("ingest-job")` for streaming.
Both create writers and committers with the same commit identity.
`builder.commit_user()` returns that identity. The `commit.user-prefix` option
applies to generated identities. Explicit identities are used as supplied.

```python
from pypaimon_rust import CommitMessage

builder = table.new_stream_write_builder().with_commit_user("ingest-job")
committer = builder.new_commit()
messages = [
    CommitMessage.deserialize(body, version=14)
    for body in serialized_messages
]
committer.commit(42, messages)

# After an uncertain result, restore the same user and retry checkpoint groups.
restored = table.new_stream_write_builder().with_commit_user("ingest-job").new_commit()
committed_groups = restored.filter_and_commit({42: messages})
```

Stream identifiers increase monotonically per commit user. `filter_and_commit`
sorts them and returns the number of groups committed after filtering. Empty
stream checkpoints create snapshots recording their identifiers. Batch
`commit(messages)` uses Java's batch identifier and permits one attempt per
committer. Batch empty commits follow `snapshot.ignore-empty-commit` (default
true). `truncate_table()` shares the batch commit guard; `truncate_partitions`
accepts a nonempty list of partition specs as in Java.

For fixed-bucket writes to a primary-key table with `bucket=-2`, use the
specialized builder. Routing, merge functions, sequence initialization and
failure cleanup all run in the core writer:

```python
import pyarrow as pa

plan = pa.record_batch(
    [pa.array(["2026-10-01", "2026-10-02"]), pa.array([3, 5], type=pa.int32())],
    names=["dt", "total_buckets"],
)
builder = table.new_postpone_fixed_bucket_write_builder().with_bucket_plan(plan)
writer = builder.new_write()
try:
    writer.write_arrow(batch)
    messages = writer.prepare_commit()
finally:
    writer.close()
builder.new_commit().commit(messages)
```

Use `builder.new_write(bucket_plan=plan)` to override the plan for one worker.
Other writers and metadata requests on the same builder keep its original plan.
The plan contains partition columns in table order and an `int32` count.
Every input partition must be present. Workers may share a plan, but all rows
for a partition and bucket must have a single writer owner. Both duplicate
owners in a commit and stale overlapping writers are rejected. Pending files
(`bucket=-2`) can coexist with real buckets; they remain pending until assigned.

Without an explicit plan, `postpone.default-bucket-num` can provide an exact count
for new partitions. Otherwise core buffers unknown partitions until preparation
and infers their counts from this writer's input: the target row count takes
precedence over estimated BinaryRow bytes. Counts round up to a power of two,
then cap at the configured maximum parallelism. Append reuses existing layouts
from the same snapshot used to initialize sequence numbers and writes known
partitions directly. Overwrite plans replaced partitions from the new input.
Distributed writers should share one resolved plan. This does not implement
Spark's temporary-file measurement, automatic rescaling or compaction.
Deletion-vector tables are rejected by this writer.
A failed write cannot be prepared, and close deletes only unprepared output.

Engines can compute buckets before creating writers. `BucketRouter` uses the
table schema's bucket keys and Java hashing rules, and returns an Arrow `int32`
array in input order. It accepts reordered columns and ignores unused payload
fields. It performs no catalog access or file writes:

```python
from pypaimon_rust import BucketRouter

buckets = BucketRouter(table.schema()).route(batch)  # Fixed-bucket table
```

For POSTPONE inputs, resolve the known layouts through the write builder, then
collect statistics across the complete distributed input before inferring new
counts. The planner retains no input batches:

```python
builder = table.new_postpone_fixed_bucket_write_builder()
planner = builder.new_bucket_planner()
statistics = planner.input_statistics(batch)
plan = planner.plan(statistics)
buckets = BucketRouter(table.schema()).with_bucket_plan(plan).route(batch)
```

Each worker may call `input_statistics` independently. Concatenate its results
before calling `plan`; duplicate partition rows are summed before inference.
Statistics contain partition columns followed by `row_count: int64` and
`data_size: int64`. These columns are interpreted by position, so partition names
may coincide with statistics names. Existing layouts remain unchanged. The
shared result can configure every worker with `with_bucket_plan(plan)`.

For HASH_DYNAMIC primary-key inputs (`bucket=-1`), route rows to assigners
before allocating buckets:

```python
from pypaimon_rust import DynamicBucketAssigner, DynamicBucketAssignerRouter

routing = DynamicBucketAssignerRouter(table.schema(), num_channels=4, num_assigners=4).route(batch)
# Group rows and key_hash by routing's assigner column, then on that worker:
assigner = DynamicBucketAssigner(table, num_channels=4, num_assigners=4, assign_id=worker_id,
                                restore_snapshot_id=base_snapshot_id)
buckets = assigner.assign(worker_batch, worker_key_hashes)
```

The assigner captures the latest write snapshot when none is supplied; zero
selects an empty base. `overwrite=True` starts with empty assignments. Every worker
must use the same baseline, available as `assigner.restore_snapshot_id`.
Configure the eventual file writers with that restore snapshot and the same
overwrite mode.
Assignment reads HASH indexes without creating files. Regroup its output by
partition and bucket before writing, so one writer publishes the complete
HASH index for each bucket. Key hashes can be omitted for Core to compute
them; when supplied, the batch only needs partition columns. Existing keys
retain their original buckets even when assigner parallelism changes.

Configure overwrite on the batch builder:

```python
builder = table.new_batch_write_builder().with_overwrite()
writer = builder.new_write()
writer.write_arrow(batch)
builder.new_commit().commit(writer.prepare_commit())
```

This configures both writer and committer. For partitioned tables,
`dynamic-partition-overwrite=true` (the default) replaces touched partitions,
including when a static spec was supplied; empty input deletes nothing.
With that option false, `with_overwrite(spec)` replaces matching partitions and
`with_overwrite()` replaces all. Unpartitioned empty overwrite truncates the
whole table. Explicit `with_overwrite(None)` restores append. Partition values
use schema-compatible Python values; `None` or the default partition name means
null. Batch writers permit one `prepare_commit()` call; reusable stream writers
use `prepare_commit(wait_compaction, commit_identifier)`.

`CommitMessage.written_files()` returns the file name, row count and size of
each new data file. `new_files_row_count()` totals the rows in ordinary data
files, excluding separate BLOB, video and vector files for the same rows.
`added_index_count()` and `deleted_index_count()` count
the index changes in the data increment. These operations avoid copying full
file metadata for connector summaries.

Prepared file-store messages expose `partition_fields()` for the binary partition
row and `bucket_path()` for the data directory. File increments and commit
callbacks include the primary-key fields used to decode file bounds. Pickling a
prepared message preserves these types, path rules, table identity and overwrite
mode without retaining the table or catalog. Format Table messages also retain
the staging user's identity.

The Java v14 body has no version header, table identity, field types, commit user
or overwrite mode. `CommitMessage.deserialize(body, version=14)` decodes it
without a table or builder. Submit decoded messages to their originating table.
Commit identity and overwrite mode come from the configured committer.
Only v14 is supported. `abort(messages)` deletes newly written files for an
explicitly abandoned write, matching Java. Call it only for messages known to be
uncommitted that will never be submitted. A commit exception does not prove failure:
publication may have succeeded before the response failed. Internal error paths
preserve submitted files instead of calling `abort`. Preparation failures can clean
outputs that have not been handed off to the caller.
Compact increments remain
unsupported by the Rust committer and are rejected.

### Reusing a catalog from a Python client

Keep a `PaimonCatalog` for the lifetime of a client. Tables obtained from it
share the catalog's FileIO caches. Each lookup can still see a new schema or
snapshot. `table.schema_json()` returns the resolved Java TableSchema including
field IDs and schema version. `table.uuid()` returns the catalog registration
UUID, including for REST external tables. For filesystem tables it joins the
full table name and the earliest schema file's modification time in milliseconds
with a dot, matching Java `AbstractFileStoreTable.uuid()`.

Use `catalog.options()` to obtain the effective settings, including defaults and
overrides returned by a REST server. A worker that unpickles the catalog reuses
these settings without a second configuration request. The settings can contain
credentials. Keep them out of logs.

Use `catalog.list_partitions_paged(identifier)` for partition metadata, including
the bucket count and last file creation time. A filesystem catalog returns one
page from manifests. A REST catalog falls back to manifests on HTTP 501 unless
the catalog manages the table's partitions.

Use `table.new_system_read("partitions").with_snapshot(snapshot).read()` for
partition statistics at a specific snapshot. This system table includes
level-zero files and renders partition names for display. Use the catalog
for structured partition specs, or `split.partition()` on `scan.plan().splits()`
for the partitions selected by a read.

A REST catalog returns a table from a single lookup by name or ID. The
resolved schema includes the registration path, audit fields and any branch
name. Use `table.uuid()` and `table.is_external()` for registration identity
and storage ownership. Iceberg and Lance tables expose their metadata but
require their own engine for reads and writes.

```python
import pickle

table = catalog.get_table(("db", "events"))  # or catalog.get_table_by_id(table_id)
payload = pickle.dumps(table.copy({"read.batch-size": "256"}))

# On the worker
restored = pickle.loads(payload)
```

Pickling a table captures its resolved schema, location, identity, branch and
read options. Tables serialized together share their catalog in the worker.
The worker opens new clients and FileIO without fetching the table or the
catalog configuration again. A valid data token can be reused until refresh.
Treat pickles as sensitive because they can contain credentials. Only load
pickles from trusted sources.

Use the same resolved table for reads, writes and commits. OSS write builders
reuse the table's storage backend and credentials, including Jindo and OSS C++.
Install a write-capable JindoSDK or the ABI v3 C++ bridge on each worker that
uses it. Set `fs.oss.impl=legacy` to select OpenDAL's built-in OSS service.

`catalog.table_from_resolved_schema(identifier, location, schema_json, branch=None)`
restores a captured schema. Filesystem catalogs reuse their FileIO directly.
REST and Hive catalogs load the source table, verify its location and resolve
the requested branch before applying the schema.

Catalog DDL, pagination, partitions, snapshots, permissions, policies,
functions and persistent SQL views delegate to core. See the
[Python type definitions](python/pypaimon_rust/__init__.pyi) for signatures
and the JSON parameters of the Java REST objects.

On REST and JDBC catalogs, `alter_view` accepts an ordered JSON array of Java
`ViewChange` actions. Set `comment` to `None` to clear it. Use `rename_view` to
rename a view or move it to another database.

```python
import json

catalog.alter_view("db.active_ids", json.dumps([
    {"action": "updateComment", "comment": "Active users"},
    {"action": "addDialect", "dialect": "spark", "query": "SELECT id FROM users WHERE active"},
]))
catalog.rename_view("db.active_ids", "db.active_users")
```

### Tables resolved outside the Rust catalog

`Table.from_resolved_schema(location, schema_json, *, database="default",
table="table", branch=None, options=None)` accepts a Java-format TableSchema
JSON document. It preserves the supplied fields, field IDs and complete table
options, including removed options, without reloading a catalog schema.
`options` configures FileIO. Both filesystem constructors infer the branch from
a `$branch_<name>` suffix and default to `main` for an unqualified name.
An explicit `branch` selects the snapshot, schema and tag namespace and must
match any suffix.

Use `new_read_builder()` without extra options to keep that resolved schema.
Snapshot selectors in the schema's options still select the requested snapshot.
Passing options to `new_read_builder(options)` instead uses the normal schema
and snapshot time-travel resolution.

For names containing dots, use `catalog.get_table(("namespace.database", "table.with.dots"))`
to preserve the database and table components. Both string and tuple identifiers
support `$branch_<name>` on the table component and reject system-table suffixes.

For REST tables, first use `PaimonCatalog.get_table()`, then
`table.copy_with_resolved_schema(schema_json, branch=None)`. This replaces the
complete fields/options while retaining the table location, identity, FileIO
provider and REST environment. The optional branch selects its metadata namespace
without reading a branch schema file. Omit it to retain the original branch.
Cached time-travel resolution is discarded so the supplied options select the
snapshot, with the externally resolved fields preserved.

Both catalogs expose `create_branch(identifier, branch, from_tag=None)`,
`drop_branch(identifier, branch)`, `fast_forward(identifier, branch)` and
`list_branches(identifier)`. Creation without a tag creates an empty branch.
Filesystem fast-forward copies the source branch's schemas, snapshots and tags
into the identifier's current branch. When histories diverge it replaces the
target history from the source's earliest snapshot onward. Run it without
concurrent writes to the target. REST catalogs delegate to the server and do
not support branch rename.

REST authentication also supports explicit `dlf.signing-algorithm=openapi-v4`.
Rust core signs ACS4-HMAC-SHA256 requests with the same canonical request,
credential scope and action headers as Java. GET requests retry HTTP 429/503 up
to five times and honor Retry-After; branch mutations are sent once and ignore
successful response payloads.

Branch operation failures raise
`CatalogError`, a `ValueError` subclass with `code`, `resource_type`,
`resource_name` and `message` attributes. `code=0` identifies transport or
response-decoding failures without an HTTP error status. Malformed identifiers
remain `ValueError`, unsupported catalogs raise `NotImplementedError`, and
inherited Native state still raises `ForkSafetyError`.

Catalog-managed REST tables load the latest snapshot through the catalog,
including empty results and branch-scoped requests. Permission and service
failures (including HTTP 501) propagate to the caller. The FileIO provider
refreshes catalog credentials after schema replacement. REST-registered external
Paimon tables use table storage for snapshots, branches and tags.

`Table.from_rest_response(response_json, database=..., table=..., rest_options=...)`
reuses the matching REST table response and merged catalog options, skipping
config/get-table requests while preserving snapshot ownership and token refresh.
Use `copy_with_resolved_schema` to apply branch or dynamic options.

## Setup

Install [uv](https://docs.astral.sh/uv/getting-started/installation/):

```shell
pip install uv
```

Set up the development environment:

```shell
make install
```

## Build

```shell
make build
```

## Test

Python integration tests automatically extract the committed golden warehouse
into a temporary directory. Set `PAIMON_TEST_WAREHOUSE` to use an existing
warehouse instead. Spark and Docker are not required.

```shell
cd bindings/python
```

```shell
make test
```
