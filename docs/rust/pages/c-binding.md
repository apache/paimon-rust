---
title: "C Integration"
description: "Use the Paimon C API and exchange Arrow data with Rust."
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

# C Integration

The C integration exposes Apache Paimon Rust through a C ABI. It provides
catalog and table access, scan planning, predicate push-down, streaming reads,
writes and commits, and vector search. Record batches cross the ABI through the
[Arrow C Data Interface](https://arrow.apache.org/docs/format/CDataInterface.html).

The C binding is currently built from source. The repository does not check in
a generated header or publish pre-built C packages.

## Prerequisites

- A Rust toolchain supported by this repository
- A C11-compatible compiler
- [`cbindgen`](https://github.com/mozilla/cbindgen) for generating the C header
- An Arrow implementation if the application reads or writes record batches

Install `cbindgen` when it is not already available:

```bash
cargo install cbindgen --locked
```

## Building the Library and Header

Run the following commands from the repository root:

```bash
cargo build --release -p paimon-c
cbindgen bindings/c --lang c --output target/release/paimon.h
```

The build produces a dynamic library and a static library under
`target/release/`. Dynamic library names are platform-specific:

| Platform | Dynamic library |
|----------|-----------------|
| Linux | `libpaimon_c.so` |
| macOS | `libpaimon_c.dylib` |
| Windows | `paimon_c.dll` |

Link the generated header and library into an application:

```bash
cc -std=c11 example.c \
  -Itarget/release \
  -Ltarget/release \
  -lpaimon_c \
  -o example
```

Make the dynamic library visible when running the executable. For example:

```bash
# Linux
LD_LIBRARY_PATH=target/release ./example /path/to/warehouse

# macOS
DYLD_LIBRARY_PATH=target/release ./example /path/to/warehouse
```

## Structured Projections

`paimon_read_builder_with_read_type_json` accepts a JSON array of Paimon
DataFields for nested projections. Each field retains its schema ID and selected
recursive type, for example:

```json
[{"id":1,"name":"payload","type":{"type":"ROW","fields":[{"id":2,"name":"selected","type":"INT"}]}}]
```

Use the IDs from the resolved table schema. This selects `payload.selected`
without requesting the other fields of `payload`; ARRAY elements and MAP values
can likewise carry projected ROW types. It uses the core `with_read_type`
contract, including schema-evolution and format-specific validation. It changes
the read type, not the table's stored schema.

The JSON is copied during the call. The last successful call to this API or
`paimon_read_builder_with_projection` selects the projection; JSON decoding errors
leave the previous selection intact. `[]` selects zero columns while retaining
row counts, and a null pointer clears the projection. Case sensitivity applies
to name projections; an explicit read type keeps its supplied field identities.

`VARIANT` uses the binary `value` and `metadata` children of the Paimon Arrow
struct. Its validity bitmap distinguishes SQL NULL from an encoded variant null
in both table reads and materialized vector results.

Use `paimon_plan_from_split_bytes` with a Java DataSplit body, an IndexedSplit
body, or a SplitSerializer v1 frame. To read a split's scores, call
`paimon_read_builder_with_index_score(builder, "similarity")` and select one
indexed split in `paimon_table_read_to_arrow`. The reader appends a nullable
Float32 column with that name to the projected table fields. An unscored split
produces nulls. Passing a null name clears the score request. A projected table
column and the score must have distinct output names. Tracked reads preserve the
scores of surviving rows after filtering. File-position reads apply deletion
vectors and require a predicate-free builder.

## Opening and Scanning a Table

The following program opens `default.my_table` from a filesystem catalog and
plans its data splits. Result structs contain either the requested handle or a
non-null error.

```c
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

#include "paimon.h"

#define CHECK_RESULT(result)                                                \
    do {                                                                    \
        if ((result).error != NULL) {                                       \
            fprintf(stderr, "Paimon error %d: %.*s\n",                     \
                    (result).error->code,                                   \
                    (int)(result).error->message.len,                       \
                    (const char *)(result).error->message.data);            \
            paimon_error_free((result).error);                              \
            goto cleanup;                                                   \
        }                                                                   \
    } while (0)

int main(int argc, char **argv) {
    int status = EXIT_FAILURE;
    paimon_catalog *catalog = NULL;
    paimon_identifier *identifier = NULL;
    paimon_table *table = NULL;
    paimon_read_builder *read_builder = NULL;
    paimon_table_scan *scan = NULL;
    paimon_plan *plan = NULL;

    if (argc != 2) {
        fprintf(stderr, "usage: %s WAREHOUSE\n", argv[0]);
        return EXIT_FAILURE;
    }

    paimon_option options[] = {
        {.key = "warehouse", .value = argv[1]},
    };
    paimon_result_catalog_new catalog_result =
        paimon_catalog_create(options, 1);
    CHECK_RESULT(catalog_result);
    catalog = catalog_result.catalog;

    paimon_result_identifier_new identifier_result =
        paimon_identifier_new("default", "my_table");
    CHECK_RESULT(identifier_result);
    identifier = identifier_result.identifier;

    paimon_result_get_table table_result =
        paimon_catalog_get_table(catalog, identifier);
    CHECK_RESULT(table_result);
    table = table_result.table;

    paimon_result_read_builder builder_result =
        paimon_table_new_read_builder(table);
    CHECK_RESULT(builder_result);
    read_builder = builder_result.read_builder;

    paimon_result_table_scan scan_result =
        paimon_read_builder_new_scan(read_builder);
    CHECK_RESULT(scan_result);
    scan = scan_result.scan;

    paimon_result_plan plan_result = paimon_table_scan_plan(scan);
    CHECK_RESULT(plan_result);
    plan = plan_result.plan;

    printf("planned splits: %zu\n", paimon_plan_num_splits(plan));
    status = EXIT_SUCCESS;

cleanup:
    paimon_plan_free(plan);
    paimon_table_scan_free(scan);
    paimon_read_builder_free(read_builder);
    paimon_table_free(table);
    paimon_identifier_free(identifier);
    paimon_catalog_free(catalog);
    return status;
}
```

Catalog options are the same options accepted by the Rust catalog factory. For
example, a REST catalog can be created with:

```c
paimon_option options[] = {
    {.key = "metastore", .value = "rest"},
    {.key = "uri", .value = "http://localhost:8080"},
    {.key = "warehouse", .value = "my_warehouse"},
};

paimon_result_catalog_new result = paimon_catalog_create(options, 3);
```

### Time Travel

Create a read builder with scan options through
`paimon_table_new_read_builder_with_options`. At most one time-travel selector
may be set. A selector that does not resolve to a snapshot is an error; it never
silently falls back to the latest snapshot.

Supported selectors:

- `scan.snapshot-id`
- `scan.tag-name`
- `scan.timestamp-millis`
- `scan.timestamp`
- `scan.watermark`
- `scan.version`

```c
paimon_option travel[] = {
    {.key = "scan.snapshot-id", .value = "1"},
};
paimon_result_read_builder builder_result =
    paimon_table_new_read_builder_with_options(table, travel, 1);
CHECK_RESULT(builder_result);
read_builder = builder_result.read_builder;
```

`paimon_table_new_read_builder(table)` is equivalent to calling the options
variant with an empty option list.

### Tag Management

Catalog tags pin table snapshots:

```c
/* Tag the latest snapshot. Pass a non-null i64* to pin an explicit snapshot. */
paimon_error *error =
    paimon_catalog_create_tag(catalog, identifier, "release-1.0", NULL, false);
if (error != NULL) {
    /* handle error */
    paimon_error_free(error);
}

paimon_result_get_tag tag_result =
    paimon_catalog_get_tag(catalog, identifier, "release-1.0");
if (tag_result.error != NULL) {
    /* handle error */
    paimon_error_free(tag_result.error);
} else {
    /* tag_result.tag holds JSON bytes owned by the caller */
    paimon_bytes_free(tag_result.tag);
}

error = paimon_catalog_delete_tag(catalog, identifier, "release-1.0");
if (error != NULL) {
    paimon_error_free(error);
}
```

`ignore_if_exists` on create ignores a duplicate tag name. Delete does not
ignore a missing tag. The C binding does not expose tag listing; read a known
tag with `paimon_catalog_get_tag`, or use time travel with `scan.tag-name`.

`paimon_catalog_create_tag` keeps the no-retention path by calling
`paimon_catalog_create_tag_with_retention` with a null `time_retained`. Pass a
duration such as `"1d"` or `"12h"` to persist retention on the tag file; this
does not expire or delete tags automatically:

```c
/* Optional retention. NULL time_retained omits retention metadata. */
error = paimon_catalog_create_tag_with_retention(
    catalog, identifier, "release-retained", NULL, "1d", false);
if (error != NULL) {
    paimon_error_free(error);
}
```

`paimon_catalog_get_tag` JSON may include `tagTimeRetained` as an ISO-8601
duration (for example `"1d"` becomes `"PT24H"`).

## Caller-managed File Cache

Native engines can create a reusable `paimon_file_io` and connect Paimon reads
to their own block-cache framework. The callback table is versioned so future
extensions do not change an existing C ABI:

```c
paimon_file_cache_callbacks_v1 cache = {
    .context = engine_cache,
    .get = engine_cache_get,
    .put = engine_cache_put,
    .invalidate_path = engine_cache_invalidate_path,
    .invalidate_prefix = engine_cache_invalidate_prefix,
    .destroy = engine_cache_release,
};

paimon_result_file_io_new io_result =
    paimon_file_io_create_with_cache_v1(
        "s3://bucket/table",
        storage_options,
        storage_options_len,
        &cache,
        1024 * 1024,
        "meta,global-index");
CHECK_RESULT(io_result);

paimon_result_get_table table_result =
    paimon_table_from_schema_json_with_file_io(
        io_result.file_io,
        "s3://bucket/table",
        table_schema_json,
        "default",
        "orders",
        NULL);
CHECK_RESULT(table_result);

// The table retained a FileIO clone.
paimon_file_io_free(io_result.file_io);
```

`get` receives an output buffer with exactly `length` writable bytes. It returns
the number of bytes copied, `-1` for a miss, or any other negative value for a
fail-open error. A nonnegative value different from `length` is also treated as
a miss. `put` and invalidation failures are ignored so object storage remains
the source of truth.

Callbacks may execute concurrently on arbitrary blocking-worker threads and
must not throw or unwind across the C ABI. Callback cache keys use
`path_data + path_length` rather than null-terminated strings because canonical
storage keys may contain embedded NUL separators. Paths and buffers are borrowed
only for the duration of each call. After successful FileIO creation, Paimon
owns `context`; `destroy` runs exactly once after the FileIO handle and all
tables cloned from it have been freed.

## Reading Arrow Record Batches

Paimon uses a **scan-then-read** flow. A scan creates a plan, and a table read
consumes a range of that plan's splits through a streaming Arrow reader:

```c
paimon_result_new_read read_result =
    paimon_read_builder_new_read(read_builder);
CHECK_RESULT(read_result);
paimon_table_read *read = read_result.read;

size_t split_count = paimon_plan_num_splits(plan);
paimon_result_record_batch_reader reader_result =
    paimon_table_read_to_arrow(read, plan, 0, split_count);
CHECK_RESULT(reader_result);
paimon_record_batch_reader *reader = reader_result.reader;

for (;;) {
    paimon_result_next_batch next = paimon_record_batch_reader_next(reader);
    CHECK_RESULT(next);

    if (next.batch.array == NULL && next.batch.schema == NULL) {
        break; /* End of stream. */
    }

    /* Import next.batch.array and next.batch.schema with an Arrow C Data
       Interface consumer before freeing their container structs. */
    paimon_arrow_batch_free(next.batch);
}

paimon_record_batch_reader_free(reader);
paimon_table_read_free(read);
```

### Shared Reader Memory Budget

Create one resource context for reads that should share a reservation limit, then
attach it to each read builder before calling `paimon_read_builder_new_read`:

```c
paimon_result_resource_context budget_result =
    paimon_resource_context_create(64 * 1024 * 1024);
CHECK_RESULT(budget_result);
paimon_resource_context *budget = budget_result.context;

paimon_error *error = paimon_read_builder_with_resources(read_builder, budget);
if (error != NULL) {
    paimon_error_free(error);
    paimon_resource_context_free(budget);
    goto cleanup;
}

/* Create and consume readers from read_builder here. */

paimon_resource_metrics metrics;
error = paimon_resource_context_metrics(budget, &metrics);
if (error != NULL) {
    paimon_error_free(error);
    paimon_resource_context_free(budget);
    goto cleanup;
}
printf("current=%zu peak=%zu\n",
       metrics.reserved_memory_bytes,
       metrics.peak_reserved_memory_bytes);

paimon_resource_context_free(budget);
```

The builder clones the context, and each read stream retains its own clone.
The caller may free the context handle after attaching it to the builder; keep
the handle until after reading if metrics are needed. Reusing one context across
builders makes their reservations compete for the same limit.
`paimon_resource_context_create(0)` rejects nonempty reservations.
Admission failure is reported with
`ResourceExhausted` (error code `6`), often from
`paimon_record_batch_reader_next` when the stream actually reads data.

`reserved_memory_bytes` is the current outstanding reservation total;
`peak_reserved_memory_bytes` is the highest total reached by this context and
does not reset when streams end. After all streams using a context are freed,
the current total returns to zero. These counters track estimated reader
working memory, including projected Parquet row groups. They are not process
allocation or RSS measurements. Returned Arrow batches retained by the caller
are not charged to the reader context.

`paimon_table_read_to_arrow` accepts an `offset` and `length`, so separate
workers can process disjoint contiguous ranges of the same plan. The requested
range is clamped to the number of available splits.

:::note Arrow ownership
After importing a returned batch with the Arrow C Data Interface, call
`paimon_arrow_batch_free` to release the heap-allocated `ArrowArray` and
`ArrowSchema` container structs. When writing, the ownership direction is
reversed: `paimon_table_write_write_arrow_batch` consumes the exported
Arrow structures, so the caller must not release them again.
:::

### Host Memory Pool

Use `paimon_resource_context_create_with_pool` to charge existing reader or
writer reservations to a host budget. For example, each split reader can pass
an owned reference to the same query budget. Each context has its own metrics
and optional local limit. The host enforces the total across contexts.

The following helper takes one owned host reference. The host supplies the
three functions declared here.

```c
int32_t host_try_reserve(void *ref, uintptr_t bytes);
void host_release(void *ref, uintptr_t bytes);
void host_drop_ref(void *ref);

paimon_error *attach_host_pool(paimon_read_builder *builder, void *ref) {
    const paimon_memory_pool_callbacks_v1 callbacks = {
        .try_reserve = host_try_reserve,
        .release = host_release,
        .destroy = host_drop_ref,
    };
    paimon_result_resource_context result =
        paimon_resource_context_create_with_pool(0, &callbacks, ref);
    if (result.error != NULL) {
        host_drop_ref(ref);
        return result.error;
    }
    paimon_error *error = paimon_read_builder_with_resources(builder, result.context);
    paimon_resource_context_free(result.context);
    return error;
}
```

- With this constructor, zero skips the local limit. A positive limit is
  checked first, so a local refusal never calls the host.
- `try_reserve` must charge the requested bytes synchronously and return zero
  on success. A nonzero return must leave host usage unchanged. Paimon rolls
  back local admission and reports `ResourceExhausted` (code `6`). It never
  calls `release` for refused bytes. `release` must return the indicated number
  of bytes without failing. Releases can combine or split earlier charges.
- A null table or missing callback returns `InvalidInput` (code `4`). On any
  creation error the caller keeps `user_data` and no callback runs. Success
  copies the table and transfers ownership of `user_data`. It may be null if
  all callbacks accept it.
- Keep the callback code and host state valid through `destroy`. Paimon calls
  it once per successful construction after the last context clone and
  reservation are gone. Builders, readers and writers can outlive the C
  handle. Retaining an exported Arrow batch does not keep the pool alive.
- Calls may run concurrently on any thread, including Rust runtime threads.
  Callbacks must be thread-safe and must never unwind across the ABI, call
  back into a consumer or wait for it to free memory.

## Reading a System Table

Open a system table on an existing table handle using its suffix, such as
`snapshots`, `files` or `file_indexes`. The following function returns a reader
for the commit kind and row count of snapshot 1. The filter uses a column
that is absent from the output.

```c
paimon_result_record_batch_reader snapshot_summary(const paimon_table *table) {
    paimon_result_system_read opened =
        paimon_table_new_system_read(table, "snapshots", NULL);
    if (opened.error) {
        return (paimon_result_record_batch_reader){.error = opened.error};
    }

    const char *columns[] = {"commit_kind", "total_record_count", NULL};
    const char *filter =
        "{\"kind\":\"LEAF\",\"function\":\"EQUAL\",\"literals\":[1],"
        "\"transform\":{\"name\":\"FIELD_REF\",\"fieldRef\":{"
        "\"name\":\"snapshot_id\",\"type\":\"BIGINT\",\"index\":0}}}";
    paimon_error *error =
        paimon_system_read_with_projection(opened.read, columns);
    if (!error) {
        error = paimon_system_read_with_filter_json(opened.read, filter);
    }
    if (!error) {
        error = paimon_system_read_with_limit(opened.read, 1);
    }
    paimon_result_record_batch_reader result = {.error = error};
    if (!error) {
        result = paimon_system_read_to_arrow(opened.read);
    }
    paimon_system_read_free(opened.read);
    return result;
}
```

- **Snapshot selection.** Pass a pointer to a positive `int64_t` snapshot ID
  as the third argument to pin data for tables such as `files`. A missing
  snapshot returns an error. Pass `NULL` to keep the table's scan settings.
  The table supplies the read schema. History tables such as `snapshots`
  still list their history, so use a predicate to select a history row.
- **Projection and filtering.** Column names are exact. A list containing
  only the terminating `NULL` selects zero columns and preserves row counts.
  A null list pointer restores all columns. The filter uses Paimon's REST
  predicate JSON format. Core resolves field names against the full system
  schema and filters before projection and limit. Each setter replaces its
  previous value.
- **Schema and ownership.** `paimon_system_read_export_arrow_schema` writes
  the projected schema into an initialized, empty `ArrowSchema`. Release it
  through its release callback. A system read owns its table view, and a
  returned reader can outlive both handles. Consume and free it as described
  in [Reading Arrow Record Batches](#reading-arrow-record-batches).
- **Execution.** Each call executes the whole relation and materializes one
  batch in memory, including for empty results. Calling it on multiple workers
  repeats the query. For distributed current-state audit reads over assigned
  splits, use the audit API below.

## Current-state Audit Reads

Use `paimon_read_builder_plan_audit` to plan a current-state audit scan from an
ordinary read builder. It preserves retracts and complete merge groups using
the core audit planner. The builder's table view, user-column projection,
case-sensitivity setting and filters are applied. Planning does not use the
builder's limit to prune input; apply the final limit in the caller.

Create a read with `paimon_read_builder_new_read`, then execute its assigned
splits with `paimon_table_read_to_audit_log_arrow(read, plan, offset, length)`.
The offset and length select complete logical splits, as in ordinary reads.
The plan may also come from `paimon_plan_from_split_bytes`. Externally planned
splits must preserve audit merge groups, including first-row merge and
deletion-vector overlap boundaries; an ordinary scan plan that already pruned
retract-only groups is not sufficient.

Output prepends `rowkind` and, when configured by
`table-read.sequence-number.enabled`, `_SEQUENCE_NUMBER` to the selected user
fields. An empty user-column projection reads only these system columns.
`paimon_table_export_audit_arrow_schema` exports the full audit schema to an
initialized, empty `ArrowSchema`; the batch reader exports the actual projected
schema with each batch. Release the standalone schema through its Arrow release
callback, and release each batch with `paimon_arrow_batch_free`.

The reader owns the inputs needed by its stream and may outlive the read,
builder, table and plan handles. Use the existing record-batch reader functions
to consume and free it. Attached resource contexts are retained by the stream.
Apply system-column predicates in the caller; builder predicates address the
base table's fields.

These APIs read the merged current state, retaining winning delete rows.
Use the streaming entry point below for physical change events.

## Streaming Audit Reads

A worker can execute a bounded set of streaming DataSplits assigned by a
planner. The planner chooses the snapshot interval `(start, end]`, checks
retained history and sends the resolved mode with the splits. The worker
reads only the selected splits and stops at end of input. It never plans the
interval again or subscribes to later snapshots.

Pass `"delta"` for data files from append snapshots or `"changelog"` for
persisted changelog files. A DataSplit carries a streaming flag but does not
identify its source manifest, so the caller must supply the matching mode.
The reader rejects non-streaming splits and other modes, including `"auto"`
and `"diff"`. Diff needs paired before and after inputs that a single
serialized DataSplit cannot represent.

For example, import one assigned DataSplit and use a read created with
`paimon_read_builder_new_read` on the corresponding base table:

```c
paimon_result_record_batch_reader read_audit_split(
    const paimon_table_read *read, const uint8_t *data, uintptr_t len,
    const char *mode) {
    paimon_result_plan imported = paimon_plan_from_split_bytes(data, len);
    if (imported.error != NULL) {
        return (paimon_result_record_batch_reader){.error = imported.error};
    }
    paimon_result_record_batch_reader result =
        paimon_table_read_to_streaming_audit_log_arrow(
            read, imported.plan, 0, 1, mode);
    paimon_plan_free(imported.plan);
    return result;
}
```

For a plan with multiple splits, `offset` and `length` select whole splits
and stop at the end of the plan. An empty selection returns an empty stream.
The returned reader can outlive the input handles. Free errors with
`paimon_error_free`, batches with `paimon_arrow_batch_free` and the reader
with `paimon_record_batch_reader_free`, including on early cancellation.

Append-only Delta emits `+I`. Primary-key Delta and Changelog expose the
stored row kinds, so repeated keys and retracts survive the read. A Delta
file may already have combined updates during writing. Use Changelog when
you need the events retained by the changelog producer. The output follows
the same projection rules as current-state audit reads, including system-only
projections. Index score projection is unsupported. Apply residual predicates
and the final limit in the caller.

## Streaming Binlog Reads

Use `paimon_table_read_to_streaming_binlog_arrow(read, plan, offset, length, mode)`
to pack events from complete streaming DataSplits. Use the same base-table
read, split import, resolved `"delta"` or `"changelog"` mode and ownership
rules as in [Streaming Audit Reads](#streaming-audit-reads). For example,
the worker above can replace the audit call with

```c
paimon_result_record_batch_reader result =
    paimon_table_read_to_streaming_binlog_arrow(
        read, imported.plan, 0, 1, mode);
```

Each projected user column is a list. Following Java 2.1.0
`PackChangelogReader`, a `-U` consumes the next physical row in the same
split, even across files or Arrow batches. The reader preserves adjacency
without matching keys or checking the next kind. A final `-U` stays a
singleton. Other unpaired rows are also singletons, including a null value
as `[null]`. Only the stored events are available, so Delta cannot recover
before images already merged by the writer.

| Input rows in one split (kind, sequence, value) | `rowkind` | `_SEQUENCE_NUMBER` | `value` |
| --- | --- | --- | --- |
| `(-U, 2, a)`, `(+U, 3, b)` | `+U` | 2 | `[a, b]` |
| `(-U, 4, b)`, `(+U, 5, null)` | `+U` | 4 | `[b, null]` |
| `(-D, 6, c)` | `-D` | 6 | `[c]` |

The last image supplies scalar `rowkind`. When enabled, the first image
supplies scalar `_SEQUENCE_NUMBER`. An empty projection retains only the
system fields. Use an unfiltered read and apply filters and limits to packed
output. A filter or physical row range could remove one image and pair
unrelated rows. Filtered reads, physical row ranges, deletion vectors and
index score projections are rejected. Plan without an input limit.

The current-state `binlog` system read still wraps each value in a singleton.
To inspect the list schema before reading, open that system read on the base
table without incremental options and use
`paimon_system_read_export_arrow_schema` with the corresponding projection.

## Projection and Predicates

Projection uses a null-terminated array of column names:

```c
const char *columns[] = {"id", "name", NULL};
paimon_error *error =
    paimon_read_builder_with_projection(read_builder, columns);
if (error != NULL) {
    /* Inspect error->code and error->message, then free the error. */
    paimon_error_free(error);
}
```

Predicate literals are passed as a tagged `paimon_datum`. This example builds
`id = 42` for an `INT` column and transfers the predicate to the read builder:

```c
paimon_datum value = {0};
value.tag = 3;       /* INT */
value.int_val = 42;

paimon_result_predicate predicate_result =
    paimon_predicate_equal(table, "id", value);
CHECK_RESULT(predicate_result);

paimon_error *error = paimon_read_builder_with_filter(
    read_builder, predicate_result.predicate);
if (error != NULL) {
    paimon_error_free(error);
}
```

The supported datum tags are:

| Tag | Paimon type | Value fields |
|-----|-------------|--------------|
| 0 | `BOOL` | `int_val` (`0` or non-zero) |
| 1–4 | `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | `int_val` |
| 5–6 | `FLOAT`, `DOUBLE` | `double_val` |
| 7 | `STRING` | `str_data`, `str_len` |
| 8–9 | `DATE`, `TIME` | `int_val` |
| 10–11 | `TIMESTAMP`, `TIMESTAMP WITH LOCAL TIME ZONE` | `int_val`, `int_val2` |
| 12 | `DECIMAL` | `int_val`, `int_val2`, `uint_val`, `uint_val2` |
| 13 | `BYTES` | `str_data`, `str_len` |

Leaf constructors support comparisons, null checks, `IN`, string operations,
and ranges. Combine predicates with `paimon_predicate_and`,
`paimon_predicate_or`, and `paimon_predicate_not`.

:::warning Predicate ownership
`paimon_read_builder_with_filter`, the compound predicate functions, and
`paimon_vector_search_builder_with_filter` consume their predicate inputs.
Do not reuse or free a predicate after passing it to one of these functions.
A predicate that has not been consumed must be released with
`paimon_predicate_free`.
:::

## Primary-key Diff reads

Use `paimon_table_plan_diff(table, start, end)` to compare two retained
snapshot states for the interval `(start, end]`. Equal endpoints give an
empty plan. Reversed or unavailable endpoints return an error. The
[core Diff restrictions](incremental-reading.md#diff-restrictions) apply,
including primary keys, the deduplicate merge engine and no bucket rescaling.

A `paimon_diff_plan` owns complete before/after pairs. Each pair covers one
partition and bucket. `paimon_diff_plan_num_pairs` counts these work units.
Create a read on the same table using `paimon_read_builder_new_read`. Both
read functions take `(read, plan, offset, length)`, where the range selects
whole pairs and stops at the end of the plan.

| Function | Result |
| --- | --- |
| `paimon_table_read_to_diff_arrow` | After images of inserts and updates. Deleted keys are omitted. |
| `paimon_table_read_to_diff_audit_log_arrow` | Inserts (`+I`), update pairs (`-U`, `+U`) and deletes (`-D`). |

Diff compares full rows before projection. Audit output prepends `rowkind`
and the optional configured `_SEQUENCE_NUMBER`. An empty user projection
keeps just these system columns. Index score projection is unsupported.

Both Diff functions return `Unsupported` for a read created with
`paimon_read_builder_with_filter`. Use an unfiltered read and apply predicates
and limits to the output. For example, when a name changes from `old` to
`new`, filtering both snapshots by `name = 'new'` would discard the old row
and misclassify the update as an insert.

### Distributing a pair

Call `paimon_diff_plan_export_pair(plan, index)` for each zero-based index.
The result owns two arrays of Java `SplitSerializer` v1 frames. Send **both
arrays together** to one worker, preserving each frame's length and order.
Free each exported array with `paimon_bytes_array_free` after copying it.
The arrays outlive the plan.

A Java planner can also scan each endpoint with `scan.snapshot-id`, group
the full DataSplits by partition and bucket, and call
`SplitSerializer.serialize(split)` on each. Use the union of the bucket
keys from both endpoints. Preserve shared files, the deletion vectors of
each snapshot and every split in a bucket. Do not prune either side by
limit, row range or value predicate. The planner must ensure that the two
snapshots belong to the same table and use compatible bucket layouts.

Java 2.1.0 `IncrementalSplit` can omit shared files and carries only one
snapshot ID. Passing it directly to the importer fails. For example, a
changed key can have its old value in a shared file. Omitting that file
would make the update look like an insert. Java 2.1.0 audit Diff also
returns the changed after image and retained deletes, while Rust audit
Diff emits both update images and uses the old row for a delete.

A worker can import one pair without looking up snapshots or replanning:

```c
paimon_result_record_batch_reader read_diff_pair(
    const paimon_table_read *read, const paimon_bytes *before, uintptr_t n_before,
    const paimon_bytes *after, uintptr_t n_after) {
    paimon_result_diff_plan imported =
        paimon_diff_plan_from_pair(before, n_before, after, n_after);
    if (imported.error != NULL) {
        return (paimon_result_record_batch_reader){.error = imported.error};
    }
    paimon_result_record_batch_reader result =
        paimon_table_read_to_diff_audit_log_arrow(read, imported.plan, 0, 1);
    paimon_diff_plan_free(imported.plan);
    return result;
}
```

Counts are numbers of frames. Use `NULL, 0` for a bucket absent from one
endpoint. Both sides empty is invalid. The importer borrows the buffers
only during the call and validates the snapshot IDs and bucket identity
present in the pair. It cannot detect omitted files. Release each plan
with `paimon_diff_plan_free`. The reader owns its inputs and can outlive
the read and plan. Use the usual Arrow batch, reader and error free functions.

## Scored full-text search

Use `paimon_table_new_full_text_search_builder` with a positive snapshot ID.
The builder pins that snapshot's data and keeps the input table's read schema
and options. It owns its table handle, so the caller can release the original
table after creation. Set a character column, a JSON query and a positive
limit before executing.

```c
#include "paimon.h"

paimon_result_record_batch_reader search_body(const paimon_table *table,
                                              int64_t snapshot_id) {
    paimon_result_full_text_search_builder created =
        paimon_table_new_full_text_search_builder(table, snapshot_id);
    paimon_result_record_batch_reader result = {NULL, created.error};
    if (result.error != NULL) {
        return result;
    }

    paimon_full_text_search_builder *b = created.builder;
    result.error = paimon_full_text_search_builder_with_query(
        b, "body", "{\"match\":{\"query\":\"lakehouse\"}}");
    if (result.error == NULL) {
        result.error = paimon_full_text_search_builder_with_limit(b, 10);
    }
    if (result.error == NULL) {
        result.error = paimon_full_text_search_builder_with_row_range(b, 100, 199);
    }
    if (result.error == NULL) {
        result = paimon_full_text_search_builder_execute_scored(b);
    }
    paimon_full_text_search_builder_free(b);
    return result;
}
```

The caller owns the returned error or reader. Free the error with
`paimon_error_free`. On success, use `paimon_record_batch_reader_next` to
consume `row_id` (Int64) and `score` (Float32) in relevance order, free each
batch with `paimon_arrow_batch_free` and release the reader with
`paimon_record_batch_reader_free`. A primary-key result with physical file
positions cannot be returned as global row IDs.

`paimon_full_text_search_builder_with_include_row_ids` copies an array of
nonnegative global IDs. Passing `NULL, 0` selects no rows. The list and the
inclusive range each replace their previous value and intersect with each
other and any scalar predicate before the final Top-K. The order of the two
setters does not matter. `paimon_full_text_search_builder_with_filter` takes
ownership of a predicate only on success. Repeated predicates are combined
with AND.

The Rust equivalent, `FullTextSearchBuilder::with_row_range`, uses the same
inclusive bounds. A search skips disjoint index shards and can read extra
candidates from partially covered shards. The range does not change the
document corpus used to calculate raw BM25 scores.

## Vector Scan, Plan, and Read

Use `paimon_vector_search_builder_with_include_row_ids` to restrict the
vector search to explicit global IDs, for example the IDs from a full-text
search on the same snapshot. The builder copies the array and intersects it
with the row range. An empty array selects no candidates. These global ID
filters are unsupported for primary-key file positions.

`paimon_vector_search_builder_execute_scored` returns global row IDs and scores
as Arrow Int64 and Float32 columns named `row_id` and `score`. An inclusive
interval supplied to `paimon_vector_search_builder_with_row_range` restricts
the ANN candidates before Top-K. A usable scalar index can further restrict the
candidates before ranking. Otherwise the scalar predicate filters the candidate
shortlist, so fewer than K hits may be returned even if additional matching rows
exist in the interval. Use
`paimon_vector_search_builder_with_distance_metric` when the query requires a
specific metric. Scored execution requires global row IDs and returns an error
for primary-key vector results, which use file-local positions.

### Distance ranges

For both primary-key (PK) and Data Evolution (DE) tables, call
`paimon_vector_search_builder_with_distance_range` before executing a search
or creating the scan and reader. The builder copies each supplied `double`. Pass `NULL`
for either missing endpoint. Bounds must be finite, ordered and inclusive.
They apply to squared L2, cosine distance (1 minus cosine similarity), or
negative inner product, before conversion to `__paimon_search_score`.

```c
double min_distance = 1.0, max_distance = 9.0;
paimon_error *err = paimon_vector_search_builder_with_distance_range(
    builder, &min_distance, &max_distance);
if (err != NULL) {
    return err;
}
```

Omit `with_limit` to collect all matching hits in memory or set a limit to
keep the nearest K **within** the interval. Use `execute_read` for projected
rows and scores on either table type. DE also supports combining distance
bounds with `with_row_range` and reading row IDs via `execute_scored`.

### Planning and reading

DE and primary-key vector searches use the same execution API:

1. Configure a `paimon_vector_search_builder` with the column, query, limit or distance range,
   options, predicate, and output projection.
2. Call `paimon_vector_search_builder_new_scan` and
   `paimon_vector_search_builder_new_read` to create independent owned handles.
   A scan can be created without a query vector or limit. For DE range
   queries, set the range before creating the scan so planning considers
   eligible unindexed files.
3. Call `paimon_vector_scan_plan` to resolve the source snapshot and search work.
4. Pass the reader and plan to `paimon_vector_read_read`. It returns the usual
   Arrow record-batch reader with projected columns and `__paimon_search_score`.

`paimon_vector_search_builder_execute_read` remains the convenience operation
for local planning and reading. A plan can also be reused with different query
vectors, limits or distance endpoints. Its table, column, and pre-filter
must match the reader. Switching between ordinary Top-K and range search
on DE tables requires a new plan.

For Java-planned PK bucket work, decode each standalone
`BucketVectorSearchSplit.serialize` buffer using
`paimon_bucket_vector_search_split_deserialize`, then pass the decoded handles
to `paimon_vector_scan_plan_from_bucket_splits`. The returned common vector
plan is consumed by the same `paimon_vector_read_read` API. No table snapshot
or index manifest is read during this plan construction; supplied files, row
ranges, and snapshot IDs remain authoritative. Top-K is local to the supplied
buckets, so a distributed caller merges its per-worker results.

The decoder accepts the versioned `PKVSPLIT` format. It does not accept Java
`ObjectOutputStream` envelopes or DE `IndexVectorSearchSplit` /
`RawVectorSearchSplit` object serialization. DE plans are currently obtained
through `paimon_vector_scan_plan`.

| Owned handle | Release function |
|--------------|------------------|
| `paimon_vector_scan` | `paimon_vector_scan_free` |
| `paimon_vector_read` | `paimon_vector_read_free` |
| `paimon_vector_plan` | `paimon_vector_plan_free` |
| `paimon_bucket_vector_search_split` | `paimon_bucket_vector_search_split_free` |

Decoded splits own their data, so input bytes can be released after decoding.
Plan construction copies the split metadata and leaves input handles intact,
including on failure. Free split handles after constructing the plan. Scans and
readers can outlive their builder; plans can outlive their scan. A read borrows
its plan, and the returned Arrow stream can outlive both the reader and plan.

### Java-planned PK Bucket Splits

Java plans the search once, and the caller sends each worker its assigned
`BucketVectorSearchSplit` buffers. The native worker follows this flow:

```text
Java VectorScan.Plan
  -> BucketVectorSearchSplit.serialize(DataOutputView), one buffer per split
  -> Application transport
  -> paimon_bucket_vector_search_split_deserialize, one handle per buffer
  -> paimon_vector_scan_plan_from_bucket_splits
  -> paimon_vector_read_read
  -> paimon_record_batch_reader_next
  -> Arrow consumer and global Top-K merge
```

`paimon_vector_search_builder_new_scan` creates the scan configuration; it does
not scan storage. For this path, construct the plan with
`paimon_vector_scan_plan_from_bucket_splits`. Calling `paimon_vector_scan_plan`
or `paimon_vector_search_builder_execute_read` would plan from the table again
and would not use the worker's assigned Java splits.

#### Serialize on the Java Side

Use the standalone serializer directly with `DataOutputViewStreamWrapper` over
a byte buffer. A Java object stream adds an envelope that the C decoder does
not accept. The following helper accepts a builder already configured with the
vector column and any planning predicates, for example one obtained from
`table.newVectorSearchBuilder().withVectorColumn("embedding")`:

```java
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.table.source.BucketVectorSearchSplit;
import org.apache.paimon.table.source.VectorScan;
import org.apache.paimon.table.source.VectorSearchBuilder;
import org.apache.paimon.table.source.VectorSearchSplit;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public final class VectorSplitSerializer {
    public static List<byte[]> planAndSerialize(VectorSearchBuilder builder)
            throws IOException {
        VectorScan.Plan plan = builder.newVectorScan().scan();
        List<byte[]> buffers = new ArrayList<>();
        for (VectorSearchSplit split : plan.splits()) {
            if (!(split instanceof BucketVectorSearchSplit)) {
                throw new IllegalArgumentException("Expected a PK bucket vector split");
            }
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputViewStreamWrapper out = new DataOutputViewStreamWrapper(bytes);
            ((BucketVectorSearchSplit) split).serialize(out);
            out.flush();
            buffers.add(bytes.toByteArray());
        }
        return buffers; // Assign whole buffers to workers.
    }
}
```

Preserve each buffer's length through transport. Decode one complete buffer at
a time; do not concatenate splits into a single decoder input. The buffer starts
with the eight bytes `PKVSPLIT`, followed by the big-endian format version
(currently `1`). Use matching Java and Rust format versions.

Send the table location, branch and resolved Paimon `TableSchema` JSON alongside
the assigned buffers. The schema must retain its field IDs, primary keys and
table options, including vector index type, dimension, metric and deletion-vector
settings. This is Paimon schema JSON (`TableSchema.toString()`), not Arrow schema
JSON. Supply storage credentials/options separately when constructing the native
table; they are not merged into the table schema. A worker can use
`paimon_table_from_schema_json` without opening a catalog, or
`paimon_table_from_schema_json_with_file_io` with its own cache-enabled FileIO.
It must be able to access the data, deletion and index files named by the splits.

For example, use the received metadata and worker-local storage options to
create the table (check `opened.error` before using `opened.table`):

```c
paimon_result_get_table opened = paimon_table_from_schema_json(
    table_path, table_schema_json, database, table_name, branch,
    storage_options, storage_options_len);
```

Pass `opened.table` to the helper below and release it with `paimon_table_free`
after use. Pass `NULL, 0` for storage options when none are needed, and `NULL`
for `branch` only when the Java planner used the default `main` branch.

The split buffers carry planned work, not the query vector, Top-K limit,
projection, query options or an executable scalar predicate. Send these query
parameters separately. If a scalar pre-filter is required, reconstruct it with
the `paimon_predicate_*` APIs and attach it to the native builder before creating
both scan and reader. Java file pruning and row ranges do not necessarily encode
the entire residual predicate. Applying that residual only after native Top-K
can discard winners without retrieving the next matching rows. PK data predicates
require deletion vectors enabled and merge-on-read disabled.

#### Read the Assigned Splits through C

This C11 helper searches `embedding`, projects `id`, and passes each batch to a
caller-provided callback. Adjust the column names to the table schema. The caller
provides a live table handle, a non-empty query of the configured dimension, a
positive `top_k`, and its assigned buffers as `paimon_byte_slice` values.

The helper borrows the table and buffers and consumes the optional `filter`,
including on failure. The callback returns zero on success. It must either use
the batch synchronously or import/move its Arrow contents, marking the source
structures released according to the Arrow C Data Interface. It must not free
the Paimon batch container itself; the helper does that after the callback,
including when the callback fails.

```c
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

#include "paimon.h"

typedef int (*vector_batch_consumer)(void *context, paimon_arrow_batch batch);

#define VECTOR_TRY(expression)                     \
    do {                                          \
        error = (expression);                     \
        if (error != NULL) goto cleanup;           \
    } while (0)

int read_vector_splits(
    const paimon_table *table,
    const paimon_byte_slice *wire_splits, size_t split_count,
    const float *query, size_t dimension, size_t top_k,
    paimon_predicate *filter,
    vector_batch_consumer consume_batch, void *context) {
    int status = -1;
    paimon_error *error = NULL;
    paimon_bucket_vector_search_split **splits = NULL;
    paimon_vector_search_builder *builder = NULL;
    paimon_vector_scan *scan = NULL;
    paimon_vector_plan *plan = NULL;
    paimon_vector_read *read = NULL;
    paimon_record_batch_reader *reader = NULL;
    const char *projection[] = {"id", NULL};

    if (table == NULL || consume_batch == NULL) goto cleanup;
    if (split_count == 0) {
        status = 0; // No assigned work; the plan API requires non-empty input.
        goto cleanup;
    }
    if (wire_splits == NULL) goto cleanup;
    splits = calloc(split_count, sizeof(*splits));
    if (splits == NULL) goto cleanup;

    for (size_t i = 0; i < split_count; ++i) {
        paimon_result_bucket_vector_search_split decoded =
            paimon_bucket_vector_search_split_deserialize(
                wire_splits[i].data, wire_splits[i].len);
        splits[i] = decoded.split;
        VECTOR_TRY(decoded.error);
    }
    // All metadata is now owned by split handles; wire buffers can be released.

    paimon_result_vector_search_builder built =
        paimon_table_new_vector_search_builder(table);
    builder = built.builder;
    VECTOR_TRY(built.error);
    VECTOR_TRY(paimon_vector_search_builder_with_vector_column(builder, "embedding"));
    VECTOR_TRY(paimon_vector_search_builder_with_query_vector(builder, query, dimension));
    VECTOR_TRY(paimon_vector_search_builder_with_limit(builder, top_k));
    VECTOR_TRY(paimon_vector_search_builder_with_projection(builder, projection));
    VECTOR_TRY(paimon_vector_search_builder_with_filter(builder, filter));
    filter = NULL; // Ownership transferred to the builder.
    // Set paimon_vector_search_builder_with_options here if the query needs it.

    paimon_result_vector_scan scanned = paimon_vector_search_builder_new_scan(builder);
    scan = scanned.scan;
    VECTOR_TRY(scanned.error);
    paimon_result_vector_read reading = paimon_vector_search_builder_new_read(builder);
    read = reading.read;
    VECTOR_TRY(reading.error);

    paimon_result_vector_plan planned = paimon_vector_scan_plan_from_bucket_splits(
        scan, (const paimon_bucket_vector_search_split *const *)splits, split_count);
    plan = planned.plan;
    VECTOR_TRY(planned.error);

    // Plan construction copied the metadata and did not consume the handles.
    for (size_t i = 0; i < split_count; ++i) {
        paimon_bucket_vector_search_split_free(splits[i]);
        splits[i] = NULL;
    }
    paimon_vector_scan_free(scan);
    scan = NULL;
    paimon_vector_search_builder_free(builder);
    builder = NULL;

    paimon_result_record_batch_reader searched = paimon_vector_read_read(read, plan);
    reader = searched.reader;
    VECTOR_TRY(searched.error);
    // The returned stream owns what it needs, independently of these handles.
    paimon_vector_read_free(read);
    read = NULL;
    paimon_vector_plan_free(plan);
    plan = NULL;

    for (;;) {
        paimon_result_next_batch next = paimon_record_batch_reader_next(reader);
        VECTOR_TRY(next.error);
        if (next.batch.array == NULL && next.batch.schema == NULL) break;
        int consumed = consume_batch(context, next.batch);
        paimon_arrow_batch_free(next.batch);
        if (consumed != 0) goto cleanup;
    }
    status = 0;

cleanup:
    if (error != NULL) {
        fprintf(stderr, "Paimon error %d: ", error->code);
        fwrite(error->message.data, 1, error->message.len, stderr);
        fputc('\n', stderr);
        paimon_error_free(error);
    }
    paimon_record_batch_reader_free(reader);
    paimon_vector_read_free(read);
    paimon_vector_plan_free(plan);
    paimon_vector_scan_free(scan);
    paimon_vector_search_builder_free(builder);
    paimon_predicate_free(filter);
    if (splits != NULL) {
        for (size_t i = 0; i < split_count; ++i) {
            paimon_bucket_vector_search_split_free(splits[i]);
        }
        free(splits);
    }
    return status;
}

#undef VECTOR_TRY
```

Compile the helper as C and declare it with C linkage in the native worker.
When including the generated C header directly from C++, wrap the include
in `extern "C" { ... }` or generate a C++-compatible C header with
`cbindgen bindings/c --lang c --cpp-compat --output target/release/paimon.h`.
Replace the sample stderr reporting with the application's error handling as needed.

Each call returns up to `top_k` rows across all splits supplied to that call,
in relevance order, with the requested user columns and a `FLOAT32`
`__paimon_search_score` column. Higher scores rank first, including for L2 (the
score is `1 / (1 + squared_distance)`, not the raw distance). The caller must merge
the results from its disjoint assignments and apply the final global Top-K.
Include the primary-key columns in the projection if the coordinator needs
them for row identity. This merge retains the configured search mode's ANN/exact
semantics; it does not make ANN search exact.

All splits in a plan must come from one table, branch and snapshot, with at most
one split per `(partition, bucket)`. Mixed snapshot IDs and repeated buckets are
rejected. The caller is responsible for keeping the table/branch metadata paired
with the buffers and for avoiding duplicate assignments across workers. An empty
Java plan means no work; skip native plan construction. Supplied file-local row
ranges remain authoritative and are intersected with any native residual filter.

For repeated queries over the same assignment, retain `paimon_vector_plan` and
create another reader with the new query/limit instead of decoding again. Readers
must use the same table, branch, vector column and pre-filter as the plan.
Changing a builder after `new_read` does not change an already-created reader.

## Writing and Committing

Writing uses a **write-then-commit** flow:

1. Create one `paimon_write_builder` from the table.
2. Create a `paimon_table_write` and `paimon_table_commit` from that same
   builder.
3. Export each record batch through the Arrow C Data Interface and pass it to
   `paimon_table_write_write_arrow_batch`.
4. Call `paimon_table_write_prepare_commit` to obtain commit messages.
5. Pass the messages to `paimon_table_commit_commit`.
6. Free the messages, writer, committer, and builder.

### Exporting the Table's Write Schema

Use `paimon_table_export_arrow_schema` to construct batches with the pinned
table's field order, names, nullability and core Arrow types. The function does
not query the catalog or refresh the table schema. Include your Arrow
implementation's C Data Interface declarations for `struct ArrowSchema`:

```c
struct ArrowSchema schema = {0};
paimon_error *error = paimon_table_export_arrow_schema(table, &schema);
if (error != NULL) {
    paimon_error_free(error);
    return -1;
}
/* Import schema into the Arrow implementation and construct matching batches.
   An importing consumer may move ownership and set schema.release to NULL. */
if (schema.release != NULL) schema.release(&schema);
```

The table handle is borrowed; the exported schema remains valid after it is
freed. Release the schema through its callback, rather than
`paimon_arrow_batch_free` (which frees a library-owned batch allocation).
The output must be initialized with a null release callback. Reusing a live
schema returns an error without replacing it; release it before reuse.
The core type mapping remains authoritative, including for unsupported types.

### Cross-process Commit Messages

Workers can prepare files and export their ordinary commit messages for an
independent coordinator. The coordinator must have access to the same files.
Use `paimon_table_new_write_builder_with_commit_user` to configure a stable
logical job identity on workers and the coordinator.

```c
/* Worker: messages came from paimon_table_write_prepare_commit. */
int32_t version = paimon_commit_messages_serializer_version();
paimon_result_bytes_array exported = paimon_commit_messages_serialize(messages);
CHECK_RESULT(exported);

/* Send version and each exported.bytes.data[i].data / .len through the
   application's transport. Preserve the order and boundaries of the bodies.
   Complete or copy the transport's reads before freeing the buffers. */
paimon_bytes_array_free(exported.bytes);
paimon_commit_messages_free(messages);
```

Each array element is one unframed Java `CommitMessageSerializer` v14 body.
The version, message count and body lengths are transport metadata, not part
of those bodies. Do not concatenate bodies or add a header inside a body.
An empty message list exports an empty array. The buffers are independent of
the source handle and remain valid after that handle is freed.

For a size-limited transport, query the message count and export ranges. The
limit applies to the sum of body lengths, excluding array overhead and the
application's framing. Reserve space for that framing in the transport budget.
This example reduces a range after `ResourceExhausted` (code `6`):

```c
size_t total = 0;
paimon_error *count_error = paimon_commit_messages_count(messages, &total);
if (count_error != NULL) {
    /* Report the error before releasing it. */
    paimon_error_free(count_error);
    return -1;
}
for (size_t offset = 0; offset < total; ) {
    size_t count = total - offset;
    paimon_result_bytes_array chunk;
    for (;;) {
        chunk = paimon_commit_messages_serialize_range(
            messages, offset, count, body_limit);
        if (chunk.error == NULL) break;
        int retry = chunk.error->code == 6 && count > 1;
        paimon_error_free(chunk.error);
        paimon_bytes_array_free(chunk.bytes); /* Empty on error. */
        if (!retry) return -1; /* A single body may exceed the limit. */
        count /= 2;
    }
    /* Send or copy chunk.bytes, preserving the bodies' order and boundaries. */
    paimon_bytes_array_free(chunk.bytes);
    offset += count;
}
```

Errors do not consume messages or expose a partial array, so a smaller range
can be retried against the same handle. `offset + count` must not overflow or
exceed the message count. Empty ranges at or before the end succeed even with
a zero-byte limit. The existing full-list export remains available.

The byte limit is not a peak-memory or RSS bound: individual metadata rows
still use temporary encoding buffers, and vector capacity and result ownership
conversion can allocate additional memory.

On the coordinator, create a standard committer for the intended table and
operation. Enable overwrite on its builder before creating it if the workers
prepared an overwrite. Pass the received bodies as borrowed
`paimon_byte_slice` values:

```c
paimon_result_prepare_commit restored = paimon_commit_messages_deserialize(
    committer, received_version, received_bodies, received_count);
CHECK_RESULT(restored);

/* Input buffers may now be released. Merge the restored handle with other
   workers' handles using paimon_commit_messages_merge, then commit once. */
paimon_error *error = paimon_table_commit_commit_with_identifier(
    committer, restored.messages, checkpoint_id);
if (error != NULL) {
    paimon_error_free(error);
}
paimon_commit_messages_free(restored.messages);
```

Deserialization copies the target committer's table location, `commit_user`
and overwrite mode. These fields are absent from the Java body: the application
must ensure that the received files belong to the selected table, branch and
operation. Import does not verify the messages' original identity. Subsequent
merge, commit and abort calls enforce the copied context. The imported handle
can outlive both its input buffers and the original committer.

Use `paimon_table_commit_overwrite_with_identifier` for overwrite messages.
The commit identifier is supplied separately; retain a stable `commit_user`
and identifier when retrying an uncertain commit. For append retries,
`paimon_table_commit_filter_and_commit_with_identifier` filters already
committed identifiers. Merging copies messages and leaves both handles owned
by the caller; free each handle exactly once. Freeing a handle releases metadata,
not prepared files; use `paimon_table_commit_abort` for known uncommitted files.

Unsupported versions, malformed bodies and invalid pointer/length combinations
return errors without a partial output handle. `NULL, 0` is a valid empty list;
an individual empty body is invalid. Format Table message export and import into
a Format Table committer are unsupported. These APIs do not accept postpone
fixed-bucket handles or `CompactTask` / `CompactResult` payloads. Java compact
increment fields retain the core codec behavior; ordinary commits still reject
nonempty compact increments.

### Shared Writer Memory Reservations

Attach an optional resource context to each write builder before creating its
writer. Use `paimon_write_builder_with_resources` for a standard builder or
`paimon_postpone_fixed_bucket_write_builder_with_resources` for a postpone
fixed-bucket builder. The same context can be attached to multiple builders,
including read builders, so their reservations share one limit. Both write
builder functions clone the context; the caller may free the original C handle
after attaching it. Each created writer retains the context it needs even if
its builder is freed.

These functions return an error for a null builder or context and leave the
builder unchanged. `paimon_resource_context_create(0)` rejects nonempty
reservations when writing or preparing a commit. With a
[host memory pool](#host-memory-pool), zero leaves admission to the host.
The existing `ResourceExhausted` error code is `6`.
Use `paimon_resource_context_metrics` while the C handle is available to read
the current and peak reserved bytes. The current count returns to zero after
all writers and readers holding reservations have released them; the peak count
remains.

This is a write memory reservation interface, not a limit on total process
memory. The current write path charges retained key-value input batches and
unflushed format-writer input batches. Sorting, encoding, transient routing
batches, file indexes, caller-owned Arrow input, and allocation overhead are
not fully charged. A reservation failure does not automatically flush or retry
a writer; handle the error as a failed write operation.

For append and postpone-bucket writes, formats that support flushing also flush
when the current file's retained-input reservation reaches
`write.parquet-buffer-size` (default 256 MiB). This accounts for inputs such as
repeated strings whose Arrow buffers can be much larger than the encoded row
group. The flush decision uses only that file's reservation. Each batch must
still fit within the available budget before it can be flushed.

The input Arrow schema must match the table schema exactly, including field
count, order, names, and types. A non-nullable table field must not contain null
values.

:::warning Write builder consistency
Local writers and committers must share the table, commit identity and
overwrite mode. Use the same builder or set the same explicit identity on
separate builders. Imported messages use the target committer's context as
described above. Commit messages must be freed with
`paimon_commit_messages_free` even after a successful commit. The caller
retains message ownership and may retry a failed commit.
:::

## Error Handling and Resource Ownership

Functions that can fail use one of two conventions:

- Constructors and terminal operations return a result struct with an `error`
  field. On success, `error` is null.
- Mutating builder functions return `paimon_error *` directly. A null pointer
  means success.

Error messages are byte buffers and are not null-terminated. Read exactly
`error->message.len` bytes, and release the entire error with
`paimon_error_free`. Do not separately call `paimon_bytes_free` on an error
message.

Every opaque handle returned by the C API has a matching free function. Free
resources in reverse construction order. Pointer-based free functions accept
null, which makes cleanup paths straightforward.

## Schema-only Partition and Bucket Routing

Create a reusable router with `paimon_bucket_router_new_from_schema_json` from a
frozen complete `TableSchema` JSON. Construction and routing use schema metadata
and Arrow inputs without accessing a catalog or storage. Existing
`paimon_bucket_router_route_arrow` returns bucket IDs into caller storage.

For fixed-bucket tables, `paimon_bucket_router_route_with_partitions_arrow`
returns an owned Arrow batch with non-null `partition_key` (LargeBinary) and
`bucket_id` (Int32) columns, in the original input row order. Use the pair to
group rows during an execution, then assign writer channels in the embedding
engine. The key uses the core writer's binary-row partition encoding. All rows
of an unpartitioned table share one key. Key bytes are scoped to the frozen
schema and SDK implementation used by that execution.

`paimon_bucket_router_export_arrow_schema` exports the required partition and
bucket fields into initialized empty caller-owned ArrowSchema storage. It uses
the core write type mapping and field IDs. Release the schema with its callback.
Inputs may project out payload columns and reorder required columns. Missing
or duplicate names, incompatible types and NULL values in required NOT NULL
fields return errors. The router uses core Arrow layout normalization.
Consumers must supply the same logical values to routing and writing, including
CHAR padding, defaults, timezone conversion and decimal/timestamp precision.
The router requires all routing keys to be present.

```c
paimon_result_bucket_router router =
    paimon_bucket_router_new_from_schema_json(frozen_schema_json);
CHECK_RESULT(router);
/* Use the exported input schema to prepare an Arrow Struct batch. */
paimon_result_next_batch routes =
    paimon_bucket_router_route_with_partitions_arrow(router.router, array, schema);
CHECK_RESULT(routes);
/* Import routes.batch through the Arrow C Data Interface. Group by both
   columns and complete the consumer's reads before releasing its buffers. */
paimon_arrow_batch_free(routes.batch);
paimon_bucket_router_free(router.router);
```

Before Arrow import, null-pointer/handle validation errors leave input ownership
with the caller. Once import begins, both input structs are moved to released
values, including on import or routing errors. The router retains no batch
references after the synchronous call. Errors return null output containers.
An empty input returns a valid owned zero-row output, and zero-field inputs
preserve their row count when the schema has no routing keys. Output data and
exported schemas can outlive the router. After moving output into a consumer,
call `paimon_arrow_batch_free` to release the library-owned container structs.

Read-only routing and schema exports may share a router concurrently with
independent input/output storage. Plan replacement and free require exclusive
access and completion of all in-flight calls. Reconstruct independent routers
from the same JSON when separate ownership is preferable. Temporary projections,
normalization, partition encoding, bucket IDs and output buffers use ordinary
Rust allocation. Their memory cost grows with batch row count and routing-key
bytes, so callers should bound batch sizes.

The joint result currently supports fixed buckets. Existing bucket-only
postpone APIs use their shared bucket-count plan. A plan-aware joint C contract
and its corresponding write/commit integration are follow-up work. Stateful
dynamic-bucket coordination requires a separate API.
