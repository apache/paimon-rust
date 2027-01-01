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

# Getting Started

## Installation

Add `paimon` to your `Cargo.toml`:

```toml
[dependencies]
paimon = "0.3.0"
tokio = { version = "1", features = ["full"] }
```

By default, the `storage-fs` (local filesystem), `storage-memory` (in-memory) and `storage-oss` (Alibaba Cloud OSS) backends are enabled. To use additional storage backends, enable the corresponding feature flags:

```toml
[dependencies]
paimon = { version = "0.3.0", features = ["storage-s3"] }
```

Available storage features:

| Feature          | Backend          |
|------------------|------------------|
| `storage-fs`     | Local filesystem |
| `storage-memory` | In-memory        |
| `storage-s3`     | Amazon S3        |
| `storage-oss`    | Alibaba Cloud OSS|
| `storage-jindo`  | Alibaba Cloud OSS through JindoSDK |
| `storage-oss-cpp` | Alibaba Cloud OSS through C++ SDK v2 |
| `storage-cos`    | Tencent Cloud COS |
| `storage-azdls`  | Azure Data Lake Storage Gen2 |
| `storage-obs`    | Huawei Cloud OBS |
| `storage-gcs`    | Google Cloud Storage |
| `storage-hdfs`   | HDFS and ViewFS  |
| `storage-all`    | All of the above |

### HDFS and ViewFS

The `storage-hdfs` feature resolves `hdfs:///path` using `fs.defaultFS`.
For an HA nameservice, supply `dfs.ha.namenodes.<service>` and the corresponding
`dfs.namenode.rpc-address.<service>.<node>` settings. FileIO reads `core-site.xml`
and `hdfs-site.xml` from `$HADOOP_HOME/conf`, `$HADOOP_HOME/etc/hadoop`,
`HADOOP_CONF_DIR`, and `hadoop-conf-dir` in increasing priority.
PyPaimon's `hdfs.conf-dir` is also accepted. Explicit Hadoop settings,
including `hadoop.` overrides such as `hadoop.fs.defaultFS`, override
the XML values.

For example, `fs.viewfs.mounttable.prod.link./events=hdfs://ns1/warehouse`
maps `viewfs://prod/events/day=1` to `hdfs://ns1/warehouse/day=1`.
The longest matching mount wins. Set `fs.viewfs.mounttable.prod.linkFallback`
to an HDFS URI to route unmatched paths. Listings retain the ViewFS URI.
Only HDFS targets are supported. A rename must stay within one physical root.

## Reusing a storage backend

On the development branch, Rust embedders can implement `paimon::io::FileIOProvider`
to reuse an OpenDAL operator managed by their application. The provider receives
the original URI and returns a shared operator and its relative object path.
It can route different schemes or buckets to different operators.

```rust
use std::sync::Arc;
use opendal::Operator;
use paimon::io::{FileIOBuilder, FileIOProvider};
use paimon::{Error, Result};

#[derive(Debug)]
struct SharedStorage {
    // An application-managed operator rooted at this bucket's root.
    operator: Operator,
}

#[async_trait::async_trait]
impl FileIOProvider for SharedStorage {
    async fn create(&self, uri: &str) -> Result<(Operator, String)> {
        let key = uri.strip_prefix("s3://my-bucket/").ok_or_else(|| {
            Error::ConfigInvalid {
                message: "URI is outside the configured bucket".to_string(),
            }
        })?;
        Ok((self.operator.clone(), key.to_string()))
    }
}

// `operator` is supplied by the embedding application.
let file_io = FileIOBuilder::new("s3")
    .with_provider(Arc::new(SharedStorage { operator }))
    .build()?;
let bytes = file_io.new_input("s3://my-bucket/table/schema/schema-0")?
    .read().await?;
```

The application needs `async-trait` and a compatible `opendal-core` dependency
(named `opendal` above). Injecting a provider does not require Paimon's built-in
feature for that storage service. Supply the resulting `FileIO` to `Table::new`
or other APIs accepting a `FileIO`; option-based catalog constructors continue
to construct their own storage backends.

Provider configuration bypasses built-in storage construction. Provider errors
are returned without trying properties, environment credentials, or another
backend. `new_input` and `new_output` remain synchronous: they retain the URI and
provider, and resolution errors are returned by the subsequent async operation.

For directory listings, the returned relative path must be an unchanged suffix
of the URI, starting at a path-component boundary. An operator rooted at
`/tenant/`, for example, can resolve `s3://my-bucket/tenant/table/` to `table/`.
Both listing APIs return full URIs that can be passed back to `FileIO`. Empty
relative paths and `/` represent the operator root. Preserve literal percent
escapes, Unicode, `?`, and `#` in object keys; do not decode or normalize them as
URL components. Object paths that OpenDAL would change by trimming whitespace
or collapsing slashes are rejected instead of accessing a different object.

Providers manage operator reuse and credential refresh. Resolution is repeated
for each async file operation, but an already-open reader or writer keeps its
operator: that backend must refresh credentials internally. Custom services
must report distinct OpenDAL storage identities (`scheme`, `name`, `root`) for
different storage namespaces so cached data cannot overlap. Rename through a
provider requires both paths to resolve to the same shared service instance;
cross-backend rename is rejected.

`with_fs_operator` remains available for filesystem paths. It cannot be combined
with `with_provider` on the same builder. Without a provider, property-based
storage configuration behaves as before.

## Parquet Dictionary Encoding

Dictionary encoding is enabled by default. Disable it for all columns with
`parquet.enable.dictionary=false`, or override one column with
`parquet.enable.dictionary#event_time=false` (Java-compatible syntax).
Paths use dot-separated physical Parquet leaves, not logical MAP keys.
These options affect new writes only.

## Parquet Row Groups and Pages

The Parquet writer accepts Java's sizing keys as plain integers:
`parquet.block.size` (row group bytes), `parquet.page.size`,
`parquet.dictionary.page.size`, `parquet.page.row.count.limit` and
`parquet.page.size.row.check.min`. As in Java, `file.block-size` (for example
`32 mb`) overrides `parquet.block.size`. Unset keys keep the parquet-rs
defaults: no row group byte limit with at most 1,048,576 rows, 1 MiB data and
dictionary pages, and 20,000 rows per page. parquet-rs checks page limits between
write batches of `parquet.page.size.row.check.min` rows (1,024 by default, and
never more than the effective page row limit), so a page can exceed its row limit
by up to one batch. With a row group byte limit, the writer passes rows in slices
of at most a quarter of the limit and closes the row group once its encoded size
reaches the limit, so large or skewed batches stay close to it. These options
affect new writes only.

## Decimal precision

`DECIMAL(p, s)` accepts 1 to 76 digits of precision and a scale from 0 to
`p`. Rust uses Arrow `Decimal128Array` through precision 38 and
`Decimal256Array` for precisions 39 to 76. Parquet, Avro and ROW support
the full range. ORC cannot store decimals above precision 38.

Use the column's declared precision and scale for writes, keys and partition
values. Use `Datum::Decimal` through precision 38 and `Datum::Decimal256`
above it. Hive bucket hashing supports decimal keys up to precision 38.

## Map and Multiset Arrow Values

Paimon schemas can declare nullable MAP keys. Rust reads and writes MAP and
MULTISET values as Arrow `MapArray` with non-null entries and keys. A NULL key
in a data file or in a default that a write needs to apply returns an error.
Explicit MAP values with valid keys still work when the declared default
contains a NULL key. The map itself and its values can be NULL when allowed
by the schema. MULTISET counts are non-null `Int32` values.
Row, Avro, and Parquet retain their Java-compatible file encodings.

Dedicated `MAP<K, BLOB>` files also accept row writes and row-ID updates as
lists of key/value pairs. When the logical key is nullable, this input can
encode one NULL key per map using Java's `-1` key length. Reading such a map
as an Arrow `MapArray` still returns an error.

## Parquet Page Pruning

Parquet Page Index pruning is enabled by default. Set
`parquet.filter.columnindex.enabled=false` to avoid fine-grained range requests;
this may reduce request count while increasing bytes read. The option does not
change Page Index generation.

## Mosaic File Format

Mosaic data file reads and writes are available for ordinary Paimon tables. Set
`file.format=mosaic` when creating an append or primary-key table. Mosaic supports
scalar, array, and map columns; `ROW`, `MULTISET`, `VECTOR`, `VARIANT`, and `BLOB`
columns are unsupported, matching Java Paimon. Mosaic writes use Zstd compression.

The writer accepts `mosaic.num-buckets`, `file.block-size`, and a comma-separated
`mosaic.stats-columns` list. Statistics are included in manifest entries for the
selected columns and can prune files during scans. An empty list disables writer
statistics. For example:

```text
file.format = mosaic
file.compression = zstd
mosaic.num-buckets = 4
file.block-size = 128mb
mosaic.stats-columns = id,event_time
```

## FileIndexes for Append Writes

Ordinary append writes can generate Bitmap, Bloom Filter, and Range Bitmap indexes for supported
top-level columns using table options:

```text
file-index.bitmap.columns = category
file-index.bloom-filter.columns = id
file-index.bloom-filter.id.items = 100000
file-index.bloom-filter.id.fpp = 0.01
file-index.range-bitmap.columns = score
file-index.range-bitmap.score.chunk-size = 16kb
file-index.in-manifest-threshold = 500 B
```

Column lists are comma-separated. Bitmap supports `version` (currently `2` only)
and `index-block-size` per column. Bloom Filter supports `items` and `fpp`.
Range Bitmap writes Java V1 payloads and supports `chunk-size` per column
(0 through 2147483647 bytes). The default is `16kb`, except for Boolean,
TinyInt, and SmallInt, which default to `0b`. A chunk's first key is stored
in its header, so `0b` is valid and creates one dictionary chunk per distinct key.
Supported Range Bitmap types are Boolean, TinyInt, SmallInt, Int, BigInt,
Float, Double, Decimal (precision <= 18), Date, Time, Timestamp and
LocalZonedTimestamp (precision <= 6), and Char/VarChar/String.
Range Bitmap enables range predicate pruning through the existing file index
reader; it does not add TopN support.
For index types supported for writing, invalid columns, unsupported data types,
and invalid index options fail when creating the writer. Index types without a
writer (such as `bsi`) and all their options are ignored, so
these table properties do not prevent append writes.

When supported indexes are configured, each data file gets its own index.
The complete serialized index is embedded in the manifest when its size
is at most `file-index.in-manifest-threshold` (default `500 B`); larger indexes
are stored beside the data file as a `.index` sidecar. Indexed write failures
return an error. Failed preparation discards outputs from that invocation before
returning any messages. Files handed off by an earlier successful preparation
remain available, including after a later preparation or Paimon Table commit
exception. Explicit commit `abort` deletes newly written files only when the caller
knows those messages are uncommitted and will never be submitted. Never call it
when the Paimon Table commit outcome is unknown: publication can succeed even when
its response fails.

Set `commit.discard-duplicate-files=true` to skip data files already active in
the latest snapshot during an APPEND. This option defaults to `false`. Each
attempt checks file identifiers in the affected partitions, so a retry can
skip files published by another writer and still append the remaining files.
If all submitted data files are already active, the append still publishes a
snapshot with zero added rows.
Two files with the same name in different partitions or buckets are distinct.
The option does not deduplicate rows or change overwrite and compaction commits.

Snapshot publication never replaces an existing snapshot. The built-in local
filesystem stages a complete file before publishing it without replacement;
memory and supported object stores use conditional creation. A publication
conflict rebases the commit on the latest snapshot and retries. Backends without
atomic publication of a complete file must use a catalog-provided `SnapshotCommit`
with concurrency control; filesystem commits on those backends return an
unsupported I/O error. This includes COS conditional writes, which do not reliably
prevent overwrites on buckets that have ever enabled versioning, and position
writers such as ADLS and custom filesystem operators without conditional rename.
OSS conditional publication assumes the bucket uses its default versioning
configuration and has never enabled versioning.
Application storage providers can implement `FileIOProvider::write_atomic_if_not_exists`
to supply their own atomic publication primitive. FUSE routes use local staged
publication and require the mount to support publishing without replacement.
Storage failures never fall back to an unconditional snapshot write.
All concurrent writers, including writers from other engines, must use compatible
concurrency control.

Format Tables follow Java's two-phase publication: validation failures discard
staging only; append publication or partition-registration failures roll back new
targets; overwrite failures retain replacement targets after old data is removed.
Successfully registered append targets also survive a later abort. Cleanup attempts
every file, and a cleanup failure does not replace the original commit error.

`file-index.read.enabled` controls only reading, independently of index creation.
Existing files are not backfilled. Index generation is not supported for
primary-key writes, data-evolution writes, or dedicated Blob/Vector paths;
ordinary writer creation rejects supported index configuration on these paths.
COW and partial DataEvolution rewrites do not generate indexes. Nested indexes
and additional index types are not supported.

## Scalar Global Index Build Memory

BTree, Bitmap, and Multivalue global index builds stream projected Arrow batches
and sort serialized keys within `write-buffer-size` (default `256mb`), matching
Java's sort buffer configuration. This does not change index files or shard boundaries.
Set it as a table property or pass it through the index builder's `with_options`.

When keys exceed the sort buffer, the build writes temporary runs to the system
temporary directory and merges them pairwise. Temporary files are removed on
success, failure, or when cancelled work finishes. Allow local disk space for
serialized keys and merge output; a merge can temporarily retain both its inputs
and output. A single key larger than the sort budget returns `ResourceExhausted`.

The budget covers retained serialized sort keys and their row slots, not total
process RSS. The active Arrow batch, reader prefetch, format-writer state, two
merge keys and fixed I/O buffers have additional memory costs. FM indexes keep
their existing streaming writer and do not use this sort setting.

## Catalog Management

Paimon supports multiple catalog types. The `CatalogFactory` provides a unified way to create catalogs based on configuration options.

### Create a Catalog

The `CatalogFactory` automatically determines the catalog type based on the `metastore` option:

```rust
use paimon::{CatalogFactory, CatalogOptions, Options};

// Local filesystem (no credentials needed)
let mut options = Options::new();
options.set(CatalogOptions::WAREHOUSE, "/path/to/warehouse");
let catalog = CatalogFactory::create(options).await?;

// Amazon S3
let mut options = Options::new();
options.set(CatalogOptions::WAREHOUSE, "s3://bucket/warehouse");
options.set("s3.access-key-id", "your-access-key-id");
options.set("s3.secret-access-key", "your-secret-access-key");
options.set("s3.region", "us-east-1");
// Optional: configure retries for temporary S3 failures.
options.set("s3.retry.count", "10");
options.set("s3.retry.interval.millisecond", "500");
let catalog = CatalogFactory::create(options).await?;

// Alibaba Cloud OSS
let mut options = Options::new();
options.set(CatalogOptions::WAREHOUSE, "oss://bucket/warehouse");
// Omit both key options to use OpenDAL's credential chain, for example an ECS RAM role.
options.set("fs.oss.accessKeyId", "your-access-key-id");
options.set("fs.oss.accessKeySecret", "your-access-key-secret");
options.set("fs.oss.endpoint", "oss-cn-hangzhou.aliyuncs.com");
// Optional: configure retries for temporary OSS failures.
options.set("fs.oss.retry.count", "10");
options.set("fs.oss.retry.interval.millisecond", "500");
let catalog = CatalogFactory::create(options).await?;

// Tencent Cloud COS
let mut options = Options::new();
options.set(CatalogOptions::WAREHOUSE, "cosn://bucket/warehouse");
options.set("fs.cosn.userinfo.secretId", "your-secret-id");
options.set("fs.cosn.userinfo.secretKey", "your-secret-key");
options.set("fs.cosn.endpoint", "https://cos.ap-shanghai.myqcloud.com");
let catalog = CatalogFactory::create(options).await?;

// Azure Data Lake Storage Gen2
let mut options = Options::new();
options.set(CatalogOptions::WAREHOUSE, "abfs://filesystem@account.dfs.core.windows.net/warehouse");
options.set("azure.account-key", "your-account-key");
let catalog = CatalogFactory::create(options).await?;

// If you use the short form "abfs://filesystem/warehouse", set the endpoint explicitly:
// options.set("azure.endpoint", "https://account.dfs.core.windows.net");

// Huawei Cloud OBS
let mut options = Options::new();
options.set(CatalogOptions::WAREHOUSE, "obs://bucket/warehouse");
options.set("fs.obs.access.key", "your-access-key-id");
options.set("fs.obs.secret.key", "your-secret-access-key");
options.set("fs.obs.endpoint", "https://obs.cn-north-4.myhuaweicloud.com");
let catalog = CatalogFactory::create(options).await?;

// Google Cloud Storage
let mut options = Options::new();
options.set(CatalogOptions::WAREHOUSE, "gs://bucket/warehouse");
options.set("gcs.credential-path", "/path/to/service-account.json");
let catalog = CatalogFactory::create(options).await?;

// REST catalog
let mut options = Options::new();
options.set(CatalogOptions::METASTORE, "rest");
options.set(CatalogOptions::URI, "http://localhost:8080");
options.set(CatalogOptions::WAREHOUSE, "my_warehouse");
let catalog = CatalogFactory::create(options).await?;
```

Filesystem, JDBC and REST catalogs accept `table-default.<option>` settings.
For example, `options.set("table-default.file.format", "parquet")` sets
`file.format` for new tables that omit it. Explicit table options take precedence.
REST uses the catalog settings after merging the client and server configuration.
Changing these defaults leaves existing tables unchanged.

JDBC and REST catalogs support `Catalog::alter_view` and `Catalog::rename_view`.
Pass an ordered list of `paimon::catalog::ViewChange` values to change options,
set or clear a comment, or add, update or drop SQL dialects. The
`ignore_if_not_exists` flag only ignores a missing source view. A missing dialect
or a name already in use still causes an error.

Enable the `jdbc` feature to share a JDBC catalog with Java Paimon.
Rust connects to SQLite, MySQL or PostgreSQL through native drivers. No JVM is required.

```rust
let mut options = Options::new();
options.set("metastore", "jdbc");
options.set("uri", "jdbc:sqlite:/tmp/paimon.db");
options.set("warehouse", "/tmp/warehouse");
let catalog = CatalogFactory::create(options).await?;
```

For a server, use `jdbc:mysql://host:3306/db` or `jdbc:postgresql://host:5432/db`
with `jdbc.user` (or `jdbc.username`) and `jdbc.password`. The SQL database must already
exist. PostgreSQL's `currentSchema` selects the metadata schema. The catalog
initializes missing metadata tables. Use the same `catalog-key`
(default `jdbc`) and warehouse across clients. Separate catalog keys isolate SQL
rows, so use separate warehouses when tables with identical names must stay independent.

| Option | Default | Purpose |
| --- | --- | --- |
| `client-pool-size` | `2` | Maximum SQL connections. In-memory SQLite uses one connection. |
| `sync-all-properties` | `true` | Mirror options and key columns into `paimon_table_properties`. Reads always use the warehouse schema. |
| `lock.enabled` | enabled for object stores | Coordinate DDL and snapshot publication with Java through `paimon_distributed_locks`. Rust reserves lock keys in the SQL transaction. |
| `lock-acquire-timeout` | `8 min` | Maximum wait for a JDBC lock. |
| `lock-check-max-sleep` | `8 s` | Maximum pause between lock attempts. |

On MySQL, if the default property table exceeds InnoDB's key length limit,
Rust uses the shorter keys recommended for utf8mb4 (64 characters for
`catalog_key` and 194 for `property_key`). Existing tables are reused unchanged.

JDBC catalog operations target the main branch. Tables and views share a name
within a database. Dropping a table removes its warehouse directory.
External data and index directories outside the warehouse are retained.
As in Java, dropping a database with cascade removes SQL metadata and keeps
the warehouse files. SQL commits and warehouse file changes are separate
operations. If a commit fails after a schema is published, use
`JdbcCatalog::repair_table`, `repair_database` or `repair_catalog` to restore
registrations and properties from existing schema files.

Enable the `hive` feature to read Paimon tables registered in a Hive Metastore over plain Thrift.
Use `location-in-properties=true` when Hive stores the path in `paimon_location`.
Use `table$branch_dev` to read the `dev` branch. Primary/fallback scans are unsupported.
Hive cannot resolve BLOB views. Set `blob-view.resolve.enabled=false` on the table to read references.
Hive catalog DDL is unsupported. Use read-only storage credentials to prevent writes through returned tables.

```rust
let mut options = Options::new();
options.set("metastore", "hive");
options.set("uri", "thrift://hms:9083");
options.set("warehouse", "/path/to/warehouse");
let catalog = CatalogFactory::create(options).await?;
```

For a DLF REST catalog on ECS, RAM-role credentials can be rotated automatically:

```rust
let mut options = Options::new();
options.set(CatalogOptions::METASTORE, "rest");
options.set(CatalogOptions::URI, "https://your-dlf-endpoint");
options.set(CatalogOptions::WAREHOUSE, "your_catalog");
options.set(CatalogOptions::TOKEN_PROVIDER, "dlf");
options.set(CatalogOptions::DLF_REGION, "cn-hangzhou");
options.set(CatalogOptions::DLF_TOKEN_LOADER, "ecs");
options.set(CatalogOptions::DLF_TOKEN_ECS_ROLE_NAME, "your-ram-role");
options.set(CatalogOptions::DATA_TOKEN_ENABLED, "true");
let catalog = CatalogFactory::create(options).await?;
```

`dlf.token-loader=ecs` refreshes the credentials used to authenticate DLF
catalog requests. The role name is optional; when omitted, it is read from the
ECS metadata service. `data-token.enabled=true` separately enables temporary
credentials returned by the REST server for table data access. A loaded table
refreshes those credentials before expiration, so callers do not need to load
the table again. Static `dlf.access-key-id`, `dlf.access-key-secret`, and
`dlf.security-token` values are not rotated.

Teams in separate accounts may need the same read-only access to shared
reference data, such as product codes and exchange rates. Each team can use
its own instance role to assume a shared reader role. Workers can then use
temporary credentials without storing long-lived access keys.

To use the shared role, replace the `DLF_TOKEN_LOADER` and
`DLF_TOKEN_ECS_ROLE_NAME` lines above with the following settings before
creating the catalog. This requires `storage-oss`, enabled by default.

```rust
options.set(CatalogOptions::DLF_TOKEN_LOADER, "assume_role");
options.set(CatalogOptions::DLF_ROLE_ARN, "acs:ram::1234567890123456:role/reference-data-reader");
```

Grant the caller `sts:AssumeRole` for the target role, configure that role to
trust the caller, and grant the target role the required DLF API and data
permissions. The target role is always selected by `dlf.role-arn`.

- Omit both AccessKey options to use the ECS instance role through IMDSv2.
  Set `dlf.token-ecs-role-name` only to specify the attached source role.
- Supply both `dlf.access-key-id` and `dlf.access-key-secret` to use an AccessKey.
  A partial or blank pair fails validation. Omit `dlf.token-ecs-role-name` in this case.
  The loader never reads AccessKeys from the environment automatically.
  The `dlf_assume_role` Rust example reads them explicitly in the application.

Keep AccessKey options private. The Python binding refuses to pickle or restore
AssumeRole catalogs and tables containing inline keys, including keys read
from environment variables. This also applies when passing these options to
`Table.from_path` or `Table.from_resolved_schema`. Use ECS or construct the
catalog separately on each worker.

The loader selects the regional VPC endpoint for STS when it recognizes a
DLF VPC hostname. Otherwise, it uses the regional public STS endpoint.
Set `dlf.region` to specify the region explicitly, especially for a custom URI.
A blank `dlf.region` falls back to the URI for both DLF signing and STS.

To override the network and region for STS only, set `dlf.sts-endpoint`
to a regional hostname such as `sts-vpc.cn-hangzhou.aliyuncs.com` or an
HTTPS URL with no path other than an optional trailing slash.
STS and ECS metadata requests bypass environment proxies,
including `HTTPS_PROXY`. Ensure direct connectivity to the selected STS host.

The REST client keeps its catalog type when applying server configuration.
If either side specifies AssumeRole or a role option, the client also keeps its
own URI, host and authentication settings. The server cannot activate AssumeRole.
Other clients retain their usual authentication overrides. Settings such as
`prefix`, `data-token.enabled` and `dlf.oss-endpoint` still merge normally.

Catalog clients must set `token.provider=dlf`. Rust callers that construct
`DLFAuthProviderFactory::create_provider` or `DLFAssumeRoleTokenLoader::from_options`
directly may omit the provider. A conflicting provider is rejected.
Use `dlf.role-session-name` to identify a job in audit logs and `dlf.external-id`
when required by the role's trust policy. Omit token files and static STS tokens.

The DLF client caches the assumed session in memory and renews it on the first
request within five minutes of expiration. After temporary STS failures it retries
on subsequent requests with backoff. The old session remains usable only while
more than 30 seconds remain. While using cached credentials after a failed
refresh, the client logs the remaining lifetime and retry delay at most once
per minute per session. Permission errors fail immediately. Table storage
credentials issued by DLF still refresh independently.

With `storage-fs`, internal REST tables can access an existing FUSE mount:

```rust
options.set("fuse.enabled", "true");
options.set("fuse.root", "/mnt/warehouse");
options.set("fuse.mode", "pvfs");
options.set("fuse.validation-mode", "strict");
```

The default `pvfs` layout uses `<root>/<database>/<table>`; `raw` uses the URI
path beneath the root, excluding the scheme and authority. Original table URIs
remain in metadata and REST requests. The default `strict` validation checks the
default database's mount once per catalog; `warn` falls back to ordinary FileIO
when that mount is missing, and `none` skips validation. Mounted tables do not
request cloud data credentials. External tables keep their ordinary FileIO.

To read credentials managed by another process, use a local token file:

```rust
options.set(CatalogOptions::DLF_TOKEN_LOADER, "local_file");
options.set(CatalogOptions::DLF_TOKEN_PATH, "/path/to/token.json");
```

The JSON uses `AccessKeyId`, `AccessKeySecret`, optional `SecurityToken`, and
optional `Expiration`. Expiring credentials are reloaded before expiration.
For DLF authentication (`token.provider=dlf`), `DLF_TOKEN_PATH` provides a
fallback path when no token loader, token path, or inline AK/STS credentials are
configured. The same loader and refresh behavior apply. Unset or empty
environment values are ignored.

With `storage-jindo`, set `fs.oss.impl` to `jindo` to use an installed JindoSDK
for OSS reads and writes. Set `fs.jindo.library.path` unless the library is
available through `JINDOSDK_HOME` or `JINDOSDK_LIBRARY_PATH`. The Python binding
also discovers it from an installed `pyjindosdk` package. Writes require the
Jindo C object and multipart APIs, tested with `pyjindosdk==6.10.4`.
Jindo reads and writes share a request limit per OSS operator. The default is
8 requests per available CPU, up to 64. If the CPU count is unavailable, the
limit is 8. Set `fs.jindo.max.concurrent.reads` to a positive integer to override
the default based on network and JindoSDK connection capacity. JindoSDK state
initialized before `fork` cannot be reused in the child; use `spawn` or initialize
Jindo only after worker processes start.

With `storage-oss-cpp`, set `fs.oss.impl=cpp` and
`fs.oss.cpp.library.path` to the installed bridge library. This experimental
backend allows 8 concurrent requests per FileIO by default. Rebuild the bridge
for write support (ABI v3). ABI v2 remains usable for reads.
See the [build instructions and options](https://github.com/apache/paimon-rust/tree/main/integrations/oss-cpp).

Both SDKs support single and multipart uploads, conditional creation, directory
markers, copy and delete. Jindo streams copies through the multipart writer
because its C copy API cannot verify the final ETag. Both adapters reject
standalone `.` and `..` path components to keep object keys unambiguous.
Unfinished multipart writes are aborted on a best-effort basis. Configure a
bucket lifecycle rule to clean up uploads left by process failures.

For filesystem catalogs the OSS bucket must never
have had versioning enabled. OSS ignores `x-oss-forbid-overwrite` on buckets
with enabled or suspended versioning, so they require catalog-managed snapshot
commits. After an uncertain snapshot write, Paimon reads back the snapshot
to determine whether publication succeeded. Neither SDK adapter supports
atomic rename or presigning.

OpenDAL's built-in OSS service remains the default. Set `fs.oss.impl=legacy`
on the catalog to keep using it even when a REST data token selects `jindo`
or `cpp`. The token can still supply and refresh OSS credentials and the endpoint.

Supported metastore types:

| Metastore Type | Description                      |
|----------------|----------------------------------|
| `filesystem`   | Local or remote filesystem (default) |
| `rest`         | REST catalog server              |

### Local Disk Cache

Catalogs can cache immutable Paimon metadata and index file blocks on local
disk. The cache works with both filesystem and REST catalogs:

```rust
let mut options = Options::new();
options.set(CatalogOptions::WAREHOUSE, "s3://bucket/warehouse");
options.set(CatalogOptions::LOCAL_CACHE_ENABLED, "true");
options.set(CatalogOptions::LOCAL_CACHE_DIR, "/var/cache/paimon/worker-1");
options.set(CatalogOptions::LOCAL_CACHE_MAX_SIZE, "20 GiB");
options.set(CatalogOptions::LOCAL_CACHE_BLOCK_SIZE, "1 MiB");
options.set(
    CatalogOptions::LOCAL_CACHE_WHITELIST,
    "meta,global-index",
);
let catalog = CatalogFactory::create(options).await?;
```

| Option | Default | Description |
|--------|---------|-------------|
| `local-cache.enabled` | `false` | Enable catalog-scoped local block caching. |
| `local-cache.dir` | none | Optional base directory. When set, Paimon uses a persistent disk cache in a private versioned child directory; otherwise it uses memory. |
| `local-cache.shared` | `false` | Share disk blocks across processes on one node; requires `local-cache.dir` and `local-cache.max-size`. |
| `local-cache.max-size` | unlimited | Maximum cache size. Memory caches count payload bytes; disk caches count encoded bytes. Values accept byte units such as `512 MiB` or `20 GiB`. |
| `local-cache.high-priority-pool-ratio` | `0.25` | Fraction of a finite cache budget protected for `meta` and `global-index` blocks. Use `0` for a single LRU. |
| `local-cache.block-size` | `1 MiB` | Block size used for cached range reads. |
| `local-cache.whitelist` | `meta,global-index` | Comma-separated eligible types: `meta`, `global-index`, `bucket-index`, `data`, `structured-data`, and `file-index`, or `*` for all of them. |

Use `local-cache.whitelist=meta,global-index,structured-data` to cache data
blocks without dedicated BLOB, video, or vector-store files. `data` and `*`
retain their broader behavior.

The protected and regular LRUs share one total budget; either can use idle
capacity. Catalogs or processes sharing a disk cache must use the same ratio.

Each catalog owns its in-memory cache for the catalog's lifetime. Disk caches
are reused after process restarts. Cache keys include a catalog-configuration
fingerprint and the canonical storage object path, so catalogs can safely use
the same base directory without reading one another's entries. Runtime cache
read, write, validation, and eviction failures are fail-open: the original
storage remains the source of truth. Paimon mutable markers and temporary files
always bypass the cache; other eligible files rely on Paimon's immutable-file
convention. Cache managers using the same canonical directory in one process
share LRU, size accounting, and invalidation state; if their configured limits
differ, the smallest `local-cache.max-size` is used. Restart recovery runs on a
blocking worker, reads only block headers and file metadata, and validates
payload CRC lazily on the first hit. Without shared mode, use a separate
`local-cache.dir` per process.

To share disk blocks, set `local-cache.enabled=true`, `local-cache.shared=true`,
`local-cache.dir`, and `local-cache.max-size` consistently in same-UID processes
on one node. NFS, cross-node sharing, and catalog reuse after `fork` are
unsupported. After failed invalidation or rename, verify storage state and use
a fresh cache directory before resuming sharing. Allow disk headroom for up to
eight staged 1-MiB writes per cache instance beyond `local-cache.max-size`.

### In-memory metadata and global index caches

Each catalog owns three in-memory caches that serve all its tables. Each
cache has its own byte limit and LRU eviction order. Set the limits when
creating a catalog. A limit of `0` disables that cache.

| Catalog option | Default | Behavior |
| --- | --- | --- |
| `cache.global-index-metadata.max-size` | `32 MiB` | Limit global index footers and directories, FM partition metadata and R-tree branch pages. |
| `cache.global-index-content.max-size` | `128 MiB` | Limit decoded BTree and FM blocks, Bitmap/multivalue dictionary blocks and Roaring bitmaps, and R-tree leaf pages and row-ID bitmaps. |
| `cache.file-format-metadata.max-size` | `64 MiB` | Limit manifest bytes, parsed Parquet and ROW metadata and decoded BLOB indexes. |

The file-format cache can reuse manifest lists, manifests and index manifests
with immutable UUID names on static remote storage backends. This reuses
raw bytes within a catalog. Each scan still resolves its own snapshot and
applies its own filters. Local files, in-memory storage, dynamic providers
and backends with an explicit block cache keep their existing read policy.

The caches grow on demand. The default budgets add up to 224 MiB per
catalog. Any index family can use the full capacity of either index cache.
Reading many distinct data blocks cannot evict the index directories.
Bitmap and multivalue queries load matching Roaring bitmaps on demand.
These bitmaps share the content LRU with their dictionary blocks.
BLOB payloads are read on demand and stay outside the metadata cache.

When a Parquet row selection reads an entire immutable file in its
512 KiB footer request, the file-format metadata cache can also retain
those bytes within the same budget. This requires a storage namespace.
Whole-file bytes use only capacity left over by metadata. They are
evicted before parsed footers, even when the file was read recently.
Partial reads keep their original ranges, even on a cache miss.

Entries match by storage location, immutable file path and file size.
When a provider supplies no storage namespace, the in-memory caches use
the full path and size of each immutable data or index file. The local
block cache stays disabled for that provider. Parsed Parquet entries also
include the page index policies. Cache hits can skip a storage request,
so use a separate catalog for readers with different access permissions.

The separate `local-cache.shared` option controls disk block sharing across processes.

### Manage Databases

```rust
use paimon::Catalog; // import the trait
use std::collections::HashMap;

// Create a database
catalog.create_database("my_db", false, HashMap::new()).await?;

// List databases
let databases = catalog.list_databases().await?;

// Drop a database (cascade = true to drop all tables inside)
catalog.drop_database("my_db", false, true).await?;
```

### Manage Tables

```rust
use paimon::catalog::Identifier;
use paimon::spec::{DataType, IntType, VarCharType, Schema};

// Define a schema
let schema = Schema::builder()
    .column("id", DataType::Int(IntType::new()))
    .column("name", DataType::VarChar(VarCharType::string_type()))
    .build()?;

// Create a table
let identifier = Identifier::new("my_db", "my_table");
catalog.create_table(&identifier, schema, false).await?;

// List tables in a database
let tables = catalog.list_tables("my_db").await?;

// Get a table handle
let table = catalog.get_table(&identifier).await?;
```

### Generated-column metadata

A Java-created table stores each generated column's SQL expression in the
optional `generationExpression` property of its schema JSON.

```json
{
  "id": 3,
  "name": "event_year",
  "type": "INT",
  "generationExpression": "YEAR(event_time)"
}
```

Read the expression with `DataField::generation_expression()` in Rust or
`field.generation_expression()` in Python. Field copies, schema builders and
catalog round-trips preserve its text. Arrow fields use the metadata key
`paimon:generationExpression`. An absent or null expression denotes an
ordinary column and is omitted on serialization.

Rust reads the physical values stored in the column. Writers must supply those
values explicitly, including NULL where permitted. To define expressions or
compute omitted values, use a generation-capable engine such as Spark with
Paimon. Rust catalogs reject new generated definitions. DataFusion also rejects
`GENERATED ALWAYS AS` in table DDL and `SHOW CREATE TABLE` for a table with
generated columns. A persisted DataFusion view schema records projected
generated values as ordinary view columns.

When altering a table, Rust protects generated columns and their source columns
by field ID. Their names and types (including nullability) and the generation
expression must survive the change. If Rust cannot determine the dependencies,
it rejects renames, drops and type changes to existing columns. You can still
add ordinary columns, reorder columns and update comments or options that
preserve the protected definitions. Generated columns must be top-level and
cannot have a default value or serve as `rowkind.field`.

### Column defaults

The Rust filesystem catalog validates defaults with Java-compatible casts on
`CREATE` and column value-type changes. The Rust REST client applies the same
checks before submitting `CREATE`, and the catalog server handles `ALTER`
validation. For example, changing `BIGINT DEFAULT 2147483648` to `INT` fails
before a Rust catalog publishes a new schema. Java's collection literal syntax
requires the contents inside the delimiters to fit on one line.

Rust applies column defaults to NULL values on insert before partition and
bucket routing. The writer uses Java's interpretation
for valid defaults. For example, `TIME(3) DEFAULT '00:00:00.0005'` writes
`00:00:00.001`, including on an existing table with that default. A Format
Table with a persisted default that Java rejects still uses Rust's legacy
parser. This includes timestamp literals with an explicit offset. Updates and
retractions in primary-key changelogs preserve the values supplied by the
caller. Data Evolution upserts preserve the values used for matching.

## Reading a Table

Paimon Rust uses a scan-then-read pattern: first scan the table to produce splits, then read data from those splits as Arrow `RecordBatch` streams.

```rust
use futures::StreamExt;

// Get a table from the catalog
let table = catalog.get_table(&Identifier::new("my_db", "my_table")).await?;

// Create a read builder
let read_builder = table.new_read_builder();

// Step 1: Scan — produces a Plan containing DataSplits
let plan = {
    let scan = read_builder.new_scan();
    scan.plan().await?
};

// Step 2: Read — consumes splits and returns Arrow RecordBatches
let reader = read_builder.new_read()?;
let mut stream = reader.to_arrow(plan.splits())?;

while let Some(batch) = stream.next().await {
    let batch = batch?;
    println!("RecordBatch: {batch:#?}");
}
```

### Vector distance range search

Use `with_distance_range` on a single-vector column of a Data Evolution (DE)
table or a primary-key (PK) table configured for vector search. Both endpoints
are inclusive. For example, the following query excludes the nearest rows if
their squared L2 distance is less than 1 and returns up to ten of the remaining
matches per query.

```rust
use paimon::table::VectorDistanceRange;

let results = table
    .new_batch_vector_search_builder()
    .with_vector_column("embedding")
    .with_query_vectors(vec![vec![1.0, 0.0], vec![0.0, 1.0]])
    .with_distance_range(VectorDistanceRange::closed(1.0, 4.0)?)
    .with_limit(10)
    .execute()
    .await?;

let matches = table
    .new_vector_search_builder()
    .with_vector_column("embedding")
    .with_query_vector(vec![1.0, 0.0])
    .with_distance_range(VectorDistanceRange::at_most(4.0)?)
    .execute()
    .await?;
let rows = matches.new_read_builder().with_projection(&["id"]).read().await?;
```

Use `at_least(min)` for a lower bound alone. Bounds must be finite and use
the index metric's distance units. L2 uses squared Euclidean distance, cosine
uses one minus cosine similarity, and inner product uses the negative dot
product. Results carry the usual higher-is-better scores. Use `row_ids()?` for
DE results or `positions()?` for PK results. Batch results follow query order.
Raw files, IVF-Flat and exhaustive DiskANN scans with `diskann.raw-vector-encoding=f32`
use the same float32 distance calculations for all three metrics, including
cosine normalization. The reader compares each distance with the supplied
float64 bounds. Rounding can differ across CPU architectures.

When planning DE reads separately, call `with_distance_range` before
`new_scan()`. Range searches can need additional unindexed data. A range
plan can be reused with other vectors, endpoints and limits. Switching
between ordinary Top-K and range search requires a new DE plan. Replan
older serialized DE plans before a range read. They remain valid for Top-K.
Explicit split lists created with `VectorScanPlan::new` retain their exact
sources across serialization. Distributed DE range queries require workers
that support range tasks. Older workers reject these tasks.

Without a limit, the Rust builder materializes all matches in memory. A positive
limit keeps the best K within the range. The default search covers every
centroid shard and IVF list, uses exhaustive DiskANN search and checks eligible
unindexed files. PK search only considers compacted files above level 0.
For PK `ARRAY<FLOAT>` columns, each non-null array in an unindexed file
must match the configured vector dimension.
Set `vector-index.search-mode` to `fast` to search indexed data only.
Setting `centroid.nprobe`, `ivf.nprobe` or `diskann.l_search` can reduce recall.
Quantized indexes and DiskANN with float16 vectors use approximate distances,
so rows near a boundary can be included or missed. Top-K refinement factors
do not apply to range queries.

## Building from Source

```bash
git clone https://github.com/apache/paimon-rust.git
cd paimon-rust
cargo build
```

## Running Tests

```bash
# Unit tests
cargo test

# Integration tests (automatically extract the committed golden warehouse)
cargo test -p paimon-integration-tests
```
