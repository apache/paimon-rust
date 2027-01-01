# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import base64
import json
import os
import pickle
import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import pypaimon_rust
from pypaimon_rust import CommitMessage, PaimonCatalog
from pypaimon_rust.datafusion import SQLContext


def _table(path, partitioned=False, options=None, primary_key=False):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ddl = "CREATE TABLE paimon.db.t (id INT, pt INT"
    ddl += ", PRIMARY KEY (id))" if primary_key else ")"
    if partitioned:
        ddl += " PARTITIONED BY (pt)"
    if options:
        ddl += " WITH (" + ", ".join(f"'{k}' = '{v}'" for k, v in options.items()) + ")"
    ctx.sql(ddl)
    return PaimonCatalog({"warehouse": str(path)}).get_table("db.t")


def _write(writer, ids, partitions):
    writer.write_arrow(pa.record_batch(
        [ids, partitions], schema=pa.schema([("id", pa.int32()), ("pt", pa.int32())])
    ))


def _prepare(builder, ids, partitions, identifier=None):
    writer = builder.new_write()
    _write(writer, ids, partitions)
    return writer.prepare_commit() if identifier is None else writer.prepare_commit(True, identifier)


def _append(table, ids, partitions):
    builder = table.new_batch_write_builder()
    builder.new_commit().commit(_prepare(builder, ids, partitions))


def test_commit_validates_resolved_partition_directory_after_pickle(tmp_path):
    table = _table(tmp_path, partitioned=True)
    source = table.copy({"partition.default-name": "other"})
    builder = source.new_batch_write_builder()
    messages = pickle.loads(pickle.dumps(_prepare(builder, [1], [None])))
    with pytest.raises(ValueError, match="different bucket path"):
        table.new_batch_write_builder().new_commit().commit(messages)
    assert table.latest_snapshot() is None
    builder.new_commit().commit(messages)

    # The null marker has no effect on the path of a non-null partition.
    messages = _prepare(source.new_batch_write_builder(), [2], [42])
    table.new_batch_write_builder().new_commit().commit(messages)


@pytest.mark.parametrize("key", [
    "manifest.compression", "manifest.target-file-size", "manifest.target-size",
    "commit.timeout", "commit.max-retries", "commit.min-retry-wait", "commit.max-retry-wait",
    "data-evolution.row-id-conflict-rewrite.max-size", "data-evolution.enabled",
])
def test_invalid_dynamic_commit_options(tmp_path, key):
    table = _table(tmp_path).copy({key: "invalid"})
    for builder in (table.new_batch_write_builder(), table.new_stream_write_builder()):
        with pytest.raises(ValueError, match=key):
            builder.new_commit()


@pytest.mark.parametrize("options, message", [
    ({"sequence.field": "missing"}, "can not be found"),
    ({"sequence.field": "pt,pt"}, "defined repeatedly"),
    ({"sequence.field": "pt", "fields.pt.aggregate-function": "max"}, "aggregation on sequence"),
    ({"sequence.field": "pt", "merge-engine": "first-row"}, "FIRST_ROW"),
])
def test_dynamic_sequence_fields(tmp_path, options, message):
    table = _table(tmp_path, primary_key=True, options={"bucket": "1"}).copy(options)
    with pytest.raises(ValueError, match=message):
        table.new_read_builder().new_read().read([])
    for builder in (table.new_batch_write_builder(), table.new_stream_write_builder()):
        with pytest.raises(ValueError, match=message):
            builder.new_write()


def test_all_files_includes_level_zero_for_one_plan_and_respects_limit(tmp_path):
    table = _table(tmp_path, primary_key=True, options={
        "bucket": "1", "merge-engine": "first-row", "write-only": "true",
    })
    _append(table, [1], [2])
    _append(table, [1], [3])
    builder = table.new_read_builder()
    scan = builder.new_scan()
    assert not scan.plan().splits()
    files = [file for split in scan.plan(all_files=True).splits() for file in split.data_files()]
    assert [file.level for file in files] == [0, 0]
    assert not scan.plan().splits()
    assert not builder.new_scan().plan().splits()
    assert not builder.with_limit(0).new_scan().plan(all_files=True).splits()

    delta = table.copy({"scan.mode": "latest-delta"})
    assert len(delta.new_read_builder().new_scan().plan().splits()) == 1


def test_all_files_includes_pending_buckets_for_one_plan(tmp_path):
    table = _table(tmp_path, primary_key=True, options={"bucket": "-2"})
    _append(table, [1], [2])
    scan = table.new_read_builder().new_scan()
    assert not scan.plan().splits()
    split, = scan.plan(all_files=True).splits()
    assert split.bucket() == -2
    assert not scan.plan().splits()


def test_plan_pickle_and_direct_read(tmp_path):
    table = _table(tmp_path, partitioned=True)
    _append(table, [1, 2], [3, 4])
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    restored = pickle.loads(pickle.dumps(plan))
    assert restored.snapshot_id() == plan.snapshot_id() == 1
    assert restored.stats().manifest_entries_read == plan.stats().manifest_entries_read > 0
    assert [s.partition() for s in restored.splits()] == [s.partition() for s in plan.splits()]
    reader = builder.new_read()
    expected = reader.read(plan.splits(), ordered=True)
    assert reader.read(restored, ordered=True) == expected
    assert list(reader.read_arrow(restored, ordered=True)) == expected
    empty = pickle.loads(pickle.dumps(pypaimon_rust.Plan(1, [])))
    assert empty.snapshot_id() == 1
    assert reader.read(empty) == []


@pytest.mark.parametrize("threshold, storage", [("1mb", "EMBEDDED"), ("0 B", "FILE")])
def test_file_indexes_system_table(tmp_path, threshold, storage):
    table = _table(tmp_path, options={
        "file-index.bitmap.columns": "id", "file-index.in-manifest-threshold": threshold,
    })
    assert table.new_system_read("file_indexes").read().num_rows == 0
    _append(table, [1, 2], [3, 4])
    data, = table.new_system_read("files").read().to_pylist()
    row, = table.new_system_read("file_indexes").read().to_pylist()
    assert row["file_path"] == data["file_path"]
    root = "file:/warehouse%20space/t"
    logical = table._new_system_read_with_catalog_location("files", root)
    logical_path = logical.read().column("file_path")[0].as_py()
    assert logical_path.startswith(root + "/")
    view = table._new_system_read_with_catalog_location("file_indexes", root)
    view.with_filter({"method": "equal", "field": "file_path", "literals": [logical_path]})
    assert view.read().column("file_path").to_pylist() == [logical_path]
    assert row["record_count"] == 2
    assert row["index_type"] == "bitmap" and row["column_name"] == "id"
    assert row["storage_type"] == storage
    assert not row["is_empty"]
    assert 0 < row["index_size_in_bytes"] < row["index_container_size_in_bytes"]
    if storage == "EMBEDDED":
        assert row["index_file_path"] is None
    else:
        assert row["index_file_path"].endswith(".index")
        Path(row["index_file_path"]).unlink()
        scan = table.new_system_read("file_indexes")
        scan.with_filter({"method": "equal", "field": "bucket", "literals": [42]})
        assert scan.read().num_rows == 0
        with pytest.raises(OSError, match=r"\.index"):
            table.new_system_read("file_indexes").read()


def _roundtrip(messages):
    return [CommitMessage.deserialize(message.serialize()) for message in messages]


def _rows(table):
    reader = table.new_read_builder()
    batches = reader.new_read().read(reader.new_scan().plan().splits())
    return sorted(row["id"] for batch in batches for row in batch.to_pylist())


def _snapshot(table):
    return json.loads((Path(table.location()) / "snapshot" /
                       f"snapshot-{table.latest_snapshot().id}").read_text())


def test_public_api_separates_batch_and_stream(tmp_path):
    table = _table(tmp_path)
    assert not hasattr(table, "new_commit")
    assert not hasattr(table, "new_write_builder")
    for name in ("WriteBuilder", "TableWrite", "TableCommit"):
        assert not hasattr(pypaimon_rust, name)
        assert not hasattr(pypaimon_rust.datafusion, name)
    for factory in (table.new_batch_write_builder, table.new_stream_write_builder):
        for kwargs in ({"commit_user": "job"}, {"overwrite": True}):
            with pytest.raises(TypeError):
                factory(**kwargs)
    batch = table.new_batch_write_builder()
    stream = table.new_stream_write_builder()
    assert batch.with_commit_user("batch-job") is batch
    assert not hasattr(stream, "with_overwrite")
    for obj in (batch, stream, batch.new_commit(), stream.new_commit()):
        assert not hasattr(obj, "deserialize_commit_message")
    assert not hasattr(batch.new_commit(), "filter_and_commit")
    assert not hasattr(batch.new_commit(), "overwrite")
    for method in ("overwrite", "_overwrite", "truncate_table"):
        assert not hasattr(stream.new_commit(), method)
    with pytest.raises(TypeError):
        batch.new_commit().commit([], commit_identifier=1)
    with pytest.raises(TypeError):
        stream.new_commit().commit([])


def test_serialized_stream_commit_and_grouped_retry(tmp_path):
    table = _table(tmp_path)
    builder = table.new_stream_write_builder()
    assert builder.with_commit_user("python-job") is builder
    assert builder.commit_user() == "python-job"
    writer = builder.new_write()
    commit = builder.new_commit()
    _write(writer, [1], [10])
    first = _roundtrip(writer.prepare_commit(True, 7))
    commit.commit(7, first)
    _write(writer, [2], [20])
    second = _roundtrip(writer.prepare_commit(False, 8))
    _write(writer, [3], [30])
    third = _roundtrip(writer.prepare_commit(True, 9))
    restored = table.new_stream_write_builder().with_commit_user("python-job").new_commit()
    # Input order differs from commit order; count groups after filtering.
    assert restored.filter_and_commit({9: third, 7: first, 8: second}) == 2
    assert _rows(table) == [1, 2, 3]
    snapshot = _snapshot(table)
    assert snapshot["commitUser"] == "python-job"
    assert snapshot["commitIdentifier"] == 9
    assert restored.filter_and_commit({7: first, 8: second, 9: third}) == 0
    assert table.latest_snapshot().id == snapshot["id"]
    assert restored.filter_and_commit({}) == 0


@pytest.mark.parametrize("user", ["", "../job", "a/b"])
def test_invalid_stream_commit_user(tmp_path, user):
    builder = _table(tmp_path).new_stream_write_builder()
    original = builder.commit_user()
    with pytest.raises(ValueError):
        builder.with_commit_user(user)
    assert builder.commit_user() == original


def test_static_deserialize_checks_version_and_payload():
    # Java CommitMessageSerializer v14 fixture; no table or builder is needed.
    body = base64.b64decode(
        "AAAADAAAAAAAAAAAAAAAAAAAAAMAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAEAAAAAAAAABw=="
    )
    with pytest.raises(NotImplementedError, match="version"):
        CommitMessage.deserialize(body, version=13)
    for invalid in (b"", body[:-1], body + b"extra"):
        with pytest.raises(ValueError):
            CommitMessage.deserialize(invalid)
    message = CommitMessage.deserialize(body)
    assert message.is_empty()
    assert CommitMessage._non_empty_mask([message]) == [False]
    assert CommitMessage.non_empty([message]) == []
    assert CommitMessage.non_empty([message, object()]) is None
    assert message.partition() == bytes(12)
    assert (message.bucket(), message.total_buckets(), message.check_from_snapshot()) == (3, None, 7)
    # Replace one empty list in the Java fixture with a malformed file or index row.
    increment = 4 + len(message.partition()) + 4 + 1
    for offset in (increment, increment + 3 * 4):
        invalid = body[:offset] + struct.pack(">ii", 1, 3) + b"bad" + body[offset + 4:]
        with pytest.raises(ValueError):
            CommitMessage.deserialize(invalid)
    assert message.new_files_increment().is_empty()
    assert message.compact_increment().is_empty()
    assert type(message) is CommitMessage
    assert not hasattr(message, "target_path")
    restored = pickle.loads(pickle.dumps(message))
    assert restored.serialize() == message.serialize() == body
    with pytest.raises(ValueError, match="Prepared file-store"):
        restored.partition_fields()
    assert CommitMessage.deserialize(body, version=14).serialize() == body


def test_commit_increment_views_retain_java_index_metadata():
    # Captured from Java CommitMessageSerializer v14 with a deletion vector and a global index.
    body = base64.b64decode(
        "AAAADAAAAAAAAAAAAAAAAAAAAAMBAAAABQAAAAAAAAAAAAAAAAAAAAEAAADgAAAAAAAAAABEVgAAAAAAgmluZGV4AACFCQAA"
        "AAAAAAACAAAAAAAAAEgAAABAAAAACwAAAIgAAABIAAAAmAAAAAEAAAAAAAAAOAAAABAAAAAAAAAAAAAAAAwAAAAoAAAAAwAA"
        "AAAAAAAMAAAAAAAAAAIAAAAAAAAAZGF0YS5wYXJxdWV0AAAAAGZpbGU6L2luZGV4AAAAAAAAAAAAAAAAAAoAAAAAAAAAFAAA"
        "AAAAAAADAAAAAAAAABAAAAA4AAAAAQIAAAAAAIIDAAAAAAAAgQIAAAAAAAAAAQAAAAQAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAABAAAAAAAAAAc=")
    message = CommitMessage.deserialize(body)
    assert message.total_buckets() == 5
    assert message.written_files() == []
    assert message.added_index_count() == 1
    assert message.deleted_index_count() == 0
    assert message.compact_increment().is_empty()
    data = message.new_files_increment()
    assert isinstance(data, pypaimon_rust.DataIncrement)
    del message
    assert not data.is_empty()
    assert data.new_files() == data.deleted_files() == data.changelog_files() == []
    assert not data.deleted_index_files()
    index, = data.new_index_files()
    assert index.external_path() == "file:/index"
    dv = index.deletion_vectors_ranges()["data.parquet"]
    assert (dv.offset, dv.length, dv.cardinality) == (3, 12, 2)
    meta = index.global_index_meta()
    assert (meta.row_range_start, meta.row_range_end, meta.index_field_id) == (10, 20, 3)
    assert (meta.extra_field_ids, meta.index_meta, meta.source_meta) == ([1, 4], b"\x01\x02", b"\x03")


def test_deserialized_batch_commit_uses_target_builder(tmp_path):
    table = _table(tmp_path)
    messages = _roundtrip(_prepare(table.new_batch_write_builder(), [1], [10]))
    table.new_batch_write_builder().new_commit().commit(messages)
    assert _rows(table) == [1]


@pytest.mark.parametrize("overwrite", [False, True])
@pytest.mark.parametrize("properties", [None, {}, {"source": "capture", "label": "中文"}])
def test_batch_snapshot_properties(tmp_path, overwrite, properties):
    table = _table(tmp_path)
    _append(table, [1], [10])
    builder = table.new_batch_write_builder()
    if overwrite:
        builder.with_overwrite()
    messages = _roundtrip(_prepare(builder, [2], [20]))
    committer = builder.new_commit()
    committer.commit(messages, snapshot_properties=properties)
    snapshot = _snapshot(table)
    assert snapshot.get("properties") == (properties or None)
    assert snapshot["commitKind"] == ("OVERWRITE" if overwrite else "APPEND")
    assert _rows(table) == ([2] if overwrite else [1, 2])
    with pytest.raises(RuntimeError, match="one-time"):
        committer.commit(messages, snapshot_properties={"source": "retry"})
    assert _snapshot(table)["id"] == snapshot["id"]


def test_stream_snapshot_properties_are_per_checkpoint(tmp_path):
    table = _table(tmp_path)
    builder = table.new_stream_write_builder().with_commit_user("properties-job")
    committer = builder.new_commit()
    properties = {"checkpoint": "first"}
    for identifier, metadata in enumerate([properties, None, {}, {"checkpoint": "fourth"}], 1):
        messages = _prepare(builder, [identifier], [identifier * 10], identifier)
        committer.commit(identifier, messages, snapshot_properties=metadata)
        snapshot = _snapshot(table)
        assert snapshot["commitIdentifier"] == identifier
        assert snapshot.get("properties") == (metadata or None)
        if not metadata:
            assert "properties" not in snapshot
    properties["checkpoint"] = "changed"
    first = json.loads((Path(table.location()) / "snapshot" / "snapshot-1").read_text())
    assert first["properties"] == {"checkpoint": "first"}
    assert _rows(table) == [1, 2, 3, 4]


def test_empty_stream_snapshot_properties(tmp_path):
    table = _table(tmp_path)
    committer = table.new_stream_write_builder().with_commit_user("empty-job").new_commit()
    committer.commit(42, [], snapshot_properties={"source": "empty"})
    snapshot = _snapshot(table)
    assert snapshot["properties"] == {"source": "empty"}
    assert snapshot["totalRecordCount"] == 0
    assert snapshot["deltaRecordCount"] == 0
    committer.commit(43, [])
    assert "properties" not in _snapshot(table)


@pytest.mark.parametrize("overwrite", [False, True])
@pytest.mark.parametrize("serialized", [False, True])
def test_public_batch_commit_user_survives_serialization(tmp_path, overwrite, serialized):
    # Inspect the data commit's identity rather than a subsequent COMPACT.
    table = _table(tmp_path, primary_key=True, options={"bucket": "1", "write-only": "true"})
    _append(table, [1], [10])
    builder = table.new_batch_write_builder()
    assert builder.with_commit_user("python-batch-job") is builder
    if overwrite:
        builder.with_overwrite()
    messages = _prepare(builder, [2], [20])
    if serialized:
        messages = _roundtrip(messages)
    builder.new_commit().commit(messages)
    assert _rows(table) == ([2] if overwrite else [1, 2])
    snapshot = _snapshot(table)
    assert snapshot["commitUser"] == "python-batch-job"
    assert snapshot["commitIdentifier"] == 2**63 - 1


@pytest.mark.parametrize("user", ["", "../job", "a/b"])
def test_invalid_public_batch_commit_user_preserves_identity(tmp_path, user):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder().with_commit_user("python-batch-job")
    with pytest.raises(ValueError):
        builder.with_commit_user(user)
    builder.new_commit().commit(_prepare(builder, [1], [10]))
    assert _snapshot(table)["commitUser"] == "python-batch-job"
    assert _rows(table) == [1]


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('primary_key', [False, True])
@pytest.mark.parametrize('serialized', [False, True])
def test_explicit_abort_deletes_known_uncommitted_files(tmp_path, stream, primary_key, serialized):
    table = _table(tmp_path, primary_key=primary_key, options={'bucket': '1'} if primary_key else None)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    messages = _prepare(builder, [1], [10], 7 if stream else None)
    if serialized:
        messages = _roundtrip(messages)
    files = list(tmp_path.rglob("data-*.parquet"))
    assert files
    assert table.latest_snapshot() is None
    commit = builder.new_commit()
    # These messages have never been submitted and will not be committed.
    commit.abort(messages)
    commit.abort(messages)
    assert not any(file.exists() for file in files)
    assert table.latest_snapshot() is None
    assert _rows(table) == []


def test_batch_writer_and_commit_are_one_shot(tmp_path):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    _write(writer, [1], [10])
    messages = writer.prepare_commit()
    with pytest.raises(RuntimeError, match="one-time"):
        writer.prepare_commit()
    commit = builder.new_commit()
    commit.commit(messages)
    with pytest.raises(RuntimeError, match="one-time"):
        commit.commit(messages)
    with pytest.raises(RuntimeError, match="one-time"):
        commit.truncate_table()
    assert _rows(table) == [1]
    truncate = builder.new_commit()
    truncate.truncate_table()
    with pytest.raises(RuntimeError, match="one-time"):
        truncate.commit([])
    assert _rows(table) == []


@pytest.mark.parametrize("ignore", ["true", "false", "False", " on ", "off", "0", "yes"])
def test_batch_empty_commit_honors_option(tmp_path, ignore):
    table = _table(tmp_path, options={"snapshot.ignore-empty-commit": ignore})
    commit = table.new_batch_write_builder().new_commit()
    commit.commit([])
    assert (table.latest_snapshot() is None) == (ignore.strip().lower() in ("true", "on", "yes"))
    assert table.schema().options["snapshot.ignore-empty-commit"] == ignore
    with pytest.raises(RuntimeError, match="one-time"):
        commit.commit([])


def test_write_options_are_local_to_the_resolved_branch(tmp_path):
    table = _table(tmp_path)
    table.create_branch("dev")
    key = "row-tracking.partition-group-on-commit"
    view = table.copy({"branch": "dev", key: " off "})
    worker = pickle.loads(pickle.dumps(view))
    _append(worker, [1], [10])
    assert _rows(worker) == [1]
    assert worker.schema().options[key] == " off "
    assert table.latest_snapshot() is None
    with pytest.raises(ValueError, match=key):
        worker.copy({key: "invalid"}).new_batch_write_builder()


@pytest.mark.parametrize("backend,missing", [
    ("legacy", False), ("jindo", True), ("cpp", True), ("jindo", False), ("cpp", False)
])
@pytest.mark.parametrize("source", ["path", "catalog", "rest"])
def test_oss_writes_keep_resolved_backend_and_credentials(tmp_path, backend, missing, source):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    library = None
    if backend != "legacy":
        env = "PAIMON_JINDO_SDK_LIBRARY" if backend == "jindo" else "OSS_CPP_BRIDGE_LIBRARY"
        library = str(tmp_path / "missing.so") if missing else os.getenv(env)
        if not library:
            pytest.skip(f"Set {env} to test native uploads")
    uploads = {}

    class Store(BaseHTTPRequestHandler):
        def do_HEAD(self):
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self):
            if "list-type=2" in self.path or "prefix=" in self.path:
                body = b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>"
                self.send_response(200)
            elif self.path.endswith("/snapshot"):
                body = b'{"code":404,"message":"empty table","resourceType":"SNAPSHOT"}'
                self.send_response(404)
            else:
                body = b"<Error><Code>NoSuchKey</Code></Error>"
                self.send_response(404)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_PUT(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            uploads[self.path] = (self.headers.get("x-oss-security-token"), data)
            self.send_response(200)
            self.send_header("ETag", '"test"')
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    schema = _table(tmp_path, options={"write-only": "true"}).schema_json()
    # OpenDAL prefixes the bucket to the host, forming 127.0.0.1. The
    # native SDKs use path style, also making the selected backend observable.
    bucket, host = ("127", "0.0.1") if backend == "legacy" else ("bucket", "127.0.0.1")
    path = f"oss://{bucket}/db.db/t"
    with ThreadingHTTPServer(("127.0.0.1", 0), Store) as server:
        options = {
            "fs.oss.impl": backend,
            "fs.oss.endpoint": f"http://{host}:{server.server_port}",
            "fs.oss.region": "cn-hangzhou",
            "fs.oss.accessKeyId": "test-id",
            "fs.oss.accessKeySecret": "test-secret",
            "fs.oss.securityToken": "test-token",
        }
        if backend == "jindo":
            options["fs.jindo.library.path"] = library
            options["fs.oss.second.level.domain.enable"] = "true"
        elif backend == "cpp":
            options["fs.oss.cpp.library.path"] = library
            options["fs.oss.cpp.path-style"] = "true"
        if source == "path":
            table = pypaimon_rust.Table.from_resolved_schema(path, schema, options=options)
        elif source == "catalog":
            catalog = PaimonCatalog(dict(options, warehouse=f"oss://{bucket}"))
            table = catalog.table_from_resolved_schema("db.t", path, schema)
        else:
            response = dict(id="table-id", database="db", name="t", path=path,
                            schemaId=0, schema=json.loads(schema), isExternal=False)
            table = pypaimon_rust.Table.from_rest_response(
                json.dumps(response), database="db", table="t",
                rest_options={"uri": f"http://127.0.0.1:{server.server_port}", "warehouse": "warehouse",
                              "data-token.enabled": "true", "token.provider": "bear", "token": "test"},
                initial_data_token=(options, 4102444800000))
        thread = Thread(target=server.serve_forever, args=(0.01,), daemon=True)
        thread.start()
        try:
            for view in (table, pickle.loads(pickle.dumps(table))):
                if missing:
                    # A missing SDK must not silently route writes through a second catalog.
                    expected = "Jindo" if backend == "jindo" else "fs.oss.cpp.library.path"
                    with pytest.raises(ValueError, match=expected):
                        _prepare(view.new_batch_write_builder(), [1], [10])
                    with pytest.raises(ValueError, match=expected):
                        _prepare(view.new_stream_write_builder(), [2], [20], 1)
                    continue
                assert _prepare(view.new_batch_write_builder(), [1], [10])
                assert _prepare(view.new_stream_write_builder(), [2], [20], 1)
        finally:
            server.shutdown()
            thread.join()
    assert len(uploads) == (0 if missing else 4)
    assert all(key.startswith("/bucket/") == (backend != "legacy") for key in uploads)
    assert all(token == "test-token" and data.startswith(b"PAR1") for token, data in uploads.values())


def test_snapshot_lookups_preserve_order_gaps_and_branch(tmp_path):
    table = _table(tmp_path)
    _append(table, [1], [10])
    table.create_tag("base")
    table.create_branch("dev", "base")
    _append(table, [2], [20])
    assert table.latest_snapshot().id == 2
    assert table.latest_snapshot(branch="dev").id == 1
    assert table.list_snapshot_ids() == [1, 2]
    assert table.list_snapshot_ids(branch="dev") == [1]
    assert [s.id for s in table.list_snapshots(branch="dev")] == [1]
    snapshots = table.snapshots_by_id([2, 3, 1, 2], max_workers=2)
    assert [s.id if s else None for s in snapshots] == [2, None, 1, 2]
    assert table.snapshots_by_id([2], branch="dev") == [None]
    assert table.snapshots_by_id([]) == []
    with pytest.raises(ValueError, match="max_workers"):
        table.snapshots_by_id([1], max_workers=0)
    (Path(table.location()) / "snapshot" / "snapshot-1").write_text("{")
    with pytest.raises(ValueError, match="snapshot JSON invalid"):
        table.snapshots_by_id([1])


def test_stream_empty_checkpoint_is_recorded(tmp_path):
    table = _table(tmp_path, options={"snapshot.ignore-empty-commit": "true"})
    commit = table.new_stream_write_builder().with_commit_user("job").new_commit()
    commit.commit(1, [])
    assert _snapshot(table)["commitIdentifier"] == 1
    assert commit.filter_and_commit({3: [], 1: [], 2: []}) == 2
    assert _snapshot(table)["commitIdentifier"] == 3
    assert table.latest_snapshot().id == 3
    assert _rows(table) == []


@pytest.mark.parametrize("spec", [{}, {"pt": 999}])
def test_default_dynamic_overwrite_uses_touched_partitions(tmp_path, spec):
    table = _table(tmp_path, partitioned=True)
    _append(table, [1, 2], [10, 20])
    builder = table.new_batch_write_builder()
    assert builder.with_overwrite(spec) is builder
    builder.new_commit().commit(_roundtrip(_prepare(builder, [3], [10])))
    assert _rows(table) == [2, 3]
    table.new_batch_write_builder().with_overwrite().new_commit().commit([])
    assert _rows(table) == [2, 3]


@pytest.mark.parametrize("null_value", [None, "__DEFAULT_PARTITION__"])
def test_static_overwrite_and_empty_truncation(tmp_path, null_value):
    table = _table(tmp_path, partitioned=True, options={"dynamic-partition-overwrite": "FALSE"})
    _append(table, [1, 2, 3], [10, 20, None])
    builder = table.new_batch_write_builder().with_overwrite({"pt": 10})
    builder.new_commit().commit(_prepare(builder, [4], [10]))
    assert _rows(table) == [2, 3, 4]
    table.new_batch_write_builder().with_overwrite({"pt": null_value}).new_commit().commit([])
    assert _rows(table) == [2, 4]
    table.new_batch_write_builder().with_overwrite().new_commit().commit([])
    assert _rows(table) == []


def test_unpartitioned_empty_overwrite_truncates(tmp_path):
    table = _table(tmp_path)
    _append(table, [1], [10])
    table.new_batch_write_builder().with_overwrite().new_commit().commit([])
    assert _rows(table) == []


def test_explicit_none_disables_overwrite_and_context_is_copied(tmp_path):
    table = _table(tmp_path)
    _append(table, [1], [10])
    builder = table.new_batch_write_builder().with_overwrite()
    overwrite = builder.new_commit()
    builder.with_overwrite(None)
    builder.new_commit().commit(_prepare(builder, [2], [20]))
    assert _rows(table) == [1, 2]
    overwrite.commit([])
    assert _rows(table) == []


def test_prepared_message_pickle_keeps_partition_keys_and_callback_bounds(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    schema = dict(fields=[dict(id=0, name="id", type="INT NOT NULL"),
                          dict(id=1, name="pt", type="STRING NOT NULL")],
                  primaryKeys=["pt", "id"], partitionKeys=["pt"],
                  options={"bucket": "1", "data-file.path-directory": "data",
                           "custom.setting": "unrelated-table-option"})
    catalog.create_table("db.t", json.dumps(schema))
    table = catalog.get_table("db.t")
    writer = table.new_batch_write_builder().new_write()
    try:
        writer.write_arrow(pa.record_batch([pa.array([7, 9], type=pa.int32()), ["a/b%", "a/b%"]],
                                           names=["id", "pt"]))
        message, = writer.prepare_commit()
    finally:
        writer.close()

    body = message.serialize()
    state = pickle.dumps(message)
    assert b"unrelated-table-option" not in state
    restored = pickle.loads(state)
    for current in (message, restored):
        assert current.serialize() == body
        assert current.partition() == message.partition()
        pt, = current.partition_fields()
        assert (pt["name"], pt["type"]) == ("pt", "STRING NOT NULL")
        assert current.bucket_path().endswith("/data/pt=a%2Fb%25/bucket-0")
        file, = current.new_files_increment().new_files()
        written, = current.written_files()
        assert (written.file_name, written.row_count, written.file_size) == (file.file_name, 2, file.file_size)
        assert current.added_index_count() == current.deleted_index_count() == 0
        key, = file.key_stats.fields
        assert (key["name"], key["type"]) == ("id", "INT NOT NULL")
        assert file.min_key != file.max_key

    raw = CommitMessage.deserialize(body)
    assert raw.new_files_increment().new_files()[0].key_stats.fields is None

    contexts = []
    commit = table.new_batch_write_builder().new_commit()
    commit.add_commit_callback(contexts.append)
    commit.commit([restored])
    commit.close()
    entry, = contexts[0].commit_entries
    assert entry.file.key_stats.fields == [key]
    assert (entry.file.min_key, entry.file.max_key) == (file.min_key, file.max_key)
    assert entry.file.file_path == restored.bucket_path() + "/" + file.file_name


def test_imported_partition_cannot_commit_to_an_unpartitioned_table(tmp_path):
    source = _table(tmp_path / "source", partitioned=True)
    target = _table(tmp_path / "target", options={"data-file.path-directory": source.location() + "/pt=1"})
    messages = _roundtrip(_prepare(source.new_batch_write_builder(), [2], [1]))
    with pytest.raises(ValueError, match="partitioned schema"):
        target.new_batch_write_builder().new_commit().commit(messages)
    assert target.latest_snapshot() is None
    source.new_batch_write_builder().new_commit().commit(messages)
    assert _rows(source) == [2]


def test_static_deserialize_uses_committer_overwrite_mode(tmp_path):
    table = _table(tmp_path)
    _append(table, [1], [10])
    builder = table.new_batch_write_builder().with_overwrite()
    body = _prepare(builder, [2], [20])[0].serialize()
    # Model an external message carrying Java totalBuckets.
    flag_offset = 4 + int.from_bytes(body[:4], "big") + 4
    assert body[flag_offset] == 0
    body = body[:flag_offset] + bytes([1]) + (1).to_bytes(4, "big") + body[flag_offset + 1:]
    commit = builder.new_commit()
    message = CommitMessage.deserialize(body)
    assert message.serialize() == body
    commit.commit([message])
    assert _rows(table) == [2]


def test_overwrite_does_not_mutate_deserialized_message(tmp_path):
    table = _table(tmp_path, partitioned=True, options={"dynamic-partition-overwrite": "false"})
    _append(table, [1], [10])
    body = _prepare(table.new_batch_write_builder(), [2], [20])[0].serialize()
    flag_offset = 4 + int.from_bytes(body[:4], "big") + 4
    assert body[flag_offset] == 0
    body = body[:flag_offset] + bytes([1]) + (1).to_bytes(4, "big") + body[flag_offset + 1:]
    message = CommitMessage.deserialize(body)
    overwrite = table.new_batch_write_builder().with_overwrite({"pt": 10}).new_commit()
    with pytest.raises(ValueError, match="does not belong"):
        overwrite.commit([message])
    # A failed overwrite must not stamp the object with its operation mode.
    table.new_batch_write_builder().new_commit().commit([message])
    assert _rows(table) == [1, 2]


def test_failed_batch_commit_consumes_instance(tmp_path):
    table = _table(tmp_path, partitioned=True, options={"dynamic-partition-overwrite": "FALSE"})
    _append(table, [1], [10])
    builder = table.new_batch_write_builder().with_overwrite({"pt": 20})
    messages = _prepare(builder, [2], [10])
    commit = builder.new_commit()
    with pytest.raises(ValueError, match="does not belong"):
        commit.commit(messages)
    with pytest.raises(RuntimeError, match="one-time"):
        commit.commit(messages)
    assert _rows(table) == [1]
    assert len(list(tmp_path.rglob("data-*.parquet"))) == 2


def test_partition_truncation_matches_java_lifecycle(tmp_path):
    table = _table(tmp_path, partitioned=True)
    _append(table, [1, 2], [10, 20])
    commit = table.new_batch_write_builder().new_commit()
    with pytest.raises(ValueError, match="Partitions list cannot be empty"):
        commit.truncate_partitions([])
    commit.truncate_partitions([{"pt": 10}])
    assert _rows(table) == [2]
    # Java truncatePartitions does not consume the batch commit guard.
    commit.commit([])
    commit.truncate_partitions([{"pt": 20}])
    assert _rows(table) == []


@pytest.mark.parametrize("overwrite", [False, True])
def test_decimal_partition_precision_overflow_matches_java_null_spec(tmp_path, overwrite):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (id INT, pt DECIMAL(3, 0)) PARTITIONED BY (pt)
        WITH ('dynamic-partition-overwrite' = 'false')""")
    ctx.sql("INSERT INTO paimon.db.t (id, pt) VALUES (1, NULL), (2, 12)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    if overwrite:
        table.new_batch_write_builder().with_overwrite({"pt": "1000"}).new_commit().commit([])
    else:
        table.new_batch_write_builder().new_commit().truncate_partitions([{"pt": "1000"}])
    assert _rows(table) == [2]


def test_integer_partition_spec_accepts_java_unicode_digits(tmp_path):
    table = _table(tmp_path, partitioned=True)
    _append(table, [1, 2], [12, 13])
    table.new_batch_write_builder().new_commit().truncate_partitions([{"pt": "１２"}])
    assert _rows(table) == [2]


@pytest.mark.parametrize("spec", [{"id": 1}, {"pt": "bad"}, {"pt": True}])
def test_partition_spec_validation_precedes_mutation(tmp_path, spec):
    table = _table(tmp_path, partitioned=True)
    _append(table, [1], [10])
    snapshot_id = table.latest_snapshot().id
    with pytest.raises(ValueError):
        table.new_batch_write_builder().with_overwrite(spec)
    with pytest.raises(ValueError):
        table.new_batch_write_builder().new_commit().truncate_partitions([spec])
    assert table.latest_snapshot().id == snapshot_id
    assert _rows(table) == [1]


def test_recovery_checks_all_pending_files_before_any_commit(tmp_path):
    table = _table(tmp_path)
    builder = table.new_stream_write_builder().with_commit_user("job")
    first = _prepare(builder, [1], [10], 1)
    before = set(tmp_path.rglob("data-*.parquet"))
    second = _prepare(builder, [2], [20], 2)
    for path in set(tmp_path.rglob("data-*.parquet")) - before:
        path.unlink()
    with pytest.raises(ValueError, match="does not exist"):
        builder.new_commit().filter_and_commit({1: first, 2: second})
    assert table.latest_snapshot() is None


def test_recovery_skips_file_check_for_committed_checkpoints(tmp_path):
    table = _table(tmp_path)
    builder = table.new_stream_write_builder().with_commit_user("job")
    messages = _prepare(builder, [1], [10], 1)
    commit = builder.new_commit()
    commit.commit(1, messages)
    # Model retention after a later overwrite: a filtered checkpoint can reference expired files.
    for path in tmp_path.rglob("data-*.parquet"):
        path.unlink()
    assert commit.filter_and_commit({1: messages}) == 0
    assert table.latest_snapshot().id == 1


@pytest.mark.parametrize("operation", ["overwrite", "truncate"])
def test_empty_destructive_batch_operation_records_snapshot(tmp_path, operation):
    table = _table(tmp_path)
    builder = table.new_batch_write_builder()
    if operation == "overwrite":
        builder.with_overwrite().new_commit().commit([])
    else:
        builder.new_commit().truncate_table()
    assert _snapshot(table)["commitKind"] == "OVERWRITE"
    assert _rows(table) == []


@pytest.mark.parametrize("mode", ["batch", "stream"])
def test_close_writer_preserves_prepared_files(tmp_path, mode):
    table = _table(tmp_path)
    builder = getattr(table, f"new_{mode}_write_builder")()
    writer = builder.new_write()
    _write(writer, [1], [10])
    messages = writer.prepare_commit() if mode == "batch" else writer.prepare_commit(True, 1)
    writer.close()
    writer.close()
    with pytest.raises(RuntimeError, match="closed"):
        _write(writer, [2], [20])
    commit = builder.new_commit()
    if mode == "batch":
        commit.commit(messages)
    else:
        commit.commit(1, messages)
    commit.close()
    assert _rows(table) == [1]


def test_static_overwrite_accepts_java_numeric_partition_strings(tmp_path):
    table = _table(tmp_path, partitioned=True, options={"dynamic-partition-overwrite": "false"})
    _append(table, [1, 2], [10, 20])
    table.new_batch_write_builder().with_overwrite({"pt": "10"}).new_commit().commit([])
    assert _rows(table) == [2]


@pytest.mark.parametrize("bucket", [None, "1", "-2"])
def test_close_cleans_unprepared_output_but_preserves_prepared_files(tmp_path, bucket):
    options = {"target-file-size": "1 b", "write.parquet-buffer-size": "1 b"}
    if bucket is not None:
        options["bucket"] = bucket
    table = _table(tmp_path, options=options, primary_key=bucket is not None)
    builder = table.new_stream_write_builder()
    writer = builder.new_write()
    _write(writer, [1], [10])
    messages = writer.prepare_commit(True, 1)
    prepared_paths = set(tmp_path.rglob("*.parquet"))
    assert prepared_paths
    _write(writer, [2], [20])
    _write(writer, [3], [30])
    # Rolled files may still be closing in the background. close() must await
    # that work and clean outstanding output before we inspect the directory.
    writer.close()
    assert set(tmp_path.rglob("*.parquet")) == prepared_paths
    builder.new_commit().commit(1, messages)
    assert _snapshot(table)["totalRecordCount"] == 1
    assert [row["id"] for path in prepared_paths
            for row in pq.ParquetFile(path).read(columns=["id"]).to_pylist()] == [1]
    if bucket != "-2":
        assert _rows(table) == [1]


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('close', [False, True])
@pytest.mark.parametrize('bound_method', [False, True])
def test_commit_callback_owner_cycle_is_collected(tmp_path, stream, close, bound_method):
    import gc
    import weakref

    table = _table(tmp_path)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    commit = builder.new_commit()

    class Owner:
        def __init__(self, committer):
            self.committer = committer

        def __call__(self, context):
            pass

    owner = Owner(commit)
    reference = weakref.ref(owner)
    callback = owner.__call__ if bound_method else owner
    commit.add_commit_callback(callback)
    # Register more than one reference so GC traversal must count each edge.
    commit.add_commit_callback(callback)
    if close:
        commit.close()
    del callback, owner, commit
    gc.collect()
    assert reference() is None


@pytest.mark.parametrize('stream', [False, True])
def test_commit_callback_bridge_preserves_error_and_publication(tmp_path, stream):
    table = _table(tmp_path)
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    commit = builder.new_commit()
    seen = []
    error = LookupError('notification failed')

    def callback(context):
        assert isinstance(context, pypaimon_rust.CommitCallbackContext)
        assert context.snapshot.id == 1
        assert context.identifier == (7 if stream else (2 ** 63 - 1))
        assert len(context.commit_entries) == 1
        entry = context.commit_entries[0]
        assert isinstance(entry, pypaimon_rust.ManifestEntry)
        assert entry.kind == 0
        assert entry.total_buckets == -1
        assert entry.bucket == 0
        assert isinstance(entry.file, pypaimon_rust.DataFileMeta)
        assert entry.file.row_count == 1
        assert entry.file.file_name.endswith('.parquet')
        assert _rows(table) == [1]  # Re-enter the Native runtime during notification.
        seen.append(context)
        raise error

    commit.add_commit_callback(callback)
    messages = _prepare(builder, [1], [10], 7 if stream else None)
    with pytest.raises(LookupError) as raised:
        commit.commit(7, messages) if stream else commit.commit(messages)
    assert raised.value is error
    assert len(seen) == 1
    assert _rows(table) == [1]
    assert table.latest_snapshot().id == 1
    commit.close()


def test_commit_context_and_pinned_mutation_plan(tmp_path):
    table = _table(tmp_path, options={
        'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
    empty = table.new_read_builder().with_snapshot(None)
    builder = table.new_batch_write_builder()
    commit = builder.new_commit()
    ids = []
    commit.add_commit_callback(lambda context: ids.append(context.snapshot_id))
    commit.commit(_prepare(builder, [1, 2], [10, 20]))
    commit.close()
    assert ids == [1]
    plan = empty.new_scan().plan(all_files=True)
    assert plan.snapshot() is None and plan.snapshot_id() is None and len(plan) == 0
    captured = table.new_read_builder().with_snapshot(table.latest_snapshot())
    builder = table.new_batch_write_builder()
    builder.new_commit().commit(_prepare(builder, [3], [30]))
    plan = captured.new_scan().plan(all_files=True)
    assert plan.snapshot().id == plan.snapshot_id() == 1
    assert len(plan) == 1


@pytest.mark.parametrize("layout", ["partitioned", "external", "bucketed"])
def test_commit_callback_resolves_overwrite_paths(tmp_path, layout):
    options = {"bucket": "-1", "data-file.path-directory": "data"}
    if layout == "external":
        options = {"bucket": "-1", "data-file.external-paths": (tmp_path / "external").as_uri(),
                   "data-file.external-paths.strategy": "round-robin"}
    elif layout == "bucketed":
        options["bucket"] = "2"
        options["write-only"] = "true"
    table = _table(tmp_path.as_uri(), partitioned=layout != "bucketed",
                   primary_key=layout == "bucketed", options=options)
    _append(table, [1, 2], [10, 20])
    builder = table.new_batch_write_builder().with_overwrite()
    contexts = []
    commit = builder.new_commit()
    commit.add_commit_callback(contexts.append)
    commit.commit(_prepare(builder, [3, 4], [10, 20]))
    commit.close()
    context, = contexts
    entries = context.commit_entries
    if layout == "bucketed":
        assert {entry.bucket for entry in entries} == {0, 1}
    else:
        assert sorted(entry.kind for entry in entries) == [0, 0, 1, 1]
    for entry in entries:
        path = entry.file.file_path
        assert entry.partition_spec == dict(table.partition_spec(entry.partition))
        if layout == "external":
            assert path == entry.file.external_path
        else:
            assert path.startswith("file:/") and not path.startswith("file:///")
            parent = table.bucket_path(entry.partition, entry.bucket)
            assert "/data/" in parent
            assert path == parent + "/" + entry.file.file_name


def test_commit_callback_rejects_non_callable_before_publication(tmp_path):
    table = _table(tmp_path)
    commit = table.new_batch_write_builder().new_commit()
    with pytest.raises(TypeError, match='must be callable'):
        commit.add_commit_callback(42)
    assert table.latest_snapshot() is None


@pytest.mark.parametrize('stream', [False, True])
def test_public_commit_callback_retains_typed_core_context(tmp_path, stream):
    import gc

    table = _table(tmp_path, options={
        'row-tracking.enabled': 'true', 'data-evolution.enabled': 'true'})
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    if stream:
        builder.with_commit_user('callback-user')
    commit = builder.new_commit()
    contexts = []
    commit.add_commit_callback(contexts.append)
    assert not hasattr(commit, '_add_commit_callback')
    messages = _prepare(builder, [1, 2], [10, 20], 7 if stream else None)
    if stream:
        commit.commit(7, messages, snapshot_properties={'source': 'typed-callback'})
    else:
        commit.commit(messages, snapshot_properties={'source': 'typed-callback'})
    commit.close()
    del messages, builder, commit
    gc.collect()

    assert len(contexts) == 1
    context = contexts[0]
    assert isinstance(context, pypaimon_rust.CommitCallbackContext)
    assert isinstance(context.snapshot, pypaimon_rust.Snapshot)
    assert context.snapshot.id == 1
    assert context.snapshot.schema_id == 0
    assert context.snapshot.commit_identifier == context.identifier
    assert context.snapshot.next_row_id == 2
    assert context.snapshot.properties == {'source': 'typed-callback'}
    if stream:
        assert context.snapshot.commit_user == 'callback-user'
    entry = context.commit_entries[0]
    file = entry.file
    assert entry.partition_spec == {}
    assert file.file_path == table.bucket_path(entry.partition, entry.bucket) + "/" + file.file_name
    assert isinstance(entry.partition, bytes)
    assert file.row_count == 2
    assert file.file_size > 0
    assert file.first_row_id == 0
    assert file.min_sequence_number == file.max_sequence_number == 1
    assert file.schema_id == 0
    assert file.file_source == 0
    assert file.external_path is None
    assert file.write_cols is None
    assert isinstance(file.value_stats, pypaimon_rust.BinaryTableStats)
    assert file.value_stats.null_counts == [0, 0]
    assert file.value_stats.min_values != file.value_stats.max_values
    assert file.creation_time is not None
    assert file.delete_row_count == 0
    # Views are read-only; returned Python lists/maps cannot mutate core metadata.
    with pytest.raises(AttributeError):
        context.identifier = 99
    with pytest.raises(AttributeError):
        entry.kind = 1
    with pytest.raises(AttributeError):
        file.row_count = 99
    context.commit_entries.clear()
    file.extra_files.append('not-a-real-file')
    context.snapshot.properties['source'] = 'changed'
    assert len(context.commit_entries) == 1
    assert file.extra_files == []
    assert context.snapshot.properties == {'source': 'typed-callback'}
    assert _rows(table) == [1, 2]


def test_commit_prepared_snapshot_on_table_branch(tmp_path):
    table = _table(tmp_path)
    _append(table, [1], [2])
    snapshot = table.latest_snapshot()
    assert not table.commit_snapshot(None, snapshot)
    table.create_branch("dev")
    branch = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t$branch_dev")
    _append(table, [2], [3])
    following = table.latest_snapshot()
    assert not branch.commit_snapshot(None, following)
    assert branch.latest_snapshot() is None
    assert branch.commit_snapshot(None, snapshot)
    assert not branch.commit_snapshot(None, snapshot)
    assert branch.latest_snapshot().id == snapshot.id
    assert branch.commit_snapshot(snapshot.uuid, following)
    assert branch.latest_snapshot().id == following.id
    assert table.list_snapshot_ids() == [1, 2]
    historical = table.copy({"scan.snapshot-id": "1"})
    with pytest.raises(ValueError, match="historical"):
        historical.commit_snapshot(None, snapshot)


def test_prepared_snapshot_cannot_republish_expired_id(tmp_path):
    table = _table(tmp_path)
    _append(table, [1], [1])
    expired = table.latest_snapshot()
    _append(table, [2], [2])
    _append(table, [3], [3])
    directory = Path(table.location()) / "snapshot"
    for snapshot_id in (1, 2):
        (directory / f"snapshot-{snapshot_id}").unlink()
    (directory / "EARLIEST").write_text("3")

    assert not table.commit_snapshot(None, expired)
    assert table.list_snapshot_ids() == [3]
    assert (directory / "LATEST").read_text().strip() == "3"
    assert table.latest_snapshot().id == 3
    assert _rows(table) == [1, 2, 3]


def test_prepared_snapshot_requires_schema_on_target_branch(tmp_path):
    table = _table(tmp_path)
    table.create_branch("dev")
    branch = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t$branch_dev")
    change = json.dumps([dict(action="setOption", key="custom", value="v")])
    table.schema_manager().commit_changes(change)
    _append(table, [1], [2])
    snapshot = table.latest_snapshot()
    assert snapshot.id == 1
    assert snapshot.schema_id == 1
    assert branch.schema_manager().list_all_ids() == [0]

    with pytest.raises(ValueError, match="Branch 'dev' does not contain schema 1"):
        branch.commit_snapshot(None, snapshot)
    assert branch.latest_snapshot() is None
    assert branch.list_snapshot_ids() == []

    # The referenced schema must exist, but need not be the latest version.
    branch.schema_manager().commit_changes(change)
    branch.schema_manager().commit_changes(json.dumps([dict(action="setOption", key="custom", value="new")]))
    assert branch.schema_manager().list_all_ids() == [0, 1, 2]
    assert branch.commit_snapshot(None, snapshot)
    assert _rows(branch) == [1]


def test_prepared_snapshot_requires_existing_branch(tmp_path):
    table = _table(tmp_path)
    _append(table, [1], [2])
    missing = table.copy_with_resolved_schema(table.schema_json(), branch="missing")
    with pytest.raises(ValueError, match="Branch 'missing' does not exist"):
        missing.commit_snapshot(None, table.latest_snapshot())
    assert not list(tmp_path.rglob("branch-missing"))


@pytest.mark.parametrize("options,reason", [
    ({"query-auth.enabled": "true"}, "query-auth.enabled"),
    ({"type": "format-table"}, "Format Table"),
    ({"type": "iceberg-table"}, "iceberg-table"),
])
def test_prepared_snapshot_requires_writable_file_store(tmp_path, options, reason):
    table = _table(tmp_path)
    _append(table, [1], [2])
    schema = json.loads(table.schema_json())
    schema["options"].update(options)
    view = table.copy_with_resolved_schema(json.dumps(schema))
    with pytest.raises(NotImplementedError, match=reason):
        view.commit_snapshot(None, table.latest_snapshot())


def test_pickle_write_configuration(tmp_path):
    table = _table(tmp_path, partitioned=True)
    _append(table, [1, 2], [0, 1])
    batch = table.new_batch_write_builder().with_commit_user("batch").with_overwrite({"pt": 1})
    worker = pickle.loads(pickle.dumps(batch))
    assert worker.commit_user() == "batch"
    worker.new_commit().commit(_prepare(worker, [3], [1]))
    assert _rows(table) == [1, 3]
    stream = table.new_stream_write_builder().with_commit_user("stream")
    assert pickle.loads(pickle.dumps(stream)).commit_user() == "stream"


def test_fixed_builder_pickle_preserves_explicit_bucket_plan(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (id INT, pt INT, PRIMARY KEY (id, pt))
            PARTITIONED BY (pt) WITH ('bucket' = '-2', 'postpone.default-bucket-num' = '3')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    builder = table.new_postpone_fixed_bucket_write_builder().with_commit_user("fixed")
    plan = pa.record_batch([pa.array([1], type=pa.int32()), pa.array([7], type=pa.int32())],
                           names=["pt", "total_buckets"])
    builder.with_bucket_plan(plan)
    worker = pickle.loads(pickle.dumps(builder))
    assert worker.commit_user() == "fixed"
    messages = _prepare(worker, [1], [1])
    assert {message.total_buckets() for message in messages} == {7}
    worker.new_commit().commit(messages)
    assert _rows(table) == [1]


def test_branch_scoped_managers_return_native_metadata(tmp_path):
    from datetime import timedelta
    from pypaimon_rust import Consumer, Snapshot, TableSchema, Tag

    table = _table(tmp_path)
    _append(table, [1], [0])
    snapshots = table.snapshot_manager()
    snapshot = snapshots.get_latest_snapshot()
    assert snapshot.id == 1
    assert snapshots.list_snapshot_ids() == [1]
    assert snapshots.get_snapshots_batch([1, 2])[2] is None
    assert snapshots.read_latest_file() == "1"
    with table.new_snapshot_commit() as publisher:
        assert not publisher.commit(None, snapshot)
    tags = table.tag_manager()
    tags.create_tag(snapshot, "one")
    assert isinstance(snapshot, Snapshot)
    assert isinstance(tags.get_or_throw("one"), Tag)
    assert tags.get_or_throw("one").trim_to_snapshot() == snapshot
    with pytest.raises(ValueError, match="sub-microsecond"):
        tags.replace_tag(snapshot, "one", "1ns")
    assert tags.get("one").tag_time_retained is None
    tags.replace_tag(snapshot, "one", "1500 microseconds")
    tag = table.get_tag("one")
    assert tag.tag_time_retained == timedelta(microseconds=1500)
    assert tag.to_dict()["tagTimeRetained"] == 0.0015
    restored = pickle.loads(pickle.dumps(tag))
    assert isinstance(restored, Tag)
    assert restored.tag_create_time == tag.tag_create_time
    assert restored.tag_time_retained == tag.tag_time_retained
    assert restored.trim_to_snapshot() == snapshot
    branches = table.branch_manager(pinned=True)
    with pytest.raises(ValueError, match="branch head"):
        branches.create_branch("dev")
    with pytest.raises(ValueError, match="branch head"):
        branches.fast_forward("dev")
    branches.create_branch("dev", "one")
    _append(table, [2], [1])
    assert [s.id for s in snapshots.list_snapshots()] == [1, 2]
    assert snapshots.copy_with_branch("dev").list_snapshots() == [snapshot]
    schema = table.schema_manager()
    assert isinstance(schema.latest(), TableSchema)
    assert schema.copy_with_branch("dev").latest() == schema.get_schema(0)
    consumers = table.consumer_manager()
    consumers.with_branch("dev").reset_consumer("job", Consumer(2))
    assert consumers.consumer("job") is None
    dev = consumers.with_branch("dev")
    assert dev.consumer("job") == Consumer(2)
    assert dev.with_branch("dev").consumer("job").next_snapshot == 2
    consumers.reset_consumer("job", Consumer(5))
    assert dev.with_branch(None).consumer("job") == Consumer(5)
    logs = table.changelog_manager()
    logs.commit_changelog(snapshot, 1)
    assert list(logs.changelogs()) == [snapshot]
    assert logs.try_get_changelog(1) == snapshot
    with pytest.raises(FileNotFoundError):
        logs.try_get_changelog(2)
