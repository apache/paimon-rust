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

"""REST version management exposes typed core operations without Python work."""

import gzip
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import pickle
import threading
from urllib.parse import parse_qs, urlsplit
import zlib

import pytest

import pypaimon_rust as native
from pypaimon_rust import (
    CatalogError, FunctionChange, FunctionDefinition, Identifier, Instant, Model,
    ModelField, PaimonCatalog, ProviderModelDefinition, SemanticViewDefinition, Table,
)
from pypaimon_rust.datafusion import SQLContext


SNAPSHOT = dict(version=3, id=7, schemaId=2, baseManifestList="base", deltaManifestList="delta",
                commitUser="writer", commitIdentifier=1, commitKind="APPEND", timeMillis=123,
                uuid="snapshot-uuid", totalRecordCount=8, properties={"source": "test"},
                baseManifestListSize=321, deltaManifestListSize=0)

# PyPaimon encodes an empty resource list as null for classes on the classpath.
FILE_DEFINITION = {"type": "file", "fileResources": None, "language": "JAVA",
                   "className": "pkg.F", "functionName": "eval"}


@pytest.fixture
def transport(monkeypatch):
    for name in ("NO_PROXY", "no_proxy"):
        monkeypatch.setenv(name, "localhost,127.0.0.1")

    class Handler(BaseHTTPRequestHandler):
        def operation(self):
            size = int(self.headers.get("Content-Length", 0))
            body = json.loads(self.rfile.read(size)) if size else None
            self.server.requests.append((self.command, self.path, body))
            self.server.headers.append(self.headers)
            if not self.headers.get("x-acs-action"):
                assert self.headers["Authorization"] == "Bearer token"
            status, data = self.server.status, self.server.body
            if callable(data):
                status, data = data(urlsplit(self.path).path)
            if status is None:
                self.close_connection = True
                return
            if data is None and status == 200:
                path = urlsplit(self.path).path
                if path.endswith("/snapshot"):
                    data = {"snapshot": dict(snapshot=SNAPSHOT, recordCount=0, fileCount=2,
                                             fileSizeInBytes=123, lastFileCreationTime=456)}
                elif path.endswith("/tags"):
                    data = {"tags": ["z", "a", "z"], "nextPageToken": "next +/%一"}
                elif "/tags/" in path:
                    data = dict(tagName="release", snapshot=SNAPSHOT, tagCreateTime=123,
                                tagTimeRetained="2 d")
            output = data.encode() if isinstance(data, str) else json.dumps(data).encode()
            self.send_response(status)
            for name, value in self.server.response_headers.items():
                self.send_header(name, value)
            encoding = self.server.response_headers.get("Content-Encoding")
            if encoding:
                assert encoding in self.headers.get("Accept-Encoding", "")
                output = gzip.compress(output) if encoding == "gzip" else zlib.compress(output)
            self.send_header("Content-Length", str(len(output)))
            self.end_headers()
            self.wfile.write(output)

        do_GET = do_POST = do_DELETE = operation

        def do_CONNECT(self):
            self.server.requests.append((self.command, self.path, None))
            self.send_error(502)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.requests, server.status, server.body = [], 200, None
    server.headers = []
    server.response_headers = {}
    server.options = {
        "metastore": "rest", "uri": "http://127.0.0.1:%d" % server.server_port,
        "warehouse": "w", "prefix": "tenant", "token.provider": "bear", "token": "token",
    }
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        yield server, PaimonCatalog._from_options(server.options)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_typed_metadata_retains_snapshot_and_catalog_statistics(transport):
    server, native = transport
    snapshot = native.load_snapshot(("db.name", "table$branch_dev /一"))
    assert snapshot.snapshot.id == 7
    assert snapshot.snapshot.uuid == "snapshot-uuid"
    assert snapshot.snapshot.properties == {"source": "test"}
    assert (snapshot.record_count, snapshot.file_count, snapshot.file_size_in_bytes,
            snapshot.last_file_creation_time) == (0, 2, 123, 456)
    assert json.loads(snapshot.to_json())["snapshot"]["baseManifestList"] == "base"
    assert json.loads(snapshot.to_json())["snapshot"]["baseManifestListSize"] == 321
    assert json.loads(snapshot.to_json())["snapshot"]["deltaManifestListSize"] == 0
    tag = native.get_tag("db.table", "release")
    assert tag.tag_name == "release"
    assert tag.snapshot.id == 7
    assert tag.tag_create_time == 123
    assert tag.tag_time_retained == "2 d"
    assert json.loads(tag.to_json())["snapshot"]["properties"] == {"source": "test"}
    assert json.loads(tag.to_json())["snapshot"]["baseManifestListSize"] == 321
    assert json.loads(tag.to_json())["snapshot"]["deltaManifestListSize"] == 0
    # Direct catalog calls retain the lightweight, uncached REST contract.
    assert native.get_tag("db.table", "release").snapshot.id == 7
    paths = [urlsplit(path).path for _, path, _ in server.requests]
    assert sum(path.endswith("/tags/release") for path in paths) == 2
    assert not any(path.endswith("/tables/table") for path in paths)
    assert len(paths) == 3


def test_tag_page_uses_tuple_and_preserves_opaque_parameters(transport):
    server, native = transport
    page = native.list_tags_paged("db.table", 3, "next +/%一", "release +/%一")
    assert page == (["z", "a", "z"], "next +/%一")
    query = parse_qs(urlsplit(server.requests[0][1]).query)
    assert query == {"maxResults": ["3"], "pageToken": ["next +/%一"], "tagNamePrefix": ["release +/%一"]}


@pytest.mark.parametrize("instant,payload", [
    (Instant.snapshot(7), {"type": "snapshot", "snapshotId": 7}),
    (Instant.tag("release /一"), {"type": "tag", "tagName": "release /一"}),
])
@pytest.mark.parametrize("guard", [False, True])
def test_rollback_instants_and_guards_are_forwarded(transport, instant, payload, guard):
    server, native = transport
    server.body = "OK"
    kwargs = dict(from_snapshot=9, table_uuid="table-incarnation") if guard else {}
    native.rollback_to(("db.name", "table$branch_dev /一"), instant, **kwargs)
    expected = {"instant": payload}
    if guard:
        expected.update(fromSnapshot=9, tableId="table-incarnation")
    assert len(server.requests) == 1
    method, path, body = server.requests[0]
    assert method == "POST"
    assert path.endswith("/tables/table%24branch_dev+%2F%E4%B8%80/rollback")
    assert body == expected


@pytest.fixture
def rollback_table(transport, tmp_path):
    server, catalog = transport
    response = dict(id="main-id", database="db", name="t", schemaId=2, path=str(tmp_path),
                    isExternal=False, schema=dict(fields=[dict(id=0, name="id", type="INT")],
                                                  partitionKeys=[], primaryKeys=[], options={}))
    server.body = response
    table = catalog.get_table("db.t")
    server.requests.clear()
    server.body = None
    return server, table


def test_commit_prepared_snapshot_uses_rest_branch_identity(transport, tmp_path):
    server, catalog = transport
    branch = "t$branch_dev"
    snapshot = catalog.load_snapshot(("db", branch)).snapshot
    server.body = dict(id="dev-id", name=branch, schemaId=2, path=str(tmp_path), isExternal=False,
                       schema=dict(fields=[dict(id=0, name="id", type="INT")],
                                   partitionKeys=[], primaryKeys=[], options={}))
    table = catalog.get_table(("db", branch))
    server.requests.clear()
    server.body = {"success": True}
    statistics = [dict(spec={"day": "today"}, recordCount=3, fileSizeInBytes=32, fileCount=1,
                       lastFileCreationTime=123, totalBuckets=1)]
    assert table.commit_snapshot("base-uuid", snapshot, json.dumps(statistics))
    (method, path, body), = server.requests
    assert (method, path) == ("POST", "/v1/tenant/databases/db/tables/t%24branch_dev/commit")
    assert body["tableId"] == "dev-id"
    assert body["baseSnapshotUuid"] == "base-uuid"
    assert body["snapshot"]["uuid"] == "snapshot-uuid"
    assert body["statistics"] == statistics

    server.status, server.body = 403, {"message": "rejected"}
    with pytest.raises(CatalogError) as caught:
        table.commit_snapshot("base-uuid", snapshot)
    assert caught.value.code == 403
    assert len(server.requests) == 2


def test_commit_prepared_snapshot_rejects_another_branch_identity(rollback_table):
    server, main = rollback_table
    snapshot = main.latest_snapshot()
    other = main.copy_with_resolved_schema(main.schema_json(), branch="blue")
    server.requests.clear()
    with pytest.raises(ValueError, match="branch"):
        other.commit_snapshot(None, snapshot)
    assert not server.requests


def test_table_rollback_uses_copied_branch_identity(rollback_table):
    server, main = rollback_table
    blue = main.copy_with_resolved_schema(main.schema_json(), branch="blue")
    blue.rollback_to(Instant.tag("release"))
    main.rollback_to(Instant.snapshot(7))
    assert server.requests == [
        ("POST", "/v1/tenant/databases/db/tables/t%24branch_blue/rollback",
         {"instant": {"type": "tag", "tagName": "release"}}),
        ("POST", "/v1/tenant/databases/db/tables/t/rollback",
         {"instant": {"type": "snapshot", "snapshotId": 7}, "tableId": "main-id"}),
    ]


def test_table_rollback_timestamp_requires_catalog_snapshot(rollback_table, tmp_path):
    server, table = rollback_table
    snapshots = tmp_path / "snapshot"
    snapshots.mkdir()
    (snapshots / "snapshot-6").write_text(json.dumps(dict(SNAPSHOT, id=6, timeMillis=100)))
    # REST has already published snapshot 7, but only 6 is visible on disk.
    with pytest.raises(CatalogError) as missing:
        table.rollback_to_timestamp(123)
    assert missing.value.code == 404
    assert server.requests == [("GET", "/v1/tenant/databases/db/tables/t/snapshot", None)]

    (snapshots / "snapshot-7").write_text(json.dumps(SNAPSHOT))
    table.rollback_to_timestamp(123)
    assert server.requests[-1] == ("POST", "/v1/tenant/databases/db/tables/t/rollback",
                                   {"instant": {"type": "snapshot", "snapshotId": 7}, "tableId": "main-id"})


@pytest.mark.parametrize("operation", ["create_tag", "delete_tag", "rollback_to"])
@pytest.mark.parametrize("status", [400, 403, 409, 429, 500, 501, 503])
def test_failed_mutations_are_not_replayed(transport, operation, status):
    server, native = transport
    server.status, server.body = status, {"message": "rejected"}
    args = (Instant.snapshot(7),) if operation == "rollback_to" else ("release",)
    with pytest.raises(CatalogError) as caught:
        getattr(native, operation)("db.table", *args)
    assert caught.value.code == status
    assert len(server.requests) == 1


@pytest.mark.parametrize("operation,resource,name", [
    ("create_tag", "SNAPSHOT", "7"), ("create_tag", "TAG", "release"),
    ("get_tag", "TAG", "release"), ("delete_tag", "TAG", "release"),
    ("rollback_to", "SNAPSHOT", "7"), ("rollback_to", "TAG", "release"),
    ("rollback_to", "TABLE", "db.table"), ("list_tags_paged", "TABLE", "db.table"),
])
def test_structured_version_errors_preserve_missing_resource(transport, operation, resource, name):
    server, native = transport
    server.status = 409 if operation == "create_tag" and resource == "TAG" else 404
    server.body = dict(resourceType=resource, resourceName=name, message="missing")
    if operation == "rollback_to":
        args = (Instant.snapshot(7),)
    elif operation == "list_tags_paged":
        args = ()
    else:
        args = ("release",)
        if operation == "create_tag":
            args += (7,)
    with pytest.raises(CatalogError) as caught:
        getattr(native, operation)("db.table", *args)
    assert (caught.value.code, caught.value.resource_type, caught.value.resource_name) == (
        server.status, resource, name)
    assert len(server.requests) == 1


def test_native_tag_ignore_existing_is_the_core_catalog_contract(transport):
    server, native = transport
    server.status, server.body = 409, {"resourceType": "TAG", "resourceName": "release"}
    native.create_tag("db.table", "release", ignore_if_exists=True)
    assert len(server.requests) == 1


def test_model_metadata_round_trip_and_empty_page(transport):
    server, catalog = transport
    identifier = ("db/one", "model+#")
    definition = {"type": "provider", "provider": "custom", "providerModel": "v1",
                  "inputs": [{"name": "video", "dataType": "BLOB", "modality": "video"}],
                  "options": {"mode": "fast"}}
    request = {"name": identifier[1], "definition": definition}
    stored = dict(request, comment="returned by service")
    server.body = stored
    name = Identifier(*identifier)
    provider = ProviderModelDefinition("custom", "v1", [ModelField("video", "BLOB", "video")],
                                       options={"mode": "fast"})
    expected = Model(name, provider, "returned by service")
    result = catalog.create_model(name, Model(name, provider))
    assert result == catalog.get_model(identifier) == expected
    assert result.identifier == name and result.definition == provider
    assert result.definition.inputs[0].modality == "video"
    assert result.definition.outputs is None
    path = "/v1/tenant/databases/db%2Fone/models"
    assert server.requests == [("POST", path, request), ("GET", path + "/model%2B%23", None)]

    pages = iter([{"models": [], "nextPageToken": "a+b /"}, {"models": [stored], "nextPageToken": ""}])
    server.body = lambda _: (200, next(pages))
    assert catalog.list_models("db/one") == [expected]
    assert server.requests[2] == ("GET", path, None)
    assert parse_qs(urlsplit(server.requests[3][1]).query) == {"pageToken": ["a+b /"]}
    server.body = ""
    catalog.drop_model(identifier)
    assert server.requests[4:] == [("DELETE", path + "/model%2B%23", None)]


@pytest.mark.parametrize("tokens", [("a", "a"), ("a", "b", "a")])
def test_list_models_rejects_repeated_page_tokens(transport, tokens):
    server, catalog = transport
    page_tokens = iter(tokens)
    server.body = lambda _: (200, {"models": [], "nextPageToken": next(page_tokens, None)})

    with pytest.raises(CatalogError, match="model page token"):
        catalog.list_models("db")
    assert len(server.requests) == len(tokens)


def test_model_ignore_flags_return_stored_metadata_and_keep_database_errors(transport):
    server, catalog = transport
    name = Identifier("db", "m")
    model = Model(name, ProviderModelDefinition("custom", "v1", [ModelField("x", "INT")]))
    stored = {"name": "m", "definition": {
        "type": "provider", "provider": "custom", "providerModel": "v2",
        "inputs": [{"name": "x", "dataType": "INT"}]}}
    replies = iter([(409, {"resourceType": "MODEL"}), (200, stored)])
    server.body = lambda _: next(replies)
    assert catalog.create_model(name, model, ignore_if_exists=True).definition.provider_model == "v2"
    assert [req[0] for req in server.requests] == ["POST", "GET"]
    server.status, server.body = 404, {"resourceType": "MODEL", "resourceName": "m"}
    catalog.drop_model(name, ignore_if_not_exists=True)
    server.body = {"resourceType": "DATABASE", "resourceName": "db"}
    with pytest.raises(CatalogError) as caught:
        catalog.drop_model(name, ignore_if_not_exists=True)
    assert caught.value.resource_type == "DATABASE"


def test_model_validation_and_missing_resource(transport):
    server, catalog = transport
    field = ModelField("x", "INT")
    model = Model(Identifier("db", "m"), ProviderModelDefinition("custom", "v1", [field, field]))
    with pytest.raises(ValueError, match="duplicate field"):
        catalog.create_model("db.m", model)
    with pytest.raises(ValueError, match="must match"):
        catalog.create_model("db.other", model)
    for component in (".", ".."):
        with pytest.raises(ValueError):
            catalog.drop_model(("db", component))
        with pytest.raises(ValueError):
            catalog.list_models(component)
    assert server.requests == []
    server.status, server.body = 404, {"resourceType": "MODEL", "resourceName": "m"}
    with pytest.raises(CatalogError) as caught:
        catalog.drop_model("db.m")
    assert (caught.value.code, caught.value.resource_type, caught.value.resource_name) == (404, "MODEL", "m")
    assert len(server.requests) == 1


@pytest.mark.parametrize("function", ["sum", "product"])
def test_rename_preserves_overflow_policy(tmp_path, function):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    suffix = f"{function}.fail-on-overflow"
    schema = dict(fields=[dict(id=0, name="id", type="INT NOT NULL"), dict(id=1, name="v", type="INT")],
                  primaryKeys=["id"], partitionKeys=[],
                  options={"bucket": "1", "merge-engine": "aggregation",
                           "fields.v.aggregate-function": function, f"fields.v.{suffix}": "true"})
    catalog.create_table("db.t", json.dumps(schema))
    catalog.alter_table("db.t", json.dumps([dict(action="renameColumn", fieldNames=["v"], newName="amount")]))
    options = json.loads(catalog.get_table("db.t").schema_json())["options"]
    assert options[f"fields.amount.{suffix}"] == "true"
    assert f"fields.v.{suffix}" not in options


def test_filesystem_catalog_decodes_only_the_warehouse_uri(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for root, expected in [("file:relative%20path", tmp_path / "relative path"),
                           ((tmp_path / "absolute path").as_uri(), tmp_path / "absolute path"),
                           (str(tmp_path / "literal%20path"), tmp_path / "literal%20path")]:
        catalog = PaimonCatalog({"warehouse": root})
        assert catalog.options() == {"warehouse": root}
        assert not catalog.supports_version_management()
        assert catalog.get_database_path("d") == root + "/d.db"
        assert catalog.get_table_path("d.t$branch_dev") == root + "/d.db/t"
        catalog.create_database("d")
        assert (expected / "d.db").is_dir()


def _create_warehouse_pair(tmp_path, name, tables=("t",)):
    driver, worker = tmp_path / "driver", tmp_path / "worker"
    for value, cwd in enumerate((driver, worker), 1):
        cwd.mkdir()
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": str(cwd / name)})
        ctx.sql("CREATE SCHEMA paimon.d")
        for table in tables:
            ctx.sql(f'CREATE TABLE paimon.d."{table}" (v INT)')
            ctx.sql(f'INSERT INTO paimon.d."{table}" VALUES ({value})')
            (cwd / name / "d.db" / table / "payload").write_text(str(value))
    return driver, worker


@pytest.mark.parametrize("warehouse", [
    "relative path", "file:relative%20path", "./relative path", "file:./relative%20path",
])
def test_relative_warehouse_survives_worker_chdir(tmp_path, monkeypatch, warehouse):
    driver, worker = _create_warehouse_pair(tmp_path, "relative path")
    monkeypatch.chdir(driver)
    catalog = PaimonCatalog({"warehouse": warehouse})
    table = catalog.get_table("d.t")
    location = catalog.get_table_path("d.t")
    assert location == warehouse + "/d.db/t"
    payload = pickle.dumps(catalog)
    monkeypatch.chdir(worker)
    for current in (catalog, pickle.loads(payload), pickle.loads(pickle.dumps(catalog))):
        assert current.get_table("d.t").location() == table.location()
        io = current.file_io()
        with io.new_input_stream(current.get_table_path("d.t") + "/payload") as stream:
            assert stream.read() == b"1"
        with io.new_output_stream(location + "/marker") as stream:
            stream.write(b"driver")
        marker = driver / "relative path/d.db/t/marker"
        assert marker.read_bytes() == b"driver"
        assert not (worker / "relative path/d.db/t/marker").exists()
        marker.unlink()
        for other in (warehouse + "2/d.db/t/payload", warehouse + "/../outside"):
            with pytest.raises(ValueError, match="absolute"):
                io.exists(other)
        for path in (location, location.replace("./", "") + "/", location + "//", location + "/.",
                     location.replace("/d.db/", "//d.db/./")):
            resolved = current.table_from_resolved_schema("d.t", path, table.schema_json())
            assert resolved.location() == table.location()
            read = resolved.new_read_builder()
            batches = read.new_read().read(read.new_scan().plan().splits())
            assert [row for batch in batches for row in batch.to_pylist()] == [{"v": 1}]
        other = current.table_from_resolved_schema("d.t", "external/d.db/t", table.schema_json())
        assert other.location() == str(worker / "external/d.db/t")


@pytest.mark.parametrize("warehouse, table, spelling", [
    ("stage/../wh", "t", "t"),
    ("file:stage/../wh", "t", "t"),
    ("file:stage/../wh", "a+b", "a+b"),
    ("file:stage/../wh", "a+b", "a%2bb"),
])
def test_normalized_relative_warehouse_commits_on_driver(tmp_path, monkeypatch, warehouse, table, spelling):
    import pyarrow as pa

    def values(table):
        read = table.new_read_builder()
        batches = read.new_read().read(read.new_scan().plan().splits())
        return sorted(v for batch in batches for v in batch.column(0).to_pylist())

    identifier = ("d", table)
    # A worker may also have a table whose literal name is the escaped spelling.
    tables = {table, spelling}
    driver, worker = _create_warehouse_pair(tmp_path, "wh", tables)
    for cwd in (driver, worker):
        (cwd / "stage").mkdir()
        partition = cwd / f"wh/d.db/{table}/pt=a%2Fb"
        partition.mkdir()
        (partition / "payload").write_text(cwd.name)

    monkeypatch.chdir(driver)
    catalog = PaimonCatalog({"warehouse": warehouse})
    schema = catalog.get_table(identifier).schema_json()
    payload = pickle.dumps(catalog)
    monkeypatch.chdir(worker)
    catalog = pickle.loads(payload)
    path = catalog.get_table_path(identifier)
    normalized = os.path.normpath(path.rsplit("/", 1)[0] + "/" + spelling)
    restored = catalog.table_from_resolved_schema(identifier, normalized, schema)
    before = values(restored)
    builder = restored.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.record_batch({"v": pa.array([99], pa.int32())}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()

    def reopen(cwd, name=table):
        return PaimonCatalog({"warehouse": str(cwd / "wh")}).get_table(("d", name))

    assert (before, values(reopen(driver)), values(reopen(worker))) == ([1], [1, 99], [2])
    if spelling != table:
        assert values(reopen(driver, spelling)) == [1]
        assert values(reopen(worker, spelling)) == [2]
    io = catalog.file_io()
    for alias in {path, os.path.normpath(path), normalized, path.replace("stage/../", "")}:
        assert values(catalog.table_from_resolved_schema(identifier, alias, schema)) == [1, 99]
        with io.new_input_stream(alias + "/pt=a%2Fb/payload") as stream:
            assert stream.read() == b"driver"
        with io.new_output_stream(alias + "/pt=a%2Fb/marker") as stream:
            stream.write(b"driver")
        marker = driver / f"wh/d.db/{table}/pt=a%2Fb/marker"
        assert marker.read_bytes() == b"driver"
        assert not (worker / f"wh/d.db/{table}/pt=a%2Fb/marker").exists()
        marker.unlink()

    other = catalog.table_from_resolved_schema(identifier, f"stage/../other/d.db/{table}", schema)
    assert other.location() == str(worker / f"other/d.db/{table}")
    with pytest.raises(ValueError, match="absolute"):
        io.exists(f"other/d.db/{table}/payload")


@pytest.mark.parametrize("warehouse", [
    "./nested//warehouse", "file:./nested//warehouse", "file:stage/../nested/warehouse",
])
def test_relative_file_io_preserves_table_names(tmp_path, monkeypatch, warehouse):
    driver, worker = tmp_path / "driver", tmp_path / "worker"
    for cwd in (driver, worker):
        for name in ("t x", "t%20x"):
            directory = cwd / "nested/warehouse/d.db" / name
            directory.mkdir(parents=True)
            (directory / "payload").write_text(f"{cwd.name}/{name}")

    monkeypatch.chdir(driver)
    payload = pickle.dumps(PaimonCatalog({"warehouse": warehouse}))
    monkeypatch.chdir(worker)
    catalog = pickle.loads(payload)
    io = catalog.file_io()
    for name in ("t x", "t%20x"):
        location = catalog.get_table_path(("d", name))
        normalized = os.path.normpath(location)
        # Exercise native separators as well as URI-style separators on Windows.
        for path in {location, normalized, normalized.replace(os.sep, "/").replace("file:./", "file:")}:
            with io.new_input_stream(path + "/payload") as stream:
                assert stream.read() == f"driver/{name}".encode()
            with io.new_output_stream(path + "/marker") as stream:
                stream.write(name.encode())
            marker = driver / "nested/warehouse/d.db" / name / "marker"
            assert list(tmp_path.rglob("marker")) == [marker]
            assert marker.read_text() == name
            marker.unlink()


def test_relative_warehouse_does_not_capture_remote_uri(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    catalog = PaimonCatalog({"warehouse": "wh"})
    catalog.create_database("d")
    schema = dict(fields=[dict(id=0, name="v", type="INT")], primaryKeys=[], partitionKeys=[], options={})
    catalog.create_table("d.t", json.dumps(schema))
    uri = "s3://bucket/../../wh/d.db/t"
    table = catalog.get_table("d.t")
    restored = catalog.table_from_resolved_schema("d.t", uri, table.schema_json())
    assert restored.location() == uri
    target = tmp_path / "wh/d.db/t"
    (target / "payload").write_bytes(b"local")
    io = catalog.file_io()
    with pytest.raises(ValueError, match="non-file URI"):
        io.new_input_stream(uri + "/payload")
    with pytest.raises(ValueError, match="non-file URI"):
        io.new_output_stream(uri + "/marker")
    assert not (target / "marker").exists()


@pytest.mark.parametrize("root, tail", [
    ("wh", "stage/.."), ("file:wh", "stage/.."),
    ("file:wh", "tmp/%2e%2e"), ("file:wh", "tmp.db/sub/%2e%2e/%2e%2e"),
    (None, "tmp/%2e%2e"), (None, "tmp.db/sub/%2e%2e/%2e%2e"),
])
def test_file_io_warehouse_file_after_parent_segment(tmp_path, monkeypatch, root, tail):
    monkeypatch.chdir(tmp_path)
    alias = root or (tmp_path / "wh").as_uri()
    warehouse = f"{alias}/{tail}"
    catalog = PaimonCatalog({"warehouse": warehouse})
    io = catalog.file_io()
    for suffix in ("", "/d.db/t/pt=a%2Fb"):
        target = tmp_path / ("wh" + suffix)
        target.mkdir(parents=True)
        (target / "payload").write_bytes(b"payload")
        path = catalog.get_table_path("d.t") + "/pt=a%2Fb" if suffix else warehouse
        for prefix in {path, alias + suffix, path.replace("file:wh", "file:./wh"), path.replace("%2e", "%2E")}:
            with io.new_input_stream(prefix + "/payload") as stream:
                assert stream.read() == b"payload"
            with io.new_output_stream(prefix + "/marker") as stream:
                stream.write(b"marker")
            assert (target / "marker").read_bytes() == b"marker"
            (target / "marker").unlink()
    if root is not None:
        with pytest.raises(ValueError, match="absolute"):
            io.exists(warehouse + "/../outside")


@pytest.mark.parametrize("warehouse, alias", [
    ("file:./wh", "file:wh"),
    ("file:stage/../wh", "file:wh"),
    ("file:stage/../wh%2Bx", "wh%2bx"),
    ("file:wh%2Fsub", "file:wh%2fsub"),
    ("file:wh%2Fsub", "file:wh/sub"),
    ("file:%77h", "file:wh"),
    pytest.param(r".\wh\sub", "wh/sub", marks=pytest.mark.skipif(os.name != "nt", reason="Windows paths")),
])
def test_relative_warehouse_aliases(tmp_path, monkeypatch, warehouse, alias):
    schema = json.dumps(dict(fields=[dict(id=0, name="v", type="INT")],
                             primaryKeys=[], partitionKeys=[], options={}))
    for side in ("driver", "worker"):
        cwd = tmp_path / side
        cwd.mkdir()
        monkeypatch.chdir(cwd)
        catalog = PaimonCatalog({"warehouse": warehouse})
        catalog.create_database("d")
        catalog.create_table(("d", "a+b"), schema)
        table = catalog.get_table(("d", "a+b"))
        with table.file_io().new_output_stream(table.location() + "/payload") as stream:
            stream.write(side.encode())
        if side == "driver":
            payload = pickle.dumps(catalog)
            document = table.schema_json()
            location = table.location()

    catalog = pickle.loads(payload)
    path = alias + ("/d.db/a%2bb" if alias.startswith("file:") else "/d.db/a+b")
    restored = catalog.table_from_resolved_schema(("d", "a+b"), path, document)
    assert restored.location() == location
    for io, root in ((catalog.file_io(), path), (restored.file_io(), restored.location())):
        with io.new_input_stream(root + "/payload") as stream:
            assert stream.read() == b"driver"
        with io.new_output_stream(root + "/marker") as stream:
            stream.write(b"driver")
        marker, = tmp_path.rglob("marker")
        assert marker.is_relative_to(tmp_path / "driver")
        assert marker.read_bytes() == b"driver"
        marker.unlink()


def test_catalog_ddl_and_resolved_filesystem_table(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("d")
    with pytest.raises(NotImplementedError, match="not supported"):
        catalog.alter_database("d", [], {"key": "value"})
    assert catalog.get_database("d") == {}
    schema = dict(fields=[dict(id=0, name="v", type="INT")], primaryKeys=[],
                  partitionKeys=[], options={"bucket": "-1"})
    catalog.create_table(("d", "t"), json.dumps(schema))
    original = catalog.get_table("d.t")
    for system in ("d.t$snapshots", "d.t$branch_dev$snapshots"):
        assert catalog.get_table_path(system) == original.location()
        with pytest.raises(ValueError, match="system-table"):
            catalog.drop_table(system)
    document = json.loads(original.schema_json())
    assert (document["id"], document["highestFieldId"]) == (0, 0)
    with pytest.raises(CatalogError) as conflict:
        catalog.create_table("d.t", json.dumps(schema))
    assert (conflict.value.code, conflict.value.resource_type) == (409, "TABLE")
    catalog.alter_table("d.t", json.dumps([dict(action="setOption", key="a", value="b")]))
    assert json.loads(catalog.get_table("d.t").schema_json())["id"] == 1
    restored = catalog.table_from_resolved_schema("d.t", original.location(), original.schema_json())
    assert json.loads(restored.schema_json()) == document
    assert catalog.rename_table("d.absent", "missing.t", ignore_if_not_exists=True) is None
    with pytest.raises(CatalogError) as missing:
        catalog.rename_table("d.absent", "missing.t")
    assert (missing.value.code, missing.value.resource_type) == (404, "TABLE")
    with pytest.raises(CatalogError) as missing:
        catalog.rename_table("d.t", "missing.t")
    assert (missing.value.code, missing.value.resource_type) == (404, "DATABASE")
    catalog.rename_table("d.t", "d.u")
    assert catalog.list_tables("d") == ["u"]
    catalog.drop_table("d.u")
    catalog.drop_database("d")
    with pytest.raises(CatalogError) as missing:
        catalog.get_database("d")
    assert (missing.value.code, missing.value.resource_type) == (404, "DATABASE")


def test_jdbc_catalog_round_trip(tmp_path):
    import sqlite3

    import pyarrow as pa

    db = tmp_path / "catalog.db"
    options = {"metastore": "jdbc", "uri": f"jdbc:sqlite:{db}",
               "warehouse": (tmp_path / "warehouse space").as_uri(),
               "catalog-key": "test", "lock.enabled": "true"}
    catalog = PaimonCatalog(options)
    catalog.create_database("d", properties={"owner": "alice"})
    catalog.alter_database("d", ["owner"], {"comment": "shared"})
    assert catalog.get_database("d")["comment"] == "shared"
    fields = [{"id": 0, "name": "id", "type": "INT"}]
    catalog.create_table("d.t", json.dumps(dict(fields=fields, primaryKeys=[],
                                                partitionKeys=[], options={"bucket": "-1"})))
    table = catalog.get_table("d.t")
    assert table.location() == catalog.get_table_path("d.t") == options["warehouse"] + "/d.db/t"
    assert catalog.file_io().exists(str(tmp_path / "warehouse space" / "d.db" / "t"))
    write = table.new_batch_write_builder()
    writer = write.new_write()
    try:
        writer.write_arrow(pa.record_batch({"id": pa.array([1, 2], pa.int32())}))
        write.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    reloaded = PaimonCatalog(options)
    reloaded.alter_table("d.t", json.dumps([dict(action="setOption", key="k", value="v")]))
    resolved = reloaded.table_from_resolved_schema("d.t", table.location(), table.schema_json())
    restored = pickle.loads(pickle.dumps(table))
    for captured in (resolved, restored):
        assert captured.location() == table.location()
        assert json.loads(captured.schema_json())["id"] == 0
    read = restored.new_read_builder()
    batches = read.new_read().read_arrow(read.new_scan().plan().splits())
    assert [v for batch in batches for v in batch.column(0).to_pylist()] == [1, 2]
    change = json.dumps([dict(action="setOption", key="k", value="updated")])
    historical = pickle.loads(pickle.dumps(resolved.copy({"scan.snapshot-id": "1"})))
    with pytest.raises(ValueError, match="historical"):
        historical.schema_manager().commit_changes(change)
    restored.schema_manager().commit_changes(change)
    with sqlite3.connect(db) as connection:
        assert connection.execute(
            "SELECT property_value FROM paimon_table_properties WHERE catalog_key='test' "
            "AND database_name='d' AND table_name='t' AND property_key='k'"
        ).fetchone() == ("updated",)
    assert reloaded.list_partitions_paged("d.t", -1, "ignored")[1] is None
    catalog.create_view("d.v", json.dumps(dict(fields=fields, query="SELECT id FROM d.t")))
    assert reloaded.list_views_paged("d", 1) == (["v"], None)
    catalog.alter_view("d.v", json.dumps([
        dict(action="updateComment", comment="active"),
        dict(action="addDialect", dialect="spark", query="SELECT 1"),
        dict(action="updateDialect", dialect="spark", query="SELECT 2"),
    ]))
    with pytest.raises(CatalogError) as duplicate:
        catalog.alter_view("d.v", json.dumps([
            dict(action="updateComment", comment=None),
            dict(action="addDialect", dialect="spark", query="SELECT 3"),
        ]), ignore_if_not_exists=True)
    assert (duplicate.value.code, duplicate.value.resource_type, duplicate.value.resource_name) == (
        409, "DIALECT", "spark"
    )
    catalog.rename_view("d.v", "d.renamed")
    stored = json.loads(reloaded.get_view("d.renamed"))["schema"]
    assert stored["query"] == "SELECT id FROM d.t"
    assert stored["comment"] == "active"
    assert stored["dialects"] == {"spark": "SELECT 2"}
    reloaded.drop_view("d.renamed")
    reloaded.drop_table("d.t")
    with pytest.raises(CatalogError) as missing:
        table.schema_manager().commit_changes(change)
    assert missing.value.code == 404
    reloaded.drop_database("d")


def test_jdbc_catalog_checks_operations_before_lookup(tmp_path):
    options = {"metastore": "jdbc", "uri": f"jdbc:sqlite:{tmp_path}/catalog.db",
               "warehouse": str(tmp_path / "warehouse")}
    catalog = PaimonCatalog(options)
    for method, args in [("rename_branch", ("dev", "v2")), ("rename_tag", ("old", "new")),
                         ("replace_tag", ("tag", 1))]:
        with pytest.raises(NotImplementedError, match=method):
            getattr(catalog, method)("db.missing", *args)
    with pytest.raises(ValueError, match="scan.fallback-branch"):
        PaimonCatalog({**options, "scan.fallback-branch": "dev"}).get_table("db.missing")


def test_jdbc_table_and_view_share_legacy_database_lock(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    import os
    import uuid

    # Run against InnoDB or PostgreSQL by supplying a dedicated test database.
    uri = os.getenv("PAIMON_TEST_JDBC_URI", f"jdbc:sqlite:{tmp_path}/catalog.db")
    options = {"metastore": "jdbc", "uri": uri, "warehouse": str(tmp_path / "warehouse"),
               "catalog-key": uuid.uuid4().hex, "lock.enabled": "false"}
    tables, views = PaimonCatalog(options), PaimonCatalog(options)
    fields = [dict(id=0, name="id", type="INT")]
    schema = json.dumps(dict(fields=fields, primaryKeys=[], partitionKeys=[], options={}))
    view = json.dumps(dict(fields=fields, query="SELECT 1 AS id"))
    start = threading.Barrier(2)

    def create(fn, definition):
        start.wait(timeout=10)
        try:
            fn("d.same", definition)
            return "created"
        except CatalogError as error:
            assert error.code == 409
            return "conflict"

    tables.create_database("d")
    try:
        views.create_view("d.original", view)
        # Some Java catalogs only have a view row for the database.
        tables.alter_database("d", ["exists", "location"], {})
        with ThreadPoolExecutor(max_workers=2) as pool:
            table = pool.submit(create, tables.create_table, schema)
            other = pool.submit(create, views.create_view, view)
            assert sorted([table.result(), other.result()]) == ["conflict", "created"]
        assert (tables.list_tables("d") + views.list_views("d")).count("same") == 1
    finally:
        tables.drop_database("d", cascade=True)


def test_invalid_field_ids_never_publish_a_table(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("d")
    schema = dict(fields=[dict(id=0, name=name, type="INT") for name in ("k", "v")],
                  primaryKeys=[], partitionKeys=[], options={"bucket": "-1"})
    with pytest.raises(CatalogError, match="duplicate field id"):
        catalog.create_table("d.invalid", json.dumps(schema))
    assert catalog.list_tables("d") == []


@pytest.mark.parametrize("by_id", [False, True])
@pytest.mark.parametrize("kind", ["table", "format-table", "object-table", "iceberg-table", "lance-table"])
@pytest.mark.parametrize("external", [False, True])
def test_table_lookup_and_worker_restore(transport, tmp_path, by_id, kind, external):
    server, catalog = transport
    identifier = ("db.one", "t.two")
    fields = [] if kind == "object-table" else [dict(id=0, name="id", type="INT")]
    server.body = dict(id="u/+~", database=identifier[0], name=identifier[1], schemaId=7,
                       owner="alice", createdAt=42, createdBy="bob", updatedAt=43, updatedBy="eve",
                       path=str(tmp_path), isExternal=external, schema=dict(
                           fields=fields, partitionKeys=[], primaryKeys=[],
                           options={"type": kind, "owner": "old", "file.format": "parquet"}))
    if by_id:
        table = catalog.get_table_by_id("u/+~")
        assert server.requests[-1][1].endswith("/tables/id/u%2F%2B~")
    else:
        table = catalog.get_table(identifier)
    server.body = None
    worker_catalog, restored = pickle.loads(pickle.dumps((catalog, table)))
    assert restored._with_catalog(worker_catalog) is restored
    for resolved in (table, restored):
        assert isinstance(resolved, Table)
        assert resolved.identifier_parts() == identifier
        assert resolved.uuid() == "u/+~"
        assert resolved.is_external() is external
        assert resolved.location() == str(tmp_path)
        schema = json.loads(resolved.schema_json())
        assert schema["id"] == 7
        assert {"owner": "alice", "createdAt": "42", "createdBy": "bob", "updatedAt": "43",
                "updatedBy": "eve", "path": str(tmp_path)}.items() <= schema["options"].items()
        if kind == "table":
            stored = json.loads(resolved.schema_manager().schema(7).to_json())["options"]
            assert stored["owner"] == "old"
            assert "createdAt" not in stored and "path" not in stored
        if kind != "table" and not external:
            for operation in (resolved.create_branch, resolved.drop_branch, resolved.fast_forward):
                with pytest.raises(NotImplementedError):
                    operation("work")
            with pytest.raises(NotImplementedError):
                resolved.list_branches()
        if kind in ("iceberg-table", "lance-table"):
            with pytest.raises(NotImplementedError, match="external table engine"):
                resolved.new_read_builder()
            with pytest.raises(NotImplementedError, match="external table engine"):
                resolved.new_batch_write_builder()
    assert len(server.requests) == 1


@pytest.mark.parametrize("kind", ["format-table", "object-table", "iceberg-table", "lance-table"])
def test_copy_table_options_without_snapshot_support(transport, tmp_path, kind):
    server, catalog = transport
    fields = [] if kind == "object-table" else [dict(id=0, name="id", type="INT")]
    server.body = dict(id="table-id", name="t", schemaId=7, path=str(tmp_path), isExternal=False,
                       schema=dict(fields=fields, partitionKeys=[], primaryKeys=[],
                                   options={"type": kind, "file.format": "parquet", "custom": "base"}))
    table = catalog.get_table(("db", "t"))
    server.body = None
    for copy in (table.copy, table.copy_without_time_travel):
        view = copy({"custom": None, "read.batch-size": "7"})
        worker = pickle.loads(pickle.dumps(view))
        assert worker.identifier_parts() == table.identifier_parts()
        assert worker.location() == table.location()
        assert worker.uuid() == table.uuid()
        assert worker.schema().options["read.batch-size"] == "7"
        assert "custom" not in worker.schema().options
        assert table.schema().options["custom"] == "base"
        for key, value in [("branch", "dev"), ("scan.snapshot-id", "1"), ("scan.mode", "latest-delta"),
                           ("scan.file-creation-time-millis", "0"), ("incremental-between", "1,2")]:
            with pytest.raises(NotImplementedError):
                copy({key: value})
        with pytest.raises(ValueError, match="table type"):
            copy({"type": "table"})
    assert len(server.requests) == 1


def test_rest_resolved_schema_keeps_source_identity_and_query_auth(transport, tmp_path):
    server, catalog = transport
    source = ("db.one", "t.two$branch_dev")
    server.body = dict(id="table-id", name=source[1], schemaId=7, path=str(tmp_path), isExternal=False,
                       schema=dict(fields=[dict(id=0, name="id", type="INT")],
                                   partitionKeys=[], primaryKeys=[], options={"query-auth.enabled": " on "}))
    table = catalog.get_table(source)
    assert table.schema().options["query-auth.enabled"] == " on "
    bound = table._with_catalog(catalog, branch="dev")
    assert bound.schema().options["query-auth.enabled"] == "true"
    assert bound._with_catalog(catalog, branch="dev") is bound
    assert len(server.requests) == 1
    schema = json.loads(table.schema_json())
    schema["options"]["read.batch-size"] = "128"
    view = catalog.table_from_resolved_schema(source, str(tmp_path), json.dumps(schema), branch="dev")
    assert view.identifier_parts() == source
    assert view.uuid() == "table-id"
    assert view.branch() == "dev"
    assert view.schema().options["query-auth.enabled"] == "true"
    assert view.schema().options["read.batch-size"] == "128"
    assert len(server.requests) == 2
    with pytest.raises(RuntimeError, match="different table location"):
        catalog.table_from_resolved_schema(source, str(tmp_path / "other"), json.dumps(schema))


def test_pickle_keeps_branch_and_requested_database(transport, tmp_path):
    server, catalog = transport
    server.body = dict(id="uuid", name="t$branch_dev", schemaId=7, path=str(tmp_path), isExternal=False,
                       schema=dict(fields=[dict(id=0, name="id", type="INT")],
                                   partitionKeys=[], primaryKeys=[], options={"path": "old"}))
    table = catalog.get_table(("db", "t$branch_dev"))
    table = table.copy({"read.batch-size": "256"})
    restored = pickle.loads(pickle.dumps(table))
    assert json.loads(restored.schema_json()) == json.loads(table.schema_json())
    assert json.loads(restored.schema_json())["options"]["read.batch-size"] == "256"
    assert restored.identifier_parts() == ("db", "t$branch_dev")
    assert restored.branch() == "dev"
    options = json.loads(restored.schema_json())["options"]
    assert options["path"] == str(tmp_path)
    assert options["branch"] == "dev"
    assert len(server.requests) == 1


def test_function_pages_preserve_identifiers_details_and_cursors(transport):
    server, catalog = transport
    server.body = {"functions": [{"database": "db.one", "object": "fn.two"}], "nextPageToken": "next"}
    items, token = catalog.list_functions_paged_globally("db%", "fn%", 7, "a+b /")
    assert (items, token) == ([Identifier("db.one", "fn.two")], "next")
    assert items[0].database == "db.one" and items[0].object_name == "fn.two"
    url = urlsplit(server.requests[0][1])
    assert url.path == "/v1/tenant/functions"
    assert parse_qs(url.query) == {"databaseNamePattern": ["db%"], "functionNamePattern": ["fn%"],
                                   "maxResults": ["7"], "pageToken": ["a+b /"]}

    sql = {"sql": {"type": "sql", "definition": "x + 1"}}
    server.body = {"functionDetails": [{"name": "fn", "definitions": sql, "deterministic": True}]}
    items, token = catalog.list_function_details_paged("db/one", 0, None, "")
    assert items[0].identifier == Identifier("db/one", "fn") and token is None
    assert items[0].definitions == {"sql": FunctionDefinition.Sql("x + 1")}
    assert server.requests[1:] == [("GET", "/v1/tenant/databases/db%2Fone/function-details", None)]
    server.body = {"functionDetails": [], "nextPageToken": "keep"}
    assert catalog.list_function_details_paged("db") == ([], "keep")
    server.body = {"functions": None, "nextPageToken": "stale"}
    assert catalog.list_functions_paged_globally() == ([], None)
    assert catalog.list_functions_paged("db") == ([], None)


def test_function_metadata_round_trip(transport):
    server, catalog = transport
    name = Identifier("db", "fn")
    nested = {"type": "ROW NOT NULL", "fields": [{"id": 7, "name": "n", "type": "INT NOT NULL"}]}
    field = {"id": 4, "name": "values", "type": {"type": "ARRAY", "element": nested}, "description": "items"}
    function = native.Function(
        name, input_params=[native.DataField(4, "values", field["type"], "items")], return_params=[],
        definitions={"flink": FunctionDefinition.File(
            [native.FunctionFileResource("jar", "file:///udf.jar")], "JAVA", "pkg.F", "eval"),
            "spark": FunctionDefinition.Lambda("x -> x", "java")}, comment="test", options={"k": "v"})
    server.body = {}
    catalog.create_function(function)
    body = server.requests[0][2]
    assert body["inputParams"] == [field] and body["returnParams"] == []
    assert body["definitions"]["flink"]["fileResources"] == [{"resourceType": "jar", "uri": "file:///udf.jar"}]
    server.body = body
    stored = catalog.get_function(name)
    assert stored == function
    assert native.Function(name, input_params=iter([field])).input_params == stored.input_params
    assert stored.input_params[0].data_type() == field["type"]
    assert stored.input_params[0].description == "items"
    assert native.DataField(1, "a", "INT", default_value="5").default_value == "5"
    assert stored.definitions["spark"].language == "java"
    server.body = {"functionDetails": [body], "nextPageToken": "more"}
    assert catalog.list_function_details_paged("db") == ([stored], "more")


def test_function_pages_omit_negative_limits(transport):
    server, catalog = transport
    server.body = {"functions": [], "functionDetails": []}
    catalog.list_functions_paged_globally(max_results=-1, page_token="next")
    catalog.list_function_details_paged("db", -1, "next")
    catalog.list_functions_paged("db", -1, "next")
    assert server.requests == [
        ("GET", "/v1/tenant/functions?pageToken=next", None),
        ("GET", "/v1/tenant/databases/db/function-details?pageToken=next", None),
        ("GET", "/v1/tenant/databases/db/functions?pageToken=next", None),
    ]


def test_function_page_limit_preserves_unsigned_range(transport):
    server, catalog = transport
    server.body = {"functions": []}
    catalog.list_functions_paged_globally(max_results=2**32 - 1)
    with pytest.raises(OverflowError):
        catalog.list_functions_paged_globally(max_results=2**32)
    assert server.requests == [("GET", "/v1/tenant/functions?maxResults=4294967295", None)]


def test_file_function_changes_keep_empty_resources(transport):
    server, catalog = transport
    server.body = ""
    changes = [{"action": "addDefinition", "name": "flink", "definition": FILE_DEFINITION},
               {"action": "updateDefinition", "name": "flink", "definition": dict(FILE_DEFINITION, className="pkg.G")}]
    catalog.alter_function("db.fn", [
        FunctionChange.add_definition("flink", FunctionDefinition.File([], "JAVA", "pkg.F", "eval")),
        FunctionChange.update_definition("flink", FunctionDefinition.File([], "JAVA", "pkg.G", "eval")),
    ])
    expected = [dict(change, definition=dict(change["definition"], fileResources=[])) for change in changes]
    assert server.requests == [("POST", "/v1/tenant/databases/db/functions/fn", {"changes": expected})]


def test_function_details_keep_sparse_entries_and_cursor(transport):
    server, catalog = transport
    server.body = {"functionDetails": [
        {"name": "sparse", "options": None},
        {"name": "java", "definitions": {"flink": FILE_DEFINITION}, "deterministic": True, "options": {"k": "v"}},
    ], "nextPageToken": "more"}
    items, token = catalog.list_function_details_paged("db")
    sparse, java = items
    assert sparse.identifier == Identifier("db", "sparse") and sparse.deterministic is False
    assert sparse.definitions == {} and sparse.options == {}
    assert (java.identifier.object_name, java.deterministic, java.options) == ("java", True, {"k": "v"})
    assert java.definitions == {"flink": FunctionDefinition.File([], "JAVA", "pkg.F", "eval")}
    assert token == "more"


def test_alter_function_preserves_order_and_definition_errors(transport):
    server, catalog = transport
    definition = {"type": "sql", "definition": "x + 1"}
    sql = FunctionDefinition.Sql("x + 1")
    changes = [FunctionChange.set_option("k", "v"), FunctionChange.remove_option("k"),
               FunctionChange.update_comment(None), FunctionChange.add_definition("engine", sql),
               FunctionChange.update_definition("engine", sql), FunctionChange.drop_definition("engine")]
    expected = [{"action": "setOption", "key": "k", "value": "v"},
               {"action": "removeOption", "key": "k"},
               {"action": "updateComment", "comment": None},
               {"action": "addDefinition", "name": "engine", "definition": definition},
               {"action": "updateDefinition", "name": "engine", "definition": definition},
               {"action": "dropDefinition", "name": "engine"}]
    server.body = ""
    for invalid in ("123", "fn/1"):
        with pytest.raises(ValueError, match="Invalid function name"):
            catalog.alter_function(("db", invalid), changes)
    catalog.alter_function(("db/one", "fn.1"), changes)
    assert server.requests == [("POST", "/v1/tenant/databases/db%2Fone/functions/fn.1",
                                {"changes": expected})]
    server.status, server.body = 404, {"resourceType": "DEFINITION", "resourceName": "engine"}
    with pytest.raises(CatalogError) as caught:
        catalog.alter_function("db.fn", changes, ignore_if_not_exists=True)
    assert (caught.value.code, caught.value.resource_type, caught.value.resource_name) == (404, "DEFINITION", "engine")
    assert len(server.requests) == 2
    server.body = {"resourceType": "FUNCTION", "resourceName": "fn"}
    catalog.alter_function("db.fn", changes, ignore_if_not_exists=True)


def test_catalog_rest_pagination_and_metadata(transport):
    server, catalog = transport
    server.body = {"tables": ["t"], "nextPageToken": "more"}
    assert catalog.list_tables_paged("db", 1, "a+b", "t*") == (["t"], "more")
    server.body = {"partitions": [{"spec": {"x": "a"}, "recordCount": 42}], "nextPageToken": "b"}
    rows, token = catalog.list_partitions_paged("db.t", 1, "a")
    assert isinstance(rows[0], native.Partition)
    assert rows[0].record_count == 42 and rows[0].file_count == -1 and token == "b"
    server.body = {"name": "db", "location": "file:///tmp/test", "options": {"k": "v"}, "owner": "u"}
    assert catalog.get_database("db") == {"location": "file:///tmp/test", "k": "v", "owner": "u"}
    server.body = {"filter": ["p"], "columnMasking": {"c": "m"}}
    auth = catalog.auth_table_query("db.t", ["c"])
    assert isinstance(auth, native.TableQueryAuthResult)
    assert auth.filter == ["p"] and auth.column_masking == {"c": "m"}


@pytest.mark.parametrize("pattern", [None, "dt=*"])
def test_partition_page_uses_catalog_fallback_on_501(transport, tmp_path, pattern):
    server, catalog = transport

    def reply(path):
        if path.endswith("/partitions"):
            return 501, {"message": "no partition endpoint"}
        return 200, dict(id="uuid", database="db", name="t", schemaId=0,
                         path=str(tmp_path), isExternal=True, schema=dict(
                             fields=[dict(id=0, name="dt", type="STRING")],
                             partitionKeys=["dt"], primaryKeys=[], options={"bucket": "-1"}))

    server.body = reply
    assert catalog.list_partitions_paged("db.t", 5, None, pattern) == ([], None)
    assert [urlsplit(path).path.split("/")[-1] for _, path, _ in server.requests] == [
        "partitions", "t"
    ]
    if pattern:
        assert parse_qs(urlsplit(server.requests[0][1]).query)["partitionNamePattern"] == [pattern]


def assert_semantic_view(stored, document):
    assert isinstance(stored, native.SemanticView)
    assert stored.name == document["name"]
    assert stored.definition == SemanticViewDefinition(**document["definition"])


@pytest.mark.parametrize("identifier,suffix", [
    (("db/one", "view+%"), "db%2Fone/semantic-views/view%2B%25"),
    ((".", ".."), "%2E/semantic-views/%2E%2E"),
    (("..", "%2E"), "%2E%2E/semantic-views/%252E"),
])
def test_semantic_view_uses_exact_path_and_saved_document(transport, identifier, suffix):
    server, catalog = transport
    path = "/v1/tenant/databases/" + suffix
    definition = {"format": "provider-yaml", "content": "# 文档\r\nversion: 1\n"}
    server.body = {"name": "saved", "definition": dict(definition, content="stored")}
    assert_semantic_view(catalog.upsert_semantic_view(identifier, SemanticViewDefinition(**definition)), server.body)
    assert_semantic_view(catalog.get_semantic_view(identifier), server.body)
    server.body = ""
    catalog.delete_semantic_view(identifier)
    assert server.requests == [("POST", path, {"definition": definition}),
                               ("GET", path, None), ("DELETE", path, None)]


def test_semantic_view_status_and_incomplete_responses(transport):
    server, catalog = transport
    definition = {"format": "custom", "content": "input"}
    server.status, server.body = 202, {"name": "v", "definition": definition}
    assert_semantic_view(catalog.upsert_semantic_view("db.v", SemanticViewDefinition(**definition)), server.body)
    server.status, server.body = 204, ""
    catalog.delete_semantic_view("db.v")
    server.status, server.body = 303, "private redirect body"
    server.response_headers["Location"] = "/other"
    with pytest.raises(CatalogError, match="HTTP 303") as error:
        catalog.upsert_semantic_view("db.v", SemanticViewDefinition(**definition))
    assert "private" not in str(error.value)
    with pytest.raises(CatalogError, match="HTTP 303"):
        catalog.delete_semantic_view("db.v")
    assert [request[0] for request in server.requests] == ["POST", "DELETE", "POST", "DELETE"]
    server.status, server.body = 200, {"name": "v", "definition": None}
    with pytest.raises(CatalogError, match="definition must not be null"):
        catalog.get_semantic_view("db.v")


def test_semantic_view_page_and_validation(transport):
    server, catalog = transport
    for limit in (0, -1, 1001):
        with pytest.raises(ValueError, match="max_results"):
            catalog.list_semantic_views_paged("db", limit)
    with pytest.raises(ValueError, match="1 MiB"):
        catalog.upsert_semantic_view("db.v", SemanticViewDefinition("yaml", "华" * 349526))
    assert server.requests == []
    server.body = {"semanticViews": None, "nextPageToken": "keep"}
    assert catalog.list_semantic_views_paged("..", 1000, "a+b /") == ([], "keep")
    url = urlsplit(server.requests[0][1])
    assert url.path == "/v1/tenant/databases/%2E%2E/semantic-views"
    assert url.query == "maxResults=1000&pageToken=a%2Bb+%2F"
    server.status, server.body = 404, {"resourceType": "SEMANTIC_VIEW", "resourceName": "v"}
    with pytest.raises(CatalogError) as caught:
        catalog.delete_semantic_view("db.v")
    assert (caught.value.code, caught.value.resource_type) == (404, "SEMANTIC_VIEW")
    assert len(server.requests) == 2


@pytest.mark.parametrize("prefix,segment", [("/tenant/", "%2Ftenant%2F"), ("..", "%2E%2E")])
def test_semantic_view_config_prefix_is_one_opaque_segment(transport, prefix, segment):
    server, _ = transport
    server.body = {"overrides": {"prefix": prefix}}
    catalog = PaimonCatalog(server.options)
    server.body = {"semanticViews": ["v"]}
    assert catalog.list_semantic_views_paged("db", page_token="") == (["v"], None)
    server.body = ""
    catalog.delete_semantic_view("db.v")
    path = f"/v1/{segment}/databases/db/semantic-views"
    assert server.requests[1:] == [("GET", path + "?pageToken=", None), ("DELETE", path + "/v", None)]


@pytest.mark.parametrize("database", ["db", "."])
@pytest.mark.parametrize("encoding", ["gzip", "deflate"])
def test_semantic_view_compressed_commit_and_error(transport, database, encoding):
    server, _ = transport
    catalog = PaimonCatalog._from_options({**server.options, "header.Accept-Encoding": encoding})
    server.response_headers["Content-Encoding"] = encoding
    identifier = (database, "v")
    definition = {"format": "custom", "content": "input"}
    server.body = {"name": "v", "definition": dict(definition, content="stored")}
    assert_semantic_view(catalog.upsert_semantic_view(identifier, SemanticViewDefinition(**definition)), server.body)
    assert_semantic_view(catalog.get_semantic_view(identifier), server.body)
    server.status, server.body = 404, {"resourceType": "SEMANTIC_VIEW", "resourceName": "v"}
    with pytest.raises(CatalogError) as caught:
        catalog.delete_semantic_view(identifier)
    assert (caught.value.code, caught.value.resource_type, caught.value.resource_name) == (404, "SEMANTIC_VIEW", "v")
    assert len(server.requests) == 3


def test_semantic_view_reads_and_writes_use_catalog_proxy(transport, monkeypatch):
    server, _ = transport
    for name in ("NO_PROXY", "no_proxy"):
        monkeypatch.delenv(name)
    for name in ("HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy"):
        monkeypatch.setenv(name, server.options["uri"])
    origin = "http://127.0.0.1:1"
    catalog = PaimonCatalog._from_options(dict(server.options, uri=origin))
    definition = {"format": "custom", "content": "input"}
    for db, segment in [("db", "db"), (".", "%2E")]:
        server.body = {"name": "v", "definition": definition}
        assert_semantic_view(catalog.get_semantic_view((db, "v")), server.body)
        assert_semantic_view(catalog.upsert_semantic_view((db, "v"), SemanticViewDefinition(**definition)), server.body)
        server.body = ""
        catalog.delete_semantic_view((db, "v"))
        path = f"{origin}/v1/tenant/databases/{segment}/semantic-views/v"
        assert [r[1] for r in server.requests[-3:]] == [path] * 3

    tls = PaimonCatalog._from_options(dict(server.options, uri="https://127.0.0.1:1"))
    with pytest.raises(CatalogError):
        tls.delete_semantic_view((".", "v"))
    assert server.requests[-1] == ("CONNECT", "127.0.0.1:1", None)


@pytest.mark.parametrize("database", ["db", ".."])
def test_semantic_view_get_redirect_preserves_encoded_segments_and_checks_status(transport, database):
    server, catalog = transport
    target = "/v1/tenant/databases/%2E/semantic-views/%2E%2E?revision=2"
    server.response_headers["Location"] = target
    view = {"name": "..", "definition": {"format": "yaml", "content": "stored"}}
    replies = iter([(307, ""), (200, view), (307, ""), (206, view)])
    server.body = lambda _: next(replies)
    assert_semantic_view(catalog.get_semantic_view((database, "v")), view)
    assert server.requests[1] == ("GET", target, None)
    with pytest.raises(CatalogError) as caught:
        catalog.get_semantic_view((database, "v"))
    assert caught.value.code == 206
    assert server.requests[3] == ("GET", target, None)


@pytest.mark.parametrize("database", ["db", "."])
def test_semantic_view_list_checks_status_and_resigns_retries(transport, database):
    server, _ = transport
    catalog = PaimonCatalog._from_options({
        **server.options, "token.provider": "dlf", "dlf.region": "cn-hangzhou",
        "dlf.signing-algorithm": "openapi-v4", "dlf.access-key-id": "test-key",
        "dlf.access-key-secret": "test-secret",
    })
    page = {"semanticViews": ["v"]}
    replies = iter([(206, page), (503, ""), (202, page)])
    server.body = lambda _: next(replies)
    with pytest.raises(CatalogError) as caught:
        catalog.list_semantic_views_paged(database)
    assert caught.value.code == 206
    assert catalog.list_semantic_views_paged(database, 10, "a+b /") == (["v"], None)
    assert len(server.requests) == 3
    assert server.requests[1] == server.requests[2]
    assert server.requests[1][1].endswith("?maxResults=10&pageToken=a%2Bb+%2F")
    first, retry = server.headers[1:]
    assert first["x-acs-action"] == retry["x-acs-action"] == "ListSemanticViews"
    assert first["x-acs-signature-nonce"] != retry["x-acs-signature-nonce"]


@pytest.mark.parametrize("database", ["db", "."])
def test_semantic_view_only_retries_reads_after_disconnect(transport, database):
    server, catalog = transport
    identifier = (database, "v")
    definition = {"format": "yaml", "content": "input"}
    view = {"name": "v", "definition": definition}
    server.body = lambda _: (200, view) if len(server.requests) == 2 else (None, None)
    assert_semantic_view(catalog.get_semantic_view(identifier), view)
    with pytest.raises(CatalogError):
        catalog.upsert_semantic_view(identifier, SemanticViewDefinition(**definition))
    with pytest.raises(CatalogError):
        catalog.delete_semantic_view(identifier)
    assert [method for method, _, _ in server.requests] == ["GET", "GET", "POST", "DELETE"]


@pytest.mark.parametrize("excluded", [False, True])
def test_permission_request_and_assignment_round_trip(transport, excluded):
    server, catalog = transport
    table = native.PermissionResource(native.ResourceType.COLUMN, "db", "t")
    columns = native.PermissionColumns.excluded(["secret"]) if excluded else native.PermissionColumns.names(["id"])
    assignment = native.PermissionAssignment(table, "select", "reader", columns, "2030-01-01T00:00:00Z")
    server.body = {}
    catalog.grant_permission(assignment)
    body = server.requests[-1][2]
    assert body["columns"] == ({"excludedColumnNames": ["secret"]} if excluded else {"columnNames": ["id"]})
    assert body["access"] == "SELECT"
    server.body = {"permissions": [body], "nextPageToken": "next"}
    request = native.ListPermissionsRequest(table, principal="reader", page_token="a+b /")
    (stored,), token = catalog.list_permissions(request)
    assert token == "next" and stored == assignment
    assert stored.resource == table and stored.columns == columns
    assert stored.expire_time == "2030-01-01T00:00:00Z"
    assert parse_qs(urlsplit(server.requests[-1][1]).query)["pageToken"] == ["a+b /"]
    server.body = {}
    catalog.revoke_permission(stored.resource, stored.access, stored.principal)


@pytest.mark.parametrize("mask", [False, True])
def test_policy_request_and_policy_round_trip(transport, mask):
    server, catalog = transport
    table = native.PermissionResource(native.ResourceType.TABLE, "db", "t")
    if mask:
        policy = native.DataPolicy(table, "reader", column_mask=native.ColumnMask("secret", "redact"))
        expected = {"columnMask": {"onColumn": "secret", "transform": "redact"}}
    else:
        policy = native.DataPolicy(table, "reader", row_filter=native.RowFilter("id > 0"))
        expected = {"rowFilter": {"predicate": "id > 0"}}
    server.body = {}
    catalog.create_policy(policy)
    assert server.requests[-1][2] == dict(expected, principal="reader")
    resource = {"type": "TABLE", "database": "db", "table": "t"}
    server.body = {"policies": [dict(expected, principal="reader", resource=resource)], "nextPageToken": "more"}
    request = native.ListPoliciesRequest(table, policy.policy_type, "reader", max_results=1)
    (stored,), token = catalog.list_policies(request)
    assert token == "more" and stored == policy
    assert stored.policy_type == (native.PolicyType.COLUMN_MASKING if mask else native.PolicyType.ROW_FILTER)
    assert stored.row_filter == policy.row_filter and stored.column_mask == policy.column_mask
    server.body = {}
    catalog.drop_policy(stored.resource, stored.policy_type, stored.principal, "secret" if mask else None)


def test_rest_options_and_partition_lookups(transport):
    server, catalog = transport
    assert catalog.rest_options()["prefix"] == "tenant"
    server.body = {"partitions": [{"spec": {"x": "a"}, "done": True, "createdAt": 123, "updatedBy": "u",
                                   "options": {"k": "v"}}], "nextPageToken": "more"}
    part, = catalog.list_partitions_by_names("db.t", [{"x": "a"}])
    assert part.spec == {"x": "a"} and part.done
    assert part.created_at == 123 and part.updated_by == "u" and part.options == {"k": "v"}
    rows, token = catalog.list_partitions_by_filter_paged("db.t", "x = 'a'", 1, "next")
    assert rows[0].spec == {"x": "a"}
    assert token == "more"
    assert server.requests[-1][2]["filter"] == "x = 'a'"


@pytest.mark.parametrize("ignore_if_exists", [False, True])
def test_partition_registration_sends_one_request_like_java(transport, ignore_if_exists):
    server, catalog = transport
    server.body = {}
    specs = [{"pt": str(i)} for i in range(1001)]
    catalog.create_partitions("db.t", specs, ignore_if_exists=ignore_if_exists)
    assert [body for _, _, body in server.requests] == [
        {"partitionSpecs": specs, "ignoreIfExists": ignore_if_exists}
    ]


def test_partition_conflict_preserves_rest_error(transport):
    server, catalog = transport
    server.status = 409
    server.body = dict(resourceType="PARTITION", resourceName="pt=a", message="duplicate")
    with pytest.raises(CatalogError) as caught:
        catalog.create_partitions("db.t", [{"pt": "a"}], ignore_if_exists=False)
    error = caught.value
    assert (error.code, error.resource_type, error.resource_name, error.message) == (
        409, "PARTITION", "pt=a", "duplicate"
    )
    assert len(server.requests) == 1


@pytest.mark.parametrize("status", [404, 409])
def test_view_ddl_preserves_catalog_errors(transport, status):
    server, catalog = transport
    server.status = status
    server.body = dict(resourceType="VIEW", resourceName="db.v", message="view error")
    schema = json.dumps(dict(fields=[dict(id=0, name="a", type="INT")], query="SELECT 1 AS a"))
    with pytest.raises(CatalogError) as caught:
        if status == 404:
            catalog.drop_view("db.v")
        else:
            catalog.create_view("db.v", schema)
    error = caught.value
    assert (error.code, error.resource_type, error.resource_name) == (status, "VIEW", "db.v")
    if status == 404:
        catalog.drop_view("db.v", ignore_if_not_exists=True)
        catalog.alter_view("db.v", "[]", ignore_if_not_exists=True)
        catalog.rename_view("db.v", "other.v2", ignore_if_not_exists=True)
        with pytest.raises(CatalogError) as missing:
            catalog.rename_view("db.v", "other.v2")
        assert missing.value.resource_name == "db.v"
    else:
        catalog.create_view("db.v", schema, ignore_if_exists=True)
        with pytest.raises(CatalogError) as conflict:
            catalog.rename_view("db.v", "other.v2", ignore_if_not_exists=True)
        assert conflict.value.resource_name == "other.v2"


@pytest.mark.parametrize("status,action", [(404, "updateDialect"), (409, "addDialect")])
def test_view_alter_never_ignores_dialect_errors(transport, status, action):
    server, catalog = transport
    server.status = status
    server.body = dict(resourceType="DIALECT", resourceName="spark", message="dialect error")
    changes = [dict(action=action, dialect="spark", query="SELECT 1")]
    with pytest.raises(CatalogError) as caught:
        catalog.alter_view("db.v", json.dumps(changes), ignore_if_not_exists=True)
    error = caught.value
    assert (error.code, error.resource_type, error.resource_name) == (status, "DIALECT", "spark")


def test_persistent_view_lifecycle(transport):
    server, catalog = transport
    schema = {"fields": [{"id": 0, "name": "a", "type": "INT"}], "query": "SELECT 1 AS a"}
    server.body = {}
    catalog.create_view("db.v", json.dumps(schema))
    assert server.requests[-1][2]["schema"]["query"] == schema["query"]
    server.body = {"views": ["v"], "nextPageToken": "more"}
    assert catalog.list_views_paged("db", 1) == (["v"], "more")
    server.body = {"views": ["v"]}
    assert catalog.list_views("db") == ["v"]
    server.body = {"name": "v", "schema": schema}
    assert json.loads(catalog.get_view("db.v"))["schema"]["query"] == schema["query"]
    server.body = {}
    catalog.drop_view("db.v")
    assert server.requests[-1][0] == "DELETE"


def test_filesystem_pages_ignore_cursor_and_reject_filters(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    for name in ("b", "a"):
        catalog.create_database(name)
    assert catalog.list_databases_paged(1, "cursor") == (["a", "b"], None)
    assert catalog.list_tables_paged("a", 1, "cursor") == ([], None)
    assert catalog.list_databases_paged(-1) == (catalog.list_databases(), None)
    for name in ("z", ".hidden", "a"):
        catalog.create_table(("a", name), json.dumps(dict(
            fields=[dict(id=0, name="k", type="INT")], primaryKeys=[], partitionKeys=[], options={})))
    assert catalog.list_tables("a") == [".hidden", "a", "z"]
    assert catalog.list_tables_paged("a", -1) == (catalog.list_tables("a"), None)
    with pytest.raises(NotImplementedError):
        catalog.list_databases_paged(database_name_pattern="a*")
    with pytest.raises(NotImplementedError):
        catalog.list_tables_paged("a", table_name_pattern="t*")
    with pytest.raises(NotImplementedError):
        catalog.list_tables_paged("a", table_type="TABLE")


@pytest.mark.parametrize("name,encoded", [("t", "t"), ("t$branch_blue", "t%24branch_blue")])
def test_table_branches_use_the_owning_catalog(transport, tmp_path, name, encoded):
    server, catalog = transport
    server.body = dict(id="u", database="db", name=name, schemaId=7, path=str(tmp_path),
                       isExternal=False, schema=dict(fields=[dict(id=0, name="id", type="INT")],
                                                     partitionKeys=[], primaryKeys=[], options={}))
    table = pickle.loads(pickle.dumps(catalog.get_table(("db", name))))
    base = f"/v1/tenant/databases/db/tables/{encoded}/branches"
    server.requests.clear()
    server.body = {"branches": ["dev"]}
    assert table.list_branches() == ["dev"]
    assert table.branch_exists("dev")
    table.create_branch("dev", ignore_if_exists=True)
    assert server.requests == [("GET", base, None)] * 3
    server.requests.clear()
    with pytest.raises(ValueError, match="default branch"):
        table.create_branch("main", ignore_if_exists=True)
    historical = table.copy_without_time_travel({"scan.snapshot-id": "1"})
    for op in (historical.create_branch, historical.fast_forward):
        with pytest.raises(ValueError, match="historical"):
            op("dev")
    for option in ("scan.primary-branch", "scan.fallback-branch"):
        protected = table.copy_without_time_travel({option: "dev"})
        with pytest.raises(ValueError, match=option):
            protected.drop_branch("dev")
    assert not server.requests
    # A second creator may win after list_branches.
    responses = iter([(200, {"branches": []}), (409, {"message": "exists"})])
    server.body = lambda _: next(responses)
    table.create_branch("race", ignore_if_exists=True)
    server.body = {}
    table.create_branch("work", "v1")
    table.fast_forward("work")
    table.drop_branch("work")
    with pytest.raises(NotImplementedError):
        table.rename_branch("dev", "new")
    assert server.requests == [
        ("GET", base, None),
        ("POST", base, {"branch": "race", "fromTag": None}),
        ("POST", base, {"branch": "work", "fromTag": "v1"}),
        ("POST", f"{base}/work/forward", {}),
        ("DELETE", f"{base}/work", None),
    ]
