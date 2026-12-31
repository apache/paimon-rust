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

import copy
import json
import pickle
import shutil
from pathlib import Path

import pyarrow as pa
import pytest

from pypaimon_rust import PaimonCatalog, Table
from pypaimon_rust.datafusion import SQLContext


@pytest.fixture
def resolved_source(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (id INT, name STRING)")
    ctx.sql("INSERT INTO paimon.db.t VALUES (1, 'a')")
    ctx.sql("INSERT INTO paimon.db.t VALUES (2, 'b')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    root = Path(table.location())
    schema = json.loads((root / "schema" / "schema-0").read_text())
    return root, schema


def _read(table, predicate=None):
    builder = table.new_read_builder()
    if predicate is not None:
        builder = builder.with_filter(predicate)
    plan = builder.new_scan().plan()
    batches = builder.new_read().read(plan.splits())
    return plan.snapshot_id(), pa.Table.from_batches(batches).to_pylist() if batches else []


@pytest.mark.parametrize("key", ["scan.primary-branch", "scan.fallback-branch"])
def test_hive_scan_options_on_read_and_restore(resolved_source, key):
    root, _ = resolved_source
    options = {"metastore": "hive", "uri": "thrift://127.0.0.1:1", "warehouse": str(root.parent.parent)}
    hive = PaimonCatalog(options)
    source = Table.from_path(str(root))
    table = source._with_catalog(hive)
    with pytest.raises(ValueError, match=key):
        table.new_read_builder({key: "other"})
    table.new_read_builder({key: ""})

    selected = source.copy_without_time_travel({key: "other"})
    for view, catalog in [(source, PaimonCatalog({**options, key: "other"})), (selected, hive)]:
        with pytest.raises(ValueError, match=key):
            view._with_catalog(catalog)
        restore, (state, _) = view.__reduce__()
        with pytest.raises(ValueError, match=key):
            restore(state, catalog)

    rebound = selected._with_catalog(hive, schema_json=source.schema_json())
    assert _read(rebound)[0] == 2
    PaimonCatalog({"warehouse": str(root.parent.parent)}).get_table("db.t").create_branch("dev")
    switched = selected._with_catalog(hive, branch="dev", schema_json=source.schema_json())
    assert switched.branch() == "dev" and key not in switched.schema().options
    with pytest.raises(ValueError, match=key):
        selected._with_catalog(hive, branch="dev")
    with pytest.raises(ValueError, match=key):
        source._with_catalog(hive, schema_json=selected.schema_json())

    cleared = selected.copy_without_time_travel({key: None})._with_catalog(PaimonCatalog({**options, key: ""}))
    assert _read(pickle.loads(pickle.dumps(cleared)))[0] == 2


def test_rest_response_completes_missing_storage_options(resolved_source):
    root, schema = resolved_source
    response = dict(id="table-uuid", database="db", name="t", path=str(root),
                    isExternal=True, schemaId=schema["id"], schema=schema)
    options = {
        "uri": "http://127.0.0.1:1", "warehouse": "test", "token.provider": "bear", "token": "test-token",
        "fs.s3.endpoint": "https://legacy.example", "fs.s3.accessKeyId": "legacy-id",
        "fs.s3.region": "default", "s3.region": "override",
        "fs.s3.path.style.access": "true", "s3.path-style-access": "false",
    }
    table = Table.from_rest_response(json.dumps(response), database="db", table="t", rest_options=options)
    for view in (table, pickle.loads(pickle.dumps(table))):
        _, (_, catalog) = view.__reduce__()
        effective = catalog.rest_options()
        assert effective["s3.endpoint"] == "https://legacy.example"
        assert effective["s3.access-key"] == "legacy-id"
        assert effective["s3.region"] == "override"
        assert effective["s3.path-style-access"] == "false"


@pytest.mark.parametrize("source", ["catalog", "hive", "path", "schema"])
def test_pickle_preserves_resolved_view_without_loading_latest(resolved_source, source):
    root, schema = resolved_source
    if source == "catalog":
        catalog = PaimonCatalog({"warehouse": str(root.parent.parent)})
        table = catalog.get_table("db.t")
    elif source == "hive":
        catalog = PaimonCatalog({
            "metastore": "hive",
            "uri": "thrift://127.0.0.1:9083",
            "warehouse": str(root.parent.parent),
            "local-cache.enabled": "true",
        })
        table = Table.from_path(str(root))._with_catalog(catalog)
    elif source == "path":
        table = Table.from_path(str(root))
    else:
        table = Table.from_resolved_schema(str(root), json.dumps(schema))
    selected = table.copy({"read.batch-size": "3", "scan.snapshot-id": "1"})
    payload = pickle.dumps((table, selected))
    schema_dir = root / "schema"
    schema_dir.rename(root / "hidden")
    try:
        latest, restored = pickle.loads(payload)
        assert restored.location() == selected.location()
        assert restored.identifier_parts() == selected.identifier_parts()
        assert json.loads(restored.schema_json()) == json.loads(selected.schema_json())
    finally:
        (root / "hidden").rename(schema_dir)
    assert _read(restored) == (1, [{"id": 1, "name": "a"}])
    assert _read(latest)[0] == 2


@pytest.fixture
def evolved_table(resolved_source):
    root, _ = resolved_source
    catalog = PaimonCatalog({"warehouse": str(root.parent.parent)})
    catalog.alter_table("db.t", json.dumps([
        dict(action="renameColumn", fieldNames=["name"], newName="renamed"),
    ]))
    return catalog.get_table("db.t")


def test_copy_without_time_travel_keeps_fields_and_applies_removals(evolved_table):
    table = evolved_table.copy({"read.batch-size": "123"})
    pinned = table.copy_without_time_travel({"scan.snapshot-id": "1"})
    assert _read(pinned) == (1, [{"id": 1, "renamed": "a"}])
    selected = table.copy({"scan.snapshot-id": "1"})
    assert _read(selected) == (1, [{"id": 1, "name": "a"}])
    resumed = selected.copy_without_time_travel({"scan.snapshot-id": None, "read.batch-size": None})
    assert json.loads(resumed.schema_json())["fields"] == json.loads(selected.schema_json())["fields"]
    assert "read.batch-size" not in resumed.schema().options
    assert "scan.snapshot-id" not in resumed.schema().options
    assert _read(pickle.loads(pickle.dumps(resumed)))[0] == 2
    assert _read(selected)[0] == 1
    assert table.schema().options["read.batch-size"] == "123"


@pytest.mark.parametrize("changes", [
    {"scan.mode": "from-snapshot"},
    {"scan.tag-name": None, "scan.snapshot-id": "1"},
])
def test_copy_without_time_travel_preserves_historical_snapshot(evolved_table, changes):
    evolved_table.create_tag("first", 1)
    historical = evolved_table.copy({"scan.tag-name": "first"})
    pinned = historical.copy_without_time_travel(changes)
    expected = (1, [{"id": 1, "name": "a"}])
    assert _read(pinned) == expected
    assert _read(pickle.loads(pickle.dumps(pinned))) == expected


@pytest.mark.parametrize("changes", [
    {"scan.snapshot-id": "2"},
    {"scan.snapshot-id": "1", "scan.tag-name": "other"},
])
def test_copy_without_time_travel_invalidates_changed_selection(evolved_table, changes):
    historical = evolved_table.copy({"scan.snapshot-id": "1"})
    changed = historical.copy_without_time_travel(changes)
    with pytest.raises(ValueError, match="options changed after time travel"):
        changed.new_read_builder().new_scan()


def test_resolved_schema_preserves_field_ids_and_names(resolved_source):
    root, schema = resolved_source
    # An external catalog has resolved a rename; on-disk data still uses `name`.
    # Filters, projection and physical reads must all use the supplied schema.
    schema["id"] = 1
    schema["fields"][1]["name"] = "renamed"
    table = Table.from_resolved_schema(str(root), json.dumps(schema), database="db", table="t")
    assert table.identifier() == "db.t"
    assert table.location() == str(root)
    assert [field.name for field in table.schema().fields] == ["id", "renamed"]
    assert _read(table, {"method": "equal", "field": "renamed", "literals": ["b"]}) == (
        2, [{"id": 2, "renamed": "b"}])
    builder = table.new_read_builder().with_projection(["renamed"])
    batches = builder.new_read().read(builder.new_scan().plan().splits())
    assert sorted(pa.Table.from_batches(batches).column("renamed").to_pylist()) == ["a", "b"]


def test_resolved_options_replace_persisted_options(resolved_source):
    root, schema = resolved_source
    persisted = copy.deepcopy(schema)
    persisted["options"]["scan.mode"] = "latest-delta"
    (root / "schema" / "schema-0").write_text(json.dumps(persisted))
    latest = Table.from_resolved_schema(str(root), json.dumps(schema))
    assert "scan.mode" not in latest.schema().options
    assert _read(latest)[0] == 2
    assert sorted(row["id"] for row in _read(latest)[1]) == [1, 2]
    schema["options"]["scan.snapshot-id"] = "1"
    historical = Table.from_resolved_schema(str(root), json.dumps(schema))
    assert _read(historical) == (1, [{"id": 1, "name": "a"}])
    schema["options"]["scan.snapshot-id"] = "3"
    missing = Table.from_resolved_schema(str(root), json.dumps(schema))
    with pytest.raises(ValueError, match="scan.snapshot-id=3 did not resolve"):
        missing.new_read_builder().new_scan()
    assert "scan.snapshot-id" not in latest.schema().options


def test_resolved_branch_snapshot_tag_and_empty_plan(resolved_source):
    root, schema = resolved_source
    branch_root = root / "branch" / "branch-dev"
    (branch_root / "snapshot").mkdir(parents=True)
    shutil.copy(root / "snapshot" / "snapshot-1", branch_root / "snapshot" / "snapshot-1")
    (branch_root / "tag").mkdir()
    shutil.copy(root / "snapshot" / "snapshot-1", branch_root / "tag" / "tag-release")
    # Construction/planning need no catalog or latest schema file in the branch.
    table = Table.from_resolved_schema(str(root), json.dumps(schema), branch="dev")
    assert table.branch() == "dev"
    assert table.latest_snapshot().id == 1
    assert table.new_read_builder().new_scan().plan().snapshot_id() == 1
    schema["options"]["scan.tag-name"] = "release"
    tagged = Table.from_resolved_schema(str(root), json.dumps(schema), branch="dev")
    plan = tagged.new_read_builder().with_filter(
        {"method": "equal", "field": "id", "literals": [99]}).new_scan().plan()
    assert plan.snapshot_id() == 1
    assert plan.splits() == []
    schema["options"].pop("scan.tag-name")
    empty = Table.from_resolved_schema(str(root), json.dumps(schema), branch="empty")
    assert empty.new_read_builder().new_scan().plan().snapshot_id() is None


def test_resolved_schema_does_not_load_catalog(tmp_path):
    schema = {"version": 3, "id": 0, "fields": [{"id": 0, "name": "id", "type": "INT"}],
              "highestFieldId": 0, "partitionKeys": [], "primaryKeys": [],
              "options": {}, "timeMillis": 0}
    table = Table.from_resolved_schema(tmp_path.as_uri(), json.dumps(schema), options={})
    assert table.new_read_builder().new_scan().plan().snapshot_id() is None


@pytest.mark.parametrize("invalid", ["{", "{}", '{"fields": null}'])
def test_resolved_schema_rejects_invalid_json(tmp_path, invalid):
    with pytest.raises(ValueError, match="Invalid table schema JSON"):
        Table.from_resolved_schema(str(tmp_path), invalid)


@pytest.mark.parametrize("change", ["duplicate_id", "duplicate_name", "missing_pk"])
def test_resolved_schema_validates_structure(resolved_source, change):
    root, schema = resolved_source
    if change == "duplicate_id":
        schema["fields"][1]["id"] = schema["fields"][0]["id"]
    elif change == "duplicate_name":
        schema["fields"][1]["name"] = schema["fields"][0]["name"]
    else:
        schema["primaryKeys"] = ["missing"]
    with pytest.raises(ValueError):
        Table.from_resolved_schema(str(root), json.dumps(schema))


@pytest.mark.parametrize("kwargs", [{"branch": "../escape"}, {"database": ""}, {"table": "../t"}])
def test_resolved_schema_validates_metadata_identity(resolved_source, kwargs):
    root, schema = resolved_source
    with pytest.raises(ValueError):
        Table.from_resolved_schema(str(root), json.dumps(schema), **kwargs)


def test_resolved_file_io_options_require_strings(resolved_source):
    root, schema = resolved_source
    with pytest.raises(TypeError):
        Table.from_resolved_schema(str(root), json.dumps(schema), options={"key": True})


def test_read_plans_retains_each_snapshot_and_empty_result(resolved_source):
    root, schema = resolved_source
    table = Table.from_resolved_schema(str(root), json.dumps(schema))
    first = table.copy({"scan.snapshot-id": "1"}).new_read_builder().new_scan().plan()
    current = table.new_read_builder().new_scan().plan()
    plans = [current, first[:0], pickle.loads(pickle.dumps(first))]
    read = table.new_read_builder().with_projection(["name"]).with_include_row_kind(True).new_read()
    readers = read.read_plans(plans)
    assert [reader.schema.names for reader in readers] == [["rowkind", "name"]] * 3
    # Each reader can be consumed independently, including transported plans.
    names = [sorted(name for batch in reader for name in batch.column(1).to_pylist())
             for reader in reversed(readers)]
    assert names == [["a"], [], ["a", "b"]]


def test_resolved_schema_keeps_query_authorization_guard(resolved_source):
    root, schema = resolved_source
    plan = Table.from_resolved_schema(str(root), json.dumps(schema)).new_read_builder().new_scan().plan()
    schema["options"]["query-auth.enabled"] = "true"
    table = Table.from_resolved_schema(str(root), json.dumps(schema))
    builder = table.new_read_builder()
    with pytest.raises(NotImplementedError, match="query-auth"):
        builder.new_scan().plan()
    with pytest.raises(NotImplementedError, match="query-auth"):
        builder.new_read().read([])
    with pytest.raises(NotImplementedError, match="query-auth"):
        builder.new_read().read_plans([plan, plan])


def test_catalog_schema_copy_replaces_options_and_keeps_branch(resolved_source):
    root, schema = resolved_source
    original = Table.from_resolved_schema(str(root), json.dumps(schema))
    schema["options"]["scan.snapshot-id"] = "1"
    historical = original.copy_with_resolved_schema(json.dumps(schema))
    assert _read(historical) == (1, [{"id": 1, "name": "a"}])
    schema["options"].pop("scan.snapshot-id")
    schema["fields"][1]["name"] = "renamed"
    schema["id"] = 1
    resolved = historical.copy_with_resolved_schema(json.dumps(schema))
    assert _read(resolved, {"method": "equal", "field": "renamed", "literals": ["b"]}) == (
        2, [{"id": 2, "renamed": "b"}])
    assert _read(historical)[0] == 1
    branch_root = root / "branch" / "branch-dev"
    (branch_root / "snapshot").mkdir(parents=True)
    shutil.copy(root / "snapshot" / "snapshot-1", branch_root / "snapshot" / "snapshot-1")
    # No branch schema file: the catalog has already provided the complete schema.
    branch = resolved.copy_with_resolved_schema(json.dumps(schema), branch="dev")
    assert branch.branch() == "dev"
    plan = branch.new_read_builder().new_scan().plan()
    assert plan.snapshot_id() == 1
    file, = plan[0].data_files()
    assert file.schema_id == 0
    assert file.physical_columns is None
    assert file.value_stats.fields is None
    assert branch.copy_with_resolved_schema(json.dumps(schema)).branch() == "dev"
    assert branch.copy_with_resolved_schema(json.dumps(schema), branch="main").latest_snapshot().id == 2


def test_bind_view_switches_branch_before_applying_the_schema(resolved_source):
    root, schema = resolved_source
    catalog = PaimonCatalog({"warehouse": str(root.parent.parent)})
    table = catalog.get_table("db.t")
    table.create_tag("base", 1)
    table.create_branch("dev", "base")
    schema["options"]["read.batch-size"] = "16"
    view = table._with_catalog(catalog, branch="dev", schema_json=json.dumps(schema))
    assert view.branch() == "dev"
    assert view.schema().options["read.batch-size"] == "16"
    assert view.latest_snapshot().id == 1
    assert table.latest_snapshot().id == 2
    assert table._with_catalog(catalog, branch="main") is table


@pytest.mark.parametrize("schema_json", ["{", "{}"])
def test_catalog_schema_copy_rejects_invalid_json(resolved_source, schema_json):
    root, schema = resolved_source
    table = Table.from_resolved_schema(str(root), json.dumps(schema))
    with pytest.raises(ValueError, match="Invalid table schema JSON"):
        table.copy_with_resolved_schema(schema_json)


def test_catalog_schema_copy_validates_branch_and_structure(resolved_source):
    root, schema = resolved_source
    table = Table.from_resolved_schema(str(root), json.dumps(schema))
    with pytest.raises(ValueError):
        table.copy_with_resolved_schema(json.dumps(schema), branch="../escape")
    schema["fields"][1]["id"] = schema["fields"][0]["id"]
    with pytest.raises(ValueError):
        table.copy_with_resolved_schema(json.dumps(schema))


@pytest.mark.parametrize("external", [False, True])
@pytest.mark.parametrize("object_name", ["t", "t$branch_main", "t$branch_dev"])
def test_resolved_rest_response_uses_snapshot_owner_and_refreshes_managed_tokens(
    resolved_source, external, object_name
):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    root, schema = resolved_source
    snapshot = json.loads((root / "snapshot" / "snapshot-1").read_text())
    expected_branch = object_name.partition("$branch_")[2] or "main"
    if external and expected_branch == "dev":
        branch_root = root / "branch" / "branch-dev"
        for directory, filename in [("schema", "schema-0"), ("snapshot", "snapshot-1")]:
            (branch_root / directory).mkdir(parents=True)
            shutil.copy(root / directory / filename, branch_root / directory / filename)
    requests = []
    token_requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append(self.path)
            if self.path.endswith('/token'):
                token_requests.append(self.path)
                # Expire the first token to verify that subsequent FileIO refreshes it.
                response = {"token": {}, "expiresAtMillis": (
                    0 if len(token_requests) == 1 else 4102444800000)}
            elif self.path.endswith('/snapshot'):
                # Disk has snapshot 2; REST snapshot 1 must remain authoritative.
                response = {"snapshot": {"snapshot": snapshot}}
            else:
                self.send_error(500, "Unexpected metadata request")
                return
            body = json.dumps(response).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        # PyPaimon and older REST servers do not include `database`.
        response = {"id": "table-uuid", "name": object_name, "path": str(root),
                    "isExternal": external, "schemaId": schema['id'], "schema": schema}
        table = Table.from_rest_response(
            json.dumps(response),
            database='db',
            table=object_name,
            rest_options={
                'uri': 'http://127.0.0.1:%d' % server.server_port,
                'warehouse': 'test', 'token.provider': 'bear', 'token': 'test-token',
                'data-token.enabled': 'true',
            },
        )
        assert table.branch() == expected_branch
        assert table.uuid() == 'table-uuid'
        builder = table.new_batch_write_builder()
        builder.new_write().close()
        builder.new_commit().close()
        assert len(token_requests) == (0 if external else 1)
        assert all(path.endswith('/token') for path in requests)
        # Workers must refresh an expired token and keep the original snapshot owner.
        table = pickle.loads(pickle.dumps(table))
        rows = [{'id': 1, 'name': 'a'}]
        if external:
            expected = (1, rows) if expected_branch == 'dev' else (2, rows + [{'id': 2, 'name': 'b'}])
            assert _read(table) == expected
            assert requests == []
            return
        assert _read(table) == (1, rows)
        assert all(path.endswith(('/token', '/snapshot')) for path in requests)
        # Java switchToBranch uses the base identifier for main, including an
        # explicitly supplied $branch_main alias.
        encoded_name = 't' if expected_branch == 'main' else object_name.replace('$', '%24')
        snapshot_paths = [path for path in requests if path.endswith('/snapshot')]
        assert snapshot_paths
        assert all(path.endswith(
            f'/databases/db/tables/{encoded_name}/snapshot') for path in snapshot_paths)
        assert _read(pickle.loads(pickle.dumps(table))) == (1, rows)
        assert len(token_requests) == 2
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize(("database", "table"), [("db", "wrong"), ("wrong", "t")])
def test_resolved_rest_response_rejects_identity_mismatch(resolved_source, database, table):
    root, schema = resolved_source
    response = {"id": "table-uuid", "database": "db", "name": "t", "path": str(root),
                "isExternal": True, "schemaId": schema["id"], "schema": schema}
    # Identity validation must run before REST auth/cache initialization.
    with pytest.raises(ValueError, match="does not match requested identifier"):
        Table.from_rest_response(
            json.dumps(response), database=database, table=table, rest_options={})


@pytest.mark.parametrize(("change", "message"), [
    ("duplicate_id", "duplicate field id"),
    ("missing_primary_key", "primary key"),
    ("missing_partition_key", "partition fields"),
])
def test_resolved_rest_response_validates_schema_structure(resolved_source, change, message):
    root, schema = resolved_source
    if change == "duplicate_id":
        schema["fields"][1]["id"] = schema["fields"][0]["id"]
    elif change == "missing_primary_key":
        schema["primaryKeys"] = ["missing"]
    else:
        schema["partitionKeys"] = ["missing"]
    response = {"id": "table-uuid", "database": "db", "name": "t", "path": str(root),
                "isExternal": True, "schemaId": schema["id"], "schema": schema}
    with pytest.raises(ValueError, match=message):
        Table.from_rest_response(json.dumps(response), database="db", table="t", rest_options={
            "uri": "http://127.0.0.1:1", "warehouse": "test",
            "token.provider": "bear", "token": "test-token",
        })


@pytest.mark.parametrize('response', ['{', '{}'])
def test_resolved_rest_response_rejects_missing_metadata(response):
    with pytest.raises(ValueError):
        Table.from_rest_response(response, database='db', table='t', rest_options={
            'uri': 'http://127.0.0.1:1', 'warehouse': 'test',
            'token.provider': 'bear', 'token': 'test-token',
        })
