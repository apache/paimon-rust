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

import json
import os
import shutil
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pytest

from pypaimon_rust import CatalogError, Instant, PaimonCatalog, RowIdPlan, Table
from pypaimon_rust.datafusion import SQLContext


@pytest.fixture
def branch_tables(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.bdb")
    ctx.sql("CREATE TABLE paimon.bdb.t (id INT, dt STRING) PARTITIONED BY (dt)")
    ctx.sql("INSERT INTO paimon.bdb.t VALUES (1, 'blue')")
    ctx.sql("INSERT INTO paimon.bdb.t VALUES (2, 'main')")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    main = catalog.get_table("bdb.t")
    root = Path(main.location())

    # Build branch metadata from actual committed schema/snapshot files, matching
    # BranchManager.create_branch_from_tag. Manifests and data remain shared.
    for branch in ("blue", "empty"):
        branch_root = root / "branch" / ("branch-" + branch)
        (branch_root / "schema").mkdir(parents=True)
        shutil.copy(root / "schema" / "schema-0", branch_root / "schema" / "schema-0")
    blue = root / "branch" / "branch-blue"
    (blue / "snapshot").mkdir()
    shutil.copy(root / "snapshot" / "snapshot-1", blue / "snapshot" / "snapshot-1")
    (blue / "tag").mkdir()
    shutil.copy(root / "snapshot" / "snapshot-1", blue / "tag" / "tag-blue")
    ctx.sql("CALL sys.create_tag(table => 'bdb.t', tag => 'main', snapshot_id => 2)")
    return main, catalog.get_table("bdb.t$branch_blue"), catalog.get_table("bdb.t$branch_empty")


@pytest.mark.parametrize("by_name", [True, False])
def test_rollback_restores_expired_snapshot_and_removes_newer_metadata(branch_tables, by_name):
    main, blue, _ = branch_tables
    root = Path(main.location())
    main.create_tag("restore", 1, time_retained="1 d")
    tag = root / "tag" / "tag-restore"
    saved = json.loads(tag.read_text())
    saved.update(operation="WRITE", refreshState={"sourceSnapshots": {"db.orders": 3}})
    tag.write_text(json.dumps(saved))
    (root / "snapshot" / "snapshot-1").unlink()
    (root / "snapshot" / "EARLIEST").write_text("2")
    (root / "changelog").mkdir()
    shutil.copy(root / "snapshot" / "snapshot-2", root / "changelog" / "changelog-2")
    # Simulate an earlier attempt which moved LATEST but failed to delete a snapshot.
    (root / "snapshot" / "LATEST").write_text("1")
    main.rollback_to(Instant.tag("restore") if by_name else Instant.snapshot(1))
    assert main.latest_snapshot().id == 1
    assert main.list_snapshot_ids() == [1]
    assert main.list_tag_names() == ["restore"]
    assert (root / "snapshot" / "EARLIEST").read_text() == "1"
    del saved["tagCreateTime"], saved["tagTimeRetained"]
    assert json.loads((root / "snapshot" / "snapshot-1").read_text()) == saved
    assert (root / "changelog" / "LATEST").read_text() == "-1"
    assert not (root / "changelog" / "changelog-2").exists()
    assert blue.list_tag_names() == ["blue"]
    assert blue.latest_snapshot().id == 1


def test_system_filter_arrow_literals(branch_tables):
    main, _, _ = branch_tables

    def select(predicate):
        reader = main.new_system_read("snapshots").with_projection(["snapshot_id"])
        return reader.with_filter(predicate).read().column(0).to_pylist()

    first = {"method": "equal", "field": "snapshot_id", "literals": [pa.scalar(1)]}
    assert select(first) == [1]
    assert select({"method": "notIn", "field": "commit_time", "literals": ["invalid", None]}) == []
    aware = pa.scalar(0, pa.timestamp("ms", "UTC"))
    local = main.new_system_read("snapshots").with_projection(["commit_time"]).read().column(0)[0]
    local_ids = select({"method": "equal", "field": "commit_time", "literals": [local]})
    assert local_ids
    for values in ([aware, local], [local, aware]):
        assert select({"method": "in", "field": "commit_time", "literals": values}) == local_ids
    other = {"method": "equal", "field": "commit_time", "literals": [aware]}
    assert select({"method": "or", "children": [first, other]}) == [1]
    assert select({"method": "notIn", "field": "snapshot_id",
                   "literals": [pa.scalar(None, pa.int64()), 1]}) == []


def test_aggregation_fields_matches_sql(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.agg (id INT PRIMARY KEY, total BIGINT) WITH (
        'bucket'='1', 'merge-engine'='aggregation', 'fields.total.aggregate-function'='sum')""")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    table = catalog.get_table("default.agg")
    sql = pa.Table.from_batches(ctx.sql('SELECT * FROM paimon.default."agg$aggregation_fields"'))
    native = table.new_system_read("aggregation_fields").read()
    assert native.schema == sql.schema
    assert native.to_pylist() == sql.to_pylist()
    assert table.new_system_read("aggregation_fields").with_limit(1).read().num_rows == 1

    read = table.new_system_read("aggregation_fields").with_projection(["function"])
    read.with_filter({"method": "equal", "field": "field_name", "literals": ["total"]})
    assert read.read().to_pylist() == [{"function": "[sum]"}]

    catalog.alter_table("default.agg", json.dumps([
        dict(action="addColumn", fieldNames=["extra"], dataType="INT"),
    ]))
    assert table.new_system_read("aggregation_fields").read().equals(native)
    refreshed = catalog.get_table("default.agg").new_system_read("aggregation_fields").read()
    assert refreshed.column("field_name").to_pylist() == ["id", "total", "extra"]


def test_physical_files_size_matches_sql(tmp_path, branch_tables):
    main, _, _ = branch_tables
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    sql = pa.Table.from_batches(ctx.sql('SELECT * FROM paimon.bdb."t$physical_files_size"'))
    native = main.new_system_read("physical_files_size").read()
    assert native.schema == sql.schema
    assert native.to_pylist() == sql.to_pylist()
    assert native.column("data_file_count").to_pylist() == [2]
    assert native.column("data_file_size")[0].as_py() > 0
    read = main.new_system_read("physical_files_size").with_projection(["index_file_size"])
    read.with_filter({"method": "equal", "field": "data_file_count", "literals": [0]})
    assert read.read().num_rows == 0
    assert main.new_system_read("physical_files_size").with_projection([]).read().num_rows == 1


def test_branch_rollback_only_cleans_selected_branch(branch_tables):
    main, blue, _ = branch_tables
    root = Path(main.location())
    branch = root / "branch" / "branch-blue"
    shutil.copy(root / "snapshot" / "snapshot-2", branch / "snapshot" / "snapshot-2")
    for target in (Instant.snapshot(3), Instant.tag("main")):
        with pytest.raises(CatalogError) as missing:
            blue.rollback_to(target)
        assert missing.value.code == 404
        assert blue.list_snapshot_ids() == [1, 2]
    blue.rollback_to(Instant.snapshot(1))
    assert blue.list_snapshot_ids() == [1]
    assert main.latest_snapshot().id == 2
    assert main.list_tag_names() == ["main"]


def test_table_from_path_loads_latest_persisted_schema(tmp_path, branch_tables):
    main, _, _ = branch_tables
    root = Path(main.location())
    schema = json.loads((root / "schema" / "schema-0").read_text())
    schema.update(id=3, comment="latest")
    (root / "schema" / "schema-3").write_text(json.dumps(schema))
    for path in (str(root), root.as_uri()):
        table = Table.from_path(path, options={})
        assert table.schema().comment == "latest"
        assert table.identifier() == main.identifier()
        assert table.uuid() == main.uuid()
        assert table.latest_snapshot().id == 2
        assert table.schema_manager().schema(0) is not None
        assert table.latest_snapshot(branch="blue").id == 1
    with pytest.raises(ValueError, match="No schema found"):
        Table.from_path(str(tmp_path / "missing"))
    (root / "schema" / "schema-4").write_text("{")
    with pytest.raises(ValueError, match="parse schema"):
        Table.from_path(str(root))


@pytest.mark.parametrize("directory, database", [("analytics.v2.db", "analytics.v2"), ("data", "unknown")])
def test_table_from_path_keeps_literal_names_on_restore(tmp_path, branch_tables, directory, database):
    main, _, _ = branch_tables
    name = "events.v2$branch_archive"
    root = tmp_path / directory / name
    shutil.copytree(main.location(), root)
    full_name = name if database == "unknown" else f"{database}.{name}"
    os.utime(root / "schema" / "schema-0", (1700000000, 1700000000))
    table = Table.from_path(str(root) + "/")
    restored = Table.from_resolved_schema(str(root), table.schema_json())
    for view in (table, restored):
        assert view.identifier() == full_name
        assert view.identifier_parts() == (database, name)
        assert view.branch() == "main"
        assert view.uuid() == f"{full_name}.1700000000000"
        assert view.latest_snapshot().id == 2
    blue = Table.from_resolved_schema(str(root), table.schema_json(), branch="blue")
    assert blue.uuid().startswith(f"{full_name}$branch_blue.")
    assert blue.latest_snapshot().id == 1


def test_historical_branch_head_cannot_be_updated(branch_tables):
    table = branch_tables[0]
    for view in (table.copy({"scan.snapshot-id": "1"}),
                 table.copy_without_time_travel({"scan.snapshot-id": "1"})):
        with pytest.raises(ValueError, match="historical"):
            view.create_branch("work")
        with pytest.raises(ValueError, match="historical"):
            view.fast_forward("blue")
    assert not table.branch_exists("work")


def test_create_branch_if_absent(branch_tables):
    table = branch_tables[0]
    assert table.branch_exists("main")
    table.create_branch("main", ignore_if_exists=True)
    table.create_branch("main", "unknown", ignore_if_exists=True)
    with pytest.raises(CatalogError, match="default branch"):
        table.create_branch("main")
    table.create_branch("work", ignore_if_exists=True)
    table.create_branch("work", "unknown", ignore_if_exists=True)
    assert table.list_branches().count("work") == 1
    with pytest.raises(CatalogError):
        table.create_branch("work")


def test_catalog_tag_operations_and_branch_source(tmp_path, branch_tables):
    main, blue, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.rename_tag("bdb.t", "main", "moved")
    catalog.replace_tag("bdb.t", "moved", snapshot_id=1)
    assert main.get_tag_json("main") is None
    assert json.loads(main.get_tag_json("moved"))["id"] == 1
    catalog.create_branch("bdb.t$branch_blue", "copy", from_tag="blue")
    assert catalog.get_table("bdb.t$branch_copy").latest_snapshot().id == blue.latest_snapshot().id
    rows, token = catalog.list_partitions_paged("bdb.t", -1, "ignored")
    assert len(rows) == 2 and token is None


def test_table_from_path_normalizes_relative_parents(tmp_path, branch_tables, monkeypatch):
    main, _, _ = branch_tables
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.chdir(work)
    for location in ("../bdb.db/t", "file:../bdb.db/t", "missing/../../bdb.db/t"):
        table = Table.from_path(location)
        assert table.location() == main.location()
        assert table.latest_snapshot().id == 2


@pytest.mark.parametrize("warehouse, database", [
    ("with space", "d"), ("plain", "d"), ("with space", "d%20#one"), ("single", "d"),
])
def test_file_uri_round_trip_preserves_literal_table_names(tmp_path, warehouse, database):
    root = tmp_path / warehouse
    uri = f"file:{root}" if warehouse == "single" else root.as_uri()
    catalog = PaimonCatalog({"warehouse": uri})
    schema = json.dumps(dict(fields=[dict(id=0, name="v", type="INT")],
                             primaryKeys=[], partitionKeys=[], options={"bucket": "-1"}))
    catalog.create_database(database)
    names = ["t x", "t%20x", "t%2520x", "t#one", "t%25"]
    for value, name in enumerate(names):
        catalog.create_table((database, name), schema)
        builder = catalog.get_table((database, name)).new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(pa.record_batch({"v": pa.array([value], type=pa.int32())}))
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()

    db_uri = (root / f"{database}.db").as_uri().replace(root.as_uri(), uri)
    assert catalog.get_database_path(database) == db_uri
    for value, name in enumerate(names):
        identifier = (database, name)
        table = catalog.get_table(identifier)
        location = table.location()
        split, = table.new_read_builder().new_scan().plan().splits()
        file, = split.data_files()
        bucket = table.bucket_path(split.partition_bytes(), split.bucket(), relative=True)
        path = table.file_io().get_file_status(f"{location}/{bucket}/{file.file_name}").path
        assert catalog.file_io().exists(path)
        assert len(table.file_io().read_ranges([(path, 0, 1)])[0]) == 1
        expected = (root / f"{database}.db" / name).as_uri().replace(root.as_uri(), uri)
        assert location == catalog.get_table_path(identifier) == expected
        resolved = catalog.table_from_resolved_schema(identifier, location, table.schema_json())
        assert resolved.location() == location
        for reopened in (
            resolved, Table.from_path(location),
            Table.from_resolved_schema(location, table.schema_json()),
            Table.from_resolved_schema(location, table.schema_json(), database=database, table=name),
        ):
            assert reopened.identifier_parts() == identifier
            read = reopened.new_read_builder()
            batches = read.new_read().read(read.new_scan().plan().splits())
            assert pa.Table.from_batches(batches).to_pylist() == [{"v": value}]


@pytest.mark.parametrize("warehouse", ["plain", "with space", "single"])
def test_file_io_decodes_only_catalog_uri_components(tmp_path, warehouse):
    root = tmp_path / warehouse
    uri = f"file:{root}" if warehouse == "single" else root.as_uri()
    catalog = PaimonCatalog({"warehouse": uri})
    catalog.create_database("d")
    schema = json.dumps(dict(fields=[dict(id=0, name="v", type="INT")],
                             primaryKeys=[], partitionKeys=[], options={}))
    for name in ["t x", "t%20x"]:
        catalog.create_table(("d", name), schema)
        partition = root / "d.db" / name / "pt=a%2Fb"
        partition.mkdir()
        (partition / "data").write_text(name)

    assert catalog.file_io().exists(uri)
    for name in ["t x", "t%20x"]:
        table = catalog.get_table(("d", name))
        path = table.location() + "/pt=a%2Fb"
        for io in (table.file_io(), catalog.file_io()):
            entry, = io.list_status(path)
            with io.new_input_stream(entry.path) as stream:
                assert stream.read() == name.encode()
            status = io.get_file_status(path + "/data")
            assert status.size == len(name)
            assert bytes(io.read_ranges([(status.path, 0, -1)])[0]) == name.encode()
            ranges = pa.StructArray.from_arrays(
                [pa.array([entry.path]).dictionary_encode(), pa.array([0]), pa.array([-1])],
                names=["file", "offset", "length"],
            )
            assert io.read_ranges(ranges).to_pylist() == [name.encode()]
        io = table.file_io()
        with io.new_output_stream(path + "/stream") as stream:
            stream.write(name.encode())
        assert (root / "d.db" / name / "pt=a%2Fb" / "stream").read_text() == name
        assert io.try_to_write_atomic(path + "/other", name)
        assert io.rename(path + "/other", path + "/renamed")
        io.copy_file(path + "/renamed", path + "/copy")
        assert (root / "d.db" / name / "pt=a%2Fb" / "copy").read_text() == name
        assert io.delete(path + "/copy")


@pytest.mark.parametrize("suffix", ["#tag", "?tag"])
def test_file_io_preserves_literal_warehouse_suffix(tmp_path, suffix):
    root = tmp_path / ("wh" + suffix)
    other = tmp_path / "wh"
    schema = json.dumps(dict(fields=[dict(id=0, name="v", type="INT")],
                             primaryKeys=[], partitionKeys=[], options={}))
    for directory in (other, root):
        catalog = PaimonCatalog({"warehouse": f"file://{directory}"})
        catalog.create_database("d")
        catalog.create_table("d.t", schema)
        catalog.create_table(("d", "t x"), schema)

    table = catalog.get_table("d.t")
    for name, io in (("table", table.file_io()), ("catalog", catalog.file_io())):
        assert io.try_to_write_atomic(table.location() + "/" + name, "target")
        assert not (other / "d.db" / "t" / name).exists()
        assert (root / "d.db" / "t" / name).read_text() == "target"
    escaped = catalog.get_table(("d", "t x"))
    assert Path(Table.from_path(escaped.location()).location()) == root / "d.db" / "t x"


def test_file_io_resolved_table_uses_its_own_root(tmp_path, branch_tables):
    main, _, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": tmp_path.as_uri()})
    root = tmp_path / "nested" / "d.db" / "t x"
    for name in ("t x", "t%20x"):
        directory = root.with_name(name)
        shutil.copytree(main.location(), directory)
        (directory / "payload").write_text(name)

    for table in (catalog.table_from_resolved_schema("d.t", root.as_uri(), main.schema_json()),
                  Table.from_path(root.as_uri()), Table.from_resolved_schema(root.as_uri(), main.schema_json())):
        with table.file_io().new_input_stream(root.as_uri() + "/payload") as stream:
            assert stream.read() == b"t x"


@pytest.mark.parametrize("suffix", ["", "/", "//", "///"])
def test_file_io_equivalent_warehouse_spellings(tmp_path, suffix):
    root = tmp_path / "warehouse"
    for name in ("t x", "t%20x"):
        directory = root / "d.db" / name
        directory.mkdir(parents=True)
        (directory / "payload").write_text(name)
    target = root / "d.db" / "t x"
    repeated = tmp_path.as_uri() + "//warehouse"
    for warehouse in (root.as_uri(), f"file:{root}", f"file://localhost{root}", str(root), repeated):
        catalog = PaimonCatalog({"warehouse": warehouse + suffix})
        io = catalog.file_io()
        for uri in (target.as_uri(), repeated + "/d.db//t%20x"):
            with io.new_input_stream(uri + "/payload") as stream:
                assert stream.read() == b"t x"
            assert not io.exists(uri + "/payload/")
            with io.new_output_stream(uri + "/marker") as stream:
                stream.write(b"target")
            assert not (root / "d.db" / "t%20x" / "marker").exists()
            assert (target / "marker").read_bytes() == b"target"
            (target / "marker").unlink()
        with io.new_input_stream(str(root / "d.db" / "t%20x" / "payload")) as stream:
            assert stream.read() == b"t%20x"

        # Verify the generated paths against disk, not just a round trip through FileIO.
        for name in ("t x", "t%20x"):
            table = catalog.get_table_path(("d", name))
            for size in (None, len(name)):
                with io.new_input_stream(table + "/payload", file_size=size) as stream:
                    assert stream.read() == name.encode()
            with io.new_output_stream(table + "/written") as stream:
                stream.write(name.encode())
            written = root / "d.db" / name / "written"
            assert list((root / "d.db").glob("*/written")) == [written]
            assert written.read_text() == name
            written.unlink()


@pytest.mark.parametrize("encoded, physical, ambiguous", [
    ("wh%2Fsub", "wh/sub", False), ("wh%2fsub", "wh/sub", False),
    ("%2e/warehouse", "warehouse", False), ("outer/%2e%2e/warehouse", "warehouse", False),
    ("warehouse/outer/%2e%2e", "warehouse", True),
    # An encoded parent cannot be a table name.
    ("warehouse/tmp.db/%2e%2e", "warehouse", False),
    ("warehouse/tmp.db/sub/%2e%2e/%2e%2e", "warehouse", True),
])
def test_file_io_encoded_warehouse(tmp_path, encoded, physical, ambiguous):
    catalog = PaimonCatalog({"warehouse": tmp_path.as_uri() + "/" + encoded})
    catalog.create_database("d")
    schema = json.dumps(dict(fields=[dict(id=0, name="v", type="INT")],
                             primaryKeys=[], partitionKeys=[], options={}))
    catalog.create_table(("d", "t x"), schema)
    table = catalog.get_table(("d", "t x"))
    target = tmp_path / physical / "d.db/t x"
    other = tmp_path / encoded / "d.db/t%20x"
    for directory, value in ((target, b"target"), (other, b"other")):
        partition = directory / "pt=a%2Fb"
        partition.mkdir(parents=True)
        (partition / "payload").write_bytes(value)

    # A second catalog may normalize dot segments but keep encoded separators.
    alias = PaimonCatalog({"warehouse": tmp_path.as_uri() + "/outer/%2e%2e/" + encoded})
    alternate = alias.get_table(("d", "t x"))
    reopened = Table.from_path(table.location())
    restored = Table.from_resolved_schema(alternate.location(), table.schema_json())
    canonical = PaimonCatalog({"warehouse": (tmp_path / physical).as_uri()})
    for owner in (catalog, alias, canonical, table, alternate, reopened, restored):
        io = owner.file_io()
        for uri in (catalog.get_table_path(("d", "t x")), alternate.location(), target.as_uri()):
            # A different catalog's alias can also be a literal path under the canonical root.
            literal = ambiguous and owner is canonical and uri != target.as_uri()
            path = uri + "/pt=a%2Fb/payload"
            with io.new_input_stream(path) as stream:
                assert stream.read() == (b"other" if literal else b"target")
            with io.new_output_stream(path + ".out") as stream:
                stream.write(b"written")
            marker = (other if literal else target) / "pt=a%2Fb/payload.out"
            assert list(tmp_path.rglob("payload.out")) == [marker]
            assert marker.read_bytes() == b"written"
            marker.unlink()
        with io.new_input_stream(str(other / "pt=a%2Fb/payload")) as stream:
            assert stream.read() == b"other"


@pytest.mark.parametrize("relative", [False, True])
@pytest.mark.parametrize("filename", ["payload", "index.db"])
def test_file_io_literal_files_below_warehouse(tmp_path, monkeypatch, relative, filename):
    monkeypatch.chdir(tmp_path)
    warehouse = tmp_path / "wh"
    warehouse.mkdir()
    root = "file:wh" if relative else warehouse.as_uri()
    io = PaimonCatalog({"warehouse": root}).file_io()
    (warehouse / filename).write_bytes(b"keep")
    for name in ("%2e", "nested/%2e%2e"):
        directory = warehouse / name
        directory.mkdir(parents=True)
        (directory / filename).write_bytes(b"literal")
        path = f"{root}/{name}/{filename}"
        with io.new_input_stream(path) as stream:
            assert stream.read() == b"literal"
        with io.new_output_stream(path) as stream:
            stream.write(b"written")
        assert (directory / filename).read_bytes() == b"written"
        assert (warehouse / filename).read_bytes() == b"keep"


@pytest.mark.parametrize("relative", [False, True])
def test_file_io_literal_path_is_stable_after_create_table(tmp_path, monkeypatch, relative):
    monkeypatch.chdir(tmp_path)
    warehouse = tmp_path / "wh"
    root = "file:wh" if relative else warehouse.as_uri()
    catalog = PaimonCatalog({"warehouse": root})
    catalog.create_database("d")
    io = catalog.file_io()
    alias = PaimonCatalog({"warehouse": root + "/.//%2e"})
    path = alias.get_table_path("d.t") + "/payload"
    literal = warehouse / "%2e/d.db/t/payload"
    target = warehouse / "d.db/t/payload"

    with io.new_output_stream(path) as stream:
        stream.write(b"original")
    assert literal.read_bytes() == b"original"
    with io.new_input_stream(path) as stream:
        assert stream.read() == b"original"

    schema = dict(fields=[dict(id=0, name="v", type="INT")], primaryKeys=[], partitionKeys=[], options={})
    catalog.create_table("d.t", json.dumps(schema))
    # Only the alias includes the encoded dot in its configured warehouse.
    with alias.file_io().new_output_stream(path) as stream:
        stream.write(b"keep")
    assert target.read_bytes() == b"keep"
    with io.new_input_stream(path) as stream:
        assert stream.read() == b"original"
    with io.new_output_stream(path) as stream:
        stream.write(b"changed")
    assert literal.read_bytes() == b"changed"
    assert target.read_bytes() == b"keep"
    with alias.file_io().new_input_stream(path) as stream:
        assert stream.read() == b"keep"


@pytest.mark.parametrize("relative", [False, True])
def test_file_io_keeps_literal_suffix_inside_table(tmp_path, monkeypatch, relative):
    monkeypatch.chdir(tmp_path)
    root = tmp_path / "wh"
    catalog = PaimonCatalog({"warehouse": "file:wh" if relative else root.as_uri()})
    catalog.create_database("d")
    schema = dict(fields=[dict(id=0, name="v", type="INT")], primaryKeys=[], partitionKeys=[], options={})
    for name in ("t", "other"):
        catalog.create_table(("d", name), json.dumps(schema))

    suffix = "%2e%2e/%2e%2e/d.db/other/payload"
    literal = root / "d.db/t" / suffix
    literal.parent.mkdir(parents=True)
    other = root / "d.db/other/payload"
    other.write_bytes(b"keep")
    table = catalog.get_table("d.t")
    for io, path in ((catalog.file_io(), catalog.get_table_path("d.t")), (table.file_io(), table.location())):
        literal.write_bytes(b"literal")
        with io.new_input_stream(f"{path}/{suffix}") as stream:
            assert stream.read() == b"literal"
        with io.new_output_stream(f"{path}/{suffix}") as stream:
            stream.write(b"written")
        assert literal.read_bytes() == b"written"
        assert other.read_bytes() == b"keep"


def test_file_uri_warehouse_does_not_match_sibling(tmp_path, branch_tables):
    main, _, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": (tmp_path / "with space").as_uri()})
    sibling = str(tmp_path / "with space2" / "d.db" / "t")
    table = catalog.table_from_resolved_schema("d.t", sibling, main.schema_json())
    assert table.location() == sibling


@pytest.mark.parametrize("warehouse", ["file:///", "file:////"])
def test_file_uri_root_preserves_separator(branch_tables, warehouse):
    main, _, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": warehouse})
    assert catalog.get_table_path("d.t#one") == "file:///d.db/t%23one"
    assert catalog.file_io().exists(Path(main.location()).as_uri())
    assert catalog.file_io().exists(Path(main.location()).as_uri().replace("file:///", "file://localhost/"))
    table = catalog.table_from_resolved_schema("d.t#one", "/d.db/t#one", main.schema_json())
    assert table.location() == "file:///d.db/t%23one"


def test_relative_file_uri_rejects_invalid_utf8():
    with pytest.raises(ValueError, match="Invalid file URI"):
        PaimonCatalog({"warehouse": "file:bad%FF"})
    with pytest.raises(ValueError, match="Invalid file URI"):
        Table.from_path("file:bad%FF")


def test_table_from_path_decodes_file_uri_once(tmp_path, branch_tables, monkeypatch):
    main, _, _ = branch_tables
    root = tmp_path / "with space"
    literal = tmp_path / "with%20space"
    shutil.copytree(main.location(), root)
    (literal / "schema").mkdir(parents=True)
    shutil.copy(root / "schema" / "schema-0", literal / "schema" / "schema-0")

    monkeypatch.chdir(tmp_path)
    relative = Table.from_path("file:with%20space")
    monkeypatch.chdir(tmp_path.parent)
    assert relative.latest_snapshot().id == 2
    assert Table.from_path(root.as_uri()).latest_snapshot().id == 2
    assert Table.from_path(str(literal)).latest_snapshot() is None
    assert Table.from_path(literal.as_uri()).latest_snapshot() is None


@pytest.mark.parametrize("options, error", [
    ({"scan.snapshot-id": "999"}, "Snapshot 999 does not exist"),
    ({"scan.snapshot-id": "1", "scan.tag-name": "main"}, "Only one time-travel selector"),
])
def test_copy_defers_selector_errors_to_scan(branch_tables, options, error):
    main, _, _ = branch_tables
    view = main.copy(options)
    assert options.items() <= view.schema().options.items()
    with pytest.raises(ValueError, match=error):
        view.new_read_builder().new_scan().plan()


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
@pytest.mark.parametrize("key", ["scan.primary-branch", "scan.fallback-branch"])
def test_log_optional_branch_absent(branch_tables, key, name):
    main, _, _ = branch_tables
    for branch in ("missing", "  "):
        view = main.copy({key: branch})
        assert view.new_system_read(name).read().num_rows == 2
    with pytest.raises(ValueError, match="does not exist"):
        main.copy({"branch": "missing"})


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
@pytest.mark.parametrize("tag_on_main", [True, False])
def test_log_branch_version_resolved_locally(branch_tables, tag_on_main, name):
    main, blue, _ = branch_tables
    root = Path(main.location())
    for file, watermark in [("snapshot/snapshot-1", 10), ("snapshot/snapshot-2", 20),
                            ("branch/branch-blue/snapshot/snapshot-1", 20)]:
        snapshot = json.loads((root / file).read_text())
        snapshot["watermark"] = watermark
        (root / file).write_text(json.dumps(snapshot))
    (main if tag_on_main else blue).create_tag("watermark-20", 1)
    view = blue.copy({"scan.fallback-branch": "main", "scan.version": "watermark-20"})
    assert view.new_system_read(name).read().num_rows == (1 if tag_on_main else 2)


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_branch_dynamic_tag_applies_to_both_branches(branch_tables, name):
    main, blue, _ = branch_tables
    main.create_tag("release", 1)
    blue.create_tag("release", 1)
    view = blue.copy({"scan.fallback-branch": "main"})
    assert view.new_system_read(name).read().num_rows == 2
    pinned = view.copy({"scan.tag-name": "release"})
    assert pinned.new_system_read(name).read().num_rows == 1


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_configured_bucket_before_branch_ownership(tmp_path, name):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, pt INT, PRIMARY KEY (pt, id) NOT ENFORCED)
        PARTITIONED BY (pt) WITH ('bucket'='2', 'write-only'='true')""")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    main = catalog.get_table("default.t")
    main.create_branch("backup")
    append(main, id=ints(10), pt=ints(1))
    append(catalog.get_table("default.t$branch_backup"), id=ints(11), pt=ints(1))
    options = {"scan.fallback-branch": "backup", "scan.bucket": "1"}
    native = main.copy(options).new_system_read(name).read()
    for key, value in options.items():
        ctx.sql(f"SET 'paimon.{key}' = '{value}'")
    sql = pa.Table.from_batches(ctx.sql(f'SELECT * FROM paimon.default."t${name}"'))
    for batch in (native, sql):
        assert batch.column("id").to_pylist() == ([[11]] if name == "binlog" else [11])


def test_audit_branch_restored_tag_window(branch_tables):
    from test_row_id_rewrite import append, ints

    main, _, backup = branch_tables
    for value in (3, 4):
        append(backup, id=ints(value), dt=pa.array([str(value)]))
    for table in (main, backup):
        table.create_tag("start", 1)
        table.create_tag("end", 2)
    schema = json.loads(main.schema_json())
    schema["options"].update({
        "scan.fallback-branch": "empty",
        "incremental-between": "start,end",
        "incremental-between-tag-to-snapshot": "true",
        "incremental-between-scan-mode": "delta",
    })
    view = main.copy_with_resolved_schema(json.dumps(schema))
    rows = view.new_system_read("audit_log").read()
    assert sorted(rows.column("id").to_pylist()) == [2, 4]


@pytest.mark.parametrize("key,value,expected", [
    ("scan.creation-time-millis", "4102444800000", [3, 4]),
    ("scan.file-creation-time-millis", "4102444800000", [3, 4]),
    ("incremental-between", "0,1", [1, 3, 4]),
    ("scan.mode", "latest-delta", [2, 3, 4]),
])
def test_audit_branch_persisted_window_stays_local(branch_tables, tmp_path, key, value, expected):
    from test_row_id_rewrite import append, ints

    _, _, backup = branch_tables
    for value_id in (3, 4):
        append(backup, id=ints(value_id), dt=pa.array([str(value_id)]))
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.alter_table("bdb.t", json.dumps([dict(action="setOption", key=key, value=value)]))
    main = catalog.get_table("bdb.t")
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("SET 'paimon.scan.fallback-branch' = 'empty'")
    native = main.copy({"scan.fallback-branch": "empty"}).new_system_read("audit_log").read()
    sql = pa.Table.from_batches(ctx.sql('SELECT id FROM paimon.bdb."t$audit_log"'))
    for batch in (native, sql):
        assert sorted(batch.column("id").to_pylist()) == expected


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_branch_uses_fallback_tag_schema(branch_tables, tmp_path, name):
    from test_row_id_rewrite import append, ints

    main, _, backup = branch_tables
    append(backup, id=ints(3), dt=pa.array(["extra"]))
    main.create_tag("release", 2)
    backup.create_tag("release", 1)
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.alter_table("bdb.t$branch_empty", json.dumps([
        dict(action="addColumn", fieldNames=["extra"], dataType="INT"),
    ]))
    selected = main.copy({"scan.fallback-branch": "empty", "scan.tag-name": "release"})
    rows = selected.new_system_read(name).read()
    assert sorted(rows.column("id").to_pylist()) == ([[1], [2], [3]] if name == "binlog" else [1, 2, 3])


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
@pytest.mark.parametrize("option", ["'merge-engine'='first-row'", "'deletion-vectors.enabled'='true'"])
def test_log_branch_level_zero_does_not_claim_partition(tmp_path, option, name):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql(f"""CREATE TABLE paimon.default.t (id INT, pt INT, PRIMARY KEY (pt, id) NOT ENFORCED)
        PARTITIONED BY (pt) WITH ('bucket'='1', 'write-only'='true', {option})""")
    catalog = PaimonCatalog({"warehouse": str(tmp_path), "local-cache.enabled": "true"})
    main = catalog.get_table("default.t")
    main.create_branch("backup")
    backup = catalog.get_table("default.t$branch_backup")
    append(main, id=ints(11), pt=ints(1))
    append(main, id=ints(31), pt=ints(1))
    main.new_compact_builder().execute()
    append(backup, id=ints(21, 22), pt=ints(1, 2))
    selected = main.copy({"scan.primary-branch": "backup"})
    ctx.sql("SET 'paimon.scan.primary-branch' = 'backup'")
    native = selected.new_system_read(name).read()
    sql = pa.Table.from_batches(ctx.sql(f'SELECT id FROM paimon.default."t${name}"'))
    for batch in (native, sql):
        assert sorted(batch.column("id").to_pylist()) == ([[11], [31]] if name == "binlog" else [11, 31])


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
@pytest.mark.parametrize("engine,delete_mode,rows,expected_kind,value,sequence", [
    ("aggregation", "retract", [(0, 10), (3, 3)], "+I", 7, 1),
    ("aggregation", "retract", [(3, 10), (3, 3)], "+I", -13, 1),
    ("aggregation", "remove", [(0, 10), (3, 3)], "-D", 3, 1),
    ("partial-update", "remove", [(0, 10), (3, 3)], "-D", 3, 1),
    ("partial-update", "remove", [(0, 10), (1, 3)], "+I", 10, 1),
    ("aggregation", "lookup", [(3, 10)], "-D", 10, 0),
    ("partial-update", "lookup", [(2, 10)], "+U", 10, 0),
    ("aggregation", "remove", [(3, 3)], "-D", 3, 0),
    ("partial-update", "remove", [(3, 3)], "-D", 3, 0),
    ("partial-update", "ignore", [(0, 10), (3, 3)], "+I", 10, 0),
])
def test_log_materialized_merge(tmp_path, name, engine, delete_mode, rows, expected_kind, value, sequence):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    aggregate = "'fields.v.aggregate-function'='sum'," if engine == "aggregation" else ""
    remove = delete_mode == "remove"
    lookup = "'changelog-producer'='lookup'," if delete_mode == "lookup" else ""
    ctx.sql(f"""CREATE TABLE paimon.default.t (id INT PRIMARY KEY, v INT) WITH (
        'bucket'='1', 'write-only'='true', 'merge-engine'='{engine}', {aggregate} {lookup}
        '{engine}.remove-record-on-delete'='{str(remove).lower()}',
        'table-read.sequence-number.enabled'='true')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    for kind, v in rows:
        append(table, id=ints(1), v=ints(v), _VALUE_KIND=pa.array([kind], pa.int8()))
    if delete_mode == "ignore":
        # Enable this only when reading, so the old delete exists on disk.
        table = table.copy({"ignore-delete": "true"})
        ctx.sql("SET 'paimon.ignore-delete' = 'true'")
    expected = [{"rowkind": expected_kind, "_SEQUENCE_NUMBER": sequence,
                 "id": [1] if name == "binlog" else 1, "v": [value] if name == "binlog" else value}]
    assert table.new_system_read(name).read().to_pylist() == expected
    assert pa.Table.from_batches(ctx.sql(f'SELECT * FROM paimon.default."t${name}"')).to_pylist() == expected
    assert table.new_system_read(name).with_projection(["v"]).read().to_pylist() == [{"v": expected[0]["v"]}]
    query = f"""SELECT v FROM paimon.default."t${name}" WHERE rowkind = '-D'"""
    assert sum(batch.num_rows for batch in ctx.sql(query)) == int(expected_kind == "-D")


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_branch_renamed_aggregation_key(tmp_path, name):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, pt INT, v INT, PRIMARY KEY (pt, id) NOT ENFORCED)
        PARTITIONED BY (pt) WITH ('bucket'='1', 'write-only'='true',
        'merge-engine'='aggregation', 'fields.v.aggregate-function'='sum')""")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    main = catalog.get_table("default.t")
    main.create_branch("backup")
    catalog.alter_table("default.t$branch_backup", json.dumps([
        dict(action="renameColumn", fieldNames=["id"], newName="other"),
    ]))
    backup = catalog.get_table("default.t$branch_backup")
    for value in (10, 20):
        append(backup, other=ints(1), pt=ints(2), v=ints(value))
    view = main.copy({"scan.fallback-branch": "backup"})
    native = view.new_system_read(name).with_projection(["id"]).read()
    ctx.sql("SET 'paimon.scan.fallback-branch' = 'backup'")
    sql = pa.Table.from_batches(ctx.sql(f'SELECT id FROM paimon.default."t${name}"'))
    for batch in (native, sql):
        assert batch.column("id").to_pylist() == ([[1]] if name == "binlog" else [1])


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_branch_nullable_projection(tmp_path, name):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE TABLE paimon.default.t (id INT NOT NULL, pt INT) PARTITIONED BY (pt)")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    main = catalog.get_table("default.t")
    main.create_branch("backup")
    catalog.alter_table("default.t$branch_backup", json.dumps([
        dict(action="updateColumnNullability", fieldNames=["id"], newNullability=True),
    ]))
    append(main, id=ints(10), pt=ints(1))
    append(catalog.get_table("default.t$branch_backup"), id=ints(None), pt=ints(2))
    selected = main.copy({"scan.fallback-branch": "backup"})
    native = selected.new_system_read(name).read()
    ctx.sql("SET 'paimon.scan.fallback-branch' = 'backup'")
    sql = pa.Table.from_batches(ctx.sql(f'SELECT pt, id FROM paimon.default."t${name}"'))
    for batch in (native, sql):
        rows = sorted(batch.to_pylist(), key=lambda row: row["pt"])
        assert [row["id"] for row in rows] == ([[10], [None]] if name == "binlog" else [10, None])


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
@pytest.mark.parametrize("change", ["rename", "recreate"])
def test_log_branch_projection_uses_local_ids(tmp_path, name, change):
    from test_row_id_rewrite import append, ints

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE TABLE paimon.default.t (pt INT, id INT) PARTITIONED BY (pt)")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    main = catalog.get_table("default.t")
    main.create_branch("backup")
    if change == "rename":
        changes = [dict(action="renameColumn", fieldNames=["id"], newName="other")]
    else:
        changes = [dict(action="dropColumn", fieldNames=["id"]),
                   dict(action="addColumn", fieldNames=["id"], dataType="INT")]
    catalog.alter_table("default.t$branch_backup", json.dumps(changes))
    append(main, pt=ints(1), id=ints(10))
    column = "other" if change == "rename" else "id"
    append(catalog.get_table("default.t$branch_backup"), pt=ints(2), **{column: ints(20)})
    view = main.copy({"scan.fallback-branch": "backup"})
    native = view.new_system_read(name).with_projection(["id"]).read()
    ctx.sql("SET 'paimon.scan.fallback-branch' = 'backup'")
    sql = pa.Table.from_batches(ctx.sql(f'SELECT id FROM paimon.default."t${name}"'))
    for batch in (native, sql):
        assert sorted(batch.column("id").to_pylist()) == ([[10], [20]] if name == "binlog" else [10, 20])


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
@pytest.mark.parametrize("option,expected", [
    ("scan.fallback-branch", [10, 20]), ("scan.primary-branch", [11, 20]),
])
def test_log_system_read_selects_partition_before_filter(tmp_path, name, option, expected):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE TABLE paimon.default.t (id INT, pt INT) PARTITIONED BY (pt)")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.get_table("default.t").create_branch("backup")
    ctx.sql("INSERT INTO paimon.default.t VALUES (10, 1)")
    catalog.alter_table("default.t$branch_backup", json.dumps([
        dict(action="setOption", key="custom", value="backup"),
    ]))
    backup = catalog.get_table("default.t$branch_backup")
    builder = backup.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.record_batch({"id": pa.array([11, 20], pa.int32()), "pt": pa.array([1, 2], pa.int32())}))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    catalog.alter_table("default.t", json.dumps([dict(action="setOption", key=option, value="backup")]))
    table = catalog.get_table("default.t")
    if name == "binlog":
        expected = [[v] for v in expected]
    read = table.new_system_read(name)
    assert sorted(read.read().column("id").to_pylist()) == expected
    assert table.new_system_read(name).with_limit(1).read().num_rows == 1
    future = table.copy({"scan.file-creation-time-millis": "4102444800000"})
    assert future.new_system_read(name).read().num_rows == 0
    query = f'SELECT id FROM paimon.default."t${name}"'
    assert sorted(pa.Table.from_batches(ctx.sql(query)).column("id").to_pylist()) == expected
    column = "id[1]" if name == "binlog" else "id"
    hidden = 11 if option == "scan.fallback-branch" else 10
    assert sum(b.num_rows for b in ctx.sql(f"{query} WHERE {column} = {hidden}")) == 0
    assert sum(b.num_rows for b in ctx.sql(f"{query} WHERE {column} = 20 LIMIT 1")) == 1


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_system_read_branch_timestamp_rejects_future_snapshot(branch_tables, name):
    main, _, _ = branch_tables
    cutoff = main.latest_snapshot().commit_time_ms()
    path = Path(main.location()) / "branch/branch-blue/snapshot/snapshot-1"
    snapshot = json.loads(path.read_text())
    snapshot["timeMillis"] = cutoff + 1000
    path.write_text(json.dumps(snapshot))
    options = {"scan.fallback-branch": "blue", "scan.fallback-branch.allow-earliest-snapshot": "true"}

    def read(selector):
        return main.copy({**options, **selector}).new_system_read(name).read()

    # An explicit timestamp applies to each branch. Only an ID translated
    # from the main branch may opt in to the other branch's first snapshot.
    assert read({"scan.snapshot-id": "2"}).num_rows == 2
    with pytest.raises(ValueError, match="No snapshot found with timestamp"):
        read({"scan.timestamp-millis": str(cutoff)})


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_system_read(branch_tables, tmp_path, name):
    main, _, empty = branch_tables
    read = main.new_system_read(name)
    batch = read.read()
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    sql = pa.Table.from_batches(ctx.sql(f'SELECT * FROM paimon.bdb."t${name}"'))

    def by_id(row):
        return row["id"]

    assert sorted(batch.to_pylist(), key=by_id) == sorted(sql.to_pylist(), key=by_id)
    expected = [1, 2] if name == "audit_log" else [[1], [2]]
    assert sorted(batch.column("id").to_pylist()) == expected
    read.with_filter({"method": "equal", "field": "rowkind", "literals": ["+I"]})
    limited = read.with_projection(["dt"]).with_limit(1).read()
    assert limited.num_rows == 1 and limited.schema.names == ["dt"]
    assert empty.new_system_read(name).read().schema == batch.schema
    assert main.new_system_read(name).with_projection([]).read().num_rows == 2
    assert read.with_projection(["id", "rowkind", "id"]).read().schema.names == [
        "id", "rowkind", "id",
    ]
    if name == "binlog":
        rows = ctx.sql('SELECT dt FROM paimon.bdb."t$binlog" WHERE id[1] = 2 LIMIT 1')
        assert pa.Table.from_batches(rows).to_pylist() == [{"dt": ["main"]}]
    else:
        read.with_filter({"method": "equal", "field": "dt", "literals": ["main"]})
        assert read.with_projection(["id"]).read().to_pylist() == [{"id": 2}]
    ctx.sql("SET 'paimon.scan.snapshot-id' = '1'")
    pinned = pa.Table.from_batches(ctx.sql(f'SELECT id FROM paimon.bdb."t${name}"'))
    assert pinned.column("id").to_pylist() == expected[:1]


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_system_read_skips_unprojected_blob(tmp_path, name):
    from test_blob_uri_reader import descriptor
    from test_row_id_rewrite import append, blobs, ints, make_table

    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("d")
    table = make_table(catalog, {"id": "INT", "payload": "BLOB"},
                       {"blob-descriptor-field": "payload"})
    # The descriptor cannot be opened. It should never be resolved for this query.
    append(table, id=ints(1), payload=blobs(descriptor(0, 5)))
    expected = [1] if name == "audit_log" else [[1]]
    read = table.new_system_read(name).with_projection(["id"])
    read.with_filter({"method": "equal", "field": "rowkind", "literals": ["+I"]})
    assert read.read().column("id").to_pylist() == expected

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    query = f'SELECT id FROM paimon.d."t${name}" LIMIT 1'
    assert pa.Table.from_batches(ctx.sql(query)).column("id").to_pylist() == expected
    if name == "binlog":
        plan = pa.Table.from_batches(ctx.sql("EXPLAIN " + query)).column("plan").to_pylist()
        assert any("PaimonBinlogScan" in line and "projection=[id], limit=1" in line
                   for line in plan)
        filtered = ctx.sql('SELECT count(*) FROM paimon.d."t$binlog" WHERE id[1] = 1')
        assert pa.Table.from_batches(filtered).column(0).to_pylist() == [1]


@pytest.mark.parametrize("name", ["audit_log", "binlog"])
def test_log_system_read_respects_selected_bucket(tmp_path, name):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE TABLE paimon.default.t (id INT PRIMARY KEY) WITH ('bucket' = '1')")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    for bucket, count in [(1, 0), (0, 1)]:
        selected = table.copy({"scan.bucket": str(bucket)})
        assert selected.new_system_read(name).read().num_rows == count
        ctx.sql(f"SET 'paimon.scan.bucket' = '{bucket}'")
        result = ctx.sql(f'SELECT id FROM paimon.default."t${name}"')
        assert sum(batch.num_rows for batch in result) == count


def test_log_system_read_rejects_first_row_incremental_binlog(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT PRIMARY KEY, v STRING)
        WITH ('bucket' = '1', 'merge-engine' = 'first-row', 'write-only' = 'true')""")
    for value in ("a", "b"):
        ctx.sql(f"INSERT INTO paimon.default.t VALUES (1, '{value}')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    assert table.new_system_read("binlog").read().column("v").to_pylist() == [["a"]]
    for window in ("0,2", "1,2"):
        selected = table.copy({"incremental-between": window, "incremental-between-scan-mode": "delta"})
        with pytest.raises(NotImplementedError, match="changelog reader"):
            selected.new_system_read("binlog").read()
    events = table.copy({"incremental-between": "0,2", "incremental-between-scan-mode": "delta"})
    assert sorted(events.new_system_read("audit_log").read().column("v").to_pylist()) == ["a", "b"]
    ctx.sql("SET 'paimon.incremental-between' = '0,2'")
    ctx.sql("SET 'paimon.incremental-between-scan-mode' = 'delta'")
    result = ctx.sql('SELECT v FROM paimon.default."t$audit_log"')
    assert sorted(pa.Table.from_batches(result).column("v").to_pylist()) == ["a", "b"]
    with pytest.raises(ValueError, match="changelog reader"):
        ctx.sql('SELECT v FROM paimon.default."t$binlog"')


def test_log_system_read_keeps_null_elements_and_sequence(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.logs")
    ctx.sql("""CREATE TABLE paimon.logs.t (id INT PRIMARY KEY, value_col STRING)
        WITH ('bucket' = '1', 'table-read.sequence-number.enabled' = 'true')""")
    ctx.sql("INSERT INTO paimon.logs.t VALUES (1, 'before')")
    ctx.sql("INSERT INTO paimon.logs.t VALUES (1, NULL)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("logs.t")
    audit, = table.new_system_read("audit_log").read().to_pylist()
    binlog, = table.new_system_read("binlog").read().to_pylist()
    assert audit["value_col"] is None
    assert binlog["value_col"] == [None]
    assert binlog["_SEQUENCE_NUMBER"] == audit["_SEQUENCE_NUMBER"]
    counts = ctx.sql('SELECT count(value_col) AS lists, count(*) AS n FROM paimon.logs."t$binlog"')
    assert pa.Table.from_batches(counts).to_pylist() == [{"lists": 1, "n": 1}]


def test_table_from_path_reads_typed_options_from_python(branch_tables):
    main, _, _ = branch_tables
    path = Path(main.location()) / "schema" / "schema-0"
    schema = json.loads(path.read_text())
    schema["options"].update({"bucket": -1, "snapshot.ignore-empty-commit": False})
    path.write_text(json.dumps(schema))
    table = Table.from_path(main.location())
    for stored in (table.schema(), table.schema_manager().schema(0)):
        assert stored.options["bucket"] == "-1"
        assert stored.options["snapshot.ignore-empty-commit"] == "false"


def test_branch_identity_and_read(branch_tables):
    main, blue, empty = branch_tables
    assert main.branch() == "main"
    assert blue.branch() == "blue"
    assert empty.branch() == "empty"
    for table, expected in ((main, [1, 2]), (blue, [1])):
        builder = table.new_read_builder()
        plan = builder.new_scan().plan()
        batches = builder.new_read().read(plan.splits())
        assert sorted(pa.Table.from_batches(batches).column("id").to_pylist()) == expected
    assert empty.new_read_builder().new_scan().plan().snapshot_id() is None


def test_schema_changes_use_branch_head_and_support_path_tables(branch_tables):
    from pypaimon_rust import Table
    main, blue, _ = branch_tables
    changes = json.dumps([dict(action="setOption", key="custom.key", value="v")])
    manager = Table.from_path(main.location()).schema_manager()
    assert manager.commit_changes(changes).options["custom.key"] == "v"
    assert manager.list_all_ids() == [0, 1]
    assert blue.schema_manager().list_all_ids() == [0]
    manager.copy_with_branch("blue").commit_changes(changes)
    assert blue.schema_manager().list_all_ids() == [0, 1]
    assert manager.list_all_ids() == [0, 1]
    historical = main.copy({"scan.snapshot-id": "1"})
    with pytest.raises(ValueError, match="historical"):
        historical.schema_manager().commit_changes(changes)


def test_schema_history_uses_the_loaded_branch_cache(branch_tables):
    main, blue, _ = branch_tables
    root = Path(main.location())
    schema = json.loads((root / "schema" / "schema-0").read_text())
    schema.update(id=3, comment="blue schema")
    version = root / "branch" / "branch-blue" / "schema" / "schema-3"
    version.write_text(json.dumps(schema))
    assert main.schema_manager().list_all_ids() == [0]
    assert main.schema_manager().schema(3) is None
    assert main.schema_manager().copy_with_branch("blue").list_all_ids() == [0, 3]
    assert main.schema_manager().copy_with_branch("blue").latest().comment == "blue schema"
    assert blue.schema_manager().copy_with_branch("main").schema(3) is None
    assert [json.loads(s.to_json())["id"] for s in blue.schema_manager().list_all()] == [0, 3]
    assert blue.schema_manager().schema(3).comment == "blue schema"
    version.unlink()
    assert blue.schema_manager().schema(3).comment == "blue schema"
    assert blue.schema_manager().list_all_ids() == [0]
    version.with_name("schema-4").write_text("{")
    assert main.schema_manager().copy_with_branch("blue").earliest_creation_time() == blue.schema_manager().earliest_creation_time()
    assert blue.schema_manager().list_all(limit=0) == []
    assert [json.loads(s.to_json())["id"] for s in main.schema_manager().copy_with_branch("blue").list_all(limit=1)] == [0]
    with pytest.raises(ValueError, match="parse schema"):
        blue.schema_manager().schema(4)
    with pytest.raises(ValueError):
        blue.schema_manager().copy_with_branch("blue/").list_all_ids()


def test_filesystem_uuid_uses_earliest_schema_file_mtime(branch_tables):
    main, blue, _ = branch_tables
    root = Path(main.location())
    schema = root / "schema" / "schema-0"
    os.utime(schema, (1700000000, 1700000000))
    assert main.uuid() == "bdb.t.1700000000000"
    branch = root / "branch" / "branch-blue" / "schema"
    schema = branch / "schema-0"
    schema.rename(branch / "schema-3")
    os.utime(branch / "schema-3", (1700000123, 1700000123))
    assert blue.uuid() == "bdb.t$branch_blue.1700000123000"


def test_branch_snapshots_are_isolated(branch_tables):
    main, blue, empty = branch_tables
    assert main.latest_snapshot().id == 2
    assert blue.latest_snapshot().id == 1
    assert blue.latest_snapshot(branch="main").id == 2
    assert blue.list_snapshot_ids(branch="blue") == [1]
    assert empty.latest_snapshot() is None
    assert [s.id for s in main.list_snapshots()] == [2, 1]
    assert [s.id for s in main.list_snapshots(limit=1)] == [2]
    assert [s.id for s in main.list_snapshots(ascending=True, limit=1)] == [1]
    assert [s.id for s in main.list_snapshots(ascending=True)] == [1, 2]
    assert main.list_snapshots(limit=0) == []
    assert [s.id for s in blue.list_snapshots()] == [1]
    assert empty.list_snapshots() == []


def test_snapshot_limit_applies_before_loading_files(branch_tables):
    main, _, _ = branch_tables
    # A file outside the requested range must never be deserialized.
    (Path(main.location()) / "snapshot" / "snapshot-4").write_text("invalid")
    assert [s.id for s in main.list_snapshots(ascending=True, limit=2)] == [1, 2]
    with pytest.raises(ValueError):
        main.list_snapshots(limit=1)


def test_resolve_snapshot_reuses_the_selected_view(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.history")
    ctx.sql("CREATE TABLE paimon.history.t (id INT)")
    ctx.sql("INSERT INTO paimon.history.t VALUES (1)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("history.t")
    selectors = {"scan.timestamp-millis": str(table.latest_snapshot().commit_time_ms() + 60000)}
    view = table.copy(selectors)
    ctx.sql("INSERT INTO paimon.history.t VALUES (2)")
    assert view.latest_snapshot().id == table.resolve_snapshot().id == 2
    assert table.copy(selectors).resolve_snapshot().id == 2
    assert view.resolve_snapshot().id == view.new_read_builder().new_scan().plan().snapshot_id() == 1


def test_snapshot_publication_requires_branch_head(branch_tables):
    main, _, _ = branch_tables
    historical = main.copy({"scan.snapshot-id": "1"})
    with pytest.raises(ValueError, match="historical"):
        historical.new_snapshot_commit()
    with pytest.raises(ValueError, match="historical"):
        historical.commit_snapshot(None, main.latest_snapshot(), [])


def test_structured_read_fields_and_predicates(branch_tables):
    main, _, _ = branch_tables
    predicate = SimpleNamespace(method="greaterThan", field="id", literals=[pa.scalar(1)])
    # A left-deep tree should not consume one stack frame per conjunct.
    for _ in range(1200):
        predicate = SimpleNamespace(method="and", literals=[predicate, {"method": "alwaysTrue"}])
    fields = main.schema().fields
    builder = main.new_read_builder().with_read_type([fields[1]]).with_filter(predicate)
    plan = builder.new_scan().plan()
    batches = builder.new_read().read(plan)
    assert [row for batch in batches for row in batch.to_pylist()] == [{"dt": "main"}]
    null_filter = SimpleNamespace(method="notEqual", field="id", literals=[None])
    assert not main.new_read_builder().with_filter(null_filter).new_scan().plan().splits()
    stream = main.new_read_builder().with_read_type(None).new_stream_scan()
    stream.poll_interval = 0.01
    stream.with_bucket_filter(lambda bucket: False).with_consumer_id("reader")
    assert not stream.plan().splits()


def test_read_fields_widen_nested_nullability():
    from pypaimon_rust import DataField
    from pypaimon_rust.data import read_arrow_schema, to_arrow_schema

    field = DataField(0, "items", {"type": "ARRAY NOT NULL", "element": "INT NOT NULL"})
    declared = to_arrow_schema([field]).field("items")
    assert not declared.nullable and not declared.type.value_field.nullable
    for fields in [[field], [field.to_dict()], [SimpleNamespace(to_dict=field.to_dict)]]:
        target = read_arrow_schema(fields).field("items")
        assert target.nullable and target.type.value_field.nullable


def test_resolve_snapshot_uses_table_options(branch_tables):
    main, blue, empty = branch_tables
    assert main.resolve_snapshot().id == 2
    assert blue.resolve_snapshot().id == 1
    assert empty.resolve_snapshot() is None
    main.create_tag("2", 1)
    assert main.copy({"scan.version": "2"}).resolve_snapshot().id == 1
    assert main.copy({"scan.snapshot-id": "2"}).resolve_snapshot().id == 2
    assert blue.copy({"scan.tag-name": "blue"}).resolve_snapshot().id == 1
    first = str(main.earliest_snapshot().commit_time_ms())
    for key, expected in (("scan.creation-time-millis", 1), ("scan.file-creation-time-millis", 2)):
        view = main.copy({key: first})
        assert view.resolve_snapshot().id == view.new_read_builder().new_scan().plan().snapshot_id() == expected
    assert empty.copy({"scan.creation-time-millis": first}).resolve_snapshot() is None
    with pytest.raises(ValueError):
        main.copy({"scan.version": "2", "scan.snapshot-id": "1"}).resolve_snapshot()
    with pytest.raises(ValueError):
        main.copy({"scan.creation-time-millis": first, "scan.watermark": "1"}).resolve_snapshot()
    for conflict in ({"scan.mode": "latest"}, {"incremental-between": "1,2"}):
        with pytest.raises(ValueError, match="cannot be used with"):
            main.copy({"scan.snapshot-id": "1", **conflict}).resolve_snapshot()
    assert main.copy({"scan.mode": "from-snapshot", "scan.snapshot-id": "1"}).resolve_snapshot().id == 1


def test_read_builder_validates_snapshot_options(branch_tables):
    main, _, _ = branch_tables
    first = main.earliest_snapshot()
    for options in ({"scan.mode": "compacted-full"}, {"scan.snapshot-id": "1", "scan.tag-name": "other"}):
        schema = json.loads(main.schema_json())
        schema["options"].update(options)
        view = main.copy_with_resolved_schema(json.dumps(schema))
        with pytest.raises(ValueError, match="scan.mode|selector"):
            view.new_read_builder().with_snapshot(first)


def test_pin_batch_scan_restores_tag_range_from_options_and_snapshot(branch_tables):
    main, _, _ = branch_tables
    main.create_tag("start", 1)
    options = {"incremental-between": "start,main", "incremental-between-tag-to-snapshot": "true"}
    import pickle

    head = main.latest_snapshot()
    restored = pickle.loads(pickle.dumps(head))
    for snapshot in (head, restored):
        builder = main.copy(options).new_read_builder().with_snapshot(snapshot)
        splits = builder.new_scan().plan().splits()
        assert sum(len(split.data_files()) for split in splits) == 1
        assert [row["id"] for batch in builder.new_read().read_arrow(splits)
                for row in batch.to_pylist()] == [2]
    earlier = main.copy(options).new_read_builder().with_snapshot(main.earliest_snapshot())
    assert not earlier.new_scan().plan().splits()


def test_pin_batch_scan_caps_delta_and_creation_time(branch_tables):
    main, _, _ = branch_tables
    first = main.earliest_snapshot()
    delta = main.copy({"scan.mode": "latest-delta"})
    builder = delta.new_read_builder().with_snapshot(first)
    scan = builder.new_scan()
    assert not builder.with_snapshot(None).new_scan().plan().splits()
    assert scan.plan().snapshot_id() == 1
    events = main.new_read_builder().with_snapshot(first)
    assert events.new_incremental_scan(0, 2).plan().snapshot_id() == 1
    assert not events.with_snapshot(None).new_incremental_scan(0, 2).plan().splits()
    assert delta.new_read_builder().new_scan().plan().snapshot_id() == 2
    future = str(main.latest_snapshot().commit_time_ms() + 86400000)
    for key in ("scan.file-creation-time-millis", "scan.creation-time-millis"):
        builder = main.copy({key: future}).new_read_builder().with_snapshot(first)
        assert not builder.new_scan().plan().splits()
        assert not builder.new_scan().plan(all_files=True).splits()
    assert len(main.new_read_builder().with_snapshot(first).new_scan().plan().splits()) == 1


def test_full_scan_and_window_share_the_original_table(branch_tables):
    main, _, _ = branch_tables
    window = main.copy({"incremental-between": "1,2"})
    head = main.latest_snapshot()
    builder = window.new_read_builder().with_snapshot(head)
    delta = builder.new_scan()
    full = builder.with_full_scan().new_scan()

    splits = full.plan().splits()
    assert sum(len(split.data_files()) for split in splits) == 2
    assert sorted(row["id"] for batch in builder.new_read().read_arrow(splits)
                  for row in batch.to_pylist()) == [1, 2]
    for scan in (delta, window.new_read_builder().new_scan()):
        assert sum(len(split.data_files()) for split in scan.plan().splits()) == 1


def test_metadata_reads_capture_their_own_snapshot(branch_tables):
    main, _, _ = branch_tables
    first = main.earliest_snapshot()
    assert main.new_system_read("files").with_snapshot(None).read().num_rows == 0
    assert main.new_system_read("files").with_snapshot(first).read().num_rows == 1
    assert main.new_system_read("files").read().num_rows == 2


def test_branch_history_boundaries(branch_tables):
    main, blue, empty = branch_tables
    first = main.earliest_snapshot()
    assert first.id == 1
    # Java always tries the first ID. The stop ID only bounds retries.
    assert main.earliest_snapshot(stop_id=0).id == 1
    assert blue.earliest_snapshot(branch="main").id == 1
    ts = first.commit_time_ms()
    assert main.earlier_or_equal_time_millis(ts - 1) is None
    assert main.earlier_than_time_millis(ts - 1) is None
    assert main.earlier_than_time_millis(ts) == 0
    after = main.latest_snapshot().commit_time_ms() + 1
    assert main.earlier_or_equal_time_millis(after).id == 2
    assert main.earlier_or_equal_time_millis(after, branch="blue").id == 1
    assert blue.earlier_than_time_millis(after) == 1
    assert main.later_or_equal_watermark(1) is None
    assert empty.earliest_snapshot() is None
    assert empty.earlier_than_time_millis(ts) is None
    assert empty.earlier_or_equal_time_millis(ts) is None
    assert empty.later_or_equal_watermark(1) is None


def test_history_excludes_snapshots_before_fast_forward_boundary(branch_tables):
    main, _, _ = branch_tables
    snapshots = Path(main.location()) / "snapshot"
    # A replacement fast-forward moves EARLIEST but keeps older files on disk.
    for snapshot_id in (1, 2):
        path = snapshots / f"snapshot-{snapshot_id}"
        snapshot = json.loads(path.read_text())
        snapshot.update(timeMillis=1000 * snapshot_id, watermark=10 * snapshot_id)
        path.write_text(json.dumps(snapshot))
    (snapshots / "EARLIEST").write_text("2")

    assert main.earliest_snapshot().id == 2
    assert main.earlier_or_equal_time_millis(1500) is None
    assert main.earlier_than_time_millis(1500) is None
    assert main.earlier_than_time_millis(2000) == 1
    assert main.later_or_equal_watermark(10).id == 2


@pytest.mark.parametrize("method,args", [
    ("latest_snapshot", ()),
    ("earliest_snapshot", ()),
    ("earlier_or_equal_time_millis", (1,)),
    ("earlier_than_time_millis", (1,)),
    ("later_or_equal_watermark", (1,)),
    ("list_snapshot_ids", ()),
    ("list_snapshots", ()),
    ("snapshots_by_id", ([1],)),
])
def test_snapshot_lookups_reject_invalid_branch(branch_tables, method, args):
    _, blue, _ = branch_tables
    lookup = getattr(blue, method)
    # A trailing slash can alias blue, and a blank override can select main.
    for branch in ("blue/", "blue\\", "", "  ", ".", "..", "blue\n"):
        with pytest.raises(ValueError, match="branch name"):
            lookup(*args, branch=branch)


@pytest.mark.parametrize("branch", ["blue", "empty"])
@pytest.mark.parametrize("restore", [False, True])
def test_branch_write_commit_keeps_main_history(tmp_path, branch_tables, branch, restore):
    main, blue, empty = branch_tables
    table = {"blue": blue, "empty": empty}[branch]
    if restore:
        catalog = PaimonCatalog({"warehouse": str(tmp_path)})
        table = catalog.table_from_resolved_schema(
            f"bdb.t$branch_{branch}", table.location(), table.schema_json()
        )
        assert (table.identifier(), table.branch()) == ("bdb.t", branch)
    root = Path(main.location())
    main_snapshots = {
        path.name: path.read_bytes() for path in (root / "snapshot").iterdir()
    }
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    writer.write_arrow(pa.record_batch(
        [[3], ["new"]], schema=pa.schema([("id", pa.int32()), ("dt", pa.string())])
    ))
    messages = writer.prepare_commit()
    assert messages
    committer = builder.new_commit()
    committer.commit(messages)
    writer.close()
    committer.close()

    assert table.latest_snapshot().id == (2 if branch == "blue" else 1)
    for target, expected in ((table, [1, 3] if branch == "blue" else [3]), (main, [1, 2])):
        reader = target.new_read_builder()
        batches = reader.new_read().read(reader.new_scan().plan().splits())
        assert sorted(pa.Table.from_batches(batches).column("id").to_pylist()) == expected
    assert {
        path.name: path.read_bytes() for path in (root / "snapshot").iterdir()
    } == main_snapshots
    if branch == "blue":
        assert empty.latest_snapshot() is None
    else:
        assert blue.latest_snapshot().id == 1


def test_fast_forward_replaces_cached_metadata_and_preserves_source(tmp_path, branch_tables):
    _, blue, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": str(tmp_path), "local-cache.enabled": "true"})
    main = catalog.get_table("bdb.t")
    assert main.latest_snapshot().id == 2
    builder = blue.new_batch_write_builder()
    writer, committer = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.record_batch(
            [[3], ["branch"]], schema=pa.schema([("id", pa.int32()), ("dt", pa.string())])
        ))
        committer.commit(writer.prepare_commit())
    finally:
        writer.close()
        committer.close()
    blue.create_tag("release", 2, time_retained="1 d")
    root = Path(main.location())
    branch = root / "branch" / "branch-blue"
    # The source and destination now have different commits at snapshot 2.
    (branch / "snapshot" / "LATEST").write_text("1")
    catalog.fast_forward("bdb.t", "blue")
    assert main.latest_snapshot().uuid == blue.latest_snapshot().uuid
    assert main.list_tag_names() == ["blue", "release"]
    assert (root / "tag" / "tag-release").read_bytes() == (branch / "tag" / "tag-release").read_bytes()
    assert (root / "snapshot" / "LATEST").read_text() == "2"
    assert (root / "snapshot" / "EARLIEST").read_text() == "1"
    for table in (catalog.get_table("bdb.t"), blue):
        reader = table.new_read_builder()
        batches = reader.new_read().read(reader.new_scan().plan().splits())
        assert sorted(pa.Table.from_batches(batches).column("id").to_pylist()) == [1, 3]
    # Once the target is a prefix, retries preserve its own tags.
    main.create_tag("local", 2)
    catalog.fast_forward("bdb.t", "blue")
    assert "local" in main.list_tag_names()


def test_fast_forward_rejects_gaps_before_changing_current_branch(tmp_path, branch_tables):
    main, blue, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    snapshots = Path(blue.location()) / "branch" / "branch-blue" / "snapshot"
    third = json.loads((snapshots / "snapshot-1").read_text())
    (snapshots / "snapshot-3").write_text(json.dumps(dict(third, id=3)))
    with pytest.raises(CatalogError, match="Missing snapshot"):
        catalog.fast_forward("bdb.t", "blue")
    assert main.latest_snapshot().id == 2
    assert main.list_tag_names() == ["main"]


def test_resolved_branch_must_agree_with_identifier(tmp_path, branch_tables):
    _, blue, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    args = blue.location(), blue.schema_json()
    name = "t.with.dots$branch_blue"
    for restore in (
        lambda **kw: catalog.table_from_resolved_schema(("b.db", name), *args, **kw),
        lambda **kw: Table.from_resolved_schema(*args, database="b.db", table=name, **kw),
    ):
        for kwargs in ({}, {"branch": "blue"}):
            table = restore(**kwargs)
            assert (table.identifier(), table.branch()) == ("b.db.t.with.dots", "blue")
            assert table.latest_snapshot().id == 1
        for branch in ("main", "other"):
            with pytest.raises(ValueError, match="conflicts"):
                restore(branch=branch)
    with pytest.raises(ValueError, match="system-table"):
        catalog.table_from_resolved_schema("bdb.t$branch_blue$snapshots", *args)


def test_table_tag_metadata_preserves_the_supplied_snapshot_and_ttl(branch_tables):
    main, blue, _ = branch_tables
    assert not blue.tag_exists("release")
    assert blue.get_tag_json("release") is None
    path = Path(blue.location()) / "branch" / "branch-blue"
    source = path / "snapshot" / "snapshot-1"
    metadata = json.loads(source.read_text())
    metadata.update(operation="WRITE", refreshState={"sourceSnapshots": {"db.orders": 3, "db.items": 0}})
    source.write_text(json.dumps(metadata))
    first = blue.latest_snapshot()
    source.unlink()
    (path / "tag" / "tag-blue").unlink()
    blue.create_tag("release", snapshot=first, time_retained="1500 microseconds")
    assert blue.tag_exists("release")
    assert not main.tag_exists("release")
    payload = json.loads(blue.get_tag_json("release"))
    assert payload.pop("tagTimeRetained") == 0.0015
    assert payload.pop("tagCreateTime")
    assert payload == metadata
    blue.replace_tag("release", snapshot=first)
    assert json.loads(blue.get_tag_json("release")) == metadata
    with pytest.raises((CatalogError, ValueError), match="only one"):
        blue.replace_tag("release", 1, snapshot=first)
    blue.rollback_to(Instant.tag("release"))
    assert json.loads(source.read_text()) == metadata


@pytest.mark.parametrize("mode", ["process-time", "watermark"])
def test_auto_tag_is_unique_per_snapshot_on_each_branch(branch_tables, mode):
    main, blue, _ = branch_tables
    options = {"tag.automatic-creation": mode}
    main, blue = main.copy(options), blue.copy(options)
    first, second = main.snapshots_by_id([1, 2])
    main.create_tag("2024-02-28", snapshot=first)
    main.create_tag("2024-02-28", snapshot=first, ignore_if_exists=True)
    main.create_tag("manual", snapshot=first)
    blue.create_tag("2024-02-29", snapshot=blue.latest_snapshot())
    conflict = "Snapshot 1 is already auto-tagged with [2024-02-28]."
    with pytest.raises(CatalogError) as error:
        main.create_tag("2024-02-29", snapshot=first)
    assert error.value.message == conflict
    assert not main.tag_exists("2024-02-29")

    main.create_tag("2024-02-29", snapshot=second, time_retained="1 d")
    before = main.get_tag_json("2024-02-29")
    with pytest.raises(CatalogError) as error:
        main.replace_tag("2024-02-29", snapshot=first)
    assert error.value.message == conflict
    assert main.get_tag_json("2024-02-29") == before
    main.delete_tag("2024-02-28")
    main.replace_tag("2024-02-29", snapshot=first)
    assert json.loads(main.get_tag_json("2024-02-29"))["id"] == first.id


def test_table_tags_use_retained_snapshots_on_the_same_branch(branch_tables):
    _, blue, _ = branch_tables
    path = Path(blue.location()) / "branch" / "branch-blue" / "snapshot" / "snapshot-1"
    path.write_text("invalid")
    with pytest.raises(CatalogError, match="snapshot JSON invalid"):
        blue.create_tag("copy", 1)
    path.unlink()
    blue.create_tag("copy", 1)
    blue.replace_tag("copy", 1)
    # Snapshot 2 is retained on main only.
    with pytest.raises(CatalogError) as missing:
        blue.replace_tag("copy", 2)
    error = missing.value
    assert (error.code, error.resource_type, error.resource_name) == (404, "SNAPSHOT", "2")
    assert [(t.name(), t.snapshot_id()) for t in blue.list_tags()] == [("blue", 1), ("copy", 1)]


def test_branch_tags_are_isolated(branch_tables):
    main, blue, empty = branch_tables
    assert [(t.name(), t.snapshot_id()) for t in main.list_tags()] == [("main", 2)]
    assert [(t.name(), t.snapshot_id()) for t in blue.list_tags()] == [("blue", 1)]
    assert empty.list_tags() == []
    plan = blue.new_read_builder({"scan.tag-name": "blue"}).new_scan().plan()
    assert plan.snapshot_id() == 1
    with pytest.raises(ValueError, match="main"):
        blue.new_read_builder({"scan.tag-name": "main"}).new_scan()


def test_create_branch_validates_new_names_on_the_selected_branch(tmp_path, branch_tables):
    _, blue, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    for name in ("１２３", "١٢٣"):
        with pytest.raises(CatalogError, match="pure numeric") as error:
            blue.create_branch(name, from_tag="blue")
        assert error.value.code == 400
    assert catalog.list_branches("bdb.t") == ["blue", "empty"]
    blue.create_branch("dev１２３", from_tag="blue")
    assert catalog.get_table("bdb.t$branch_dev１２３").latest_snapshot().id == 1


def test_legacy_numeric_branches_remain_usable(tmp_path, branch_tables):
    main, _, empty = branch_tables
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    branches = Path(main.location()) / "branch"
    # Older Rust versions accepted non-ASCII decimal digits in numeric names.
    for name in ("１２３", "١٢٣"):
        shutil.copytree(branches / "branch-blue", branches / ("branch-" + name))
    catalog.fast_forward("bdb.t$branch_empty", "１２３")
    assert empty.latest_snapshot().id == 1
    with pytest.raises(CatalogError, match="pure numeric"):
        main.rename_branch("１２３", "４５６")
    main.rename_branch("１２３", "renamed")
    catalog.drop_branch("bdb.t", "١٢٣")
    assert catalog.list_branches("bdb.t") == ["blue", "empty", "renamed"]


@pytest.mark.parametrize("suffix", [
    "$branch_missing", "$branch_", "$branch_../escape", "$snapshots", "$branch_blue$snapshots",
])
def test_invalid_branch_and_system_table_identifiers_do_not_read_main(branch_tables, suffix):
    main, _, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": str(Path(main.location()).parent.parent)})
    with pytest.raises(ValueError):
        catalog.get_table("bdb.t" + suffix)


def test_consumer_manager_is_branch_local_and_expires_by_file_time(branch_tables):
    main, blue, _ = branch_tables
    manager = main.consumer_manager()
    manager.expire(1000000)
    assert manager.get("a") is None
    assert manager.min_next_snapshot() is None
    manager.reset("a", 3)
    manager.reset("ab", 2)
    blue.consumer_manager().reset("a", 5)
    assert main.consumer_manager(branch="blue").get("a") == 5
    assert blue.consumer_manager(branch="main").list_all() == {"a": 3, "ab": 2}
    assert manager.min_next_snapshot() == 2
    for pattern in ("", "   "):
        manager.clear(pattern)
    with pytest.raises(TypeError):
        manager.clear(None)
    assert manager.list_all() == {"a": 3, "ab": 2}
    manager.clear("a.*", "a")
    assert manager.list_all_ids() == ["a"]
    directory = Path(main.location()) / "consumer"
    (directory / "consumer-bad").write_text("{")
    (directory / "other").touch()
    assert manager.list_all_ids() == ["a", "bad"]
    for name in ("consumer-bad", "other"):
        os.utime(directory / name, (1000, 1000))
    manager.expire(1000000)
    assert manager.list_all_ids() == ["a", "bad"]
    manager.expire(1000001)
    assert manager.list_all() == {"a": 3}
    assert (directory / "other").exists()
    manager.delete("a")
    assert manager.list_all_ids() == []
    assert blue.consumer_manager().get("a") == 5
    with pytest.raises(ValueError):
        main.consumer_manager(branch="blue/")


@pytest.mark.skipif(os.name == "nt", reason="Requires distinct filenames ending in a space")
def test_consumer_expiry_distinguishes_trailing_spaces(branch_tables):
    main, _, _ = branch_tables
    manager = main.consumer_manager()
    manager.reset("job", 12)
    directory = Path(main.location()) / "consumer"
    # Java can write both IDs. Only the file with a trailing space is old.
    old = directory / "consumer-job "
    old.write_text('{"nextSnapshot":2}')
    os.utime(old, (1000, 1000))
    manager.expire(1000000)
    assert old.exists()
    manager.expire(1000001)
    assert manager.get("job") == 12
    assert not old.exists()
    assert manager.list_all_ids() == ["job"]


def test_filesystem_partition_spec_uses_schema_order(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (id INT, z INT, a INT) PARTITIONED BY (z, a)")
    ctx.sql("INSERT INTO paimon.db.t VALUES (1, 42, 11), (2, 43, 22)")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    rows, token = catalog.list_partitions_paged("db.t", max_results=1)
    assert token is None
    table = catalog.get_table("db.t")
    assert [list(part.spec) for part in rows] == [["z", "a"], ["z", "a"]]
    partitions = table.new_system_read("partitions").with_projection(["partition"]).read()
    assert sorted(partitions.column("partition").to_pylist()) == ["z=42/a=11", "z=43/a=22"]


def test_partitions_system_table_follows_snapshot(branch_tables):
    main, _, empty = branch_tables
    view = main.copy({"scan.snapshot-id": "1"})
    part, = view.new_system_read("partitions").read().to_pylist()
    assert part["partition"] == "dt=blue"
    assert part["record_count"] == part["file_count"] == 1
    assert part["file_size_in_bytes"] > 0 and part["last_update_time"] is not None
    split, = view.new_read_builder().new_scan().plan().splits()
    assert split.partition() == {"dt": "blue"}
    assert part["total_buckets"] == split.total_buckets()
    read = main.new_system_read("partitions")
    assert read.with_snapshot(main.earliest_snapshot()).read().to_pylist() == [part]
    assert read.with_snapshot(None).read().num_rows == 0
    assert empty.new_system_read("partitions").read().num_rows == 0


def test_partition_selection_is_local_to_the_scan(branch_tables):
    main, _, _ = branch_tables
    builder = main.new_read_builder().with_limit(1)
    predicate = {"method": "equal", "field": "dt", "literals": ["main"]}
    split, = builder.with_partition_filter(predicate).new_scan().plan().splits()
    assert split.partition() == {"dt": "main"}
    assert not builder.with_snapshot(main.earliest_snapshot()).new_scan().plan().splits()
    assert main.new_system_read("partitions").read().num_rows == 2


def test_catalog_lists_manifest_partitions_through_existing_api(tmp_path, branch_tables):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    rows, token = catalog.list_partitions_paged("bdb.t", max_results=1)
    # Java's filesystem catalog returns every partition in a single page.
    assert token is None
    assert sorted(p.spec["dt"] for p in rows) == ["blue", "main"]
    rows, token = catalog.list_partitions_paged("bdb.t$branch_blue")
    part, = rows
    assert part.spec == {"dt": "blue"}
    assert part.record_count == part.file_count == 1
    assert part.last_file_creation_time > 0 and isinstance(part.total_buckets, int)


def test_filesystem_table_branch_operations_use_the_loaded_root(branch_tables):
    main, blue, _ = branch_tables
    assert blue.branch_exists("main")
    for name in ("", "  "):
        assert not blue.branch_exists(name)
        with pytest.raises(ValueError, match="blank"):
            blue.create_branch(name)
    assert blue.list_branches() == ["blue", "empty"]
    blue.create_branch("sibling", "blue")
    assert main.branch_exists("sibling")
    blue.rename_branch("sibling", "renamed")
    assert not main.branch_exists("sibling")
    assert main.branch_exists("renamed")
    blue.fast_forward("renamed")
    assert blue.latest_snapshot().id == 1
    with pytest.raises(ValueError, match="scan.primary-branch"):
        main.copy({"scan.primary-branch": "renamed"}).drop_branch("renamed")
    with pytest.raises(ValueError):
        main.drop_branch("main")
    with pytest.raises(ValueError):
        blue.drop_branch("../blue")
    blue.drop_branch("renamed")
    assert main.list_branches() == ["blue", "empty"]


@pytest.mark.parametrize("key", ["scan.primary-branch", "scan.fallback-branch"])
def test_drop_branch_checks_latest_main_options(tmp_path, branch_tables, key):
    main, blue, _ = branch_tables
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.alter_table("bdb.t", json.dumps([dict(action="setOption", key=key, value="empty")]))
    for table in (main, blue):
        with pytest.raises(ValueError, match=key):
            table.drop_branch("empty")
    assert main.branch_exists("empty")
    catalog.alter_table("bdb.t", json.dumps([dict(action="removeOption", key=key)]))
    blue.drop_branch("empty")
    assert not main.branch_exists("empty")


def test_branch_partition_statistics_are_isolated(branch_tables):
    main, blue, empty = branch_tables
    assert sorted(p["dt"] for p in main.list_partitions()) == ["blue", "main"]
    assert blue.list_partitions() == [{"dt": "blue"}]
    assert empty.list_partitions() == []
    assert sum(p.record_count() for p in main.partition_stats()) == 2
    stats = blue.partition_stats()
    assert len(stats) == 1
    assert stats[0].partition() == {"dt": "blue"}
    assert stats[0].record_count() == 1
    assert stats[0].file_count() == 1
    assert empty.partition_stats() == []


def test_branch_incremental_scan_uses_branch_snapshot_bounds(branch_tables):
    _, blue, _ = branch_tables
    builder = blue.new_read_builder()
    plan = builder.new_incremental_scan(0, 1).plan()
    assert plan.snapshot_id() == 1
    assert pa.Table.from_batches(builder.new_read().read(plan.splits())).to_pydict() == {
        "id": [1], "dt": ["blue"]}
    with pytest.raises(ValueError, match="out of available range"):
        builder.new_incremental_scan(0, 2).plan()


@pytest.mark.parametrize("branch", [None, "blue", "empty"])
def test_tuple_identifier_preserves_dots_and_branch(branch_tables, branch):
    main, _, _ = branch_tables
    root = Path(main.location())
    warehouse = root.parent.parent
    database = warehouse / "namespace.database.db"
    root.parent.rename(database)
    (database / "t").rename(database / "table.with.dots")
    catalog = PaimonCatalog({"warehouse": str(warehouse)})
    name = "table.with.dots" + ("$branch_" + branch if branch else "")
    table = catalog.get_table(("namespace.database", name))
    assert table.branch() == (branch or "main")
    assert table.location() == str(database / "table.with.dots")
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    assert plan.snapshot_id() == {None: 2, "blue": 1, "empty": None}[branch]
    if branch != "empty":
        rows = pa.Table.from_batches(builder.new_read().read(plan.splits()))
        assert sorted(rows.column("id").to_pylist()) == ([1] if branch else [1, 2])


@pytest.mark.parametrize("identifier", [
    ("", "t"), ("db", ""), ("db", "t$snapshots"), ("db", "t$branch_../escape"),
    ("db", "t$branch_"), ("db",), ("db", "t", "extra"),
])
def test_tuple_identifier_validation(tmp_path, identifier):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    with pytest.raises(ValueError):
        catalog.get_table(identifier)


@pytest.mark.parametrize("identifier", [("db", 1), None, 1])
def test_invalid_identifier_types(tmp_path, identifier):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    with pytest.raises(TypeError):
        catalog.get_table(identifier)


def test_dynamic_options_across_branch_copies(branch_tables):
    main, _, _ = branch_tables
    assert main.copy({"type": "TABLE"}).schema_json() == main.schema_json()
    schema = main.copy({"read.batch-size": "42"}).schema()
    assert schema.options["read.batch-size"] == "42"
    view = main.copy({"read.batch-size": "7", "read.parallelism": "2"})
    updated = view.copy({"read.parallelism": None}).copy({"branch": "blue"})
    options = json.loads(updated.schema_json())["options"]
    assert updated.branch() == "blue"
    assert options["read.batch-size"] == "7" and "read.parallelism" not in options
    assert updated.copy({"branch": None}).branch() == "main"
    for key, value in [
        ("bucket", "13"),
        ("video-frame-field", "id"),
        ("data-file.path-directory", "/other"),
        ("partial-update.remove-record-on-delete", "true"),
    ]:
        with pytest.raises(ValueError, match=key):
            main.copy({key: value})
    auth = main.copy({"query-auth.enabled": "true"})
    with pytest.raises(ValueError, match="query-auth.enabled"):
        auth.copy({"query-auth.enabled": None})


def test_time_travel_keeps_current_options_and_uses_historical_field_names(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, seq INT, PRIMARY KEY (id) NOT ENFORCED)
        WITH ('bucket'='1', 'write-only'='true', 'sequence.field'='seq')""")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1, 10)")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.alter_table("default.t", json.dumps([
        dict(action="renameColumn", fieldNames=["seq"], newName="rev"),
        dict(action="setOption", key="bucket", value="2"),
    ]))
    table = catalog.get_table("default.t")
    options = {"scan.snapshot-id": "1"}
    schema = table.copy_without_time_travel(options).schema()
    assert schema.options["scan.snapshot-id"] == "1"
    assert schema.options["sequence.field"] == "rev"
    assert schema.fields[1].name == "rev"
    assert schema.options["bucket"] == "2"

    selected = table.copy(options)
    historical = selected.schema()
    assert historical.fields[1].name == "seq"
    assert historical.options["sequence.field"] == "seq"
    assert historical.options["bucket"] == "2"

    override = table.copy({"sequence.field": "id"})
    assert override.copy(options).schema().options["sequence.field"] == "id"
    refreshed = selected.copy_with_latest_schema().schema()
    assert refreshed.fields[1].name == "rev"
    assert refreshed.options["sequence.field"] == "seq"


def test_captured_snapshot_uses_input_table_schema(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE TABLE paimon.default.t (id INT)")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1)")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.alter_table("default.t", json.dumps([
        dict(action="renameColumn", fieldNames=["id"], newName="renamed"),
    ]))
    ctx.sql("INSERT INTO paimon.default.t VALUES (2)")
    table = catalog.get_table("default.t")
    window = table.copy({"incremental-between": "1,2", "read.batch-size": "7"})
    historical = window.copy({"incremental-between": None, "scan.snapshot-id": "1"})
    (Path(table.location()) / "snapshot" / "snapshot-1").unlink()

    # The copy already resolved the historical schema and snapshot together.
    snapshot = historical.resolve_snapshot()
    assert snapshot.id == 1
    assert historical.schema().options["read.batch-size"] == "7"
    assert "incremental-between" not in historical.schema().options
    assert window.schema().options["incremental-between"] == "1,2"
    assert window.schema().fields[0].name == "renamed"
    assert historical.copy_with_latest_schema().resolve_snapshot().id == 1

    for source, column in [(table, "renamed"), (historical, "id")]:
        read = source.new_read_builder().with_snapshot(snapshot)
        plan = read.new_scan().plan()
        assert plan.snapshot_id() == 1
        assert source.schema().fields[0].name == column
        batches = read.new_read().read_arrow(plan.splits())
        assert [row for batch in batches for row in batch.to_pylist()] == [{column: 1}]
    assert table.new_read_builder().new_scan().plan().snapshot_id() == 2


def test_copy_replaces_selected_snapshot_without_changing_source(branch_tables):
    main, _, _ = branch_tables
    selected = main.copy({"scan.snapshot-id": "2"})
    earlier = selected.copy({"scan.snapshot-id": "1"})
    assert earlier.resolve_snapshot().id == 1
    assert earlier.new_read_builder().new_scan().plan().snapshot_id() == 1
    assert selected.resolve_snapshot().id == 2


def test_schema_views_keep_options_local_and_outlive_the_table(branch_tables):
    import pickle
    table = branch_tables[0].copy({"read.batch-size": "7"})
    first = table.schema()
    second = table.schema()
    first.options["read.batch-size"] = "23"
    assert second.options["read.batch-size"] == "7"
    assert table.schema().options["read.batch-size"] == "7"
    del table
    assert first.field_names == ["id", "dt"]
    assert pickle.loads(pickle.dumps(first)).options["read.batch-size"] == "23"
    assert second.to_arrow_schema().names == first.field_names


def test_schema_fields_outlive_their_view_and_pickle_by_value(branch_tables):
    import pickle
    from pypaimon_rust import DataField, Function, Identifier
    from pypaimon_rust.data import to_arrow_schema

    table = branch_tables[0].copy({})
    fields = table.schema().fields
    expected = table.schema().to_arrow_schema()
    assert fields == table.schema().fields
    del table
    restored = pickle.loads(pickle.dumps(fields))
    assert all(isinstance(field, DataField) for field in fields)
    assert set(restored) == set(fields)
    assert Function(Identifier("db", "f"), input_params=fields).input_params == fields
    assert to_arrow_schema(fields).equals(expected, check_metadata=True)
    assert to_arrow_schema(restored).equals(expected, check_metadata=True)


def test_copy_with_latest_schema_preserves_options_and_branch(branch_tables):
    main, blue, _ = branch_tables
    root = Path(main.location())
    schema = json.loads(main.schema_json())
    schema.update(id=1, comment="new schema")
    schema["options"].update({
        "read.batch-size": "111", "sequence.field.sort-order": "descending",
        "partition.default-name": "LATEST", "read.parallelism": "4",
    })
    (root / "schema" / "schema-1").write_text(json.dumps(schema))
    current = main.copy({"read.batch-size": "7", "read.parallelism": None})
    refreshed = current.copy_with_latest_schema()
    assert refreshed.schema().comment == "new schema"
    assert current.schema().comment != "new schema"
    assert refreshed.schema().options["read.batch-size"] == "7"
    assert "read.parallelism" not in current.schema().options
    assert refreshed.schema().options["read.parallelism"] == "4"
    assert refreshed.schema().options["partition.default-name"] == "LATEST"
    assert refreshed.schema().options["sequence.field.sort-order"] == "descending"
    assert blue.copy_with_latest_schema().branch() == "blue"
    assert json.loads(blue.copy_with_latest_schema().schema_json())["id"] == 0
    restored = Table.from_resolved_schema(str(root), current.schema_json())
    assert restored.copy_with_latest_schema().schema().options == refreshed.schema().options

    selected = refreshed.copy({"scan.snapshot-id": "1"}).copy_with_latest_schema()
    assert selected.schema().comment == "new schema"
    assert selected.new_read_builder().new_scan().plan().snapshot_id() == 1


def test_snapshot_read_does_not_change_incremental_table_options(branch_tables):
    main, _, _ = branch_tables
    snapshot = main.snapshots_by_id([1])[0]
    view = main.copy({"partition.default-name": "override", "incremental-between": "1,2"})
    read = view.new_read_builder().with_snapshot(snapshot).with_full_scan()
    assert read.new_scan().plan().snapshot_id() == 1
    assert view.schema().options["partition.default-name"] == "override"
    assert view.schema().options["incremental-between"] == "1,2"
    assert "scan.snapshot-id" not in view.schema().options
    assert view.new_read_builder().new_scan().plan().snapshot_id() == 2


def test_manifests_and_splits_use_selected_snapshot(branch_tables):
    main, _, _ = branch_tables
    first = main.snapshots_by_id([1])[0]
    manifests = main.new_system_read("manifests").with_snapshot(first).read()
    assert manifests.column("num_added_files").to_pylist() == [1]
    assert manifests.column("num_deleted_files").to_pylist() == [0]
    split, = main.new_read_builder().with_snapshot(first).with_full_scan().new_scan().plan().splits()
    file, = split.data_files()
    assert file.value_stats.null_counts
    assert main.new_system_read("files").read().num_rows == 2


def test_raw_manifests_use_the_selected_lists_and_file(branch_tables):
    main, _, _ = branch_tables
    first = main.snapshots_by_id([1])[0]
    meta, = main.new_system_read("manifests").with_snapshot(first).read().to_pylist()
    expected = dict(meta, type="delta", manifest_list=first.delta_manifest_list)
    assert main.list_manifests(first) == [expected]
    entry, = main.inspect_manifest(meta["file_name"])
    assert entry["kind"] == "ADD"
    assert entry["partition"] == {"dt": "blue"}
    assert entry["file"]["value_stats"]["min_values"]["id"] == 1
    assert main.file_io().exists(entry["file"]["file_path"])

    invalid = type(first).from_dict({**first.to_dict(), "baseManifestList": "../invalid"})
    assert main.list_manifests(invalid, kind="delta") == [expected]
    assert main.list_manifests(invalid, limit=0) == []
    with pytest.raises(ValueError, match="file name"):
        main.list_manifests(invalid)
    with pytest.raises(ValueError, match="kind"):
        main.list_manifests(first, kind="invalid")


def test_raw_manifests_require_local_names_and_unrestricted_access(branch_tables):
    main, _, _ = branch_tables
    for name in ("", ".", "..", "../other", r"dir\other", "bad\0name"):
        with pytest.raises(ValueError, match="file name"):
            main.inspect_manifest(name)
    snapshot = main.latest_snapshot()
    auth = main.copy({"query-auth.enabled": "true"})
    with pytest.raises(NotImplementedError, match="query-auth"):
        auth.list_manifests(snapshot)
    with pytest.raises(NotImplementedError, match="query-auth"):
        auth.inspect_manifest("absent")


def test_partitioned_bucket_paths(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, pt STRING) PARTITIONED BY (pt)
        WITH ('bucket'='-1', 'data-file.path-directory'='data')""")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1, 'a/b'), (2, 'plain')")
    ctx.sql("INSERT INTO paimon.default.t VALUES (3, 'a/b')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    splits = table.new_read_builder().new_scan().plan().splits()
    paths = [split.bucket_path() + "/" + file.file_name for split in splits for file in split.data_files()]
    assert sum("/data/pt=a%2Fb/bucket-0/" in path for path in paths) == 2
    assert sum("/data/pt=plain/bucket-0/" in path for path in paths) == 1
    assert all(table.file_io().exists(path) for path in paths)
    delta, = table.list_manifests(table.latest_snapshot(), kind="delta")
    entry, = table.inspect_manifest(delta["file_name"])
    assert entry["partition"] == {"pt": "a/b"}
    assert entry["file"]["file_path"] in paths
    for split in splits:
        partition, bucket = split.partition_bytes(), split.bucket()
        assert table.bucket_path(partition, bucket) == split.bucket_path()
        relative = table.bucket_path(partition, bucket, relative=True)
        assert split.bucket_path() == table.location() + "/" + relative
        assert table.partition_spec(partition) == [("pt", "a/b" if "%2F" in relative else "plain")]


def test_file_store_paths_use_partition_values_and_serialized_rows(tmp_path):
    from types import SimpleNamespace

    from pypaimon_rust import FileStorePathFactory

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, pt STRING) PARTITIONED BY (pt)
        WITH ('data-file.path-directory'='data', 'partition.default-name'='empty',
              'index-file-in-data-file-dir'='true')""")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1, 'a/b')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    split, = table.new_read_builder().new_scan().plan().splits()
    paths = table.path_factory()
    assert type(paths) is FileStorePathFactory
    assert paths.index_file_in_data_file_dir
    assert paths.data_file_path_directory == "data"
    root = table.location()
    assert paths.root() == root
    assert paths.index_path() == root + "/index"
    assert paths.manifest_path() == root + "/manifest"
    assert paths.statistics_path() == root + "/statistics"
    assert paths.data_file_path() == root + "/data"
    parent = root + "/data/pt=a%2Fb/bucket-0"
    for partition in (("a/b",), ["a/b"], split.partition_bytes()):
        assert table.partition_spec(partition) == [("pt", "a/b")]
        assert paths.partition_spec(partition) == {"pt": "a/b"}
        assert paths.relative_bucket_path(partition, 0) == "data/pt=a%2Fb/bucket-0"
        assert paths.bucket_path(partition, 0) == table.bucket_path(partition, 0) == parent
        assert paths.bucket_index_directory(partition, 0) == parent
    assert paths.partition_spec([None]) == {"pt": "empty"}
    for invalid in ((), ("a", "b")):
        with pytest.raises(ValueError, match="partition arity"):
            paths.bucket_path(invalid, 0)
    with pytest.raises(ValueError, match="str"):
        paths.partition_spec([1])

    index = SimpleNamespace(file_name="dv.index", external_path=None)
    assert paths.bucket_index_path(["a/b"], 0, index) == parent + "/dv.index"
    assert paths.index_file_path(index) == root + "/index/dv.index"
    index.external_path = "file:/elsewhere/a%2Fb/dv.index"
    assert paths.bucket_index_path(["a/b"], 0, index) == "/elsewhere/a%2Fb/dv.index"
    assert paths.index_file_path(index) == index.external_path


def test_file_store_paths_use_table_partition_order_and_types(tmp_path):
    from datetime import date
    from decimal import Decimal
    from types import SimpleNamespace

    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, amount DECIMAL(10, 2), dt DATE)
        PARTITIONED BY (dt, amount) WITH ('partition.legacy-name'='false')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    paths = table.path_factory()
    values = (date(2024, 1, 2), Decimal("2.30"))
    assert list(paths.partition_spec(values).items()) == [("dt", "2024-01-02"), ("amount", "2.30")]
    assert paths.relative_bucket_path(values, 3) == "dt=2024-01-02/amount=2.30/bucket-3"
    index = SimpleNamespace(file_name="dv.index", external_path=None)
    assert not paths.index_file_in_data_file_dir
    assert paths.data_file_path_directory is None
    assert paths.bucket_index_directory(values, 3) == paths.index_path()
    assert paths.bucket_index_path(values, 3, index) == paths.index_file_path(index)
    assert paths.relative_bucket_path((None, None), 0).endswith("/bucket-0")


def test_unpartitioned_bucket_path_rejects_partitioned_row(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE TABLE paimon.default.src (id INT, pt STRING) PARTITIONED BY (pt)")
    ctx.sql("INSERT INTO paimon.default.src VALUES (1, 'a')")
    ctx.sql("CREATE TABLE paimon.default.dst (id INT, pt STRING)")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    source, target = catalog.get_table("default.src"), catalog.get_table("default.dst")
    split, = source.new_read_builder().new_scan().plan().splits()
    partition, bucket = split.partition_bytes(), split.bucket()
    root = "s3://bucket/warehouse//t"
    remote = Table.from_resolved_schema(root, target.schema_json())
    assert remote.bucket_path(b"", 0) == root + "/bucket-0"
    for empty in (b"", bytes(4), bytes(12)):
        assert target.partition_spec(empty) == []
    for bad in (partition, bytes(13)):
        with pytest.raises(ValueError, match="partitioned schema"):
            target.partition_spec(bad)
    for relative in (False, True):
        with pytest.raises(ValueError, match="partitioned schema"):
            target.bucket_path(partition, bucket, relative=relative)
        for empty in (b"", bytes(4), bytes(12)):
            assert target.bucket_path(empty, bucket, relative=relative).endswith("bucket-0")


def test_unpartitioned_bucket_paths_distinguish_buckets(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE TABLE paimon.default.t (id INT, PRIMARY KEY (id)) WITH ('bucket'='2')")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1), (2), (3), (4)")
    table = PaimonCatalog({"warehouse": tmp_path.as_uri()}).get_table("default.t")
    splits = table.new_read_builder().new_scan().plan().splits()
    assert {split.bucket() for split in splits} == {0, 1}
    for split in splits:
        partition, bucket = split.partition_bytes(), split.bucket()
        parent = table.bucket_path(partition, bucket)
        assert parent.startswith("file:/") and not parent.startswith("file:///")
        assert parent.endswith(f"/bucket-{bucket}")
        assert table.bucket_path(partition, bucket, relative=True) == f"bucket-{bucket}"
        assert table.partition_spec(partition) == []


@pytest.mark.parametrize("name", ["t", "t%20x"])
def test_file_io_preserves_external_data_file_paths(tmp_path, name):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    external = (tmp_path / "elsewhere").as_uri()
    ctx.sql(f"""CREATE TABLE paimon.default."{name}" (id INT) WITH ('bucket'='-1',
        'data-file.external-paths'='{external}', 'data-file.external-paths.strategy'='round-robin')""")
    ctx.sql(f'INSERT INTO paimon.default."{name}" VALUES (1)')
    table = PaimonCatalog({"warehouse": tmp_path.as_uri()}).get_table(("default", name))
    split, = table.new_read_builder().new_scan().plan().splits()
    file, = split.data_files()
    assert file.external_path is not None
    assert table.file_io().exists(file.external_path)
    assert len(table.file_io().read_ranges([(file.external_path, 0, 1)])[0]) == 1


def test_split_preserves_primary_key_bounds(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT, v INT, PRIMARY KEY (id) NOT ENFORCED)
        WITH ('bucket'='1', 'write-only'='true')""")
    ctx.sql("INSERT INTO paimon.default.t VALUES (10, 100), (20, 200)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    split, = table.new_read_builder().new_scan().plan().splits()
    file, = split.data_files()
    assert file.min_key != file.max_key
    assert file.key_stats.min_values != file.key_stats.max_values
    assert file.key_stats.null_counts == [0]


def test_changelog_manager_uses_branch_and_java_hints(branch_tables):
    main, blue, _ = branch_tables
    logs = main.changelog_manager()
    branch = blue.changelog_manager()
    assert logs.list_ids() == []
    assert logs.latest_id() is None
    assert logs.earliest_id() is None
    assert logs.get(1) is None
    first, second = main.snapshots_by_id([1, 2])
    logs.commit(1, first)
    logs.set_earliest_hint(1)
    logs.set_latest_hint(1)
    logs.commit(2, second)
    assert logs.exists(2)
    assert logs.latest_id() == 2
    assert logs.earliest_id() == 1
    assert logs.list_ids() == [1, 2]
    assert [log.id for log in logs.list_all()] == [1, 2]
    assert logs.get(2).id == second.id
    assert branch.list_ids() == []
    branch.commit(1, first)
    directory = Path(main.location()) / "changelog"
    assert json.loads((directory / "changelog-2").read_text())["id"] == 2
    (directory / "changelog-1").unlink()
    (directory / "changelog-ignored").touch()
    (directory / "LATEST").write_text("invalid")
    assert logs.latest_id() == logs.earliest_id() == 2
    assert logs.get(1) is None
    assert branch.get(1).id == 1
    logs.set_earliest_hint(None)
    logs.set_latest_hint(None)
    assert not (directory / "LATEST").exists()
    assert not (directory / "EARLIEST").exists()
    (directory / "changelog-2").write_text("{")
    with pytest.raises(ValueError, match="Invalid changelog"):
        logs.list_all()


def test_row_ranges_use_selected_snapshot_without_opening_data(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.ranges")
    ctx.sql("""CREATE TABLE paimon.ranges.t (id INT, v INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("ranges.t")
    assert table.new_system_read("row_ranges").read().num_rows == 0
    ctx.sql("INSERT INTO paimon.ranges.t (id, v) VALUES (1, 10), (2, 20)")
    snapshot = table.latest_snapshot()
    ctx.sql("INSERT INTO paimon.ranges.t (id, v) VALUES (3, 30)")
    builder = table.new_batch_write_builder()
    messages = builder.new_update().with_update_type(["v"]).update_by_arrow_with_row_id(
        pa.table({"_ROW_ID": [0, 1], "v": pa.array([11, 22], pa.int32())}))
    builder.new_commit().commit(messages)
    bucket = Path(table.location()) / "bucket-0"
    bucket.rename(bucket.with_name("hidden"))
    plan = table.new_read_builder().new_scan().plan(all_files=True)
    assert [(lo, hi) for lo, hi, _ in RowIdPlan(plan).groups()] == [(0, 1), (2, 2)]
    pinned = table.new_read_builder().with_snapshot(snapshot).new_scan().plan(all_files=True)
    assert [(lo, hi) for lo, hi, _ in RowIdPlan(pinned).groups()] == [(0, 1)]
    read = table.new_system_read("row_ranges")
    assert read.with_projection(["start_row_id", "end_row_id", "file_count", "snapshot_id"]).read().to_pydict() == {
        "start_row_id": [0, 2], "end_row_id": [1, 2], "file_count": [2, 1], "snapshot_id": [3, 3]
    }
    sql = ctx.sql('SELECT file_count FROM paimon.ranges."t$row_ranges" WHERE start_row_id = 0')
    assert pa.Table.from_batches(sql).to_pydict() == {"file_count": [2]}
    before, = table.new_system_read("row_ranges").with_snapshot(snapshot).read().to_pylist()
    assert before["partition"] == "{}"
    assert before["file_count"] == 1 and before["file_size_in_bytes"] > 0
    assert before["snapshot_id"] == 1


def test_row_ranges_require_data_evolution(branch_tables):
    with pytest.raises(ValueError, match="requires a Data Evolution table"):
        branch_tables[0].new_system_read("row_ranges")


def test_source_file_io_without_a_table(tmp_path):
    from pypaimon_rust import FileIO

    source = tmp_path / "external data"
    source.write_bytes(b"abcdef")
    io = FileIO.from_path(str(tmp_path), options={})
    assert io.get_file_status(str(tmp_path)).is_dir
    assert len(io.list_status(str(tmp_path))) == 1
    with io.new_input_stream(str(source)) as stream:
        stream.seek(2)
        assert stream.read(3) == b"cde"
    with pytest.raises(FileNotFoundError):
        io.get_file_status(str(tmp_path / "absent"))


def test_known_size_input_streams_share_blocks_and_keep_separate_cursors(tmp_path):
    from pypaimon_rust import FileIO

    source = tmp_path / "clip.mp4"
    source.write_bytes(b"0123456789")
    io = FileIO.from_path(str(tmp_path), options={
        "local-cache.enabled": "true",
        "local-cache.max-size": "1mb",
        "local-cache.block-size": "4",
        "local-cache.whitelist": "data",
    })
    with io.new_input_stream(str(source), file_size=10) as first:
        first.seek(3)
        assert first.read(4) == b"3456"
        # Only cached blocks can satisfy reads once the underlying file is gone.
        source.unlink()
        with io.new_input_stream(str(source), file_size=10) as second:
            assert second.read(6) == b"012345"
            assert first.tell() == 7
            assert second.seek(-6, 2) == 4
            assert second.read(4) == b"4567"


def test_table_schema_arrow_and_field_transport(branch_tables):
    import pickle
    from pypaimon_rust.data import to_arrow_schema

    table, _, _ = branch_tables
    schema = table.schema()
    assert schema.field_names == ["id", "dt"]
    assert schema.trimmed_primary_keys == []
    fields = pickle.loads(pickle.dumps(schema.fields))
    assert fields == schema.fields
    assert schema.to_arrow_schema().equals(to_arrow_schema(fields), check_metadata=True)


def test_fixed_system_fields_do_not_require_a_reader(branch_tables):
    from pypaimon_rust import SystemRead

    table, _, _ = branch_tables
    for name in ("options", "snapshots", "schemas", "table_indexes", "SNAPSHOTS", "TaBlE_InDeXeS"):
        assert SystemRead.declared_fields(name) == table.new_system_read(name).read_type()
    for name in ("audit_log", "binlog", "AuDiT_LoG", "BINLOG", "not_a_system_table"):
        with pytest.raises(ValueError, match="no static schema"):
            SystemRead.declared_fields(name)
