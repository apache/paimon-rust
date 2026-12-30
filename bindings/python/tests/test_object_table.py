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
import pickle

import pyarrow as pa
import pytest

from pypaimon_rust import PaimonCatalog, Table, TableType


def test_object_table_load_read_and_restore(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path / "warehouse")})
    catalog.create_database("d")
    root = tmp_path / "objects"
    catalog.create_table(("d", "objects"), json.dumps({
        "fields": [], "primaryKeys": [], "partitionKeys": [],
        "options": {"type": "object-table", "path": str(root)}, "comment": "objects",
    }))
    table = catalog.get_table(("d", "objects"))
    assert isinstance(table, Table)
    assert table.location() == str(root)
    assert table.table_type() is TableType.OBJECT_TABLE
    assert table.uuid() == table.copy({}).uuid() == "d.objects"
    schema = table.schema_json()
    assert json.loads(schema)["comment"] == "objects"
    splits = table.new_read_builder().new_scan().plan().splits()
    assert len(splits) == 1 and not splits[0].files()
    reader = table.new_read_builder().new_read()
    for selection in ({"row_ranges": []}, {"file_slices": {"b": (0, 1)}}):
        with pytest.raises(NotImplementedError, match="object"):
            reader.read([splits[0].with_selection(**selection)])
    splits = pickle.loads(pickle.dumps(splits))
    (root / "nested").mkdir(parents=True)
    (root / "nested" / "a.txt").write_bytes(b"abc")
    (root / "b").write_bytes(b"data")

    catalog.drop_table("d.objects")
    for view in [table, Table.from_resolved_schema("memory:/metadata", schema)]:
        builder = view.new_read_builder()
        batch, = builder.new_read().read(splits)
        assert isinstance(batch, pa.RecordBatch)
        assert batch.schema.names == ["path", "name", "length", "mtime", "atime", "owner"]
        assert sorted(batch.column("path").to_pylist()) == ["b", "nested/a.txt"]
        builder.with_projection(["length", "name"]).with_limit(1)
        projected, = builder.new_read().read(splits)
        assert projected.schema.names == ["length", "name"]
        assert projected.num_rows == 1
        assert projected.to_pylist()[0] in [{"length": 3, "name": "a.txt"}, {"length": 4, "name": "b"}]
        assert builder.with_limit(0).new_read().read(splits) == []
        builder.with_projection(["name"]).with_limit(1).with_filter({
            "method": "equal", "field": "length", "literals": [3],
        })
        filtered, = builder.new_read().read(splits)
        assert filtered.to_pydict() == {"name": ["a.txt"]}

    with pytest.raises(ValueError, match="(?i)unknown"):
        table.new_read_builder().with_projection(["unknown"]).new_read().read(splits)
    with pytest.raises(NotImplementedError, match="object-table"):
        table.new_batch_write_builder().new_write()
    assert table.copy({}).location() == str(root)
    with pytest.raises(NotImplementedError, match="snapshot"):
        table.new_read_builder().with_snapshot(None).new_scan().plan()


@pytest.mark.parametrize("filtered", [False, True])
def test_object_table_nullable_read_type(tmp_path, filtered):
    schema = {"version": 3, "id": 0, "fields": [], "highestFieldId": -1,
              "partitionKeys": [], "primaryKeys": [], "timeMillis": 1,
              "options": {"type": "object-table", "path": str(tmp_path)}}
    table = Table.from_resolved_schema(str(tmp_path), json.dumps(schema))
    (tmp_path / "entry").write_bytes(b"abc")
    builder = table.new_read_builder()
    if filtered:
        builder.with_filter({"method": "equal", "field": "length", "literals": [3]})
    splits = builder.new_scan().plan().splits()

    def read_type(name, data_type):
        field = next(f for f in json.loads(table.schema_json())["fields"] if f["name"] == name)
        return json.dumps({"type": "ROW", "fields": [dict(field, type=data_type)]})

    builder.with_read_type(read_type("name", "STRING"))
    batch, = builder.new_read().read(splits)
    assert batch.to_pydict() == {"name": ["entry"]}
    assert batch.schema.field("name").nullable
    with pytest.raises(ValueError):
        builder.with_read_type(read_type("owner", "STRING NOT NULL")).new_read().read(splits)
    with pytest.raises(ValueError):
        builder.with_read_type(read_type("length", "STRING")).new_read().read(splits)


def test_restore_object_table_without_refetch(tmp_path):
    options = {
        "metastore": "rest", "warehouse": "wh", "uri": "http://127.0.0.1:1",
        "token.provider": "bear", "token": "token", "data-token.enabled": "true",
    }
    response = json.dumps({
        "database": "d", "name": "t", "path": str(tmp_path), "schemaId": 3, "isExternal": False,
        "schema": {"fields": [], "options": {"type": "object-table", "path": "unused"},
                   "partitionKeys": [], "primaryKeys": []},
    })
    table = Table.from_rest_response(
        response, database="d", table="t", rest_options=options, initial_data_token=({}, 2**63 - 1),
    )
    table = pickle.loads(pickle.dumps(table))
    assert isinstance(table, Table)
    assert json.loads(table.schema_json())["id"] == 3
    assert table.location() == str(tmp_path)
    (tmp_path / "a").write_bytes(b"abc")
    builder = table.new_read_builder().with_projection(["path"])
    batch, = builder.new_read().read(builder.new_scan().plan().splits())
    assert batch.to_pydict() == {"path": ["a"]}

    branch_response = dict(json.loads(response), name="t$branch_main")
    with pytest.raises(NotImplementedError, match="branch"):
        Table.from_rest_response(json.dumps(branch_response), database="d", table="t$branch_main", rest_options=options)


def test_object_table_restores_options_without_replacing_the_directory(tmp_path):
    schema = {"version": 3, "id": 0, "fields": [], "highestFieldId": -1,
              "partitionKeys": [], "primaryKeys": [], "timeMillis": 1,
              "options": {"type": "object-table", "path": str(tmp_path), "read.batch-size": "1"}}
    table = Table.from_resolved_schema(str(tmp_path), json.dumps(schema))
    del schema["options"]["read.batch-size"]
    copy = table.copy_with_resolved_schema(json.dumps(schema))
    assert "read.batch-size" not in json.loads(copy.schema_json())["options"]
    assert "read.batch-size" in json.loads(table.schema_json())["options"]
    (tmp_path / "entry").write_bytes(b"abc")
    builder = copy.new_read_builder().with_projection(["name"])
    batch, = builder.new_read().read(table.new_read_builder().new_scan().plan().splits())
    assert batch.to_pydict() == {"name": ["entry"]}
    with pytest.raises(NotImplementedError, match="branch"):
        table.copy_with_resolved_schema(copy.schema_json(), branch="other")
    changed = json.loads(copy.schema_json())
    changed["fields"][0]["name"] = "changed"
    with pytest.raises(NotImplementedError, match="schema"):
        table.copy_with_resolved_schema(json.dumps(changed))
    schema["options"]["path"] = str(tmp_path / "elsewhere")
    with pytest.raises(NotImplementedError, match="directory"):
        table.copy_with_resolved_schema(json.dumps(schema))
