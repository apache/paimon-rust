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

import pyarrow as pa
import pytest

from pypaimon_rust import ObjectTable, PaimonCatalog, Table


def test_object_table_load_read_and_restore(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path / "warehouse")})
    catalog.create_database("d")
    root = tmp_path / "objects"
    catalog.create_table(("d", "objects"), json.dumps({
        "fields": [], "primaryKeys": [], "partitionKeys": [],
        "options": {"type": "object-table", "path": str(root)}, "comment": "objects",
    }))
    table = catalog.load_table(("d", "objects"))
    assert isinstance(table, ObjectTable)
    assert table.location() == str(root)
    schema = table.schema_json()
    assert json.loads(schema)["comment"] == "objects"
    (root / "nested").mkdir(parents=True)
    (root / "nested" / "a.txt").write_bytes(b"abc")
    (root / "b").write_bytes(b"data")

    catalog.drop_table("d.objects")
    for view in [table, ObjectTable.from_resolved_schema(schema)]:
        batch = view.read_arrow()
        assert isinstance(batch, pa.RecordBatch)
        assert batch.schema.names == ["path", "name", "length", "mtime", "atime", "owner"]
        assert sorted(batch.column("path").to_pylist()) == ["b", "nested/a.txt"]
        projected = view.read_arrow(projection=["length", "name"], limit=1)
        assert projected.schema.names == ["length", "name"]
        assert projected.num_rows == 1
        assert projected.to_pylist()[0] in [{"length": 3, "name": "a.txt"}, {"length": 4, "name": "b"}]
        assert view.read_arrow(limit=0).num_rows == 0

    with pytest.raises(ValueError, match="unknown"):
        table.read_arrow(projection=["unknown"])


def test_load_table_from_rest_response_restores_object_table_without_refetch(tmp_path):
    catalog = PaimonCatalog({
        "metastore": "rest", "warehouse": "wh", "uri": "http://127.0.0.1:1",
        "token.provider": "bear", "token": "token", "data-token.enabled": "true",
    }, config_required=False)
    response = json.dumps({
        "database": "d", "name": "t", "path": str(tmp_path), "schemaId": 3, "isExternal": False,
        "schema": {"fields": [], "options": {"type": "object-table", "path": "unused"},
                   "partitionKeys": [], "primaryKeys": []},
    })
    table = catalog.load_table_from_rest_response(
        ("d", "t"), response, initial_data_token=({}, 2**63 - 1),
    )
    assert isinstance(table, ObjectTable)
    assert json.loads(table.schema_json())["id"] == 3
    (tmp_path / "a").write_bytes(b"abc")
    assert table.read_arrow(projection=["path"]).to_pydict() == {"path": ["a"]}
    with pytest.raises(NotImplementedError, match="object-table"):
        catalog.table_from_rest_response(("d", "t"), response)


def test_load_table_keeps_regular_table(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("d")
    catalog.create_table("d.t", json.dumps({
        "fields": [{"id": 0, "name": "v", "type": "INT"}],
        "primaryKeys": [], "partitionKeys": [], "options": {"bucket": "-1"},
    }))
    table = catalog.load_table("d.t")
    assert isinstance(table, Table)
    assert json.loads(table.schema_json()) == json.loads(catalog.get_table("d.t").schema_json())
