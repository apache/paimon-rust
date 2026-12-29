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
import pyarrow.parquet as pq
import pytest

from pypaimon_rust.datafusion import Table


def test_array_and_arrow_timestamp_filters(tmp_path):
    schema = {
        "version": 3,
        "id": 0,
        "fields": [
            {"id": 0, "name": "id", "type": "INT"},
            {"id": 1, "name": "items", "type": {"type": "ARRAY", "element": "INT"}},
            {"id": 2, "name": "ts", "type": "TIMESTAMP(9)"},
        ],
        "highestFieldId": 2,
        "partitionKeys": [],
        "primaryKeys": [],
        "options": {"type": "format-table", "file.format": "parquet"},
        "timeMillis": 1,
    }
    table = Table.from_resolved_schema(str(tmp_path), json.dumps(schema))
    data = pa.table({
        "id": pa.array([1, 2, 3, 4], pa.int32()),
        "items": pa.array([[3, 4], [3, None], [], None], pa.list_(pa.int32())),
        "ts": pa.array([-(2**63), -1, 1, None], pa.timestamp("ns")),
    })
    pq.write_table(data, tmp_path / "data.parquet", version="2.6")
    splits = table.new_read_builder().new_scan().plan().splits()

    def select(method, literals, field="items"):
        builder = table.new_read_builder().with_projection(["id"])
        builder.with_filter({"method": method, "field": field, "literals": literals})
        return [v for b in builder.new_read().read(splits) for v in b.column(0).to_pylist()]

    assert select("arrayContains", [3]) == [1, 2]
    assert select("arraysOverlap", [None, 4]) == [1]
    assert select("arraysOverlap", [None]) == []
    assert select("arrayContainsAll", [3, 4]) == [1]
    assert select("arrayContainsAll", []) == [1, 2, 3]
    assert select("arrayContainsAll", [None]) == []
    for index in range(3):
        assert select("equal", [data["ts"][index]], "ts") == [index + 1]
    assert select("notIn", [pa.scalar(1), pa.scalar(None, pa.int32())], "id") == []
    with pytest.raises(ValueError):
        select("notIn", ["invalid", None], "id")
    with pytest.raises(ValueError, match="must be a list"):
        select("notIn", (1, 2), "id")
    with pytest.raises(ValueError, match="timezone"):
        select("equal", [pa.scalar(1, pa.timestamp("ns", "UTC"))], "ts")
    with pytest.raises(ValueError, match="ARRAY"):
        select("arrayContains", [3], "id")
