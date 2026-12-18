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
import pyarrow.parquet as pq
import pytest

from pypaimon_rust.datafusion import Table


def test_format_splits_keep_the_planned_partition_and_file(tmp_path):
    schema = {
        "version": 3,
        "id": 0,
        "fields": [{"id": 0, "name": "id", "type": "INT"}, {"id": 1, "name": "pt", "type": "STRING"}],
        "highestFieldId": 1,
        "partitionKeys": ["pt"],
        "primaryKeys": [],
        "options": {"type": "format-table", "file.format": "parquet"},
        "timeMillis": 1,
    }
    table = Table.from_resolved_schema(str(tmp_path), json.dumps(schema))
    path = tmp_path / "pt=a%2Fb" / "file.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"id": pa.array([42], pa.int32())}), path)
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    [(split, location, size, partition)] = plan.format_splits(table)
    assert location == str(path)
    assert size == path.stat().st_size
    assert partition == {"pt": "a/b"}
    [batch] = builder.new_read().read([pickle.loads(pickle.dumps(split))])
    assert batch.to_pylist() == [{"id": 42, "pt": "a/b"}]
    schema["options"].pop("type")
    regular = Table.from_resolved_schema(str(tmp_path), json.dumps(schema))
    with pytest.raises(ValueError, match="Format Table"):
        plan.format_splits(regular)


def test_unpartitioned_format_file(tmp_path):
    schema = {
        "version": 3,
        "id": 0,
        "fields": [{"id": 0, "name": "id", "type": "INT"}],
        "highestFieldId": 0,
        "partitionKeys": [],
        "primaryKeys": [],
        "options": {"type": "format-table", "file.format": "parquet"},
        "timeMillis": 1,
    }
    table = Table.from_resolved_schema(str(tmp_path), json.dumps(schema))
    path = tmp_path / "file.parquet"
    pq.write_table(pa.table({"id": pa.array([42], pa.int32())}), path)
    plan = table.new_read_builder().new_scan().plan()
    [(split, location, size, partition)] = plan.format_splits(table)
    assert (location, size, partition) == (str(path), path.stat().st_size, {})
