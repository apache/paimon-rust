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

from array import array
import json
import pickle

import pyarrow as pa
import pytest

from pypaimon_rust import PaimonCatalog
from pypaimon_rust.datafusion import (
    BucketRouter, DynamicBucketAssigner, DynamicBucketAssignerRouter, PostponeBucketPlanner,
)


def _table(tmp_path, bucket):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    schema = dict(fields=[dict(id=0, name="pt", type="STRING NOT NULL"),
                          dict(id=1, name="id", type="INT NOT NULL")],
                  primaryKeys=["pt", "id"], partitionKeys=["pt"],
                  options={"bucket": str(bucket), "dynamic-bucket.target-row-num": "1"})
    catalog.create_table("db.t", json.dumps(schema))
    return catalog.get_table("db.t")


def _input():
    batch = pa.record_batch([["a", "a", "a"], pa.array([1, 2, 1], type=pa.int32())], names=["pt", "id"])
    return batch, pa.Table.from_batches([batch.slice(0, 1), batch.slice(1)])


def test_input_table_routes_in_order(tmp_path):
    router = BucketRouter(_table(tmp_path, 4).schema())
    batch, table = _input()
    assert pickle.loads(pickle.dumps(router)).route(table).equals(router.route(batch))
    assert len(router.route(table.slice(0, 0))) == 0
    with pytest.raises(ValueError):
        router.route(table.select(["pt"]).slice(0, 0))


def test_dynamic_assignment_preserves_state_across_chunks(tmp_path):
    target = _table(tmp_path, -1)
    router = DynamicBucketAssignerRouter(target.schema(), 1, 1)
    batch, table = _input()
    routing = router.route(table)
    assert routing.equals(pickle.loads(pickle.dumps(router)).route(batch))
    hashes = routing.column(1)
    assigner = DynamicBucketAssigner(target, 1, 1, 0)
    for invalid in [pa.array([0, 1, None], type=pa.int32()), hashes.slice(1),
                    pa.array([0, 1, 2, 3], type=pa.int32())]:
        with pytest.raises(ValueError):
            assigner.assign(table, invalid)
    with pytest.raises(TypeError):
        assigner.assign(table, pa.array([0, 1, 2]))
    # Hash chunks need not coincide with the payload chunks.
    keys = pa.chunked_array([hashes.slice(0, 2), hashes.slice(2)])
    assert assigner.assign(table, keys).to_pylist() == [0, 1, 0]
    assert assigner.assign(table).to_pylist() == [0, 1, 0]


def test_postpone_statistics_aggregate_across_chunks(tmp_path):
    planner = PostponeBucketPlanner(_table(tmp_path, -2).schema())
    batch, table = _input()
    stats = planner.input_statistics(table)
    assert stats.equals(planner.input_statistics(batch))
    assert stats.column(1).to_pylist() == [3]
    assert planner.input_statistics(table.slice(0, 0)).num_rows == 0


def test_builder_planner_preserves_explicit_counts_and_statistics_schema(tmp_path):
    table = _table(tmp_path, -2)
    builder = table.new_postpone_fixed_bucket_write_builder().with_overwrite()
    planner = builder.new_bucket_planner()
    batch, _ = _input()
    partial = planner.input_statistics(batch)
    assert partial.schema == planner.statistics_schema()
    assert planner.current_plan().num_rows == 0
    plan = planner.plan(pa.RecordBatchReader.from_batches(planner.statistics_schema(), [partial]))
    restored = builder.with_bucket_plan(plan).new_bucket_planner()
    assert restored.current_plan().equals(plan)
    assert restored.plan(partial).equals(plan)


def test_plan_streams_partial_statistics_before_inferring_buckets(tmp_path):
    schema = _table(tmp_path, -2).schema()
    planner = PostponeBucketPlanner(schema)
    batch, _ = _input()
    partials = [planner.input_statistics(batch.slice(0, 1)), planner.input_statistics(batch.slice(1))]
    expected = planner.plan(planner.input_statistics(batch))
    assert pickle.loads(pickle.dumps(planner)).current_plan().equals(expected)
    router = BucketRouter(schema).with_bucket_plan(expected)
    assert pickle.loads(pickle.dumps(router)).route(batch).equals(router.route(batch))
    table = pa.Table.from_batches(partials)
    for source in [table, table.to_reader()]:
        assert PostponeBucketPlanner(schema).plan(source).equals(expected)


def test_router_pickle_uses_the_parsed_plan(tmp_path):
    schema = _table(tmp_path, -2).schema()
    counts = array('i', [4])
    values = pa.Array.from_buffers(pa.int32(), 1, [None, pa.py_buffer(counts)])
    plan = pa.record_batch([['a'], values], names=['pt', 'total_buckets'])
    router = BucketRouter(schema).with_bucket_plan(plan)
    counts[0] = 0
    assert plan.column(1)[0].as_py() == 0
    restored = pickle.loads(pickle.dumps(router))
    batch, _ = _input()
    assert restored.route(batch).equals(router.route(batch))


def test_lazy_statistics_can_pickle_worker_planner_during_plan(tmp_path):
    planner = PostponeBucketPlanner(_table(tmp_path, -2).schema())
    batch, _ = _input()
    expected = planner.input_statistics(batch)

    def partials():
        worker = pickle.loads(pickle.dumps(planner))
        yield worker.input_statistics(batch)

    stats = pa.RecordBatchReader.from_batches(expected.schema, partials())
    resolved = planner.plan(stats)
    assert resolved.num_rows == 1
    assert planner.current_plan().equals(resolved)
