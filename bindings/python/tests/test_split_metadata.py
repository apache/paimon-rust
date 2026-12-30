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
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pypaimon_rust import PaimonCatalog, Plan, Split, Table, TableQueryAuthResult
from pypaimon_rust.datafusion import SQLContext


def test_java_split_exposes_query_auth_result():
    fixture = Path(__file__).resolve().parents[3] / "crates/paimon/src/table/goldens/split_v1_query_auth.bin"
    split = Split.deserialize(fixture.read_bytes())
    plan = Plan(split.snapshot_id(), [split])
    assert plan.merged_row_count() is None
    assert plan.row_count_upper_bound() == split.row_count()
    auth = split.auth_result()
    assert isinstance(auth, TableQueryAuthResult)
    assert auth.filter == ["row甲🙂\x00"]
    assert auth.column_masking == {"𐀀": "supplementary", "\ue000": "bmp"}
    with pytest.raises(AttributeError):
        auth.filter = []
    summary = Plan(split.snapshot_id(), [split]).summary()
    assert summary.has_auth
    assert summary.estimated_merged_row_count is None
    auth.column_masking.clear()
    assert split.auth_result().column_masking == auth.column_masking


def _format_table(root, partitions=(), options=None):
    columns = [("id", "INT"), *partitions]
    schema = {
        "version": 3,
        "id": 0,
        "fields": [{"id": i, "name": name, "type": typ} for i, (name, typ) in enumerate(columns)],
        "highestFieldId": len(columns) - 1,
        "partitionKeys": [name for name, _ in partitions],
        "primaryKeys": [],
        "options": {"type": "format-table", "file.format": "parquet", **(options or {})},
        "timeMillis": 1,
    }
    return Table.from_resolved_schema(str(root), json.dumps(schema))


def test_format_plan_has_no_physical_row_bound(tmp_path):
    pq.write_table(pa.table({"id": [1, 2]}), tmp_path / "data.parquet")
    plan = _format_table(tmp_path).new_read_builder().new_scan().plan()
    assert len(plan) == 1
    assert plan.row_count_upper_bound() is None


def test_format_split_keeps_the_planned_partition_and_file(tmp_path):
    table = _format_table(tmp_path, [("pt", "STRING")])
    path = tmp_path / "pt=a%2Fb" / "file.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"id": pa.array([42], pa.int32())}), path)
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    [split] = plan.splits()
    [file] = split.files()
    assert file.path == str(path)
    assert file.file_size == split.total_size() == path.stat().st_size
    assert split.partition() == {"pt": "a/b"}
    restored = pickle.loads(pickle.dumps(split))
    assert restored.partition() == split.partition()
    [batch] = builder.new_read().read([restored])
    assert batch.to_pylist() == [{"id": 42, "pt": "a/b"}]

    wire = split.serialize()
    decoded = Split.deserialize(wire)
    assert decoded.files()[0].path == file.path
    with pytest.raises(ValueError, match="schema"):
        decoded.partition()
    with pytest.raises(ValueError, match="schema"):
        decoded.partition_fields()
    decoded = Split.deserialize(wire, schema=table.schema())
    assert decoded.partition_fields() == restored.partition_fields() == split.partition_fields()
    assert [field["name"] for field in decoded.partition_fields()] == ["pt"]
    assert decoded.partition() == split.partition()
    assert decoded.serialize() == wire


def test_partition_uses_the_scan_options(tmp_path):
    table = _format_table(tmp_path, [("dt", "DATE")], {"format-table.partition-path-only-value": "true"})
    path = tmp_path / "2024-01-01" / "file.parquet"
    path.parent.mkdir()
    pq.write_table(pa.table({"id": pa.array([42], pa.int32())}), path)
    [legacy] = table.new_read_builder().new_scan().plan().splits()
    builder = table.new_read_builder({"partition.legacy-name": "false"})
    [current] = builder.new_scan().plan().splits()
    assert current.partition() == {"dt": "2024-01-01"}
    assert legacy.partition() == {"dt": "19723"}
    assert current.serialize() == legacy.serialize()


def test_unpartitioned_format_file(tmp_path):
    table = _format_table(tmp_path)
    path = tmp_path / "file.parquet"
    pq.write_table(pa.table({"id": pa.array([42], pa.int32())}), path)
    plan = table.new_read_builder().new_scan().plan()
    [split] = plan.splits()
    [file] = split.files()
    assert (file.path, file.file_size) == (str(path), path.stat().st_size)
    assert split.partition() == {}
    assert split.partition_fields() == []
    assert Split.deserialize(split.serialize()).partition() == {}


def test_regular_split_keeps_all_files_in_one_partition(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (id INT, dt STRING, hr INT) PARTITIONED BY (dt, hr) "
            "WITH ('write-only'='true')")
    ctx.sql("INSERT INTO paimon.db.t VALUES (1, 'a/b', 7)")
    ctx.sql("INSERT INTO paimon.db.t VALUES (2, 'a/b', 7)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    [split] = plan.splits()
    paths = list(Path(table.location()).rglob("*.parquet"))
    assert split.snapshot_id() == plan.snapshot_id()
    assert split.row_ranges() is split.scores() is split.auth_result() is None
    assert [(f.file_size, f.row_count, f.schema_id) for f in split.data_files()] == [
        (f.file_size, f.row_count, f.schema_id) for f in split.files()]
    assert split.partition_bytes() == Split.deserialize(split.serialize()).partition_bytes()
    assert len(paths) == len(split.files()) == 2
    assert {file.path: file.file_size for file in split.files()} == {
        str(path): path.stat().st_size for path in paths
    }
    assert split.total_size() == sum(path.stat().st_size for path in paths)
    assert split.estimated_size() == split.total_size() == plan.stats().planned_data_file_bytes
    assert list(split.partition().items()) == [("dt", "a/b"), ("hr", "7")]
    [restored] = Plan(plan.snapshot_id(), [pickle.loads(pickle.dumps(split))]).splits()
    assert restored.partition() == split.partition()
    assert [f.path for f in restored.files()] == [f.path for f in split.files()]
    rows = pa.Table.from_batches(builder.new_read().read([restored])).to_pylist()
    assert sorted(row["id"] for row in rows) == [1, 2]

    for other in (
        pickle.loads(pickle.dumps(plan)),
        builder.new_scan().plan_all(),
        builder.new_stream_scan().plan(),
        builder.new_incremental_scan(0, 2).plan(),
    ):
        assert other.splits()
        assert all(s.partition() == split.partition() for s in other.splits())
        for part in other.splits():
            for file in part.data_files():
                assert file.physical_columns == ["id", "dt", "hr"]
                assert [field["name"] for field in file.value_stats.fields] == ["id", "dt", "hr"]


def test_java_split_restores_partition_and_trimmed_key_fields(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (pt INT, id BIGINT, v STRING, PRIMARY KEY (pt, id)) "
            "PARTITIONED BY (pt) WITH ('bucket'='1')")
    ctx.sql("INSERT INTO paimon.db.t VALUES (2, 7, 'x'), (2, 9, 'y')")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    split, = table.new_read_builder().new_scan().plan().splits()
    wire = split.serialize()
    raw, = Split.deserialize(wire).data_files()
    assert raw.key_stats.fields is None
    restored = Split.deserialize(wire, schema=table.schema())
    for current in (split, restored, pickle.loads(pickle.dumps(restored))):
        assert current.serialize() == wire
        assert current.partition() == {"pt": "2"}
        pt, = current.partition_fields()
        assert (pt["name"], pt["type"]) == ("pt", "INT NOT NULL")
        file, = current.data_files()
        key, = file.key_stats.fields
        assert (key["name"], key["type"]) == ("id", "BIGINT NOT NULL")
        assert file.physical_columns == ["pt", "id", "v"]
        assert (file.min_key, file.max_key) == (raw.min_key, raw.max_key)
    ctx.sql("ALTER TABLE paimon.db.t ADD COLUMN extra INT")
    later = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    old, = Split.deserialize(wire, schema=later.schema()).data_files()
    assert old.key_stats.fields == file.key_stats.fields
    assert old.physical_columns is None
    assert old.value_stats.fields is None


def test_plan_captures_each_files_schema_before_worker_handoff(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("CREATE TABLE paimon.db.t (id INT) WITH ('write-only'='true')")
    ctx.sql("INSERT INTO paimon.db.t VALUES (1)")
    ctx.sql("ALTER TABLE paimon.db.t ADD COLUMN v INT")
    ctx.sql("INSERT INTO paimon.db.t VALUES (2, 20)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")
    scan = table.new_read_builder().new_scan()
    plan = scan.plan()
    file_plan = scan.plan_files()
    # A worker inspecting the plan has no access to the table's schema directory.
    (Path(table.location()) / "schema").rename(tmp_path / "saved-schema")
    restored = pickle.loads(pickle.dumps(plan))
    splits = [pickle.loads(pickle.dumps(s)) for s in plan.splits()]
    for split in splits:
        wire = split.serialize()
        decoded = Split.deserialize(wire)
        assert decoded.serialize() == wire
        assert [(f.write_cols, f.value_stats_cols) for f in decoded.data_files()] == [
            (f.write_cols, f.value_stats_cols) for f in split.data_files()
        ]
    for files in (
        [entry.file for entry in file_plan.files()],
        [file for split in restored.splits() for file in split.data_files()],
        [file for split in splits for file in split.data_files()],
    ):
        assert {file.schema_id: file.physical_columns for file in files} == {0: ["id"], 1: ["id", "v"]}
        for file in files:
            assert file.write_cols is None
            assert [field["name"] for field in file.value_stats.fields] == file.physical_columns


def test_primary_key_search_keeps_the_data_split_partition(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.db")
    ctx.sql("""CREATE TABLE paimon.db.t (
        id INT, embedding VECTOR<FLOAT, 2>, body STRING, pt STRING, PRIMARY KEY (pt, id)
    ) PARTITIONED BY (pt) WITH (
        'bucket'='1', 'deletion-vectors.enabled'='true', 'pk-full-text.index.columns'='body',
        'pk-vector.index.columns'='embedding', 'fields.embedding.pk-vector.index.type'='ivf-flat'
    )""")
    ctx.sql("""INSERT INTO paimon.db.t VALUES
        (1, CAST([1, 2] AS VECTOR<FLOAT, 2>), 'text', 'a'),
        (2, CAST([2, 3] AS VECTOR<FLOAT, 2>), 'text', 'b')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("db.t")

    def text():
        return table.new_full_text_search_builder().with_query("body", '{"match":{"query":"text"}}').with_limit(5)

    def partitions(scan):
        plan = pickle.loads(pickle.dumps(scan.scan()))
        splits = [source.data_split() for source in plan.splits()]
        for split in splits:
            assert [field["name"] for field in split.partition_fields()] == ["pt"]
            for file in split.data_files():
                assert [field["name"] for field in file.key_stats.fields] == ["id"]
        return sorted(split.partition()["pt"] for split in splits)

    vector = (table.new_vector_search_builder().with_vector_column("embedding")
              .with_query_vector([1, 2]).with_limit(5))
    assert partitions(vector.new_vector_search_scan()) == ["a", "b"]
    assert partitions(text().new_full_text_scan()) == ["a", "b"]
    for result in (vector.execute(), text().execute()):
        selected = pickle.loads(pickle.dumps(result)).data_splits()
        assert selected
        for split in selected:
            assert split.scores()
            assert Split.deserialize(split.serialize()).scores() == split.scores()
            unscored = Split.deserialize(split.serialize(include_scores=False))
            assert unscored.scores() is None
            assert unscored.row_ranges() == split.row_ranges()
            assert [field["name"] for field in split.partition_fields()] == ["pt"]
            assert [field["name"] for field in split.data_files()[0].key_stats.fields] == ["id"]

    pt = {"method": "equal", "field": "pt", "literals": ["a"]}
    folded = {"method": "notIn", "field": "id", "literals": [1, None]}
    for predicate in (
        {"method": "equal", "field": "id", "literals": [1]},
        folded,
        {"method": "or", "children": [pt, folded]},
    ):
        with pytest.raises(NotImplementedError, match="non-partition"):
            text().with_filter(predicate)

    true, false = {"method": "alwaysTrue"}, {"method": "alwaysFalse"}
    for predicate, expected in (
        (pt, ["a"]), (true, ["a", "b"]), (false, []),
        ({"method": "and", "children": [pt, false]}, []),
        ({"method": "or", "children": [pt, true]}, ["a", "b"]),
        ({"method": "and", "children": [pt, true]}, ["a"]),
        ({"method": "or", "children": [pt, false]}, ["a"]),
    ):
        assert partitions(text().with_filter(predicate).new_full_text_scan()) == expected
    assert not partitions(text().with_partition_filter(false).new_full_text_scan())
