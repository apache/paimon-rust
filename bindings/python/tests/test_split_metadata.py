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

from pypaimon_rust import PaimonCatalog, Plan, RowIdReadIndex, Split, Table, TableQueryAuthResult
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
    assert not RowIdReadIndex(plan).supports_lookup()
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
    assert plan.partition_values() is None


def test_partition_batch_preserves_typed_values_and_plan_order(tmp_path):
    table = _format_table(tmp_path, [("day", "DATE"), ("pt", "STRING")])
    assert table.new_read_builder().new_scan().plan().partition_values() is None
    for day, pt in [("2024-01-01", "a%2Fb"), ("2024-01-02", "__DEFAULT_PARTITION__")]:
        path = tmp_path / f"day={day}" / f"pt={pt}" / "data.parquet"
        path.parent.mkdir(parents=True)
        pq.write_table(pa.table({"id": pa.array([1], pa.int32())}), path)
    splits = sorted(table.new_read_builder().new_scan().plan().splits(), key=lambda s: s.partition()["day"])
    plan = pickle.loads(pickle.dumps(Plan(None, [splits[1], splits[1], splits[0]])))
    batch = plan.partition_values()
    assert batch.column_names == ["day", "pt"]
    assert batch.column(0).type == pa.date32()
    assert batch.column(0).cast(pa.int32()).to_pylist() == [19724, 19724, 19723]
    assert batch.column(1).to_pylist() == [None, None, "a/b"]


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


def test_table_is_the_only_split_selection_entry_point():
    import pypaimon_rust

    assert hasattr(Table, "select_split")
    assert not hasattr(pypaimon_rust, "SplitSelection")
    assert not hasattr(Split, "with_selection")
    assert not hasattr(pypaimon_rust.TableRead, "_select_split")


def test_captured_ranges_are_clipped_to_each_split_before_counting(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT)
               WITH ('row-tracking.enabled'='true', 'source.split.target-size'='1 b')""")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1), (2), (3)")
    ctx.sql("INSERT INTO paimon.default.t VALUES (4), (5), (6)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    builder = table.new_read_builder()
    plan = builder.new_scan().plan()
    reader = builder.new_read()
    splits = sorted(plan.splits(), key=lambda s: s.data_files()[0].first_row_id)
    assert len(splits) == 2
    selected = [table.select_split(s, row_ranges=[(-1, 5)]) for s in splits]
    assert all(isinstance(s, Split) for s in selected)
    assert [s.merged_row_count() for s in selected] == [3, 3]
    selected = pickle.loads(pickle.dumps(selected))
    assert RowIdReadIndex(selected).position_count() == 6
    narrowed = table.select_split(selected[1], row_ranges=[(2, 4)])
    assert narrowed.row_ranges() == [(3, 4)]
    assert RowIdReadIndex([narrowed]).row_ids_at([1, 0]).to_pylist() == [4, 3]
    assert Split.deserialize(narrowed.serialize()).row_ranges() == [(3, 4)]
    assert all(s.row_ranges() is None for s in splits)
    assert [s.row_ranges() for s in selected] == [[(0, 2)], [(3, 5)]]
    assert Plan(plan.snapshot_id(), selected).merged_row_count() == 6
    assert sum(batch.num_rows for batch in reader.read(selected)) == 6
    empty = table.select_split(splits[1], row_ranges=[(0, 2)])
    assert empty.merged_row_count() == 0 and reader.read([empty]) == []
    name = splits[1].data_files()[0].file_name
    first = table.select_split(splits[1], file_slices={name: (0, 2)}, row_ranges=[(2, 3)])
    assert first.row_ranges() == [(3, 3)]
    assert pa.Table.from_batches(reader.read([first]))["id"].to_pylist() == [4]


def test_format_table_rejects_captured_selection(tmp_path):
    pq.write_table(pa.table({"id": pa.array([1, 2, 3], pa.int32())}), tmp_path / "data.parquet")
    table = _format_table(tmp_path)
    builder = table.new_read_builder()
    [split] = builder.new_scan().plan().splits()
    with pytest.raises(NotImplementedError, match="format"):
        table.select_split(split, row_ranges=[(0, 0)])


def test_merge_read_rejects_split_positions_across_primary_key_runs(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT PRIMARY KEY, v INT)
               WITH ('bucket'='1', 'write-only'='true')""")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1, 10), (2, 20), (3, 30)")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1, 11), (3, 31), (4, 40)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    builder = table.new_read_builder()
    [split] = builder.new_scan().plan().splits()
    first, second = split.data_files()
    assert not split.raw_convertible()
    reader = builder.new_read()
    assert table.select_split(split, file_slices={}).row_ranges() is None
    for selected, skipped in [(first, second), (second, first)]:
        slices = {selected.file_name: (1, 2), skipped.file_name: (0, 0)}
        with pytest.raises(NotImplementedError, match="primary-key merge"):
            reader.read([table.select_split(split, file_slices=slices)])
    with pytest.raises(NotImplementedError, match="primary-key merge"):
        reader.read([table.select_split(split, row_ranges=[(1, 1)])])
    rows = pa.Table.from_batches(builder.new_read().read([split]))
    assert sorted(zip(rows["id"].to_pylist(), rows["v"].to_pylist())) == [(1, 11), (2, 20), (3, 31), (4, 40)]


def test_single_file_merge_clips_signed_ranges_before_reading_row_format(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("""CREATE TABLE paimon.default.t (id INT PRIMARY KEY, v INT)
               WITH ('bucket'='1', 'file.format'='row', 'merge-engine'='partial-update')""")
    ctx.sql("INSERT INTO paimon.default.t VALUES (1, 10), (2, 20), (3, 30)")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("default.t")
    builder = table.new_read_builder()
    [split] = builder.new_scan().plan().splits()
    assert not split.raw_convertible()
    selected = table.select_split(split, row_ranges=[(-1, 1)])
    assert selected.row_ranges() == [(0, 1)]
    rows = pa.Table.from_batches(builder.new_read().read([selected]))
    assert rows["id"].to_pylist() == [1, 2]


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
    stats = plan.stats()
    counters = stats.to_dict()
    assert counters == {name: getattr(stats, name) for name in dir(stats)
                        if not name.startswith("_") and name != "to_dict"}
    assert counters["limit"] is None
    assert counters["limit_early_stopped"] is False
    assert split.estimated_size() == split.total_size() == counters["planned_data_file_bytes"]
    counters.clear()
    assert stats.to_dict()["planned_data_file_bytes"] == split.total_size()
    assert list(split.partition().items()) == [("dt", "a/b"), ("hr", "7")]
    first, second = split.data_files()
    reader = builder.new_read()
    assert not hasattr(split, "select_row_ranges") and not hasattr(split, "select_file_slices")
    selection = table.select_split(split, file_slices={first.file_name: (-1, -1)})
    assert sum(batch.num_rows for batch in reader.read_arrow([selection])) == 1
    assert selection.row_ranges() == [(1, 1)]
    assert table.select_split(selection, row_ranges=[(0, 0)]).row_ranges() == []
    assert table.select_split(selection, row_ranges=[(1, 3), (0, 2)]).row_ranges() == [(1, 1)]
    assert table.select_split(selection, row_ranges=[(-1, 1)]).row_ranges() == [(1, 1)]
    with pytest.raises(ValueError, match="exceeds end"):
        table.select_split(selection, row_ranges=[(1, 0)])
    assert table.select_split(selection).row_ranges() == [(1, 1)]
    empty = table.select_split(selection, row_ranges=[])
    assert empty.row_ranges() == [] and empty.merged_row_count() == 0
    assert table.select_split(empty, row_ranges=[(0, 1)]).row_ranges() == []
    assert selection.snapshot_id() == split.snapshot_id()
    assert selection.partition() == split.partition()
    assert split.row_ranges() is None
    assert table.select_split(split, file_slices={second.file_name: (-1, 9)}).row_ranges() == [(0, 1)]
    clipped = table.select_split(split, row_ranges=[(-1, 9)])
    assert clipped.merged_row_count() == 2
    assert table.select_split(split, row_ranges=[(3, 4)]).merged_row_count() == 0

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
            assert not RowIdReadIndex([split]).supports_lookup()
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
        hybrid = table.new_hybrid_search_builder().with_limit(2)
        with pytest.raises(NotImplementedError, match="non-partition"):
            hybrid.with_filter(predicate).add_full_text_route("body", "text", 2)
        hybrid = table.new_hybrid_search_builder().add_full_text_route("body", "text", 2)
        with pytest.raises(NotImplementedError, match="non-partition"):
            hybrid.with_filter(predicate)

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
