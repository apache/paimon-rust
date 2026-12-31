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
import tempfile
from datetime import datetime, timezone

import pyarrow as pa
import pytest

from pypaimon_rust import CommitMessage, PaimonCatalog
from pypaimon_rust.datafusion import SQLContext

# The table created by _make_empty_table is (id INT, name STRING). Paimon INT maps
# to Arrow int32, so batches must use int32 for id — pyarrow infers Python ints as
# int64, which write_arrow now (correctly, matching pypaimon) rejects as a type
# mismatch. Build batches against this explicit schema to match the table.
_TABLE_SCHEMA = pa.schema([("id", pa.int32()), ("name", pa.string())])


def _batch(ids, names):
    return pa.record_batch([ids, names], schema=_TABLE_SCHEMA)


def _make_empty_table(warehouse):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": warehouse})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, name STRING)")
    return ctx


def _get_table(warehouse):
    return PaimonCatalog({"warehouse": warehouse}).get_table("wdb.t")


@pytest.mark.parametrize("streaming", [False, True])
def test_primary_key_write_type_accepts_all_columns(tmp_path, streaming):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, name STRING, PRIMARY KEY (id) NOT ENFORCED) "
            "WITH ('bucket' = '1')")
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        for columns in (["id", "name"], ["name", "id"]):
            assert writer.with_write_type(columns) is writer
        with pytest.raises(ValueError, match="sparse-update"):
            writer.with_write_type(["id"])
        with pytest.raises(ValueError, match="Duplicate"):
            writer.with_write_type(["id", "id"])
        writer.write_arrow(_batch([7], ["seven"]))
        writer.write_arrow(_batch([8], ["eight"]).select(["name", "id"]))
        messages = writer.prepare_commit(True, 1) if streaming else writer.prepare_commit()
        assert messages
    finally:
        writer.close()


def test_implicit_value_fields_include_sparse_update_metadata(tmp_path):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    schema = dict(fields=[dict(id=0, name="id", type="INT NOT NULL"), dict(id=1, name="v", type="INT")],
                  primaryKeys=["id"], partitionKeys=[], options={"bucket": "1", "merge-engine": "sparse-update"})
    catalog.create_table("db.t", json.dumps(schema))
    table = catalog.get_table("db.t")
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow(pa.record_batch([[1], [5]], schema=pa.schema([("id", pa.int32()), ("v", pa.int32())])))
        builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    entry, = table.read_snapshot_entries(table.latest_snapshot())
    split, = table.new_read_builder().new_scan().plan().splits()
    file, = split.data_files()
    for resolved in [entry.file, file]:
        assert resolved.physical_columns == ["id", "v", "_SPARSE_UPDATE"]
        assert resolved.write_cols is None
        assert [field["name"] for field in resolved.key_stats.fields] == ["id"]
    assert file.value_stats_cols == entry.file.value_stats_cols
    assert [field.name() for field in table.schema().fields()] == ["id", "v"]


def test_builder_identity_and_commit_file_summary(tmp_path):
    _make_empty_table(str(tmp_path))
    table = _get_table(str(tmp_path)).copy({"commit.user-prefix": "worker"})
    builder = table.new_batch_write_builder()
    stream = table.new_stream_write_builder()
    assert builder.commit_user().startswith("worker_")
    assert stream.commit_user().startswith("worker_")
    assert builder.commit_user() != stream.commit_user()
    assert builder.with_commit_user("app").commit_user() == "app"
    writer = builder.new_write()
    writer.write_arrow(_batch([1, 2], ["a", "b"]))
    message, = writer.prepare_commit()
    with pytest.raises(RuntimeError, match="one-time committing"):
        writer.prepare_commit()
    assert message.new_files_row_count() == 2
    assert message.added_index_count() == message.deleted_index_count() == 0


def test_writer_schema_tracks_projection_and_delete_fields(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, seq BIGINT, op STRING, PRIMARY KEY (id)) "
            "WITH ('bucket' = '2', 'sequence.field' = 'seq', 'rowkind.field' = 'op')")
    table = _get_table(str(tmp_path))
    for ignored in (False, True):
        target = table.copy({"ignore-delete": "true"}) if ignored else table
        for builder in (target.new_batch_write_builder(), target.new_stream_write_builder()):
            writer = builder.new_write()
            try:
                schema = writer.input_schema()
                assert schema.names == ["id", "seq", "op"]
                assert schema.field("id").nullable == ignored
                assert schema.field("op").nullable
            finally:
                writer.close()


@pytest.mark.parametrize("overwrite, expected", [(None, "old"), ("false", "old"), ("true", "new")])
def test_merge_map_keytime_after_rename(tmp_path, overwrite, expected):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    value = dict(type="ROW", fields=[dict(id=2, name="ts", type="STRING"), dict(id=3, name="v", type="STRING")])
    mapping = dict(type="MAP", key="STRING NOT NULL", value=value)
    options = {"bucket": "1", "merge-engine": "aggregation", "fields.m.ts-field": "ts",
               "fields.m.aggregate-function": "merge_map_with_keytime"}
    if overwrite is not None:
        options["fields.m.overwrite-on-equal-ts"] = overwrite
    schema = dict(fields=[dict(id=0, name="id", type="INT NOT NULL"), dict(id=1, name="m", type=mapping)],
                  primaryKeys=["id"], partitionKeys=[], options=options)
    catalog.create_table("db.t", json.dumps(schema))
    catalog.alter_table("db.t", json.dumps([dict(action="renameColumn", fieldNames=["m"], newName="attrs")]))
    table = catalog.get_table("db.t")
    renamed = json.loads(table.schema_json())["options"]
    assert renamed["fields.attrs.ts-field"] == "ts"
    assert renamed.get("fields.attrs.overwrite-on-equal-ts") == overwrite
    assert not any(key.startswith("fields.m.") for key in renamed)

    arrow_type = pa.map_(pa.string(), pa.struct([("ts", pa.string()), ("v", pa.string())]))
    for payload in ["old", "new"]:
        builder = table.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            entry = [("key", {"ts": "10", "v": payload})]
            writer.write_arrow(pa.record_batch({"id": pa.array([1], pa.int32()), "attrs": pa.array([entry], arrow_type)}))
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()
    read = table.new_read_builder()
    result = pa.Table.from_batches(read.new_read().read(read.new_scan().plan().splits()))
    assert result["attrs"].to_pylist() == [[("key", {"ts": "10", "v": expected})]]


@pytest.mark.parametrize("stream", [False, True])
def test_internal_row_uses_ordered_fields_and_writer_projection(tmp_path, stream):
    from types import SimpleNamespace

    ctx = _make_empty_table(str(tmp_path))
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer = builder.new_write().with_write_type(["id", "name"])
    fields = [SimpleNamespace(name=name) for name in ["name", "unused", "id"]]
    row = SimpleNamespace(fields=fields, get_field=lambda i: {0: "a", 2: 1}[i],
                          get_row_kind=lambda: SimpleNamespace(value=0))
    writer.write_row(row)
    row.fields = [fields[0], fields[0]]
    with pytest.raises(ValueError, match="duplicate row field"):
        writer.write_row(row)
    if stream:
        builder.new_commit().commit(7, writer.prepare_commit(True, 7))
    else:
        builder.new_commit().commit(writer.prepare_commit())
    assert pa.Table.from_batches(ctx.sql("SELECT id, name FROM paimon.wdb.t")).to_pylist() == [
        {"id": 1, "name": "a"}]


def test_write_commit_read_roundtrip():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = _make_empty_table(warehouse)
        table = _get_table(warehouse)
        batch = _batch([1, 2, 3], ["a", "b", "c"])
        wb = table.new_batch_write_builder()
        write = wb.new_write()
        write.write_arrow(batch)
        messages = write.prepare_commit()
        assert len(messages) >= 1                # cover API shape in the first test
        assert CommitMessage._non_empty_mask(messages) == [True] * len(messages)
        wb.new_commit().commit(messages)   # same wb → shared commit_user
        batches = ctx.sql("SELECT id, name FROM paimon.wdb.t")
        assert batches[0].schema.field("name").type == pa.string()
        result = pa.Table.from_batches(batches).sort_by("id").to_pydict()
        assert result == {"id": [1, 2, 3], "name": ["a", "b", "c"]}


@pytest.mark.parametrize("vectors", [[[1.0, 2.0]], [[1.0, 2.0]] * 3, [None] * 3, [[1.0, 2.0], None, [3.0, 4.0]]])
def test_vortex_vector_roundtrip(tmp_path, vectors):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, embedding VECTOR<FLOAT, 2>) "
            "WITH ('bucket'='-1', 'data-evolution.enabled'='true', "
            "'row-tracking.enabled'='true', 'vector.file.format'='vortex')")
    builder = _get_table(str(tmp_path)).new_batch_write_builder()
    write = builder.new_write()
    commit = builder.new_commit()
    try:
        batch = pa.record_batch(
            [list(range(len(vectors) + 1)), [[0.0, 0.0]] + vectors],
            schema=pa.schema([("id", pa.int32()), ("embedding", pa.list_(pa.float32(), 2))])).slice(1)
        write.write_arrow(batch)
        commit.commit(write.prepare_commit())
    finally:
        write.close()
        commit.close()
    assert list(tmp_path.rglob("*.vector.vortex"))
    result = pa.Table.from_batches(ctx.sql("SELECT id, embedding FROM paimon.wdb.t ORDER BY id"))
    assert result.to_pydict() == batch.to_pydict()


def test_vortex_vector_rejects_unknown_write_edition(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, embedding VECTOR<FLOAT, 2>) "
            "WITH ('bucket'='-1', 'data-evolution.enabled'='true', "
            "'row-tracking.enabled'='true', 'vector.file.format'='vortex', "
            "'vortex.write.edition'='core1999.01.0')")
    write = _get_table(str(tmp_path)).new_batch_write_builder().new_write()
    try:
        with pytest.raises(ValueError, match="Unknown Vortex edition: core1999.01.0"):
            write.write_arrow(pa.record_batch(
                [[1], [[1.0, 2.0]]],
                schema=pa.schema([("id", pa.int32()), ("embedding", pa.list_(pa.float32(), 2))])))
            write.prepare_commit()
    finally:
        write.close()


def test_vortex_compact_encodings(tmp_path):
    # Same input as Java VortexWriteEditionTest.testCompactEncodings.
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    batch = _batch(list(range(10000)), [f"value-{i}" for i in range(10000)])
    sizes = []
    for name, option in [("normal", ""), ("compact", ", 'vortex.compact-encodings'='true'")]:
        ctx.sql(f"CREATE TABLE paimon.wdb.{name} (id INT, name STRING) WITH ('file.format'='vortex'{option})")
        builder = catalog.get_table(f"wdb.{name}").new_batch_write_builder()
        write, commit = builder.new_write(), builder.new_commit()
        try:
            write.write_arrow(batch)
            commit.commit(write.prepare_commit())
        finally:
            write.close()
            commit.close()
        files = (tmp_path / "wdb.db" / name).rglob("*.vortex")
        sizes.append(sum(f.stat().st_size for f in files))
        result = pa.Table.from_batches(ctx.sql(f"SELECT * FROM paimon.wdb.{name} ORDER BY id"))
        assert result.to_pydict() == batch.to_pydict()
    assert 0 < sizes[1] < sizes[0]


@pytest.mark.parametrize("direction", [None, "ascending", "descending", "DeScEnDiNg"])
@pytest.mark.parametrize("separate_commits", [False, True])
@pytest.mark.parametrize("reverse_input", [False, True])
def test_partial_update_sequence_group_sort_order(
        tmp_path, direction, separate_commits, reverse_input):
    # apache/paimon#10546: retain the latest status and the earliest channel.
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    sort_option = ("" if direction is None else
                   f", 'fields.first_event_time.sequence-group.sort-order' = '{direction}'")
    ctx.sql(
        "CREATE TABLE paimon.wdb.t (user_id BIGINT, status STRING, "
        "status_version BIGINT, channel STRING, first_event_time BIGINT, "
        "PRIMARY KEY (user_id)) WITH ("
        "'bucket' = '1', 'merge-engine' = 'partial-update', "
        "'fields.status_version.sequence-group' = 'status', "
        "'fields.first_event_time.sequence-group' = 'channel'" + sort_option + ")")
    schema = pa.schema([
        ("user_id", pa.int64()), ("status", pa.string()),
        ("status_version", pa.int64()), ("channel", pa.string()),
        ("first_event_time", pa.int64())])
    rows = [dict(zip(schema.names, row)) for row in [
        (1, "active", 200, "organic", 100),
        (1, "registered", 100, "referral", 50)]]
    if reverse_input:
        rows.reverse()
    table = _get_table(str(tmp_path))
    for group in ([[row] for row in rows] if separate_commits else [rows]):
        builder = table.new_batch_write_builder()
        writer = builder.new_write()
        try:
            writer.write_arrow(pa.RecordBatch.from_pylist(group, schema=schema))
            builder.new_commit().commit(writer.prepare_commit())
        finally:
            writer.close()

    descending = direction is not None and direction.lower() == "descending"
    channel, event_time = ("referral", 50) if descending else ("organic", 100)
    expected = [dict(zip(schema.names, (1, "active", 200, channel, event_time)))]
    assert pa.Table.from_batches(ctx.sql("SELECT * FROM paimon.wdb.t")).to_pylist() == expected
    # Both the native read builder and SQL projection must retain ordering dependencies.
    read_builder = _get_table(str(tmp_path)).new_read_builder()
    read_builder.with_projection(["channel"])
    batches = read_builder.new_read().read(read_builder.new_scan().plan().splits())
    assert pa.Table.from_batches(batches).to_pylist() == [{"channel": channel}]
    assert pa.Table.from_batches(ctx.sql(
        "SELECT channel FROM paimon.wdb.t")).to_pylist() == [{"channel": channel}]
    ctx.sql("ALTER TABLE paimon.wdb.t RENAME COLUMN first_event_time TO event_time")
    assert pa.Table.from_batches(ctx.sql(
        "SELECT channel, event_time FROM paimon.wdb.t")).to_pylist() == [
            {"channel": channel, "event_time": event_time}]


@pytest.mark.parametrize("streaming", [False, True])
def test_orc_partial_write_omits_unsupported_column(tmp_path, streaming):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, amount DECIMAL(10, 2)) WITH ('file.format'='orc')")
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write().with_write_type(["id"])
    writer.write_arrow(pa.record_batch([pa.array([42], type=pa.int32())], names=["id"]))
    messages = writer.prepare_commit(True, 7) if streaming else writer.prepare_commit()
    commit = builder.new_commit()
    commit.commit(7, messages) if streaming else commit.commit(messages)
    writer.close()
    assert pa.Table.from_batches(ctx.sql("SELECT * FROM paimon.wdb.t")).to_pylist() == [
        {"id": 42, "amount": None}]


@pytest.mark.parametrize("streaming", [False, True])
def test_partial_write_type_roundtrip_and_lifecycle(tmp_path, streaming):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, name STRING, pt STRING) PARTITIONED BY (pt)")
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    assert writer.with_write_type(["id"]) is writer
    assert writer.input_schema().names == ["id", "pt"]
    assert writer.with_write_type(["id", "pt"]) is writer
    empty = pa.record_batch(
        [pa.array([], type=pa.int32()), pa.array([], type=pa.string())], names=["id", "pt"])
    writer.write_arrow(empty)
    assert writer.with_write_type(["name", "pt"]) is writer
    assert writer.input_schema().names == ["name", "pt"]
    assert writer.with_write_type(["id", "pt"]) is writer
    for columns in [[], ["missing"], ["id", "id"]]:
        with pytest.raises(ValueError):
            writer.with_write_type(columns)
    schema = pa.schema([("id", pa.int32()), ("name", pa.string()), ("pt", pa.string())])
    writer.write_arrow(pa.record_batch([[1, 2], ["ignored", "ignored"], ["old", "old"]], schema=schema))
    assert writer.with_write_type(["id", "pt"]) is writer
    for columns in [["name", "pt"], ["pt", "id"]]:
        with pytest.raises(RuntimeError, match="before any write"):
            writer.with_write_type(columns)
    writer.write_arrow(pa.record_batch(
        [pa.array([3, 4], type=pa.int32()), pa.array(["old", "new"])], names=["id", "pt"]))
    messages = writer.prepare_commit(True, 7) if streaming else writer.prepare_commit()
    commit = builder.new_commit()
    commit.commit(7, messages) if streaming else commit.commit(messages)
    if streaming:
        assert writer.prepare_commit(True, 8) == []
    assert writer.with_write_type(["id", "pt"]) is writer
    with pytest.raises(RuntimeError, match="before any write"):
        writer.with_write_type(["name", "pt"])
    writer.close()
    with pytest.raises(RuntimeError, match="closed"):
        writer.with_write_type(["id"])
    assert pa.Table.from_batches(ctx.sql("SELECT id, name, pt FROM paimon.wdb.t ORDER BY pt, id")).to_pydict() == {
        "id": [4, 1, 2, 3], "name": [None] * 4, "pt": ["new", "old", "old", "old"]}


@pytest.mark.parametrize("streaming", [False, True])
def test_ignored_rows_do_not_lock_write_type(tmp_path, streaming):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, name STRING, op STRING) "
            "WITH ('rowkind.field' = 'op', 'ignore-delete' = 'true')")
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    schema = pa.schema([("id", pa.int32()), ("name", pa.string()), ("op", pa.string())])
    try:
        writer.with_write_type(["id"])
        assert writer.input_schema().names == ["id", "op"]
        with pytest.raises(ValueError, match="Row kind cannot be null"):
            writer.write_row({"id": object(), "op": None})
        writer.write_row({"id": object(), "op": "-D"})
        with pytest.raises(ValueError, match="Append only writer"):
            writer.write_row({"id": object(), "op": "+I"}, kind=3)
        writer.write_arrow(pa.record_batch([[1], ["ignored"], ["-D"]], schema=schema))
        assert writer.with_write_type(["name"]) is writer
        assert writer.input_schema().names == ["name", "op"]
        writer.write_row({"id": object(), "name": "accepted", "op": "+I"})
        assert writer.with_write_type(["name"]) is writer
        with pytest.raises(RuntimeError, match="before any write"):
            writer.with_write_type(["id", "op"])
        messages = writer.prepare_commit(True, 1) if streaming else writer.prepare_commit()
        commit = builder.new_commit()
        commit.commit(1, messages) if streaming else commit.commit(messages)
    finally:
        writer.close()
    assert pa.Table.from_batches(ctx.sql("SELECT id, name FROM paimon.wdb.t")).to_pydict() == {
        "id": [None], "name": ["accepted"]}


def test_write_row_retains_primary_key_header_and_checks_nulls_before_filtering(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, name STRING, PRIMARY KEY (id)) "
            "WITH ('bucket' = '1', 'ignore-update-before' = 'true')")
    builder = _get_table(str(tmp_path)).new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        with pytest.raises(ValueError, match=r"non-null column\(id\)"):
            writer.write_row({"id": None, "name": object()}, kind=1)
        writer.write_row({"id": 1, "name": "removed"})
        writer.write_row({"id": 1, "name": None}, kind=3)
        writer.write_row({"id": 2, "name": "kept"}, kind=2)
        writer.write_row({"id": 2, "name": object()}, kind=1)
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    assert pa.Table.from_batches(ctx.sql("SELECT id, name FROM paimon.wdb.t")).to_pydict() == {
        "id": [2], "name": ["kept"]}


@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize("dynamic", [False, True])
def test_precomputed_bucket_api_roundtrip_and_closed_writer(tmp_path, streaming, dynamic):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    bucket = -1 if dynamic else 4
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, name STRING, PRIMARY KEY (id)) "
            "WITH ('bucket' = '{}')".format(bucket))
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    if dynamic:
        assert builder.with_restore_snapshot(0) is builder
    else:
        with pytest.raises(ValueError, match="HASH_DYNAMIC"):
            builder.with_restore_snapshot(0)
    writer = builder.new_write()
    try:
        data = pa.Table.from_batches([_batch([1], ["old"]), _batch([1, 2], ["new", "other"])])
        writer.write_arrow(data, bucket=3)
        with pytest.raises(ValueError, match="Bucket id"):
            writer.write_arrow(_batch([3], ["wrong"]), bucket=-1)
        messages = writer.prepare_commit(True, 1) if streaming else writer.prepare_commit()
        commit = builder.new_commit()
        commit.commit(1, messages) if streaming else commit.commit(messages)
        assert len(messages) == 1
    finally:
        writer.close()
    with pytest.raises(RuntimeError, match="closed"):
        writer.write_arrow(_batch([4], ["closed"]), bucket=3)
    assert pa.Table.from_batches(ctx.sql("SELECT id, name FROM paimon.wdb.t ORDER BY id")).to_pydict() == {
        "id": [1, 2], "name": ["new", "other"]}



@pytest.mark.parametrize("primary_key", [False, True])
def test_custom_data_file_prefix_matches_table_option(tmp_path, primary_key):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    key = ", PRIMARY KEY (id)" if primary_key else ""
    bucket = ", 'bucket' = '1', 'compaction.force-up-level-0' = 'true'" if primary_key else ""
    ctx.sql(
        "CREATE TABLE paimon.wdb.t (id INT, name STRING{}) "
        "WITH ('data-file.prefix' = 'custom-'{})".format(key, bucket)
    )
    table = _get_table(str(tmp_path))
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    writer.write_arrow(_batch([1], ["a"]))
    builder.new_commit().commit(writer.prepare_commit())

    files = list(tmp_path.rglob("*.parquet"))
    # Compaction retains source files for historical snapshots. Both source
    # files and generated outputs must honor the configured prefix.
    assert files
    assert all(file.name.startswith("custom-") for file in files)
    assert pa.Table.from_batches(ctx.sql("SELECT id, name FROM paimon.wdb.t")).to_pydict() == {
        "id": [1], "name": ["a"]}


@pytest.mark.parametrize("streaming", [False, True])
def test_write_chunked_table(tmp_path, streaming):
    ctx = _make_empty_table(str(tmp_path))
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    try:
        data = pa.Table.from_batches([_batch([1], ["a"]), _batch([2, 3], ["b", None])])
        writer.write_arrow(data.slice(0, 0))
        writer.write_arrow(data)
        writer.write_arrow(_batch([4], ["d"]))
        if streaming:
            builder.new_commit().commit(1, writer.prepare_commit(True, 1))
        else:
            builder.new_commit().commit(writer.prepare_commit())
    finally:
        writer.close()
    result = pa.Table.from_batches(ctx.sql("SELECT * FROM paimon.wdb.t ORDER BY id"))
    assert result.to_pydict() == {"id": [1, 2, 3, 4], "name": ["a", "b", None, "d"]}


@pytest.mark.parametrize("streaming", [False, True])
def test_write_chunked_table_rejects_partial_commit(tmp_path, streaming):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT NOT NULL, name STRING)")
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer = builder.new_write()
    good = _batch([1], ["ok"])
    data = pa.Table.from_batches([good, _batch([None], ["bad"])])
    try:
        with pytest.raises(ValueError, match="non-null"):
            writer.write_arrow(data)
        with pytest.raises(ValueError, match="write failure"):
            writer.write_arrow(good)
        with pytest.raises(ValueError, match="write failure"):
            writer.prepare_commit(True, 1) if streaming else writer.prepare_commit()
    finally:
        writer.close()
    assert table.latest_snapshot() is None
    assert not list(tmp_path.rglob("*.parquet"))


def test_write_multiple_batches():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = _make_empty_table(warehouse)
        table = _get_table(warehouse)
        wb = table.new_batch_write_builder()
        write = wb.new_write()
        write.write_arrow(_batch([1], ["a"]))
        write.write_arrow(_batch([2], ["b"]))
        messages = write.prepare_commit()
        wb.new_commit().commit(messages)
        result = pa.Table.from_batches(
            ctx.sql("SELECT id, name FROM paimon.wdb.t")
        ).sort_by("id").to_pydict()
        assert result == {"id": [1, 2], "name": ["a", "b"]}


def test_prepare_commit_returns_messages():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_empty_table(warehouse)
        table = _get_table(warehouse)
        write = table.new_batch_write_builder().new_write()
        write.write_arrow(_batch([1], ["a"]))
        messages = write.prepare_commit()
        assert len(messages) >= 1
        assert all(type(m).__name__ == "CommitMessage" for m in messages)


def test_commit_empty_messages_noop():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = _make_empty_table(warehouse)
        table = _get_table(warehouse)
        wb = table.new_batch_write_builder()
        messages = wb.new_write().prepare_commit()   # no write
        assert messages == []
        wb.new_commit().commit(messages)             # no-op success
        batches = ctx.sql("SELECT COUNT(*) AS cnt FROM paimon.wdb.t")
        assert batches[0].column(0).to_pylist() == [0]


def test_write_arrow_type_mismatch_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_empty_table(warehouse)          # table (id INT, name STRING)
        table = _get_table(warehouse)
        write = table.new_batch_write_builder().new_write()
        bad = pa.record_batch([["x", "y"], ["a", "b"]], names=["id", "name"])  # id as STRING
        with pytest.raises(ValueError):
            write.write_arrow(bad)
        # An empty Table has no batches, but still carries its input schema.
        with pytest.raises(ValueError, match="data type mismatch"):
            write.write_arrow(pa.Table.from_batches([], schema=bad.schema))


def test_write_arrow_binary_family_mismatch_raises():
    # A BINARY column requires Arrow `binary`; a near-equivalent `large_binary`
    # must be rejected at validation (it would otherwise fail deeper, since the
    # write path downcasts binary fields to arrow_array::BinaryArray only).
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.wdb")
        ctx.sql("CREATE TABLE paimon.wdb.bt (id INT, data BINARY)")
        table = PaimonCatalog({"warehouse": warehouse}).get_table("wdb.bt")
        write = table.new_batch_write_builder().new_write()
        schema = pa.schema([("id", pa.int32()), ("data", pa.large_binary())])
        bad = pa.record_batch([[1], [b"x"]], schema=schema)
        with pytest.raises(ValueError):
            write.write_arrow(bad)


def test_commit_non_message_raises_typeerror():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_empty_table(warehouse)
        table = _get_table(warehouse)
        with pytest.raises(TypeError):
            table.new_batch_write_builder().new_commit().commit([object()])
        # A non-iterable argument also raises TypeError (not a raw PyO3 error).
        with pytest.raises(TypeError):
            table.new_batch_write_builder().new_commit().commit(42)


def test_commit_cross_table_messages_raises():
    # Messages prepared for one table must not be committed by another table's
    # committer (would persist a snapshot referencing data files written
    # elsewhere). The wrapper stamps each message with its source table location
    # and the committer rejects mismatches.
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.wdb")
        ctx.sql("CREATE TABLE paimon.wdb.t1 (id INT, name STRING)")
        ctx.sql("CREATE TABLE paimon.wdb.t2 (id INT, name STRING)")
        catalog = PaimonCatalog({"warehouse": warehouse})
        t1 = catalog.get_table("wdb.t1")
        t2 = catalog.get_table("wdb.t2")
        batch = pa.record_batch(
            [pa.array([1], pa.int32()), pa.array(["a"], pa.string())],
            names=["id", "name"],
        )
        w1 = t1.new_batch_write_builder().new_write()
        w1.write_arrow(batch)
        messages = w1.prepare_commit()
        with pytest.raises(ValueError):
            t2.new_batch_write_builder().new_commit().commit(messages)


def test_commit_equivalent_file_uris(tmp_path):
    from pathlib import Path
    from pypaimon_rust import Table

    _make_empty_table(str(tmp_path))
    uri = Path(_get_table(str(tmp_path)).location()).as_uri()
    source = Table.from_path(uri)
    target = Table.from_path(uri.replace("file:///", "file:/", 1))
    writer = source.new_batch_write_builder().new_write()
    writer.write_arrow(_batch([1], ["a"]))
    target.new_batch_write_builder().new_commit().commit(writer.prepare_commit())
    builder = target.new_read_builder()
    batch, = builder.new_read().read(builder.new_scan().plan())
    assert batch.column("id").to_pylist() == [1]


def test_commit_different_builder_same_table(tmp_path):
    ctx = _make_empty_table(str(tmp_path))
    table = _get_table(str(tmp_path))
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(_batch([1], ["a"]))
    messages = writer.prepare_commit()
    file, = messages[0].new_files_increment().new_files()
    assert file.row_count == 1 and file.file_name and file.file_size > 0
    table.new_batch_write_builder().new_commit().commit(messages)
    assert pa.Table.from_batches(ctx.sql("SELECT id FROM paimon.wdb.t")).to_pydict() == {"id": [1]}


def test_abort_cleans_up_abandoned_data():
    # Explicitly discard prepared messages that have never been committed.
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = _make_empty_table(warehouse)
        table = _get_table(warehouse)
        wb = table.new_batch_write_builder()
        write = wb.new_write()
        write.write_arrow(_batch([1, 2, 3], ["a", "b", "c"]))
        messages = write.prepare_commit()
        assert len(messages) >= 1
        wb.new_commit().abort(messages)
        # After abort, no snapshot was committed — the table should be empty.
        batches = ctx.sql("SELECT COUNT(*) AS cnt FROM paimon.wdb.t")
        assert batches[0].column(0).to_pylist() == [0]


def test_abort_empty_messages_noop():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = _make_empty_table(warehouse)
        table = _get_table(warehouse)
        wb = table.new_batch_write_builder()
        messages = wb.new_write().prepare_commit()  # no write
        assert messages == []
        wb.new_commit().abort(messages)  # no-op success
        batches = ctx.sql("SELECT COUNT(*) AS cnt FROM paimon.wdb.t")
        assert batches[0].column(0).to_pylist() == [0]


def test_abort_non_message_raises_typeerror():
    with tempfile.TemporaryDirectory() as warehouse:
        _make_empty_table(warehouse)
        table = _get_table(warehouse)
        with pytest.raises(TypeError):
            table.new_batch_write_builder().new_commit().abort([object()])
        with pytest.raises(TypeError):
            table.new_batch_write_builder().new_commit().abort(42)


def test_abort_cross_table_messages_raises():
    with tempfile.TemporaryDirectory() as warehouse:
        ctx = SQLContext()
        ctx.register_catalog("paimon", {"warehouse": warehouse})
        ctx.sql("CREATE SCHEMA paimon.wdb")
        ctx.sql("CREATE TABLE paimon.wdb.t1 (id INT, name STRING)")
        ctx.sql("CREATE TABLE paimon.wdb.t2 (id INT, name STRING)")
        catalog = PaimonCatalog({"warehouse": warehouse})
        t1 = catalog.get_table("wdb.t1")
        t2 = catalog.get_table("wdb.t2")
        batch = pa.record_batch(
            [pa.array([1], pa.int32()), pa.array(["a"], pa.string())],
            names=["id", "name"],
        )
        w1 = t1.new_batch_write_builder().new_write()
        w1.write_arrow(batch)
        messages = w1.prepare_commit()
        with pytest.raises(ValueError):
            t2.new_batch_write_builder().new_commit().abort(messages)


def test_abort_different_builder_same_table(tmp_path):
    _make_empty_table(str(tmp_path))
    table = _get_table(str(tmp_path))
    writer = table.new_batch_write_builder().new_write()
    writer.write_arrow(_batch([1], ["a"]))
    messages = writer.prepare_commit()
    file, = messages[0].new_files_increment().new_files()
    assert list(tmp_path.rglob(file.file_name))
    table.new_batch_write_builder().new_commit().abort(messages)
    assert not list(tmp_path.rglob(file.file_name))


@pytest.mark.parametrize("legacy,precision,unit,value,directory", [
    (False, 3, "ms", datetime(2026, 9, 15, 12), "ts=2026-09-15 12%3A00%3A00.000"),
    (False, 6, "us", datetime(2026, 9, 15, 12), "ts=2026-09-15 12%3A00%3A00.000000"),
    (False, 3, "ms", datetime(2026, 9, 15, 12, 0, 0, 120000), "ts=2026-09-15 12%3A00%3A00.120"),
    (True, 3, "ms", datetime(2026, 9, 15, 12, 0, 0, 100000), "ts=2026-09-15T12%3A00%3A00.100"),
    (True, 6, "us", datetime(2026, 9, 15, 12, 0, 0, 120100), "ts=2026-09-15T12%3A00%3A00.120100"),
])
def test_timestamp_partition_writes_and_reads_use_java_paths(tmp_path, legacy, precision, unit, value, directory):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql(
        "CREATE TABLE paimon.wdb.t (id INT, ts TIMESTAMP({})) PARTITIONED BY (ts) "
        "WITH ('partition.legacy-name' = '{}')".format(precision, str(legacy).lower())
    )
    schema = pa.schema([("id", pa.int32()), ("ts", pa.timestamp(unit))])
    for row_id in [1, 2]:
        table = _get_table(str(tmp_path))
        builder = table.new_batch_write_builder()
        write = builder.new_write()
        write.write_arrow(pa.record_batch([[row_id], [value]], schema=schema))
        builder.new_commit().commit(write.prepare_commit())
    files = list(tmp_path.rglob("data-*.parquet"))
    assert len(files) == 2
    assert all(file.parent.parent.name == directory for file in files)
    table = _get_table(str(tmp_path))
    plan = table.new_read_builder().new_scan().plan()
    assert sum(split.row_count() for split in plan.splits()) == 2
    rows = pa.Table.from_batches(ctx.sql("SELECT id, ts FROM paimon.wdb.t")).sort_by("id")
    assert rows.to_pydict() == {"id": [1, 2], "ts": [value, value]}


@pytest.mark.parametrize("precision,unit,micros,fraction", [(3, "ms", 120000, "120"), (6, "us", 120100, "120100")])
def test_ltz_schema_alias_write_roundtrip(tmp_path, precision, unit, micros, fraction):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql(
        "CREATE TABLE paimon.wdb.t (id INT, ts TIMESTAMP({}) WITH TIME ZONE) PARTITIONED BY (ts) "
        "WITH ('partition.legacy-name' = 'true')".format(precision)
    )
    # PyPaimon persists this alias; reloading must retain its timezone semantics.
    schema_path = next(tmp_path.rglob("schema-0"))
    schema = json.loads(schema_path.read_text())
    schema["fields"][1]["type"] = "TIMESTAMP_LTZ({})".format(precision)
    schema_path.write_text(json.dumps(schema))
    table = _get_table(str(tmp_path))
    assert table.schema().fields()[1].field_type() == (
        f"TIMESTAMP({precision}) WITH LOCAL TIME ZONE"
    )
    value = datetime(2026, 9, 15, 20, 0, 0, micros, tzinfo=timezone.utc)
    arrow_schema = pa.schema([("id", pa.int32()), ("ts", pa.timestamp(unit, tz="UTC"))])
    builder = table.new_batch_write_builder()
    write = builder.new_write()
    write.write_arrow(pa.record_batch([[1], [value]], schema=arrow_schema))
    builder.new_commit().commit(write.prepare_commit())
    files = list(tmp_path.rglob("data-*.parquet"))
    assert len(files) == 1
    assert files[0].parent.parent.name == "ts=2026-09-15T20%3A00%3A00." + fraction
    table = _get_table(str(tmp_path))
    assert sum(split.row_count() for split in table.new_read_builder().new_scan().plan().splits()) == 1
    rows = pa.Table.from_batches(ctx.sql("SELECT id, ts FROM paimon.wdb.t"))
    assert rows.to_pydict() == {"id": [1], "ts": [value]}


@pytest.mark.parametrize("primary_key", [False, True])
@pytest.mark.parametrize("stream", [False, True])
def test_write_normalizes_nested_and_fixed_binary(tmp_path, primary_key, stream):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    key = ", PRIMARY KEY (id)" if primary_key else ""
    options = " WITH ('bucket' = '1')" if primary_key else ""
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, data BINARY, items INT[]{}){}".format(
        key, options))
    table = _get_table(str(tmp_path))
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    writer = builder.new_write()
    schema = pa.schema([("id", pa.int32()), ("data", pa.binary(2)),
                        ("items", pa.list_(pa.int32()))])
    data = pa.record_batch([[0, 1, 2, 3], [b"00", b"ab", None, b"cd"],
                           [[], [1, None], None, []]], schema=schema)
    # Rejected batches must not poison the writer or cause partial writes.
    wrong = data.rename_columns(["items", "data", "id"])
    with pytest.raises(ValueError):
        writer.write_arrow(wrong)
    writer.write_arrow(data.slice(1))
    messages = writer.prepare_commit(True, 1) if stream else writer.prepare_commit()
    commit = builder.new_commit()
    if stream:
        commit.commit(1, messages)
    else:
        commit.commit(messages)
    result = pa.Table.from_batches(ctx.sql("SELECT * FROM paimon.wdb.t ORDER BY id"))
    assert result.to_pylist() == data.slice(1).to_pylist()
    writer.close()


def test_format_table_reorders_and_checks_all_chunks_before_write(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, name STRING) "
            "WITH ('type' = 'format-table', 'file.format' = 'parquet')")
    builder = _get_table(str(tmp_path)).new_batch_write_builder()
    writer = builder.new_write()
    try:
        first = pa.record_batch({"name": ["first"], "id": [1]})
        overflow = pa.record_batch({"name": ["bad"], "id": [2**40]})
        with pytest.raises(ValueError):
            writer.write_arrow(pa.Table.from_batches([first, overflow]))
        writer.write_arrow(first)
        builder.new_commit().commit(writer.prepare_commit())
        result = pa.Table.from_batches(ctx.sql("SELECT * FROM paimon.wdb.t"))
        assert result.to_pydict() == {"id": [1], "name": ["first"]}
    finally:
        writer.close()


@pytest.mark.parametrize("id_type", [pa.int32(), pa.int64()])
def test_format_write_input_error_preserves_accepted_rows(tmp_path, id_type):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT NOT NULL, name STRING) "
            "WITH ('type' = 'format-table', 'file.format' = 'parquet')")
    builder = _get_table(str(tmp_path)).new_batch_write_builder()
    writer = builder.new_write()
    try:
        writer.write_arrow(_batch([1], ["first"]))
        with pytest.raises(ValueError):
            writer.write_arrow(_batch([9], ["invalid"]).rename_columns(["wrong", "name"]))
        chunks = [pa.record_batch({"id": pa.array([value], type=id_type), "name": ["bad"]})
                  for value in (9, None)]
        with pytest.raises(ValueError, match="Cannot write null to non-null column"):
            writer.write_arrow(pa.Table.from_batches(chunks))
        writer.write_arrow(_batch([2], ["second"]))
        builder.new_commit().commit(writer.prepare_commit())
        result = pa.Table.from_batches(ctx.sql("SELECT * FROM paimon.wdb.t ORDER BY id"))
        assert result.to_pydict() == {"id": [1, 2], "name": ["first", "second"]}
    finally:
        writer.close()


@pytest.mark.parametrize("predicate, expected", [
    ({"method": "notLike", "field": "p", "literals": ["%"]}, 0),
    ({"method": "notLike", "field": "p", "literals": ["a%"]}, 1),
    ({"method": "isNaN", "field": "score"}, 1),
])
def test_global_index_drop_partition_predicates(tmp_path, predicate, expected):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, p STRING, score DOUBLE) "
            "PARTITIONED BY (score, p) WITH ('bucket'='-1', 'row-tracking.enabled'='true', "
            "'data-evolution.enabled'='true', 'global-index.enabled'='true')")
    table = _get_table(str(tmp_path))
    builder = table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        writer.write_arrow(pa.record_batch(
            [[1, 2, 3], ["aa", "bb", None], [float("nan"), 1.0, None]],
            schema=pa.schema([("id", pa.int32()), ("p", pa.string()), ("score", pa.float64())])))
        commit.commit(writer.prepare_commit())
    finally:
        writer.close()
        commit.close()
    assert table.new_global_index_build_builder().with_index_column("id").execute() == 3
    drop = table.new_global_index_drop_builder().with_index_column("id").with_partition_filter(predicate)
    assert drop.with_dry_run(True).execute() == expected
    assert drop.with_dry_run(False).execute() == expected
    remaining = table.new_global_index_drop_builder().with_index_column("id").with_dry_run(True)
    assert remaining.execute() == 3 - expected
    assert remaining.with_partition_filter({"method": "isNull", "field": "p"}).execute() == 1


def test_write_explicit_row_kinds_use_core_ignore_delete_filter(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog("paimon", {"warehouse": str(tmp_path)})
    ctx.sql("CREATE SCHEMA paimon.wdb")
    ctx.sql("CREATE TABLE paimon.wdb.t (id INT, value INT, PRIMARY KEY (id)) "
            "WITH ('bucket' = '1', 'merge-engine' = 'aggregation', "
            "'fields.value.aggregate-function' = 'sum', 'ignore-delete' = 'true')")
    builder = _get_table(str(tmp_path)).new_batch_write_builder()
    writer = builder.new_write()
    try:
        schema = pa.schema([("id", pa.int32()), ("value", pa.int32()),
                            ("_VALUE_KIND", pa.int8())])
        writer.write_arrow(pa.record_batch([[1, 1, 2], [10, 3, 7], [0, 3, 1]], schema=schema))
        builder.new_commit().commit(writer.prepare_commit())
        result = pa.Table.from_batches(ctx.sql("SELECT * FROM paimon.wdb.t"))
        assert result.to_pydict() == {"id": [1], "value": [10]}
    finally:
        writer.close()


def test_format_static_overwrite_with_empty_input(tmp_path):
    import pyarrow.parquet as pq
    from pypaimon_rust.datafusion import Table

    schema = {
        "version": 3,
        "id": 0,
        "fields": [
            {"id": 0, "name": "id", "type": "INT"},
            {"id": 1, "name": "pt", "type": "STRING"},
        ],
        "highestFieldId": 1,
        "partitionKeys": ["pt"],
        "primaryKeys": [],
        "options": {"type": "format-table", "file.format": "parquet"},
        "timeMillis": 1,
    }
    table = Table.from_resolved_schema(str(tmp_path), json.dumps(schema))
    for pt in ("a", "b"):
        path = tmp_path / f"pt={pt}" / "file.parquet"
        path.parent.mkdir()
        pq.write_table(pa.table({"id": pa.array([1], pa.int32())}), path)
    builder = table.new_batch_write_builder().with_overwrite({"pt": "a"})
    builder.new_commit().commit([])
    assert not (tmp_path / "pt=a" / "file.parquet").exists()
    assert (tmp_path / "pt=b" / "file.parquet").is_file()


@pytest.mark.parametrize("separate_files", [False, True])
@pytest.mark.parametrize("kind, dtype, order, first, second", [
    (dict(type="MAP", key="STRING NOT NULL", value="BIGINT"), pa.map_(pa.string(), pa.int64()),
     "ascending", [("a", 1), ("b", 2)], [("x", 1)]),
    (dict(type="MAP", key="STRING NOT NULL", value="BIGINT"), pa.map_(pa.string(), pa.int64()),
     "ascending", [("a", 1), ("c", 1)], [("a", 2), ("b", 2)]),
    (dict(type="ARRAY", element="BIGINT"), pa.list_(pa.int64()),
     "descending", [5, None], [5, 2]),
    (dict(type="ROW", fields=[dict(id=3, name="a", type="BIGINT"), dict(id=4, name="b", type="BIGINT")]),
     pa.struct([("a", pa.int64()), ("b", pa.int64())]), "ascending", {"a": 1, "b": 9}, {"a": 1, "b": 1}),
])
def test_nested_sequence_order(tmp_path, separate_files, kind, dtype, order, first, second):
    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    fields = [dict(id=0, name="id", type="INT NOT NULL"), dict(id=1, name="seq", type=kind),
              dict(id=2, name="v", type="STRING")]
    options = {"bucket": "1", "write-only": "true", "sequence.field": "seq", "sequence.field.sort-order": order}
    catalog.create_table("db.t", json.dumps(dict(fields=fields, primaryKeys=["id"], partitionKeys=[], options=options)))
    table = catalog.get_table("db.t")
    batch = pa.record_batch({"id": pa.array([1, 1], pa.int32()), "seq": pa.array([first, second], dtype),
                             "v": ["first", "second"]})
    for part in ([batch.slice(0, 1), batch.slice(1)] if separate_files else [batch]):
        builder = table.new_batch_write_builder()
        writer, commit = builder.new_write(), builder.new_commit()
        try:
            writer.write_arrow(part)
            commit.commit(writer.prepare_commit())
        finally:
            writer.close()
            commit.close()

    def values(builder):
        batches = builder.new_read().read(builder.new_scan().plan().splits())
        return pa.Table.from_batches(batches)["v"].to_pylist()

    assert values(table.new_read_builder()) == ["first"]
    if kind["type"] == "ROW":
        # The winning row is determined by b even when only seq.a is requested.
        seq = dict(fields[1], type=dict(type="ROW", fields=kind["fields"][:1]))
        read_type = json.dumps(dict(type="ROW", fields=[fields[2], seq]))
        assert values(table.new_read_builder().with_read_type(read_type)) == ["first"]


@pytest.mark.parametrize("streaming", [False, True])
def test_positional_row_uses_live_projection_and_header(tmp_path, streaming):
    from types import SimpleNamespace

    ctx = _make_empty_table(str(tmp_path))
    table = _get_table(str(tmp_path)).copy({"ignore-update-before": "true"})
    builder = table.new_stream_write_builder() if streaming else table.new_batch_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()

    class Row:
        fields = [SimpleNamespace(name="name"), SimpleNamespace(name="id")]

        def __init__(self, header):
            self.header = header

        def get_row_kind(self):
            return SimpleNamespace(value=self.header)

        def get_field(self, index):
            assert index == 1
            return 17

    try:
        writer.with_write_type(["id"])
        writer.write_row(Row(1))
        writer.write_row(Row(0))
        original = {"id": 19, "name": "excluded"}
        writer.write_row(original)
        assert original == {"id": 19, "name": "excluded"}
        messages = writer.prepare_commit(7) if streaming else writer.prepare_commit()
        writer.abort()
        commit.commit(7, messages) if streaming else commit.commit(messages)
    finally:
        writer.close()
        commit.close()
    assert pa.Table.from_batches(ctx.sql("SELECT id, name FROM paimon.wdb.t ORDER BY id")).to_pydict() == {
        "id": [17, 19], "name": [None, None]}


def test_stream_writer_accepts_checkpoint_and_legacy_compaction_flag(tmp_path):
    _make_empty_table(str(tmp_path))
    builder = _get_table(str(tmp_path)).new_stream_write_builder()
    writer, commit = builder.new_write(), builder.new_commit()
    try:
        with pytest.raises(TypeError):
            writer.prepare_commit()
        with pytest.raises(TypeError):
            writer.prepare_commit(wait_compaction=True)
        with pytest.raises(OverflowError):
            writer.prepare_commit(1 << 63)
        for i, prepare in enumerate([
            lambda: writer.prepare_commit(1),
            lambda: writer.prepare_commit(commit_identifier=2),
            lambda: writer.prepare_commit(False, 3),
            lambda: writer.prepare_commit(wait_compaction=True, commit_identifier=4),
        ], start=1):
            writer.write_arrow_batch(_batch([i], ["value"]))
            commit.commit(i, prepare())
    finally:
        writer.close()
        commit.close()
