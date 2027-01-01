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

from types import SimpleNamespace

import pyarrow as pa
import pytest

import pypaimon_rust
from pypaimon_rust import (
    MergeAssignment, PaimonCatalog, Plan, PositionalRow, RowIdPlan, UpdateRow,
    WhenMatched, WhenNotMatched,
)
from pypaimon_rust.datafusion import MergePlan, SQLContext


@pytest.mark.parametrize('stream', [False, True])
def test_shard_updates_reuse_transported_worker_plans(tmp_path, stream):
    import pickle

    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.planned_shards')
    context.sql("""CREATE TABLE paimon.planned_shards.t (id INT, value INT) WITH (
        'bucket' = '-1', 'row-tracking.enabled' = 'true',
        'data-evolution.enabled' = 'true')""")
    for values in ['(1, 10), (2, 20)', '(3, 30)']:
        context.sql('INSERT INTO paimon.planned_shards.t (id, value) VALUES ' + values)
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('planned_shards.t')
    plan = table.new_read_builder().new_scan().plan(all_files=True)
    with pytest.raises(ValueError, match="upsert_key 'id' is not in input data"):
        table.new_batch_write_builder().new_update().with_update_type(['value']).upsert_by_key(
            pa.table({"value": pa.array([7], type=pa.int32())}), ['id'])
    selected = table.new_read_builder().with_row_ranges([(1, 1)]).new_scan().plan()
    update = table.new_batch_write_builder().new_update().with_update_type(['value'])
    for ids, code in [([0, 9], "PAIMON_ROW_ID_NOT_FOUND"), ([0, 0], "PAIMON_INVALID_ROW_ID"),
                      ([-1, 0], "PAIMON_INVALID_ROW_ID"), ([9, 9], "PAIMON_INVALID_ROW_ID"),
                      ([9, -1], "PAIMON_INVALID_ROW_ID"), ([9, 7], "PAIMON_ROW_ID_NOT_FOUND")]:
        with pytest.raises(ValueError) as exc:
            update.update_by_arrow_with_row_id(pa.table({"_ROW_ID": ids, "value": pa.array([7, 8], type=pa.int32())}))
        assert exc.value.paimon_error_code == code
        if code == "PAIMON_ROW_ID_NOT_FOUND":
            missing = [i for i in ids if i > 2]
            assert f"Row IDs not found or deleted: {missing}" in str(exc.value)
        if code == "PAIMON_ROW_ID_NOT_FOUND" or min(ids) < 0:
            assert "does not belong to any valid range" in str(exc.value)
    assert table.new_read_builder().new_scan().plan().snapshot_id() == plan.snapshot_id()
    selected_routing = RowIdPlan(selected)
    physical = selected_routing.plan()
    assert selected.snapshot_id() == physical.snapshot_id() == plan.snapshot_id()
    assert selected.splits()[0].row_ranges() == [(1, 1)]
    assert physical.splits()[0].row_ranges() is None
    assert selected_routing.groups()[0][:2] == (0, 1)
    assert selected.estimated_size() == sum(s.estimated_size() for s in selected.splits())
    assert 0 < selected.estimated_size() < physical.estimated_size()
    with pytest.raises(ValueError, match="without row selection"):
        table.new_batch_write_builder().new_update().with_plan(selected)
    captured = RowIdPlan(plan)
    routing = pickle.loads(pickle.dumps(captured))
    assert routing.snapshot_id() == plan.snapshot_id()
    # Branch creation shares the source location and schema. Even an empty
    # worker plan must retain its branch after crossing a process boundary.
    table.create_branch("other")
    other = table.copy({"branch": "other"})
    for worker in (routing.for_group(0), routing.for_groups(1, 1), routing.group_plan(0, 1)):
        restored = pickle.loads(pickle.dumps(worker))
        with pytest.raises(ValueError, match="different table, branch or schema"):
            other.new_batch_write_builder().new_update().with_plan(restored)
        builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
        worker_update = builder.new_update(update_cols=["value"]).with_plan(restored)
        transported = pickle.loads(pickle.dumps(worker_update))
        assert transported.update_columns == ["value"]
        with pytest.raises(ValueError, match="with_plan"):
            transported.upsert_by_key(pa.table({}), ["id"])
    assert len(routing) == 2
    assert routing.bucket_count() == 1
    assert plan.stats().manifest_entries_read > 0
    assert routing.route(pa.array([2, 1])).to_pylist() == [2, 0]
    ids = pa.chunked_array([[99, 2, 1], [], [0, 1, 2]], type=pa.uint32()).slice(1)
    assert routing.route(ids).to_pylist() == [2, 0, 0, 0, 2]
    assert routing.route_by_bucket(ids).to_pylist() == [0] * 5
    assert [split.row_ranges() for split in routing.select(ids).splits()] == [[(0, 1)], [(2, 2)]]
    for operation in [routing.route, routing.route_by_bucket, routing.select]:
        assert len(operation(pa.chunked_array([], type=pa.int16()))) == 0
        for invalid, error in [([0], TypeError), (pa.chunked_array([], type=pa.float64()), TypeError),
                               (pa.chunked_array([[0], [None]], type=pa.int16()), ValueError),
                               (pa.chunked_array([[1], [2 ** 63]], type=pa.uint64()), pa.ArrowInvalid)]:
            with pytest.raises(error):
                operation(invalid)
    groups = routing.groups()
    assert len(groups) == 2
    assert routing.first_row_ids() == [0, 2]
    from copy import copy
    head = plan.snapshot()
    assert head.id == plan.snapshot_id()
    assert plan[:1].snapshot().id == head.id
    # A local view keeps the snapshot. Workers transport the snapshot ID and
    # counters with their splits, while the pinned table carries the read head.
    assert captured.group_plan(1, 2).snapshot().id == head.id
    group_plan = routing.group_plan(1, 2)
    assert group_plan.snapshot() is None
    assert group_plan.snapshot_id() == head.id
    assert group_plan.stats().final_files == 1
    assert group_plan.stats().manifest_entries_read == plan.stats().manifest_entries_read
    assert table.new_read_builder().new_scan().plan().snapshot().id == head.id
    for builder in (table.new_batch_write_builder(), table.new_stream_write_builder()):
        configured = builder.new_update().with_update_type(['value', 'value'])
        assert configured.update_columns == ['value']
        with pytest.raises(ValueError, match='missing'):
            configured.with_update_type(['missing'])
        bound = copy(configured).with_update_type(['value', 'id'])
        assert bound.update_columns is None
        assert configured.update_columns == ['value']
    worker = pickle.loads(pickle.dumps(captured.for_groups(1, 2)))
    assert worker.snapshot_id() == head.id
    assert worker.first_row_ids() == [2]
    assert worker.route_by_bucket(pa.array([2])).to_pylist() == [2]
    assert len(captured.for_groups(2, 2)) == 0
    with pytest.raises(IndexError):
        captured.for_groups(0, 3)
    assert len(routing.group_plan(1, 2)) == 1
    assert len(routing.group_plan(2, 2)) == 0
    with pytest.raises(IndexError):
        routing.group_plan(0, 3)
    split = groups[1][2]
    names = {file.file_name for file in split.data_files()}
    assert routing.for_split(split.partition_bytes(), split.bucket(), names).first_row_ids() == [2]
    with pytest.raises(ValueError, match="complete captured"):
        routing.for_split(split.partition_bytes(), split.bucket(), set())
    with pytest.raises(IndexError):
        routing.for_group(len(routing))
    with pytest.raises(ValueError, match="complete captured"):
        routing.for_group(0).for_split(groups[1][2])
    for invalid in (-1, 1, 3):
        with pytest.raises(KeyError):
            routing.for_first_row_id(invalid)
    keys = routing.route(pa.array([1, 2])).to_pylist()
    workers = [pickle.loads(pickle.dumps(routing.for_first_row_id(key))) for key in keys]
    for index, (worker, (start, end, split)) in enumerate(zip(workers, groups)):
        assert routing.for_group(index).groups()[0][:2] == (start, end)
        assert routing.for_split(pickle.loads(pickle.dumps(split))).groups()[0][:2] == (start, end)
        assert len(worker) == worker.bucket_count() == 1
        assert worker.snapshot_id() == plan.snapshot_id()
        assert worker.plan().splits()[0].serialize() == split.serialize()
        shard = pickle.loads(pickle.dumps(routing.group_plan(index, index + 1)))
        assert shard.splits()[0].serialize() == split.serialize()
        for subset in (worker.plan(), shard, routing.select(pa.array([start]))):
            stats = subset.stats()
            assert stats.manifest_entries_read == plan.stats().manifest_entries_read
            assert stats.final_files == stats.final_splits == stats.splits_after_limit == 1
            assert stats.planned_data_file_bytes == split.files()[0].file_size
        assert worker.route(pa.array([end])).to_pylist() == [start]
        assert worker.route_by_bucket(pa.array([end])).to_pylist() == [start]
    context.sql('INSERT INTO paimon.planned_shards.t (id, value) VALUES (4, 40)')
    builder = (table.new_stream_write_builder().with_commit_user('planned-shards')
               if stream else table.new_batch_write_builder())
    messages, seen = [], []
    # Include an empty worker after the table has advanced beyond the plan.
    for worker_plan in [*workers, Plan(plan.snapshot_id(), [])]:
        update = builder.new_update().with_update_type(['value']).with_plan(worker_plan)
        shard = update.new_shard_updator(0, 1, projection=['id', 'value'])
        if stream:
            with pytest.raises(TypeError):
                shard.with_pyarrow_reader({"key": "id"})
            shard.with_pyarrow_reader([("key", ["id"]), ("value", ["value"])])
        reader = shard.arrow_reader()
        assert isinstance(reader, pa.RecordBatchReader if stream else pypaimon_rust.RecordBatchReader)
        schema = reader.schema
        assert schema.names == ['key' if stream else 'id', 'value']
        for batch in reader:
            assert batch.schema.equals(schema, check_metadata=True)
            seen.extend(batch.column('key' if stream else 'id').to_pylist())
            values = [value + 100 for value in batch.column('value').to_pylist()]
            shard.update_by_arrow_batch(pa.record_batch(
                [pa.array(values, type=pa.int32())], names=['value']))
        messages.extend(shard.prepare_commit())
        shard.close()
    assert sorted(seen) == [1, 2, 3]
    assert messages
    committer = builder.new_commit()
    committer.commit(7, messages) if stream else committer.commit(messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, value FROM paimon.planned_shards.t ORDER BY id'))
    assert actual.to_pydict() == {'id': [1, 2, 3, 4], 'value': [110, 120, 130, 40]}


@pytest.mark.parametrize('stream', [False, True])
def test_arrow_row_id_deletes_preserve_captured_bucket_vectors(tmp_path, stream):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.arrow_deletes')
    context.sql("""CREATE TABLE paimon.arrow_deletes.t (id INT) WITH (
        'bucket' = '-1', 'row-tracking.enabled' = 'true',
        'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true')""")
    for values in ['(10), (11)', '(20), (21)']:
        context.sql('INSERT INTO paimon.arrow_deletes.t (id) VALUES ' + values)
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('arrow_deletes.t')
    builder = (table.new_stream_write_builder().with_commit_user('arrow-deletes')
               if stream else table.new_batch_write_builder())

    def delete(update, row_ids, identifier):
        return (update.delete_by_row_id(row_ids, identifier) if stream
                else update.delete_by_row_id(row_ids))

    def commit(messages, identifier):
        committer = builder.new_commit()
        committer.commit(identifier, messages) if stream else committer.commit(messages)

    def rows():
        return pa.Table.from_batches(context.sql(
            'SELECT id FROM paimon.arrow_deletes.t ORDER BY id')).column('id').to_pylist()

    # Keep the legacy sequence input and seed a DV for a different anchor.
    commit(delete(builder.new_update(), [0], 40), 40)
    plan = table.new_read_builder().new_scan().plan(all_files=True)
    groups = RowIdPlan(plan).groups()
    selected = Plan(plan.snapshot_id(), [split for first, _, split in groups if first >= 2])
    update = builder.new_update().with_plan(selected)
    context.sql('INSERT INTO paimon.arrow_deletes.t (id) VALUES (30)')

    ids = pa.chunked_array([
        pa.array([999, 2, 2], type=pa.uint64()).slice(1),
        pa.array([3, 999], type=pa.uint64()).slice(0, 1),
    ])
    messages = delete(update, ids, 41)
    stale = delete(update, pa.array([3], type=pa.int16()), 42)
    assert rows() == [11, 20, 21, 30]
    commit(messages, 41)
    assert rows() == [11, 30]
    # A second preparation from the captured snapshot cannot replace its old
    # index again after the first publication.
    snapshot = table.latest_snapshot().id
    with pytest.raises(RuntimeError, match='missing deletion vector index') as error:
        commit(stale, 42)
    assert not isinstance(error.value, pypaimon_rust.RowIdExistenceConflict)
    assert table.latest_snapshot().id == snapshot
    assert rows() == [11, 30]


@pytest.mark.parametrize('stream', [False, True])
def test_arrow_row_id_delete_input_validation(tmp_path, stream):
    from pathlib import Path

    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.delete_inputs')
    context.sql("""CREATE TABLE paimon.delete_inputs.t (id INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'deletion-vectors.enabled' = 'true')""")
    context.sql('INSERT INTO paimon.delete_inputs.t (id) VALUES (10)')
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('delete_inputs.t')
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update().with_plan(table.new_read_builder().new_scan().plan(all_files=True))
    options = {'commit_identifier': 7} if stream else {}

    for empty in [[], pa.array([], type=pa.int8()), pa.chunked_array([], type=pa.uint64())]:
        assert update.delete_by_row_id(empty, **options) == []
    for ids in [
        (0,),
        pa.array([0], type=pa.int8()),
        pa.array([0], type=pa.uint32()),
        pa.array([None, 0, None], type=pa.int64()).slice(1, 1),
        pa.chunked_array([pa.array([], type=pa.uint64()), pa.array([0], type=pa.uint64())]),
    ]:
        assert update.delete_by_row_id(ids, **options)

    def index_files():
        return {path for path in Path(table.location()).rglob('index-*') if path.is_file()}

    assert update.delete_by_row_id(iter([0, 0]), **options)
    prepared_indexes = index_files()
    assert prepared_indexes
    for ids, error in [
        (pa.array([None], type=pa.int64()), ValueError),
        (pa.chunked_array([[0], [None]], type=pa.int64()), ValueError),
        (pa.array([1.5], type=pa.float64()), TypeError),
        (pa.chunked_array([], type=pa.float64()), TypeError),
        (pa.array([], type=pa.bool_()), TypeError),
        (pa.array([], type=pa.string()), TypeError),
        (pa.array([2 ** 63], type=pa.uint64()), pa.ArrowInvalid),
        (pa.chunked_array([[0], [2 ** 63]], type=pa.uint64()), pa.ArrowInvalid),
        (pa.array([-1], type=pa.int64()), ValueError),
        ([1.5], TypeError),
        ([None], ValueError),
        (iter([0, '0']), TypeError),
        ([0, False], TypeError),
        ([0, 0.9], TypeError),
        ([2 ** 63], OverflowError),
    ]:
        with pytest.raises(error):
            update.delete_by_row_id(ids, **options)
    assert index_files() == prepared_indexes
    assert table.latest_snapshot().id == 1


@pytest.mark.parametrize('stream', [False, True])
def test_sequence_row_id_deletes_do_not_require_pyarrow(tmp_path, stream, monkeypatch):
    import builtins

    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.sequence_deletes')
    context.sql("""CREATE TABLE paimon.sequence_deletes.t (id INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'deletion-vectors.enabled' = 'true')""")
    context.sql('INSERT INTO paimon.sequence_deletes.t (id) VALUES (10), (20), (30)')

    original_import = builtins.__import__

    def without_pyarrow(name, *args, **kwargs):
        if name == 'pyarrow' or name.startswith('pyarrow.'):
            raise ModuleNotFoundError("No module named 'pyarrow'", name='pyarrow')
        return original_import(name, *args, **kwargs)

    # PyArrow is optional for the SDK. Plain sequence deletes and commits
    # must remain usable against existing tables without that dependency.
    with monkeypatch.context() as patched:
        patched.setattr(builtins, '__import__', without_pyarrow)
        table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('sequence_deletes.t')
        builder = (table.new_stream_write_builder().with_commit_user('sequence-deletes')
                   if stream else table.new_batch_write_builder())
        for identifier, row_ids in enumerate([[], [0], (1,)]):
            update = builder.new_update()
            messages = (update.delete_by_row_id(row_ids, identifier) if stream
                        else update.delete_by_row_id(row_ids))
            if not row_ids:
                assert messages == []
                continue
            assert messages
            commit = builder.new_commit()
            commit.commit(identifier, messages) if stream else commit.commit(messages)

    assert pa.Table.from_batches(context.sql(
        'SELECT id FROM paimon.sequence_deletes.t')).column('id').to_pylist() == [30]


@pytest.mark.parametrize("evolution", [False, True])
def test_upsert_checks_table_before_unsupported_key(tmp_path, evolution):
    context = SQLContext()
    context.register_catalog("paimon", {"warehouse": str(tmp_path)})
    context.sql("CREATE SCHEMA paimon.keys_db")
    context.sql(f"""CREATE TABLE paimon.keys_db.t (id INT[], value INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = '{str(evolution).lower()}')""")
    table = PaimonCatalog({"warehouse": str(tmp_path)}).get_table("keys_db.t")
    update = table.new_batch_write_builder().new_update()
    rows = pa.table({"id": pa.array([[1]], type=pa.list_(pa.int32())), "value": pa.array([2], type=pa.int32())})
    error, message = ((NotImplementedError, "unsupported upsert key type") if evolution
                      else (ValueError, "data-evolution.enabled"))
    with pytest.raises(error, match=message):
        update.upsert_by_key(rows, ["id"])


def test_upsert_untyped_null_key_matches_only_null_rows(tmp_path):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.nullkeys')
    context.sql("""CREATE TABLE paimon.nullkeys.t (id INT, score INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    context.sql("INSERT INTO paimon.nullkeys.t (id, score) VALUES (1, 10), (NULL, 20)")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('nullkeys.t')
    builder = table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['score'])
    data = pa.table({'id': pa.nulls(1), 'score': pa.array([30], type=pa.int32())})
    builder.new_commit().commit(update.upsert_by_key(data, ['id']))
    rows = pa.Table.from_batches(context.sql('SELECT id, score FROM paimon.nullkeys.t ORDER BY score'))
    assert rows.to_pylist() == [{'id': 1, 'score': 10}, {'id': None, 'score': 30}]


def test_upsert_positional_rows_snapshot_cursor_and_preserve_field_order(tmp_path):
    from types import SimpleNamespace

    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.positional')
    context.sql("""CREATE TABLE paimon.positional.t (id INT, v INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('positional.t')

    class Row(list):
        def get_field(self, i):
            return self[i]

    first = table.new_batch_write_builder()
    first.new_commit().commit(first.new_update().upsert_by_key(Row([1, 10]), ['id']))

    def rows():
        row = Row()
        row.fields = [SimpleNamespace(name='v'), SimpleNamespace(name='id')]
        for i in range(1, 4):
            row[:] = [11 * i, i]
            yield row

    second = table.new_batch_write_builder()
    second.new_commit().commit(second.new_update().upsert_by_key(rows(), ['id']))
    assert pa.Table.from_batches(context.sql(
        'SELECT id, v FROM paimon.positional.t ORDER BY id')).to_pydict() == {
            'id': [1, 2, 3], 'v': [11, 22, 33]}
    update = second.new_update()
    duplicate = Row([1, 2])
    duplicate.fields = [SimpleNamespace(name='id')] * 2
    with pytest.raises(ValueError, match='duplicate row field'):
        update.upsert_by_key([duplicate], ['id'])
    with pytest.raises(ValueError, match='same arity'):
        update.upsert_by_key([Row([1])], ['id'])


@pytest.mark.parametrize("rows", [True, False])
def test_upsert_batches_preserve_missing_fields_nulls_and_stream_updates(tmp_path, rows):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.shapes')
    context.sql("""CREATE TABLE paimon.shapes.t (id INT, name STRING, score INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    context.sql("INSERT INTO paimon.shapes.t (id, name, score) VALUES (1, 'a', 10), (1, 'b', 11), (2, 'c', 20)")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('shapes.t')

    def batch(values):
        schema = pa.schema([(name, pa.string() if name == 'name' else pa.int32()) for name in values])
        return pa.RecordBatch.from_pydict(values, schema=schema)

    builder = table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['name'])
    class DeferredPayload:
        def __arrow_array__(self, type=None):
            raise AssertionError("Read a payload before validating keys across row shapes")

    with pytest.raises(NotImplementedError, match="upsert key"):
        update.upsert_by_key([{'id': 1, 'name': DeferredPayload()}, {'id': 1.5, 'score': 7}], ['id'])

    class ArrayCell:
        def __init__(self, values):
            self.values = values

        def __arrow_array__(self, type=None):
            return pa.array(self.values, type=pa.int32())

    # The combined length happens to equal the row count. Never move a value
    # from the first row to the second one.
    with pytest.raises((TypeError, ValueError)):
        update.upsert_by_key([{'id': 1, 'score': ArrayCell([10, 11])},
                              {'id': 2, 'score': ArrayCell([])}], ['id'])

    with pytest.raises(ValueError, match='rows must not be empty'):
        update.upsert_by_key(iter(()), ['id'])

    def upsert(writer, batches):
        if rows:
            return writer.upsert_by_key((row for b in batches for row in b.to_pylist()), ['id'])
        return writer.upsert_by_key(iter(batches), ['id'])

    messages = upsert(update, [
        batch({'id': [1], 'score': [999]}),
        batch({'id': [3], 'score': [30]}),
        batch({'name': [None], 'id': [1]}),
        batch({'id': [2], 'name': ['new'], 'score': [999]}),
    ])
    builder.new_commit().commit(messages)
    assert pa.Table.from_batches(context.sql(
        'SELECT id, name, score FROM paimon.shapes.t ORDER BY id, score')).to_pylist() == [
        {'id': 1, 'name': None, 'score': 10},
        {'id': 1, 'name': None, 'score': 11},
        {'id': 2, 'name': 'new', 'score': 20},
        {'id': 3, 'name': None, 'score': 30},
    ]
    stream = table.new_stream_write_builder().with_commit_user('shape-stream')
    messages = upsert(stream.new_update().with_update_type(['score']),
                      [batch({'id': [1], 'score': [100]}), batch({'id': [3], 'score': [300], 'name': ['ignored']})])
    stream.new_commit().commit(101, messages)
    assert pa.Table.from_batches(context.sql(
        'SELECT id, name, score FROM paimon.shapes.t ORDER BY id, score')).to_pylist() == [
        {'id': 1, 'name': None, 'score': 100},
        {'id': 1, 'name': None, 'score': 100},
        {'id': 2, 'name': 'new', 'score': 20},
        {'id': 3, 'name': None, 'score': 300},
    ]


def test_upsert_direct_inputs_and_last_row_across_chunks(tmp_path):
    import weakref

    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.upserts')
    ctx.sql("""CREATE TABLE paimon.upserts.t (id INT, v INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('upserts.t')

    class Row(dict):
        pass

    def rows():
        for i in range(4096):
            row = Row(id=1, v=i)
            if i == 1:
                earlier = weakref.ref(row)
            yield row
        assert earlier() is None
        yield {'id': 1, 'v': 4096}

    batch = pa.record_batch([pa.array([2], pa.int32()), pa.array([3], pa.int32())], names=['id', 'v'])
    for data in (rows(), batch, {'id': 2, 'v': 4}):
        builder = table.new_batch_write_builder()
        builder.new_commit().commit(builder.new_update().upsert_by_key(data, ['id']))
    assert pa.Table.from_batches(ctx.sql('SELECT * FROM paimon.upserts.t ORDER BY id')).to_pylist() == [
        {'id': 1, 'v': 4096}, {'id': 2, 'v': 4}]


def test_blob_upsert_releases_superseded_sources_between_chunks(tmp_path):
    import io
    import weakref

    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.upserts')
    ctx.sql("""CREATE TABLE paimon.upserts.t (id INT, payload BLOB) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('upserts.t')

    opened = []

    class Winner:
        def new_input_stream(self):
            opened.append(2)
            return io.BytesIO(b'kept')

    class Shadowed:
        def new_input_stream(self):
            raise AssertionError("Superseded payload must not be opened")

    def rows():
        first = Shadowed()
        reference = weakref.ref(first)
        yield {'id': 1, 'payload': first}
        del first
        yield {'id': 2, 'payload': Winner()}
        for _ in range(8190):
            yield {'id': 1, 'payload': b'x'}
        assert reference() is None
        assert not opened
        yield {'id': 1, 'payload': b'winner'}

    builder = table.new_batch_write_builder()
    builder.new_commit().commit(builder.new_update().upsert_by_key(rows(), ['id']))
    assert opened == [2]
    assert pa.Table.from_batches(ctx.sql('SELECT id FROM paimon.upserts.t ORDER BY id')).to_pylist() == [
        {'id': 1}, {'id': 2}]


def test_blob_upsert_validates_keys_beyond_first_chunk_before_converting_payloads(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.upserts')
    ctx.sql("""CREATE TABLE paimon.upserts.t (id INT, payload BLOB) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('upserts.t')

    def rows():
        # Converting the first 4096 rows early would fail on this non-binary value.
        yield {'id': 0, 'payload': object()}
        for i in range(1, 4096):
            yield {'id': i, 'payload': b'ok'}
        yield {'id': 4096.5, 'payload': b'ok'}

    update = table.new_batch_write_builder().new_update()
    with pytest.raises(NotImplementedError, match="upsert key 'id'"):
        update.upsert_by_key(rows(), ['id'])


@pytest.fixture
def blob_map_upsert(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.upserts')
    ctx.sql("""CREATE TABLE paimon.upserts.t (id INT NOT NULL, payload MAP(STRING, BLOB)) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('upserts.t')
    return ctx, table


def test_blob_upsert_preserves_typed_views_in_non_blob_columns(tmp_path):
    from array import array

    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.upserts')
    ctx.sql("""CREATE TABLE paimon.upserts.t (id INT, items INT[], payload BLOB) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('upserts.t')
    builder = table.new_batch_write_builder()
    row = {'id': 1, 'items': memoryview(array('i', [1000, 1002])), 'payload': b'a'}
    builder.new_commit().commit(builder.new_update().upsert_by_key([row], ['id']))
    result = pa.Table.from_batches(ctx.sql('SELECT items FROM paimon.upserts.t'))
    assert result.to_pylist() == [{'items': [1000, 1002]}]


def test_blob_upsert_can_retry_one_shot_map_after_invalid_key(blob_map_upsert):
    ctx, table = blob_map_upsert
    consumed = []

    def entries():
        consumed.append(True)
        yield ('a', b'x')

    rows = [{'id': 0, 'payload': entries()}]
    rows.extend({'id': 1, 'payload': None} for _ in range(4095))
    rows.append({'id': 1.5, 'payload': None})
    builder = table.new_batch_write_builder()
    update = builder.new_update()
    with pytest.raises(NotImplementedError, match="upsert key 'id'"):
        update.upsert_by_key(rows, ['id'])
    assert not consumed

    rows[-1]['id'] = 1
    builder.new_commit().commit(update.upsert_by_key(rows, ['id']))
    assert consumed == [True]
    result = pa.Table.from_batches(ctx.sql(
        'SELECT id, map_values(payload) AS items FROM paimon.upserts.t ORDER BY id'))
    assert result.to_pylist() == [{'id': 0, 'items': [b'x']}, {'id': 1, 'items': None}]


def test_blob_upsert_checks_row_schema_before_selecting_payloads(blob_map_upsert):
    _, table = blob_map_upsert
    update = table.new_batch_write_builder().new_update()
    entries = iter([('a', b'x')])
    with pytest.raises(ValueError, match='non-nullable'):
        update.upsert_by_key({'id': None, 'payload': entries}, ['id'])
    with pytest.raises(ValueError, match='table schema'):
        update.upsert_by_key([{'id': 1, 'typo': 4}, {'id': 1, 'payload': entries}], ['id'])
    assert list(entries) == [('a', b'x')]


@pytest.mark.parametrize('pairs', [False, True])
def test_blob_upsert_freezes_nested_buffers_across_compaction(blob_map_upsert, pairs):
    from collections import OrderedDict

    ctx, table = blob_map_upsert

    def rows():
        buf = bytearray(b'a')
        payload = [('k', memoryview(buf))] if pairs else OrderedDict(k=buf)
        yield {'id': 1, 'payload': payload}
        for _ in range(8190):
            yield {'id': 2, 'payload': None}
        buf[:] = b'b'
        yield {'id': 2, 'payload': payload}

    builder = table.new_batch_write_builder()
    builder.new_commit().commit(builder.new_update().upsert_by_key(rows(), ['id']))
    result = pa.Table.from_batches(ctx.sql(
        'SELECT id, map_values(payload) AS items FROM paimon.upserts.t ORDER BY id'))
    assert result.to_pylist() == [{'id': 1, 'items': [b'a']}, {'id': 2, 'items': [b'b']}]


def test_blob_upsert_snapshots_reused_maps_and_skips_superseded_iterators(blob_map_upsert):
    ctx, table = blob_map_upsert

    def shadowed():
        raise AssertionError('Superseded iterator was consumed')
        yield

    def rows():
        mapping = {'k': b'first'}
        yield {'id': 1, 'payload': mapping}
        for _ in range(4095):
            yield {'id': 2, 'payload': shadowed()}
        mapping['k'] = b'last'
        yield {'id': 2, 'payload': mapping}

    builder = table.new_batch_write_builder()
    builder.new_commit().commit(builder.new_update().upsert_by_key(rows(), ['id']))
    result = pa.Table.from_batches(ctx.sql(
        'SELECT id, map_values(payload) AS items FROM paimon.upserts.t ORDER BY id'))
    assert result.to_pylist() == [{'id': 1, 'items': [b'first']}, {'id': 2, 'items': [b'last']}]


def test_upsert_snapshots_reused_dicts_before_advancing_iterator(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.upserts')
    ctx.sql("""CREATE TABLE paimon.upserts.t (id INT, v INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('upserts.t')

    def rows():
        row = {}
        for i in range(4097):
            row.update(id=i, v=2 * i)
            yield row

    builder = table.new_batch_write_builder()
    builder.new_commit().commit(builder.new_update().upsert_by_key(rows(), ['id']))
    result = pa.Table.from_batches(ctx.sql('SELECT * FROM paimon.upserts.t ORDER BY id'))
    assert result.to_pydict() == {'id': list(range(4097)), 'v': list(range(0, 8194, 2))}


def test_table_upsert_updates_duplicate_targets_and_appends(tmp_path):
    for name in ('_match_upsert_keys', 'UpsertKeyMatcher', 'BatchTableDelete'):
        assert not hasattr(pypaimon_rust, name)
        assert not hasattr(pypaimon_rust.datafusion, name)
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.table_upsert')
    context.sql("""CREATE TABLE paimon.table_upsert.t (
        id INT, name STRING, score INT) WITH (
        'row-tracking.enabled' = 'true',
        'data-evolution.enabled' = 'true')""")
    context.sql("""INSERT INTO paimon.table_upsert.t (id, name, score)
        VALUES (1, 'a', 10), (1, 'b', 11), (2, 'c', 20)""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('table_upsert.t')
    builder = table.new_batch_write_builder()
    first = pa.record_batch([
        pa.array([1], type=pa.int32()),
        pa.array(['x']),
        pa.array([100], type=pa.int32()),
    ], names=['id', 'name', 'score'])
    second = pa.record_batch([
        pa.array([1, 3], type=pa.int32()),
        pa.array(['y', 'd']),
        pa.array([101, 30], type=pa.int32()),
    ], names=['id', 'name', 'score'])
    update = builder.new_update().with_update_type(update_cols=['name', 'score'])
    assert not hasattr(update, 'add_matched_batch')
    assert not hasattr(update, 'prepare_commit')
    assert not hasattr(update, 'close')
    messages = update.upsert_by_key(
        data=pa.Table.from_batches([first, second]), upsert_keys=['id'])
    assert messages and all(message.serialize() for message in messages)
    builder.new_commit().commit(messages)

    actual = pa.Table.from_batches(context.sql(
        'SELECT id, name, score FROM paimon.table_upsert.t'))
    actual = actual.sort_by([('id', 'ascending'), ('name', 'ascending')]).to_pydict()
    assert actual == {
        'id': [1, 1, 2, 3],
        'name': ['y', 'y', 'c', 'd'],
        'score': [101, 101, 20, 30],
    }

    stream = table.new_stream_write_builder()
    next_rows = pa.record_batch([
        pa.array([2, 4], type=pa.int32()),
        pa.array(['C', 'e']),
        pa.array([21, 40], type=pa.int32()),
    ], names=['id', 'name', 'score'])
    stream_update = stream.new_update().with_update_type(
        update_cols=['name', 'score'])
    assert not hasattr(stream_update, 'close')
    assert not hasattr(stream_update, 'add_matched_batch')
    messages = stream_update.upsert_by_key(
        data=pa.Table.from_batches([next_rows]), upsert_keys=['id'])
    stream.new_commit().commit(42, messages)
    next_round = pa.record_batch([
        pa.array([4], type=pa.int32()),
        pa.array(['E']),
        pa.array([41], type=pa.int32()),
    ], names=['id', 'name', 'score'])
    messages = stream_update.upsert_by_key(
        pa.Table.from_batches([next_round]), ['id'])
    stream.new_commit().commit(43, messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, name, score FROM paimon.table_upsert.t'))
    actual = actual.sort_by([('id', 'ascending'), ('name', 'ascending')]).to_pydict()
    assert actual == {
        'id': [1, 1, 2, 3, 4],
        'name': ['y', 'y', 'C', 'd', 'E'],
        'score': [101, 101, 21, 30, 41],
    }

    builder = table.new_batch_write_builder()
    all_columns = builder.new_update()
    messages = all_columns.upsert_by_key(pa.Table.from_pydict({
        'id': [3], 'name': ['D'], 'score': [31],
    }, schema=pa.schema([
        ('id', pa.int32()), ('name', pa.string()), ('score', pa.int32()),
    ])), ['id'])
    builder.new_commit().commit(messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, name, score FROM paimon.table_upsert.t'))
    actual = actual.sort_by([('id', 'ascending'), ('name', 'ascending')]).to_pydict()
    assert actual == {
        'id': [1, 1, 2, 3, 4],
        'name': ['y', 'y', 'C', 'D', 'E'],
        'score': [101, 101, 21, 31, 41],
    }

    # Invalid configuration must not overwrite the previous selection.
    all_columns.with_update_type([])
    with pytest.raises(ValueError, match='not in table schema'):
        all_columns.with_update_type(['missing'])

    def unread():
        raise AssertionError('consumed an invalid upsert')
        yield

    for data in (pa.Table.from_batches([first]), first, {'id': 1}, unread()):
        with pytest.raises(ValueError, match='column_names cannot be empty'):
            all_columns.upsert_by_key(data, ['id'])
    with pytest.raises(ValueError, match='column_names cannot be empty'):
        all_columns.update_by_arrow_with_row_id(
            pa.table({'_ROW_ID': [0], 'score': [2]}))


@pytest.mark.parametrize('scenario', ['batch', 'stream', 'disabled', 'over_budget', 'concurrent'])
def test_row_id_update_after_compaction(tmp_path, scenario):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.updates')
    context.sql("""CREATE TABLE paimon.updates.t (id INT, name STRING) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'compaction.min.file-num' = '2', 'write-only' = 'true')""")
    for values in ["(1, 'a'), (2, 'b')", "(3, 'c'), (4, 'd')"]:
        context.sql('INSERT INTO paimon.updates.t (id, name) VALUES ' + values)

    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('updates.t')
    if scenario in ('disabled', 'over_budget'):
        limit = '0 B' if scenario == 'disabled' else '1 B'
        table = table.copy({'data-evolution.row-id-conflict-rewrite.max-size': limit})
    stream = scenario == 'stream'
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['name'])
    rows = pa.table({'_ROW_ID': [1], 'name': ['B']})
    messages = (update.update_by_arrow_with_row_id(rows, 7) if stream
                else update.update_by_arrow_with_row_id(rows))
    assert table.new_compact_builder().execute()['files_removed'] == 2
    if scenario == 'concurrent':
        other = table.new_batch_write_builder()
        other.new_commit().commit(other.new_update().with_update_type(['name']).update_by_arrow_with_row_id(
            pa.table({'_ROW_ID': [1], 'name': ['other']})))

    before = table.latest_snapshot().id
    commit = builder.new_commit()
    if scenario in ('batch', 'stream'):
        commit.commit(7, messages) if stream else commit.commit(messages)
        assert table.latest_snapshot().id == before + 1
        expected = 'B'
    else:
        if scenario == 'disabled':
            with pytest.raises(pypaimon_rust.RowIdExistenceConflict):
                commit.commit(messages)
        else:
            reason = 'max-size' if scenario == 'over_budget' else 'MERGE INTO'
            with pytest.raises((ValueError, RuntimeError), match=reason) as exc:
                commit.commit(messages)
            assert not isinstance(exc.value, pypaimon_rust.RowIdExistenceConflict)
        assert table.latest_snapshot().id == before
        expected = 'other' if scenario == 'concurrent' else 'b'
    result = pa.Table.from_batches(context.sql('SELECT name FROM paimon.updates.t ORDER BY id'))
    assert result.column('name').to_pylist() == ['a', expected, 'c', 'd']


def test_batch_update_row_ids_commits_through_write_builder(tmp_path):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.updates')
    context.sql("""CREATE TABLE paimon.updates.t (id INT, name STRING) WITH (
        'row-tracking.enabled' = 'true',
        'data-evolution.enabled' = 'true')""")
    context.sql("""INSERT INTO paimon.updates.t (id, name)
        VALUES (1, 'a'), (2, 'b'), (3, 'c')""")

    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('updates.t')
    builder = table.new_batch_write_builder()
    update = builder.new_update().with_update_type(['id'])
    empty = pa.table({'_ROW_ID': [], 'id': []})
    assert update.update_by_arrow_with_row_id(empty) == []
    with pytest.raises(ValueError, match='_ROW_ID column'):
        update.update_by_arrow_with_row_id(empty.select(['id']))
    row_ids = update.new_update_by_row_id()
    messages = row_ids.update_columns(pa.table({
        '_ROW_ID': [0, 2], 'name': ['A', 'C'],
    }), ['name'])
    assert messages and messages[0].serialize()
    assert [m.serialize() for m in row_ids.commit_messages] == [m.serialize() for m in messages]
    with pytest.raises(ValueError, match='overlapping first_row_ids'):
        row_ids.update_columns(pa.table({'_ROW_ID': [1], 'name': ['B']}), ['name'])
    builder.new_commit().commit(messages)

    actual = pa.Table.from_batches(context.sql(
        'SELECT id, name FROM paimon.updates.t')).sort_by('id').to_pydict()
    assert actual == {'id': [1, 2, 3], 'name': ['A', 'b', 'C']}


@pytest.mark.parametrize('stream', [False, True])
def test_row_updates_expand_only_selected_values_and_share_arrow_state(tmp_path, stream):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.row_updates')
    context.sql("""CREATE TABLE paimon.row_updates.t (id INT, name STRING, v INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    context.sql("""INSERT INTO paimon.row_updates.t (id, name, v)
        VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('row_updates.t')
    builder = (table.new_stream_write_builder().with_commit_user('stream')
               if stream else table.new_batch_write_builder())
    update = builder.new_update()
    writer = update.new_update_by_row_id(7) if stream else update.new_update_by_row_id()
    with pytest.raises(ValueError, match='same length'):
        writer.update_rows_columns([{'name': 'x'}], [], ['name'])
    with pytest.raises(ValueError, match='same length'):
        writer.update_rows_columns(iter([{'name': 'x'}]), [[0], [1]], ['name'])
    with pytest.raises(ValueError, match='column_names cannot be empty'):
        writer.update_rows_columns([{}], [[0]], [])
    with pytest.raises(ValueError, match='name'):
        writer.update_rows_columns([{}], [[0]], ['name'])
    with pytest.raises(ValueError, match='duplicate _ROW_ID'):
        writer.update_rows_columns([{'name': 'x'}], [[1, 1]], ['name'])
    assert writer.commit_messages == []
    first = writer.update_columns(pa.table({'_ROW_ID': [1], 'v': [20]}), ['v'])
    assert writer.update_rows_columns([{'name': object()}], [[]], ['name']) == []
    messages = writer.update_rows_columns(
        [{'name': 'both', 'v': object()}, {'name': object()}, {'name': None}],
        [[2, 0], [], [1]], ['name', 'name'])
    assert len(messages) > len(first) > 0
    with pytest.raises(ValueError, match='overlapping first_row_ids'):
        writer.update_columns(pa.table({'_ROW_ID': [0], 'name': ['new']}), ['name'])
    assert [m.serialize() for m in messages] == [m.serialize() for m in writer.commit_messages]
    commit = builder.new_commit()
    if stream:
        commit.commit(7, messages)
    else:
        commit.commit(messages)
    result = pa.Table.from_batches(context.sql('SELECT * FROM paimon.row_updates.t ORDER BY id'))
    assert result.to_pydict() == {'id': [1, 2, 3], 'name': ['both', None, 'both'], 'v': [1, 20, 3]}


@pytest.fixture
def update_rows_table(tmp_path):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.rows')
    context.sql("""CREATE TABLE paimon.rows.t (id INT, name STRING, v INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    context.sql("INSERT INTO paimon.rows.t (id, name, v) VALUES (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('rows.t')
    return context, table


@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("empty", [False, True])
def test_pickled_update_keeps_snapshot_and_projection(update_rows_table, stream, empty):
    import pickle

    context, table = update_rows_table
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update(update_cols=["v"]).with_snapshot(None if empty else table.latest_snapshot())
    context.sql("INSERT INTO paimon.rows.t (id, name, v) VALUES (4, 'd', 4)")
    worker = pickle.loads(pickle.dumps(update))
    assert worker.update_columns == ["v"]
    shard = worker.new_shard_updator(0, 1, projection=["id"])
    try:
        ids = [value for batch in shard.arrow_reader() for value in batch.column("id").to_pylist()]
        assert sorted(ids) == ([] if empty else [1, 2, 3])
    finally:
        shard.close()


@pytest.mark.parametrize('as_dict', [False, True])
def test_row_updates_snapshot_reused_rows_before_advancing(update_rows_table, as_dict):
    context, table = update_rows_table
    builder = table.new_batch_write_builder()
    writer = builder.new_update().new_update_by_row_id()

    class Cursor:
        fields = [SimpleNamespace(name=name) for name in ('id', 'id', 'v')]

        def __len__(self):
            return 3

        def __getitem__(self, index):
            if index >= len(self):
                raise IndexError
            self.value = (index + 1) * 10
            if as_dict:
                shared['v'] = self.value
                return shared
            return self

        def get_field(self, index):
            assert index == 2 and self.value != 20
            return self.value

    shared = {}
    messages = writer.update_rows_columns(Cursor(), [[0, 2], [], [1]], ['v'])
    builder.new_commit().commit(messages)
    result = pa.Table.from_batches(context.sql('SELECT v FROM paimon.rows.t ORDER BY id'))
    assert result.column('v').to_pylist() == [10, 30, 10]


def test_row_updates_reject_duplicate_selected_fields(update_rows_table):
    _, table = update_rows_table
    writer = table.new_batch_write_builder().new_update().new_update_by_row_id()
    row = SimpleNamespace(fields=[SimpleNamespace(name='v')] * 2, get_field=lambda index: index)
    with pytest.raises(ValueError, match='duplicate.*v'):
        writer.update_row_columns(row, [0], ['v'])
    assert writer.commit_messages == []


def test_row_updates_read_only_selected_fields_and_preserve_input(update_rows_table):
    context, table = update_rows_table
    builder = table.new_batch_write_builder()

    class Projected:
        fields = [SimpleNamespace(name='v'), SimpleNamespace(name='id')]

        def get_field(self, index):
            assert index == 0
            return 10

    class Positional:
        def __len__(self):
            return 3

        def get_field(self, index):
            assert index == 2
            return 20

    writer = builder.new_update().new_update_by_row_id()
    with pytest.raises(ValueError, match='arity'):
        writer.update_row_columns([0], [0], ['v'])
    assert writer.update_row_columns(object(), [], ['v']) == []
    original = {'v': 30, 'id': object()}
    projected: PositionalRow = Projected()
    rows: list[UpdateRow] = [projected, Positional(), original]
    messages = writer.update_rows_columns(rows, [[0], [1], [2]], ['v'])
    assert original['v'] == 30
    assert writer.update_row_columns({'name': 'new'}, [], ['name']) == []
    builder.new_commit().commit(messages)
    builder = table.new_batch_write_builder()
    writer = builder.new_update().new_update_by_row_id()
    messages = writer.update_row_columns({'name': 'new'}, [0, 2], ['name'])
    builder.new_commit().commit(messages)
    result = pa.Table.from_batches(context.sql('SELECT * FROM paimon.rows.t ORDER BY id'))
    assert result.to_pydict() == {'id': [1, 2, 3], 'name': ['new', 'b', 'new'], 'v': [10, 20, 30]}


def test_grouped_batch_update_checks_input_table_file_overlap(tmp_path):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.grouped_updates')
    context.sql("""CREATE TABLE paimon.grouped_updates.t (id INT, name STRING) WITH (
        'row-tracking.enabled' = 'true',
        'data-evolution.enabled' = 'true')""")
    context.sql("""INSERT INTO paimon.grouped_updates.t (id, name)
        VALUES (1, 'a'), (2, 'b')""")
    context.sql("""INSERT INTO paimon.grouped_updates.t (id, name)
        VALUES (3, 'c'), (4, 'd')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table(
        'grouped_updates.t')

    before = set(tmp_path.rglob('*.parquet'))
    snapshot_id = table.latest_snapshot().id
    overlap = table.new_batch_write_builder().new_update()
    with pytest.raises(ValueError, match='overlapping first_row_ids.*0'):
        overlap.update_by_arrow_batches_with_row_id(iter([
            pa.table({'_ROW_ID': [0], 'name': ['A']}),
            pa.table({'_ROW_ID': [1], 'name': ['B']}),
        ]))
    assert set(tmp_path.rglob('*.parquet')) > before
    assert table.latest_snapshot().id == snapshot_id
    before = set(tmp_path.rglob('*.parquet'))

    def failing_tables():
        yield pa.table({'_ROW_ID': [0], 'name': ['A']})
        raise RuntimeError('input failed')

    with pytest.raises(RuntimeError, match='input failed'):
        overlap.update_by_arrow_batches_with_row_id(failing_tables())
    assert set(tmp_path.rglob('*.parquet')) > before
    assert table.latest_snapshot().id == snapshot_id
    unchanged = pa.Table.from_batches(context.sql(
        'SELECT id, name FROM paimon.grouped_updates.t')).sort_by('id').to_pydict()
    assert unchanged == {'id': [1, 2, 3, 4], 'name': ['a', 'b', 'c', 'd']}

    builder = table.new_batch_write_builder()
    messages = builder.new_update().update_by_arrow_batches_with_row_id(iter([
        pa.Table.from_batches([
            pa.record_batch([pa.array([0], type=pa.int64()), pa.array(['A'])],
                            names=['_ROW_ID', 'name']),
            pa.record_batch([pa.array([1], type=pa.int64()), pa.array(['B'])],
                            names=['_ROW_ID', 'name']),
        ]),
        pa.table({'_ROW_ID': [2], 'name': ['C']}),
    ]))
    builder.new_commit().commit(messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, name FROM paimon.grouped_updates.t')).sort_by('id').to_pydict()
    assert actual == {'id': [1, 2, 3, 4], 'name': ['A', 'B', 'C', 'd']}

    def creates_rows_before_first_yield():
        context.sql("INSERT INTO paimon.grouped_updates.t (id, name) VALUES (5, 'e')")
        yield pa.table({'_ROW_ID': [4], 'name': ['E']})

    builder = table.new_batch_write_builder()
    messages = builder.new_update().update_by_arrow_batches_with_row_id(
        creates_rows_before_first_yield())
    builder.new_commit().commit(messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, name FROM paimon.grouped_updates.t')).sort_by('id').to_pydict()
    assert actual == {'id': [1, 2, 3, 4, 5], 'name': ['A', 'B', 'C', 'd', 'E']}

    context.sql('CREATE TABLE paimon.grouped_updates.plain (id INT)')
    plain = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('grouped_updates.plain')
    assert plain.new_batch_write_builder().new_update().update_by_arrow_batches_with_row_id(
        iter([])) == []


def test_batch_delete_row_ids_commits_deletion_vectors(tmp_path):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.deletes')
    context.sql("""CREATE TABLE paimon.deletes.t (id INT, name STRING) WITH (
        'row-tracking.enabled' = 'true',
        'data-evolution.enabled' = 'true',
        'deletion-vectors.enabled' = 'true')""")
    context.sql("""INSERT INTO paimon.deletes.t (id, name)
        VALUES (1, 'a'), (2, 'b'), (3, 'c')""")

    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('deletes.t')
    builder = table.new_batch_write_builder()
    update = builder.new_update()
    messages = update.delete_by_row_id([0, 2, 2])
    assert messages and messages[0].serialize()
    builder.new_commit().commit(messages)

    actual = pa.Table.from_batches(context.sql(
        'SELECT id, name FROM paimon.deletes.t')).to_pydict()
    assert actual == {'id': [2], 'name': ['b']}

    stream = table.new_stream_write_builder()
    stream_update = stream.new_update()
    stream.new_commit().commit(42, stream_update.delete_by_row_id([1], 42))
    assert list(context.sql('SELECT id, name FROM paimon.deletes.t')) == []


def test_stream_row_id_update_and_factory(tmp_path):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.stream_updates')
    context.sql("""CREATE TABLE paimon.stream_updates.t (id INT, value INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    context.sql('INSERT INTO paimon.stream_updates.t (id, value) VALUES (1, 10), (2, 20)')
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('stream_updates.t')
    stream = table.new_stream_write_builder()
    update = stream.new_update()
    messages = update.update_by_arrow_with_row_id(pa.table({'_ROW_ID': [0], 'value': [11]}), 10)
    stream.new_commit().commit(10, messages)
    low = update.new_update_by_row_id(11)
    with pytest.raises(ValueError, match='must contain _ROW_ID'):
        low.update_columns(pa.table({'value': pa.array([], type=pa.int32())}), ['value'])
    messages = low.update_columns(pa.table({'_ROW_ID': [1], 'value': [22]}), ['value'])
    stream.new_commit().commit(11, messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, value FROM paimon.stream_updates.t')).sort_by('id').to_pydict()
    assert actual == {'id': [1, 2], 'value': [11, 22]}


def test_predicate_update_owns_scan_callbacks_and_preserves_prepared_files(tmp_path):
    assert not hasattr(pypaimon_rust, '_MatchedBatchUpdateWriter')
    assert not hasattr(pypaimon_rust.datafusion, '_MatchedBatchUpdateWriter')
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.pred_updates')
    context.sql("""CREATE TABLE paimon.pred_updates.t (id INT, value INT, score INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'deletion-vectors.enabled' = 'true')""")
    for values in ('(1, 10, 100), (2, 20, 200)', '(3, 30, 300), (4, 40, 400)'):
        context.sql('INSERT INTO paimon.pred_updates.t (id, value, score) VALUES ' + values)
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('pred_updates.t')
    builder = table.new_batch_write_builder()
    assert not hasattr(builder, '_new_matched_update')
    update = builder.new_update().with_update_type(['id'])
    seen = []

    def increment(rows):
        assert rows.column_names == ['value', '_ROW_ID']
        seen.append(rows.num_rows)
        return pa.compute.add(rows['value'], 1)

    messages = update.update_by_predicate(
        {'method': 'greaterOrEqual', 'field': 'id', 'literals': [2]},
        {'value': increment, 'score': 999}, read_columns=['value'])
    assert sorted(seen) == [1, 2]
    builder.new_commit().commit(messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, value, score FROM paimon.pred_updates.t')).sort_by('id').to_pydict()
    assert actual == {'id': [1, 2, 3, 4], 'value': [10, 21, 31, 41],
                      'score': [100, 999, 999, 999]}

    before = set(tmp_path.rglob('*.parquet'))
    snapshot_id = table.latest_snapshot().id
    seen.clear()

    def fail_second(rows):
        seen.append(rows.num_rows)
        if len(seen) == 2:
            raise RuntimeError('callback failure')
        return rows['value']

    with pytest.raises(RuntimeError, match='callback failure'):
        update.update_by_predicate(None, {'value': fail_second}, read_columns=['value'])
    assert len(seen) == 2
    assert set(tmp_path.rglob('*.parquet')) > before
    assert table.latest_snapshot().id == snapshot_id
    unchanged = pa.Table.from_batches(context.sql(
        'SELECT id, value, score FROM paimon.pred_updates.t')).sort_by('id').to_pydict()
    assert unchanged == actual
    assert update.update_by_predicate(
        {'method': 'equal', 'field': 'id', 'literals': [99]},
        {'value': 'bad-int'}) == []
    assert update.update_by_predicate(
        {'method': 'equal', 'field': 'id', 'literals': [99]},
        {'value': fail_second}, read_columns=['value']) == []
    assert len(seen) == 2

    stream = table.new_stream_write_builder()
    messages = stream.new_update().update_by_predicate(
        None, {'score': pa.chunked_array([[11], [22, 33, 44]])}, 42)
    stream.new_commit().commit(42, messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, score FROM paimon.pred_updates.t')).sort_by('id').to_pydict()
    assert actual == {'id': [1, 2, 3, 4], 'score': [11, 22, 33, 44]}


@pytest.mark.parametrize('kind', ['batch', 'stream', 'row_id'])
def test_update_can_transfer_and_be_collected_on_another_thread(tmp_path, kind, monkeypatch):
    import gc
    import sys
    from concurrent.futures import ThreadPoolExecutor

    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.threaded_updates')
    context.sql("""CREATE TABLE paimon.threaded_updates.t (id INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('threaded_updates.t')
    builder = table.new_stream_write_builder() if kind == 'stream' else table.new_batch_write_builder()
    update = builder.new_update()
    if kind == 'row_id':
        update = update.new_update_by_row_id()

    def access(value):
        if kind == 'row_id':
            return value.commit_messages
        value.with_update_type(['id'])
        rows = value.new_update_by_row_id(42) if kind == 'stream' else value.new_update_by_row_id()
        return rows.commit_messages

    with ThreadPoolExecutor(max_workers=1) as pool:
        assert pool.submit(access, update).result() == []
        # Exception tracebacks and wrapper cycles can defer destruction to GC
        # on a different thread, even if operations stay on the creator thread.
        gc.collect()
        errors = []
        monkeypatch.setattr(sys, 'unraisablehook', errors.append)
        enabled = gc.isenabled()
        gc.disable()
        try:
            cycle = [update]
            cycle.append(cycle)
            del update, cycle
            pool.submit(gc.collect).result()
            assert errors == []
        finally:
            if enabled:
                gc.enable()


def test_merge_mapping_references_and_escaped_literals(tmp_path):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.assignments')
    ctx.sql("""CREATE TABLE paimon.assignments.t (id INT, v STRING, old STRING) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    ctx.sql("INSERT INTO paimon.assignments.t (id, v, old) VALUES (1, 'original', 'initial')")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('assignments.t')
    builder = table.new_batch_write_builder()
    source = pa.table({'id': pa.array([1, 2], pa.int32()), 'v': ['updated', 'inserted']})
    messages = builder.new_update().merge_into(
        source, on=[('id', 'id')],
        when_matched=[WhenMatched.update({'v': 's.v', 'old': 't.v'})],
        when_not_matched=[WhenNotMatched({'id': 's.id', 'v': 's.v', 'old': MergeAssignment.literal('t.v')})])
    builder.new_commit().commit(messages)
    assert pa.Table.from_batches(ctx.sql('SELECT * FROM paimon.assignments.t ORDER BY id')).to_pylist() == [
        {'id': 1, 'v': 'updated', 'old': 'original'}, {'id': 2, 'v': 'inserted', 'old': 't.v'}]


@pytest.mark.parametrize('stream', [False, True])
def test_projected_builder_validates_before_opening_upsert_rows(tmp_path, stream):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.projected')
    ctx.sql("""CREATE TABLE paimon.projected.t (id INT, v INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('projected.t')
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    update = builder.new_update(update_cols=['v', 'v'])
    assert update.update_columns == ['v']
    assert builder.new_update().update_columns is None

    class Unread:
        def __iter__(self):
            raise AssertionError('invalid operation opened the source')

    for keys in ([], ['missing']):
        with pytest.raises(ValueError, match='empty|missing'):
            update.upsert_by_key(Unread(), keys)

    class Row:
        fields = [SimpleNamespace(name='v'), SimpleNamespace(name='id')]

        def get_field(self, i):
            return (3, 1)[i]

    messages = update.upsert_by_key(iter([Row()]) if stream else Row(), ['id'])
    assert pypaimon_rust.CommitMessage.non_empty(messages)[0] is messages[0]
    commit = builder.new_commit()
    if stream:
        commit.commit(5, messages)
    else:
        commit.commit(messages)
    assert pa.Table.from_batches(ctx.sql('SELECT id, v FROM paimon.projected.t')).to_pylist() == [{'id': 1, 'v': 3}]


@pytest.mark.parametrize('stream', [False, True])
def test_merge_from_resolves_aliased_update_and_insert(tmp_path, stream):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.prepared')
    ctx.sql("""CREATE TABLE paimon.prepared.t (id INT, v STRING) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    ctx.sql("INSERT INTO paimon.prepared.t (id, v) VALUES (1, 'original')")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('prepared.t')
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    source = pa.table({'key': pa.array([1, 2], pa.int32()), 'v': ['updated', 'inserted']})
    update = builder.new_update()
    with pytest.raises(ValueError, match="unknown target column 'missing'"):
        update.merge_from(source, on={'missing': 'key'}, when_matched=[], when_not_matched=[(None, '*')])
    with pytest.raises(ValueError, match='missing columns'):
        update.merge_from(table.new_read_builder(), on=['id'], when_matched=[(None, {'v': 's.unknown'})],
                          when_not_matched=[])
    with pytest.raises(ValueError, match='Self-merge'):
        update.merge_from(table.new_read_builder(), on=iter(['_ROW_ID']),
                          when_matched=[], when_not_matched=[(None, '*')])
    messages = update.merge_from(source, on={'id': 'key'}, when_matched=[(None, {'v': 's.v'})],
                                 when_not_matched=[(None, '*')])
    commit = builder.new_commit()
    commit.commit(8, messages) if stream else commit.commit(messages)
    assert pa.Table.from_batches(ctx.sql('SELECT * FROM paimon.prepared.t ORDER BY id')).to_pylist() == [
        {'id': 1, 'v': 'updated'}, {'id': 2, 'v': 'inserted'}]


@pytest.mark.parametrize('stream', [False, True])
def test_merge_from_exposes_target_key_type_to_callbacks(tmp_path, stream):
    ctx = SQLContext()
    ctx.register_catalog('paimon', {'warehouse': str(tmp_path)})
    ctx.sql('CREATE SCHEMA paimon.local_merge')
    ctx.sql("""CREATE TABLE paimon.local_merge.t (id INT, v STRING) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    ctx.sql("INSERT INTO paimon.local_merge.t (id, v) VALUES (1, 'original')")
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('local_merge.t')
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    source = pa.table({'key': pa.array([1], pa.int32()).dictionary_encode(), 'v': ['changed']})

    def values(batch):
        assert batch.column_names == ['s.key', 's.v', 't._ROW_ID', 't.id', 't.v']
        assert batch['s.key'].type == pa.int32()
        assert batch['s.key'].equals(batch['t.id'])
        return batch['s.v']

    messages = builder.new_update().merge_from(
        source, on={'id': 'key'}, when_matched=[(None, {'v': MergeAssignment.function(values)})],
        when_not_matched=[])
    commit = builder.new_commit()
    commit.commit(8, messages) if stream else commit.commit(messages)
    assert pa.Table.from_batches(ctx.sql('SELECT * FROM paimon.local_merge.t')).to_pylist() == [
        {'id': 1, 'v': 'changed'}]


def test_resolve_merge_keeps_order_and_validates_source_at_plan_time(update_rows_table):
    _, table = update_rows_table
    actions = MergePlan.resolve(
        table, {'name': 'label', 'id': 'key'}, when_matched=[(None, {'v': 's.delta'})],
        when_not_matched=[(None, {'v': 's.delta'})])
    assert actions.target_keys == ['name', 'id']
    assert actions.source_keys == ['label', 'key']
    assert actions.source_to_target == [('label', 'name'), ('key', 'id')]
    assert not actions.self_merge
    with pytest.raises(ValueError, match='missing from source'):
        actions.plan(['key', 'delta'])
    with pytest.raises(ValueError, match='missing columns'):
        actions.plan(['label', 'key'])
    plan = actions.plan(['key', 'delta', 'label', 'unused'])
    assert plan.source_projection == ['key', 'delta', 'label']
    assert plan.inserts.target_columns == ['name', 'id']
    assert plan.updates.output_schema.names == ['_ROW_ID', 'v']


def test_merge_plan_requires_an_unrestricted_row_id_source_on_the_same_branch(update_rows_table, tmp_path):
    _, table = update_rows_table

    def resolve(source, keys=('_ROW_ID',)):
        return MergePlan.resolve(table, iter(keys), source_read=source,
                                 when_matched=[(None, {'v': 's.id'})]).self_merge

    reopened = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('rows.t')
    assert resolve(reopened.new_read_builder())
    assert resolve(reopened.copy({'scan.mode': 'latest-full'}).new_read_builder())
    assert not resolve(None)
    assert not resolve(table.new_read_builder(), ('_ROW_ID', 'id'))
    assert not resolve(table.new_read_builder().with_snapshot(None))
    assert not resolve(table.new_read_builder().with_snapshot(table.latest_snapshot()))
    assert not resolve(table.copy({'scan.snapshot-id': '1'}).new_read_builder())
    assert not resolve(table.copy({'scan.mode': 'latest-delta'}).new_read_builder())
    assert not resolve(table.copy({'scan.file-creation-time-millis': '1'}).new_read_builder())
    assert not resolve(table.copy({'scan.bucket': '1'}).new_read_builder())
    table.create_branch('dev')
    assert not resolve(table.copy({'branch': 'dev'}).new_read_builder())
    with pytest.raises(ValueError, match='snapshot only'):
        resolve(table.new_read_builder().with_limit(1))


@pytest.mark.parametrize('stream', [False, True])
def test_merge_from_preserves_explicit_empty_reads(update_rows_table, stream):
    _, table = update_rows_table
    builder = table.new_stream_write_builder() if stream else table.new_batch_write_builder()
    empty_source = table.new_read_builder().with_snapshot(None)
    assert builder.new_update().merge_from(
        empty_source, on=['_ROW_ID'], when_matched=[(None, {'v': 's.id'})], when_not_matched=[]) == []

    # All source rows are unmatched against an explicitly empty target.
    update = builder.new_update().with_snapshot(None)
    messages = update.merge_from(table.new_read_builder(), on=['_ROW_ID'],
                                 when_matched=[], when_not_matched=[(None, '*')])
    assert sum(file.row_count for m in messages for file in m.new_files_increment().new_files()) == 3


def test_resolve_self_merge_defers_callback_projection_to_worker(update_rows_table):
    _, table = update_rows_table
    calls = []

    def copy_id(rows):
        calls.append(rows.to_pydict())
        return rows['id']

    clauses = [('s.v > 0', {'v': MergeAssignment.function(copy_id)})]
    with pytest.raises(ValueError, match='unknown target'):
        MergePlan.resolve(table, ['missing'], when_matched=clauses)
    with pytest.raises(ValueError, match='Read column'):
        MergePlan.resolve(table, ['_ROW_ID'], when_matched=clauses, read_columns=['missing'])
    other = MergePlan.resolve(table, iter(['_ROW_ID']), when_matched=clauses)
    assert not other.self_merge
    with pytest.raises(ValueError, match='missing from source'):
        other.plan(['id', 'v'])

    actions = MergePlan.resolve(table, iter(['_ROW_ID']), source_read=table.new_read_builder(),
                                when_matched=clauses, read_columns=['id'])
    assert actions.self_merge
    plan = actions.plan()
    assert plan.updates.target_columns == ['_ROW_ID', 'id', 'v']
    scan = pa.record_batch({'_ROW_ID': [7, 8], 'id': [21, 22], 'v': [1, 0]})
    assert not calls
    updates, deletes = plan.self_merge_execution(scan)
    assert updates.to_pydict() == {'_ROW_ID': [7], 'v': [21]}
    assert len(deletes) == 0
    assert calls == [{'id': [21], '_ROW_ID': [7]}]


def _copy_projected_value(rows):
    assert rows.column_names == ['v', 'id', '_ROW_ID']
    assert rows.to_pydict() == {'v': [10], 'id': [42], '_ROW_ID': [2]}
    return rows['v']


def test_self_merge_worker_preserves_projection_and_clause_order_on_pickle():
    import pickle

    schema = pa.schema([('id', pa.int64()), ('flag', pa.int64()), ('v', pa.int64()), ('unused', pa.string())])
    clauses = [
        WhenMatched.delete('s.flag < 0'),
        WhenMatched.update({'v': MergeAssignment.function(_copy_projected_value)}, 't.flag != 0'),
    ]
    plan = MergePlan.for_self_merge(schema, clauses, ['v', 'id', 'v'])
    assert plan.updates.target_columns == ['_ROW_ID', 'id', 'flag', 'v']
    scan = pa.table({'_ROW_ID': [1, 2, 3], 'id': [41, 42, 43], 'flag': [-1, 1, 0], 'v': [5, 10, 15]})
    worker = plan.self_merge_execution
    for _ in range(2):
        worker = pickle.loads(pickle.dumps(worker))
        updates, deletes = worker(scan)
        assert updates.to_pydict() == {'_ROW_ID': [2], 'v': [10]}
        assert deletes.to_pylist() == [1]


def test_self_merge_delete_scan_exposes_both_row_id_aliases():
    import pickle

    schema = pa.schema([('v', pa.int64())])
    plan = MergePlan.for_self_merge(schema, [WhenMatched.delete('s._ROW_ID = t._ROW_ID AND t.v > 0')])
    worker = pickle.loads(pickle.dumps(plan.self_merge_execution))
    assert worker(pa.table({'_ROW_ID': [6, 7], 'v': [0, 1]})).to_pydict() == {'_ROW_ID': [7]}
    with pytest.raises(ValueError, match='_ROW_ID'):
        plan.self_merge_execution(pa.table({'v': [1]}))


def test_merge_normalizes_ordered_keys_once():
    assert MergePlan.normalize_on({'k2': 'b', 'k1': 'a'}) == (['k2', 'k1'], ['b', 'a'])
    assert MergePlan.normalize_on(iter(['k2', 'k1'])) == (['k2', 'k1'], ['k2', 'k1'])


@pytest.mark.parametrize('coalesced', [False, True])
def test_merge_compiles_join_key_aliases_once(coalesced):
    from pypaimon_rust import MergeBatchExecution

    assert MergePlan.normalize_on({'id': 'key'}) == (['id'], ['key'])
    assert MergePlan.normalize_on(['id']) == (['id'], ['id'])
    with pytest.raises(ValueError, match='non-empty'):
        MergePlan.normalize_on([])
    joined = pa.table({'t._ROW_ID': [3], 't.id': [7]})
    if not coalesced:
        joined = joined.append_column('s.key', pa.array([9]))
    output = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False), ('v', pa.int64())])
    clauses = [WhenMatched.update({'v': 's.key'})]
    operation = MergeBatchExecution.for_updates(joined.schema, output, clauses, on_pairs=[('key', 'id')])
    for value in [7, 12]:
        batch = joined.set_column(1, 't.id', pa.array([value]))
        assert operation.execute(batch).to_pydict() == {'_ROW_ID': [3], 'v': [value]}


@pytest.mark.parametrize('eager', [True, False])
def test_merge_callable_transports_request_before_and_after_compilation(eager):
    import pickle
    from pypaimon_rust import MergeBatchExecution

    joined = pa.table({'t._ROW_ID': [3], 't.id': [7]})
    output = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False), ('v', pa.int64())])
    operation = MergeBatchExecution.for_updates(
        joined.schema if eager else None, output, [WhenMatched.update({'v': 's.key'})], on_pairs=[('key', 'id')])
    for value in (7, 12):
        operation = pickle.loads(pickle.dumps(operation))
        batch = joined.set_column(1, 't.id', pa.array([value]))
        assert operation(batch).to_pydict() == {'_ROW_ID': [3], 'v': [value]}
        assert operation(batch.to_batches()[0]).equals(operation.execute(batch))


def test_projected_merge_resolves_keys_before_filling_missing_columns():
    from pypaimon_rust import MergeBatchExecution

    batch = pa.table({'t._ROW_ID': [3], 't.id': [7]})
    output = pa.schema([('_ROW_ID', pa.int64()), ('id', pa.int64()), ('v', pa.int32()), ('label', pa.string())])
    actions = [WhenMatched.update({'id': 's.key', 'v': 's.absent', 'label': 't.absent'})]
    operation = MergeBatchExecution.for_updates(None, output, actions, on_pairs=[('key', 'id')])
    assert operation(batch).equals(pa.Table.from_pylist(
        [{'_ROW_ID': 3, 'id': 7, 'v': None, 'label': None}], schema=output))


def test_prepared_actions_survive_worker_transport():
    import pickle
    from pypaimon_rust import MergeBatchExecution

    matched, inserts, _ = MergePlan.prepare_clauses(
        ['id', 'v', 'keep'], {'id': 'key'},
        [('s.v < 0', None), (None, {'v': 's.v', 'keep': MergeAssignment.target_column('keep')})],
        [(None, {'v': MergeAssignment.literal('s.v')})])
    matched, inserts = pickle.loads(pickle.dumps((matched, inserts)))
    joined = pa.table({'t._ROW_ID': [0, 1], 't.id': [2, 3], 's.v': [-1, 88]})
    output = pa.schema([pa.field('_ROW_ID', pa.int64(), nullable=False), ('v', pa.int64())])
    updates, deletes = MergeBatchExecution.for_matched(joined.schema, output, matched).execute(joined)
    assert updates.to_pydict() == {'_ROW_ID': [1], 'v': [88]}
    assert deletes.to_pylist() == [0]
    source = pa.table({'s.key': [4]})
    target = pa.schema([('id', pa.int64()), ('v', pa.string())])
    assert MergeBatchExecution.for_inserts(source.schema, target, inserts).execute(source).to_pydict() == {
        'id': [4], 'v': ['s.v']}


def test_prepare_merge_clauses_for_local_and_distributed_plans():
    schema = pa.schema([('id', pa.int32()), ('v', pa.int32())])
    on = {'id': 'key'}
    matched, inserts, required = MergePlan.prepare_clauses(
        schema.names, on, [('s.v > 0', {'id': 't.id', 'v': 's.v'}), (None, None)],
        [(None, {'v': MergeAssignment.literal('s.literal')})], partition_keys=['id'])
    assert required == {'key', 'v'}
    plan = MergePlan.for_join(schema, ['key', 'v'], on, matched, inserts)
    assert plan.updates.output_schema.names == ['_ROW_ID', 'v']
    assert plan.deletes is not None
    assert plan.inserts.source_columns == ['key']
    assert MergePlan.prepare_clauses(schema.names, on, [(None, '*')], [])[2] == {'key', 'v'}
    with pytest.raises(ValueError, match='Only the last'):
        MergePlan.prepare_clauses(schema.names, on, [(None, None), (None, '*')], [])
    with pytest.raises(ValueError, match='partition columns'):
        MergePlan.prepare_clauses(schema.names, on, [(None, '*')], [], partition_keys=['id'])
    with pytest.raises(ValueError, match='target columns'):
        MergePlan.prepare_clauses(schema.names, on, [], [(None, {'v': 't.v'})])
    with pytest.raises(ValueError, match='Self-merge'):
        MergePlan.prepare_clauses(schema.names, on, [], [(None, '*')], self_merge=True)


@pytest.mark.parametrize('stream', [False, True])
def test_prepared_merge_conditions_chunks_and_lazy_literals(tmp_path, stream):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.prepared_merge')
    context.sql("""CREATE TABLE paimon.prepared_merge.t (id INT, value INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true',
        'deletion-vectors.enabled' = 'true')""")
    # Separate commits force the clause to consume values across target files.
    context.sql('INSERT INTO paimon.prepared_merge.t (id, value) VALUES (1, 10)')
    context.sql('INSERT INTO paimon.prepared_merge.t (id, value) VALUES (2, 20)')
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('prepared_merge.t')
    builder = (table.new_stream_write_builder().with_commit_user('prepared-merge')
               if stream else table.new_batch_write_builder())
    source = pa.table({'id': [1, 2], 'value': [11, 22]}, schema=pa.schema([
        ('id', pa.int32()), ('value', pa.int32())]))
    update = builder.new_update()
    kwargs = dict(commit_identifier=42) if stream else {}
    false_clause = WhenMatched.update(
        {'value': 'invalid int'}, condition='"s.value" < 0')
    assert update.merge_into(source, on=[('id', 'id')], when_matched=[false_clause],
                             when_not_matched=[], **kwargs) == []
    messages = update.merge_into(source, on=[('id', 'id')], when_matched=[
        WhenMatched.update(
            {'value': MergeAssignment.literal(pa.chunked_array([[100], [200]]))},
            condition='"s.value" IN (SELECT v FROM (VALUES (11), (22)) AS m(v))')],
        when_not_matched=[], **kwargs)
    # Preparation leaves the visible snapshot unchanged.

    def rows():
        return pa.Table.from_batches(context.sql(
            'SELECT id, value FROM paimon.prepared_merge.t ORDER BY id')).to_pylist()
    assert rows() == [dict(id=1, value=10), dict(id=2, value=20)]
    commit = builder.new_commit()
    commit.commit(42, messages) if stream else commit.commit(messages)
    assert rows() == [dict(id=1, value=100), dict(id=2, value=200)]


@pytest.mark.parametrize('stream', [False, True])
@pytest.mark.parametrize('mode', ['latest', 'historical', 'full'])
def test_prepared_merge_accepts_native_table_sources(tmp_path, stream, mode):
    import json
    from pathlib import Path

    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.table_merge')
    context.sql("""CREATE TABLE paimon.table_merge.target (id INT, value INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    # An ordinary append source needs neither row tracking nor data evolution.
    context.sql('CREATE TABLE paimon.table_merge.source (source_id INT, amount INT, flag INT)')
    context.sql('INSERT INTO paimon.table_merge.target (id, value) VALUES (1, 10), (2, 20)')
    for values in ['(1, 11, 1)', '(3, 33, 1)', '(2, 22, 1)']:
        context.sql('INSERT INTO paimon.table_merge.source (source_id, amount, flag) VALUES ' + values)
    catalog = PaimonCatalog({'warehouse': str(tmp_path)})
    target, source = catalog.get_table('table_merge.target'), catalog.get_table('table_merge.source')
    if mode == 'historical':
        schema = json.loads((Path(source.location()) / 'schema' / 'schema-0').read_text())
        schema['options']['scan.snapshot-id'] = '2'
        source = source.copy_with_resolved_schema(json.dumps(schema))
    source_snapshot = source.latest_snapshot().id
    target_snapshot = target.latest_snapshot().id
    builder = (target.new_stream_write_builder().with_commit_user('source-merge')
               if stream else target.new_batch_write_builder())
    kwargs = dict(commit_identifier=42) if stream else {}
    condition = '"s.flag" = 1'
    source_read = source
    if mode == 'full':
        window = source.copy({'incremental-between': '2,3'})
        source_read = window.new_read_builder().with_snapshot(source.latest_snapshot()).with_full_scan()
    messages = builder.new_update().merge_into(
        source_read, on=[('id', 'source_id')], when_matched=[
            WhenMatched.update({'value': MergeAssignment.source_column('amount')}, condition)],
        when_not_matched=[WhenNotMatched({
            'id': MergeAssignment.source_column('source_id'),
            'value': MergeAssignment.source_column('amount'),
        }, condition)], **kwargs)
    assert target.latest_snapshot().id == target_snapshot
    assert source.latest_snapshot().id == source_snapshot
    commit = builder.new_commit()
    commit.commit(42, messages) if stream else commit.commit(messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, value FROM paimon.table_merge.target ORDER BY id')).to_pylist()
    expected = 20 if mode == 'historical' else 22
    assert actual == [dict(id=1, value=11), dict(id=2, value=expected), dict(id=3, value=33)]


@pytest.mark.parametrize('stream', [False, True])
def test_prepared_merge_callable_uses_complete_clause_and_preserves_exception(tmp_path, stream):
    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.callable_merge')
    context.sql("""CREATE TABLE paimon.callable_merge.t (id INT, value INT) WITH (
        'row-tracking.enabled' = 'true', 'data-evolution.enabled' = 'true')""")
    for values in ['(1, 10)', '(2, 20)']:
        context.sql('INSERT INTO paimon.callable_merge.t (id, value) VALUES ' + values)
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('callable_merge.t')
    builder = (table.new_stream_write_builder().with_commit_user('callable-merge')
               if stream else table.new_batch_write_builder())
    kwargs = dict(commit_identifier=42) if stream else {}
    update = builder.new_update()
    source = pa.table({'id': pa.array([1, 2, 3], pa.int32()), 'delta': pa.array([4, 5, 6], pa.int32())})
    calls = []

    def values(batch):
        calls.append(batch.num_rows)
        assert {'t.id', 't.value', 's.id', 's.delta'} <= set(batch.column_names)
        return pa.chunked_array([[100], [200]], type=pa.int32())

    messages = update.merge_into(source, on=[('id', 'id')], when_matched=[
        WhenMatched.update({'value': MergeAssignment.function(values)})], when_not_matched=[
        WhenNotMatched({'id': MergeAssignment.source_column('id'),
                        'value': MergeAssignment.function(lambda batch: batch['s.delta'])})],
        **kwargs)
    assert calls == [2]
    commit = builder.new_commit()
    commit.commit(42, messages) if stream else commit.commit(messages)
    actual = pa.Table.from_batches(context.sql(
        'SELECT id, value FROM paimon.callable_merge.t ORDER BY id')).to_pylist()
    assert actual == [dict(id=1, value=100), dict(id=2, value=200), dict(id=3, value=6)]
    error = RuntimeError('callback error')

    def fail(batch):
        raise error

    clause = [WhenMatched.update({'value': MergeAssignment.function(fail)})]
    update = builder.new_update()
    assert update.merge_into(pa.table({'id': pa.array([99], pa.int32())}), on=[('id', 'id')],
                             when_matched=clause, when_not_matched=[], **kwargs) == []
    with pytest.raises(RuntimeError) as caught:
        update.merge_into(source, on=[('id', 'id')], when_matched=clause,
                          when_not_matched=[], **kwargs)
    assert caught.value is error


def test_distributed_merge_reads_original_row_ids_from_transported_splits(tmp_path):
    import pickle

    context = SQLContext()
    context.register_catalog('paimon', {'warehouse': str(tmp_path)})
    context.sql('CREATE SCHEMA paimon.merge_inputs')
    context.sql("""CREATE TABLE paimon.merge_inputs.t (id INT, value INT) WITH (
        'bucket' = '-1', 'row-tracking.enabled' = 'true',
        'data-evolution.enabled' = 'true')""")
    context.sql('INSERT INTO paimon.merge_inputs.t (id, value) VALUES (1, 10), (2, 20)')
    table = PaimonCatalog({'warehouse': str(tmp_path)}).get_table('merge_inputs.t')
    table._authorize_update()
    builder = table.new_read_builder().with_projection(['_ROW_ID', 'id'])
    builder.for_update()
    plan = builder.new_scan().plan()
    assert builder.new_scan().plan(all_files=True).snapshot().id == plan.snapshot_id()
    with pytest.raises(ValueError, match="snapshot scan"):
        builder.new_incremental_scan(0, 1)
    with pytest.raises(ValueError, match="snapshot scan"):
        builder.new_stream_scan()
    splits = pickle.loads(pickle.dumps(plan.splits()))
    context.sql('INSERT INTO paimon.merge_inputs.t (id, value) VALUES (3, 30)')
    reader = builder.new_read()
    assert pa.Table.from_batches(reader.read(splits)).to_pydict() == {
        '_ROW_ID': [0, 1], 'id': [1, 2]}


def test_shard_projection_widens_required_nested_fields(tmp_path):
    import json

    catalog = PaimonCatalog({"warehouse": str(tmp_path)})
    catalog.create_database("db")
    child = {"id": 2, "name": "x", "type": "INT NOT NULL"}
    catalog.create_table("db.t", json.dumps({
        "fields": [{"id": 0, "name": "id", "type": "INT"},
                   {"id": 1, "name": "value", "type": {"type": "ROW", "fields": [child]}}],
        "partitionKeys": [], "primaryKeys": [],
        "options": {"row-tracking.enabled": "true", "data-evolution.enabled": "true"},
    }))
    table = catalog.get_table("db.t")
    builder = table.new_batch_write_builder()
    writer = builder.new_write()
    value = pa.struct([pa.field("x", pa.int32(), nullable=False)])
    values = [{"x": 2}, None]
    writer.write_arrow(pa.table({"id": pa.array([1, 2], pa.int32()), "value": pa.array(values, value)}))
    builder.new_commit().commit(writer.prepare_commit())

    builder = table.new_batch_write_builder()
    update = builder.new_update().with_update_type(["value"])
    shard = update.new_shard_updator(0, 1, projection=["value"]).with_pyarrow_reader()
    try:
        with shard.arrow_reader() as reader:
            assert reader.schema.field("value").type[0].nullable
            batch, = reader
            assert batch.column("value").to_pylist() == values
        invalid = pa.array([{"x": None}, None], batch.column("value").type)
        with pytest.raises(ValueError, match="non-nullable"):
            shard.update_by_arrow_batch(pa.record_batch([invalid], schema=batch.schema))
        shard.update_by_arrow_batch(batch)
        builder.new_commit().commit(shard.prepare_commit())
    finally:
        shard.close()

    read = table.new_read_builder()
    result = pa.Table.from_batches(read.new_read().read(read.new_scan().plan().splits()))
    assert result.column("value").to_pylist() == values
